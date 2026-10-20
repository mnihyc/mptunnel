use super::*;
use crate::config::CanonicalConfigStore;
use crate::product::{BalancerId, NameSelection, OutboundId};
use serde_json::json;

fn local_document(selectors: &str, balancers: &str, action: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "home-socks"
protocol = "socks5"
listen = ["127.0.0.1:21080"]
[[inbounds]]
name = "home-http"
protocol = "http-connect"
listen = ["127.0.0.1:21081"]
[[outbounds]]
name = "edge-b"
protocol = "direct"
[[outbounds]]
name = "edge-a"
protocol = "direct"
[[outbounds]]
name = "edge-ab"
protocol = "direct"
[routing]
{balancers}
[[routing.rules]]
name = "selected"
{selectors}
{action}
"#
    )
}

fn node(document: &str) -> NodeConfig {
    let CommandConfig::Node(node) = load_config_toml_str(document)
        .expect("selector document")
        .command;
    node
}

fn flow(inbound: &str) -> FlowContext {
    FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("example.com", 443).unwrap(),
        SourceEndpoint::new("198.51.100.1".parse().unwrap(), 41000),
        PrincipalId::parse("anonymous").unwrap(),
        InboundId::parse(inbound).unwrap(),
    )
}

#[test]
fn routing_omission_all_empty_and_concrete_are_distinct() {
    for selectors in ["", "inbounds = \"*\"", "inbounds = [\"*\"]"] {
        let node = node(&local_document(selectors, "", "outbound = \"edge-a\""));
        assert!(
            node.product_policy.as_ref().unwrap().routes[0]
                .matcher
                .inbounds
                .is_all()
        );
    }
    for selectors in ["inbounds = []", "principal_ids = []"] {
        let node = node(&local_document(selectors, "", "outbound = \"edge-a\""));
        let policy = node.product_policy.as_ref().unwrap().compile().unwrap();
        let f = flow("home-socks");
        let decision = policy.routes().classify(RouteInput::pre_resolution(&f));
        assert_eq!(decision.action().disposition(), RouteDisposition::Reject);
        assert!(
            !node
                .compile_active_graph()
                .unwrap()
                .contains_outbound(&OutboundId::parse("edge-a").unwrap())
        );
    }
    let concrete = node(&local_document(
        "inbounds = \"home-socks\"",
        "",
        "outbound = \"edge-a\"",
    ));
    assert_eq!(
        concrete.product_policy.unwrap().routes[0]
            .matcher
            .inbounds
            .selected_values(),
        &[InboundId::parse("home-socks").unwrap()]
    );
}

#[test]
fn glob_routes_compile_like_explicit_lists_and_do_not_expand_on_render_or_match() {
    let wildcard = node(&local_document(
        "inbounds = [\"home-*\", \"home-socks\"]\nprincipal_ids = \"ANONYM?US\"",
        "",
        "outbound = \"edge-a\"",
    ));
    let explicit = node(&local_document(
        "inbounds = [\"home-socks\", \"home-http\"]\nprincipal_ids = [\"anonymous\"]",
        "",
        "outbound = \"edge-a\"",
    ));
    assert_eq!(
        wildcard.product_policy.as_ref().unwrap().routes,
        explicit.product_policy.as_ref().unwrap().routes
    );
    let compiled = wildcard.product_policy.unwrap().compile().unwrap();
    for inbound in ["home-socks", "home-http", "home-later"] {
        let f = flow(inbound);
        let decision = compiled.routes().classify(RouteInput::pre_resolution(&f));
        assert_eq!(
            decision.action().disposition(),
            if inbound == "home-later" {
                RouteDisposition::Reject
            } else {
                RouteDisposition::Allow
            }
        );
    }
}

#[test]
fn empty_rule_does_not_shadow_create_dns_work_or_activate_its_egress() {
    let mut document = local_document(
        "inbounds = []\ndestination_cidrs = [\"192.0.2.0/24\"]",
        "",
        "outbound = \"edge-b\"",
    );
    document.push_str("\n[[routing.rules]]\nname = \"fallback\"\noutbound = \"edge-a\"\n");
    let node = node(&document);
    let compiled = node.product_policy.as_ref().unwrap().compile().unwrap();
    let (decision, needs_dns) = compiled
        .routes()
        .classify_pre_resolution(&flow("home-socks"));
    assert_eq!(decision.rule_id().as_str(), "fallback");
    assert!(
        !needs_dns,
        "a never-matching address rule cannot request resolution"
    );
    let active = node.compile_active_graph().unwrap();
    assert!(!active.contains_outbound(&OutboundId::parse("edge-b").unwrap()));
    assert!(active.contains_outbound(&OutboundId::parse("edge-a").unwrap()));

    let mut trailing = local_document("", "", "outbound = \"edge-a\"");
    trailing.push_str(
        "\n[[routing.rules]]\nname = \"inactive\"\ninbounds = []\noutbound = \"edge-b\"\n",
    );
    load_config_toml_str(&trailing).expect("a disabled final row is not shadowed live work");
}

#[test]
fn inactive_rules_still_validate_references_and_nonempty_terms() {
    for selectors in [
        "inbounds = []\nprincipal_ids = \"missing\"",
        "inbounds = [\"home-*\", \"missing-*\"]",
        "inbounds = [\"*\", \"home-socks\"]",
    ] {
        assert!(
            load_config_toml_str(&local_document(selectors, "", "outbound = \"edge-a\"")).is_err()
        );
    }
    assert!(
        load_config_toml_str(&local_document(
            "inbounds = []",
            "",
            "outbound = \"missing\""
        ))
        .is_err()
    );
    assert!(
        load_config_toml_str(&local_document(
            "inbounds = []",
            "",
            "outbound = \"edge-*\""
        ))
        .is_err(),
        "a reference is not a selector"
    );
    load_config_toml_str(&local_document(
        "inbounds = []\nprincipal_ids = \"anonymous\"",
        "",
        "outbound = \"edge-a\"",
    ))
    .expect("intentional inactivity still validates existing principal identity");
}

#[test]
fn ordered_balancer_patterns_preserve_terms_declaration_order_and_per_leaf_policy() {
    let balancers = r#"
[[routing.balancers]]
name = "pool"
strategy = "ordered-failover"
members = [
  { outbounds = "edge-?", weight = 3, mode = "draining" },
  { outbound = "edge-ab", weight = 1 },
]
"#;
    let node = node(&local_document("", balancers, "balancer = \"pool\""));
    let members = &node.gateway_balancers[0].spec.members;
    assert_eq!(
        members.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ["edge-b", "edge-a", "edge-ab"]
    );
    assert_eq!(
        members.iter().map(|m| m.weight).collect::<Vec<_>>(),
        [3, 3, 1]
    );
    assert_eq!(members[0].mode, crate::product::GatewayMemberMode::Draining);
    assert!(
        node.compile_active_graph()
            .unwrap()
            .contains_balancer(&BalancerId::parse("pool").unwrap())
    );
}

#[test]
fn balancer_member_groups_reject_overlap_emptiness_ambiguous_fields_and_wildcard_references() {
    for members in [
        r#"[{ outbounds = "edge-*" }, { outbound = "edge-a" }]"#,
        r#"[{ outbounds = [] }]"#,
        r#"[{ outbound = "edge-a", outbounds = "edge-*" }]"#,
        r#"[{ outbound = "edge-*" }]"#,
        r#"[{ outbounds = "missing-*" }]"#,
    ] {
        let balancers = format!(
            "[[routing.balancers]]\nname = \"pool\"\nstrategy = \"round-robin\"\nmembers = {members}\n"
        );
        assert!(
            load_config_toml_str(&local_document("", &balancers, "balancer = \"pool\"")).is_err(),
            "{members}"
        );
    }
}

fn mpp_document(webhook: &str, permission: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "local"
protocol = "socks5"
[[inbounds]]
name = "server"
protocol = "mpp"
paths = [{{ name = "listen", endpoint = "tcp://127.0.0.1:7443" }}]
{permission}
[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = {{ from = "file", path = "mptunnel-test-certificate.pem" }}
tls_private_key = {{ from = "file", path = "mptunnel-test-private-key.pem" }}
[[outbounds]]
name = "notify"
protocol = "direct"
[[outbounds]]
name = "edge-b"
protocol = "mpp"
paths = [{{ name = "wan-b", endpoint = "tcp://127.0.0.1:7444" }}]
[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "file", path = "mptunnel-test-certificate.pem" }}
[[outbounds]]
name = "edge-a"
protocol = "mpp"
paths = [{{ name = "wan-a", endpoint = "quic://127.0.0.1:7445" }}]
[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "file", path = "mptunnel-test-certificate.pem" }}
[routing]
[[routing.rules]]
name = "server-egress"
inbounds = "server"
outbound = "notify"
[[routing.rules]]
name = "local-egress"
inbounds = "local"
outbound = "notify"
{webhook}
"#
    )
}

fn callback(event: &str, sources: &str, target: &str) -> String {
    format!(
        r#"
[[webhooks.rules]]
name = "observe"
[webhooks.rules.when]
events = ["{event}"]
{sources}
[webhooks.rules.target]
url = "http://127.0.0.1:18000/hook"
outbound = "{target}"
"#
    )
}

#[test]
fn webhook_omission_and_explicit_all_have_distinct_subject_domains() {
    let client = json!({"outbound": {"name": "edge-a"}});
    let server = json!({"inbound": {"name": "server"}});
    for (sources, expected) in [
        ("", [true, true]),
        ("outbounds = \"*\"", [true, false]),
        ("inbounds = [\"*\"]", [false, true]),
        ("outbounds = []", [false, false]),
    ] {
        let node = node(&mpp_document(
            &callback("session.state_changed", sources, "notify"),
            "",
        ));
        let matcher = &node.webhooks.rules[0].when;
        assert_eq!(
            [
                matcher.matches(EventKind::SessionStateChanged, &client),
                matcher.matches(EventKind::SessionStateChanged, &server)
            ],
            expected,
            "{sources}"
        );
    }
}

#[test]
fn webhook_globs_resolve_in_the_parent_outbound_scope() {
    let sources = "outbounds = \"edge-?\"\npaths = [\"wan-?\"]";
    let node = node(&mpp_document(
        &callback("path.state_changed", sources, "notify"),
        "",
    ));
    let matcher = &node.webhooks.rules[0].when;
    assert_eq!(
        matcher.paths.as_ref().unwrap().selected_values(),
        ["wan-b", "wan-a"]
    );
    assert!(matcher.matches(
        EventKind::PathStateChanged,
        &json!({"path":{"name":"wan-a","outbound":"edge-a"}})
    ));
    assert!(!matcher.matches(
        EventKind::PathStateChanged,
        &json!({"path":{"name":"wan-later","outbound":"edge-a"}})
    ));
    let invalid = callback(
        "path.state_changed",
        "outbounds = \"edge-a\"\npaths = \"wan-b\"",
        "notify",
    );
    assert!(load_config_toml_str(&mpp_document(&invalid, "")).is_err());
}

#[test]
fn wildcard_sources_preserve_cycle_and_source_shape_validation() {
    let self_delivery = callback("path.state_changed", "outbounds = \"edge-*\"", "edge-a");
    assert!(
        load_config_toml_str(&mpp_document(&self_delivery, ""))
            .unwrap_err()
            .to_string()
            .contains("dependency")
    );
    let restricted = callback(
        "path.state_changed",
        "outbounds = \"*\"\npaths = \"wan-b\"",
        "edge-a",
    );
    load_config_toml_str(&mpp_document(&restricted, ""))
        .expect("delivery is outside the actual observed path scope");
    for (event, sources) in [
        ("node.state_changed", "outbounds = \"*\""),
        ("session.state_changed", "paths = \"*\""),
        (
            "session.state_changed",
            "outbounds = \"*\"\ninbounds = \"*\"",
        ),
    ] {
        assert!(
            load_config_toml_str(&mpp_document(&callback(event, sources, "notify"), "")).is_err()
        );
    }
}

#[test]
fn inactive_webhook_has_no_interest_or_delivery_dependency_but_checks_targets() {
    let disabled = callback("path.state_changed", "outbounds = []", "edge-a");
    let node = node(&mpp_document(&disabled, ""));
    assert!(!node.webhooks.is_enabled());
    assert!(
        !node
            .compile_active_graph()
            .unwrap()
            .contains_outbound(&OutboundId::parse("edge-a").unwrap())
    );
    let invalid = callback("path.state_changed", "outbounds = []", "missing");
    assert!(load_config_toml_str(&mpp_document(&invalid, "")).is_err());
}

#[test]
fn diagnostics_defaults_empty_globs_and_all_preserve_authority_lifetimes() {
    let later = PrincipalId::parse("test-later").unwrap();
    let current = PrincipalId::parse("test-peer").unwrap();
    for permission in ["", "peer_diagnostics_principal_ids = []"] {
        let node = node(&mpp_document("", permission));
        assert!(!node.servers[0].peer_diagnostics_principals.allows(&current));
    }
    let all = node(&mpp_document(
        "",
        "peer_diagnostics_principal_ids = [\"*\"]",
    ));
    assert!(all.servers[0].peer_diagnostics_principals.allows(&later));
    let frozen = node(&mpp_document(
        "",
        "peer_diagnostics_principal_ids = \"TEST-*\"",
    ));
    assert!(
        frozen.servers[0]
            .peer_diagnostics_principals
            .allows(&current)
    );
    assert!(!frozen.servers[0].peer_diagnostics_principals.allows(&later));
    let added = format!(
        r#"{TEST_CREDENTIAL_CATALOG}
[[credentials]]
credential_id = "later"
principal_id = "test-later"
secret = {{ from = "file", path = "mptunnel-test-credential-b.key" }}
{}"#,
        mpp_document("", "peer_diagnostics_principal_ids = \"test-*\"").replace(
            "credential_ids = [\"test-default\"]",
            "credential_ids = [\"test-default\", \"later\"]"
        )
    );
    let updated = node(&added);
    assert!(
        updated.servers[0]
            .peer_diagnostics_principals
            .allows(&later)
    );
    assert!(!frozen.servers[0].peer_diagnostics_principals.allows(&later));
}

#[test]
fn configuration_store_preserves_expressions_and_recompiles_each_candidate() {
    let directory = TestTlsDirectory::new();
    let path = directory.path.join("selectors.toml");
    let original = local_document("inbounds = \"home-*\"", "", "outbound = \"edge-a\"");
    std::fs::write(&path, &original).unwrap();
    let (store, _) = CanonicalConfigStore::open(path.clone()).unwrap();
    let CommandConfig::Node(before) = store.current_config().command;
    assert_eq!(
        before.product_policy.as_ref().unwrap().routes[0]
            .matcher
            .inbounds
            .selected_values()
            .len(),
        2
    );
    let extended = format!(
        "[[inbounds]]\nname = \"home-later\"\nprotocol = \"socks5\"\nlisten = [\"127.0.0.1:21082\"]\n{original}"
    );
    let candidate = store.validate_candidate(extended.as_bytes()).unwrap();
    let CommandConfig::Node(after) = &candidate.config().command;
    assert_eq!(
        after.product_policy.as_ref().unwrap().routes[0]
            .matcher
            .inbounds
            .selected_values()
            .len(),
        3
    );
    store.replace(store.revision(), candidate).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), extended);
    assert_eq!(
        before.product_policy.as_ref().unwrap().routes[0]
            .matcher
            .inbounds
            .selected_values()
            .len(),
        2
    );
    assert!(
        store
            .validate_candidate(extended.replace("home-*", "missing-*").as_bytes())
            .is_err()
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), extended);
}

#[test]
fn typed_selection_cannot_turn_an_empty_result_into_all() {
    let empty = NameSelection::<InboundId>::from(Vec::new());
    assert!(empty.is_none());
    assert!(!empty.contains(&InboundId::parse("home-socks").unwrap()));
}

#[test]
fn balancer_source_scope_and_cycle_checks_follow_selected_member_outbounds() {
    let groups = r#"
[[routing.balancers]]
name = "observed"
strategy = "round-robin"
members = [{ outbound = "edge-b" }]
[[routing.balancers]]
name = "delivery"
strategy = "round-robin"
members = [{ outbound = "edge-a" }]
"#;
    for event in ["balancer.member_changed", "balancer.probe_completed"] {
        let callback = callback(event, "balancers = \"*\"\noutbounds = \"edge-b\"", "notify")
            .replace("outbound = \"notify\"", "balancer = \"delivery\"");
        let document =
            mpp_document(&callback, "").replace("[routing]", &format!("[routing]\n{groups}"));
        load_config_toml_str(&document)
            .expect("only the independent observed member group matches");
        let self_observing = document.replace("outbounds = \"edge-b\"", "outbounds = \"*\"");
        assert!(
            load_config_toml_str(&self_observing)
                .unwrap_err()
                .to_string()
                .contains("dependency")
        );
        let wrong_scope = document.replace("balancers = \"*\"", "balancers = \"delivery\"");
        assert!(
            load_config_toml_str(&wrong_scope)
                .unwrap_err()
                .to_string()
                .contains("matches no configured names")
        );
        let inactive = node(&wrong_scope.replace("balancers = \"delivery\"", "balancers = []"));
        assert!(!inactive.webhooks.is_enabled());
        assert!(
            !inactive
                .compile_active_graph()
                .unwrap()
                .contains_balancer(&BalancerId::parse("delivery").unwrap())
        );
    }
}

#[test]
fn mixed_webhook_globs_cover_the_union_of_real_event_source_families() {
    let webhook = r#"
[[webhooks.rules]]
name = "mixed-sources"
[webhooks.rules.when]
outbounds = "edge-*"
[[webhooks.rules.when.any]]
events = ["path.state_changed"]
[[webhooks.rules.when.any]]
events = ["balancer.member_changed", "balancer.probe_completed"]
[webhooks.rules.target]
url = "http://127.0.0.1:18000/hook"
outbound = "notify"
"#;
    let catalog = r#"
[[outbounds]]
name = "edge-native"
protocol = "direct"
[routing]
[[routing.balancers]]
name = "watched"
strategy = "round-robin"
members = [{ outbound = "edge-native" }]
"#;
    let document = mpp_document(webhook, "")
        .replace("[routing]", catalog)
        .replace(
            "name = \"local-egress\"\ninbounds = \"local\"\noutbound = \"notify\"",
            r#"name = "native-egress"
inbounds = "local"
domain_exact = ["native.example"]
balancer = "watched"
[[routing.rules]]
name = "local-egress"
inbounds = "local"
outbound = "edge-a""#,
        );
    let wildcard = node(&document);
    let active = wildcard.compile_active_graph().unwrap();
    assert!(active.contains_balancer(&BalancerId::parse("watched").unwrap()));
    assert!(active.contains_outbound(&OutboundId::parse("edge-a").unwrap()));
    let all = node(&document.replace("outbounds = \"edge-*\"", "outbounds = \"*\""));
    let native_event = json!({"balancer":{"name":"watched"},"member":{"outbound":"edge-native"}});
    for event in [
        EventKind::BalancerMemberChanged,
        EventKind::BalancerProbeCompleted,
    ] {
        assert!(all.webhooks.rules[0].when.matches(event, &native_event));
        assert!(
            wildcard.webhooks.rules[0]
                .when
                .matches(event, &native_event),
            "a valid native member must not disappear because another OR branch observes MPP paths"
        );
    }
    let path_event = json!({"path":{"name":"wan-a","outbound":"edge-a"}});
    assert!(
        wildcard.webhooks.rules[0]
            .when
            .matches(EventKind::PathStateChanged, &path_event)
    );
    let explicit = node(&document.replace(
        "outbounds = \"edge-*\"",
        "outbounds = [\"edge-b\", \"edge-a\", \"edge-native\"]",
    ));
    assert_eq!(
        wildcard.webhooks.rules[0].when,
        explicit.webhooks.rules[0].when
    );
    let nonmember = document.replace("outbounds = \"edge-*\"", "outbounds = \"notify\"");
    assert!(
        load_config_toml_str(&nonmember)
            .unwrap_err()
            .to_string()
            .contains("matches no configured names"),
        "a native outbound outside the balancer catalog cannot emit either selected family"
    );
    let self_delivery = document.replace(
        "url = \"http://127.0.0.1:18000/hook\"\noutbound = \"notify\"",
        "url = \"http://127.0.0.1:18000/hook\"\nbalancer = \"watched\"",
    );
    assert!(
        load_config_toml_str(&self_delivery)
            .unwrap_err()
            .to_string()
            .contains("dependency")
    );
}
