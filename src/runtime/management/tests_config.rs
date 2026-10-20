use super::*;
use crate::config::{CanonicalConfigStore, ClientSecurityConfig, ResourceLimits, SharedSecret};
use crate::runtime::config_control::RuntimeConfigControl;
use crate::runtime::management::http::health_response;
use crate::runtime::management::snapshot::ManagementState;
use crate::runtime::management::{ProductRuntimeInventory, TunL3RuntimeInventory};
use crate::runtime::path::ClientPathContext;
use crate::runtime::readiness::RuntimeReadinessBarrier;
use crate::runtime::telemetry::RuntimeTelemetry;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);
const TEST_CREDENTIAL_FILE: &str = "edge-credential.key";
const TEST_MANAGEMENT_TOKEN_FILE: &str = "management-token.key";
const TEST_CERTIFICATE_FILE: &str = "edge-certificate.pem";
const TEST_PRIVATE_KEY_FILE: &str = "edge-private-key.pem";

const CONFIG_A: &str = r#"
[[credentials]]
credential_id = "edge-client"
principal_id = "edge-peer"
secret = { from = "file", path = "edge-credential.key" }

[[inbounds]]
name = "local-socks"
protocol = "socks5"
listen = ["127.0.0.1:1080"]

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]

[outbounds.security]
credential_id = "edge-client"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "edge-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
outbound = "edge"
"#;

const CONFIG_B: &str = r#"
[[credentials]]
credential_id = "edge-client"
principal_id = "edge-peer"
secret = { from = "file", path = "edge-credential.key" }

[[inbounds]]
name = "local-socks"
protocol = "socks5"
listen = ["127.0.0.1:1081"]

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]

[outbounds.security]
credential_id = "edge-client"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "edge-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
outbound = "edge"
"#;

const CONFIG_WITH_CHANGED_MANAGEMENT: &str = r#"
[management]
listen = ["127.0.0.1:7600"]
token = { from = "file", path = "management-token.key" }

[[credentials]]
credential_id = "edge-client"
principal_id = "edge-peer"
secret = { from = "file", path = "edge-credential.key" }

[[inbounds]]
name = "local-socks"
protocol = "socks5"
listen = ["127.0.0.1:1081"]

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]

[outbounds.security]
credential_id = "edge-client"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "edge-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
outbound = "edge"
"#;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mptunnel-management-config-test-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&path).expect("create isolated management config test directory");
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn target() -> (
    TestDirectory,
    PathBuf,
    ManagementTarget,
    RuntimeConfigControl,
) {
    target_from_document(CONFIG_A)
}

fn target_from_document(
    document: &str,
) -> (
    TestDirectory,
    PathBuf,
    ManagementTarget,
    RuntimeConfigControl,
) {
    let directory = TestDirectory::new();
    let path = directory.0.join("config.toml");
    fs::write(
        directory.0.join(TEST_CREDENTIAL_FILE),
        b"0123456789abcdef0123456789abcdef",
    )
    .expect("write referenced test credential");
    fs::write(
        directory.0.join(TEST_MANAGEMENT_TOKEN_FILE),
        b"different-operator-token",
    )
    .expect("write referenced management token");
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["mptunnel.test".to_string()])
            .expect("generate management config test certificate");
    fs::write(directory.0.join(TEST_CERTIFICATE_FILE), cert.pem())
        .expect("write management config test certificate");
    fs::write(
        directory.0.join(TEST_PRIVATE_KEY_FILE),
        signing_key.serialize_pem(),
    )
    .expect("write management config test private key");
    fs::write(&path, document).expect("write canonical config");
    let (store, _) = CanonicalConfigStore::open(path.clone()).expect("open canonical config");
    let control = RuntimeConfigControl::new(Arc::new(store));
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
    );
    let context = ClientPathContext::new(
        vec!["quic://127.0.0.1:7443".parse().expect("path")],
        security,
        ResourceLimits::default(),
    )
    .expect("client context");
    let target = ManagementTarget {
        webhooks: Default::default(),
        clients: vec![context],
        servers: Vec::new(),
        inventory: ProductRuntimeInventory::default(),
        tun_l3_inventory: TunL3RuntimeInventory::default(),
        product_telemetry: RuntimeTelemetry::new(8),
        state: ManagementState::new("node"),
        config_control: Some(control.clone()),
        gateway_control: None,
        dns: None,
        product_admission: crate::product::ProductAdmission::default(),
        generation: control.generation(),
    };
    target.refresh_sample_snapshot();
    (directory, path, target, control)
}

#[test]
fn health_reports_desired_active_and_running_revisions() {
    let (_directory, _path, target, control) = target();
    let running = control.runtime_revision();
    RuntimeReadinessBarrier::new(control.generation()).seal();

    let (status, _, initial) = health_response(&target);
    assert_eq!(status, 200);
    assert_eq!(initial["desired_revision"], running.to_string());
    assert_eq!(initial["active_revision"], running.to_string());
    assert_eq!(initial["runtime_revision"], running.to_string());
    assert_eq!(initial["live"], true);
    assert_eq!(initial["ready"], false);
    assert_eq!(initial["degraded"], true);
    assert_eq!(
        initial["readiness_blockers"][0],
        "no-connected-mpp-outbound"
    );

    let outcome = target
        .apply_config_document(running, CONFIG_B.as_bytes())
        .expect("persist candidate");
    assert!(outcome.pending_activation);
    assert!(outcome.request_reload);
    let desired = control.store().revision();
    assert_ne!(desired, running);

    let (status, _, pending) = health_response(&target);
    assert_eq!(status, 200);
    assert_eq!(pending["desired_revision"], desired.to_string());
    assert_eq!(pending["active_revision"], running.to_string());
    assert_eq!(pending["runtime_revision"], running.to_string());
    assert!(
        pending["degraded_reasons"]
            .as_array()
            .expect("degraded reasons")
            .iter()
            .any(|reason| reason == "configuration-activation-pending")
    );
}

#[test]
fn validation_reports_effective_name_selections_without_persisting_or_expanding_the_document() {
    let (_directory, path, target, control) = target();
    let original = fs::read(&path).unwrap();
    let revision = control.store().revision();
    for (selector, expected, active) in [
        ("\"local-*\"", serde_json::json!(["local-socks"]), true),
        ("[]", serde_json::json!([]), false),
        ("[\"*\"]", serde_json::json!("*"), true),
    ] {
        let document = CONFIG_A.replace(
            "name = \"default\"",
            &format!("name = \"default\"\ninbounds = {selector}"),
        );
        let response = target
            .validate_config_document(document.as_bytes())
            .unwrap();
        let rule = &response["name_selections"]["routing"][0];
        assert_eq!(rule["inbounds"], expected);
        assert_eq!(rule["active"], active);
        assert_eq!(rule["principal_ids"], "*");
        assert_eq!(fs::read(&path).unwrap(), original);
        assert_eq!(control.store().revision(), revision);
    }
}

#[tokio::test]
async fn principal_expansion_requires_reload_while_unchanged_selections_allow_live_authority_update()
 {
    use crate::outbound::OutboundConfig;
    use crate::product::PrincipalId;

    // Independently exercise changes to routing, diagnostic permissions, and
    // the existing live-authority surface. A nonmatching principal must not
    // widen a frozen selection just because its credential becomes admissible.
    for (route, diagnostics, added_principal, reload) in [
        ("home-*", "*", "home-next", true),
        ("*", "home-*", "home-next", true),
        ("*", "*", "home-next", false),
        ("home-*", "home-*", "other-next", false),
    ] {
        let original = format!(
            r#"
[[credentials]]
credential_id = "first"
principal_id = "home-first"
secret = {{ from = "file", path = "{TEST_CREDENTIAL_FILE}" }}
[[inbounds]]
name = "server"
protocol = "mpp"
paths = [{{ name = "listen", endpoint = "tcp://127.0.0.1:7443" }}]
peer_diagnostics_principal_ids = "{diagnostics}"
[inbounds.security]
credential_ids = ["first"]
tls_certificate_chain = {{ from = "file", path = "{TEST_CERTIFICATE_FILE}" }}
tls_private_key = {{ from = "file", path = "{TEST_PRIVATE_KEY_FILE}" }}
[[outbounds]]
name = "native"
protocol = "direct"
[[routing.rules]]
name = "permitted"
principal_ids = "{route}"
outbound = "native"
"#
        );
        let (_directory, path, mut target, control) = target_from_document(&original);
        let active = control.store().current_config();
        let CommandConfig::Node(active_node) = &active.command;
        let server = &active_node.servers[0];
        let mut runtime = crate::runtime::node::server::new_identity_runtime(
            server.paths.iter().map(|path| path.spec.clone()).collect(),
            OutboundConfig::Direct,
            Duration::from_secs(1),
            server.security.clone(),
            Default::default(),
            active.resources,
        );
        runtime.paths.peer_diagnostics_principals = server.peer_diagnostics_principals.clone();
        target.clients.clear();
        target.servers.push(runtime.paths);

        let candidate = format!(
            r#"[[credentials]]
credential_id = "next"
principal_id = "{added_principal}"
secret = {{ from = "raw", value = "abcdefghijklmnopqrstuvwxyz012345" }}
{}"#,
            original.replace(
                "credential_ids = [\"first\"]",
                "credential_ids = [\"first\", \"next\"]"
            ),
        );
        let before = control.runtime_revision();
        let outcome = target
            .apply_config_document(before, candidate.as_bytes())
            .expect("apply principal candidate");
        assert_eq!(
            outcome.request_reload, reload,
            "{route}/{diagnostics}/{added_principal}"
        );
        assert_eq!(outcome.pending_activation, reload);
        assert_eq!(fs::read_to_string(&path).unwrap(), candidate);
        assert_eq!(
            target.servers[0]
                .credential_admission
                .authority()
                .credentials()
                .len(),
            if reload { 1 } else { 2 },
            "new authority cannot activate ahead of an expanded policy"
        );
        assert_eq!(control.runtime_revision() == before, reload);
        assert_eq!(
            outcome.response["activation"],
            if reload {
                "pending-generation-reload"
            } else {
                "live-update"
            }
        );
        let principal = PrincipalId::parse(added_principal).unwrap();
        if !reload {
            assert_eq!(
                target.servers[0]
                    .peer_diagnostics_principals
                    .allows(&principal),
                diagnostics == "*",
            );
            let CommandConfig::Node(current) = control.store().current_config().command;
            assert_eq!(
                current.product_policy.unwrap().routes[0]
                    .matcher
                    .principals
                    .contains(&principal),
                route == "*",
            );
        }
    }
}

#[tokio::test]
async fn apply_is_cas_persistent_and_requests_a_generation_reload() {
    let (_directory, path, target, control) = target();
    let revision = control.store().revision();
    let status = target.config_status_json().expect("config status");
    assert_eq!(status["desired_revision"], revision.to_string());

    let outcome = target
        .apply_config_document(revision, CONFIG_B.as_bytes())
        .expect("apply valid candidate");
    assert!(outcome.pending_activation);
    assert!(outcome.request_reload);
    assert_eq!(outcome.response["state"], "persisted");
    assert_eq!(
        fs::read_to_string(path).expect("read committed config"),
        CONFIG_B
    );

    let desired = control.store().revision();
    let retry = target
        .apply_config_document(desired, CONFIG_B.as_bytes())
        .expect("retry pending candidate through prior generation");
    assert!(retry.pending_activation);
    assert!(retry.request_reload);
    assert_eq!(retry.response["state"], "persisted");
    assert_eq!(retry.response["active_revision"], revision.to_string());
    assert_eq!(retry.response["pending_revision"], desired.to_string());
    assert_eq!(retry.response["activation"], "pending-generation-reload");

    let candidate_control = control.next_generation();
    let mut candidate_target = target.clone();
    candidate_target.config_control = Some(candidate_control.clone());
    candidate_target.generation = candidate_control.generation();
    let candidate_retry = candidate_target
        .apply_config_document(desired, CONFIG_B.as_bytes())
        .expect("retry pending candidate through candidate generation");
    assert!(candidate_retry.pending_activation);
    assert!(
        !candidate_retry.request_reload,
        "a candidate generation must not request its own retirement"
    );

    let error = target
        .apply_config_document(revision, CONFIG_A.as_bytes())
        .expect_err("stale revision must fail");
    assert_eq!(error.status, 412);

    let waiter_control = control.clone();
    let waiter = tokio::spawn(async move {
        waiter_control.wait_for_reload().await;
    });
    tokio::task::yield_now().await;
    target.request_config_reload();
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("reload notification")
        .expect("reload waiter task");
}

#[test]
fn concurrent_apply_has_one_cas_winner_and_no_losing_sink_side_effect() {
    let (directory, _path, target, control) = target();
    let revision = control.store().revision();
    let first = format!(
        "[logging]\nconsole = false\nfile = \"first.jsonl\"\n{}",
        CONFIG_B
    );
    let second = format!(
        "[logging]\nconsole = false\nfile = \"second.jsonl\"\n{}",
        CONFIG_B.replace("127.0.0.1:1081", "127.0.0.1:1082")
    );
    let barrier = Arc::new(Barrier::new(3));
    let first_target = target.clone();
    let first_barrier = barrier.clone();
    let first_apply = std::thread::spawn(move || {
        first_barrier.wait();
        first_target.apply_config_document(revision, first.as_bytes())
    });
    let second_target = target.clone();
    let second_barrier = barrier.clone();
    let second_apply = std::thread::spawn(move || {
        second_barrier.wait();
        second_target.apply_config_document(revision, second.as_bytes())
    });
    barrier.wait();

    let outcomes = [
        first_apply.join().expect("first apply thread"),
        second_apply.join().expect("second apply thread"),
    ];
    assert_eq!(
        outcomes.iter().filter(|outcome| outcome.is_ok()).count(),
        1,
        "exactly one compare-and-swap apply must commit"
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Err(error) if error.status == 412))
            .count(),
        1,
        "the losing apply must observe a stale revision"
    );
    assert_ne!(
        directory.0.join("first.jsonl").exists(),
        directory.0.join("second.jsonl").exists(),
        "only the committed candidate may create its logging sink"
    );
}

#[test]
fn api_cannot_replace_its_management_authentication_channel() {
    let (_directory, path, target, control) = target();
    let revision = control.store().revision();

    let error = target
        .apply_config_document(revision, CONFIG_WITH_CHANGED_MANAGEMENT.as_bytes())
        .expect_err("management lockout-sensitive fields require local restart");

    assert_eq!(error.status, 409);
    assert_eq!(
        fs::read_to_string(path).expect("read preserved config"),
        CONFIG_A
    );
}

#[test]
fn api_allows_generation_scoped_management_flags() {
    let active = format!(
        r#"
[management]
listen = ["127.0.0.1:7600"]
token = {{ from = "file", path = "{TEST_MANAGEMENT_TOKEN_FILE}" }}
dashboard = false
allow_peer_diagnostics = false
{CONFIG_A}
"#
    );
    let candidate = format!(
        r#"
[management]
listen = ["127.0.0.1:7600"]
token = {{ from = "file", path = "{TEST_MANAGEMENT_TOKEN_FILE}" }}
dashboard = true
allow_peer_diagnostics = true
{CONFIG_A}
"#
    );
    let (_directory, path, target, control) = target_from_document(&active);
    let revision = control.store().revision();

    let outcome = target
        .apply_config_document(revision, candidate.as_bytes())
        .expect("generation-scoped management flags may reload");

    assert!(outcome.pending_activation);
    assert!(outcome.request_reload);
    assert_eq!(outcome.response["state"], "persisted");
    assert_eq!(
        fs::read_to_string(path).expect("read committed config"),
        candidate
    );
}
