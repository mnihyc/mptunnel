use super::*;
use crate::config::CommandConfig;
use crate::product::{
    DnsEgressSpec, DnsUpstreamEndpoint, DnsUpstreamId, DomainName, EgressAction, FlowContext,
    InboundId, InitialDemand, Network, PrincipalId, ProtocolTarget, RouteDisposition, RouteInput,
    RouteMismatch, SourceEndpoint, TargetResolutionMode,
};

const TEST_CERTIFICATE_FILE: &str = "mptunnel-test-certificate.pem";
const TEST_PRIVATE_KEY_FILE: &str = "mptunnel-test-private-key.pem";
const TEST_CREDENTIAL_FILE: &str = "mptunnel-test-credential.key";
const TEST_CREDENTIAL_A_FILE: &str = "mptunnel-test-credential-a.key";
const TEST_CREDENTIAL_B_FILE: &str = "mptunnel-test-credential-b.key";
const TEST_CREDENTIAL_C_FILE: &str = "mptunnel-test-credential-c.key";
const TEST_CREDENTIAL_FED_FILE: &str = "mptunnel-test-credential-fed.key";
const TEST_REFERENCE_CREDENTIAL_FILE: &str = "mpp-credential.key";
const TEST_MANAGEMENT_TOKEN_FILE: &str = "management-token.key";
const TEST_PROXY_PASSWORD_FILE: &str = "proxy-password.key";
const TEST_TRANSPORT_SECRET_FILE: &str = "mptunnel-transport-secret.key";
const TEST_SHORT_TRANSPORT_SECRET_FILE: &str = "mptunnel-short-transport-secret.key";
const TEST_HEX_TEXT_TRANSPORT_SECRET_FILE: &str = "mptunnel-hex-text-transport-secret.key";
const TEST_CREDENTIAL_CATALOG: &str = r#"
[[credentials]]
credential_id = "test-default"
principal_id = "test-peer"
secret = { from = "file", path = "mptunnel-test-credential.key" }

[[credentials]]
credential_id = "test-a"
principal_id = "test-peer"
secret = { from = "file", path = "mptunnel-test-credential-a.key" }

[[credentials]]
credential_id = "test-b"
principal_id = "test-peer"
secret = { from = "file", path = "mptunnel-test-credential-b.key" }

[[credentials]]
credential_id = "test-c"
principal_id = "test-peer"
secret = { from = "file", path = "mptunnel-test-credential-c.key" }

[[credentials]]
credential_id = "test-fed"
principal_id = "test-peer"
secret = { from = "file", path = "mptunnel-test-credential-fed.key" }
"#;

struct TestTlsDirectory {
    path: std::path::PathBuf,
}

impl TestTlsDirectory {
    fn new() -> Self {
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mptunnel-config-file-test-{}-{sequence}",
            std::process::id()
        ));
        std::fs::create_dir(&path).expect("create config-test TLS directory");
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["mptunnel.test".to_string()])
                .expect("generate config-test TLS identity");
        std::fs::write(path.join(TEST_CERTIFICATE_FILE), cert.pem())
            .expect("write config-test certificate");
        std::fs::write(
            path.join(TEST_PRIVATE_KEY_FILE),
            signing_key.serialize_pem(),
        )
        .expect("write config-test private key");
        for (file, secret) in [
            (
                TEST_CREDENTIAL_FILE,
                b"0123456789abcdef0123456789abcdef".as_slice(),
            ),
            (TEST_CREDENTIAL_A_FILE, b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            (TEST_CREDENTIAL_B_FILE, b"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
            (TEST_CREDENTIAL_C_FILE, b"cccccccccccccccccccccccccccccccc"),
            (
                TEST_CREDENTIAL_FED_FILE,
                b"fedcba9876543210fedcba9876543210",
            ),
            (
                TEST_REFERENCE_CREDENTIAL_FILE,
                b"0123456789abcdef0123456789abcdef",
            ),
            (TEST_MANAGEMENT_TOKEN_FILE, b"operator-token-123".as_slice()),
            (TEST_PROXY_PASSWORD_FILE, b"proxy-password".as_slice()),
            (
                TEST_TRANSPORT_SECRET_FILE,
                b"transport-secret-32-bytes-value!",
            ),
            (TEST_SHORT_TRANSPORT_SECRET_FILE, b"too-short"),
            (
                TEST_HEX_TEXT_TRANSPORT_SECRET_FILE,
                b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ),
        ] {
            std::fs::write(path.join(file), secret).expect("write config-test credential");
        }
        Self { path }
    }
}

impl Drop for TestTlsDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn load_config_toml_str(contents: &str) -> Result<AppConfig, ConfigFileError> {
    let directory = TestTlsDirectory::new();
    let document = if contents.contains("[[credentials]]") {
        contents.to_string()
    } else {
        format!("{TEST_CREDENTIAL_CATALOG}\n{contents}")
    };
    super::load_config_toml_str_at(&document, &directory.path)
}

#[test]
fn logging_schema_is_typed_strict_and_config_relative() {
    for (level, expected) in [
        ("off", LogLevel::Off),
        ("error", LogLevel::Error),
        ("warn", LogLevel::Warn),
        ("info", LogLevel::Info),
        ("debug", LogLevel::Debug),
    ] {
        let document = format!(
            "[logging]\nlevel = {level:?}\n{TEST_CREDENTIAL_CATALOG}\n{}",
            managed_tun_document("")
        );
        assert_eq!(
            load_config_toml_str(&document)
                .expect("supported log level")
                .logging
                .level,
            expected
        );
    }

    for level in ["warning", "INFO", "trace", "verbose", ""] {
        let document = format!(
            "[logging]\nlevel = {level:?}\n{TEST_CREDENTIAL_CATALOG}\n{}",
            managed_tun_document("")
        );
        assert!(matches!(
            load_config_toml_str(&document),
            Err(ConfigFileError::Toml(_))
        ));
    }

    for (format, expected) in [("text", LogFormat::Text), ("json", LogFormat::Json)] {
        let document = format!(
            "[logging]\nformat = {format:?}\n{TEST_CREDENTIAL_CATALOG}\n{}",
            managed_tun_document("")
        );
        assert_eq!(
            load_config_toml_str(&document)
                .expect("supported log format")
                .logging
                .format,
            expected
        );
    }

    let directory = TestTlsDirectory::new();
    let document = format!(
        "[logging]\nformat = \"json\"\nconsole = false\nfile = \"logs/mptunnel.jsonl\"\nflow_events = true\n{TEST_CREDENTIAL_CATALOG}\n{}",
        managed_tun_document("")
    );
    let config = super::load_config_toml_str_at(&document, &directory.path)
        .expect("config-relative file logger");
    assert_eq!(
        config.logging.file,
        Some(directory.path.join("logs/mptunnel.jsonl"))
    );
    assert!(config.logging.flow_events);

    for logging in [
        "log_level = \"info\"",
        "[logging]\nconsole = false",
        "[logging]\nfile = \"\"",
        "[logging]\nlevel = \"warn\"\nflow_events = true",
        "[logging]\nunknown = true",
    ] {
        let document = format!(
            "{logging}\n{TEST_CREDENTIAL_CATALOG}\n{}",
            managed_tun_document("")
        );
        assert!(
            load_config_toml_str(&document).is_err(),
            "invalid logging document was accepted: {logging}"
        );
    }
}

#[test]
fn toml_diagnostics_discard_document_values_at_the_parse_boundary() {
    for (canary, document) in [
        (
            "inline-toml-canary",
            "[management]\ntoken = \"inline-toml-canary\"",
        ),
        (
            "multiline-toml-canary",
            "[management]\ntoken = \"\"\"multiline-toml-canary\"\"\"",
        ),
        (
            "ordinary-field-canary",
            "[resources]\nmax_streams = \"ordinary-field-canary\"",
        ),
    ] {
        let error = super::load_config_toml_str_at(document, Path::new("."))
            .expect_err("invalid TOML field type");
        let rendered = error.to_string();
        let debug = format!("{error:?}");
        assert!(rendered.contains("configuration document is invalid"));
        assert!(rendered.contains("line") && rendered.contains("column"));
        assert!(!rendered.contains(canary), "display leaked {canary}");
        assert!(!debug.contains(canary), "debug leaked {canary}");
        assert!(std::error::Error::source(&error).is_none());
    }
}

fn ingress_configs(ingresses: &[LocalIngressConfig]) -> Vec<IngressConfig> {
    ingresses
        .iter()
        .map(|ingress| ingress.config.clone())
        .collect()
}

fn mpp_outbounds(node: &NodeConfig) -> Vec<&MppOutboundConfig> {
    node.outbounds
        .iter()
        .filter_map(|outbound| match outbound {
            OutboundLeafConfig::Mpp { config, .. } => Some(config.as_ref()),
            OutboundLeafConfig::Local { .. } => None,
        })
        .collect()
}

#[test]
fn forwarding_family_is_inferred_and_the_removed_global_switch_is_rejected() {
    let inferred = load_config_toml_str(&managed_tun_document(""))
        .expect("L4 family inferred from TUN inbound");
    let CommandConfig::Node(inferred) = inferred.command;
    assert_eq!(inferred.forwarding_mode, ForwardingMode::L4);

    for removed in ["l4", "l3", "auto"] {
        let document = format!(
            "forwarding_mode = {removed:?}\n{TEST_CREDENTIAL_CATALOG}\n{}",
            managed_tun_document("")
        );
        assert!(matches!(
            load_config_toml_str(&document),
            Err(ConfigFileError::Toml(_))
        ));
    }
}

fn mpp_outbound_security_document(extra_security: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "path-1", endpoint = "quic://127.0.0.1:443" }}]

[outbounds.security]
credential_id = "test-default"
tls_pinned_certificate = {{ from = "file", path = "{TEST_CERTIFICATE_FILE}" }}
{extra_security}

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "edge"
"#,
    )
}

fn mpp_inbound_security_document(extra_security: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }}]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = {{ from = "file", path = "{TEST_CERTIFICATE_FILE}" }}
tls_private_key = {{ from = "file", path = "{TEST_PRIVATE_KEY_FILE}" }}
{extra_security}

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow-restricted"
outbound = "direct"
"#,
    )
}

#[test]
fn auth_freshness_file_value_uses_wire_timestamp_precision() {
    for document in [
        mpp_outbound_security_document("auth_freshness_window_s = 0.5"),
        mpp_inbound_security_document("auth_freshness_window_s = 0.5"),
    ] {
        assert!(matches!(
            load_config_toml_str(&document),
            Err(ConfigFileError::Config(
                ConfigError::AuthFreshnessWindowSubsecond
            ))
        ));
    }
}

#[test]
fn shared_transport_secret_is_optional_distinct_and_strict() {
    let default_name =
        load_config_toml_str(&mpp_outbound_security_document("")).expect("default MPP TLS name");
    let explicit_name = load_config_toml_str(&mpp_outbound_security_document(
        r#"tls_server_name = "mptunnel.example""#,
    ))
    .expect("explicit default MPP TLS name");
    let CommandConfig::Node(default_name) = default_name.command;
    let CommandConfig::Node(explicit_name) = explicit_name.command;
    assert_eq!(
        mpp_outbounds(&default_name)[0].paths[0]
            .tls
            .quic_server_name_text()
            .as_deref(),
        Some(DEFAULT_MPP_TLS_SERVER_NAME)
    );
    assert_eq!(
        mpp_outbounds(&explicit_name)[0].paths[0]
            .tls
            .quic_server_name_text(),
        mpp_outbounds(&default_name)[0].paths[0]
            .tls
            .quic_server_name_text(),
        "omitted MPP TLS name must compile to the documented default"
    );

    let protected = load_config_toml_str(&mpp_outbound_security_document(&format!(
        "transport_secret = {{ from = \"file\", path = {TEST_TRANSPORT_SECRET_FILE:?} }}"
    )))
    .expect("client shared transport secret");
    let CommandConfig::Node(protected) = protected.command;
    assert!(
        !mpp_outbounds(&default_name)[0].paths[0]
            .tls
            .shared_transport_secret_configured()
    );
    assert!(
        mpp_outbounds(&protected)[0].paths[0]
            .tls
            .shared_transport_secret_configured()
    );
    assert!(
        !format!("{:?}", mpp_outbounds(&protected)[0].paths[0].tls)
            .contains("transport-secret-32-bytes-value")
    );

    let server = load_config_toml_str(&mpp_inbound_security_document(&format!(
        "transport_secret = {{ from = \"file\", path = {TEST_TRANSPORT_SECRET_FILE:?} }}"
    )))
    .expect("server shared transport secret");
    let CommandConfig::Node(server) = server.command;
    assert_eq!(server.servers.len(), 1);
    assert!(server.servers[0].tls.shared_transport_secret_configured());

    for file in [
        TEST_SHORT_TRANSPORT_SECRET_FILE,
        TEST_HEX_TEXT_TRANSPORT_SECRET_FILE,
        "missing-transport-secret.key",
    ] {
        let error = load_config_toml_str(&mpp_outbound_security_document(&format!(
            "transport_secret = {{ from = \"file\", path = {file:?} }}"
        )))
        .expect_err("invalid shared transport secret");
        assert!(error.to_string().contains("shared transport secret"));
    }

    for removed in ["tcp_server_public_key_file", "tcp_server_private_key_file"] {
        assert!(matches!(
            load_config_toml_str(&mpp_outbound_security_document(&format!(
                "{removed} = \"obsolete.key\""
            ))),
            Err(ConfigFileError::Toml(_))
        ));
    }
}

#[test]
fn inline_material_sources_build_client_and_server_security() {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64;

    let directory = TestTlsDirectory::new();
    let certificate = BASE64.encode(
        std::fs::read(directory.path.join(TEST_CERTIFICATE_FILE)).expect("read test certificate"),
    );
    let private_key = BASE64.encode(
        std::fs::read(directory.path.join(TEST_PRIVATE_KEY_FILE)).expect("read test private key"),
    );
    let transport = std::fs::read(directory.path.join(TEST_TRANSPORT_SECRET_FILE))
        .expect("read test transport secret");
    let transport_hex = transport
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let transport_base64 = BASE64.encode(&transport);

    let client = format!(
        r#"
[[credentials]]
credential_id = "inline"
principal_id = "inline"
secret = {{ from = "hex", value = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }}

[[local_users]]
name = "local-user"
principal_id = "local-user"
username = "alice"
password = {{ value = "inline-password" }}

[management]
listen = ["127.0.0.1:7600"]
token = {{ from = "raw", value = "inline-token-123" }}

[[inbounds]]
name = "local"
protocol = "mixed"
local_users = ["local-user"]

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }}]

[outbounds.security]
credential_id = "inline"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "base64", value = "{certificate}" }}
transport_secret = {{ from = "hex", value = "{transport_hex}" }}

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "edge"
"#,
    );
    let client = super::load_config_toml_str_at(&client, &directory.path)
        .expect("inline client material sources");
    let CommandConfig::Node(client) = client.command;
    assert!(
        mpp_outbounds(&client)[0].paths[0]
            .tls
            .shared_transport_secret_configured()
    );
    let server = format!(
        r#"
[[credentials]]
credential_id = "inline"
principal_id = "inline"
secret = {{ from = "base64", value = "{credential}" }}

[[inbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }}]

[inbounds.security]
credential_ids = ["inline"]
tls_certificate_chain = {{ from = "base64", value = "{certificate}" }}
tls_private_key = {{ from = "base64", value = "{private_key}" }}
transport_secret = {{ from = "base64", value = "{transport_base64}" }}

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow-restricted"
outbound = "direct"
"#,
        credential = BASE64.encode([0xaa; 32]),
    );
    let server = super::load_config_toml_str_at(&server, &directory.path)
        .expect("inline server material sources");
    let CommandConfig::Node(server) = server.command;
    assert!(server.servers[0].tls.shared_transport_secret_configured());
    assert_eq!(
        mpp_outbounds(&client)[0].security.credential.secret(),
        server.servers[0]
            .security
            .credential_authority
            .credentials()[0]
            .secret(),
        "hex and base64 sources must resolve to the same credential bytes"
    );
}

#[test]
fn material_sources_preserve_trailing_control_bytes_and_reject_removed_schema() {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64;

    let exact_credential = BASE64.encode([vec![b'x'; 31], vec![b'\n']].concat());
    let accepted = format!(
        r#"
[[credentials]]
credential_id = "exact"
principal_id = "exact"
secret = {{ from = "base64", value = "{exact_credential}" }}

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#,
    );
    load_config_toml_str(&accepted).expect("32 exact credential bytes including newline");

    let token_with_newline = BASE64.encode(b"operator-token-123\n");
    let rejected = format!(
        r#"
[management]
listen = ["127.0.0.1:7600"]
token = {{ from = "base64", value = "{token_with_newline}" }}

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#,
    );
    assert!(
        load_config_toml_str(&rejected).is_err(),
        "material resolution must not trim the trailing newline"
    );

    for removed in [
        r#"secret = { from = "environment", variable = "OLD_SECRET" }"#,
        r#"tls_pinned_certificate_file = "old.pem""#,
        r#"transport_secret_file = "old.key""#,
    ] {
        let document = if removed.starts_with("secret") {
            format!(
                r#"
[[credentials]]
credential_id = "old"
principal_id = "old"
{removed}

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#,
            )
        } else {
            mpp_outbound_security_document(removed)
        };
        assert!(
            matches!(
                load_config_toml_str(&document),
                Err(ConfigFileError::Toml(_))
            ),
            "removed material schema was accepted: {removed}"
        );
    }
}

fn local_outbound<'a>(node: &'a NodeConfig, id: &str) -> &'a OutboundConfig {
    node.outbounds
        .iter()
        .find_map(|outbound| match outbound {
            OutboundLeafConfig::Local {
                id: outbound_id,
                config,
                ..
            } if outbound_id.as_str() == id => Some(config),
            OutboundLeafConfig::Mpp { .. } | OutboundLeafConfig::Local { .. } => None,
        })
        .expect("local outbound")
}

fn direct_outbound_document(bind_fields: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"
{bind_fields}

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#,
    )
}

#[test]
fn direct_outbound_source_bindings_parse_with_legacy_compatibility() {
    let load_direct = |bind_fields: &str| {
        let config = load_config_toml_str(&direct_outbound_document(bind_fields))
            .expect("direct outbound source binding");
        let CommandConfig::Node(node) = config.command;
        local_outbound(&node, "direct").clone()
    };

    assert!(matches!(load_direct(""), OutboundConfig::Direct));
    assert!(matches!(
        load_direct(r#"bind_ip = "192.0.2.10""#),
        OutboundConfig::BindSourceIp(std::net::IpAddr::V4(address))
            if address == std::net::Ipv4Addr::new(192, 0, 2, 10)
    ));
    assert!(matches!(
        load_direct(r#"bind_ip = "2001:db8::10""#),
        OutboundConfig::BindSourceIp(std::net::IpAddr::V6(address))
            if address == "2001:db8::10".parse::<std::net::Ipv6Addr>().expect("IPv6")
    ));
    assert!(matches!(
        load_direct(r#"bind_ipv4 = "192.0.2.11""#),
        OutboundConfig::BindSourceIps { ipv4: Some(ipv4), ipv6: None }
            if ipv4 == std::net::Ipv4Addr::new(192, 0, 2, 11)
    ));
    assert!(matches!(
        load_direct(r#"bind_ipv6 = "2001:db8::11""#),
        OutboundConfig::BindSourceIps { ipv4: None, ipv6: Some(ipv6) }
            if ipv6 == "2001:db8::11".parse::<std::net::Ipv6Addr>().expect("IPv6")
    ));
    assert!(matches!(
        load_direct(
            r#"bind_ipv4 = "192.0.2.12"
    bind_ipv6 = "2001:db8::12""#
        ),
        OutboundConfig::BindSourceIps { ipv4: Some(ipv4), ipv6: Some(ipv6) }
            if ipv4 == std::net::Ipv4Addr::new(192, 0, 2, 12)
                && ipv6 == "2001:db8::12".parse::<std::net::Ipv6Addr>().expect("IPv6")
    ));
}

#[test]
fn direct_outbound_source_bindings_reject_ambiguous_or_wrong_family_fields() {
    for bind_fields in [
        r#"bind_ip = "192.0.2.10"
bind_ipv4 = "192.0.2.11""#,
        r#"bind_ip = "2001:db8::10"
bind_ipv6 = "2001:db8::11""#,
        r#"bind_ip = "192.0.2.10"
bind_ipv4 = "192.0.2.11"
bind_ipv6 = "2001:db8::11""#,
    ] {
        assert!(matches!(
            load_config_toml_str(&direct_outbound_document(bind_fields)),
            Err(ConfigFileError::DirectBindFieldConflict)
        ));
    }

    for bind_fields in [
        r#"bind_ipv4 = "2001:db8::10""#,
        r#"bind_ipv6 = "192.0.2.10""#,
    ] {
        assert!(matches!(
            load_config_toml_str(&direct_outbound_document(bind_fields)),
            Err(ConfigFileError::Toml(_))
        ));
    }
}

fn managed_tun_document(host: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "local-tun"
protocol = "tun"
interface_name = "daily0"
ipv4 = "10.88.0.1"
ipv4_prefix = 24
ipv6 = "fd00:88::1"
ipv6_prefix = 64

{host}

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "path-1", endpoint = "quic://127.0.0.1:443" }}]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "file", path = "mptunnel-test-certificate.pem" }}

[routing]

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "edge"
"#
    )
}

fn managed_synthetic_capture_document(host: &str) -> String {
    format!(
        r#"
[dns]
default = "secure"

[[dns.synthetic_capture]]
name = "vpn-capture"
ipv4_pool = "198.18.0.0/16"
capacity = 4096
answer_ttl_s = 30
recovery_ttl_s = 120

[[dns.servers]]
name = "dot"
protocol = "dot"
address = "1.1.1.1:853"
tls_name = "cloudflare-dns.com"

[[dns.policies]]
name = "secure"
servers = ["dot"]
security = "require-encrypted"
synthetic_capture = "vpn-capture"

{}
"#,
        managed_tun_document(host)
    )
}

fn dual_synthetic_capture_dns() -> &'static str {
    r#"
[dns]
default = "capture-a-policy"

[[dns.servers]]
name = "system"
protocol = "system"

[[dns.synthetic_capture]]
name = "capture-a"
ipv4_pool = "198.18.0.0/24"
capacity = 128
answer_ttl_s = 30
recovery_ttl_s = 120

[[dns.synthetic_capture]]
name = "capture-b"
ipv4_pool = "198.18.1.0/24"
capacity = 128
answer_ttl_s = 30
recovery_ttl_s = 120

[[dns.policies]]
name = "capture-a-policy"
servers = ["system"]
synthetic_capture = "capture-a"

[[dns.policies]]
name = "capture-b-policy"
servers = ["system"]
synthetic_capture = "capture-b"
"#
}

fn only_tun(node: &NodeConfig) -> &crate::ingress::tun::TunL4Config {
    let [
        LocalIngressConfig {
            config: IngressConfig::TunL4(tun),
            ..
        },
    ] = node.local_ingresses.as_slice()
    else {
        panic!("expected one TUN ingress");
    };
    tun
}

#[test]
fn toml_tun_host_defaults_to_external_manual_ownership() {
    let config = load_config_toml_str(&managed_tun_document("")).expect("external TUN config");
    let CommandConfig::Node(node) = config.command;
    let tun = only_tun(&node);

    assert!(matches!(
        tun.host,
        crate::ingress::tun::TunHostConfig::External
    ));
    assert_eq!(tun.compile_managed_vpn().expect("compile"), None);
}

#[test]
fn toml_managed_full_vpn_nests_optional_linux_policy_fields() {
    let config = load_config_toml_str(&managed_tun_document(
        r#"
[inbounds.host]
mode = "managed"
route_mode = "full"
exclude_cidrs = ["192.168.0.9/16"]
local_lan = true
dns_listeners = ["10.88.0.53", "fd00:88::53"]

[inbounds.host.linux]
route_table = 51821
native_rule_priority = 9997
capture_rule_priority = 9998
socket_mark = 1297106006
"#,
    ))
    .expect("managed full VPN config");
    let CommandConfig::Node(node) = config.command;
    let tun = only_tun(&node);
    let linux = tun
        .managed_vpn()
        .expect("managed policy")
        .platform
        .linux
        .expect("nested Linux tuning");
    assert_eq!(linux.route_table(), 51_821);
    assert_eq!(linux.native_rule_priority(), 9_997);
    assert_eq!(linux.capture_rule_priority(), 9_998);
    assert_eq!(linux.socket_mark().get(), 1_297_106_006);

    let portable = tun
        .compile_managed_vpn()
        .expect("compile")
        .expect("managed");

    assert_eq!(tun.interface_name.as_deref(), Some("daily0"));
    assert_eq!(portable.route_mode(), &crate::platform::RouteMode::Full);
    assert_eq!(
        portable.excludes(),
        &["192.168.0.0/16".parse().expect("canonical exclude")]
    );
    assert!(portable.local_lan());
    assert_eq!(
        portable.dns().expect("DNS capture").servers(),
        &[
            "10.88.0.53".parse::<std::net::IpAddr>().expect("IPv4 DNS"),
            "fd00:88::53".parse::<std::net::IpAddr>().expect("IPv6 DNS"),
        ]
    );
}

#[test]
fn toml_managed_split_vpn_requires_and_canonicalizes_includes() {
    let config = load_config_toml_str(&managed_tun_document(
        r#"
[inbounds.host]
mode = "managed"
route_mode = "split"
include_cidrs = ["10.1.2.3/8", "2001:db8:1::1/32"]
exclude_cidrs = ["10.9.8.7/16"]
"#,
    ))
    .expect("managed split VPN config");
    let CommandConfig::Node(node) = config.command;
    let tun = only_tun(&node);
    assert!(
        tun.managed_vpn()
            .expect("managed policy")
            .platform
            .linux
            .is_none(),
        "portable policy should not synthesize a Linux override"
    );
    let platform = tun
        .compile_managed_vpn()
        .expect("compile")
        .expect("managed");

    assert_eq!(
        platform.route_mode(),
        &crate::platform::RouteMode::Split(vec![
            "10.0.0.0/8".parse().expect("IPv4 include"),
            "2001:db8::/32".parse().expect("IPv6 include"),
        ])
    );
    assert_eq!(
        platform.excludes(),
        &["10.9.0.0/16".parse().expect("exclude")]
    );
    assert!(platform.dns().is_none());
}

#[test]
fn managed_vpn_must_capture_and_must_not_exclude_synthetic_capture_pools() {
    let valid = load_config_toml_str(&managed_synthetic_capture_document(
        r#"
[inbounds.host]
mode = "managed"
route_mode = "split"
include_cidrs = ["198.18.0.0/16"]
"#,
    ));
    assert!(
        valid.is_ok(),
        "captured synthetic capture pool should compile: {valid:?}"
    );

    let missing = load_config_toml_str(&managed_synthetic_capture_document(
        r#"
[inbounds.host]
mode = "managed"
route_mode = "split"
include_cidrs = ["10.0.0.0/8"]
"#,
    ))
    .expect_err("uncaptured synthetic capture pool must fail closed");
    assert!(matches!(
        missing,
        ConfigFileError::Config(ConfigError::DnsPolicy(message))
            if message.contains("does not capture DNS synthetic-capture pool")
    ));

    let excluded = load_config_toml_str(&managed_synthetic_capture_document(
        r#"
[inbounds.host]
mode = "managed"
route_mode = "split"
include_cidrs = ["198.18.0.0/16"]
exclude_cidrs = ["198.18.0.0/24"]
"#,
    ))
    .expect_err("excluded synthetic capture pool must fail closed");
    assert!(matches!(
        excluded,
        ConfigFileError::Config(ConfigError::DnsPolicy(message))
            if message.contains("overlaps a managed VPN exclude")
    ));
}

#[test]
fn toml_managed_vpn_rejects_unknown_fields_and_invalid_policy() {
    let unknown = toml::from_str::<TunHostFileConfig>(
        r#"
mode = "managed"
route_mode = "full"
dns_listeners = ["10.88.0.53"]
auto_route = true
"#,
    );
    assert!(unknown.is_err(), "unknown host field must be rejected");

    let zero_mark = toml::from_str::<TunHostFileConfig>(
        r#"
mode = "managed"
route_mode = "full"
dns_listeners = ["10.88.0.53"]

[linux]
socket_mark = 0
"#,
    )
    .expect("file shape");
    assert!(matches!(
        zero_mark.into_config(),
        Err(ConfigFileError::ManagedVpnValue(message)) if message.contains("nonzero")
    ));
}

#[test]
fn toml_managed_vpn_rejects_legacy_mode_and_flat_linux_tuning() {
    for unsupported_mode in ["managed-linux", "android"] {
        let document = format!(
            r#"
mode = "{unsupported_mode}"
route_mode = "full"
dns_listeners = ["10.88.0.53"]
"#
        );
        assert!(
            toml::from_str::<TunHostFileConfig>(&document).is_err(),
            "{unsupported_mode} must not alias process-managed host ownership"
        );
    }

    let flat_linux = toml::from_str::<TunHostFileConfig>(
        r#"
mode = "managed"
route_mode = "full"
dns_listeners = ["10.88.0.53"]
route_table = 51821
"#,
    );
    assert!(
        flat_linux.is_err(),
        "Linux tuning must remain nested below the portable policy"
    );
}

#[test]
fn toml_managed_full_vpn_rejects_split_only_includes() {
    let host = toml::from_str::<TunHostFileConfig>(
        r#"
mode = "managed"
route_mode = "full"
include_cidrs = ["10.0.0.0/8"]
dns_listeners = ["10.88.0.53"]
"#,
    )
    .expect("file shape");

    assert!(matches!(
        host.into_config(),
        Err(ConfigFileError::ManagedVpnValue(message))
            if message.contains("full VPN cannot set include_cidrs")
    ));
}

#[test]
fn dns_file_config_exposes_tagged_transport_bounds_and_ttl_caps() {
    let file: DnsFileConfig = toml::from_str(
        r#"
default = "default"

[[servers]]
name = "v4"
protocol = "udp-tcp"
address = "1.1.1.1:53"

[[servers]]
name = "v6"
protocol = "udp-tcp"
address = "[2606:4700:4700::1111]:53"

[[policies]]
name = "default"
servers = ["v4", "v6"]
override_records = ["router-home"]
family = "ipv6-and-ipv4"
strategy = "race"
fallback_s = 0.05
answer_cidrs = ["192.0.2.0/24", "2001:db8::/32"]
query = { timeout_s = 1.5, inflight = 32, answers = 24 }
cache = { entries = 2048, positive_ttl_s = 120, negative_ttl_s = 15, stale_s = 45, prefetch_s = 12 }

[[override_records]]
name = "router-home"
domain = "router.home.arpa"
addresses = ["192.0.2.1", "2001:db8::1"]
"#,
    )
    .expect("DNS file config");
    let outbounds = ParsedOutbounds {
        leaves: HashMap::new(),
        balancers: HashMap::new(),
        order: Vec::new(),
        balancer_order: Vec::new(),
        explicit_mpp_performance: HashSet::new(),
    };
    let config = file.into_config(1, &outbounds).expect("DNS config");
    let compiled = config.compile().expect("compiled DNS");
    let default = crate::product::DnsPlanId::parse("default").expect("plan ID");
    let plan = compiled.plan(&default).expect("default plan");

    assert_eq!(config.generation, 1);
    assert_eq!(compiled.bootstrap_endpoints().count(), 2);
    assert_eq!(plan.ip_strategy(), DnsIpStrategy::Ipv6AndIpv4);
    assert_eq!(
        plan.upstream_strategy(),
        DnsUpstreamStrategy::Race {
            fallback_delay: Duration::from_millis(50)
        }
    );
    assert_eq!(
        plan.expected_cidrs(),
        &[
            "192.0.2.0/24".parse().expect("IPv4 CIDR"),
            "2001:db8::/32".parse().expect("IPv6 CIDR")
        ]
    );
    assert_eq!(plan.limits().lookup_timeout, Duration::from_millis(1_500));
    assert_eq!(plan.limits().cache_capacity, 2_048);
    assert_eq!(plan.limits().max_inflight, 32);
    assert_eq!(plan.limits().max_answers, 24);
    assert_eq!(
        plan.limits().positive_ttl_cap,
        Duration::from_millis(120_000)
    );
    assert_eq!(
        plan.limits().negative_ttl_cap,
        Duration::from_millis(15_000)
    );
    assert_eq!(plan.limits().stale_if_error, Duration::from_millis(45_000));
    assert_eq!(plan.limits().prefetch_max, Duration::from_millis(12_000));
    assert_eq!(
        compiled
            .override_record_for_plan(
                &default,
                &DomainName::parse("router.home.arpa").expect("host")
            )
            .expect("compiled override record")
            .addresses()
            .as_ref(),
        &[
            "192.0.2.1".parse::<IpAddr>().expect("IPv4"),
            "2001:db8::1".parse::<IpAddr>().expect("IPv6")
        ]
    );
}

#[test]
fn dns_file_schema_accepts_every_canonical_server_protocol() {
    let file: DnsFileConfig = toml::from_str(
        r#"
default = "all"

[[servers]]
name = "system"
protocol = "system"

[[servers]]
name = "udp"
protocol = "udp"
address = "1.1.1.1:53"

[[servers]]
name = "tcp"
protocol = "tcp"
address = "1.0.0.1:53"

[[servers]]
name = "udp-tcp"
protocol = "udp-tcp"
address = "9.9.9.9:53"

[[servers]]
name = "dot"
protocol = "dot"
address = "9.9.9.9:853"
tls_name = "dns.quad9.net"

[[servers]]
name = "doh"
protocol = "doh"
address = "1.1.1.1:443"
tls_name = "cloudflare-dns.com"
path = "/dns-query"

[[servers]]
name = "doq"
protocol = "doq"
address = "1.1.1.1:853"
tls_name = "cloudflare-dns.com"

[[policies]]
name = "all"
servers = ["system", "udp", "tcp", "udp-tcp", "dot", "doh", "doq"]
"#,
    )
    .expect("canonical DNS schema");
    let compiled = file
        .into_config(
            1,
            &ParsedOutbounds {
                leaves: HashMap::new(),
                balancers: HashMap::new(),
                order: Vec::new(),
                balancer_order: Vec::new(),
                explicit_mpp_performance: HashSet::new(),
            },
        )
        .expect("canonical DNS config")
        .compile()
        .expect("compiled canonical DNS config");
    let protocols = compiled
        .upstreams()
        .map(|server| server.endpoint().transport())
        .collect::<HashSet<_>>();
    assert_eq!(
        protocols,
        HashSet::from([
            crate::product::DnsTransport::System,
            crate::product::DnsTransport::Udp,
            crate::product::DnsTransport::Tcp,
            crate::product::DnsTransport::UdpTcp,
            crate::product::DnsTransport::Tls,
            crate::product::DnsTransport::Https,
            crate::product::DnsTransport::Quic,
        ])
    );
}

#[test]
fn dns_file_schema_rejects_removed_names_and_invalid_field_applicability() {
    for removed in [
        r#"generation = 7"#,
        r#"default_dns_plan = "default""#,
        r#"upstreams = []"#,
        r#"plans = []"#,
        r#"hosts = []"#,
        r#"fake_dns = {}"#,
        r#"records = []"#,
        r#"override = {}"#,
        r#"servers = [{ name = "old", transport = "udp", bootstrap = "1.1.1.1:53" }]"#,
        r#"policies = [{ name = "default", servers = ["system"], lookup_timeout_ms = 5000 }]"#,
        r#"rules = [{ name = "old", exact = "example.test", dns_plan = "default" }]"#,
    ] {
        assert!(
            toml::from_str::<DnsFileConfig>(removed).is_err(),
            "removed DNS field unexpectedly parsed: {removed}"
        );
    }

    for invalid in [
        r#"
default = "default"
[[servers]]
name = "system"
protocol = "system"
address = "1.1.1.1:53"
[[policies]]
name = "default"
servers = ["system"]
"#,
        r#"
default = "default"
[[servers]]
name = "udp"
protocol = "udp"
address = "1.1.1.1:53"
tls_name = "cloudflare-dns.com"
[[policies]]
name = "default"
servers = ["udp"]
"#,
        r#"
default = "default"
[[servers]]
name = "doh"
protocol = "doh"
address = "1.1.1.1:443"
tls_name = "cloudflare-dns.com"
[[policies]]
name = "default"
servers = ["doh"]
"#,
        r#"
default = "default"
[[servers]]
name = "system"
protocol = "system"
[[policies]]
name = "default"
servers = ["system"]
strategy = "race"
"#,
    ] {
        let parsed = toml::from_str::<DnsFileConfig>(invalid).expect("valid TOML shape");
        assert!(
            parsed
                .into_config(
                    1,
                    &ParsedOutbounds {
                        leaves: HashMap::new(),
                        balancers: HashMap::new(),
                        order: Vec::new(),
                        balancer_order: Vec::new(),
                        explicit_mpp_performance: HashSet::new(),
                    }
                )
                .is_err(),
            "invalid DNS field combination unexpectedly compiled: {invalid}"
        );
    }
}

#[test]
fn dns_file_config_strictly_compiles_doq_and_synthetic_capture() {
    let file: DnsFileConfig = toml::from_str(
        r#"
default = "secure"

[[synthetic_capture]]
name = "vpn-capture"
ipv4_pool = "198.18.0.0/16"
ipv6_pool = "fd00:4d50::/112"
capacity = 4096
answer_ttl_s = 30
recovery_ttl_s = 120

[[servers]]
name = "doq"
protocol = "doq"
address = "1.1.1.1:853"
tls_name = "cloudflare-dns.com"

[[policies]]
name = "secure"
servers = ["doq"]
security = "require-encrypted"
synthetic_capture = "vpn-capture"
"#,
    )
    .expect("strict DoQ/synthetic capture file");
    let config = file
        .into_config(
            1,
            &ParsedOutbounds {
                leaves: HashMap::new(),
                balancers: HashMap::new(),
                order: Vec::new(),
                balancer_order: Vec::new(),
                explicit_mpp_performance: HashSet::new(),
            },
        )
        .expect("DoQ/synthetic capture config");
    let compiled = config.compile().expect("compiled DoQ/synthetic capture");
    let doq = compiled
        .upstream(&crate::product::DnsUpstreamId::parse("doq").expect("upstream"))
        .expect("DoQ upstream");
    assert_eq!(
        doq.endpoint().transport(),
        crate::product::DnsTransport::Quic
    );
    let fake = compiled
        .synthetic_capture(
            &crate::product::DnsSyntheticCaptureId::parse("vpn-capture").expect("capture"),
        )
        .expect("synthetic capture policy");
    assert_eq!(fake.max_entries, 4096);
    assert_eq!(fake.answer_ttl, Duration::from_secs(30));
    assert_eq!(fake.recovery_ttl, Duration::from_secs(120));

    let invalid_pool = toml::from_str::<DnsFileConfig>(
        r#"
default = "default"
[[synthetic_capture]]
name = "bad-pool"
ipv4_pool = "203.0.113.0/24"
capacity = 32
answer_ttl_s = 30
recovery_ttl_s = 120
[[servers]]
name = "system"
protocol = "system"
[[policies]]
name = "default"
servers = ["system"]
synthetic_capture = "bad-pool"
"#,
    )
    .expect("file shape")
    .into_config(
        1,
        &ParsedOutbounds {
            leaves: HashMap::new(),
            balancers: HashMap::new(),
            order: Vec::new(),
            balancer_order: Vec::new(),
            explicit_mpp_performance: HashSet::new(),
        },
    )
    .expect_err("public synthetic capture pool must fail closed");
    assert!(matches!(
        invalid_pool,
        ConfigFileError::DnsPolicy(message)
            if message.contains("198.18.0.0/15")
    ));

    let invalid_doq_path = toml::from_str::<DnsFileConfig>(
        r#"
default = "default"
[[servers]]
name = "doq"
protocol = "doq"
address = "1.1.1.1:853"
tls_name = "cloudflare-dns.com"
path = "/dns-query"
[[policies]]
name = "default"
servers = ["doq"]
"#,
    )
    .expect("file shape")
    .into_config(
        1,
        &ParsedOutbounds {
            leaves: HashMap::new(),
            balancers: HashMap::new(),
            order: Vec::new(),
            balancer_order: Vec::new(),
            explicit_mpp_performance: HashSet::new(),
        },
    )
    .expect_err("DoQ must reject HTTP path");
    assert!(matches!(
        invalid_doq_path,
        ConfigFileError::DnsValue(message) if message.contains("does not accept an HTTP path")
    ));
}

#[test]
fn routed_dot_accepts_only_a_literal_proxy_control_endpoint() {
    let literal = load_config_toml_str(
        r#"
[dns]
default = "secure"

[[dns.servers]]
name = "dot"
protocol = "dot"
address = "1.1.1.1:853"
tls_name = "cloudflare-dns.com"
outbound = "proxy"

[[dns.policies]]
name = "secure"
servers = ["dot"]
security = "require-encrypted"

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "proxy"
protocol = "socks5"
endpoint = "127.0.0.1:1080"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "proxy"
"#,
    );
    assert!(
        literal.is_ok(),
        "literal proxy should be DNS-independent: {literal:?}"
    );

    let named = load_config_toml_str(
        r#"
[dns]
default = "secure"

[[dns.servers]]
name = "dot"
protocol = "dot"
address = "1.1.1.1:853"
tls_name = "cloudflare-dns.com"
outbound = "proxy"

[[dns.policies]]
name = "secure"
servers = ["dot"]
security = "require-encrypted"

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "proxy"
protocol = "socks5"
endpoint = "proxy.example:1080"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "proxy"
"#,
    )
    .expect_err("a proxy hostname would recursively require DNS");
    assert!(matches!(
        named,
        ConfigFileError::DnsPolicy(message) if message.contains("DNS-dependent outbound proxy")
    ));
}

#[test]
fn routed_dns_capabilities_do_not_overstate_udp_support() {
    let error = load_config_toml_str(
        r#"
[dns]
default = "plain"

[[dns.servers]]
name = "udp"
protocol = "udp"
address = "1.1.1.1:53"
outbound = "proxy"

[[dns.policies]]
name = "plain"
servers = ["udp"]

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "proxy"
protocol = "socks5"
endpoint = "127.0.0.1:1080"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "proxy"
"#,
    )
    .expect_err("UDP DNS has no routed datagram connector yet");
    assert!(matches!(
        error,
        ConfigFileError::DnsPolicy(message)
            if message.to_ascii_lowercase().contains("requires udp") && message.contains("proxy")
    ));
}

#[test]
fn routed_doh_accepts_a_literal_mpp_carrier_inventory() {
    let config = load_config_toml_str(
        r#"
[dns]
default = "secure"

[[dns.servers]]
name = "doh"
protocol = "doh"
address = "1.1.1.1:443"
tls_name = "cloudflare-dns.com"
path = "/dns-query"
outbound = "edge"

[[dns.policies]]
name = "secure"
servers = ["doh"]
security = "require-encrypted"

[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "edge"
"#,
    );
    assert!(
        config.is_ok(),
        "literal MPP carriers should be DNS-independent: {config:?}"
    );
}

#[test]
fn proxy_auth_file_debug_redacts_password() {
    let auth: OutboundProxyAuthFileConfig = toml::from_str(
        r#"username = "alice"
password = { from = "raw", value = "do-not-print-secret" }"#,
    )
    .expect("proxy auth material source");

    let debug = format!("{auth:?}");
    assert!(debug.contains("alice"));
    assert!(!debug.contains("do-not-print-secret"));
}

#[test]
fn named_local_users_resolve_secret_references_and_map_to_product_principals() {
    let config = load_config_toml_str(
        r#"
[[local_users]]
name = "phone-login"
principal_id = "family"
username = "mobile-user"
password = { from = "file", path = "proxy-password.key" }

[[inbounds]]
name = "local"
protocol = "socks5"
local_users = ["phone-login"]

[inbounds.admission]
max_connections = 40
max_connections_per_source = 20
max_connections_per_principal = 10
handshake_timeout_s = 5

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "edge"
"#,
    )
    .expect("named local user config");

    let CommandConfig::Node(node) = config.command;
    let IngressConfig::Socks5 {
        proxy_auth,
        admission,
        ..
    } = &node.local_ingresses[0].config
    else {
        panic!("expected SOCKS5 inbound");
    };
    assert_eq!(proxy_auth.user_count(), 1);
    assert_eq!(
        proxy_auth
            .authenticate("mobile-user", "proxy-password")
            .expect("authenticated principal")
            .as_str(),
        "family"
    );
    assert!(proxy_auth.authenticate("mobile-user", "wrong").is_none());
    assert_eq!(admission.max_connections(), 40);
    assert_eq!(admission.max_connections_per_source(), 20);
    assert_eq!(admission.max_connections_per_principal(), 10);
    assert_eq!(admission.handshake_timeout(), Duration::from_secs(5));
    assert!(!format!("{proxy_auth:?}").contains("mobile-user"));
    assert!(!format!("{proxy_auth:?}").contains("proxy-password"));
}

#[test]
fn resource_file_config_derives_path_flight_from_reinjection_envelope() {
    let limits = ResourceFileConfig {
        max_repair_bytes: Some(128 * 1024 * 1024),
        ..ResourceFileConfig::default()
    }
    .into_limits();

    assert_eq!(limits.max_repair_bytes, 128 * 1024 * 1024);
    assert_eq!(limits.max_path_flight_bytes, limits.max_repair_bytes);
    assert_eq!(
        limits.max_quic_loss_journal_bytes,
        ResourceLimits::default().max_quic_loss_journal_bytes,
        "payload flight must not implicitly change the independent metadata ceiling",
    );
}

#[test]
fn resource_file_config_preserves_explicit_quic_loss_journal_limit() {
    for bytes in [0, 7 * 1024 * 1024] {
        let config: ResourceFileConfig =
            toml::from_str(&format!("max_quic_loss_journal_bytes = {bytes}"))
                .expect("explicit QUIC loss journal byte ceiling");
        let limits = config.into_limits();
        limits.validate().expect("independent metadata limit");
        assert_eq!(limits.max_quic_loss_journal_bytes, bytes);
        assert_eq!(
            crate::mux::MuxLimits::from(limits).max_quic_loss_journal_bytes,
            bytes,
        );
    }
}

#[test]
fn response_prefetch_resource_is_optional_and_rejects_zero() {
    assert_eq!(
        ResourceFileConfig::default()
            .into_limits()
            .max_response_prefetch_bytes,
        None,
        "omission adds no response-source staging cap",
    );

    let explicit: ResourceFileConfig = toml::from_str("max_response_prefetch_bytes = 1048576")
        .expect("positive response prefetch resource");
    let limits = explicit.into_limits();
    assert_eq!(limits.max_response_prefetch_bytes, Some(1_048_576));
    limits.validate().expect("positive byte ceiling");

    let zero: ResourceFileConfig = toml::from_str("max_response_prefetch_bytes = 0")
        .expect("zero parses before resource validation");
    assert_eq!(
        zero.into_limits().validate(),
        Err(crate::performance::ResourceLimitError::MaxResponsePrefetchBytesZero)
    );
}

#[test]
fn resource_file_config_derives_payload_and_chunk_from_frame_envelope() {
    let limits = ResourceFileConfig {
        max_frame_bytes: Some(4096),
        ..ResourceFileConfig::default()
    }
    .into_limits();

    // The full-size repeated record includes the eight-byte probe ID.
    assert_eq!(limits.max_payload_bytes, 4096 - 38);
    assert_eq!(limits.max_reliable_relay_chunk_bytes, 4096 - 38);
}

#[test]
fn resource_file_config_exposes_sparse_node_limits() {
    let limits = ResourceFileConfig {
        max_reinjection_cache_chunks: Some(101),
        max_reorder_buffer_chunks: Some(102),
        max_retained_receive_ranges: Some(103),
        ..ResourceFileConfig::default()
    }
    .into_limits();

    assert_eq!(limits.max_reinjection_cache_chunks, 101);
    assert_eq!(limits.max_reorder_buffer_chunks, 102);
    assert_eq!(limits.max_retained_receive_ranges, 103);
}

#[test]
fn tun_l3_toml_compiles_client_binding_and_server_address_plan() {
    let document = format!(
        "{TEST_CREDENTIAL_CATALOG}\n{}",
        r#"
[flow]
optional_reinjection_budget_percent = 17
quic_loss_compensation_percent = 6.25

[[inbounds]]
name = "packet-client"
protocol = "tun-l3"
outbound = "edge"
interface_name = "mptun-client"

[[inbounds]]
name = "packet-server"
protocol = "mpp-l3"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }, { name = "path-2", endpoint = "quic://127.0.0.1:7443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[inbounds.tun_l3]
interface_name = "mptun-server"
ipv4_pool = "10.88.0.0/24"
ipv4 = "10.88.0.1"
mtu = 1400

[[inbounds.tun_l3.allocations]]
principal_id = "test-peer"
ipv4 = "10.88.0.2"
allowed_ips = ["192.168.50.0/24"]

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }, { name = "path-2", endpoint = "quic://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "direct"
protocol = "direct"
"#
    );
    let config = load_config_toml_str(&document).expect("TUN-L3 client and server configuration");

    let CommandConfig::Node(node) = config.command;
    assert_eq!(node.forwarding_mode, ForwardingMode::L3);
    let [client] = node.tun_l3_ingresses.as_slice() else {
        panic!("expected one TUN-L3 client ingress");
    };
    assert_eq!(client.name, "packet-client");
    assert_eq!(client.config.outbound.as_str(), "edge");
    assert_eq!(
        client.config.interface_name.as_deref(),
        Some("mptun-client")
    );

    let [server] = node.servers.as_slice() else {
        panic!("expected one MPP server inbound");
    };
    assert_eq!(server.performance.optional_reinjection_budget_percent, 17);
    assert_eq!(
        server.paths[1]
            .spec
            .metadata
            .loss_compensation
            .expect("MPP-L3 inbound inherits flow QUIC loss policy")
            .ppm(),
        62_500
    );
    assert_eq!(
        mpp_outbounds(&node)[0]
            .performance
            .optional_reinjection_budget_percent,
        17
    );
    assert_eq!(
        mpp_outbounds(&node)[0].paths[1]
            .spec
            .metadata
            .loss_compensation
            .expect("TUN-L3 outbound inherits flow QUIC loss policy")
            .ppm(),
        62_500
    );
    let plan = server.tun_l3.as_ref().expect("server TUN-L3 plan");
    assert_eq!(plan.interface_name(), Some("mptun-server"));
    assert_eq!(
        plan.ipv4_pool(),
        Some("10.88.0.0/24".parse().expect("pool"))
    );
    assert_eq!(plan.ipv4(), Some("10.88.0.1".parse().expect("address")));
    assert_eq!(plan.mtu(), 1400);
    let principal = PrincipalId::parse("test-peer").expect("principal");
    let allocation = plan.peer(&principal).expect("peer allocation");
    assert_eq!(
        allocation.ipv4(),
        Some("10.88.0.2".parse().expect("address"))
    );
    assert_eq!(
        allocation.allowed_ips(),
        &["192.168.50.0/24".parse().expect("allowed prefix")]
    );
}

#[test]
fn inferred_forwarding_family_requires_or_forbids_the_routing_section() {
    let missing_l4_routing = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"
"#,
    );
    assert!(matches!(
        missing_l4_routing,
        Err(ConfigFileError::L4RoutingSectionRequired)
    ));

    let l3_with_empty_routing = load_config_toml_str(
        r#"
[[inbounds]]
name = "packet-client"
protocol = "tun-l3"
outbound = "edge"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
"#,
    );
    assert!(matches!(
        l3_with_empty_routing,
        Err(ConfigFileError::L3RoutingSectionForbidden)
    ));
}

#[test]
fn mpp_l3_schema_is_distinct_and_l4_only_fields_are_rejected() {
    let legacy_nested_l3 = load_config_toml_str(
        r#"
[[inbounds]]
name = "packet-server"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[inbounds.tun_l3]
ipv4_pool = "10.88.0.0/24"
ipv4 = "10.88.0.1"
"#,
    );
    assert!(matches!(legacy_nested_l3, Err(ConfigFileError::Toml(_))));

    let l3_with_performance = load_config_toml_str(
        r#"
[[inbounds]]
name = "packet-server"
protocol = "mpp-l3"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[inbounds.performance]
optional_reinjection_budget_percent = 1

[inbounds.tun_l3]
ipv4_pool = "10.88.0.0/24"
ipv4 = "10.88.0.1"

[[inbounds.tun_l3.allocations]]
principal_id = "test-peer"
ipv4 = "10.88.0.2"
"#,
    );
    assert!(matches!(l3_with_performance, Err(ConfigFileError::Toml(_))));
}

#[test]
fn l3_admission_and_bound_outbound_performance_are_strict() {
    let l4_admission = load_config_toml_str(
        r#"
[admission]
max_live_flows = 1

[[inbounds]]
name = "packet-client"
protocol = "tun-l3"
outbound = "edge"
"#,
    );
    assert!(matches!(
        l4_admission,
        Err(ConfigFileError::L3AdmissionField("max_live_flows"))
    ));

    let explicit_performance = load_config_toml_str(
        r#"
[[inbounds]]
name = "packet-client"
protocol = "tun-l3"
outbound = "edge"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[outbounds.performance]
"#,
    );
    assert!(matches!(
        explicit_performance,
        Err(ConfigFileError::TunL3OutboundPerformance(name)) if name == "edge"
    ));
}

#[test]
fn inbound_peer_diagnostics_selector_is_explicit_and_principal_scoped() {
    let document = |selector: Option<&str>| {
        format!(
            r#"
[admission]
max_dns_work = 1

[[inbounds]]
name = "packet-server"
protocol = "mpp-l3"
paths = [{{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }}]
{}

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = {{ from = "file", path = "mptunnel-test-certificate.pem" }}
tls_private_key = {{ from = "file", path = "mptunnel-test-private-key.pem" }}

[inbounds.tun_l3]
ipv4_pool = "10.88.0.0/24"
ipv4 = "10.88.0.1"

[[inbounds.tun_l3.allocations]]
principal_id = "test-peer"
ipv4 = "10.88.0.2"
"#,
            selector.unwrap_or_default()
        )
    };
    let principal = PrincipalId::parse("test-peer").expect("principal");
    let other = PrincipalId::parse("later-peer").expect("principal");

    let config = load_config_toml_str(&document(Some(
        "peer_diagnostics_principal_ids = [\"test-peer\"]",
    )))
    .expect("concrete diagnostics principal");
    assert_eq!(config.admission.max_dns_work, 1);
    assert_eq!(config.admission.max_concurrent_work, 1);
    let CommandConfig::Node(node) = config.command;
    let policy = &node.servers[0].peer_diagnostics_principals;
    assert!(policy.allows(&principal));
    assert!(!policy.allows(&other));

    let config = load_config_toml_str(&document(Some("peer_diagnostics_principal_ids = \"*\"")))
        .expect("wildcard diagnostics principals");
    let CommandConfig::Node(node) = config.command;
    assert!(node.servers[0].peer_diagnostics_principals.allows(&other));

    let config = load_config_toml_str(&document(None)).expect("omitted diagnostics principals");
    let CommandConfig::Node(node) = config.command;
    assert!(
        !node.servers[0]
            .peer_diagnostics_principals
            .allows(&principal)
    );

    let unknown = load_config_toml_str(&document(Some(
        "peer_diagnostics_principal_ids = [\"missing-peer\"]",
    )));
    assert!(matches!(unknown, Err(ConfigFileError::NameSelector(_))));
}

#[test]
fn inferred_forwarding_family_rejects_mixed_l4_and_l3_inbounds() {
    let managed_host = r#"
[inbounds.host]
mode = "managed"
route_mode = "full"
dns_listeners = ["10.88.0.53"]
"#;
    let client = format!(
        "{}\n{}",
        managed_tun_document(managed_host),
        r#"
[[inbounds]]
name = "packet-client"
protocol = "tun-l3"
outbound = "edge"
"#
    );
    assert!(matches!(
        load_config_toml_str(&client),
        Err(ConfigFileError::MixedForwardingFamilies)
    ));

    let server = format!(
        "{}\n{}",
        managed_tun_document(managed_host),
        r#"
[[inbounds]]
name = "packet-server"
protocol = "mpp-l3"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[inbounds.tun_l3]
ipv4_pool = "10.89.0.0/24"
ipv4 = "10.89.0.1"

[[inbounds.tun_l3.allocations]]
principal_id = "test-peer"
ipv4 = "10.89.0.2"

[[outbounds]]
name = "direct"
protocol = "direct"
"#
    );
    assert!(matches!(
        load_config_toml_str(&server),
        Err(ConfigFileError::MixedForwardingFamilies)
    ));
}

#[test]
fn tun_l3_rejects_conflicting_explicit_packet_device_names() {
    let document = format!(
        "{TEST_CREDENTIAL_CATALOG}\n{}",
        r#"
[[inbounds]]
name = "packet-client"
protocol = "tun-l3"
outbound = "edge"
interface_name = "mptun0"

[[inbounds]]
name = "packet-server"
protocol = "mpp-l3"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[inbounds.tun_l3]
interface_name = "mptun0"
ipv4_pool = "10.88.0.0/24"
ipv4 = "10.88.0.1"

[[inbounds.tun_l3.allocations]]
principal_id = "test-peer"
ipv4 = "10.88.0.2"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "direct"
protocol = "direct"
"#
    );

    assert!(matches!(
        load_config_toml_str(&document),
        Err(ConfigFileError::Config(
            ConfigError::DuplicatePacketDeviceName(name)
        )) if name == "mptun0"
    ));
}

#[test]
fn toml_separates_logical_session_retention_from_carrier_liveness() {
    let config = load_config_toml_str(
        r#"
[session]
retention_timeout_s = 45

[resources]
max_reinjection_cache_chunks = 101
max_reorder_buffer_chunks = 102
max_retained_receive_ranges = 103
max_response_prefetch_bytes = 1048576
tcp_path_heartbeat_interval_s = 2
tcp_path_heartbeat_timeout_s = 7
quic_path_keep_alive_interval_s = 3
quic_path_idle_timeout_s = 12

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "mpp"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }, { name = "path-2", endpoint = "quic://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "mpp"
"#,
    )
    .expect("config");

    assert_eq!(config.session.retention_timeout, Duration::from_secs(45));
    assert_eq!(
        config.resources.tcp_path_heartbeat_timeout,
        Duration::from_secs(7)
    );
    assert_eq!(
        config.resources.quic_path_keep_alive_interval,
        Duration::from_secs(3)
    );
    assert_eq!(
        config.resources.quic_path_idle_timeout,
        Duration::from_secs(12)
    );
    assert_eq!(config.resources.max_reinjection_cache_chunks, 101);
    assert_eq!(config.resources.max_reorder_buffer_chunks, 102);
    assert_eq!(config.resources.max_retained_receive_ranges, 103);
    assert_eq!(
        config.resources.max_response_prefetch_bytes,
        Some(1_048_576)
    );
}

#[test]
fn product_flow_idle_uses_decimal_seconds_zero_disables_and_legacy_units_fail() {
    let document = |flow: &str| {
        format!(
            r#"
{flow}

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#
        )
    };

    let default = load_config_toml_str(&document("")).expect("default flow policy");
    assert_eq!(default.flow.idle_timeout, Some(Duration::from_secs(300)));

    let fractional = load_config_toml_str(&document("[flow]\nidle_timeout_s = 2.5"))
        .expect("fractional seconds");
    assert_eq!(
        fractional.flow.idle_timeout,
        Some(Duration::from_millis(2_500))
    );

    let disabled = load_config_toml_str(&document("[flow]\nidle_timeout_s = 0"))
        .expect("disabled idle timeout");
    assert_eq!(disabled.flow.idle_timeout, None);

    for legacy in ["idle_timeout_ms = 2500", "idle_timeout_seconds = 2"] {
        assert!(
            matches!(
                load_config_toml_str(&document(&format!("[flow]\n{legacy}"))),
                Err(ConfigFileError::Toml(_))
            ),
            "legacy duration field unexpectedly parsed: {legacy}"
        );
    }
}

fn uncomment_documented_block(document: &str, start: &str, end: &str) -> String {
    let mut output = String::with_capacity(document.len());
    let mut within_block = false;
    let mut found_start = false;
    let mut found_end = false;

    for original in document.lines() {
        if !found_start && original == start {
            within_block = true;
            found_start = true;
        }
        let line = if within_block {
            original
                .strip_prefix("# ")
                .or_else(|| original.strip_prefix('#'))
                .unwrap_or(original)
        } else {
            original
        };
        output.push_str(line);
        output.push('\n');
        if within_block && original == end {
            within_block = false;
            found_end = true;
        }
    }

    assert!(found_start, "documented block start is missing: {start}");
    assert!(found_end, "documented block end is missing: {end}");
    output
}

#[test]
fn shipped_configuration_documents_match_the_runtime_schema() {
    let resolve = |contents: &str| {
        contents
            .replace("REPLACE_ME", "0123456789abcdef0123456789abcdef")
            .replace("server.example.com", "mptunnel.test")
            .replace("REPLACE_WITH_SERVER_CERT.pem", TEST_CERTIFICATE_FILE)
            .replace("server-cert.pem", TEST_CERTIFICATE_FILE)
            .replace("server-key.pem", TEST_PRIVATE_KEY_FILE)
            .replace("mpp-transport.key", TEST_TRANSPORT_SECRET_FILE)
    };
    let load =
        |contents: &str| load_config_toml_str(&resolve(contents)).expect("shipped configuration");

    let reference_document = include_str!("../../examples/config.reference.toml");
    assert!(
        reference_document
            .lines()
            .all(|line| line.trim().is_empty() || line.trim_start().starts_with('#')),
        "the annotated reference must stay inert until copied into a role profile"
    );
    let response_prefetch_example = reference_document
        .lines()
        .find(|line| *line == "# max_response_prefetch_bytes = 1048576")
        .expect("reference response-prefetch example")
        .strip_prefix("# ")
        .expect("commented reference setting");
    let reference_resource: ResourceFileConfig = toml::from_str(response_prefetch_example)
        .expect("reference resource setting follows the runtime schema");
    let reference_limits = reference_resource.into_limits();
    reference_limits
        .validate()
        .expect("valid reference resource limit");
    assert_eq!(
        reference_limits.max_response_prefetch_bytes,
        Some(1_048_576)
    );

    let reference_profile = reference_document
        .lines()
        .map(|line| line.strip_prefix("#| ").unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");
    let invalid_reference = reference_profile.replacen(
        "max_payload_bytes =",
        "unknown_reference_payload_bytes =",
        1,
    );
    assert_ne!(invalid_reference, reference_profile);
    assert!(matches!(
        load_config_toml_str(&invalid_reference),
        Err(ConfigFileError::Toml(_))
    ));

    let response_prefetch_profile = reference_profile.replacen(
        "max_reliable_relay_chunk_bytes = 524288",
        "max_reliable_relay_chunk_bytes = 524288\nmax_response_prefetch_bytes = 1048576",
        1,
    );
    assert_ne!(response_prefetch_profile, reference_profile);
    assert_eq!(
        load(&response_prefetch_profile)
            .resources
            .max_response_prefetch_bytes,
        Some(1_048_576),
        "the canonical parser maps the documented optional field",
    );
    let misspelled_response_prefetch = response_prefetch_profile.replacen(
        "max_response_prefetch_bytes = 1048576",
        "max_response_prefetch_btyes = 1048576",
        1,
    );
    assert_ne!(misspelled_response_prefetch, response_prefetch_profile);
    assert!(matches!(
        load_config_toml_str(&misspelled_response_prefetch),
        Err(ConfigFileError::Toml(_))
    ));
    let zero_response_prefetch = response_prefetch_profile.replacen(
        "max_response_prefetch_bytes = 1048576",
        "max_response_prefetch_bytes = 0",
        1,
    );
    assert_ne!(zero_response_prefetch, response_prefetch_profile);
    assert!(matches!(
        load_config_toml_str(&resolve(&zero_response_prefetch)),
        Err(ConfigFileError::Config(
            ConfigError::MaxResponsePrefetchBytesZero
        ))
    ));

    let reference = load(&reference_profile);
    assert_eq!(reference.session, SessionConfig::default());
    assert_eq!(
        reference.resources,
        ResourceLimits {
            max_datagram_replay_entries: Some(256),
            max_datagram_response_cache_entries: Some(256),
            ..ResourceLimits::default()
        },
        "reference counts are explicit while omitted old settings retain their fallback",
    );
    assert_eq!(
        crate::mux::MuxLimits::from(reference.resources),
        crate::mux::MuxLimits::from(ResourceLimits::default()),
        "explicit reference defaults preserve effective runtime envelopes",
    );
    let CommandConfig::Node(reference) = reference.command;
    assert_eq!(reference.forwarding_mode, ForwardingMode::L4);
    assert!(reference.servers.is_empty());
    assert_eq!(reference.local_ingresses.len(), 2);
    assert!(reference.tun_l3_ingresses.is_empty());
    assert_eq!(mpp_outbounds(&reference)[0].paths.len(), 2);
    assert_eq!(
        mpp_outbounds(&reference)[0]
            .performance
            .optional_reinjection_budget_percent,
        20
    );
    assert!(
        mpp_outbounds(&reference)[0].paths[0]
            .tls
            .shared_transport_secret_configured()
    );
    assert_eq!(
        reference
            .product_policy
            .as_ref()
            .expect("reference Product policy")
            .routes[0]
            .action
            .target_resolution(),
        TargetResolutionMode::AsIs,
    );

    let client_document = include_str!("../../examples/client.toml");
    let expected_v2ray_private_cidrs = [
        "0.0.0.0/8",
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.0.0.0/24",
        "192.0.2.0/24",
        "192.88.99.0/24",
        "192.168.0.0/16",
        "198.18.0.0/15",
        "198.51.100.0/24",
        "203.0.113.0/24",
        "224.0.0.0/4",
        "240.0.0.0/4",
        "255.255.255.255/32",
        "::/128",
        "::1/128",
        "fc00::/7",
        "fe80::/10",
        "ff00::/8",
    ];
    let documented_v2ray_private_cidrs = client_document
        .lines()
        .filter_map(|line| line.strip_prefix("#   \"")?.strip_suffix("\","))
        .collect::<Vec<_>>();
    assert_eq!(documented_v2ray_private_cidrs, expected_v2ray_private_cidrs);
    let client_with_private_outbound = uncomment_documented_block(
        client_document,
        "# [[outbounds]]",
        "# protocol = \"direct\"",
    );
    let client_with_private_bypass = uncomment_documented_block(
        &client_with_private_outbound,
        "# [[routing.rules]]",
        "# outbound = \"private-direct\"",
    );
    let enabled_client = load(&client_with_private_bypass);
    let CommandConfig::Node(enabled_client) = enabled_client.command;
    assert!(matches!(
        local_outbound(&enabled_client, "private-direct"),
        OutboundConfig::Direct
    ));
    let enabled_private_rule = &enabled_client
        .product_policy
        .as_ref()
        .expect("enabled client Product policy")
        .routes[0];
    assert_eq!(
        enabled_private_rule.id.as_str(),
        "bypass-v2ray-private-literals"
    );
    assert_eq!(
        enabled_private_rule.matcher.inbounds.selected_values(),
        [InboundId::parse("local-mixed").expect("client inbound")]
    );
    assert_eq!(
        enabled_private_rule.matcher.destination_cidrs,
        expected_v2ray_private_cidrs
            .into_iter()
            .map(str::parse::<ipnet::IpNet>)
            .collect::<Result<Vec<_>, _>>()
            .expect("V2Ray private CIDRs")
    );
    assert_eq!(
        enabled_private_rule.action.disposition(),
        RouteDisposition::AllowRestricted
    );
    assert!(matches!(
        enabled_private_rule.action.egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "private-direct"
    ));
    assert_eq!(
        enabled_private_rule.action.target_resolution(),
        TargetResolutionMode::AsIs
    );

    let client = load(client_document);
    assert_eq!(
        client.management.listen,
        ["127.0.0.1:7600"
            .parse()
            .expect("client management listener")]
    );
    assert_eq!(
        client.management.token.as_deref(),
        Some("operator-token-123")
    );
    assert!(client.management.dashboard);
    assert!(!client.management.allow_peer_diagnostics);
    let CommandConfig::Node(client) = client.command;
    assert_eq!(client.forwarding_mode, ForwardingMode::L4);
    assert!(client.servers.is_empty());
    assert_eq!(client.local_ingresses.len(), 1);
    assert!(client.tun_l3_ingresses.is_empty());
    assert_eq!(mpp_outbounds(&client)[0].paths.len(), 2);
    assert_eq!(
        mpp_outbounds(&client)[0]
            .performance
            .optional_reinjection_budget_percent,
        20
    );
    assert!(
        mpp_outbounds(&client)[0].paths[0]
            .tls
            .shared_transport_secret_configured()
    );
    let client_policy = client
        .product_policy
        .as_ref()
        .expect("client Product policy");
    assert_eq!(client_policy.routes.len(), 2);
    assert_eq!(client.outbounds.len(), 1);
    let delegated_literals = &client_policy.routes[0];
    assert_eq!(delegated_literals.id.as_str(), "delegate-literal-targets");
    assert_eq!(
        delegated_literals.action.disposition(),
        RouteDisposition::AllowRestricted
    );
    assert!(matches!(
        delegated_literals.action.egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "remote-mpp"
    ));
    assert_eq!(
        delegated_literals.action.target_resolution(),
        TargetResolutionMode::AsIs,
    );
    let mpp_default = &client_policy.routes[1];
    assert_eq!(mpp_default.id.as_str(), "default");
    assert!(mpp_default.matcher.is_catch_all());
    assert_eq!(mpp_default.action.disposition(), RouteDisposition::Allow);
    assert!(matches!(
        mpp_default.action.egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "remote-mpp"
    ));
    assert_eq!(
        mpp_default.action.target_resolution(),
        TargetResolutionMode::AsIs,
    );
    let compiled_client_policy = client_policy.compile().expect("compiled client policy");
    let hostname_flow = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("router.home.arpa", 443).expect("hostname target"),
        SourceEndpoint::new("127.0.0.1".parse().expect("client source"), 40_001),
        PrincipalId::parse("anonymous").expect("client principal"),
        InboundId::parse("local-mixed").expect("client inbound"),
    );
    let hostname = compiled_client_policy
        .evaluate_pre_resolution_shared(std::sync::Arc::new(hostname_flow))
        .expect("AsIs hostname decision");
    assert!(!hostname.requires_post_resolution());
    assert_eq!(hostname.permit().rule_id().as_str(), "default");
    assert!(matches!(
        hostname.permit().action().egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "remote-mpp"
    ));
    compiled_client_policy
        .authorize_domain(hostname)
        .expect("AsIs hostname remains delegable to MPP");

    let private_dns_address = "10.1.2.3".parse().expect("private VPN DNS address");
    let private_dns_flow = FlowContext::new(
        Network::Udp,
        ProtocolTarget::from_host_port("10.1.2.3", 53).expect("literal DNS target"),
        SourceEndpoint::new("127.0.0.1".parse().expect("client source"), 40_002),
        PrincipalId::parse("anonymous").expect("client principal"),
        InboundId::parse("local-mixed").expect("client inbound"),
    );
    let private_dns_decision = compiled_client_policy
        .evaluate_pre_resolution_shared(std::sync::Arc::new(private_dns_flow))
        .expect("private VPN DNS route");
    assert!(!private_dns_decision.requires_post_resolution());
    assert_eq!(
        private_dns_decision.permit().rule_id().as_str(),
        "delegate-literal-targets"
    );
    assert_eq!(
        private_dns_decision.permit().action().disposition(),
        RouteDisposition::AllowRestricted
    );
    assert!(matches!(
        private_dns_decision.permit().action().egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "remote-mpp"
    ));
    compiled_client_policy
        .authorize_resolution(private_dns_decision, &[private_dns_address], |_, _| true)
        .expect("private VPN DNS literal remains delegable to MPP");

    let server_document = include_str!("../../examples/server.toml");
    let server_with_explicit_dns = uncomment_documented_block(
        server_document,
        "# [dns]",
        "# servers = [\"plain-udp-tcp\"]",
    );
    let enabled_server = load(&server_with_explicit_dns);
    let CommandConfig::Node(enabled_server) = enabled_server.command;
    let enabled_dns = enabled_server
        .dns_policy
        .compile()
        .expect("documented server DNS policies");
    assert_eq!(enabled_dns.default_plan().as_str(), "system");
    assert_eq!(enabled_dns.upstreams().len(), 2);
    assert_eq!(enabled_dns.plans().len(), 2);
    let plain_dns = enabled_dns
        .upstream(&DnsUpstreamId::parse("plain-udp-tcp").expect("documented DNS upstream"))
        .expect("documented plain DNS upstream");
    assert!(matches!(
        plain_dns.endpoint(),
        DnsUpstreamEndpoint::UdpTcp { bootstrap }
            if *bootstrap == "1.1.1.1:53".parse().expect("documented DNS endpoint")
    ));
    assert_eq!(plain_dns.egress(), &DnsEgressSpec::Direct);

    let server = load(server_document);
    let CommandConfig::Node(server) = server.command;
    assert_eq!(server.forwarding_mode, ForwardingMode::L4);
    assert!(server.local_ingresses.is_empty());
    assert!(server.tun_l3_ingresses.is_empty());
    assert_eq!(server.servers.len(), 1);
    assert_eq!(
        server.servers[0]
            .performance
            .optional_reinjection_budget_percent,
        20
    );
    assert!(server.servers[0].tun_l3.is_none());
    assert_eq!(server.servers[0].paths.len(), 2);
    assert!(server.servers[0].tls.shared_transport_secret_configured());
    assert!(mpp_outbounds(&server).is_empty());
    assert_eq!(
        server
            .product_policy
            .as_ref()
            .expect("server Product policy")
            .routes[0]
            .action
            .target_resolution(),
        TargetResolutionMode::FullResolve,
    );
}

#[test]
fn flow_performance_is_inherited_and_each_mpp_node_can_override_it() {
    const COMMENTED_NODE_PERFORMANCE: &str = "# performance = { optional_reinjection_budget_percent = 20, quic_loss_compensation_percent = 5 }";
    let load = |contents: &str| {
        let contents = contents
            .replace("REPLACE_ME", "0123456789abcdef0123456789abcdef")
            .replace("server.example.com", "mptunnel.test")
            .replace("REPLACE_WITH_SERVER_CERT.pem", TEST_CERTIFICATE_FILE)
            .replace("server-cert.pem", TEST_CERTIFICATE_FILE)
            .replace("server-key.pem", TEST_PRIVATE_KEY_FILE)
            .replace("mpp-transport.key", TEST_TRANSPORT_SECRET_FILE);
        load_config_toml_str(&contents).expect("performance inheritance config")
    };
    let inherited = |document: &str| {
        document
            .replacen(
                "# optional_reinjection_budget_percent = 20",
                "optional_reinjection_budget_percent = 17",
                1,
            )
            .replacen(
                "# quic_loss_compensation_percent = 20",
                "quic_loss_compensation_percent = 12.3456",
                1,
            )
    };
    let with_node_performance = |document: &str, performance: &str| {
        assert_eq!(
            document.matches(COMMENTED_NODE_PERFORMANCE).count(),
            1,
            "example has exactly one per-node performance placeholder"
        );
        document.replacen(COMMENTED_NODE_PERFORMANCE, performance, 1)
    };

    let client_document = inherited(include_str!("../../examples/client.toml"));
    let client = load(&client_document);
    let CommandConfig::Node(client) = client.command;
    assert_eq!(
        mpp_outbounds(&client)[0]
            .performance
            .optional_reinjection_budget_percent,
        17
    );
    assert_eq!(
        mpp_outbounds(&client)[0].paths[1]
            .spec
            .metadata
            .loss_compensation
            .expect("global QUIC loss policy resolved at load")
            .ppm(),
        123_456
    );
    assert!(
        mpp_outbounds(&client)[0].paths[0]
            .spec
            .metadata
            .loss_compensation
            .is_none()
    );

    let client_override = with_node_performance(
        &client_document,
        "performance = { optional_reinjection_budget_percent = 23, quic_loss_compensation_percent = 7.5 }",
    )
    .replace(
        "quic://server.example.com:7443",
        "quic://server.example.com:7443?loss-compensation-percent=3.25",
    );
    let client = load(&client_override);
    let CommandConfig::Node(client) = client.command;
    assert_eq!(
        mpp_outbounds(&client)[0]
            .performance
            .optional_reinjection_budget_percent,
        23
    );
    assert_eq!(
        mpp_outbounds(&client)[0].paths[1]
            .spec
            .metadata
            .loss_compensation
            .expect("path QUIC loss policy overrides node and flow")
            .ppm(),
        32_500
    );

    let client_zero = with_node_performance(
        &client_document,
        "performance = { optional_reinjection_budget_percent = 0, quic_loss_compensation_percent = 0 }",
    );
    let client = load(&client_zero);
    let CommandConfig::Node(client) = client.command;
    assert_eq!(
        mpp_outbounds(&client)[0]
            .performance
            .optional_reinjection_budget_percent,
        0
    );
    assert_eq!(
        mpp_outbounds(&client)[0].paths[1]
            .spec
            .metadata
            .loss_compensation
            .expect("explicit zero QUIC loss policy")
            .ppm(),
        0
    );

    let server_document = inherited(include_str!("../../examples/server.toml"));
    let server = load(&server_document);
    let CommandConfig::Node(server) = server.command;
    assert_eq!(
        server.servers[0]
            .performance
            .optional_reinjection_budget_percent,
        17
    );

    let server_override = with_node_performance(
        &server_document,
        "performance = { optional_reinjection_budget_percent = 29, quic_loss_compensation_percent = 8.125 }",
    );
    let server = load(&server_override);
    let CommandConfig::Node(server) = server.command;
    assert_eq!(
        server.servers[0]
            .performance
            .optional_reinjection_budget_percent,
        29
    );
    assert_eq!(
        server.servers[0].paths[1]
            .spec
            .metadata
            .loss_compensation
            .expect("inbound QUIC loss policy resolved at load")
            .ppm(),
        81_250
    );
}

#[test]
fn quic_loss_compensation_file_percent_rejects_invalid_values_and_removed_name() {
    let omitted = load_config_toml_str(&mpp_outbound_security_document(""))
        .expect("omitted QUIC loss compensation");
    let CommandConfig::Node(omitted) = omitted.command;
    assert_eq!(
        mpp_outbounds(&omitted)[0].paths[0]
            .spec
            .metadata
            .loss_compensation
            .expect("built-in QUIC loss policy resolved at load")
            .ppm(),
        200_000
    );

    for value in ["-1", "100", "1.23456", "\"10\""] {
        let document = format!(
            "[flow]\nquic_loss_compensation_percent = {value}\n{}",
            mpp_outbound_security_document("")
        );
        assert!(matches!(
            load_config_toml_str(&document),
            Err(ConfigFileError::Toml(_))
        ));
    }
    let removed = format!(
        "[flow]\nextra_traffic_hint_percent = 10\n{}",
        mpp_outbound_security_document("")
    );
    assert!(matches!(
        load_config_toml_str(&removed),
        Err(ConfigFileError::Toml(_))
    ));
}

#[test]
fn flow_initial_rate_inherits_to_mpp_paths_and_uri_presence_wins() {
    let paths = concat!(
        "paths = [",
        "{ name = \"inherited-tcp\", endpoint = \"tcp://127.0.0.1:4401\" }, ",
        "{ name = \"inherited-quic\", endpoint = \"quic://127.0.0.1:4402\" }, ",
        "{ name = \"bps\", endpoint = \"tcp://127.0.0.1:4403?initial-rate-bps=7\" }, ",
        "{ name = \"kbps\", endpoint = \"tcp://127.0.0.1:4404?initial-rate-kbps=7\" }, ",
        "{ name = \"mbps\", endpoint = \"quic://127.0.0.1:4405?initial-rate-mbps=7\" }, ",
        "{ name = \"unknown\", endpoint = \"quic://127.0.0.1:4406?initial-rate=unknown\" }, ",
        "{ name = \"unlimited\", endpoint = \"tcp://127.0.0.1:4407?initial-rate=unlimited\" }",
        "]",
    );
    let document = format!(
        "[flow]\ninitial_rate_mbps = 250\n{}",
        mpp_outbound_security_document("").replace(
            "paths = [{ name = \"path-1\", endpoint = \"quic://127.0.0.1:443\" }]",
            paths,
        )
    );
    let config = load_config_toml_str(&document).expect("global initial-rate inheritance");
    let CommandConfig::Node(node) = config.command;
    let paths = &mpp_outbounds(&node)[0].paths;
    let expected = [
        crate::transport::RateHint::BitsPerSecond(250_000_000),
        crate::transport::RateHint::BitsPerSecond(250_000_000),
        crate::transport::RateHint::BitsPerSecond(7),
        crate::transport::RateHint::BitsPerSecond(7_000),
        crate::transport::RateHint::BitsPerSecond(7_000_000),
        crate::transport::RateHint::Unknown,
        crate::transport::RateHint::Unlimited,
    ];
    assert_eq!(paths.len(), expected.len());
    for (index, (path, expected)) in paths.iter().zip(expected).enumerate() {
        assert_eq!(path.spec.metadata.initial_rate, expected, "path {index}");
        assert_eq!(
            path.spec.metadata.initial_rate_explicit,
            index >= 2,
            "path {index} URI provenance",
        );
    }

    let inbound = format!(
        "[flow]\ninitial_rate_mbps = 321\n{}",
        mpp_inbound_security_document("").replace(
            "paths = [{ name = \"path-1\", endpoint = \"tcp://127.0.0.1:443\" }]",
            concat!(
                "paths = [",
                "{ name = \"tcp\", endpoint = \"tcp://127.0.0.1:443\" }, ",
                "{ name = \"quic\", endpoint = \"quic://127.0.0.1:444\" }",
                "]",
            ),
        )
    );
    let config = load_config_toml_str(&inbound).expect("inbound initial-rate inheritance");
    let CommandConfig::Node(node) = config.command;
    for path in &node.servers[0].paths {
        assert_eq!(
            path.spec.metadata.initial_rate,
            crate::transport::RateHint::BitsPerSecond(321_000_000),
        );
        assert!(!path.spec.metadata.initial_rate_explicit);
    }
}

#[test]
fn flow_initial_rate_requires_positive_exact_u64_bits_per_second() {
    let maximum = format!(
        "[flow]\ninitial_rate_mbps = 18446744073709\n{}",
        mpp_outbound_security_document("").replace("quic://127.0.0.1:443", "tcp://127.0.0.1:443")
    );
    let config = load_config_toml_str(&maximum).expect("largest fitting whole Mbit/s rate");
    let CommandConfig::Node(node) = config.command;
    assert_eq!(
        mpp_outbounds(&node)[0].paths[0].spec.metadata.initial_rate,
        crate::transport::RateHint::BitsPerSecond(18_446_744_073_709_000_000),
    );

    for value in ["0", "-1", "1.5", "\"100\"", "18446744073710"] {
        let document = format!(
            "[flow]\ninitial_rate_mbps = {value}\n{}",
            mpp_outbound_security_document("")
        );
        assert!(
            matches!(
                load_config_toml_str(&document),
                Err(ConfigFileError::Toml(_))
            ),
            "invalid global initial rate must fail: {value}",
        );
    }
}

#[test]
fn flow_initial_rate_rejects_only_inexact_resolved_quic_targets() {
    let too_fast = format!(
        "[flow]\ninitial_rate_mbps = 100000000000\n{}",
        mpp_outbound_security_document("")
    );
    assert!(matches!(
        load_config_toml_str(&too_fast),
        Err(ConfigFileError::PathSpec(
            PathSpecParseError::QuicInitialRateTargetOutOfRange
        ))
    ));

    let too_wide = format!(
        "[flow]\ninitial_rate_mbps = 72000000000\n{}",
        mpp_outbound_security_document("").replace(
            "quic://127.0.0.1:443",
            "quic://127.0.0.1:443?initial-srtt-s=4294967.295",
        )
    );
    assert!(matches!(
        load_config_toml_str(&too_wide),
        Err(ConfigFileError::PathSpec(
            PathSpecParseError::QuicInitialRateTargetOutOfRange
        ))
    ));

    let tcp_only = too_fast.replace("quic://127.0.0.1:443", "tcp://127.0.0.1:443");
    let config = load_config_toml_str(&tcp_only).expect("TCP has no native BBR f64 target");
    let CommandConfig::Node(node) = config.command;
    assert_eq!(
        mpp_outbounds(&node)[0].paths[0].spec.metadata.initial_rate,
        crate::transport::RateHint::BitsPerSecond(100_000_000_000_000_000),
    );

    for override_query in ["initial-rate=unknown", "initial-rate-mbps=100"] {
        let overridden = too_fast.replace(
            "quic://127.0.0.1:443",
            &format!("quic://127.0.0.1:443?{override_query}"),
        );
        load_config_toml_str(&overridden)
            .unwrap_or_else(|error| panic!("{override_query} must override global: {error}"));
    }
}

#[test]
fn node_config_toml_uses_inbound_to_mpp_outbound_defaults_and_management() {
    let config = load_config_toml_str(
        r#"
[management]
listen = ["127.0.0.1:7600"]
token = { from = "file", path = "management-token.key" }
dashboard = true
allow_peer_diagnostics = true

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "mpp-main"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }, { name = "path-2", endpoint = "quic://127.0.0.1:8443-8450" }]

[outbounds.performance]
optional_reinjection_budget_percent = 25

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "mpp-main"
"#,
    )
    .expect("config");

    assert_eq!(config.management.listen.len(), 1);
    assert_eq!(
        config.management.token.as_deref(),
        Some("operator-token-123")
    );
    assert!(config.management.dashboard);
    assert!(config.management.allow_peer_diagnostics);
    let CommandConfig::Node(node) = config.command;
    assert!(node.servers.is_empty());
    let clients = mpp_outbounds(&node);
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].paths.len(), 2);
    assert_eq!(clients[0].paths[1].spec.endpoint.ports().first(), 8443);
    assert_eq!(clients[0].paths[1].spec.endpoint.ports().last(), 8450);
    assert_eq!(
        clients[0].performance.optional_reinjection_budget_percent,
        25
    );
    assert_eq!(node.local_ingresses[0].name, "local-socks");
    assert_eq!(
        ingress_configs(&node.local_ingresses),
        vec![IngressConfig::Socks5 {
            udp: true,
            listen: vec!["127.0.0.1:1080".parse().expect("listen")],
            proxy_auth: ProxyAuthConfig::disabled(),
            admission: LocalIngressAdmissionConfig::default(),
        }]
    );
}

#[test]
fn mixed_inbound_uses_one_listener_and_shared_proxy_policy() {
    let config = load_config_toml_str(
        r#"
[[local_users]]
name = "phone-login"
principal_id = "family"
username = "mobile-user"
password = { from = "file", path = "proxy-password.key" }

[[inbounds]]
name = "local-mixed"
protocol = "mixed"
local_users = ["phone-login"]

[inbounds.admission]
max_connections = 40
max_connections_per_source = 20
max_connections_per_principal = 10
handshake_timeout_s = 5

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#,
    )
    .expect("mixed inbound config");

    let CommandConfig::Node(node) = config.command;
    assert_eq!(node.local_ingresses[0].name, "local-mixed");
    let IngressConfig::Mixed {
        listen,
        proxy_auth,
        udp,
        admission,
    } = &node.local_ingresses[0].config
    else {
        panic!("expected mixed inbound");
    };
    assert!(*udp, "mixed proxy keeps UDP enabled by default");
    assert_eq!(
        listen,
        &["127.0.0.1:1080".parse().expect("default mixed listen")]
    );
    assert_eq!(
        proxy_auth
            .authenticate("mobile-user", "proxy-password")
            .expect("shared proxy authentication")
            .as_str(),
        "family"
    );
    assert_eq!(admission.max_connections(), 40);
    assert_eq!(admission.max_connections_per_source(), 20);
    assert_eq!(admission.max_connections_per_principal(), 10);
    assert_eq!(admission.handshake_timeout(), Duration::from_secs(5));
}

#[test]
fn proxy_udp_capability_defaults_true_and_accepts_explicit_boolean() {
    for protocol in ["socks5", "mixed"] {
        for (field, expected) in [("", true), ("udp = true", true), ("udp = false", false)] {
            let document = format!(
                r#"
[[inbounds]]
name = "local"
protocol = "{protocol}"
{field}

[[outbounds]]
name = "direct"
protocol = "direct"

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "direct"
"#
            );
            let config = load_config_toml_str(&document).expect("proxy UDP capability");
            let CommandConfig::Node(node) = config.command;
            let (IngressConfig::Socks5 { udp, .. } | IngressConfig::Mixed { udp, .. }) =
                &node.local_ingresses[0].config
            else {
                panic!("proxy inbound");
            };
            assert_eq!(*udp, expected);
        }
    }
}

#[test]
fn disabled_proxy_udp_is_excluded_from_concrete_route_reachability() {
    for protocol in ["socks5", "mixed"] {
        let document = format!(
            r#"
[[inbounds]]
name = "local"
protocol = "{protocol}"
udp = false

[[outbounds]]
name = "direct"
protocol = "direct"

[[routing.rules]]
name = "udp-only"
inbounds = ["local"]
networks = ["udp"]
decision = "allow"
outbound = "direct"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#
        );
        let error = load_config_toml_str(&document).expect_err("disabled UDP is unreachable");
        assert!(matches!(error,
            ConfigFileError::Config(ConfigError::ProductPolicy(message))
                if message.contains("udp-only") && message.contains("cannot match any configured L4 inbound")
        ));
        load_config_toml_str(&document.replace("udp = false", "udp = true"))
            .expect("enabled UDP route remains reachable");
        load_config_toml_str(&document.replace("networks = [\"udp\"]", "networks = [\"tcp\"]"))
            .expect("disabled UDP leaves TCP reachable");
    }
}

#[test]
fn proxy_udp_setting_is_boolean_and_rejected_on_http_only_inbounds() {
    for (protocol, field) in [
        ("socks5", "udp = \"false\""),
        ("mixed", "udp = 0"),
        ("http-connect", "udp = false"),
    ] {
        let document = format!(
            r#"
[[inbounds]]
name = "local"
protocol = "{protocol}"
{field}

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#
        );
        assert!(load_config_toml_str(&document).is_err());
    }
}

#[test]
fn node_config_toml_preserves_local_inbound_names() {
    let config = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"
listen = ["127.0.0.1:1080"]

[[inbounds]]
name = "local-http"
protocol = "http-connect"
listen = ["127.0.0.1:8080"]

[[outbounds]]
name = "mpp-main"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "mpp-main"
"#,
    )
    .expect("config");

    let CommandConfig::Node(node) = config.command;
    assert_eq!(mpp_outbounds(&node).len(), 1);
    let ingresses = &node.local_ingresses;
    assert_eq!(ingresses.len(), 2);
    assert_eq!(ingresses[0].name, "local-socks");
    assert_eq!(ingresses[1].name, "local-http");
    assert!(matches!(&ingresses[0].config, IngressConfig::Socks5 { .. }));
    assert!(matches!(
        &ingresses[1].config,
        IngressConfig::HttpConnect { .. }
    ));
}

#[test]
fn node_config_toml_builds_strict_fixed_target_tcp_and_udp_inbounds() {
    let config = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-tcp-forward"
protocol = "tcp-forward"
listen = ["127.0.0.1:8443", "[::1]:8443"]
target = "BÜCHER.Example.:443"
max_connections = 32

[[inbounds]]
name = "local-udp-forward"
protocol = "udp-forward"
listen = ["127.0.0.1:5353"]
target = "[2001:db8::53]:53"
max_associations = 16
idle_timeout_s = 5
datagram_ttl_s = 1.5

[[inbounds]]
name = "local-mixed-forward"
protocol = "mixed-forward"
listen = ["127.0.0.1:9443"]
target = "service.example:443"
max_connections = 24
max_associations = 12
idle_timeout_s = 4
datagram_ttl_s = 1.2

[[outbounds]]
name = "mpp-main"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "mpp-main"
"#,
    )
    .expect("fixed-target inbound config");

    let CommandConfig::Node(node) = config.command;
    let [tcp, udp, mixed] = node.local_ingresses.as_slice() else {
        panic!("expected TCP, UDP, and mixed fixed-target inbounds");
    };
    assert_eq!(tcp.name, "local-tcp-forward");
    let IngressConfig::TcpForward(tcp) = &tcp.config else {
        panic!("expected TCP fixed-target inbound");
    };
    assert_eq!(tcp.listen().len(), 2);
    assert_eq!(tcp.target().to_string(), "xn--bcher-kva.example:443");
    assert_eq!(tcp.max_connections(), 32);

    assert_eq!(udp.name, "local-udp-forward");
    let IngressConfig::UdpForward(udp) = &udp.config else {
        panic!("expected UDP fixed-target inbound");
    };
    assert_eq!(
        udp.listen(),
        &["127.0.0.1:5353".parse().expect("UDP listen")]
    );
    assert_eq!(udp.target().to_string(), "[2001:db8::53]:53");
    assert_eq!(udp.max_associations(), 16);
    assert_eq!(udp.idle_timeout(), Duration::from_secs(5));
    assert_eq!(udp.datagram_ttl_ms(), 1500);

    assert_eq!(mixed.name, "local-mixed-forward");
    let IngressConfig::MixedForward(mixed) = &mixed.config else {
        panic!("expected mixed fixed-target inbound");
    };
    assert_eq!(
        mixed.listen(),
        &["127.0.0.1:9443".parse().expect("mixed listen")]
    );
    assert_eq!(mixed.target().to_string(), "service.example:443");
    assert_eq!(mixed.max_connections(), 24);
    assert_eq!(mixed.max_associations(), 12);
    assert_eq!(mixed.idle_timeout(), Duration::from_secs(4));
    assert_eq!(mixed.datagram_ttl_ms(), 1200);
}

#[test]
fn inbound_names_must_be_unique() {
    let err = load_config_toml_str(
        r#"
[[inbounds]]
name = "duplicate"
protocol = "socks5"

[[inbounds]]
name = "duplicate"
protocol = "http-connect"

[[outbounds]]
name = "mpp-main"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
[[routing.rules]]
name = "default"
decision = "reject"
"#,
    )
    .expect_err("duplicate inbound name should fail");

    assert!(matches!(
        err,
        ConfigFileError::DuplicateInboundName(name) if name == "duplicate"
    ));
}

#[test]
fn node_config_toml_covers_forwarding_chaining_and_outbound_dns() {
    let config = load_config_toml_str(
        r#"
[dns]
default = "egress"

[[dns.servers]]
name = "v4"
protocol = "udp-tcp"
address = "1.1.1.1:53"

[[dns.servers]]
name = "v6"
protocol = "udp-tcp"
address = "[2606:4700:4700::1111]:53"

[[dns.policies]]
name = "egress"
servers = ["v4", "v6"]
family = "ipv4-and-ipv6"
query = { timeout_s = 1.5, inflight = 32 }
cache = { entries = 2048, positive_ttl_s = 120, negative_ttl_s = 15 }

[[inbounds]]
name = "local-http"
protocol = "http-connect"
listen = ["127.0.0.1:8081"]

[[inbounds]]
name = "edge-mpp"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://0.0.0.0:8443" }, { name = "path-2", endpoint = "quic://0.0.0.0:8443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[inbounds.performance]
optional_reinjection_budget_percent = 200

[[outbounds]]
name = "mpp-main"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-fed"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "proxy-egress"
protocol = "socks5"
endpoint = "127.0.0.1:8080"

[routing]

[[routing.rules]]
name = "edge-mpp-egress"
inbounds = ["edge-mpp"]
decision = "allow-restricted"
outbound = "proxy-egress"
dns_policy = "egress"

[[routing.rules]]
name = "local-http-egress"
inbounds = ["local-http"]
decision = "allow"
outbound = "mpp-main"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#,
    )
    .expect("config");

    let CommandConfig::Node(node) = config.command;
    assert_eq!(mpp_outbounds(&node).len(), 1);
    assert_eq!(node.servers.len(), 1);
    let server = &node.servers[0];
    assert_eq!(server.name, "edge-mpp");
    assert_eq!(server.performance.optional_reinjection_budget_percent, 200);
    assert_eq!(server.paths.len(), 2);
    let policy = node.product_policy.as_ref().expect("routing policy");
    let server_route = policy
        .routes
        .iter()
        .find(|rule| rule.id.as_str() == "edge-mpp-egress")
        .expect("MPP inbound route");
    assert!(matches!(
        server_route.action.egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "proxy-egress"
    ));
    assert_eq!(
        server_route
            .action
            .dns_plan()
            .map(crate::product::DnsPlanId::as_str),
        Some("egress")
    );
    assert_eq!(
        node.dns_policy
            .spec
            .outbound_capabilities
            .iter()
            .map(|capability| capability.outbound.as_str())
            .collect::<Vec<_>>(),
        ["mpp-main", "proxy-egress"],
        "compiled config identity must not depend on map iteration order"
    );
    let dns = node.dns_policy.compile().expect("DNS policy");
    let egress_dns = crate::product::DnsPlanId::parse("egress").expect("DNS policy ID");
    let plan = dns.plan(&egress_dns).expect("plan");
    assert_eq!(plan.ip_strategy(), DnsIpStrategy::Ipv4AndIpv6);
    assert_eq!(plan.limits().lookup_timeout, Duration::from_millis(1500));
    assert_eq!(plan.limits().cache_capacity, 2048);
    assert_eq!(plan.limits().max_inflight, 32);
    assert_eq!(
        plan.limits().positive_ttl_cap,
        Duration::from_millis(120_000)
    );
    assert_eq!(
        plan.limits().negative_ttl_cap,
        Duration::from_millis(15_000)
    );
    assert!(matches!(
        local_outbound(&node, "proxy-egress"),
        OutboundConfig::Socks5(_)
    ));
}

#[test]
fn https_connect_outbound_parses_tls_identity_roots_and_redacted_auth() {
    let config = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-http"
protocol = "http-connect"

[[outbounds]]
name = "secure-proxy"
protocol = "https-connect"
endpoint = "127.0.0.1:4443"
tls_server_name = "mptunnel.test"
tls_ca_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[outbounds.auth]
username = "alice"
password = { from = "file", path = "proxy-password.key" }

[routing]

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "secure-proxy"
"#,
    )
    .expect("config");

    let CommandConfig::Node(node) = config.command;
    let OutboundConfig::HttpsConnect(proxy) = local_outbound(&node, "secure-proxy") else {
        panic!("expected HTTPS CONNECT outbound");
    };
    assert_eq!(proxy.tls_server_name(), "mptunnel.test");
    assert_eq!(
        proxy.proxy().credentials().expect("credentials").username(),
        "alice"
    );
    assert!(!format!("{proxy:?}").contains("proxy-password"));
}

#[test]
fn outbound_proxy_auth_requires_a_complete_credential_pair() {
    let err = load_config_toml_str(
        r#"
[[inbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:8443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[[outbounds]]
name = "proxy"
protocol = "socks5"
endpoint = "127.0.0.1:1080"

[outbounds.auth]
username = "alice"
"#,
    )
    .expect_err("incomplete outbound credentials");

    assert!(matches!(err, ConfigFileError::ProxyPasswordRequired));
    assert!(!err.to_string().contains("alice"));
}

#[test]
fn routing_builds_independent_mpp_gateway_leaves_and_leaf_egress() {
    let config = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[inbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://0.0.0.0:8443" }]

[inbounds.security]
credential_ids = ["test-a"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[[outbounds]]
name = "mpp-a"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-b"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "mpp-b"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-c"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "direct-a"
protocol = "direct"

[routing]

[[routing.balancers]]
name = "edge-gateway"
strategy = "round-robin"
members = [{ outbound = "mpp-a" }, { outbound = "mpp-b" }]

[[routing.rules]]
name = "edge-native-egress"
inbounds = ["edge"]
decision = "allow-restricted"
outbound = "direct-a"

[[routing.rules]]
name = "local-gateway"
inbounds = ["local-socks"]
decision = "allow"
balancer = "edge-gateway"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#,
    )
    .expect("config");

    let CommandConfig::Node(node) = config.command;
    let clients = mpp_outbounds(&node);
    assert_eq!(clients.len(), 2);
    assert!(
        clients.iter().all(|client| client.paths.len() == 1),
        "a gateway must never concatenate independent MPP path groups"
    );
    assert_ne!(
        clients[0].paths[0].security.credential.secret().as_bytes(),
        clients[1].paths[0].security.credential.secret().as_bytes()
    );
    assert_eq!(node.gateway_balancers.len(), 1);
    assert_eq!(node.gateway_balancers[0].id.as_str(), "edge-gateway");
    assert_eq!(node.gateway_balancers[0].spec.members.len(), 2);
    assert_eq!(node.servers.len(), 1);
    let edge_route = node
        .product_policy
        .as_ref()
        .expect("routing policy")
        .routes
        .iter()
        .find(|rule| rule.id.as_str() == "edge-native-egress")
        .expect("MPP inbound route");
    assert!(matches!(
        edge_route.action.egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "direct-a"
    ));
    assert!(matches!(
        local_outbound(&node, "direct-a"),
        OutboundConfig::Direct
    ));
}

#[test]
fn routing_gateway_schema_compiles_manual_random_affinity_probe_and_member_modes() {
    let config = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "edge-a"
protocol = "direct"

[[outbounds]]
name = "edge-b"
protocol = "direct"

[routing]

[[routing.balancers]]
name = "manual-edge"
strategy = "manual"
manual_outbound = "edge-a"
freshness_ttl_s = 30
members = [
  { outbound = "edge-a", weight = 3 },
  { outbound = "edge-b", mode = "draining" },
]
stickiness = { key = "principal", ttl_s = 60, capacity = 1024 }
probe = { target = "192.0.2.1:443", interval_s = 10, timeout_s = 2 }

[[routing.balancers]]
name = "random-edge"
strategy = "random"
members = [
  { outbound = "edge-a" },
  { outbound = "edge-b" },
]

[[routing.rules]]
name = "default"
decision = "allow"
balancer = "manual-edge"
"#,
    )
    .expect("mature gateway config");

    let CommandConfig::Node(node) = config.command;
    assert_eq!(node.gateway_balancers.len(), 2);
    let manual = &node.gateway_balancers[0].spec;
    assert_eq!(manual.strategy, GatewayStrategy::Manual);
    assert_eq!(
        manual.manual_member.as_ref().map(OutboundId::as_str),
        Some("edge-a")
    );
    assert_eq!(manual.stickiness_key, GatewayStickinessKey::Principal);
    assert_eq!(manual.members[0].weight, 3);
    assert_eq!(manual.members[1].mode, GatewayMemberMode::Draining);
    assert_eq!(
        manual.probe.as_ref().map(|probe| probe.target.authority()),
        Some("192.0.2.1:443".to_string())
    );
    assert_eq!(
        node.gateway_balancers[1].spec.strategy,
        GatewayStrategy::Random
    );
}

#[test]
fn legacy_combined_mpp_strategy_is_rejected() {
    let err = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "mpp-a"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-b"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "mpp-b"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:443" }]

[outbounds.security]
credential_id = "test-c"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]

[[routing.balancers]]
name = "combined-edge"
strategy = "combined-mpp"
members = [{ outbound = "mpp-a" }, { outbound = "mpp-b" }]
"#,
    )
    .expect_err("legacy combined MPP must not deserialize");

    assert!(matches!(err, ConfigFileError::Toml(_)));
}

#[test]
fn legacy_http_protocol_alias_is_rejected() {
    let err = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-http"
protocol = "http"
"#,
    )
    .expect_err("legacy HTTP alias must not deserialize");

    assert!(matches!(err, ConfigFileError::Toml(_)));
}

#[test]
fn legacy_sequence_balancer_schema_is_rejected() {
    let err = load_config_toml_str(
        r#"
[[inbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://0.0.0.0:8443" }]
balancer = "outer"

[inbounds.security]
credential_ids = ["test-a"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[[outbounds]]
name = "direct-a"
protocol = "direct"

[[outbounds]]
name = "direct-b"
protocol = "direct"

[routing]

[[routing.balancers]]
name = "inner"
strategy = "sequence"
members = [{ outbound = "direct-a" }]

[[routing.balancers]]
name = "outer"
strategy = "sequence"
members = [{ outbound = "inner" }, { outbound = "direct-b" }]
"#,
    )
    .expect_err("legacy sequence balancers are invalid");

    assert!(matches!(err, ConfigFileError::Toml(_)));
}

#[test]
fn routing_rules_compile_every_match_category_and_select_named_mpp_targets() {
    let config = load_config_toml_str(
        r#"
[[local_users]]
name = "alice-login"
principal_id = "alice"
username = "alice"
password = { from = "raw", value = "test-password" }

[[inbounds]]
name = "local-socks"
protocol = "socks5"
local_users = ["alice-login"]

[[inbounds]]
name = "local-http"
protocol = "http-connect"

[[outbounds]]
name = "edge-a"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]
[outbounds.security]
credential_id = "test-a"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "edge-b"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:8443" }]
[outbounds.security]
credential_id = "test-b"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
target_resolution = "route-only"

[[routing.balancers]]
name = "all-edges"
strategy = "round-robin"
members = [{ outbound = "edge-a" }, { outbound = "edge-b" }]

[[routing.rules]]
name = "interactive-api"
domain_exact = ["api.example.com"]
domain_suffix = ["example.com"]
domain_keyword = ["api"]
domain_regex = ["^api\\.example\\.com$"]
destination_cidrs = []
source_cidrs = ["198.51.100.0/24"]
destination_ports = [443, "8443-8444"]
source_ports = ["40000-50000"]
networks = ["tcp"]
inbounds = ["local-socks"]
principal_ids = ["alice"]
stages = ["pre-resolution"]
decision = "allow"
outbound = "edge-a"
initial_demand = "throughput"
explanation = "API traffic uses edge A"

[[routing.rules]]
name = "default"
decision = "allow"
balancer = "all-edges"
initial_demand = "automatic"
"#,
    )
    .expect("compiled routing config");

    let CommandConfig::Node(node) = config.command;
    let policy = node
        .product_policy
        .expect("local Product policy")
        .compile()
        .expect("compiled generation");
    assert_ne!(policy.generation(), 0);
    let flow = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("API.EXAMPLE.COM", 443).expect("target"),
        SourceEndpoint::new("198.51.100.7".parse().expect("source"), 45_000),
        PrincipalId::parse("alice").expect("principal"),
        InboundId::parse("local-socks").expect("inbound"),
    );
    let decision = policy.routes().classify(RouteInput::pre_resolution(&flow));
    assert_eq!(decision.rule_id().as_str(), "interactive-api");
    assert_eq!(
        decision.action().initial_demand(),
        InitialDemand::Throughput
    );
    assert_eq!(
        decision.action().target_resolution(),
        TargetResolutionMode::RouteOnly
    );
    assert!(matches!(
        decision.action().egress(),
        Some(EgressAction::Outbound(outbound)) if outbound.as_str() == "edge-a"
    ));

    let default_flow = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("other.test", 80).expect("target"),
        SourceEndpoint::new("203.0.113.7".parse().expect("source"), 39_000),
        PrincipalId::parse("anonymous").expect("principal"),
        InboundId::parse("local-http").expect("inbound"),
    );
    let decision = policy
        .routes()
        .classify(RouteInput::pre_resolution(&default_flow));
    assert_eq!(
        decision.action().target_resolution(),
        TargetResolutionMode::RouteOnly
    );
    assert!(matches!(
        decision.action().egress(),
        Some(EgressAction::Balancer(balancer)) if balancer.as_str() == "all-edges"
    ));
}

#[test]
fn routing_target_resolution_schema_accepts_only_the_three_explicit_modes() {
    for (value, expected) in [
        ("as-is", TargetResolutionMode::AsIs),
        ("route-only", TargetResolutionMode::RouteOnly),
        ("full-resolve", TargetResolutionMode::FullResolve),
    ] {
        let routing =
            toml::from_str::<RoutingFileConfig>(&format!("target_resolution = \"{value}\""))
                .expect("target resolution mode");
        assert_eq!(
            routing
                .target_resolution
                .expect("explicit target resolution")
                .into_mode(),
            expected,
        );
    }

    let omitted = toml::from_str::<RoutingFileConfig>("").expect("omitted mode");
    assert!(omitted.target_resolution.is_none());
    assert!(toml::from_str::<RoutingFileConfig>("target_resolution = \"auto\"").is_err());
    assert!(toml::from_str::<RoutingFileConfig>("target_resolution = \"invalid\"").is_err());
}

#[test]
fn routing_rejects_dns_selection_that_depends_on_destination_address() {
    let error = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "address-dependent"
destination_cidrs = ["203.0.113.0/24"]
outbound = "direct"
dns_policy = "default"
"#,
    )
    .expect_err("a DNS selector cannot be chosen by evidence obtained after DNS");

    assert!(matches!(
        error,
        ConfigFileError::RoutingPolicy(message)
            if message.contains("address-dependent")
                && message.contains("requires destination address evidence")
    ));
}

#[test]
fn disjoint_domains_may_select_distinct_named_synthetic_capture_policies() {
    let document = format!(
        r#"
{}

[[inbounds]]
name = "local-tun"
protocol = "tun"
interface_name = "capture0"
ipv4 = "10.88.0.1"
ipv4_prefix = 24

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "domain-a"
domain_suffix = ["a.example"]
inbounds = ["local-tun"]
outbound = "direct"
dns_policy = "capture-a-policy"

[[routing.rules]]
name = "domain-b"
domain_suffix = ["b.example"]
inbounds = ["local-tun"]
outbound = "direct"
dns_policy = "capture-b-policy"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#,
        dual_synthetic_capture_dns()
    );

    load_config_toml_str(&document)
        .expect("domain-disjoint routes preserve each synthetic capture's policy provenance");
}

#[test]
fn principal_ineligible_tun_route_does_not_create_cross_policy_conflict() {
    let document = format!(
        r#"
{}

[[local_users]]
name = "alice-login"
principal_id = "alice"
username = "alice"
password = {{ from = "raw", value = "test-password" }}

[[inbounds]]
name = "local-tun"
protocol = "tun"
interface_name = "capture0"
ipv4 = "10.88.0.1"
ipv4_prefix = 24

[[inbounds]]
name = "authenticated-socks"
protocol = "socks5"
local_users = ["alice-login"]

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "alice-only"
domain_suffix = ["alice.example"]
principal_ids = ["alice"]
outbound = "direct"
dns_policy = "capture-b-policy"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#,
        dual_synthetic_capture_dns()
    );

    load_config_toml_str(&document).expect(
        "the Alice-only rule is reachable on authenticated SOCKS but cannot receive anonymous TUN leases",
    );
}

#[test]
fn signed_rule_sets_are_pinned_compiled_and_visible_in_route_explain() {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let directory = TestTlsDirectory::new();
    let payload = serde_json::to_vec(&json!({
        "schema": 1,
        "id": "geo-public",
        "revision": 42,
        "expires_at_unix_secs": null,
        "domain_exact": ["API.Example"],
        "domain_suffix": ["media.example"],
        "destination_cidrs": ["203.0.113.99/24", "2001:db8::/32"]
    }))
    .expect("rule-set payload");
    let checksum: [u8; 32] = Sha256::digest(&payload).into();
    let key = Ed25519KeyPair::from_seed_unchecked(&[11_u8; 32]).expect("test signing key");
    let mut signed_message = crate::product::RULE_SET_SIGNATURE_CONTEXT.to_vec();
    signed_message.extend_from_slice(&checksum);
    let signature = key.sign(&signed_message);
    let checksum_hex = checksum
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let envelope = serde_json::to_vec(&json!({
        "schema": 1,
        "publisher": "official",
        "checksum_sha256": checksum_hex,
        "payload_base64": BASE64.encode(payload),
        "signature_base64": BASE64.encode(signature.as_ref()),
    }))
    .expect("rule-set envelope");
    std::fs::write(directory.path.join("geo-public.ruleset.json"), envelope)
        .expect("write signed rule set");
    let public_key = BASE64.encode(key.public_key().as_ref());

    let config_document = |minimum_revision: u64| {
        format!(
            r#"
{TEST_CREDENTIAL_CATALOG}

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }}]
[outbounds.security]
credential_id = "test-a"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "file", path = "mptunnel-test-certificate.pem" }}

[routing]

[[routing.rule_set_publishers]]
publisher_id = "official"
ed25519_public_key = {{ from = "base64", value = "{public_key}" }}

[[routing.rule_sets]]
rule_set_id = "geo-public"
publisher_id = "official"
minimum_revision = {minimum_revision}
file = "geo-public.ruleset.json"

[[routing.rules]]
name = "signed-domain"
domain_rule_set_ids = ["geo-public"]
decision = "allow"
outbound = "edge"

[[routing.rules]]
name = "signed-network"
destination_rule_set_ids = ["geo-public"]
stages = ["post-resolution"]
decision = "reject"

[[routing.rules]]
name = "default"
decision = "allow"
outbound = "edge"
"#
        )
    };
    let config = super::load_config_toml_str_at(&config_document(42), &directory.path)
        .expect("verified signed routing config");
    let CommandConfig::Node(node) = config.command;
    let policy = node
        .product_policy
        .expect("Product policy")
        .compile()
        .expect("compiled Product generation");

    let domain_flow = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("cdn.media.example", 443).expect("domain target"),
        SourceEndpoint::new("198.51.100.7".parse().expect("source"), 45_000),
        PrincipalId::parse("anonymous").expect("principal"),
        InboundId::parse("local-socks").expect("inbound"),
    );
    assert_eq!(
        policy
            .routes()
            .classify(RouteInput::pre_resolution(&domain_flow))
            .rule_id()
            .as_str(),
        "signed-domain"
    );

    let ip_flow = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("other.example", 443).expect("domain target"),
        SourceEndpoint::new("198.51.100.7".parse().expect("source"), 45_000),
        PrincipalId::parse("anonymous").expect("principal"),
        InboundId::parse("local-socks").expect("inbound"),
    );
    assert_eq!(
        policy
            .routes()
            .classify(RouteInput::post_resolution(
                &ip_flow,
                "203.0.113.7".parse().expect("resolved address"),
            ))
            .rule_id()
            .as_str(),
        "signed-network"
    );
    let explanation = policy
        .routes()
        .explain(RouteInput::pre_resolution(&ip_flow));
    let signed_domain = explanation
        .rules()
        .iter()
        .find(|trace| trace.rule_id().as_str() == "signed-domain")
        .expect("signed-domain trace");
    assert_eq!(
        signed_domain.first_mismatch(),
        Some(RouteMismatch::DomainRuleSet)
    );
    let referenced = signed_domain.domain_rule_sets();
    assert_eq!(referenced.len(), 1);
    assert_eq!(referenced[0].id().as_str(), "geo-public");
    assert_eq!(referenced[0].publisher().as_str(), "official");
    assert_eq!(referenced[0].revision(), 42);

    let rollback = super::load_config_toml_str_at(&config_document(43), &directory.path)
        .expect_err("minimum revision rejects rollback");
    assert!(
        rollback
            .to_string()
            .contains("revision 42 is below configured minimum 43")
    );
}

#[test]
fn routing_rejects_a_dead_concrete_inbound_network_source_intersection() {
    let error = load_config_toml_str(
        r#"
[[inbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7443" }]

[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "dead-source-selector"
inbounds = ["edge"]
networks = ["tcp"]
source_cidrs = ["198.51.100.0/24"]
decision = "allow"
outbound = "direct"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#,
    )
    .expect_err("MPP inbound cannot satisfy a source endpoint selector");

    assert!(matches!(
        error,
        ConfigFileError::Config(ConfigError::ProductPolicy(message))
            if message.contains("dead-source-selector")
                && message.contains("cannot match any configured L4 inbound")
    ));
}

#[test]
fn routing_rejects_a_concrete_principal_unreachable_on_selected_inbound() {
    let error = load_config_toml_str(
        r#"
[[inbounds]]
name = "local"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "unreachable-principal"
inbounds = ["local"]
principal_ids = ["alice"]
decision = "allow"
outbound = "direct"

[[routing.rules]]
name = "default-reject"
decision = "reject"
"#,
    )
    .expect_err("unauthenticated local proxy exposes only anonymous");

    assert!(matches!(
        error,
        ConfigFileError::NameSelector(message)
            if message.contains("unreachable-principal")
                && message.contains("principal_ids")
                && message.contains("alice")
                && message.contains("matches no configured names in this scope")
    ));
}

#[test]
fn routing_rules_allow_an_implicit_reject_default_and_require_existing_typed_targets() {
    let implicit_default = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]
[outbounds.security]
credential_id = "test-a"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
[[routing.rules]]
name = "only-specific"
domain_suffix = ["example.com"]
outbound = "edge"
"#,
    )
    .expect("an omitted decision selects the sole egress and unmatched traffic rejects");
    let CommandConfig::Node(node) = implicit_default.command;
    let policy = node
        .product_policy
        .expect("L4 policy")
        .compile()
        .expect("compiled routing policy");
    let unmatched = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("outside.test", 443).expect("target"),
        SourceEndpoint::new("192.0.2.10".parse().expect("source"), 40_000),
        PrincipalId::parse("anonymous").expect("principal"),
        InboundId::parse("local-socks").expect("inbound"),
    );
    let decision = policy
        .routes()
        .classify(RouteInput::pre_resolution(&unmatched));
    assert!(matches!(
        decision.action().disposition(),
        RouteDisposition::Reject
    ));
    assert!(decision.is_implicit());

    let missing_target = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]
[outbounds.security]
credential_id = "test-a"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "missing"
"#,
    )
    .expect_err("referenced outbound must exist");
    assert!(matches!(
        missing_target,
        ConfigFileError::RoutingRuleMissingOutbound { outbound, .. } if outbound == "missing"
    ));
}

#[test]
fn routing_generation_is_internal_and_reloads_receive_distinct_shared_identities() {
    let document = r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.balancers]]
name = "all-direct"
strategy = "round-robin"
members = [{ outbound = "direct" }]

[[routing.rules]]
name = "default"
balancer = "all-direct"
"#;
    let first = load_config_toml_str(document).expect("first config generation");
    let second = load_config_toml_str(document).expect("replacement config generation");
    let CommandConfig::Node(first) = first.command;
    let CommandConfig::Node(second) = second.command;
    let first_routing = first.product_policy.as_ref().expect("routing generation");
    let second_routing = second.product_policy.as_ref().expect("routing generation");

    assert_ne!(first_routing.generation, 0);
    assert_eq!(first_routing.generation, first.dns_policy.generation);
    assert_eq!(
        first_routing.generation,
        first.gateway_balancers[0].generation
    );
    assert_ne!(first_routing.generation, second_routing.generation);

    let public_generation = document.replacen("[routing]", "[routing]\ngeneration = 7", 1);
    assert!(matches!(
        load_config_toml_str(&public_generation),
        Err(ConfigFileError::Toml(_))
    ));
}

#[test]
fn routing_omitted_identity_selectors_and_scalar_wildcards_both_mean_any() {
    for selectors in ["", "inbounds = \"*\"\nprincipal_ids = \"*\""] {
        let document = format!(
            r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
{selectors}
outbound = "direct"
"#
        );
        let config = load_config_toml_str(&document).expect("identity wildcard route");
        let CommandConfig::Node(node) = config.command;
        let rule = &node.product_policy.expect("routing policy").routes[0];
        assert!(rule.matcher.inbounds.is_all());
        assert!(rule.matcher.principals.is_all());
        assert_eq!(rule.action.disposition(), RouteDisposition::Allow);
    }
}

#[test]
fn routing_schema_rejects_unsupported_runtime_metadata_selectors() {
    for field in [
        "interfaces",
        "process_names",
        "process_paths",
        "process_packages",
        "tls_server_names",
        "http_hosts",
        "quic_server_names",
    ] {
        let document = format!(
            r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
{field} = []
decision = "allow"
outbound = "direct"
"#
        );
        let error = load_config_toml_str(&document)
            .expect_err("unsupported route selector must be rejected by strict TOML parsing");
        let rendered = error.to_string();
        assert!(
            rendered.contains("unknown field") && rendered.contains(field),
            "unexpected error for {field}: {rendered}"
        );
    }
}

#[test]
fn routing_terminal_actions_are_strict_targetless_and_compile() {
    let config = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "quic://127.0.0.1:7443" }]
[outbounds.security]
credential_id = "test-a"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[routing]
[[routing.rules]]
name = "default-deny"
decision = "reject"
"#,
    )
    .expect("reject policy");
    let CommandConfig::Node(node) = config.command;
    let policy = node
        .product_policy
        .expect("policy")
        .compile()
        .expect("policy");
    let flow = FlowContext::new(
        Network::Tcp,
        ProtocolTarget::from_host_port("example.com", 443).expect("target"),
        SourceEndpoint::new("198.51.100.1".parse().expect("source"), 41_000),
        PrincipalId::parse("anonymous").expect("principal"),
        InboundId::parse("local-socks").expect("inbound"),
    );
    let decision = policy.routes().classify(RouteInput::pre_resolution(&flow));
    assert_eq!(decision.action().disposition(), RouteDisposition::Reject);
    assert!(decision.action().egress().is_none());
    assert_eq!(decision.action().initial_demand(), InitialDemand::Automatic);

    let unsupported_reset = load_config_toml_str(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[routing]
[[routing.rules]]
name = "default-deny"
decision = "reset"
"#,
    )
    .expect_err("generic reset action must not be accepted");
    let diagnostic = unsupported_reset.to_string();
    assert!(
        diagnostic.contains("configuration document is invalid")
            && diagnostic.contains("line")
            && diagnostic.contains("column"),
        "unexpected reset-action error: {unsupported_reset}"
    );
    assert!(!diagnostic.contains("reset"));
}

#[test]
fn product_admission_is_strict_finite_and_independent_from_core_resources() {
    let document = |admission: &str| {
        format!(
            r#"
{admission}

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[routing]
[[routing.rules]]
name = "default-deny"
decision = "reject"
"#
        )
    };
    let config = load_config_toml_str(&document(
        r#"
[admission]
max_live_flows = 2000
max_concurrent_work = 300
max_live_flows_per_principal = 800
max_live_flows_per_outbound = 1200
max_connects_per_outbound = 200
max_live_flows_per_target = 120
max_connects_per_target = 24
max_dns_work = 80
"#,
    ))
    .expect("explicit Product admission");
    assert_eq!(
        config.admission,
        ProductAdmissionConfig {
            max_live_flows: 2_000,
            max_concurrent_work: 300,
            max_live_flows_per_principal: 800,
            max_live_flows_per_outbound: 1_200,
            max_connects_per_outbound: 200,
            max_live_flows_per_target: 120,
            max_connects_per_target: 24,
            max_dns_work: 80,
        }
    );
    assert_eq!(
        config.resources,
        ResourceLimits::default(),
        "Product admission does not rewrite Core resource limits"
    );

    for invalid in [
        "[admission]\nmax_live_flows = 0",
        "[admission]\nmax_live_flows = 4\nmax_live_flows_per_principal = 5",
        "[admission]\nmax_concurrent_work = 4\nmax_dns_work = 5",
        "[admission]\nmax_live_flows_per_target = 2\nmax_connects_per_target = 3",
    ] {
        assert!(
            matches!(
                load_config_toml_str(&document(invalid)),
                Err(ConfigFileError::Config(ConfigError::ProductAdmission(_)))
            ),
            "invalid Product admission document unexpectedly passed: {invalid}"
        );
    }

    let unknown = document("[admission]\nunbounded_flows = true");
    assert!(matches!(
        load_config_toml_str(&unknown),
        Err(ConfigFileError::Toml(_))
    ));
}

fn webhook_parser_base(webhooks: &str) -> String {
    format!(
        r#"
[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "notify-direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "notify-direct"

{webhooks}
"#
    )
}

fn activate_commented_config_section(document: &str, marker: &str) -> String {
    let mut in_section = false;
    document
        .lines()
        .map(|line| {
            if line.contains(marker) {
                in_section = true;
                return line.to_string();
            }
            if in_section && let Some(candidate) = line.strip_prefix("# ") {
                let is_table = candidate.starts_with('[');
                let is_assignment = candidate.split_once('=').is_some_and(|(key, _)| {
                    let key = key.trim();
                    !key.is_empty()
                        && key.chars().all(|character| {
                            character.is_ascii_alphanumeric()
                                || matches!(character, '_' | '-' | '.')
                        })
                });
                if is_table || is_assignment {
                    return candidate.to_string();
                }
            }
            line.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn comprehensive_webhook_fixtures() -> String {
    let reference = include_str!("../../examples/config.reference.toml");
    let marker = "# Optional lifecycle HTTP callbacks.";
    let section_start = reference.find(marker).expect("reference webhook section");
    let webhooks = activate_commented_config_section(&reference[section_start..], marker)
        .replace("notify-authorization.txt", TEST_PROXY_PASSWORD_FILE)
        .replace("notify-ca.pem", TEST_CERTIFICATE_FILE);
    let mut document = r#"
[dns]
default = "system"
[[dns.servers]]
name = "system"
protocol = "system"
[[dns.policies]]
name = "system"
servers = ["system"]

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[inbounds]]
name = "mpp-listener"
protocol = "mpp"
paths = [
  { name = "path-1", endpoint = "tcp://127.0.0.1:7443" },
  { name = "path-2", endpoint = "quic://127.0.0.1:7443" },
]
[inbounds.security]
credential_ids = ["test-default"]
tls_certificate_chain = { from = "file", path = "mptunnel-test-certificate.pem" }
tls_private_key = { from = "file", path = "mptunnel-test-private-key.pem" }

[[outbounds]]
name = "edge-mpp"
protocol = "mpp"
paths = [
  { name = "path-1", endpoint = "tcp://127.0.0.1:7443" },
  { name = "path-2", endpoint = "quic://127.0.0.1:7443" },
]
[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "edge-mpp-secondary"
protocol = "mpp"
paths = [{ name = "path-1", endpoint = "tcp://127.0.0.1:7444" }]
[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = { from = "file", path = "mptunnel-test-certificate.pem" }

[[outbounds]]
name = "direct-egress"
protocol = "direct"

[[outbounds]]
name = "socks5-egress"
protocol = "socks5"
endpoint = "127.0.0.1:1080"

[routing]
[[routing.rules]]
name = "default"
outbound = "direct-egress"

[[routing.balancers]]
name = "edge-balancer"
strategy = "least-latency"
members = [
  { outbound = "edge-mpp" },
  { outbound = "edge-mpp-secondary" },
]

[[routing.balancers]]
name = "egress-fallback"
strategy = "ordered-failover"
members = [{ outbound = "direct-egress" }, { outbound = "socks5-egress" }]
"#
    .to_string();
    document.push_str(&webhooks);
    document
}

#[test]
fn role_specific_webhook_examples_parse_when_uncommented() {
    let client = activate_commented_config_section(
        include_str!("../../examples/client.toml"),
        "# Optional path outage/recovery callback.",
    )
    .replace("server-cert.pem", TEST_CERTIFICATE_FILE)
    .replace("mpp-transport.key", TEST_TRANSPORT_SECRET_FILE);
    let config = load_config_toml_str(&client).expect("uncommented client webhook example");
    let CommandConfig::Node(client) = config.command;
    assert_eq!(client.webhooks.rules.len(), 1);
    assert_eq!(client.webhooks.rules[0].name, "path-recovery");
    assert_eq!(client.webhooks.rules[0].when.branches.len(), 2);

    let server = activate_commented_config_section(
        include_str!("../../examples/server.toml"),
        "# Optional callbacks for authenticated peer/session lifecycle.",
    )
    .replace("server-cert.pem", TEST_CERTIFICATE_FILE)
    .replace("server-key.pem", TEST_PRIVATE_KEY_FILE)
    .replace("mpp-transport.key", TEST_TRANSPORT_SECRET_FILE);
    let config = load_config_toml_str(&server).expect("uncommented server webhook examples");
    let CommandConfig::Node(server) = config.command;
    assert_eq!(server.webhooks.rules.len(), 2);
    assert_eq!(server.webhooks.rules[0].name, "peer-session-state");
    assert_eq!(server.webhooks.rules[1].name, "peer-addresses");
}

#[test]
fn comprehensive_webhook_reference_parses_with_optional_source_fixtures() {
    let document = comprehensive_webhook_fixtures();
    let config = load_config_toml_str(&document)
        .expect("comprehensive webhook reference with named source/egress fixtures");
    let CommandConfig::Node(node) = config.command;

    assert_eq!(node.webhooks.rules.len(), 8);
    assert_eq!(node.webhooks.delivery_defaults.max_attempts, 1);
    for event in EventKind::ALL {
        assert!(
            node.webhooks.rules.iter().any(|rule| {
                rule.when
                    .branches
                    .iter()
                    .any(|branch| branch.events.contains(&event))
            }),
            "comprehensive reference omits parsed event {event}"
        );
    }
    let path_rule = node
        .webhooks
        .rules
        .iter()
        .find(|rule| rule.name == "path-lifecycle")
        .expect("path lifecycle rule");
    assert_eq!(path_rule.delivery.max_attempts, 3);
    assert_eq!(path_rule.delivery.initial_backoff, Duration::from_secs(1));
    assert_eq!(path_rule.delivery.max_backoff, Duration::from_secs(5));
}

#[test]
fn webhook_events_list_uses_default_queue_and_allows_unfiltered_event_types() {
    let config = load_config_toml_str(&webhook_parser_base(
        r#"
[[webhooks.rules]]
name = "events"
[webhooks.rules.when]
events = ["path.state_changed", "path.probe_completed"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    ))
    .expect("public webhook TOML parser accepts an event list");
    let CommandConfig::Node(node) = config.command;
    assert_eq!(node.webhooks.rules.len(), 1);
    assert_eq!(
        node.webhooks.rules[0].when.branches[0].events,
        [EventKind::PathStateChanged, EventKind::PathProbeCompleted]
    );
    assert_eq!(node.webhooks.max_in_flight, 4);
    assert_eq!(node.webhooks.max_pending_deliveries, 256);
    assert_eq!(node.webhooks.max_pending_bytes, 1_048_576);
    assert_eq!(node.webhooks.delivery_defaults.max_attempts, 1);
}

#[test]
fn webhook_when_any_and_delivery_defaults_inherit_with_rule_overrides() {
    let config = load_config_toml_str(&webhook_parser_base(
        r#"
[webhooks.delivery]
timeout_s = 8
max_age_s = 20
max_attempts = 3
initial_backoff_s = 1
max_backoff_s = 4

[[webhooks.rules]]
name = "down-and-rechecks"
[webhooks.rules.when]
[[webhooks.rules.when.any]]
events = ["path.state_changed"]
from = ["up"]
to = ["down"]
[[webhooks.rules.when.any]]
events = ["path.probe_completed"]
probe_state_at_start = ["down"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
json = { type = "{event.type}" }
[webhooks.rules.delivery]
timeout_s = 5
"#,
    ))
    .expect("public webhook TOML with when.any");
    let CommandConfig::Node(node) = config.command;
    let policy = node.webhooks.rules[0].delivery;
    assert_eq!(policy.timeout, Duration::from_secs(5));
    assert_eq!(policy.max_age, Duration::from_secs(20));
    assert_eq!(policy.max_attempts, 3);
    assert_eq!(policy.initial_backoff, Duration::from_secs(1));
    assert_eq!(policy.max_backoff, Duration::from_secs(4));
    assert_eq!(node.webhooks.rules[0].when.branches.len(), 2);
}

#[test]
fn webhook_when_requires_exactly_one_of_events_or_any() {
    let make_rule = |when| {
        webhook_parser_base(&format!(
            r#"
[[webhooks.rules]]
name = "invalid-when"
[webhooks.rules.when]
{when}
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#
        ))
    };
    let both = make_rule(
        "events = [\"path.state_changed\"]\n\n[[webhooks.rules.when.any]]\nevents = [\"path.probe_completed\"]",
    );
    assert!(matches!(
        load_config_toml_str(&both),
        Err(ConfigFileError::Webhook(_))
    ));
    let neither = make_rule("");
    assert!(matches!(
        load_config_toml_str(&neither),
        Err(ConfigFileError::Webhook(_))
    ));
}

#[test]
fn webhook_rejects_durations_that_overflow_runtime_deadlines() {
    let max_toml_seconds = i64::MAX as u64;
    let delivery = webhook_parser_base(
        r#"
[webhooks.delivery]
max_age_s = 9223372036854775807

[[webhooks.rules]]
name = "events"
[webhooks.rules.when]
events = ["path.state_changed"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    );
    assert_webhook_duration_parse_matches_instant_range(&delivery, max_toml_seconds);

    let interval = webhook_parser_base(
        r#"
[[webhooks.rules]]
name = "periodic"
[webhooks.rules.when]
events = ["path.interval"]
interval_s = 9223372036854775807
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    );
    assert_webhook_duration_parse_matches_instant_range(&interval, max_toml_seconds);

    let retry = webhook_parser_base(
        r#"
[webhooks.delivery]
max_attempts = 2
initial_backoff_s = 9223372036854775807
max_backoff_s = 9223372036854775807

[[webhooks.rules]]
name = "events"
[webhooks.rules.when]
events = ["path.state_changed"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    );
    assert_webhook_duration_parse_matches_instant_range(&retry, max_toml_seconds);
}

fn assert_webhook_duration_parse_matches_instant_range(document: &str, seconds: u64) {
    let duration = Duration::from_secs(seconds);
    let representable = std::time::Instant::now().checked_add(duration).is_some();
    assert_eq!(
        load_config_toml_str(document).is_ok(),
        representable,
        "webhook config deadline validation should match this platform's Instant range"
    );
}

#[test]
fn webhook_model_rejects_duration_max_for_deadline_fields() {
    let default = DeliveryPolicy::default();
    for policy in [
        DeliveryPolicy {
            timeout: Duration::MAX,
            ..default
        },
        DeliveryPolicy {
            max_age: Duration::MAX,
            ..default
        },
        DeliveryPolicy {
            initial_backoff: Duration::MAX,
            ..default
        },
        DeliveryPolicy {
            max_backoff: Duration::MAX,
            ..default
        },
    ] {
        assert!(policy.validate().is_err());
    }

    let config = load_config_toml_str(&webhook_parser_base(
        r#"
[[webhooks.rules]]
name = "periodic"
[webhooks.rules.when]
events = ["path.interval"]
interval_s = 1
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    ))
    .expect("baseline model for webhook duration checks");
    let CommandConfig::Node(mut node) = config.command;

    node.webhooks.shutdown_timeout = Duration::MAX;
    assert!(node.webhooks.validate().is_err());
    node.webhooks.shutdown_timeout = WebhookConfig::default().shutdown_timeout;
    node.webhooks.rules[0].interval = Some(Duration::MAX);
    assert!(node.webhooks.validate().is_err());
}

#[test]
fn webhook_delivery_only_native_target_activates_outbound_and_as_is_dns_plan() {
    let config = load_config_toml_str(
        r#"
[dns]
default = "base-dns"
[[dns.servers]]
name = "system"
protocol = "system"
[[dns.policies]]
name = "base-dns"
servers = ["system"]
[[dns.policies]]
name = "notify-dns"
servers = ["system"]

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "route-direct"
protocol = "direct"
[[outbounds]]
name = "notify-direct"
protocol = "direct"

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "route-direct"

[[webhooks.rules]]
name = "delivery-only"
[webhooks.rules.when]
events = ["path.state_changed"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
target_resolution = "as-is"
dns_policy = "notify-dns"
"#,
    )
    .expect("native webhook target config");
    let CommandConfig::Node(node) = config.command;
    let active = node.compile_active_graph().expect("compile active graph");
    assert!(active.contains_outbound(&crate::product::OutboundId::parse("notify-direct").unwrap()));
    assert!(
        active
            .dns_activation
            .contains(&crate::product::DnsPlanId::parse("notify-dns").unwrap())
    );
}

fn webhook_mpp_dns_cycle_document(notify_endpoint: &str) -> String {
    format!(
        r#"
[dns]
default = "routed-dns"
[[dns.servers]]
name = "resolver"
protocol = "doh"
address = "1.1.1.1:443"
tls_name = "cloudflare-dns.com"
path = "/dns-query"
outbound = "edge"
[[dns.policies]]
name = "routed-dns"
servers = ["resolver"]

[[inbounds]]
name = "local-socks"
protocol = "socks5"

[[outbounds]]
name = "route-direct"
protocol = "direct"
[[outbounds]]
name = "edge"
protocol = "mpp"
paths = [{{ name = "edge-path", endpoint = "quic://127.0.0.1:7443" }}]
[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "file", path = "{TEST_CERTIFICATE_FILE}" }}
[[outbounds]]
name = "notify-mpp"
protocol = "mpp"
paths = [{{ name = "notify-path", endpoint = {notify_endpoint:?} }}]
[outbounds.security]
credential_id = "test-default"
tls_server_name = "mptunnel.test"
tls_pinned_certificate = {{ from = "file", path = "{TEST_CERTIFICATE_FILE}" }}

[routing]
[[routing.rules]]
name = "default"
decision = "allow"
outbound = "route-direct"

[[webhooks.rules]]
name = "notify"
[webhooks.rules.when]
events = ["path.state_changed"]
outbounds = ["edge"]
[webhooks.rules.target]
url = "https://192.0.2.10/hook"
outbound = "notify-mpp"
target_resolution = "as-is"
"#
    )
}

#[test]
fn webhook_dns_graph_skips_ip_literals_and_rejects_mpp_carrier_dns_cycles() {
    let literal = webhook_mpp_dns_cycle_document("tcp://127.0.0.2:8443");
    load_config_toml_str(&literal).unwrap_or_else(|error| {
        panic!("literal webhook and MPP carrier endpoints should load: {error:?}")
    });

    let domain = webhook_mpp_dns_cycle_document("tcp://notify.example.net:8443");
    assert!(matches!(
        load_config_toml_str(&domain),
        Err(ConfigFileError::Config(ConfigError::Webhook(message)))
            if message.contains("observes MPP outbound \"edge\"")
    ));
}

#[test]
fn webhook_balancer_health_filters_use_aggregate_health_states() {
    let allowed = webhook_parser_base(
        r#"
[[webhooks.rules]]
name = "health"
[webhooks.rules.when]
events = ["balancer.member_changed"]
field = ["health"]
from = ["healthy"]
to = ["unhealthy"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    );
    assert!(load_config_toml_str(&allowed).is_ok());

    let rejected = webhook_parser_base(
        r#"
[[webhooks.rules]]
name = "health"
[webhooks.rules.when]
events = ["balancer.member_changed"]
field = ["health"]
from = ["backing-off"]
[webhooks.rules.target]
url = "https://notify.example.net/hook"
outbound = "notify-direct"
"#,
    );
    assert!(matches!(
        load_config_toml_str(&rejected),
        Err(ConfigFileError::Webhook(_))
    ));
}

#[test]
fn datagram_entry_resources_preserve_legacy_limits_and_explicit_independence() {
    for ack in [1, 17, ResourceLimits::default().max_ack_ranges] {
        let legacy: ResourceFileConfig =
            toml::from_str(&format!("max_ack_ranges = {ack}")).unwrap();
        let legacy = legacy.into_limits();
        legacy.validate().unwrap();
        assert_eq!(legacy.max_datagram_replay_entries, None);
        assert_eq!(legacy.max_datagram_response_cache_entries, None);
        let mux = crate::mux::MuxLimits::from(legacy);
        assert_eq!(mux.max_datagram_replay_entries, ack);
        assert_eq!(mux.max_datagram_response_cache_entries, ack);
        let explicit: ResourceFileConfig = toml::from_str(&format!(
            "max_ack_ranges = {ack}\nmax_datagram_replay_entries = 3\nmax_datagram_response_cache_entries = 5"
        )).unwrap();
        let explicit = explicit.into_limits();
        explicit.validate().unwrap();
        let mux = crate::mux::MuxLimits::from(explicit);
        assert_eq!(mux.max_datagram_replay_entries, 3);
        assert_eq!(mux.max_datagram_response_cache_entries, 5);
        assert_eq!(
            crate::protocol::codec::CodecLimits::from(explicit).max_ack_ranges,
            ack
        );
    }
}

#[test]
fn datagram_entry_resources_reject_zero_and_resolve_overrides_separately() {
    use crate::performance::ResourceLimitError;
    for (name, expected) in [
        (
            "max_datagram_replay_entries",
            ResourceLimitError::DatagramReplayEntryLimitZero,
        ),
        (
            "max_datagram_response_cache_entries",
            ResourceLimitError::DatagramResponseCacheEntryLimitZero,
        ),
    ] {
        let zero: ResourceFileConfig = toml::from_str(&format!("{name} = 0")).unwrap();
        assert_eq!(zero.into_limits().validate(), Err(expected));
        let config_error = crate::config::ConfigError::from(expected);
        assert!(config_error.to_string().contains("greater than zero"));
    }
    let limits = ResourceLimits {
        max_ack_ranges: 7,
        max_datagram_replay_entries: Some(2),
        ..ResourceLimits::default()
    };
    let mux = crate::mux::MuxLimits::from(limits);
    assert_eq!(mux.max_datagram_replay_entries, 2);
    assert_eq!(mux.max_datagram_response_cache_entries, 7);
    let mux = crate::mux::MuxLimits::from(ResourceLimits {
        max_datagram_replay_entries: None,
        max_datagram_response_cache_entries: Some(4),
        ..limits
    });
    assert_eq!(mux.max_datagram_replay_entries, 7);
    assert_eq!(mux.max_datagram_response_cache_entries, 4);
}

#[path = "tests_selectors.rs"]
mod selectors;
