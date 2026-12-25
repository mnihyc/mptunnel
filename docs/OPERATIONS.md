# Operations

## Platform check

Run before installing a service or enabling TUN mode:

```bash
mptunnel platform
```

It reports the OS/architecture, expected packet-device backend and privileges,
host-lifecycle guidance, and release target matrix. Only Linux
`/dev/net/tun` accessibility is probed immediately; other packet-device
providers open their device when the runtime starts.

## Privileges

SOCKS5, HTTP CONNECT, and mixed SOCKS5/HTTP CONNECT ingress need no elevated
privilege when bound to normal user ports. TUN mode needs host-approved network
privileges.

- **Linux**: TUN and route setup need `CAP_NET_ADMIN` or equivalent service
  capability. Ports below 1024 need `CAP_NET_BIND_SERVICE`.
- **macOS**: proxy mode can run as an ordinary user. VPN packet flow
  and route/DNS publication require a signed, entitled Network Extension host;
  a privileged process supervisor alone is insufficient.
- **Windows**: keep the package's architecture-matched `wintun.dll` beside
  `mptunnel.exe`; managed VPN auto-discovers that sibling DLL. Wintun creation
  and route/DNS changes require an elevated process or service wrapper.
- **Android**: the embedding application obtains user `VpnService` consent,
  establishes the descriptor, and owns addresses, routes, MTU, revocation, JNI,
  and service lifecycle.

Catch-all Android hosts must call `runtime::run_with_vpn_host_providers` with:

- a `platform::PacketDeviceProvider` for the established `VpnService`
  descriptor;
- a `transport::CarrierNetworkProvider` that resolves and constructs MPP
  carrier sockets on the selected native network; and
- one `transport::HostSocketProtector` that synchronously calls
  `VpnService.protect` for the borrowed descriptor it receives.

The same protector is applied exactly once to every carrier and
MPTUNNEL-created native target/proxy/DNS TCP/UDP socket, after source binding
and before connect or first send. Returning an error drops the socket and fails
the egress attempt closed. On these strict callback APIs, operating-system DNS
policies are rejected before device or socket startup: OS resolver sockets are
hidden from this callback and therefore cannot safely bypass a catch-all VPN.
Configure a DNS server with a literal `address`, optionally routed through an
`outbound`, instead.
Never close or retain the borrowed descriptor; duplicate it explicitly if the
host needs separate ownership. The carrier provider must only resolve,
select/bind a native network, and create the socket; it must not invoke the
protector independently. Apple packet-tunnel embeddings use the same callback
for their equivalent native-network exclusion or binding.

The Android JNI `nativeStart` protector is nullable as one explicit alternative
host contract. Passing a non-null callback selects the strict behavior above.
Passing null is valid only when the embedding application has excluded its own
package/process from the VPN: that process-wide exclusion must already place
every MPTUNNEL carrier, direct/proxy egress, and internally created DNS socket
on the ordinary host network. This is a whole native-socket ownership choice,
not a DNS-only exception, and it does not force internal DNS direct: an
internal DNS upstream configured through an `outbound` still uses that
outbound. MPP endpoint hostnames still use the host system carrier resolver.
Android VPN DNS publication and the DNS traffic originating from VPN client
applications remain owned by the embedding application and can traverse its
local proxy independently of MPTUNNEL's internal `[dns]` policy. Never pass
null while the embedding process itself is captured by the VPN.

`run_with_packet_device_provider` and `run_with_host_providers` leave some
egress socket classes on system behavior and are not valid for a catch-all
embedded VPN. `run_with_all_host_providers` remains an advanced seam for hosts
that deliberately own separate adapters.

## Runtime supervision

```bash
mptunnel --supervise ...
```

`--supervise` restarts failed runtime generations with bounded exponential
backoff.

Use the host service manager as the outer process guard. A Windows SCM wrapper
is optional operational integration rather than a missing VPN adapter; Android
lifecycle callbacks remain owned by the embedding application.

### Process logs

```toml
[logging]
level = "info"          # off, error, warn, info, or debug
format = "text"         # text or json
console = true          # standard error
# file = "logs/mptunnel.log"
flow_events = false
```

The console and optional append-only file receive the same structured text or
newline-delimited JSON records. Relative file paths are resolved beside
`config.toml`, while absolute paths are used as written; their parent directory
must already exist. A CLI-relative `--log-file` is resolved by the operating
system from the process working directory. The log file must not alias the
canonical configuration document or its recovery sidecars. Check-only and API
validation never create the file. Startup fails clearly if a requested file
cannot be opened, and API apply rejects an unusable sink before it can replace
or interrupt the active runtime.

Default text records use UTC RFC 3339 time, an uppercase level, and one stable
`component.event` name:

```text
2026-08-06T02:14:03.482Z INFO  process.starting: MPTUNNEL <version> starting
2026-08-06T02:14:03.483Z INFO  configuration.loaded: Loaded ./config.toml (revision <revision>)
2026-08-06T02:14:03.491Z INFO  inbound.listening: local-socks: SOCKS5 listening on 127.0.0.1:1080
2026-08-06T02:14:03.496Z INFO  process.generation_ready: runtime generation <revision> is ready
```

Startup records identify the configuration generation and safely summarize
configured inbounds, outbounds, MPP paths, balancers, DNS, and management
listeners. Lifecycle records never include credentials, tokens, or keys, and
sensitive forms in fault messages are redacted. Listener records are emitted
only after binding succeeds; generation readiness means the configured local
listeners and host-facing services have started. Outbound carrier health is
independent and remains visible through path diagnostics.

Startup also launches one process-scoped update check against GitHub's public
latest-release API. It uses a direct, server-authenticated HTTPS connection to
`api.github.com`, sends no credentials or machine identity, and therefore
reveals only the request's public source address and timing to GitHub. The
five-second bounded task never gates listeners, readiness, forwarding, or
shutdown. It reports `update.available` with the canonical GitHub release URL,
`update.current` with the newest checked tag, or `update.check_failed` at
information level when the network or metadata is unavailable.

Simple CLI profiles expose the same common settings through `--log-level`,
`--log-format`, `--log-file`, `--log-no-console`, and `--log-flow-events`.
The matching environment variables are `MPTUNNEL_LOG_LEVEL`,
`MPTUNNEL_LOG_FORMAT`, `MPTUNNEL_LOG_FILE`, `MPTUNNEL_LOG_NO_CONSOLE`, and
`MPTUNNEL_LOG_FLOW_EVENTS`.

When logging is enabled, at least the console or file sink must be enabled.
Flow events require at least `info`, because they are information records. `error` means
the process or a configured sink cannot continue; `warn` means the service is
still running but degraded, retrying, saturated, or recovering; `info` covers
configuration and service lifecycle transitions. `debug` includes those levels
and adds an immediate per-connection trace for routed L4 traffic.

Each debug trace uses one process-local, monotonically increasing `id`. Every
record repeats the same immutable ingress context so an isolated routing,
balancer, or outbound line still identifies the accepted request. Event-owned
fields then describe only that component's decision or outcome:

```text
2026-08-06T02:15:10.100Z DEBUG inbound.accepted: id=17 network=tcp origin="local_inbound" inbound="local-socks" principal="anonymous" source="127.0.0.1:52144" source_kind="local_peer" requested_destination="example.com:443"
2026-08-06T02:15:10.101Z DEBUG routing.selected: id=17 network=tcp origin="local_inbound" inbound="local-socks" principal="anonymous" source="127.0.0.1:52144" source_kind="local_peer" requested_destination="example.com:443" rule="default" decision="allow" egress="outbound:remote-mpp" target_resolution="full-resolve"
2026-08-06T02:15:10.102Z DEBUG outbound.connecting: id=17 network=tcp origin="local_inbound" inbound="local-socks" principal="anonymous" source="127.0.0.1:52144" source_kind="local_peer" requested_destination="example.com:443" outbound="remote-mpp" outbound_destination="198.51.100.8:443" protocol="mpp" attempt=1
2026-08-06T02:15:10.118Z DEBUG outbound.connected: id=17 network=tcp origin="local_inbound" inbound="local-socks" principal="anonymous" source="127.0.0.1:52144" source_kind="local_peer" requested_destination="example.com:443" outbound="remote-mpp" outbound_destination="198.51.100.8:443" protocol="mpp" underlay="tcp" mpp_path="primary-tcp" attempt=1
2026-08-06T02:15:10.118Z DEBUG inbound.established: id=17 network=tcp origin="local_inbound" inbound="local-socks" principal="anonymous" source="127.0.0.1:52144" source_kind="local_peer" requested_destination="example.com:443"
```

The JSON format exposes the same common and event-owned fields without parsing
the text message. For example, a server-side MPP route record may be:

```json
{"timestamp_unix_ms":1785982510101,"level":"debug","component":"routing","event":"selected","connection_id":"42","network":"tcp","origin":"mpp_inbound","inbound":"edge-in","principal":"alice","source":"203.0.113.7:51000","source_kind":"mpp_carrier_peer","requested_destination":"example.net:443","session_id":"91","ingress_underlay":"quic","ingress_path":"mobile-quic","ingress_path_id":"7","ingress_path_instance":"44","rule":"default","decision":"allow","egress":"outbound:direct","target_resolution":"as-is"}
```

The trace begins after an L4 inbound has authenticated (when applicable),
parsed a target, and accepted the logical request; it is not a raw-socket or
pre-authentication access log. Common fields are `network`, `origin`, `inbound`,
`principal`, and `requested_destination`. Local inbounds also report the local
socket peer as `source` with `source_kind="local_peer"`. An MPP inbound instead
reports the server-observed opening carrier endpoint with
`source_kind="mpp_carrier_peer"`, plus `session_id`, `ingress_underlay`,
`ingress_path_id`, and `ingress_path_instance`; `ingress_path` appears only when
that carrier maps to a named configured path. A carrier peer can be a NAT or
proxy endpoint. It is not a forwarded application-client address and never
becomes source-CIDR routing evidence.

Routing owns the exact winning `rule`, configured `egress`, and
`target_resolution`. A balancer owns each member choice. Outbound records own
the configured outbound, protocol, attempt, outcome, and
`outbound_destination`: a hostname delegated as-is or the ordered literal
candidate set passed after resolution. This remains separate from immutable
`requested_destination`; when full resolution changes a hostname into an IP,
both are visible. A connected reliable MPP outbound also reports its selected
TCP/QUIC `underlay` and configured `mpp_path`, distinct from the `ingress_*`
fields. Direct routes omit the balancer record. For UDP, one trace represents
the logical association becoming ready, not every packet; per-packet MPP path
choices are intentionally omitted because they may change. Rejected and
dropped requests stop at the routing record. MPP L3 packets, internal
DNS/probe traffic, and raw carrier authentication remain outside this
connection trace; use the management path and session views for current
carrier state.

All records are length-bounded and remove terminal control characters. Repeated
saturation and fault records are rate-limited per call site and report the
suppressed count on the next record. Authorization, cookies, tokens, passwords,
credential secrets, and private-key forms are redacted as a final defense.
Debug connection records are not rate-limited, so all attempts are visible
while `debug` remains enabled and the sink remains writable. Repeated common
context increases log volume and cardinality per connection; source/carrier
endpoints, destinations, session/path identities, and authenticated principal
IDs are privacy-sensitive. Records never add credential IDs, credentials,
secrets, payloads, or per-packet data. All dynamic fields remain bounded,
control-sanitized, and secret-redacted.

`flow_events = true` additionally emits one sanitized
open and close record for each observable flow, including its inbound,
destination, selected concrete outbound, duration, outcome, and byte/packet
counts. It deliberately omits source addresses, principals, credentials,
session/protocol IDs, carrier endpoints, and payload. Destinations remain
privacy-sensitive, so flow logging is disabled by default.

A live logging change applies to newly opened flows. A flow whose open record
was emitted retains that sink and format through its close record, so enabling,
disabling, or moving flow logs does not split lifecycle pairs.

Logging performs no per-packet or per-byte output and never enters forwarding,
scheduling, recovery, congestion, or carrier loops. File rotation is
host-owned. Changing logging settings or restarting the process reopens the
file; an unrelated runtime-generation replacement retains the already-open
descriptor. New files are owner-only on Unix hosts; permissions on existing
files and non-Unix ACLs remain host-owned. Failed QUIC handshakes are
pre-authentication attacker input and are intentionally silent.

## Config and validation

The default path is `./config.toml`:

```bash
mptunnel --config ./config.toml --check-config
mptunnel --config ./config.toml
```

The configuration contains explicitly named `[[inbounds]]`, `[[outbounds]]`, and
optional `[[routing.balancers]]`. Every configured resource name is canonical
lowercase ASCII. Configured-resource references use the selected resource noun:
`inbounds`, `outbound`, `balancer`, or `dns_policy`. The `_id` suffix is
reserved for protocol, principal, or signed-artifact identities such as
`credential_id`, `principal_id`, `rule_set_id`, and `publisher_id`; `target`
is an application or active-probe destination; a listen address accepts local
traffic; and `endpoint` is a proxy connector or MPP carrier URI. A DNS server
defines the protocol, literal connection address, TLS identity, HTTP path, and
optional routed outbound. A DNS policy selects servers, address-family and
security behavior, query limits, cache behavior, named static
`override_records`, and at most one named `synthetic_capture`. Those
attachments apply only when that policy is selected.
MPP security and named carrier paths belong to each MPP inbound/outbound
rather than to a global path role.

### MPP wire-version upgrade

The 0.6 line uses MPP wire version 16. You can upgrade either endpoint
first. Client placement affects new connections. Each sender controls its
own scheduling, congestion state and feedback, so update both ends to use
the same policy in both directions.
When upgrading from 0.5.x or an earlier wire version, upgrade
each client and server in a session as one coordinated pair before enabling
traffic. A v15 endpoint rejects the first v16 MPP frame; there is no negotiated
fallback to earlier wire versions.

Every TOML duration key ends in `_s` and uses seconds. Whole seconds may be
written as TOML integers and sub-second values as decimals, such as
`fallback_s = 0.05`. The one security exception is
`auth_freshness_window_s`: authentication carries a Unix-seconds timestamp, so
that window must be a positive whole number of seconds. Legacy millisecond and
long-form unit keys are rejected; there is no compatibility alias or implicit
conversion of their old values.
When converting an earlier file, use the current `_s` or `-s` name and convert
the old value to seconds. Apply the same conversion to duration options inside
inline tables and carrier URI query strings.

When `initial_demand` is omitted or set to `"automatic"`, reliable streams
begin latency-oriented and datagrams begin realtime-oriented. Live reliable
demand can move between latency and throughput scheduling without reopening the
stream. Set `initial_demand = "throughput"` only for a route whose workload is
known to be bulk from its first bytes. This is an admission hint, not a fixed
path choice or a permanent traffic class.

Each MPP outbound selects one credential with `credential_id`; each MPP
inbound accepts one or more credentials with `credential_ids`. Separate MPP
outbounds may select separate credentials. `tls_server_name` defaults to
`mptunnel.example` and identifies the pinned QUIC and TLS-fallback TCP
certificate. Shipped configurations set `transport_secret` to one exact
32-byte endpoint-wide secret shared by the two peers; it is optional and is not
an MPP client credential.

Every L4 inbound, including an MPP listener, enters one ordered
`[[routing.rules]]` table. The first matching rule wins. A normal rule names
exactly one `outbound` or `balancer`, which implies ordinary allow; a final
catch-all is optional because unmatched traffic rejects. Omitted `inbounds` or
`principal_ids` means any. Explicit `[]` selects nothing and makes the rule
inactive; `"*"` or `["*"]` explicitly selects all. A scalar name is equivalent
to a one-name list. Name selectors accept `*` for zero or more characters and
`?` for exactly one character, matching the whole canonical name. For example,
`inbounds = ["lan-*", "phone-?"]` selects the union of those matches.
Dots are literal; repeated `*` characters are equivalent to one `*`.
Regular expressions and filesystem glob syntax are not used.
Each nonempty term must match configured names within its scope. Overlapping
filter matches are deduplicated; `"*"` must appear alone. Concrete names must
be reachable from that rule. An inactive rule still validates its names, targets
and other configuration, but activates no egress and requests no DNS resolution.

Name-selector terms contain 1–64 ASCII bytes. A selector accepts at most 1,024
terms, and routing/webhook filters resolve to at most 1,024 distinct names per
field. Diagnostic principal selections retain the 64-principal credential limit;
a balancer has at most 256 members after expansion. Explicit `"*"` is represented
as All rather than an enumerated filter; balancer membership is always expanded
and subject to its member limit.

Patterns resolve when a complete configuration is loaded or reloaded. Their
concrete IDs remain fixed for that generation; adding a definition requires a
new validated configuration. Runtime matching uses these IDs, without evaluating
patterns. An omitted field uses its own default: routing filters are unrestricted,
while peer-diagnostics permissions are denied. Single-object references such as
`outbound`, `balancer`, `dns_policy`, credential bindings and `manual_outbound`
name exact objects. Domain, address, port and transport conditions retain their
own typed match syntax.
Unauthenticated local proxy, fixed-forward, and TUN-L4 flows use principal
`anonymous`; authenticated proxy users and MPP peers use their configured
principal IDs.

`[routing].target_resolution` makes hostname ownership explicit on both client
and server nodes:

- `"as-is"` performs no routing DNS lookup. CIDR/post-resolution rules cannot
  match a hostname, and a domain-capable SOCKS5, HTTP CONNECT, HTTPS CONNECT,
  or MPP outbound receives the canonical hostname unchanged.
- `"route-only"` resolves only when the ordered routing table or an explicit
  `dns_policy` needs address evidence. The answer selects and authorizes the
  rule, but a domain-capable outbound still receives the original hostname.
- `"full-resolve"` resolves every hostname at this node and passes authorized
  literal addresses to the outbound.

Omitting the field retains the historical demand-driven compatibility behavior:
stable domain routes delegate the hostname, while IP-dependent routes pass the
authorized address. A route-selected `dns_policy` is an instruction under
`route-only`, `full-resolve`, and compatibility behavior. Under `as-is`, it is
not queried by routing; the outbound owns resolution instead. MPP carrier
endpoint/bootstrap DNS is separate and always occurs on the MPP client because
that node must first reach the server.

Under `route-only`, the local answer is routing evidence rather than a
connect-address pin for a domain-capable next hop: MPP/SOCKS/HTTP may resolve
the forwarded hostname differently. IP-only direct leaves reuse the retained
authorized answer and do not perform a second lookup. Use `full-resolve` when
this node must pin the outbound to its authorized answer; an MPP server always
applies its own routing and restricted-address policy to the target it receives.

When MPTUNNEL has or resolves a literal address, ordinary allow does not
authorize loopback, private, link-local, metadata, multicast, or unspecified
destinations. A domain delegated unchanged is resolved at its next hop. To
reach an internal network, put a narrow rule before the broader route, match
the required inbound, principal, CIDR, port, and network, then set
`decision = "allow-restricted"` and the intended egress. `decision = "reject"`
returns the normal flow-local refusal;
`drop` sends no proxy status or MPP frame (a QUIC request is transport-cancelled
to release its stream). In both cases sibling flows and the shared carrier stay
alive. MPP inbounds use this same table and may select only a non-MPP outbound
or a balancer with no MPP member, so an inbound MPP flow cannot chain into
another MPP outbound.

Target resolution never changes literal-address authorization: the same
restricted-address rule applies on clients and servers under all three modes.
An MPP client that intentionally forwards private literals therefore needs its
own narrow `allow-restricted` rule, and the server independently needs one for
its native egress. For a hostname under `as-is`, no client-side CIDR rule is
consulted because the client does not resolve it; the server receives the
hostname and applies its own selected resolution mode and routing policy.

When one domain returns several addresses, each address is checked against the
same ordered rules. Public addresses selected by reject/drop rules are omitted
when another allowed address remains. A private or special-use address selected
by an ordinary allow rule fails the complete answer; it is never silently
filtered into a weaker result. If nothing is allowed, drop takes precedence
over reject.

`tcp-forward`, `udp-forward`, and `mixed-forward` local inbounds require
explicit non-zero listeners and one canonical `target`; `mixed-forward` binds
both transports on every listed address. TCP overload is closed immediately at
`max_connections`; UDP silently drops new sources at `max_associations`,
expires source associations at `idle_timeout_s`, and gives each locally
admitted outbound UDP datagram the lifetime `datagram_ttl_s`. This setting does
not negotiate the MPP server's reverse-message lifetime. All three use the
ordinary route/DNS/outbound/balancer path; they do not dial around configured
outbounds.

The inbound protocols determine the forwarding family. SOCKS5, HTTP CONNECT,
mixed proxy, fixed port forwarding, `tun`, and `mpp` are L4. Experimental
`tun-l3` and `mpp-l3` are L3. One document cannot mix the two families, and no
separate mode switch is required. L4 requires an explicit `[routing]` section;
L3 forbids it. Both TUN-L4 and TUN-L3 remain experimental.

`protocol = "tun-l3"` is the raw IP-tunnel ingress. It selects exactly one MPP
outbound and receives its IPv4 and/or IPv6 host address from that MPP server's
authenticated principal allocation. The server configures pools, its own TUN
addresses, and explicit principal allocations on a `protocol = "mpp-l3"`
inbound under `[inbounds.tun_l3]`;
`allowed_ips` adds externally routed prefixes owned by that principal. This
packet plane does not use L4 routing, DNS, target
outbounds, or the TUN-L4 userspace TCP/UDP stack. Carrier endpoint names still
use normal carrier resolution; inner packet destinations do not. Operators
remain responsible for host routes, IP forwarding, DNS, firewall rules, and
NAT on both ends. TCP and QUIC carrier paths are both eligible. A given MPP
outbound may be selected by only one `tun-l3` inbound.

The nested server address plan belongs only to an `mpp-l3` inbound. Each
configured family requires a pool and usable server address, and the plan
requires at least one pool and allocation. Every allocation names an active
accepted principal and supplies at least one usable, unique address in its
pool. Addresses and `allowed_ips` cannot overlap ownership across principals or
contain a server address. MTU defaults to 1500, with minimum 576 and 1280 when
IPv6 is configured. L4 TCP/UDP opens are rejected before they can enter the
server's egress services.

One authenticated principal has one live logical IP tunnel per MPP inbound. A
new session for the same principal supersedes the previous tunnel attachments;
this provides locator-independent restart and roaming rather than deriving
identity from a source address. See `examples/config.reference.toml` for the
complete commented shape.

### Migrating from 0.4.3 to 0.4.4

Version 0.4.4 intentionally makes configuration durations seconds-only. Start
from the current `examples/client.toml` or `examples/server.toml`, copy any
additional settings from the commented `examples/config.reference.toml`, and
transfer the deployment's intended values in seconds. Validate the rebuilt file;
do not mix it with an earlier schema.

- `[flow].idle_timeout_s` defaults to 300 seconds; zero disables payload-idle
  expiry. TCP payload and accepted UDP datagrams refresh it, while transport
  control and keep-alive traffic do not.
- Omitted `[flow].initial_rate_mbps` means that carrier startup capacity is
  unknown. A positive whole-Mbit/s value supplies a global MPP path prior;
  any path-URI `initial-rate-*` form wins, including `initial-rate=unknown`.
  Finite QUIC targets remain the scheduling basis until exact post-
  authentication native evidence from two packet-timed rounds qualifies;
  omission does not enable that gate.
- Omitted `[flow].optional_reinjection_budget_percent` is 20. This
  compatibility-named value is a directional accepted-Product-recovery
  accounting and diagnostic target. It never gates Product recovery
  eligibility, wake time, extent, target reachability, or final admission.
- Omitted `[flow].quic_loss_compensation_percent` is separately 20. It adjusts
  sender-local QUIC delivery/loss evidence without sending bytes or recording
  accepted Product recovery work. Ordinary compensated loss carries a
  deterministic three-operating-round burst envelope and is classified only
  at completed packet-timed boundaries; ECN, persistence, and unknown evidence
  remain immediate.
- Omitted new-flow admission limits, local-inbound
  connection/association/source/principal limits, and the MPP
  pending-authentication limit default to 4,096. Explicit deployment limits
  remain valid.

### Migrating a 0.3 configuration

Version 0.4 is a clean configuration break; removed fields are rejected rather
than guessed. Apply these mechanical changes before validation:

- Remove root `forwarding_mode`. L4 is inferred from ordinary inbound
  protocols; an L3 server uses `protocol = "mpp-l3"` and an L3 client uses
  `tun-l3`. Do not mix L3 and L4 inbounds.
- Remove `[routing].generation`. Reload identity is runtime state, not an
  operator setting.
- Replace `action = "outbound"` or `"balancer"` with the corresponding
  `outbound` or `balancer` field alone. Rename terminal `action = "reject"` or
  `"drop"` to `decision`. A final catch-all is optional; unmatched traffic
  rejects.
- Delete both destination-ACL blocks. Move their match selectors into the one
  ordered routing table. A private/special-use exception uses
  `decision = "allow-restricted"` plus its outbound or balancer.
- Remove `outbound`, `balancer`, and `dns_policy` from an MPP inbound. Central
  routing now makes those choices for local and MPP L4 traffic alike.
- Replace global `[[dns.records]]` and `[dns.override]` with named
  `[[dns.override_records]]` and `[[dns.synthetic_capture]]` definitions, then
  attach their names to each intended DNS policy. There is no global record or
  capture fallback.
- Use `peer_diagnostics_principal_ids` on an MPP inbound for per-principal
  permission. The management-global switch remains an unconditional override.
- Remove `[service].service_mode`; it only emitted intent and never installed
  or changed a host service. Run MPTUNNEL under the platform supervisor instead.
- Update management clients from `/api/v3/` to `/api/v4/`.

Run `mptunnel --config ./config.toml --check-config` after migration. Unknown
or mixed-version fields fail with a configuration error.

Balancer strategies are `manual`, `ordered-failover`, `round-robin`, `random`,
`weighted-random`, `least-latency`, and `least-load`. Members may start
`enabled`, `draining`, or `disabled`; only enabled members receive new flows.
Each member entry uses either `outbound = "edge-a"` for one exact object or
`outbounds = ["edge-*"]` for a selected group. The group's `weight` and `mode`
apply to each resolved outbound. Expansion preserves selector-term order and
outbound declaration order within each pattern, including for ordered failover.
Repeated membership across entries, empty member groups and nested balancers
are rejected. `manual_outbound` always names one exact member.
Optional destination or principal stickiness is bounded by both TTL and entry
capacity. Active probes require a literal IP TCP target and run under one
process-wide concurrency bound. Least-latency uses only fresh end-to-end
observations, while least-load uses active-flow leases. Neither
strategy reads MPP carrier/path metrics.

Any local L4 inbound may select a balancer. A route reachable from an MPP
inbound may select a balancer only when none of its members is MPP. Balancers
cannot nest and select one member outbound per new flow; separate MPP members
retain independent sessions and carriers rather than merging them.

Each selected local TCP or native UDP member receives its configured outbound
connect timeout, and an MPP TCP member receives its MPP stream-open timeout. A
blackholed member therefore cannot consume a successor's attempt budget, and
unrelated outbounds do not lengthen or shorten the selected balancer. MPP UDP
has no pre-commit network-open stage; its first send supplies the open outcome.
If an IP-only member needs target DNS, the flow performs one lookup under the
selected DNS policy's own timeout. Successful authorization promotes the target
to one retained address set. Failure is retained for that flow, skips later
IP-only members without another lookup, and may continue to a domain-capable
member without marking any skipped member unhealthy. The complete pre-commit
operation remains bounded by the configured member count and stage timeouts. A
failed member may be retried only before the target connection or association
commits. After commit, success/failure is passive health evidence and never
authorizes transparent replay through another member.

Use repeated explicit IPv4 and IPv6 listen, source, and DNS-server addresses.
Do not rely on OS-specific dual-stack defaults. Egress DNS strategy and connect timeout
belong to the outbound that performs resolution and connection.
`[dns].default` selects the named policy used when no DNS rule matches.

DNS server protocols are `system`, `udp`, `tcp`, `udp-tcp`, `dot`, `doh`, and
`doq`. A system server delegates to the operating system and accepts no other
connection fields. Every network server uses a usable unicast
`address = "<literal-IP>:<nonzero-port>"`; unspecified, multicast, and IPv4
broadcast addresses are rejected. This is the socket to contact, not a name
that requires another DNS lookup.
DoT and DoQ also require `tls_name`; DoH requires both `tls_name` and `path`.
The TLS name authenticates the DNS service and is also the HTTPS authority for
DoH. A DoH path is 1..=256 visible-ASCII bytes, begins with one `/` (not `//`),
and contains no `?`, `#`, or backslash. An optional `outbound` routes supported
DNS transports through a named outbound without changing the server's identity;
omission uses the built-in direct connection.

A `[[dns.policies]]` entry names its ordered `servers`, address `family`,
`security`, server-selection `strategy`, optional answer allowlist
`answer_cidrs`, and grouped `query` and `cache` limits. `ordered` advances on a
transport/server failure but treats a negative DNS response as authoritative.
`race` requires at least two servers and `fallback_s`; zero starts all servers
immediately, and the delay cannot exceed `query.timeout_s`. Decimal seconds
preserve sub-second races. `ipv4-only` and
`ipv6-only` query and return only that family. A `*-then-*` policy queries its
second family only when the preferred query returns no addresses and is not
NXDOMAIN; a `*-and-*` policy queries both and returns the preferred family
first. `query.timeout_s` is the complete deadline for each A or AAAA lookup
across that policy's servers. Exact DNS
rules win before the longest suffix rule, and an unmatched query uses
`[dns].default`. Omitting the entire `[dns]` section creates a system server and
a policy named `default` with the documented defaults.

Direct TCP egress starts with the first eligible resolved address, including
when both `bind_ipv4` and `bind_ipv6` are configured. It staggers alternate
addresses within the same connection deadline and uses the matching source
binding for each attempt. A failed or slow preferred-family connection can
therefore fall back to the other family. The `*-then-*` DNS modes only provide
fallback when resolving records; they do not request the other family after a
connection failure.

`[[dns.override_records]]` defines named exact domain-to-address answers.
`[[dns.synthetic_capture]]` defines named bounded pools for captured A/AAAA
answers. Definitions have no effect until a named DNS policy lists their IDs in
`override_records` or selects one `synthetic_capture`. An attached override
wins before capture and applies to ordinary MPTUNNEL resolution and managed DNS
listeners. Synthetic answers are produced only for queries received on managed
`dns_listeners`; ordinary resolution never synthesizes. Every synthetic lease
records its configuration generation, policy, and capture. A recovered flow
keeps that policy when its route omits `dns_policy`; a route naming another
policy is rejected. See `examples/config.reference.toml` for every field and
protocol form, with operator-facing defaults and bounds.

External/manual TUN uses `dns_redirects` (CLI `--tun-dns-redirect`) for explicit
UDP port-53 destination sockets; the corresponding environment variable is
`MPTUNNEL_TUN_DNS_REDIRECTS`. Managed TUN instead publishes local
`dns_listeners` (CLI `--tun-dns-listener`, environment
`MPTUNNEL_TUN_DNS_LISTENERS`) and answers captured queries through the
configured DNS policy. Managed DoT shorthand uses
`--tun-dns-dot-address` plus `--tun-dns-dot-tls-name`; the first is a literal
socket and the second is the authenticated DNS name, with matching
`MPTUNNEL_TUN_DNS_DOT_ADDRESS` and `MPTUNNEL_TUN_DNS_DOT_TLS_NAME` variables.
The simple server profile uses repeatable `--outbound-dns-server`,
`--outbound-dns-protocol system|udp-tcp`, `--outbound-dns-family`, and
`--outbound-dns-timeout-s` (with the matching `MPTUNNEL_OUTBOUND_DNS_*`
variables); use TOML for the complete seven-protocol model.

External `dns_redirects` only forward UDP port 53 to the listed resolver
sockets; they do not serve local override or synthetic answers. Managed mode
requires every active DNS policy to be encrypted and non-system. Full mode also
requires at least one `dns_listeners` address; at most one managed TUN inbound
is allowed. Listener IPs must be usable, use a configured TUN address family,
and remain outside `exclude_cidrs`. In managed mode `dns_ttl_s` caps returned
DNS TTLs; in external mode it bounds redirected UDP associations.
`local_lan = true` bypasses directly connected LAN prefixes outside the tunnel.

`[session].retention_timeout_s` and
`--session-retention-timeout-s` set the absolute time an established logical
stream or UDP flow may remain without any authenticated carrier and the
absolute ceiling for graceful TCP carrier retirement. The default is 300
seconds. Retries and retirement progress never extend a deadline. Healthy idle
flows with a live carrier do not consume carrierless retention; TCP heartbeat
and native QUIC idle timers remain separate.

The same configured duration also supplies the MPP server's lifetime for each
reverse UDP message, starting when the server accepts a target datagram.
Changing session retention therefore changes response lifetime too. Each
response keeps its own deadline while carriers are connected; queueing,
retries, later requests and reattachment do not restart it. Detached-flow
retention has a separate clock, which target response traffic does not extend.
Cache limits, flow/session termination or positive MPP admission feedback can
release cached responses earlier; this lifetime is not a delivery guarantee.

Response age before the server's target receive is unknown. Relative wire TTL
does not measure network transit or synchronize clocks. Native queue expiry
can discard unpacketized data but cannot retract an encoded or transmitted
packet, so these local deadlines do not guarantee end-to-end application
freshness.

`[flow].idle_timeout_s` is the independent established Product-flow lifetime;
the default is 300 seconds and zero explicitly disables it. Positive TCP
payload or an accepted UDP datagram in either direction refreshes activity.
TCP FIN, acknowledgements, MPP/QUIC control traffic, carrier heartbeats, and
keep-alives do not. A half-closed TCP stream can therefore continue delivering
payload in its remaining direction, but it does not become immortal when that
payload stops. Payload accepted at the deadline rearms the lifetime before
retirement; a late producer cannot revive an incarnation after retirement has
committed. Cancellation still transfers cleanup to the owning actor and
releases the exact admission, attachment, and route state rather than aborting
cleanup halfway. Expiry closes only that logical flow and releases its
admission, telemetry, and datagram-route ownership; it does not mark an MPP
carrier or session failed. Direct and MPP egress use the same Product lifecycle.

`[flow]` also supplies global MPP sender defaults. Optional
`initial_rate_mbps` is a positive whole-Mbit/s startup prior inherited by every
MPP TCP and QUIC path. Omission means unknown. Any path-URI `initial-rate-*`
form overrides it; explicit `initial-rate=unknown` disables the global prior
for that path. TCP uses the resolved value only for MPP startup scheduling and
does not modify or replace the operating system's native TCP congestion
controller. The rate is local configuration, never peer evidence or a
guaranteed capacity claim. For typed Section 10.2 authority, only an exact QUIC
NativeOperational observation may replace startup; TCP retains typed startup.
Qualified TCP, peer, Product, or generic evidence may replace only the
temporary compatibility scalar read by the legacy rank.

For a finite resolved QUIC rate `R` bits/s and initial RTT `T` (the path's
`initial-srtt-s`, or 333 ms when omitted), QUIC starts with native window target
`max(IW10, ceil(R*T/8))` bytes and native pacing target `ceil(R/8)` bytes/s.
This changes startup geometry only: it does not seed BBR `bw`, `max_bw`, or MPP
operational-rate authority. `unknown` and `unlimited` retain exact Quinn BBR3
startup defaults even when an initial RTT is present. Native observations and
BBR state transitions govern the controller after construction. Overestimating
the prior authorizes a larger first burst and may cause queueing or loss;
native congestion control and recovery remain active. A client-side hint
changes the client's sending direction. It does not configure the server's
initial flight for responses. A bidirectional burst may queue on either leg
while its sender waits for congestion credit, even on an already authenticated
carrier. Set a finite prior only from a credible local estimate.

MPP does not let pre-authentication setup traffic immediately replace a finite
QUIC prior. After the carrier-ready boundary, the first subsequently sent Data
packet establishes a controller-local floor. BBR's exact completed sample must
then be valid, positive, Data-space, at or beyond that floor, and
non-application-limited in two distinct packet-timed source rounds. The first
round alone cannot qualify because Quinn stamps packets with the preceding
transmit poll's application-limited state. Invalid, app-limited, zero,
pre-floor, and same-round samples are no-ops rather than resets. Once the
second round qualifies, MPP permanently uses the controller's live rate for
that activation; later idle or absence cannot restore the prior. Native BBR
continues to own bandwidth sampling, window, pacing, loss, and recovery during
the entire handoff. A fresh migrated controller obtains a fresh floor; a
same-controller clone or retained rollback preserves its handoff state.

Configuration rejects a resolved finite QUIC pair unless
`ceil(R/8) <= 2^53` bytes/s and `ceil(R*T/8) <= u64::MAX` bytes. This prevents
silent rounding in native BBR pacing state and saturation of the startup
window. The QUIC-native exactness bound does not restrict a TCP-only prior.

Omission uses 20 for both `optional_reinjection_budget_percent` and
`quic_loss_compensation_percent`. The former is a directional target for
accepted Product recovery-work accounting and diagnostics. Stable configured
slot/range publication, exact target Product headroom, queue/flight limits, and
final native admission govern Product recovery; the percentage governs none of
them. The latter changes sender-local QUIC delivery/loss evidence and does not
itself send or account recovery bytes. Its nonzero policy includes the RFC's
fixed three-round authorized-loss burst envelope; this prevents random or correlated placement
from repeatedly tripping the population boundary while retaining a bounded
response to sustained excess loss. A matching MPP inbound/outbound
`performance` table overrides its `[flow]` value. For QUIC loss compensation
only, an explicit
`loss-compensation-percent` path URI value has highest precedence. The complete
loss-policy order is therefore path URI, node performance, `[flow]`, then the
built-in 20; accepted-recovery accounting uses node performance, `[flow]`, then
the built-in 20. Each endpoint resolves its local sending direction
independently.

With loss compensation enabled, a QUIC sender that has measured service
can reduce its initial pacing rate when it observes both an increased
data RTT and loss over the same delivery interval. It keeps probing for
additional capacity. This can prevent a burst each time a paused transfer
resumes. A changing route with unrelated loss can also trigger it and
take longer to reach peak speed.

Use `mptunnel --help` and subcommand help as the complete option and environment
variable reference. Validate configs in the target binary whenever possible;
cross-target parsing can also be smoke-tested under Wine.

## Operational CLI

`config.toml` remains the only persistent profile. Operational commands do not
create a second configuration format and do not start a runtime generation.

Run the read-only doctor before first start or after editing the file:

```bash
mptunnel --config ./config.toml doctor
```

It strictly parses the complete config, resolves every referenced secret and
TLS file, validates the target's managed-VPN lifecycle contract, reports the
platform packet-device capability, and checks configured control endpoints.
Literal-IP MPP QUIC and other datagram endpoints are address-checked. Literal-IP
TCP carrier, proxy, DoT, and DoH endpoints receive only a bounded connect
probe; application destinations are never probed. Domain endpoints never use
host/system DNS during doctor: they are reported as skipped because configured
runtime DNS and routing own resolution and connection setup. A configured
routed or source-bound literal endpoint is not dialled because a doctor probe
would bypass its selected outbound or source binding.
A ranged outbound carrier endpoint is likewise reported as `INFO` and skipped:
probing one concrete port cannot validate an externally published range, and
runtime carrier selection remains authoritative.

Each check is `PASS`, `WARN`, `FAIL`, or `INFO`. Invalid configuration,
invalid target VPN configuration, or a failed explicitly requested
`--management-address` check exits non-zero. A currently stopped configured
runtime or unavailable remote endpoint is a warning and exits zero, so offline
preflight remains useful. Doctor never changes host routes, DNS, caches, or
runtime configuration.

Explain the exact immutable route table without opening a socket:

```bash
mptunnel --config ./config.toml --principal-id local-user route explain \
  --target api.example:443 \
  --network tcp \
  --source 127.0.0.1:41000 \
  --inbound local-socks
```

Omitting `--resolved-ip` evaluates the pre-resolution stage. Supplying it
evaluates post-resolution policy. Supply `--source` for a local inbound; omit
it for an MPP inbound, where the peer has no meaningful local source socket.
Source-constrained rules do not match when source is unavailable. Output
identifies the DNS policy and exact/default/suffix/route selector that owned
resolution, then the selected rule, decision, outbound or balancer, restricted
address authorization, initial demand, every rule's first mismatch, and the
ID/publisher/revision/expiry/hash of each consulted signed rule set. If no
configured rule matches, it reports `rule: none` and `outcome: unmatched`.

Runtime status and DNS operations use only the authenticated versioned API:

```bash
mptunnel --config ./config.toml status
mptunnel --config ./config.toml dns status
mptunnel --config ./config.toml dns explain example.com
mptunnel --config ./config.toml dns query example.com --type HTTPS
mptunnel --config ./config.toml dns flush
mptunnel --config ./config.toml dns flush --policy private
```

With `--config`, the client uses the first configured management listener and
its resolved token. Without it, pass `--address` plus
`--management-token-file` or `--management-token-env`. The address must be
loopback. The client has fixed connection/I/O, HTTP header, body, and JSON
bounds; rejects redirects, transfer encoding, duplicate framing headers and
non-JSON responses; and never includes a token in errors, debug output, or
rendered JSON. Status and DNS output is pretty JSON. DNS explain is read-only;
DNS query performs the requested lookup; DNS flush is an explicit cache
mutation.

## Path policy and status

Carrier endpoints use `tcp://HOST:PORT[-END]` or
`quic://HOST:PORT[-END]`. Query keys are unique and every value is explicit;
unknown, duplicate, empty, or inapplicable options fail configuration load.
`backup`, `expensive`, `allow-bulk`, `control-only`, and `allow-datagrams` are
operator constraints that remain in force until configuration or management
policy changes them. Reliable source admission considers a
nonstale path before a stale one. Within a freshness class, a regular
path precedes a backup. A later tier is eligible when an earlier tier
has no eligible output or all its exact attempts fail. Within the same
freshness and regular/backup class, non-expensive paths precede expensive
fallbacks. Neither preference is converted into an arbitrary timing penalty.
`initial-srtt-s`, `initial-rttvar-s`, and the
`initial-rate-*` forms are startup measurement priors that live evidence may
replace only under the authority distinction above: exact QUIC NativeOperational
may replace typed startup, while other qualified evidence affects only the
temporary legacy scalar. An omitted path rate inherits
`[flow].initial_rate_mbps`, then defaults to unknown; explicit
`initial-rate=unknown` suppresses inheritance.
`source-address` selects a TCP or QUIC client source IP;
`max-datagram-payload-bytes` is QUIC-client-only;
`max-tcp-carriers` is TCP-client-only; and `port-rotation-interval-s` requires
a ranged client endpoint. MPP listener paths use one fixed port. They may use
the `initial-*` and scheduling boolean options; TCP listeners may also use
`allow-datagrams`. Source binding, datagram-payload limits, TCP carrier counts,
port rotation, and port ranges are rejected on listeners. The reference
configuration defines every range, default, and complete example.

Every port in an outbound carrier range must forward or redirect to the same
fixed server listener. `port-rotation-interval-s` is accepted on ranged TCP and
QUIC paths, defaults to five minutes, and has a 5-second minimum. QUIC uses a
fresh protected socket while retaining the authenticated native connection;
native QUIC migration and validation remain authoritative. A successful QUIC
port rotation is therefore warm rather than a reconnect: configured hints and
the retained connection identity remain, and Quinn alone decides how its live
native state responds. A later full QUIC reconnect receives the configured
hints but never inherits the predecessor's measurements, queue, flight, ACK, or
sample authority. TCP authenticates one group-scoped transient successor,
atomically publishes its fresh wire and instance identities, and then drains
the predecessor. Existing logical work uses ordinary detachment and recovery;
native TCP state is never transferred. Configured startup hints remain
available to the logical member, while the successor's own readiness RTT warms
its local timing hint. Live predecessor rate/sample authority is not inherited.
The server's ordinary session path limit counts the overlap and is never
relaxed by a client replacement claim. Normal successful QUIC and TCP rotations
are debug events; `quic.carrier_port_migrated` records the group/path and old/new
ports, while `tcp.carrier_port_replaced` records the logical group/member plus
the old and new wire IDs, instance IDs, and selected ports. Rotation failures
remain warnings.

`max-tcp-carriers=N` applies only to TCP client paths and accepts `1..=65535`.
Within one outbound, count the configured TCP endpoints with both `backup`
and `control-only` false. A single such endpoint defaults to three carriers.
With two or more, each defaults to one. Backup and control-only endpoints
default to one each. An explicit count applies to that endpoint even when
other endpoints use defaults. Each ready carrier advertises its endpoint's
configured usage. A backup advertises `BACKUP`. Every regular member
advertises `AVAILABLE`. Server listeners reject this client option.

A missing TCP member first tries to connect immediately. During the first
`path_probe_interval_s`, it can fit additional attempts between that launch
and the first regular retry. With the default 10 s interval and immediate
refusals, retries are due after 0.5, 1.5, 3.5, 7.5 and 10 seconds, then every
10 seconds. A shorter interval fits fewer early attempts. Each launch keeps
at least 500 ms of spacing, or the configured interval when shorter. Slow
handshakes and runtime load can delay recovery. Each member has its own
clock. A connection that stays ready through the next retry time resets its
backoff. Other ready carriers continue serving traffic.

A configured path `name` is its stable endpoint-local path identity. The
server preserves that name with its bound socket or QUIC endpoint; a
peer-supplied `path_id` is opaque runtime identity and never indexes local
configuration. Client and server path lists therefore do not need matching
names or order.

Peer diagnostics retain an authenticated endpoint-local PathId mapping after
local carrier teardown until a complete successful peer snapshot proves that
the peer no longer reports it. Each request then freezes the active and
retained mappings at dispatch. Failure convergence therefore keeps its
historical path name, while later PathId reuse cannot relabel an already
requested response. A carrier authenticated after the request boundary is
resolved by the next diagnostic request.

During authenticated setup the peer advertises sequence-zero directional
`PathUsage::{Available, Backup}`. This is separate from local path health.
For reliable source admission, a nonstale backup precedes a stale regular
carrier. Within each applicable freshness class, ordinary scheduling tries
available paths first and advances to backup only when that tier is empty
or all exact commits there fail. Metrics rank paths
within the current tier. The receiver accepts only strictly newer later
sequences. Runtime control does not originate a post-handshake preference
change.

Management path controls change endpoint-local policy or lifecycle. They do not
rewrite peer usage, forge transport evidence, or assign a fixed data path to a
stream.

## Management API

Enable HTTP with `[management].listen` or `--management-listen`. Every listener
requires `[management].token`, `--management-token-file`, or
`--management-token-env` and must use a loopback address. For remote access,
terminate TLS in a same-host reverse proxy or use an SSH tunnel; the built-in
HTTP server never binds directly to a non-loopback address. Enable the embedded
page explicitly with `dashboard = true` or `--management-dashboard`; a browser
then opens `/`.

TOML accepts the management token through the common byte-material source, for
example `token = { from = "file", path = "management-token.key" }` or
`token = { from = "base64", value = "..." }`. The CLI retains its dedicated
file/environment flags. Inline values are plaintext-equivalent configuration
content; they remain absent from diagnostics and management projections.

All data and controls are authenticated under `/api/v4/`:

- `GET /api/v4/` returns the endpoint index with
  `mptunnel.management.v4`.
- `GET /api/v4/health`, `GET /api/v4/health/live`, and
  `GET /api/v4/health/ready` return `mptunnel.health.v4`. The latter two gate
  terminal generation failure and serving readiness respectively.
- `GET /api/v4/status` returns the complete cached
  `mptunnel.management.v4` snapshot, including sanitized inbound and
  outbound inventory plus a separate TUN-L3 service inventory. Credentials,
  address pools, allocation contents and identities, and native proxy connector
  endpoints are absent; configured MPP carrier endpoints are present in the
  authenticated local path inventory.
- `GET /api/v4/paths` returns configured named paths and live carrier
  instances with their lifecycle state.
- `GET /api/v4/traffic` returns monotonic forwarded totals, one-second rates,
  and five minutes of one-second trend samples.
- `GET /api/v4/sessions` returns authenticated MPP session ownership.
- `GET /api/v4/flows` returns bounded active reliable/datagram logical-flow
  detail, including the origin inbound, application target, selected outbound,
  optional balancer, and a required typed source observation. Unscoped
  DNS/probe/test transport work is excluded from active inbound rows rather
  than projected with an invented or unknown source. `local_peer` is
  the accepted socket peer for socket inbounds (or the logical packet source
  endpoint for TUN-L4). `mpp_carrier_peer` is the server-observed authenticated
  carrier that opened the logical flow; it may be a NAT endpoint, is not a
  forwarded end-client identity, and never becomes source-CIDR routing
  evidence. The value is snapshotted at logical-flow open, so later carrier
  migration, reattachment, or retirement does not relabel an active row.
- `GET /api/v4/diagnostics` returns local diagnostic capability, peer session
  references, controls, and path state.
- `GET /api/v4/config` returns `mptunnel.config.v4` with the canonical path,
  desired, active, runtime, and pending revisions, mutation endpoints, and
  required precondition. It never returns TOML or resolved secrets.
- `GET /api/v4/webhooks` reports bounded callback queue and delivery status;
  see [Webhooks](WEBHOOKS.md) for event conditions, templates, and retry policy.
- `GET /api/v4/balancers` returns `mptunnel.balancer.v4` with named balancer
  and outbound-member readiness, freshness, load, observations, probes,
  circuit state, and counters.
- `GET /api/v4/dns/status` returns `mptunnel.dns.status.v4` with DNS
  generation, policy, cache, in-flight query, server, and override state.
- `GET /api/v4/dns/explain?domain=<domain>` returns
  `mptunnel.dns.explain.v4` without issuing a query.
- `POST /api/v4/actions/path` accepts exactly
  `{ "outbound": "...", "path": "...", "state": "..." }`; `state` is
  `enabled`, `suspect`, `failed`, or `disabled`.
- `POST /api/v4/diagnostics/peer` accepts exactly
  `{ "service": "mpp_outbound", "service_name": "...", "session_id": "..." }`
  or the corresponding `mpp_inbound` service.
- `POST /api/v4/config/validate` accepts one bounded UTF-8
  `application/toml` document, validates it and its referenced material, and
  returns its revision and `name_selections` without writing or reloading.
  The latter reports resolved routing, webhook, diagnostic-principal and balancer
  selections. `"*"` means all, `[]` means none, and arrays contain concrete names;
  `null` in a webhook source field means that filter was omitted. Rule `active`
  indicates whether an explicit empty name filter disables it. The original
  configuration expressions remain unchanged when the document is persisted.
- `POST /api/v4/config/apply` accepts the same complete document and exactly
  one `If-Match: sha256:...` revision from `GET /api/v4/config`. It persists
  only when the desired revision still matches.
- `POST /api/v4/balancers/actions` accepts exactly `balancer`, `action`, and,
  except for `automatic`, `outbound`. Actions are `enable-member`,
  `drain-member`, `disable-member`, `pin-member`, and `automatic`; responses
  use `mptunnel.balancer.v4`.
- `POST /api/v4/dns/query` accepts exactly
  `{ "domain": "...", "type": "..." }` and returns
  `mptunnel.dns.query.v4`.
- `POST /api/v4/dns/cache/flush` accepts `{}` or
  `{ "policy": "..." }` and returns `mptunnel.dns.flush.v4`.

Every `service_index` in a response is presentation-only. Mutations select
stable configured names (`outbound`, `path`, `balancer`, and `service_name`)
plus the protocol `session_id`; they never accept an index.

Configuration mutation is deliberately full-document only: there is no
`PATCH`, field update, history, or diff API. Process logging and changes to an
inbound's accepted credentials may publish live when they are the complete
change. A changed logging sink is prepared inside the serialized apply
transaction after the document is staged; preparation failure rolls the
document back before the active runtime is changed or a reload is requested.
Every routing, DNS, transport, resource, timeout, client-credential, TLS, or
shared-transport-secret change activates through a clean runtime-generation
replacement. A changed logging sink included with such a replacement is
preflighted on apply and opened definitively at activation; unchanged logging
retains its existing descriptor. Management listener or authentication
changes are rejected by the API and require a local file edit and restart.

An identical TOML document is idempotent even if a referenced file was replaced.
For an online certificate, key, CA, pin, transport-secret, proxy-password, or
signed-rule-set rotation, write the material under a new versioned path and
apply the document that names it. A shared transport secret changes as a
coordinated generation cutover; it is not tried alongside an old key. A normal
process restart re-reads material at unchanged paths. Credential principal or
secret rotation uses a new credential ID so overlap and retirement remain
explicit.

Configuration replacement is crash-recoverable. A newly persisted document remains pending
while the prior active document is the durable last-good configuration. The
candidate becomes last-good only after every required service in its
generation reports ready. Failure before readiness rolls back the canonical
file, and startup recovery resolves an interrupted activation from the pending
journal and last-good document; inconsistent external edits fail closed
instead of being overwritten.

Only static dashboard assets are unauthenticated. Every API request, including
health probes, requires `Authorization: Bearer <token>`. The default page
retains it in same-origin browser local storage until the operator uses
**Forget token** or the server rejects it; it never places the token in a URL.
The API has no CORS support and sends restrictive browser security headers.

`live` means the process can answer and its generation has not entered terminal
failure. `ready` additionally requires a ready generation, a connected MPP
outbound when one is configured, and at least one ready member in each
configured balancer. `degraded` reports partial MPP/balancer/path loss, a pending
configuration activation, or a queried DNS policy that has never produced a
successful server result. Listener and DNS/session/balancer facts used for the
decision are included in the response; inbound-only servers remain ready while
waiting for clients.

Tokens must contain 16-256 visible ASCII characters. The server rejects
duplicate authorization/content-type headers, transfer encoding, ambiguous
content lengths, pipelining, and non-origin request targets.

Shared forwarding counters provide monotonic logical totals. `to_peer` counts
bytes or datagrams accepted from
the local source; `from_peer` counts bytes or datagrams delivered to the local
destination. They do not grow from
carrier retransmission, MPP reinjection, multipath copies, DNS connector work,
or path probes. Native and MPP boundaries never count one flow twice. Path
delivery, pacing, queue, and flight remain separate from those forwarding
counters. Their management fields are best-effort diagnostic observations:
where the local runtime carries an availability signal, an unobserved value is
JSON `null` and renders as `-`; peer wire fields without such a signal remain
advisory observations and are not reclassified from numeric zero. Native carrier,
Product goodput, MPP feedback, configured-prior, and scheduler-default values
are labeled by source and rate scope. On client-local rows, a native pacing
value is shown only when the carrier actually supplied one;
scheduler-normalized delivery is not called native pacing. A path's Transport rate cell
shows interval native ACK delivery first (`↑` C→S or `↓` S→C), its retained
bandwidth estimate as `E`, and literal native pacing as `P`. Native acknowledged
bytes include transport accounting overhead and are not unique Product bytes.
An idle sender can show zero delivery while retaining a large estimate; an
unobserved counter shows `-`, not zero. An estimate does not measure an ISP
plan, current throughput or the capacity of the complete application route.
The summary's Path estimates is a sum of observed estimates, not aggregate
capacity: paths can share bottlenecks.

ACK share is a best-effort share of fresh observed transport ACK rates in the same
session and sender direction. Stale or missing rates are excluded independently:
fresh paths still show their share among the fresh observations, with the measured
coverage in the tooltip. A stale path keeps its historical sample marked `~`, but
has no current share. Partial coverage is not a measurement of the whole group's
traffic or capacity.

The following lines show bytes and sampling interval, then serialization time for
64 KiB based on the displayed rate. A trailing `*` on that time marks a rate from
an approximate fallback. `~` there marks a stale input rate. This excludes setup,
propagation, queued work and application delivery; no one-way delay is inferred
from half an RTT. Socket sampling is asynchronous: byte deltas are normalized by their
intervals, and multi-path shares use `~` because their windows need not coincide.
When fresh rates sum to zero, shares are undefined; a fresh zero rate alongside
positive fresh rates has a zero observed share, not zero capacity. The first
observation, changed counter epoch or missing sample cannot establish a native
interval rate. Repeated snapshots cannot make old counters fresh. Platform-derived
fallback rates require their own fresh sample evidence. Measured interval rates
use the dashboard refresh window for their `~` marker.

Retained estimates and pacing values remain visible after their three-PTO freshness window,
prefixed with `~`; effective sample age includes time the management snapshot
has resided in the browser. RTT, loss, queue, flight, and other instantaneous
snapshot fields use API-result residence instead of the age of the most recent
delivery sample. **Latency** uses the same three values in local and peer tables:
MPP link RTT on the first line, then native/reported RTT / RTT variation on the
second. Each available value displays independently; missing observations stay
`-`, and zero variation is a valid reading. The duplicate jitter field is not
shown as a separate measurement.

MPP link RTT is the last locally timed authenticated same-carrier readiness,
PathProof, or heartbeat exchange. Details retain its source and sample age,
including browser residence. It includes protocol service and queueing, not
target latency. Native TCP RTT can end at a terminating relay. The second-line
variation belongs to the native/reported carrier timing, not the MPP sample.
Neither the carrier RTT nor a configured prior substitutes for a missing link
measurement; sorting uses only observed link RTT.

In either direction, a matching TCP prefix proof can also supply
the link RTT when the write started with no earlier unconfirmed
payload and covered at most one service quantum. The proof belongs to
that physical carrier. A later receipt for queued work can confirm bytes
without supplying another unloaded timing sample.

A smaller displayed RTT does not guarantee that the next bytes will use
that path. Check the sender's direction, sample age, pending data and
flight limits together. A fresh request and the next part of a large
transfer can use different paths. The latter also has to account for
variation in recent exchanges, available service and the outstanding
ordered prefix. When a link recovers, its most recent RTT can improve
before the smoothed estimate catches up.

Local rows, including **Path health and capacity**, read `paths` from
`GET /api/v4/status` independently of peer diagnostics. Their `peer_round_trip`
field means a round trip **to** the peer measured by this endpoint's carrier
owner; it is not an RTT reported by the peer. Their second line uses local
TCP/QUIC carrier measurements or explicitly marked local model evidence
(`native_carrier`, `mpp_feedback`, `local_sender`). A server status can contain
`peer_advisory` metrics before local metrics exist; the local latency cell
excludes both that RTT and its variation, along with configured priors. Each
unavailable local value stays `-`, even when peer diagnostics have a value.

Peer-result `peer_round_trip` is endpoint-local diagnostic metadata, not a field
reported by the remote peer. At an explicit diagnostic request, the endpoint
reads the existing timing owner matching the session, transport, wire Path ID
and local physical instance. It freezes that observation with the request;
replacement during collection cannot borrow a sibling or successor's sample.
The base `sample_age_ms` is computed at response receipt, so redisplaying the
cached result adds residence once without refreshing old evidence. Retired paths
can lack an accessible timing owner and remain unknown. This adds no probes and
does not change the peer-status wire format, native metrics or scheduler timing.
RTT variation describes its estimator, not one-way packet jitter. Evidence sample
counts and bytes belong to that same sender
direction and rate epoch; they are not bidirectional forwarding totals. A
download therefore contributes server-to-client sender evidence, not the
client's client-to-server path record. Path usage direction and metric
direction are displayed independently. For a port-hopping client path, the
dashboard shows only the remote port observed on the current live carrier and
never substitutes a configured range endpoint. A peer diagnostic may retain
the exact last port of a retired authenticated carrier for correlation, but
marks that historical port with `~`. Numeric identifiers and
monotonic byte totals are decimal strings so browser clients do not lose 64-bit
precision.
The dashboard renders Session IDs as lowercase, fixed-width 16-digit
hexadecimal for compact visual correlation, while matching, control payloads,
and the management API retain the original decimal strings.
Per-flow detail is capped independently from forwarding capacity; aggregate
counters remain exact. Diagnostics report both current and cumulative detail
overflow, and per-session flow counts carry an explicit completeness flag.

Traffic tables pair **Traffic ↑** with **Speed ↑**, followed by **Traffic ↓**
and **Speed ↓** (↑ upload, ↓ download). Each total shows bytes with its packet count
below; speeds use bytes per second. Traffic breakdown totals cover the runtime lifetime.
Connection totals cover that flow's lifetime. Inbound/outbound service totals
and speeds cover currently visible active flows, so completed or hidden flows
are not included in those service rows.

Speeds use byte deltas between local status snapshots, timed by runtime uptime.
The first observation, a reset counter, or a restarted runtime needs a new
baseline and displays `-`. An observed unchanged counter displays zero. Sorting
and repeated cached snapshots cannot create new rate samples. Service speeds
sum matched flow deltas rather than subtracting aggregate totals when flows
disappear. `*` marks partial coverage from newly observed flows or capped flow
detail; the tooltip gives the matched count and sampling interval. `~` marks
stale rates, including averages over intervals longer than the current refresh
freshness window. Native path **Rate** columns retain their transport ACK-rate
meaning and sender direction.

**Path health and capacity** groups local paths by balancer where possible,
otherwise by outbound or inbound service. For overlapping balancers, the one
with the most distinct configured MPP outbound members owns the display row;
ties use the first balancer in local status (the API orders these by name).
Only groups with local paths appear. Idle and failed paths remain visible,
and distinct carrier instances or sessions are retained. Grouping does not
change rate sampling or the session/direction scope of path quality shares.

Every table heading sorts its column: ascending, descending, then original
order on the third activation. Numeric values use the underlying counters or
durations, so displayed units and hexadecimal IDs do not change ordering.
Unknown values sort last in either direction, and equal values retain their
original order. Each table/group keeps its own selection through refreshes and
filters. Combined cells sort their primary value, then the remaining values;
the balancer Actions column sorts member mode, then pinned status. Headers
remain clickable and keyboard accessible on mobile.

Peer diagnostics have two endpoint controls. On an MPP outbound,
`allow_peer_diagnostics = true` permits its authenticated peer. On an MPP
inbound, `peer_diagnostics_principal_ids = ["..."]` permits selected authenticated
principals. A scalar name or name pattern is accepted, for example `"family-*"`;
patterns resolve against that inbound's active accepted credentials at load or
reload. Those concrete permissions remain fixed until a new configuration is
activated. `"*"` or `["*"]` permits every authenticated principal, including those
admitted by later credential-authority updates. Omission or `[]` denies.
The management-global `allow_peer_diagnostics = true` (or
`--management-allow-peer-diagnostics`) unconditionally permits every
authenticated peer on every MPP endpoint regardless of those endpoint
controls. Permissions are independent of the local HTTP listener and default
to deny. Either endpoint may initiate from its own management API; the remote
endpoint's effective policy decides whether it returns data. Wire responses
contain only per-session path state, usage, and metrics. They exclude endpoints,
application targets, local resource names, credentials, and every other
authenticated session. The requester separately correlates each returned
`(session_id, underlay, path_id)` with the endpoint-local configured path that
admitted that authenticated carrier. The management response and dashboard may
therefore show the local path name and configured carrier endpoint, including a
draining assignment captured while that carrier registration was live; those
fields were not disclosed by the peer. Correlation is snapshotted when the
request is dispatched, so later authenticated reuse of the same numeric Path ID
cannot relabel the in-flight request or its cached diagnostics. Carrier
retirement removes only its exact live assignment and cannot erase a newer
owner. An unavailable local correlation is shown as unknown and is never
guessed from configuration order.
Peer metrics are labeled advisory, and their effective age adds residence in
the requester's cached result to the wire-reported metric age; stale values
remain visible with the same `~` convention. The peer's usage direction is
presented separately from the direction of the reported sender metrics. One
request per session may be in flight, requests time out, and responders admit
at most one snapshot request per session per second. A rate-limited or
codec-oversized complete snapshot returns `unavailable`; it is never truncated.
The dashboard auto-refresh control applies one completion-driven cadence to
both local status and the currently selected peer diagnostic request: 1 s,
5 s, 30 s, or manual only. It never overlaps cycles. Peer requests occur only
when the local endpoint advertises a connected diagnostic control session;
the returned `ok`, `disabled`, or `unavailable` code exposes the remote
endpoint's decision. Either client or server may be the requesting side. The
Overview and Diagnostics pages show whether this local endpoint will answer
peer requests. Manual mode sends no periodic local or peer request.

The chart-history selector bounds retained browser history; it is not a zoom
control. Hovering with a pointer or tapping selects the nearest actual retained
sample in both charts, and focused charts accept Left/Right/Home/End selection.
The detail below each chart reports the sample's localized date, time, time
zone, and raw series values; cumulative byte totals remain lossless decimal
strings. Selection never interpolates telemetry or changes polling, retention,
or the management API. Compact axis endpoints remain time-only, so use the
date-bearing detail when retained history crosses a calendar day.

Path control uses `enabled`, `suspect`, `failed`, or `disabled`. Enabling clears
the operator disable but leaves a path suspect until fresh carrier liveness
evidence restores it; management never manufactures an active observation.

Balancer actions have the same evidence rule. Enabling a member permits new
selection but does not invent a successful probe. `drain-member` immediately
stops new selection while established flows finish on their existing outbound.
`pin-member` is an explicit manual override; `automatic` returns a non-manual
strategy to configured ranking. A balancer configured with strategy `manual`
must always retain a pin and therefore rejects `automatic`. These actions have
`runtime-generation` scope: persist the corresponding member mode or
`manual_outbound` in TOML through the configuration API when it must survive a
restart or configuration reload.

## Resource envelopes

Leave `[resources]` unset first. These values are safety envelopes, not manual
transmission modes and not desired memory occupancy.

| Field | Default |
| --- | ---: |
| `max_frame_bytes` | 1 MiB |
| `max_payload_bytes` | 1,048,512 B |
| `max_ack_ranges` | 256 (also bounded by frame size for stream ACKs) |
| `max_paths` | 64 |
| `max_streams` | 65,536 |
| `max_quic_concurrent_bidi_streams` | 131,073 |
| `max_quic_loss_journal_bytes` | 64 MiB per QUIC path |
| `max_stream_window_bytes` | 64 MiB |
| `max_repair_bytes` | 64 MiB |
| `max_reorder_bytes` | 64 MiB |
| `max_reinjection_cache_chunks` | 65,536 |
| `max_reorder_buffer_chunks` | 65,536 |
| `max_retained_receive_ranges` | 65,536 |
| `max_datagram_queue_bytes` | 16 MiB |
| `max_datagram_replay_entries` | Unset (inherits `max_ack_ranges`) |
| `max_datagram_response_cache_entries` | Unset (inherits `max_ack_ranges`) |
| `max_path_flight_bytes` | 64 MiB |
| `max_reliable_relay_chunk_bytes` | 512 KiB |
| `max_response_prefetch_bytes` | Unset (no additional cap) |
| `tcp_path_heartbeat_interval_s` | 10 s |
| `tcp_path_heartbeat_timeout_s` | 30 s |
| `quic_path_keep_alive_interval_s` | 10 s |
| `quic_path_idle_timeout_s` | 30 s |

The payload limit must leave 38 bytes for framing, including the probe ID
in a requalification record. Stream ACKs split at the smaller of the
configured count, 65,535 and the number of uncompressed ranges that fit
after a full-width scope. A carrier with a frame limit below 127 bytes
omits the optional path metrics record. The selected authentication,
target address and other required messages still need to fit.

Application UDP request queues derive their item bound from
`max_datagram_queue_bytes / min(max_payload_bytes, 65535)`. With the defaults,
this permits 256 queued packets within the same 16 MiB queued-payload budget.
Payloads above that native UDP envelope are discarded before admission;
the actual socket or proxy can impose a smaller limit. Server target workers
also retain at most one active request. Queued and active requests retain their
original expiry, so increasing capacity does not extend packet lifetime.
Live-target and response-completion limits remain separate and unchanged.
These are local queue bounds, not an aggregate process memory limit; many
associations can each consume resources. Bursts beyond capacity still drop.

Each client TCP datagram attachment has one ordered inbox. Its response
payloads use the same UDP envelope as the server target socket, giving 256
slots by default within the configured 16 MiB payload budget. An oversized
reply receives no positive feedback. The payload retains its charge through
delivery or disposal, including time after dequeue. Positive feedback has a
separate metadata allowance of `max_datagram_queue_bytes / max_payload_bytes`
rounded down with at least one slot (16 by default). These bounds apply
per attachment. The local completion and live-target limits stay independent.

Incoming TCP datagram close notifications survive a full attachment inbox.
Their closing flows retain existing flow admission until notification handoff
or cancellation; a stalled consumer can therefore delay new flow admission.
This terminal handling does not increase payload queue limits or close sibling
flows on a healthy shared carrier.

The two datagram entry controls are positive per-flow counts. Replay history
retains exact admitted identities per direction; the response cache retains
server reverse identities and any replay payload. Its replay payload is also
subject to `max_datagram_queue_bytes`. Explicit
values are independent of ACK encoding. Omission preserves the previous
configured `max_ack_ranges` count (256 with default settings).

Replay history advances its permanent retirement boundary only under entry
pressure; a sparse ID jump alone does not discard unseen earlier messages.
Retired IDs are dropped without claiming receipt. Finite history can still
reject a valid first arrival after sufficiently many newer admissions, even
within its TTL. These entry caps bound local state; they do not guarantee an
arbitrary reordering delay or constitute one aggregate process memory budget.

The native QUIC send queue additionally charges per-datagram metadata; its
byte limit is not payload-only capacity. MPP multipart enqueue is atomic: a
batch that cannot fit is refused as a whole without displacing earlier queued
data. This bounds accepted queue custody, but does not give a newly offered
message priority over older unexpired data.

Each heartbeat/keep-alive interval is a maximum idle delay, renewed within
80%--100% of that interval. TCP also uses that cadence for an authenticated peer
round-trip sample during traffic; the server starts with a readiness-time probe.
Peer timing includes carrier queueing and protocol service. Several
exchanges can overlap on one TCP connection. The dashboard can show
a more recent individual sample than the one used to update the
smoothed round trip. Replies that were already in flight at the
last update do not give that interval additional weight. Samples
expire for scheduling after the interval plus timeout. Native TCP
updates cannot refresh them. Both TCP endpoints independently monitor received
authenticated activity on each carrier. Local writes and traffic on another
carrier do not keep it alive. A TCP heartbeat has one fixed send-and-reply budget,
including waiting for a busy writer; other traffic cannot extend an outstanding
challenge. With the defaults, an inactive TCP carrier reaches its deadline
within 40 seconds, subject to runtime scheduling. Failure retires that carrier
and leaves surviving carriers available for recovery. An accepted graceful drain
continues under its existing drain deadline. QUIC retains its native idle timers;
the server does not originate a second QUIC keep-alive schedule.

The four byte-window fields compose rather than replace one another. Estimate
aggregate BDP as `sum(rate_bps × RTT_seconds) / 8`. Aggregate admitted work is
bounded by the applicable `max_stream_window_bytes`, `max_repair_bytes`, and
`max_reorder_bytes` envelopes plus the sum of independently applicable
per-path `max_path_flight_bytes` envelopes. Each path must still cover its own
BDP. Raise the relevant fields coherently on both endpoints only when
diagnostics show that envelope, and keep
`max_path_flight_bytes <= max_repair_bytes`. If
`max_path_flight_bytes` is omitted from TOML, it inherits the effective repair
limit. Larger windows increase worst-case retained memory; available RAM alone
is not an automatic sizing signal.

The 64 MiB defaults cover one raw BDP up to about 537 ms at 1 Gbps or 53.7 ms
at 10 Gbps. They are configurable local bounds, not protocol constants. At
10 Gbps and 100 ms RTT, a 64 MiB logical window has a rough 5.37 Gbps
window/RTT ceiling and must be raised for line rate. Frame, payload, chunk, and
sparse-range limits are separate safeguards and do not need to grow with BDP.

`max_response_prefetch_bytes` optionally caps the unassigned response bytes
staged by each MPP inbound target-relay stream for Throughput traffic. It counts
original response data before a stream offset is assigned and limits source
reads to the remaining cap and existing Product headroom. Queued data remains
dispatchable while reads are paused; reads resume when queue space and Product
headroom are available. When unset, this option adds no staging cap; existing
Product and relay limits remain in force.

A smaller value lowers the maximum unassigned source backlog but can split reads
into smaller pieces, require more refills, and increase service CPU. Larger
values can permit more source batching. Lower memory and interactive latency
can come with lower bulk throughput and substantially higher CPU cost, including
with multiple runtime workers. Compare useful throughput, CPU per
delivered byte, memory, and loaded latency for the workload. One MiB is an
example ceiling equal to two default 512 KiB relay chunk allowances, not a
recommended default or RTT/BDP target. Zero is invalid. The option does not
change peer credit, Product or native flight; cap response data after offset
assignment, aggregate session memory, or process RSS; or alter request-source,
direct-flow, Latency, Control, or Realtime policy.

Each proxy outbound has its own `connect_timeout_s`; the default is 10 seconds.
Its required `endpoint` is `HOST:PORT`, with brackets around IPv6. When
`[outbounds.auth]` is present, both username and password are required; the
username is 1..=255 UTF-8 bytes with no colon or ASCII control characters.
For HTTPS CONNECT, `tls_server_name` defaults to the endpoint host and optional
`tls_ca_certificate` material adds private roots without disabling hostname
verification.

`[admission]` is the independent new-flow envelope used before DNS, target
connects, or other flow-opening I/O. Defaults are finite:

| Field | Default |
| --- | ---: |
| `max_live_flows` | 4,096 |
| `max_concurrent_work` | 4,096 |
| `max_live_flows_per_principal` | 4,096 |
| `max_live_flows_per_outbound` | 4,096 |
| `max_connects_per_outbound` | 4,096 |
| `max_live_flows_per_target` | 4,096 |
| `max_connects_per_target` | 4,096 |
| `max_dns_work` | 4,096 |

SOCKS5, HTTP CONNECT, mixed proxy, fixed forwarding, TUN-L4, and authenticated
MPP server opens share one L4 admission budget. Their listener/source/association
limits still compose at their narrower boundary. Permits release exactly on
close, error, cancellation, or generation retirement and never enter payload
forwarding. TUN-L3 packet forwarding has its own bounded packet queues and does
not consume L4 flow admission. These fields do not derive from
`[resources]`; raising an MPP stream or queue budget never raises new-flow
admission.

An MPP client outbound that has previously authenticated a carrier rejects new
new flows while its exact authenticated-carrier count is zero. Existing
flows remain retained under `[session]`, and the normal TCP/QUIC maintenance
services continue reconnection. A newly started configuration generation may
perform its first bounded establishment attempt; no source-address heuristic or
additional retry timer is involved.

Raise a bound only after diagnostics identify it as the limiting resource.
Increasing a window cannot authorize a path, prove delivery rate, or force
aggregation. Data sequence offsets, retained ranges, per-copy flight, transport queues,
and receive reordering have separate accounting owners.

Native TCP/QUIC congestion windows and flow-control windows are additional
independent limits. Each MPP direction has independent DSN, Data ACK, and
`STREAM_MAX_DATA` state. `STREAM_ACK` releases MPP ranges and flight but
grants no offset; `STREAM_MAX_DATA` grants offsets but acknowledges no byte. A
native transport ACK does neither at the MPP data level.

Receive credit advances after the receive owner releases each completed local
delivery batch. It does not wait for a byte threshold. Blocked attachments
retain one latest grant and retry on capacity; partial sink writes retain the
same batch and write cursor until completion, without granting its storage twice.

### Process memory allocator

The static Linux release binaries (`*-unknown-linux-musl`) use mimalloc instead
of the musl allocator and opt the process out of transparent huge pages at
start. Both changes are confined to that target: glibc, Android, macOS and
Windows builds keep their platform allocator and huge-page behaviour, and none
of the figures below transfer to them.

The musl allocator maps and unmaps pages around relay buffers (in a traced
bulk transfer the server made about 7,100 `mmap`/`munmap` calls against about
2,400 socket reads), which costs CPU only when an endpoint is CPU-bound. The
huge-page opt-out exists because, with the host policy set to `always`,
mimalloc's sparse reservations fault in 2 MiB pages and stalled the start of a
transfer (a longest delivery gap of 382 ms in the first second, against 104 ms
with the musl allocator).

Measured on loopback with one logical CPU per endpoint, against the same
source built with the musl allocator:

| Workload | Throughput | CPU per GiB | Peak resident memory per process |
|---|---|---|---|
| CPU-bound bulk over TCP (Noise or TLS) | +50% to +60% | about one third lower | server +20 to +40 MiB, client unchanged |
| CPU-bound bulk over QUIC | +110% to +125% | more than half lower | +50 to +95 MiB |
| Link-limited transfer (300 to 500 Mbit/s) | unchanged | 6% to 9% lower | server +20 to +35 MiB |
| 64 flows sharing a 120 Mbit/s offer | unchanged | 4% lower | not separated |

The benefit is therefore a CPU and peak-rate benefit for endpoints that
saturate a core. Do not expect a latency improvement: in the 64-flow
comparison the interactive echo p95 was 97 ms before and 132 ms after.

Memory sizing. Plan for up to about 100 MiB more resident memory per process
than the musl allocator needed at the same load (the largest observed
difference was a single-flow QUIC client peaking at 118 to 131 MiB instead of
35 MiB), and about 30 MiB more after the traffic stops (a server measured 35 seconds after its
last transfer held 52 MiB instead of 24 MiB). The memory is retained free
pages, returned to the kernel after the allocator's purge delay (one second by
default), not growth with uptime.

Where that memory is not available, set the allocator's own environment
variable `MIMALLOC_PURGE_DELAY=0` (return freed pages immediately). In the same
measured session this kept the server's high-water mark within 10 MiB of the
musl allocator (112 MiB against 104 MiB, default 159 MiB) and its idle
footprint at 37 MiB, and kept about half of the CPU saving (7.8 CPU-seconds
per GiB, against 5.3 with the default and 10.4 with the musl allocator).

## Traffic and failover expectations

MPP may reinject an exact missing data-level range after causal stall/failure
evidence. Native TCP and QUIC recovery continue independently. Extra traffic
must therefore be interpreted as:

```text
wire payload = unique MPP data + native transport retransmission
             + MPP range reinjection + bounded control/measurement traffic
```

An operator should investigate sustained duplicate overhead, long zero-progress
gaps, or a healthy available path remaining unused under bulk backlog. Do not
work around these with a fixed path role or a Linux-only eligibility rule.

Product reinjection is bounded by exact retained missing ranges and the finite
configured member-slot set, not by a cumulative percentage. A candidate must
have a due immutable cause, a live policy-eligible target distinct from every
current range owner, a vacant range publication in that target's authenticated
configured slot, exact target Product headroom, and current queue/native
admission. Its extent remains within the cause-specific retained range,
configured repair/path-flight limits, and exact target service window.

`optional_reinjection_budget_percent` retains its compatibility name, default,
and override precedence. It supplies a directional accounting and diagnostic
target derived from a bounded startup allowance and unique MPP bytes
acknowledged by Data ACK. Changing it cannot change Product wake, eligibility,
extent, target reachability, or final admission. Every accepted Product
recovery byte remains charged to exact recovery-work accounting.

A target-bound ranked quantum covers only the maximal lowest prefix with one
live exact owner and an unchanged exact copy-avoidance set; cache chunking alone
does not change its rank. While the OriginalData owner remains live, Apply may
shrink that quantum for exact target capacity but cannot append a suffix from
the larger target service window. Exact terminal failure may use the full
cause-specific, structurally bounded service extent because no live owner
remains. Target-unbound work retains only its bounded ranked unassigned quantum
and is revalidated against the exact target at dispatch. Product-queue
insertion alone grants no final publication authority: actual writer Apply
reserves the native command, atomically revalidates exact target headroom,
incarnation, and stable-slot vacancy, records the range/slot publication, and
then commits. Exact terminal path failure is immediate but bypasses none of
those structural or resource checks.

The current timers are cause-specific. Exact path-instance failure permits an
immediate bounded copy, preferring measured survivors but using any eligible
live survivor when necessary. A scoped Data ACK can establish holes only
inside its declared range. An unscoped positive range can fill an existing
hole. For an explicit gap either sender can compare alternate service at
5/4 of TCP peer SRTT or 9/8 of QUIC peer SRTT. When two successive
TCP measurement rounds both show a larger delay, use the smaller of
the two round minima in place of SRTT for this check. A single burst
of replies can include many measurements from one interruption.

Without a reported gap the ordinary fallback uses the original
owner's RTO or PTO. Proof of ordered progress on a live carrier can
withhold an unnecessary repair.
The local TCP ACK on a terminating proxy cannot prove remote delivery.

At the first missing byte explicitly reported by the receiver, a prepared
writer can send one copy on a qualified, faster carrier. For an
unqualified owner, a progressing transfer retains its usual grace period
and an upload also needs recent native repair on that exact carrier.
An established QUIC owner can also be delayed by a standing queue. Its
measured excess over the minimum round trip must justify the full cost
of the alternate, even after allowing a baseline round for the original.
This can cost a duplicate if the extra delay was on the return path.
An upload uses at most one frame of one assignment. A response may cover up to one bulk
service quantum when the whole prefix has the same owner, assignment
and copy status. Accepted recovery records separate clocks for its cause
and repeat suppression. Eligible Product-queue acceptance may
record a directional live-owner frontier-floor epoch `G_s`; `G_s` is a
non-gating observation and an otherwise due cause remains actionable while it
is in the future. Final writer Apply separately records an immutable accepted-
copy suppression deadline `D`. Until expiry, ordinary same-range copies
are suppressed across all slots while the accepted attachment stays in
current membership. At the immutable owner fallback, the narrow exception
in RFC Section 15.2.3 may use another vacant slot if the peer's grant is
exhausted or a scoped report covers the missing head. Neither that
exception nor expiry vacates the accepted slot. Product Data ACK or
serialized removal of the exact attachment releases its debt. Newly
acknowledged contiguous Data-ACK frontier progress, not sparse suffix ACKs,
polling, or target changes, may extend `G_s`. Neither `G_s` nor `D` depends on the
accounting percentage. A request
path becomes stale for new placement after four TCP RTOs
or three QUIC PTOs without exact Data ACK progress when another attachment
exists; this does not terminate native recovery.

Response finite-tail repair that was ranked from one target's measured
capacity remains bound to that exact output incarnation through Product and
native dispatch. If that incarnation disappears or the decision expires, the
queued intent is removed for fresh evaluation; it is never silently moved to a
different carrier.

MPP request feedback confirms admission for target forwarding, not end-to-end
delivery. Before feedback, a request reserves at most two possible payload
emissions, preserving its session, flow, direction, ID and payload. A definite
no-emission refusal refunds its reservation. A ranked alternative is tried
after one calculated response timeout; the final or only attempt keeps three
such timeouts, capped by the original request TTL. Matching feedback ends
request replay. The shared server forwards a retained request identity to its
target at most once.

With a choice of routes, a bound TCP writer can spend its feedback
interval waiting for local service. Other datagrams can proceed on a
different available writer while the first one finishes. The earlier
write still consumes its original allowance until it settles.

Each target response has an independent identity and deadline, using the
server's session-retention duration from target receive. Later requests and
reattachment do not extend it. The response owner can offer a second distinct
configured member after one peer-timing opportunity, even without another
request. It keeps the queued original, prefers regular sources before backups,
and allows at most two possible emissions. The client prepares one additional
OPEN-only attachment after its first successful payload handoff; this costs
control traffic and retained state even when unused, but does not replay the
request. If more replies follow, the client can also prepare one
further live member of the same tier. This gives the server a choice
for the last attempt and costs another logical attachment. A single
reply and its duplicates do not trigger this extra work.

Copy limits do not imply independent physical links or guaranteed
UDP delivery. Cache pressure, expiry and flow retirement can discard retained
responses, and native acceptance cannot prove application delivery.

A missed TCP feedback opportunity can leave that slot behind live
alternatives of the same tier for subsequent datagrams on the flow.
An authenticated exchange can restore its place. The slot remains
available as a fallback. With two live alternatives a check before
the last possible emission can avoid using two stopped paths.
This check costs control traffic and can delay the first affected
packet even when a sibling is healthy. A confirming reply lets the sender
reconsider immediately. Silence leaves the deadline unchanged. The
check cannot authorize another copy.

A flow starts with its first successful reply route. A standby can take over
new replies if both routes have observed peer timing, the same policy
tier applies, and the standby's measured round trip plus the allowed
feedback delay is shorter than the current round trip. The standby's full
feedback interval must either fit inside the current round trip
or leave enough time to try the current route before its usual retry
deadline. For this timing comparison the
server checks at most one other attachment per new response. Normal
fallback can still visit the remaining eligible routes. Only a successful
first publication can replace a live preference. After retirement, the
next successful publication establishes the preference. A new attachment
alone cannot change it.
Older replies keep their existing deadlines. Extra OPENs, retained
attachments, timing comparisons and second copies consume resources. A change in underlay distribution
also changes relay work, so lower relay CPU alone does not show greater tunnel
efficiency at equivalent path usage.

QUIC fragments lost in transit can leave incomplete messages. The receiver
bounds those buffers across the connection and, under pressure, discards the
oldest incomplete message so fresh traffic can continue. Small complete
datagrams do not consume partial-message credit. This can sacrifice a nearly
complete message during heavy loss or reordering; it does not promise delivery
or fairness between flows. Queued complete work keeps its byte budget, and
changing the configured response lifetime is not required to reclaim partials.

Configured QUIC paths retain their authenticated native connection, while each
TCP endpoint reconciles its bounded group toward the configured maximum.
Diagnostic probes use isolated connections; idle TCP heartbeats and native
QUIC keep-alives own carrier liveness. Together they detect reachability
without placing diagnostic work in an MPP data stream. Active
failover additionally uses exact MPP progress, path-instance lifetime, PTO,
and queue/flight evidence. A reconnect creates a new physical path instance;
old flights and evidence cannot be inherited from its numeric path ID. A
reattached stream receives a fresh binding, so it also cannot inherit an old
scheduling decision merely because the carrier stayed live.

When every carrier disappears, an established logical stream retains its MPP
sequence, Data ACK, receive-window, FIN, and bounded repair/reorder state while
the client rotates reconnect attempts across configured TCP and QUIC paths.
Both endpoints stop reading their local application socket so ordinary TCP
backpressure bounds memory. Reattachment within the session-retention deadline
continues the same stream; expiry closes both local sockets and registry state.

A slow first connection can make an additional path useful before a
transfer is classified as bulk. The client can act on fresh, continuing
demand beyond the initial flight, using the observed end-to-end peer
clock. Earlier enrollment can reduce startup waits. It also incurs the
cost of opening and tracking more attachments. It does not guarantee
that a particular carrier will receive data or deliver it first.

Immediately before queueing data, the runtime rechecks that the selected live
carrier attachment and output are still valid. A reconnect or reattachment
cannot inherit an old scheduling decision, queue reservation, or in-flight
accounting merely because a numeric path identifier was reused.

On the response sender, the output carrying the contiguous Data Sequence
frontier remains governed by the shared MPP receive window and native carrier
credit. An additional output without sufficient, unambiguous Data ACK
coverage of its original transmissions has a bounded allowance for
outstanding data. Positive receipts can release space for further probes.
Reaching the startup sample floor unlocks mature additional-path placement. Native TCP
or QUIC ACK evidence alone does not unlock it, and Data ACK of duplicated bytes
is not attributed to either copy.

## Optional native TCP telemetry

TCP carriers may sample the exact authenticated socket through a host adapter:

- Linux and Android use the stable `TCP_INFO` UAPI prefix. Newer kernels expose
  RTT, congestion flight/window, sender queue, ACK, loss, pacing, and delivery
  counters; a shorter returned prefix exposes only the groups it contains.
- macOS uses `TCP_CONNECTION_INFO` for RTT and congestion-window shape. Its
  socket-buffer occupancy is not reported as exact network flight.
- Windows uses `SIO_TCP_INFO` version 0 for RTT, bytes in flight, and congestion
  window. This API requires Windows 10 version 1703 or Windows Server 2016 and
  does not expose RTT variance or cumulatively acknowledged bytes in version 0.

Every native field is optional and missing fields are unknown rather than zero.
Passive native TCP observations are diagnostics, not MPP Data ACKs or Core
scheduling-rate authority.
Native drain-based reinjection requires both exact bytes in flight and the
unsent queue from one snapshot; otherwise it waits on exact MPP application-data
flight.

TCP capacity receipts and exact-socket telemetry remain separate diagnostics;
neither supplies typed Section 10.2 authority. Qualified observations may
temporarily feed the historical scalar read by the legacy rank, without
granting admission, pacing, Product, or native-controller authority. QUIC publishes the named
controller-local `QuinnBbr3NativeOperationalV1` rate and relies on its native
congestion controller for send credit; it has no separate MPP calibration
transaction. These sources are not interchangeable. MPP Data ACK remains the
authoritative carrier-neutral Product-delivery signal and its per-flow rate is
completion evidence, not physical-carrier capacity.

The adapter is optional. Older systems, unsupported kernels, restricted hosts,
and compatibility layers that reject the socket query use the portable fallback
and remain correct and eligible. Unproven paths retain one bounded startup
flight; after durable original-data progress, shared MPP flow-control/reorder
limits and the configured resource envelope govern application data while the
socket writer supplies native backpressure. Data ACK rate remains completion
evidence, not a replacement TCP congestion window. The process prints one
explicit warning that high-bandwidth, high-latency multipath may be slower
without native TCP send credit. No config or topology may require native
telemetry for normal operation.

## QUIC UDP capability fallback

QUIC uses Quinn's native UDP adapter when the host provides its expected socket
facilities. On Windows compatibility layers that reject optional ECN or
segmentation features with an unsupported-capability error, endpoint creation
falls back to one-datagram send and receive without ECN, GSO, or GRO. The
process prints this choice once because throughput and CPU efficiency may be
lower. Quinn continues to own QUIC congestion control, packet recovery, and
timeouts. Other socket errors remain fatal rather than silently selecting the
fallback.

This path makes proxy operation possible on limited Windows environments; it
does not prove native MSVC performance, Wintun, source-address selection on a
multihomed wildcard listener, or native kernel integration. Bind a specific
address when source-address selection matters.

## Encryption

With `transport_secret`, TCP uses
`Noise_NNpsk0_25519_AESGCM_SHA256`; the Noise
PSK, length masks, admission binding, and record keys are domain-separated from
the endpoint secret. Public and wrong-secret probes receive no handshake
response. Freshness and a bounded process-local replay cache admit a valid
first flight before the server responds. TCP never changes into HTTP.

Without the secret, TCP uses TLS 1.3 with no ALPN, followed by one bounded
exporter-bound binary admission prelude and raw MPP frames.

QUIC negotiates `h3`. The configured endpoint secret derives private Initial
keys, so a public or wrong-key Initial receives no response and cannot elicit
the certificate flight. QUIC version and packet shape remain visible. Each
encrypted request carries a credential-derived selector; the same gate
requires HTTPS, authority equal to the negotiated TLS SNI, and exactly `/`
without a query before request DATA reaches the MPP parser. Normal
`SESSION_AUTH`, `PATH_JOIN`, replay, and freshness validation still follow.
Reliable records use H3 DATA and UDP payloads use RFC 9297 datagrams. Ordinary,
nonmatching, and rejected requests receive the same marker-free 404, and a
successful response is withheld until full MPP authentication. QUIC and
TLS-based TCP authenticate the explicitly configured server certificate;
shared-secret TCP authenticates possession of the endpoint group secret and
does not transmit the certificate. The MPP application credential is
independent and never derives the TLS identity, verifier, or endpoint transport
secret. QUIC path groups require a DNS TLS identity because IP identities do
not produce SNI; carrier endpoints may still be literal IP addresses. MPP
carrier 0-RTT is disabled.

A peer reset or stop of one HTTP/3 request stream with application code zero is
normal operation-local abandonment. It closes that request operation without a
carrier-failure warning; the QUIC connection and sibling request streams remain
authoritative. Nonzero application errors, malformed or truncated records, and
terminal carrier-control loss keep their ordinary smallest-safe-scope failure
handling.

The selector removes an unauthenticated MPP-parser oracle; it does not make the
endpoint indistinguishable. Source-aware clients and observers can still
fingerprint QUIC packet shape and version, Noise ephemeral keys, timing, and
response behavior. MPTUNNEL is not a cover service. See the RFC's
[TCP presentation](../RFC.md#61-tcp-carrier-protection) and
[HTTP/3 presentation](../RFC.md#62-quic-over-http3) for the exact
admission, request, DATA-record, and native-datagram contracts.

Define named credentials globally and reference them from MPP inbounds and
outbounds. Each key must be an exact textual UUID or at least 32 bytes of
high-entropy material loaded from a configured source. Material sources do not
trim whitespace or line endings. Relative material paths, including a relative
path read from an environment variable, resolve beside the selected TOML.
Overlap old and new
credential IDs during rotation; a server may map both to the same principal.
Session and path authentication bind the credential ID and check issue time
against the configured freshness window, 300 seconds by default. Revocation
rejects new authentication immediately and retires only work admitted by that
credential after its configured grace.

Local SOCKS5 and HTTP CONNECT logins are declared once in `[[local_users]]`
with a canonical `name` and referenced by inbound `local_users = [...]`. Each
login maps explicitly to a `principal_id`, so routing and per-principal
admission do not depend on the presented username. Local and outbound proxy
passwords use the same material-source shape as MPP credentials and the
management token.
An inbound with `protocol = "mixed"` accepts SOCKS5 and HTTP CONNECT on one TCP
listener while retaining the same local-user and admission policy.
SOCKS5 and mixed inbounds accept `udp = false` to disable SOCKS5 UDP ASSOCIATE;
the default is `true`. Disabled UDP requests receive reply `0x07` (command not
supported) after the configured authentication succeeds, before a UDP relay is
created. SOCKS5 TCP CONNECT and mixed-listener HTTP CONNECT continue to work.
This setting controls application UDP ingress independently of TCP/QUIC tunnel
carriers. It does not affect other inbounds such as TUN or UDP forwarding, and
application fallback to TCP depends on the application. Management status lists
the effective setting as `local_inbounds[].udp_enabled` for these two protocols.
Local proxy inbounds separately bound total connections, connections per
source IP, connections per principal, and their authentication/header deadline
under `[inbounds.admission]`; the defaults are 4,096 for every count and 10
seconds for `handshake_timeout_s`. These limits never derive from MPP capacity.

## Installed files

Download the archive for the operating system and architecture listed in the
root [README](../README.md#release-assets), use the digest reported by GitHub when
independent verification is needed, and keep its example configurations beside
the operator's own protected configuration.

The Linux archive includes a systemd unit that runs as `mptunnel` and permits
writes below `/etc/mptunnel`. Create that directory, install `config.toml` as
the service account, and keep referenced credentials and private keys readable
only by that account. Directory write access is required when the management
API persists a replacement configuration.

The Windows archive keeps its architecture-matched `wintun.dll` beside the
executable. macOS and Android archives are command-line artifacts and require
the host integrations described in [Platform lifecycle](PLATFORM.md) for a
full device VPN.
