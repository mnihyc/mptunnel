# MPTunnel Multipath Proxy Protocol (MPP) Version 16

## 1. Status and Conventions

This document specifies MPP version 16: its wire format, carrier profiles,
data-level semantics, and transport-neutral Core requirements.

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHALL NOT**,
**SHOULD**, **SHOULD NOT**, **RECOMMENDED**, **NOT RECOMMENDED**, **MAY**, and
**OPTIONAL** in this document are to be interpreted as described in BCP 14
when, and only when, they appear in all capitals.

MPP uses concepts established by MPTCP, QUIC, HTTP/3, and HTTP Datagrams, but
it is a separate protocol:

- MPP stream offsets and Data ACK ranges are not MPTCP DSS mappings or
  cumulative Data ACKs.
- An MPP TCP carrier is not an MPTCP subflow.
- An MPP QUIC carrier is one QUIC connection, not a path of a Multipath QUIC
  connection.
- MPP does not implement coupled congestion control above TCP and QUIC.
- MPP's HTTP Datagram mapping is not CONNECT-UDP.

Wire version 16 is identified by the frame header in Section 12. A peer MUST
reject every unsupported frame version. This version has no downgrade or
compatibility mode. Client and server endpoints in one session MUST be upgraded
to this version as a coordinated pair; a v15 endpoint rejects the first v16
MPP frame and this implementation has no rolling-upgrade negotiation.

In formulas over nonnegative quantities,
`clamp(x, low, high) = min(max(x, low), high)` and
`saturating_sub(x, y) = max(x - y, 0)`.

Product routing, DNS policy, outbound selection, balancing between separate
MPP sessions, VPN device integration, configuration, management APIs,
operator presentation, packaging, and platform adapters are outside this
protocol specification. They MUST NOT redefine the identities or ownership
rules specified here.

## 2. Scope and Non-Goals

MPP carries application byte streams, datagrams, and complete IP packets over one or more
authenticated transport connections. A carrier uses TCP or QUIC over UDP.
TCP reliability, congestion control, retransmission, and packetization remain
owned by the TCP stack. QUIC retains packetization, congestion control, loss
recovery, address validation, migration, and path MTU discovery. Section 6
defines the default carrier protection and the optional shared-transport-secret
profile; neither profile changes that native transport ownership.

MPP owns the data level above those transports:

- authenticated session, stream, datagram-flow, IP-tunnel, and MPP Path ID namespaces;
- a separate absolute offset space for each direction of each reliable stream;
- ordered delivery, deduplication, MPP Data ACK ranges, and shared receive
  credit;
- stable identity for original transmissions and reinjected copies;
- selection among eligible carriers;
- bounded cross-carrier reinjection and failover; and
- application demand used as a mutable scheduling objective.

The optional IP packet service is a distinct data plane. It forwards complete
IPv4 and IPv6 packets without terminating their transport protocols. MPP does
not acknowledge or retransmit those packets above a carrier and does not
install routes, DNS policy, firewall rules, or NAT state for them.

MPP does not:

- replace native TCP or QUIC recovery;
- set or replace a carrier's native congestion window or pacer;
- derive peer, session, carrier, or bottleneck identity from an IP address or
  port;
- merge transport state belonging to different carrier instances;
- promise exactly-once execution beyond its bounded retained datagram state;
- make optional platform telemetry a correctness dependency; or
- claim passive or active indistinguishability from arbitrary Internet
  traffic.

Mixed TCP and QUIC is one MPP session using two carrier families. It is not a
third transport protocol.

## 3. Terminology

**MPP session**
: An authenticated logical association identified by a `SessionId`. One
  session can span multiple carriers.

**Carrier**
: One authenticated TCP connection or QUIC connection attached to an MPP
  session.

**Carrier instance**
: One physical transport lifetime. A reconnect creates a new instance even
  when configuration and `PathId` are unchanged.

**MPP Path ID**
: The opaque `PathId` wire label for a carrier. It is not an address,
  interface, configuration ordinal, or lifetime identity.

**Configured member slot**
: The initiator-assigned, underlay-local `u16` identity of one configured
  carrier-set member. It is stable across physical replacement and locator
  changes within a session, but is opaque to the peer and grants no native
  carrier authority.

**QUIC network path**
: The local-address/remote-address route used by a QUIC connection as defined
  by RFC 9000. A QUIC network path can change without creating a new MPP
  carrier instance.

**Locator**
: A source or destination IP address and port. A locator is never peer,
  session, carrier, physical-link, or bottleneck identity.

**Stream attachment**
: One reliable MPP stream's bidirectional membership on one carrier instance.
  It permits the stream control and feedback required by Sections 8.3 through
  8.6, but does not by itself grant ordinary payload authority in either
  direction.

**Attachment incarnation**
: The local stale-work fence for one stream attachment. Detach followed by
  reattachment creates a new incarnation. It is not a wire identifier.

**MPP stream offset**
: An absolute byte offset in one direction of one reliable MPP stream. The
  opposite direction has an independent offset space beginning at zero.

**MPP Data ACK**
: A `STREAM_ACK` acknowledgment in an MPP stream offset space. It is distinct
  from a TCP ACK, QUIC packet ACK, and MPTCP cumulative Data ACK.

**Product ownership or Product flight**
: One exact original or reinjected MPP range retained until MPP Data ACK or its
  exact Product-terminal rule. It is logical delivery/recovery state, not
  native transport flight or queue ownership. An implementation may compact
  finally retired, non-proving copy metadata only while preserving historical
  copy coverage, pre-ACK ambiguity, authoritative release and all live/detaching
  exact-owner decisions. Retirement MUST NOT acknowledge bytes or create new
  publication authority. The response implementation's representation and
  exclusions are specified in `docs/ACK_HISTORY_MODEL.md`.

**Original transmission**
: The first assignment of an MPP stream byte range to a carrier.

**Reinjection**
: A later transmission of the same unacknowledged MPP stream byte range on the
  same or another carrier.

**Regular usage**
: The receiver's directional preference that the peer may use the carrier for
  ordinary data. The wire value is `AVAILABLE`.

**Backup usage**
: The receiver's directional preference that the peer use the carrier only
  when no regular carrier is eligible. This is not a health value.

**Eligible carrier**
: A carrier that is locally live, permitted for the direction, within shared
  flow-control bounds, and able to accept the proposed enqueue.

**Transport evidence**
: Native TCP or QUIC observations such as ACKs, RTT, loss, ECN, bytes in
  flight, pacing, and queue state.

**MPP delivery evidence**
: Unique data-level progress established by an MPP Data ACK.

**MPP recovery interval**
: A transport-derived Core estimate used only to bound MPP repair and stale
  placement. It is not the native TCP retransmission timer or QUIC PTO. The
  exact profile is defined in Section 15.2.

**Demand**
: A mutable scheduling objective: latency, throughput, or realtime. Demand is
  not a permanent carrier or attachment role.

**TCP carrier group**
: The client-local bounded pool derived from one configured TCP endpoint within
  one MPP session. The group owns durable member ordinals from zero through
  `maximum - 1`; each exact member actor independently owns its socket, wire
  ordering, readiness, drain, failure, and terminal release. Group identity,
  maximum, and member ordinals are local configuration state and are never sent
  or inferred from locators. Member ordinal zero is the configured endpoint's
  primary member; greater ordinals are its correlated siblings.

**IP tunnel**
: One authenticated layer-3 packet service identified by an `IpTunnelId`.
  One logical tunnel may have an attachment on multiple carrier instances.
  Its assigned addresses and routed-prefix ownership come from server policy,
  never from an outer locator or an address claimed by a packet.

**IP tunnel attachment**
: One IP tunnel's membership on one exact carrier instance. Failure or ordered
  retirement of that carrier removes only that attachment.

**Packet flow**
: A direction-local stable classification derived from an inner IP packet for
  carrier affinity. It is local scheduling state and is not a wire identity.

**IP packet admission**
: The local, directional handoff that either retains one complete IP packet
  through final carrier enqueue, rejects the current packet because the
  bounded packet envelope is full, or reports that the selected exact carrier
  retired before acceptance. Admission is not delivery acknowledgment or
  congestion control.

## 4. Architecture and Authority

The ownership boundary is:

```text
application
    MPP reliable stream
        per-direction offsets, Data ACK, shared credit, bounded reinjection
            advisory action rank and regular-before-backup selection
                TCP controller | QUIC controller
                    network

application datagram | IP packet service
    bounded datagram/packet admission and carrier selection
        TCP controller | QUIC controller
            network
```

One runtime generation MUST activate exactly one forwarding family. The L4
family admits reliable streams and application datagrams and MUST NOT construct
an IP-tunnel service. The L3 family admits IP-tunnel attachments and MUST reject
reliable-stream and application-datagram opens before they enter L4 egress
services. Carrier authentication, path control, and liveness remain common.
This selection is local generation configuration, defaults to L4, and is never
serialized or inferred from traffic.

### 4.1 MPP authority

MPP owns stream, datagram, and IP-tunnel identity, offset assignment, Data ACK
processing, shared receive credit, carrier selection, bounded reinjection, and
exact data-level deduplication. Product ownership, bounded MPP queues, native
transport backpressure, and configured resource limits remain distinct
authorities. An advisory action rank does not replace any of them.

A carrier abstraction MUST expose observations and bounded enqueue capacity.
MPP MAY rank eligible carriers from those observations, but it MUST NOT:

- infer native packet loss solely from missing MPP progress;
- treat a TCP ACK or QUIC packet ACK as an MPP Data ACK;
- synthesize a transport congestion window;
- pace carrier packets;
- retransmit native transport packets;
- convert local health into peer usage;
- assign a fixed Active, Service, Validation, Subflow, or Repair role to a
  stream attachment; or
- branch scheduling semantics on an operating system, interface name,
  laboratory topology, or source locator.

### 4.2 Transport authority

TCP retains authority over TCP retransmission, congestion control, pacing,
send-queue behavior, and connection failure.

QUIC retains authority over packet numbers, connection IDs, path validation,
anti-amplification, congestion control, pacing, loss recovery, RTT state, ECN,
PMTU discovery, NAT rebinding, connection migration, and connection failure.
The QUIC congestion-control algorithm is an implementation choice outside the
MPP wire protocol; MPP MUST NOT require CUBIC, BBR, or another specific
controller.

MPP uses independent native congestion control on each carrier. It does not
implement the coupled congestion-control algorithm described by RFC 6356.
Installing such an algorithm above kernel TCP and QUIC would violate the
transport authority boundary.

### 4.3 Identity, locators, and roaming

The authenticated cryptographic connection and its registration define a
carrier instance. A source IP address, source port, destination address,
interface, or route MUST NOT define or replace that identity.

When QUIC reports that the same connection continues after NAT rebinding or
connection migration, MPP MUST preserve the carrier instance, its attachments,
and MPP state. QUIC alone decides whether to retain or reset native
path-dependent state in accordance with RFC 9000 and RFC 9002.

A locator-only migration preserves Product state, attachments, bounded MPP
queues, and the current native-controller activation when QUIC reports that
the same activation remains active. If QUIC installs or restores a different
active `PathData` or controller within the same connection, the activation is
fenced under Section 10.2.1 and only that activation's coherent native state
may be used. A replacement connection inherits neither native evidence, the old
carrier's MPP queue, nor an old exact-output flight. Logical stream-owned
Product ranges remain retained for exact Data ACK and recovery; they can use a
replacement only after the authenticated attachment procedure below.

When a QUIC implementation establishes a new connection rather than migrating
an existing one, MPP MUST create a new carrier instance. A new TCP connection
always creates a new carrier instance. Either may attach to retained session
and stream state only through the authenticated protocol defined below.

A change hidden below an unchanged address tuple is handled by the native
transport's measurements and recovery. MPP MUST NOT manufacture a physical
link identity from the tuple.

An endpoint MAY choose a destination locator from a locally configured set
before carrier establishment. The set and its selection policy are not
serialized by MPP and MUST NOT define `PathId` or carrier-instance identity.
After transport establishment, the resulting TCP or QUIC connection follows
the identity and roaming rules above.

When a configured endpoint contains more than one destination port, each
initial carrier selects a port uniformly with process-local cryptographic
randomness. `port-rotation-interval-s` is an earliest maintenance interval,
not a failure detector, validation deadline, or capacity signal. Its Product
default is `300` seconds and values below `5` seconds are rejected, matching the
established minimum used by deployed QUIC port-hopping practice while avoiding
connection/socket churn. A hop selects a different configured port when one
exists; missed intervals coalesce into one action and never trigger catch-up
bursts.

An established QUIC connection MAY rebind through a fresh host-policy-protected
local socket and another destination port in that same configured set. Every
port in the set MUST reach the same authenticated service at the
already-established server IP. The endpoint MUST retain the QUIC connection,
and it MUST retain the preceding socket until traffic is observed through the
new locator. QUIC retains sole authority over connection migration, path
validation, recovery, and path-dependent transport state; `PathId`, the carrier
instance, its attachments, and all MPP state remain unchanged. This operation
adds no MPP wire field. The port is a locator, not an evidence epoch: MPP MUST
NOT cold-start, copy, or relabel carrier evidence merely because that locator
changed. Configured startup hints remain properties of the logical path, while
the retained connection's live native state remains exclusively under QUIC's
validation and recovery rules. If QUIC instead establishes a replacement
connection, it creates a new carrier instance; only configured hints survive,
and predecessor measurements, queues, flight, ACK ownership, and sample
authority MUST NOT cross into it. Changing a TCP destination port likewise
requires a new TCP connection and therefore a new carrier instance. TCP hopping
follows the bounded pool replacement rules in Section 7.2; the maintenance
interval never authorizes state transfer or aggressive retirement.

### 4.4 Product payload-idle lifetime

An L4 endpoint MAY configure one Product payload-idle lifetime through
`[flow].idle_timeout_s`. The Core Profile default is 300 seconds; zero disables
this lifetime. It applies equally to reliable streams and application-datagram
associations, independently of the selected direct, proxy, or MPP egress.

One or more reliable-stream bytes, or one fresh application datagram including
a zero-length datagram, accepted in either direction refreshes the local
lifetime. TCP FIN, zero-length stream I/O, acknowledgements, MPP or QUIC
control traffic, carrier heartbeats, keep-alives, probes, retransmission, and
recovery MUST NOT refresh it. A half-closed reliable stream MAY continue
carrying payload in its remaining direction; the half-close alone neither
retires nor keeps the stream alive.

Deadline handling MUST linearize accepted payload with retirement. Payload
recorded before the retirement commit refreshes the lifetime; once retirement
commits, a late producer cannot revive that incarnation. Cancellation of an
owner task MUST NOT strand its admission, attachment, route, or cleanup state;
terminal cleanup remains exact and idempotent.

Expiry terminates that exact Product flow and releases its admission,
telemetry, attachment, and datagram-route ownership. On MPP egress the endpoint
uses the ordinary stream reset or datagram close path. Expiry MUST NOT by itself
mark a carrier or session failed, transfer authority, or restart a carrierless
retention epoch. Product payload-idle lifetime, carrier liveness, and
`[session].retention_timeout_s` are independent local clocks and endpoints MUST
NOT assume that peer values or deadlines are equal.

## 5. Session and Carrier Establishment

### 5.1 Transport authentication

Every carrier MUST complete transport protection before MPP data admission:

- A TCP carrier without a shared transport secret MUST complete TLS 1.3 with
  no early data and no negotiated ALPN.
- A TCP carrier with a shared transport secret MUST complete the Noise profile
  in Section 6.1 before sending the MPP admission prelude.
- QUIC MUST complete its TLS handshake, negotiate exactly `h3`, and disable
  0-RTT for MPP carrier requests. A QUIC carrier with a shared transport secret
  MUST first authenticate its Initial packets as specified in Section 6.2.

QUIC and default-profile TCP MUST authenticate the configured TLS server
identity. Shared-secret TCP mutually authenticates possession of the endpoint
transport secret; because this is a group PSK, any holder can impersonate
either transport endpoint. The certificate, private key, client trust policy,
and shared transport secret are independent from every MPP application
credential. An MPP credential MUST NOT derive or replace any of them, and a
shared transport secret MUST NOT be used as an MPP client credential.

The shared-secret profile is selected only by matching out-of-band endpoint
configuration. It has no wire negotiation, downgrade signal, or fallback. A
configured endpoint MUST use that profile exclusively; authentication failure
MUST NOT retry the default profile on the same or a new carrier attempt.

### 5.2 MPP application authentication

All MPP authentication tags use HMAC-SHA256 keyed by the named application
credential. Integers use network byte order. Every tag is the complete
32-byte HMAC output.

In authentication and key-derivation transcripts, `||` means byte
concatenation, a quoted literal contributes its exact ASCII bytes without a
length prefix or terminator, and `empty` is the zero-length byte string.

QUIC carrier admission sends the following MPP frames, in order, on the first
selector-accepted HTTP/3 request stream:

1. `SESSION_HELLO`;
2. `SESSION_AUTH`;
3. `PATH_JOIN`; and
4. sequence-zero `PATH_STATUS`.

TCP carrier admission sends, in order:

1. the fixed TCP admission prelude in Section 6.1;
2. `PATH_JOIN`; and
3. sequence-zero `PATH_STATUS`.

The TCP prelude supplies the session authentication represented by
`SESSION_HELLO` and `SESSION_AUTH` on QUIC. A TCP carrier MUST NOT send those
two frames before `PATH_JOIN`.

The `SESSION_AUTH` transcript is:

```text
"mptunnel session auth v11" ||
session_id:u64 ||
credential_id_length:u8 || credential_id:bytes ||
nonce:16B ||
issued_at_unix_secs:u64
```

The TCP prelude transcript is:

```text
"mptunnel tcp session auth v1" ||
carrier_role:u8 = 1 ||
direction:u8 = 1 ||
transport_binding:32B ||
session_id:u64 ||
credential_id_length:u8 || credential_id:bytes ||
nonce:16B ||
issued_at_unix_secs:u64
```

The common `PATH_JOIN` transcript is:

```text
"mptunnel path join v11" ||
session_id:u64 ||
credential_id_length:u8 || credential_id:bytes ||
path_id:u16 || configured_member_slot:u16 || underlay:u8 ||
nonce:16B ||
issued_at_unix_secs:u64
```

The receiver MUST:

- resolve the canonical credential ID;
- reject an unknown, revoked, expired, or unauthorized credential;
- validate timestamp freshness, session identity, credential identity,
  `PathId`, configured member slot, underlay, nonce, and tag;
- reject replayed authentication and path-join nonces within the configured
  freshness boundary;
- require `PATH_JOIN` identities to equal the carrier-authenticated
  identities; and
- avoid disclosing which unauthenticated check failed.

TCP additionally validates the fixed prelude fields, canonical zero padding,
and transport-bound tag. Credential lookup and policy evaluation occur at
authentication time; per-frame and per-byte processing MUST use the immutable
permit established by that decision.

All carriers attached to one session MUST resolve to the same principal.
Credential rotation MAY use multiple credential IDs for that principal. A
credential ID MUST NOT be reassigned to another principal or key during one
process lifetime.

Replay admission MUST be atomic with replay-state insertion. Live replay state
MUST NOT be evicted merely to accept another authentication. Process restart
is the persistence boundary unless an implementation explicitly provides
durable replay state.

An implementation MAY retain replay authority across a clean runtime
configuration replacement only when the transport secret, TLS identity,
inbound identity, protocol settings, freshness window, and replay-capacity
policy are unchanged. This state is endpoint authority and MUST NOT be selected
or partitioned by source IP. A change to any identity or policy starts a new
boundary.

### 5.3 Readiness and identity fences

After accepting carrier authentication, `PATH_JOIN`, and sequence-zero
`PATH_STATUS`, the receiver sends `SESSION_READY` and its own sequence-zero
`PATH_STATUS`. Product stream or datagram work MUST NOT be admitted until the
initiator has received both readiness frames. Every ready carrier may
participate according to its directional usage; usage remains the receiver
preference in `PATH_STATUS`, not a carrier-admission phase.

Within a session, the wire label is `(underlay, path_id)`. The initiator
selects `path_id`; the receiver treats it as opaque. The same numeric
`path_id` MAY label one TCP carrier and one QUIC carrier.

The stable configured-member identity is
`(session_id, underlay, configured_member_slot)`. The initiator assigns the
slot from its immutable configured carrier-set member index. The same numeric
slot MAY identify one TCP member and one QUIC member. A locator change or
physical carrier replacement for that member MUST retain the slot. Distinct
configured members of the same underlay MUST use distinct slots. The receiver
treats the authenticated slot as an opaque Product ordering-domain identity;
it MUST NOT use it as native carrier-instance authority or infer it from a
listener, address, port, or `PathId`.

The client session allocates `PathId` values across the complete MPP session,
independently for each underlay, not independently per configured endpoint.
It MUST NOT assign a value held by a locally nonterminal carrier of that
underlay. The receiver MUST reject a second current carrier with the same
`(SessionId, underlay, PathId)` without replacing or mutating the first.
Allocation advances through the available wire-label namespace instead of
reusing a configured member's previous label immediately. A reconnect may
reuse a label after the client's old
instance reaches native failure, but the peer may still reject that admission
until it observes the old terminal boundary. Such a rejected connection never
becomes a carrier and transfers no state; at most one replacement attempt is
active for that configured member. Reuse never transfers attachment, authority,
evidence, queue, or flight state.

A QUIC configured member owns at most one establishment attempt or current
physical carrier. An attempt reserves its wire label before resolution and
Native address racing; only the selected address authenticates that label.
The reservation transfers to the ready connection owner. Failed or cancelled
establishment releases it, and a published owner releases it after closing
its exact Native connection. Configured-member identity remains stable across
these attempts. Control, stream proofs, status and diagnostic observations
MUST use the authenticated label of their exact connection, not the configured
member index. A replacement with another label remains subject to the ordinary
receiver admission limits, including any predecessor the receiver still owns.

Local listener policy MUST NOT index local configuration with a peer-supplied
`PathId`. Local policy remains off wire except for the directional
regular/backup preference.

Every carrier-scoped operation MUST be fenced by the carrier instance.
Every stream operation additionally MUST be fenced by its attachment
incarnation. Delayed work from an older carrier or attachment MUST NOT mutate
newer state that reused the same wire labels.

## 6. Carrier Profiles

### 6.1 TCP carrier protection

The default TCP profile uses TLS 1.3, negotiates no ALPN, and accepts no early
data. Both endpoints export exactly 32 bytes from the completed connection
using `EXPORTER-mptunnel-tcp-admission-v1` with no exporter context. An early
exporter MUST NOT be used. This value is the `transport_binding` in Section
5.2.

The optional shared-secret TCP profile uses
`Noise_NNpsk0_25519_AESGCM_SHA256` with the prologue
`mptunnel tcp carrier v1`. The endpoint-wide input MUST be exactly 32 random
bytes. Define:

```text
K(label, context) = HMAC-SHA256(transport_secret, label || context)
```

The Noise PSK is `K("mptunnel tcp noise psk v1", empty)`. The initiator
handshake payload is:

```text
0       transport-profile version   u8; 1
1..9    issued_at_unix_secs          u64
9..25   nonce                        16 random bytes
25..end padding                      8 through 63 random bytes
```

The responder handshake payload contains only 8 through 63 random padding
bytes. Padding length is selected uniformly. MPP identities, credentials, and
frames MUST NOT appear in either Noise handshake payload.

Each Noise handshake message is carried as its 32-byte ephemeral key, followed
by a masked 16-bit network-order remaining length, followed by the remainder
of that Noise message. For direction label `L`, the length mask is the first
16 bits of:

```text
HMAC-SHA256(K(L, empty), L || ephemeral_key)
```

The first two digest octets are interpreted as one network-order `u16`. The
encoded length is the network-order `remaining_length XOR mask`; the receiver
applies the same XOR before validating and reading the remainder.

`L` is `mptunnel noise client handshake length v1` for the initiator flight
and `mptunnel noise server handshake length v1` for the responder flight. The
complete initiator Noise message length MUST be 81 through 136 bytes; the
complete responder Noise message length MUST be 56 through 111 bytes.

The responder MUST authenticate the complete initiator Noise message, validate
its version and issue time against the configured authentication freshness
window, and atomically admit its nonce to a bounded endpoint-local replay cache
before writing any bytes. Every failure before the responder flight—including
an incomplete header or body, invalid decoded length, malformed, stale, future,
duplicate, or capacity-exceeding input—MUST send no bytes. Once such a failure
is final, it MUST release authentication-work capacity immediately. A separate
endpoint-local silent-rejection budget, equal to the configured pending-
authentication capacity in this profile, retains only the rejected socket
until the original absolute authentication deadline. While that budget is
available, failures remain externally indistinguishable until the deadline. If
it is exhausted, the implementation MUST shed the rejected socket immediately,
without a response and without delaying valid authentication. A valid flight
proceeds immediately and never waits for silent-rejection capacity. Parsing,
storage, authentication work, and retained rejected sockets all remain bounded;
neither budget is selected or partitioned by source IP.
Failure of local clock or replay authority is an endpoint fault, not a peer
rejection, and MUST remain operator-visible and fatal to that admission.

Replay state is shared by every carrier created from that endpoint
configuration. It MAY survive a clean generation replacement under the exact
identity and policy conditions in Section 5.2. Process restart or an
independent process creates a new replay boundary unless the host supplies
shared durable replay state. Reusing one transport secret across independent
MPP inbounds therefore also creates independent replay boundaries and is NOT
RECOMMENDED.

Let `h` be the completed Noise handshake hash. The Noise profile's
`transport_binding` is:

```text
K("mptunnel noise admission binding v1", h)
```

Noise application data is a sequence of records. Each record carries a masked
16-bit ciphertext length followed by AES-GCM ciphertext and tag. Directional
length keys are `K("mptunnel noise client record length v1", h)` and
`K("mptunnel noise server record length v1", h)`. For record nonce `n`, the
mask is the first 16 bits of:

```text
HMAC-SHA256(direction_length_key,
            "mptunnel noise record header v1" || n:u64)
```

The first two digest octets are again interpreted as one network-order `u16`.
The encoded record field is the network-order
`ciphertext_length XOR mask`; the receiver applies the same XOR before length
validation.

Plaintext is split into records of at most 65519 bytes. Empty records are
invalid; ciphertext length is 17 through 65535 bytes. Nonces begin at zero and
increase without reset. Before processing each nonzero nonce divisible by
`2^20`, the sender rekeys its outgoing Noise cipher and the receiver rekeys its
corresponding incoming cipher. An incomplete write or read makes that
direction terminal.

After either carrier-protection handshake, the initiator sends exactly one
131-byte admission prelude before any MPP frame:

```text
0        carrier_role              u8; client = 1
1        direction                 u8; client-to-server = 1
2        credential_id_length      u8; 1 through 64
3..67    credential_id_slot        64B
67..75   session_id                u64
75..91   nonce                     16B
91..99   issued_at_unix_secs       u64
99..131  auth_tag                  32B
```

The first `credential_id_length` bytes of `credential_id_slot` contain the
canonical credential ID. Every remaining byte in the slot MUST be zero.

The prelude is carrier-admission data, not an MPP frame, and does not begin
with `MPTF`. It is followed immediately by `PATH_JOIN` and sequence-zero
`PATH_STATUS`. Carrier record boundaries and write batching do not change this
ordering.

The listener reads one complete prelude before interpreting its fields. An
incomplete or rejected prelude, carrier-protection failure, admission timeout,
or read failure MUST close without application response bytes or an
MPP-specific close reason.
After successful authentication, ordinary MPP protocol errors follow
Section 13.

One TCP carrier instance multiplexes path control, stream attachments, and
datagram-flow attachments. `PING` and `PONG` may provide MPP-level heartbeat.
Either TCP endpoint may initiate a heartbeat independently. The configured
interval `I` bounds both receive-idle delay and periodic peer-timing discovery.
At connection start and after each completed heartbeat, the endpoint selects a
fresh cryptographically random delay uniformly from `[0.8I, I]`. Authenticated
frames on that exact carrier defer receive-idle expiry while no challenge is
outstanding, but MUST NOT defer the timing observation indefinitely. Local writes
and activity on sibling carriers do not renew receive-idle liveness. The server,
which has no measured readiness round trip, schedules its first challenge at
carrier publication; the client seeds timing from authenticated readiness.

Each endpoint owns at most one outstanding challenge on each carrier. When a
due probe is claimed for the serialized writer, its nonce, send-attempt time and
absolute deadline become fixed. An idle probe retains its idle-due-plus-timeout
bound, including delayed writer service. A timing probe on an otherwise active
carrier starts its budget at the send attempt, clipped by an earlier idle
bound. Neither periodic discovery nor a late wake invents an earlier liveness
failure. Deadline enforcement remains active while writes are blocked. A due
probe takes precedence at writer arbitration. Other authenticated traffic cannot
extend an outstanding challenge. Missed timing opportunities coalesce into one
probe, never a catch-up burst. Subject to runtime scheduling, receive inactivity
remains bounded by `I` plus the configured heartbeat timeout.

An unanswered initial TCP opening can outlive its predicted admission
interval because of either peer delay or destination work. The reference
client retiring such a pending opening on cancellation or expiry asks
for a fresh peer exchange on that carrier. It sends at most one ordinary
path challenge after the ordered detachments in that batch, only with
no earlier proof outstanding and the heartbeat owner still idle. Neither
the cancellation nor the time awaiting a grant supplies an RTT. The
correlated proof has the usual timing scope. It cannot grant membership,
delivery credit or capacity to the retired stream or change the heartbeat
deadline. A stale cancellation cannot initiate this work.

A receiver of `PING(nonce)` returns exactly `PONG(nonce)` in the opposite
direction on the same bidirectional reliable carrier operation; a PONG grants
no Product, flow-control, delivery, or rate evidence. Its correlated elapsed
time from the send attempt is peer timing, not native RTT or target latency. Only a matching PONG
authenticated and applied to that exact carrier's liveness owner before its
deadline completes the challenge. The authenticated reader applies this receipt
synchronously before actor queueing. Receipt, accepted drain, and expiry share
one serialized decision boundary; time is sampled at that boundary, and an
already terminal expiry cannot be reversed by an earlier reader timestamp.
Completion is independent of subsequent actor queue service and remains valid
even before the sender observes its local flush completion. Simultaneous
challenges in opposite directions are independent.
An unsolicited or mismatched TCP heartbeat PONG is a carrier protocol violation.
An expired attempt terminally fails that exact carrier: a local send-progress
timeout is distinguished from a reply timeout, and neither proves packet loss.
A possibly partial encrypted write MUST NOT be resumed on a timed-out carrier.

An accepted graceful drain stops new heartbeat challenges and takes precedence
through the existing drain lifecycle and deadline. Local planned drain acceptance
MUST reach this owner synchronously with the carrier lifecycle transition, even
if the carrier actor is blocked; waiting for actor dispatch is insufficient. A reply to its canceled
outstanding challenge may be consumed without delaying `PATH_CLOSE`; unrelated
PONG nonces remain invalid. On heartbeat failure, exact-carrier retirement
withdraws its placement eligibility and current inventory before waiting for
ordered stream cleanup. Logical stream retention and recovery through surviving
carriers remain unchanged. A QUIC request operation may
instead use one PING/PONG exchange as a bounded operation-local reachability
probe. Its local deadline, mismatch, or timeout fails only that probe unless
native QUIC independently declares the connection terminal.

`PATH_DRAIN` and `PATH_CLOSE` are valid only on TCP carriers. The TCP carrier
client alone sends `PATH_DRAIN`; the TCP carrier server sends `PATH_CLOSE` only
as the response that completes that drain. Their `path_id` MUST match the TCP
carrier carrying the frame. A frame sent in the opposite direction, or a
`PATH_CLOSE` without a matching `PATH_DRAIN`, is a carrier protocol violation.
After drain begins, both endpoints MUST make that carrier ineligible for new
attachments and original placement while retaining receive, Data ACK,
recovery, and ordered-control processing.

When aggregate carrier retirement withdraws attachments from multiple Product
streams, each stream's ordered detach MUST be published independently and
concurrently to that stream's bounded actor queue. Earlier events in one stream
remain FIFO-before its detach, but a full or dormant stream queue MUST NOT
withhold detach publication to another stream. Aggregate carrier retirement
completes only after every stream actor has applied its exact detach.

The server sends `PATH_CLOSE` only after every earlier frame from the client
has been applied and the exact carrier has no attachment, datagram binding,
queued or retained frame, original or reinjected Product flight, pending Data
ACK, path proof, or capacity work. All server frames that complete preceding
carrier-owned protocol work MUST precede `PATH_CLOSE` in the TCP byte stream.
The client treats receipt of
`PATH_CLOSE`, not its own write completion or local emptiness, as the aggregate
retirement acknowledgment. It removes the carrier only after applying every
preceding server frame and reaching the same local zero-work condition.
Native failure before that boundary uses ordinary retained-state recovery.

The client starts a local absolute graceful-retirement ceiling when it closes
new carrier admission and begins local drain; the server starts its own when
it receives `PATH_DRAIN`. For the server, receipt is the authenticated frame
decode boundary, before delivery through any bounded actor queue: writer,
routing, or queue backpressure MUST NOT defer closure of new Product admission
or the start of this ceiling. Each uses the configured
`[session].retention_timeout_s`, never restarts or extends it, and does not
assume that the peer's deadline is equal or synchronized. Expiry closes that
exact native TCP carrier and enters ordinary exact-failure recovery; it does
not synthesize `PATH_CLOSE`.

The same configured duration is the Product resource-lifetime ceiling for
carrierless stream retention and graceful carrier retirement. These are
independent absolute lifetimes; progress in one never restarts another. The
duration is not carrier health, delivery, Product service, or pool-sizing
evidence.

`PATH_CAPACITY_DATA`, `PATH_CAPACITY_FINISH`, and
`PATH_CAPACITY_RECEIPT` are valid only on TCP carriers.

### 6.2 QUIC over HTTP/3

Without a shared transport secret, QUIC Initial keys follow RFC 9001. With a
shared transport secret, define:

```text
private_initial_secret =
  HMAC-SHA256(transport_secret,
              "mptunnel quic private initial key v1")
private_initial_input =
  "mptunnel quic private initial v1" ||
  private_initial_secret || destination_connection_id
```

The RFC 9001 version-specific Initial key schedule MUST use
`private_initial_input` in place of the public destination-connection-ID input.
This changes only Initial packet protection. QUIC version, long-header shape,
connection IDs, minimum datagram size, the later TLS handshake, and every
subsequent QUIC key space remain transport-owned and otherwise unchanged.

Before authenticating a private Initial, a server MUST NOT emit Version
Negotiation, Initial close, Retry, stateless reset, TLS certificate flight, or
other response bytes. A public RFC 9001 or wrong-secret Initial is silently
dropped. After successful private Initial authentication, ordinary QUIC
validation and error behavior apply.

QUIC MUST negotiate the standard `h3` ALPN. Each MPP control, stream, or flow
channel uses an ordinary full-duplex HTTP/3 request stream whose encrypted
request field section contains:

```text
:method = POST
:scheme = https
:authority = configured TLS server identity
:path = /
content-type = application/octet-stream
mpp-datagram = ?1
authorization = Bearer <64 lowercase hexadecimal digits>
```

`:authority` MUST equal the TLS server identity sent as SNI. Because TLS omits
SNI for an IP-address identity, this carrier profile requires a DNS TLS server
identity; the network endpoint MAY remain a literal IP address. The path is
exactly `/` with no query.

The encrypted `mpp-datagram: ?1` field opts the request into the MPP use of
HTTP Datagrams. It is not an ALPN, HTTP/3 setting, registered upgrade token,
or pre-authentication cleartext marker. MPP does not use Extended CONNECT,
CONNECT-UDP, WebTransport, Capsule Protocol, the `:protocol` pseudo-header, or
`capsule-protocol`.

The candidate selector is:

```text
HMAC-SHA256(
  credential_secret,
  "mptunnel quic candidate selector v1" ||
  credential_id_length:u64 ||
  credential_id:bytes
)
```

`credential_id_length` uses network byte order. The output is exactly 64
lowercase hexadecimal digits following the exact `Bearer ` prefix. A request
MUST contain exactly one selector. The server MUST reject a missing,
duplicate, malformed, noncanonical, expired, revoked, or unmatched selector
before exposing request DATA to the MPP parser. Comparison MUST be
constant-time across the bounded active credential set.

The first accepted selector is bound to the QUIC connection. Later requests
on that connection MUST use the same selector. The selector proves candidate
credential knowledge only; it is not channel binding, freshness proof,
session authorization, path authorization, or replay admission. All Section
5 authentication remains mandatory.

The first accepted request is the carrier control stream after it completes
the Section 5 admission flight. Later accepted request streams carry reliable
stream attachments, datagram flows, or a bounded one-shot `PING`/`PONG` path
proof and do not repeat connection admission. The first MPP frame, together
with the authenticated physical carrier binding, unambiguously selects that
operation.

For a reliable Product attachment, ordinary/control work and repeated-range
repair use two request streams on the same authenticated QUIC connection.
The client allocates the pair before publishing `OPEN_STREAM`; native pair
allocation MUST avoid partial-pair deadlock between concurrent openers. Pair
allocation remains subject to existing native stream credit and Product-open
cancellation. No additional peer round trip is required when stream credit is
available. After ordinary attachment acceptance, the companion starts with
`OPEN_STREAM_REPAIR(stream_id, parent_request_id)`. The parent ID names the
exact earlier client-initiated bidirectional native request on this connection.

Only an accepted live parent can publish a companion binding, before its
acceptance response becomes visible. A parent accepts at most one companion.
A child cannot create a target, enroll a return-plan output or revive a retired
attachment. Unknown, mismatched, duplicate or retired parent references fail
only that request. Bindings have parent lifetime, not a separately renewable
timer. They are removed on claim or parent cancellation. The companion remains
part of the same physical/configured-slot copy authority and native controller.

Only repeated `STREAM_DATA` and non-delivering `STREAM_REQUALIFY_DATA` use the
companion after its opening frame. Both directions retain ordinary Product
validation, credit and exact-copy rules. Data ACK, FIN, RESET, return-plan and
flow-credit owners are unchanged. Existing bounded repair work is transferred
to this writer without another Product queue capacity or copy slot. Ordinary
data never enters its native FIFO. The repair opener uses Control. Each
following payload uses its admitted traffic class as specified in
Section 10.4. The companion reserves no additional connection flow,
send or congestion credit.
The parent MUST poll companion service independently of a pending ordinary
write. Parent termination cancels both stream tasks and reconciles charges;
premature companion failure retires only this attachment, not the connection,
session or siblings. A graceful companion receive EOF is not such a failure:
it closes only that receive half, leaving its send half and the ordinary
stream's independently ordered terminal exchange alive until parent retirement.
Reset, truncated framing, rejected HTTP response and invalid companion frames
remain errors; they MUST NOT be reclassified as graceful EOF. A Product or
ordinary receive half-close likewise does not terminate a still-required send
direction. Stream-count defaults and logical-to-native
admission geometry account for two requests per attachment plus carrier
control; an explicit native stream ceiling remains authoritative.

The server MUST NOT send a successful response before application
authentication, `PATH_JOIN`, replay admission, and sequence-zero
`PATH_STATUS` succeed. It then sends a 2xx response before response DATA
containing `SESSION_READY` and its sequence-zero `PATH_STATUS`. That 2xx
response also accepts the request's MPP HTTP Datagram extension semantics.

A nonmatching request, rejected selector, or failed MPP authentication receives
the same marker-free `404 Not Found` response as an unknown resource. It MUST
NOT receive an MPP-specific status, response field, body, or close reason.
Failures before an HTTP/3 request exists use ordinary TLS, QUIC, or HTTP/3
behavior after private-Initial authentication when that profile is configured.

MPP frames carried in HTTP/3 DATA are each prefixed by their encoded length as
an unsigned 32-bit network-order integer. HTTP/3 DATA boundaries are
independent of MPP record boundaries. A receiver MUST enforce its frame limit
before buffering a declared record.

QUIC native liveness and connection retirement remain transport-owned. The
QUIC client alone enables native keep-alive. Its configured interval has the
same maximum-delay and `[0.8I, I]` renewal semantics as the TCP heartbeat; an
authenticated packet or send defers the current delay, a fired keep-alive draws
the next delay, and a late wake emits no catch-up sequence. The server relies on
the client's PING and its transport ACK to keep both idle timers live.

The carrier control request is a long-lived peer-diagnostics operation; its
lifetime is not itself the physical carrier lifetime. A clean receive FIN
exactly at an MPP-frame boundary ends only that carrier's peer-diagnostics
exchange. The receiver MUST preserve the QUIC connection, exact carrier
registration, session, sibling request streams, and Product streams or datagram
associations. Local withdrawal of the peer-diagnostics owner has the same
diagnostics-only scope.

EOF inside a record-length prefix or frame is truncation. A reset or stop,
HTTP/3 stream error, malformed or unexpected control frame, or any other
nonclean terminal failure of the control request is terminal to that exact
QUIC carrier: the endpoint closes and retires the connection while retaining
session and Product state under ordinary carrier recovery. An operation-local
EOF, reset, refusal, finish, or cancellation on any later HTTP/3 request stream
remains terminal only to that operation and MUST NOT retire the physical QUIC
carrier. Only authenticated `SESSION_CLOSE` has session scope.
`PING` and `PONG` on a QUIC request stream may prove MPP response-direction
reachability, but they do not govern QUIC connection liveness or retirement.
`PATH_DRAIN`, `PATH_CLOSE`, and all `PATH_CAPACITY_*` frames are invalid on a
QUIC carrier.

### 6.3 HTTP Datagrams

Both peers MUST have sent and received `SETTINGS_H3_DATAGRAM = 1` before
sending an MPP HTTP Datagram. The associated request stream's send side MUST
remain open while datagrams are sent.

Each datagram begins with the RFC 9297 Quarter Stream ID of its associated
client-initiated request stream, encoded as a QUIC variable-length integer.
The remaining payload is:

```text
0       extension version       u8; 1
1..9    flow_id                 u64
9..17   datagram_id             u64
17..21  remaining_ttl_ms        u32; nonzero
21..23  fragment_index          u16; zero based
23..25  fragment_count          u16; 1 through 64
25..29  total_payload_length    u32
29..    fragment payload
```

Multibyte envelope fields use network byte order. The envelope is 29 bytes per
fragment. Including the Quarter Stream ID, application overhead is normally
30 bytes and at most 37 bytes; QUIC, UDP, and IP overhead are additional.

The sender fragments against the current maximum QUIC datagram size and MUST
reject a payload requiring more than 64 fragments. A zero-length UDP datagram
uses one empty fragment with index zero and total length zero.

`OPEN_DGRAM_FLOW` MUST be submitted on reliable DATA before native datagrams
for that flow. Because native datagrams can overtake HEADERS or DATA, a
receiver MAY buffer the first flight for no longer than the smaller of its
remaining TTL and the handoff interval in Section 15.3. The buffer MUST be
bounded by routes, packets, bytes, flow IDs, and reassemblies. Fragment expiry
starts at original packet receipt and releases every resource charge.

Incomplete version-1 and version-2 messages share connection-owned count and
byte custody, keyed by the exact request-stream registration generation and
message kind as well as flow/tunnel and message identity. Under count or byte
pressure the receiver MAY discard the oldest incomplete message to admit valid
new work. Age is the original retained fragment's local receipt time, not its
numeric identity. Complete single-fragment messages do not consume incomplete
message credit; queued packets and completed payloads retain their byte charges
until their actual owner releases them. Invalid geometry or a destination
already known to be unavailable MUST NOT evict unrelated incomplete work.

Pressure eviction produces no completed payload or positive Product receipt.
It may discard a nearly complete message and does not guarantee fairness among
flows. A retained assembly's deadline MUST NOT move later. As with expiry,
completion and a conflicting shape, eviction ends that assembly's retained
identity history; permanent replay protection remains outside this native
fragment layer. Route retirement MUST prevent an old receiver from recreating
custody or removing a replacement generation's work.

A malformed Quarter Stream ID is handled as required by RFC 9297. Datagrams
received after the associated request stream is closed are silently dropped.
Datagrams for an unknown request association MAY be dropped or briefly
buffered within the preceding bound.

Closing a flow releases its live-flow charge. A flow ID already used on one
request stream MUST NOT reopen on that request stream; later monotonically
allocated IDs remain valid for its lifetime.

### 6.4 Native IP Packets

An admitted IP tunnel uses the same RFC 9297 request-stream association and
negotiation requirements as Section 6.3. The payload following the Quarter
Stream ID is:

```text
0       extension version       u8; 2
1..9    tunnel_id               u64
9..17   packet_id               u64
17..19  fragment_index          u16; zero based
19..21  fragment_count          u16; 1 through 64
21..25  total_payload_length    u32; nonzero
25..    fragment payload
```

Multibyte fields use network byte order. Version 2 is distinct from the
version-1 application-datagram envelope; an implementation MUST NOT reinterpret
either envelope as the other. The sender fragments against the current maximum
QUIC datagram size and MUST reject a packet requiring more than 64 fragments.

`OPEN_IP_TUNNEL` and `IP_TUNNEL_READY` MUST complete their reliable transitions
before either direction sends `IP_PACKET` on that request association. Because
a QUIC Datagram may overtake reliable DATA already submitted by its sender, a
receiver MAY retain a complete or partial version-2 packet until the matching
ready transition for no longer than:

```text
clamp(2 * current QUIC RTT, 25 ms, 250 ms)
```

That receiver-owned interval starts when the first fragment is received. It
also bounds incomplete reassembly. Route, packet, byte, association, fragment,
and reassembly counts remain bounded, and expiry releases every resource
charge. A packet for a closed or different tunnel association is silently
dropped. Native IP delivery adds no MPP acknowledgment, retransmission,
ordering, or flow control.

## 7. Carrier Lifecycle and Directional Usage

### 7.1 Carrier lifecycle

Carrier establishment, readiness, drain, close, native transport failure, and
local policy changes are distinct events. Local states such as active,
suspect, draining, failed, disabled, and cooldown are not peer scheduling
values.

Runtime-disable is client-local group admission control with a carrier-wide
wire consequence. It suspends pool reconciliation, forbids new establishment,
makes every group carrier locally ineligible for new original placement, and
requests ordered retirement of every exact carrier in the group. Ordered
`PATH_DRAIN` makes the peer stop new placement in its direction as well,
preserves delivery and recovery ownership for bounded existing flight, and
ends at the exact `PATH_CLOSE` boundary. Disable therefore does not pretend
that client-local policy can silently keep the carrier usable.

Re-enabling creates a new establishment-policy generation and reconciles fresh
bounded-pool carrier instances. It does not cancel or reuse a drain
already begun, and no attachment, authority, queue, flight, or evidence
transfers from a disabled instance. An in-progress pre-readiness connection
from an older policy generation cannot publish afterward.

Removing a TCP carrier group makes the client retire each exact carrier through
the ordered `PATH_DRAIN`/`PATH_CLOSE` procedure. Re-adding it creates new group
and policy generations and does not cancel a drain already begun.
Disable, removal, and re-add use the client-local group identity and MUST NOT
use a source address, locator, interface, `PathId`, or peer `PATH_STATUS` as
group identity.

A maximum change MUST NOT retroactively reclassify a live carrier. Decreasing
the maximum below occupied physical reservations remains unapplied until
ordered retirement makes the target reachable. No live carrier is hidden or
force-closed merely to make configuration state appear applied.

Product FIN, detach, reset, or `DGRAM_CLOSE` retires only the corresponding
product state. It does not implicitly retire a carrier.

Every endpoint-local carrier-instance identity comes from one checked,
non-reusing finite sequence. Exhaustion is an absorbing process state: already
published carriers remain authoritative, but no missing-slot, pool-growth,
replacement, or reconnect transition may start another physical establishment
attempt. Maintenance eligibility and deadlines MUST report no such work after
exhaustion. Contenders that observed the final available value concurrently
may finish bounded establishment work, but exactly one can consume that value;
every loser fails before publication and MUST NOT rearm reconciliation. Identity
exhaustion is not endpoint, authentication, congestion, or path-health evidence
and MUST NOT poison those states or enter a retry loop.

While its session and local configuration remain enabled, every configured
QUIC path owns one durable physical-carrier slot. Exact native connection close
MUST atomically fence the closed carrier instance, remove that exact slot
owner, release its authenticated and diagnostic registrations, and publish a
durable reconciliation wake. A delayed close or cleanup for instance `N` MUST
NOT alter a published instance `N+1`. Missing-slot reconciliation is carrier
lifecycle work: it MUST NOT depend on optional path measurement, active-Product
flow count, application retry, or the periodic measurement interval.

Only one unpublished QUIC successor attempt may own a slot generation at a
time. Failure, deadline cancellation, or supersession cannot publish that
candidate, but MUST leave the vacancy durably reconcilable. A later attempt is
bounded by the path-derived complete establishment-transaction clock retained
from the exact prior owner, or by the ordinary startup timing model before a
first owner exists; it does not shorten QUIC idle timeout, keep-alive, loss
recovery, or congestion control. Successful reconciliation publishes a fresh
carrier-instance identity and fresh evidence. An ordinary post-control HTTP/3
operation's reset, finish, refusal, or cancellation does not vacate the live
physical slot and does not wake carrier replacement. Section 6.2 separately
defines a nonclean carrier-control failure as exact-carrier terminal.

On TCP, the carrier client requests graceful retirement with
`PATH_DRAIN(path_id)` and the carrier server completes it with
`PATH_CLOSE(path_id, reason)`. The server MUST NOT initiate `PATH_DRAIN`, and
the client MUST NOT initiate `PATH_CLOSE`. On QUIC, native connection lifecycle
performs carrier retirement.

Sending or accepting `SESSION_CLOSE` retires the complete MPP session
identified by the carrying carrier. It MUST NOT be used for ordinary carrier
drain, replacement, or failure.

### 7.2 Bounded TCP carrier pools

A client configures a TCP carrier group with the explicit `max-tcp-carriers=MAX`
parameter. When `max-tcp-carriers` is omitted, the Product default depends only
on configured outbound topology:

- When an MPP outbound contains one regular (non-`backup`, non-`control-only`)
  configured TCP endpoint, that lone regular TCP endpoint defaults to `3`
  carriers so the bounded pool can overcome per-flow policing or independent
  native TCP loss history.
- When an MPP outbound contains multiple regular configured TCP endpoints, or
  when a TCP endpoint is explicitly configured as `backup` or `control-only`,
  an omitted `max-tcp-carriers` defaults to `1` carrier.

The maximum is the healthy pool target and the hard bound on current member
ordinals owned by the group. Outside one planned replacement transaction, at
most `MAX` physical carriers may be establishing, ready, or draining. During
one planned replacement transaction, the sole group-scoped transient
successor permits at most `MAX + 1` physical carriers; it does not increase
the schedulable member target. While the group and session are enabled, one
client session owner reconciles durable member ordinals `0` through `MAX - 1`
toward that target.
Missing members MAY establish concurrently. Every connection performs a fresh
Section 6.1 handshake (TLS or Noise), TCP admission prelude, `PATH_JOIN`, sequence-zero
`PATH_STATUS`, and readiness exchange. No performance comparison or
directional promotion transaction is required before readiness.

Usage follows configured endpoint policy verbatim, never a measured-throughput
threshold or an implicit multi-endpoint mutation. Every ready member of a TCP
carrier group retains its configured endpoint's usage (`AVAILABLE` for regular
endpoints, `BACKUP` for endpoints explicitly configured with `backup=true`).
Explicit `max-tcp-carriers=MAX` on multiple TCP endpoints therefore exposes all
requested carriers in their configured tier without silently demoting siblings
to `BACKUP`. On equal scheduling evidence during startup, local tie-breaking
still visits member ordinal zero of every configured endpoint before higher
sibling ordinals so distinct endpoints are exercised first without inferring a
source address, interface, or physical bottleneck.

One physical carrier consumes one group reservation and one session-unique TCP
`PathId` from connection initiation. Pre-readiness connection,
authentication, or policy-generation failure releases both. After readiness,
only the exact ordered `PATH_CLOSE` or exact native failure releases them.
The configured maximum bounds current carrier members. Planned maintenance may
add exactly one transient successor reservation per group; it is not a fourth
schedulable member of a three-member group and a second member cannot create a
second overlap. The endpoint's ordinary session path limit still counts that
successor, and the receiver MUST NOT relax its authenticated per-session or
global carrier admission limits for a claimed replacement.

A member ordinal names durable configured pool capacity, not a physical
connection. It normally owns one current exact carrier instance. A planned
replacement may temporarily own an authenticated successor and a retiring
predecessor under that sole group-scoped transient reservation. The client
publishes the fresh `PathId` and carrier instance only if the predecessor is
still current, then fences the predecessor from new placement and begins its
ordered drain. Product work committed before that atomic publication remains
fenced to the predecessor and follows ordinary detachment, recovery, and
reattachment; later work observes only the successor. No attachment, queue,
flight, native transport evidence, or scheduling state transfers between the
two instances.

Immutable configured startup RTT, jitter, and rate hints remain properties of
the logical member. The successor's own authenticated readiness exchange MAY
replace the configured RTT in its connection-local startup hint. Live
predecessor measurements, sample authority, and native TCP state MUST NOT be
carried into the successor.

Exact native failure removes only the failed instance and immediately wakes
pool reconciliation. Restoration never waits for a throughput observation,
source-address change, interface event, or application retry. The first
attempt is immediate. Its launch anchors the next regular opportunity one
configured probe interval later. The reference profile inserts early retries
at doubling spacings starting at 500 ms, provided each still leaves room
for the regular opportunity. Minimum spacing is the lesser of 500 ms and
the configured interval. Thus a 10 s interval targets elapsed times 0, 0.5,
1.5, 3.5, 7.5, 10, 20 s and so on. The first early retry fits within the
initial one-second TCP retransmission interval on immediate refusal.

Early wake times use the preceding scheduled deadline. A late launch respects
the actual spacing floor even if it leaves too little room
before the regular opportunity. A launch after the first interval starts
regular spacing immediately. Missed attempts never accumulate. Readiness
observed through the next eligible launch resets the sequence. A shorter
ready lifetime retains its backoff. A new endpoint policy generation starts
a fresh clock. These are earliest launch times. Establishment, authentication
and application recovery take additional time.

An outstanding physical establishment or planned port rotation MUST leave
other eligible member and QUIC owner vacancies independently serviceable.
Each attempt retains its own establishment deadline and reservation.
Operation-local stream failure, cancellation, or timeout never owns pool
capacity and never classifies another member as failed.

Every ready member independently owns health, transport measurements, queues,
attachments, native congestion control, and failure scope. The scheduler
ranks exact carriers within the regular or backup eligible set selected by
Section 7.3 and may leave a redundant member idle. Pool membership never
forces payload duplication and introduces no group-specific pacing or
congestion controller.

Core Profile 9 does not define a cross-group configured-order coordinate for
otherwise equal evidence. The current placement owner retains its existing
deterministic tie and retention behavior. A future sustained allocator may
define a stable configured coordinate, but that coordinate would be neither
link identity, capacity evidence, a traffic share, nor common-bottleneck
inference.

Because only `max-tcp-carriers=MAX` is effective, one endpoint configured with
`max-tcp-carriers=3` exposes three ready carriers in its configured tier. Three
separately configured regular TCP endpoints with omitted `max-tcp-carriers`
default to `1` carrier each (three total ready primaries, matching their
configured usage), whereas explicit `max-tcp-carriers=3` on each endpoint
exposes all three carriers per endpoint in that endpoint's configured tier
without silently demoting siblings to `BACKUP`. A pooled group shares endpoint
enablement, credentials, and locator rotation; explicit endpoints remain
independent control domains.

Planned maintenance selects the earliest-due healthy member and rotates at most
one member per group at a time. A successful replacement receives a fresh
deadline, so no ordinal is systematically retained. Replacement authenticates
the sole transient successor before publishing it and before draining the
predecessor. A failed or stale successor is discarded, leaves the predecessor
authoritative, releases the transient reservation, and defers another planned
attempt by the complete maintenance interval. Failure handling remains
immediate and is not delayed by planned retirement.

A maximum change MUST preserve exact live-instance identity. Increasing it
creates fresh member ordinals. Decreasing it drains surplus members in
descending ordinal order. A change that cannot yet fit the physical envelope
remains unapplied until ordered retirement reaches the requested maximum.

Idle ready members are event-driven and retain only their bounded socket,
actor, transport protection, heartbeat, and path state. An implementation MUST NOT create an
unbounded number of carriers or use a fixed Mbps, percentage, source address,
interface identity, or laboratory threshold to size the pool.

### 7.3 Directional usage

`PATH_STATUS` contains:

```text
path_id   : u16
sequence  : u64
usage     : AVAILABLE(0) | BACKUP(1)
```

The receiver advertises how the peer should use the carrier for data sent
toward that receiver. The two directions are independent.

The sequence space belongs to one carrier instance and begins at zero. After
admission, an endpoint accepts only a sequence strictly greater than the last
accepted value for that instance. A stale or duplicate value MUST NOT change
scheduling state. A new authenticated carrier instance starts a new sequence
space.

For ordinary data, an endpoint MUST:

1. remove locally ineligible carriers;
2. partition eligible carriers into regular (`AVAILABLE`) before backup usage;
3. within each usage class, partition locally non-expensive before locally
   `expensive` carriers;
4. rank carriers within one structural tier from current evidence and demand;
   and
5. advance to the next declared tier only when the preceding tier has no
   eligible candidate or every exact commit attempted there fails.

Backup preference MUST NOT be represented as an arbitrary additive timing
penalty. Local policy MAY further reserve a carrier as backup. `expensive` is
likewise a categorical endpoint-local operator preference, not a duration: an
expensive carrier remains a fallback after every cheaper action in the same
freshness and usage class fails exact commit.

Each admission pass therefore orders regular normal-cost, regular
expensive, backup normal-cost and backup expensive service. Within a pass
the normal feasibility rules still apply. An output with no published
Product credit contributes no source window. A lower tier's window cannot
enlarge the selected tier. An already established packet flowlet retains
its own affinity until the usual boundary.

Reliable source admission adds freshness outside this generic hierarchy:
nonstale precedes stale, then usage and cost apply within each freshness class.
Thus a nonstale backup precedes a stale regular carrier. This refinement is
explicit Product policy, not a numeric penalty or an inference that backup is
faster.

Usage, local health, authentication, liveness, proof, congestion state, and
demand are independent facts.

## 8. Reliable Streams

The one-byte startup candidate count limits the initial return plan to
255 slots. A larger elected tier retains currently usable members first,
then follows the existing path ranking with configured order on ties.
Excluded slots retain ordinary attachment and recovery eligibility.

### 8.1 Open and attachment

`OPEN_STREAM(stream_id, target, demand, return_plan)` has no permanent carrier
role. Only a `CREATE` open may create absent stream state. The requester
uses `CREATE` for initial attempts. Admission at zero credit leaves
the logical open pending. The grant check below can authorize
a noncreating `STARTUP` enrollment during that wait. After positive
credit wins the logical open, the requester MUST use `STARTUP`
for further frozen-round enrollment
or `ORDINARY` for other attachments, never `CREATE`. A later open with the same
`StreamId` adds an attachment only when the target and initial demand hint
exactly match the original values and its return-plan fields are valid for the
retained one-shot response-startup transaction.

Before any `CREATE`, the requester selects a single return tier. In the
reference profile a regular carrier eligible to commit a new attachment
precedes every backup. A configured slot awaiting setup is distinct from a
carrier that can commit. When both tiers exist and neither can yet serve,
the requester observes physical setup outcomes under the original logical
deadline. An administrative path change on either transport also wakes any
pending tier choice. If no carrier remains in setup, ordinary acquisition
or failure applies.

An authenticated carrier under a temporary failure cooldown may become
eligible on the same instance. A pending tier choice observes both an
earlier liveness recovery and expiry of the cooldown. The ordinary load
reservation revalidates the instance. Time alone cannot restore a disabled,
draining or terminated carrier.

An authenticated backup can serve when the regular tier is unavailable.
If the backup completes setup first and a regular is still starting, the
reference profile gives the parallel regular attempts one opportunity to
finish transport establishment and authenticated join. At first contention
freeze the maximum of their existing alternative setup allowances less one
carrier-admission PTO each, measured from entry to tier selection. A regular
becoming ready or all regular setups failing ends this preference immediately.
Rechecks cannot renew it. Expiry permits a live backup without changing
carrier health or cancelling physical establishment. The caller's absolute
deadline applies throughout. Keep enabled pending slots within the selected
tier. No later readiness change can rebuild the plan of a possibly submitted
`CREATE`.

If only one eligible usage tier exists and it has no usable member,
multiple concurrent physical setups may still be in progress. Before
freezing the plan, while an independent maintenance owner is active, wait
for the first usable member or the end of competition. Bound that wait
by the earliest of the contenders' setup-only allowances defined above,
measured once from entry to tier selection. Loss of the maintenance owner
releases this wait. A single remaining setup, expiry or absence of that
owner leaves the existing demand opener responsible for progress.
Reevaluate the complete current tier on each wake. This decision admits
no speculative Product operation and cannot extend the caller deadline.

Within the elected tier the reference requester prefers a currently
reservable authenticated carrier over an establishing member of the same
usage and cost class. Apply this preference to the frozen candidates,
including those omitted by ordinary discovery. Evaluate temporary cooldown
at observation time, then revalidate lifecycle and any frozen positive
instance at reservation. A ranking observation grants no load reservation,
proof, or permission to settle a skipped ordinal. Local launch order
affects setup budgets at actual entry and leaves the wire ordinals intact.

The return plan freezes one requester-selected usage tier and a finite set of
candidate ordinals for the first response prefix. It owns no Product credit,
rate authority, carrier health, or later ordinary scheduling preference. Its
wire fields are:

```text
trigger_bytes       h:u64
candidate_total     n:u8
candidate_tier      AVAILABLE(0) | BACKUP(1)
phase               STARTUP(0) | ORDINARY(1) | CREATE(2)
candidate_ordinal   o:u8
```

Every plan has `n >= 1` and `o < n`. A canonical singleton has `n = 1`,
`h = 0`, `o = 0`, and is ready immediately without a finalization frame. Its
creation uses `CREATE`; later enrollment uses `STARTUP`. A
multipath startup plan has `n > 1` and `0 < h <= 58,400` bytes. Its initial
attachment uses `CREATE`; further candidates enrolled after acceptance use
`STARTUP`. They use distinct ordinals and the same `(h, n, candidate_tier)`
signature. Initial selection may choose any ordinal, not necessarily zero.
A retried `CREATE` against retained state obeys the same enrollment checks;
it cannot replace that state or its target. An
`ORDINARY` attachment uses canonical ordinal zero, is not enrolled in the
round, and cannot settle or alter it, but carries the retained signature while
the stream exists.

The responder stores a canonical singleton as `Singleton`. It stores a
multipath plan as `Unresolved`, retaining `h`, `n`, the tier, and each enrolled
ordinal's exact output association. The first valid finalization changes that
state to `Finalized` with one immutable retained-ordinal set.

Until a multipath plan is finalized, the responder admits fresh unique
response offsets only below `h`. Data ACK does not refill this one-shot prefix.
Once a live opening attempt wins positive credit, the reference
requester closes all never-started startup candidates immediately so that
`STREAM_RETURN_PLAN_FINAL` carrying the accepted opening ordinal can be
published ahead of the first request `STREAM_DATA`. This avoids waiting
for `h` to finalize a request-driven transfer. A responder that sends
unsolicited data can still reach `h` before the requester learns of
acceptance and its FINAL returns. Post-acceptance multipath capacity attaches
via explicit `ORDINARY` opens, which carry independent exact `STREAM_DETACH`
lifecycle without re-entering the `CREATE` ghost-ownership round. If any
`STARTUP` enrollment is already in flight, the requester may finalize as soon
as all frozen candidates have settled, and when its contiguous response
frontier reaches `h`, it MUST close the startup round without waiting for
unfinished enrollment and MUST NOT start more `STARTUP` opens solely because
the prefix completed. It serializes the ordinals that are both accepted and
still attached in strictly increasing order and publishes
`STREAM_RETURN_PLAN_FINAL` on the current logical stream attachments.

The reference requester can discover ordinary capacity before classifying a
stream as Throughput. The usual volume trigger remains in force. In a live
direction below that trigger, consider an earlier opportunity only on new
progress after an observed peer PTO. Subtract the initial scoring allowance
(14,600 bytes) from the direction's active-epoch volume. At its average rate
over the whole epoch, that surplus must support at least one minimum service
quantum per peer PTO. The reference minimum is two model packets, capped by
the relay buffer. This is an estimate of whether another writer has useful
work. The receiver cannot observe the peer's unsent backlog. A known final
offset on the receiving side or closed local source takes no earlier
opportunity. This policy adds no periodic timer and changes neither the
startup plan, traffic class, eligibility nor carrier selection.
Never-started or still-pending candidates are omitted from this round;
omission is not evidence of path or carrier failure.

Traffic priority and membership growth are separate decisions. On a
Latency-originated stream with an active regular output, limit new
ordinary invitations by the current work. Explicit initial Throughput,
missing observed peer timing or loss of the regular output leaves the
ordinary discovery opportunity intact. Stalled delivery, loss of a carrier,
session recovery and path policy retain their independent rules.

Take positive frontier advances separately in each direction. The upload
frontier includes unsent source bytes. The download frontier is contiguous
response receipt. Measure one peer PTO from the first byte in each turn,
freezing that duration. Retain the completed turn through at most one more
such interval and use the larger current or previous amount. An idle poll
cannot create a turn. A later update cannot extend an earlier turn. Take
the maximum across directions, pending upload (unsent plus retained) and
response reordering. These observations can cover the same bytes and
both directions share an attachment.

Long transmission intervals can reset the receiver's traffic priority
while more source data is already waiting at the peer. On new contiguous
response progress, if a peer PTO has passed since the first positive
response observation, count the first scoring flight once across the
response. Require a minimum service quantum above that boundary, in the
current service turn and in the current active epoch. Use the smallest
of those three amounts. The response must still be open with no known
final offset. This additional opportunity uses the same slot limit.
An old burst or a polling wake cannot create this opportunity.

A flow registration describes shared load. It is neither the membership
of this reliable stream nor proof of reliable service. For ordinary
capacity discovery, use one eligible inventory for the existing idle
exploration and admitted choices. After those choices, include a still
unmeasured, unvalidated service if all its load belongs to datagrams
bound to this instance. They cannot request a reliable stream's proof.
An outstanding reliable or prospective claim retains the ordinary
protection against parallel speculative setup. Reclassification, binding,
release and physical replacement must preserve this distinction.
A conditional discovery proposal identifies the observed physical
instance. Recheck it and the absence of other reliable claims in the
same operation that charges the lease. A losing proposal consumes
neither an invitation nor a startup ordinal.
Keep the same automatic-use and backup policy and name each slot at most
once. When the peer marks all automatically eligible paths as backups,
those backups remain eligible. Recheck that no regular path has become
eligible before charging this conditional backup invitation. This does
not override a local operator exclusion.
This last invitation can acquire an attachment and request proof.
It supplies no measurement, qualification or admission of payload.

Besides the original attachment, allow one ordinary slot for each full
minimum service quantum of that work. Count accepted attachments and
pending attempts once each. Spend only remaining slots on distinct
eligible candidates after lifecycle and suppression checks. A smaller
estimate never withdraws existing rights. Once ordinary invitations have been
evaluated and limited, keep the delivery stall watch while alternatives
remain and the response has advanced at least one minimum service quantum.
A small isolated reply does not by itself start an invitation pass. An actual interruption can therefore seek a
new owner before the full response volume trigger. No new timer or wire
message is implied by the work estimate.

Both Latency and Throughput recovery compare only slots that can
take a load reservation. A failed instance may still be marked Suspect.
That status does not make the instance reservable. A prospective slot
may still initiate setup. This check is independent of the frozen
CREATE inventory.

When a stream has unconfirmed request data, at least one attachment and
a configured slot outside the attached set, watch its first unconfirmed
offset and the attached membership generation together. Include the next
original byte waiting in the sender queue when it already has peer credit.
A first writer assignment of this same byte cannot restart the interval.
An empty queue or unavailable peer credit cannot start this watch without
a retained assignment. An unassigned byte has no repair or copy authority.

Several live members may share one service interruption. The first observation of
this pair fixes the current request peer PTO for its service interval.
Continued local writes, later estimates, acknowledgments of a disjoint
suffix and response traffic cannot renew it.

A cumulative ACK advance gives the next unconfirmed offset a full
interval. A membership change ends the old observation. Clear the watch
when no request data remains, no member is attached or all configured
slots are attached. Use the earlier of this opportunity and the ordinary
stall opportunity on one timer. A due request opportunity is consumed
even if no route is currently eligible. A published stall opening also
consumes the opportunity, with its time recorded after publication.
Use the waiting request's attempted-slot set for such a shared opening
even when the ordinary clock woke first. A separate response-hole turn
continues to own its response frontier. A due request timer alone cannot
activate an idle response timer.
An earlier check that starts no opening MUST NOT move the other
watch's unexpired deadline. If both watches mature together, a pending
attempt old enough under either watch may be passed over. No earlier
wake can borrow a cutoff from a future deadline. Space persistent request turns
three retained intervals apart. Treat a pending attempt no newer than
the previous consumed request turn as stale for that turn. This only
permits looking for another member. Existing claims, retransmission
authority and data credits are unchanged.

During an interruption, a stream can seek one additional recovery
attachment at each existing stall opportunity. A request invitation
can end without a new attachment. If all pending openings have settled
and the same request offset and membership generation are still waiting,
continue the current pass on a previously untried eligible slot. Consume
this continuation once, even when no such slot remains. It MUST NOT clear
the attempted set, cancel an unfinished operation or start another pass.
A coincident due clock still permits just one attempt. A real publication
owns its usual next interval.

Prefer the first currently eligible slot that has not had a turn for this stalled
frontier. Count a published attempt even if its provisional admission
subsequently fails. Apply suppression and pending claims first. If
all available candidates have had a turn, a timed opportunity begins
a new pass immediately from the same current order. An empty set
grants no new attempt.

A new contiguous response frontier or a different outstanding request
ACK frontier starts a new pass in that direction. An event in the opposite
direction MUST NOT clear the set of already attempted slots. This is a local order
of opportunities across configured slots. It cannot grant membership,
disable a carrier for another stream, alter the timing of a pending
attempt, or authorize a second emission of a range.

If ordinary growth is being limited, repeated intervals of silence
alone need not buy every additional member. Preserve the first recovery
turn. When both directions are open with no outstanding request data,
expected interactive response, known terminal offset or reordered gap,
the requester can seek confirmation on the attached regular TCP services.
A check request can be shared across streams. Only a fresh authenticated
exchange initiated after the previous attempt on the same live attachment
permits passing on a further speculative opening for this turn. Require at
least two live attachments. Neither a local ACK nor QUIC control progress
establishes ordered TCP service. A missing reply, unavailable output or
retired instance gives no permission to wait. Preserve the existing
stall clock, every feedback opportunity, and all independent repair rules.
An exchange confirms peer service only. It cannot acknowledge application
data or prove that the remote source is idle.

Closing the round fences the exact generations of its unfinished `STARTUP`
operations before later ordinary opens can commit on those path keys. It
withdraws membership eligibility without cancelling their native open futures:
an authenticated terminal outcome may already be parsed while native settlement
is still pending. The logical stream retains ownership of these finite tasks,
serves their terminal results, and retires late tentative acceptance through
the existing ordered attachment cleanup. The retained task count is bounded by
the frozen candidate count; logical termination or owner drop aborts remaining
tasks. Withdrawal does not claim native cancellation or change existing open
deadlines, carrier health, or unrelated `ORDINARY` work. A later demanded
attachment uses explicit `ORDINARY` and cannot alter the retained set; closing
startup is not a permanent path exclusion. Such an open can overlap an omitted
startup on the same carrier and remain subject to its existing duplicate and
ordered-retirement rules until that obsolete attempt settles.

This closure separates the finite ghost-ownership receipt from optional
capacity acquisition: a healthy committed attachment need not await a slow
alternative to finish the current response. It preserves the responder's cap
until FINAL is applied, its atomic omitted-output withdrawal, and the proof of
application furnished by progress beyond `h`. Earlier closure may omit
almost-completed enrollment and require a later ordinary open, so sustained
aggregation still depends on the ordinary demand and recovery owners.

A terminal declaration with `final_offset <= h` received ahead of missing
response bytes does not trigger this contiguous-prefix closure. It forbids
new startup work while already pending enrollments settle, after which FINAL
can withdraw omitted outputs that might own the missing prefix. Full contiguous
receipt through the terminal offset keeps its existing completion authority.

The responder accepts the first finalization only when every retained ordinal
is in range, strictly increasing, and enrolled by an exact accepted startup
attachment. In one transaction it withdraws every omitted enrolled output from
new Product placement before removing the prefix ceiling. An equal repeated
finalization is idempotent; a different repetition is a protocol violation.
An otherwise valid `CREATE`/`STARTUP` attachment arriving after finalization
MUST be refused at attachment scope with `STREAM_DETACH`, without changing the
retained set or admitting an output. A locally expired enrollment may already
be in flight when FINAL arrives through another carrier; its later arrival is
not proof of carrier or logical-stream failure. Shape, ordinal, and frozen
signature validation still apply. The receiver MUST NOT implicitly promote
that obsolete enrollment to `ORDINARY`, reset the logical stream, or retire
the shared carrier. A subsequent explicit `ORDINARY` attachment remains legal.
The requester retains
the finalization publication until the contiguous response frontier exceeds
`h`, or until an exact terminal declaration proves either `final_offset > h`
or contiguous receipt through that final offset. These rules preserve already
published Product and ordinary attachment-detach ordering; they do not infer
which candidate delivered duplicated bytes.

The session initiator allocates `StreamId` values starting at zero in
strictly increasing order. The reference allocator checks that it can
advance the counter before publishing an ID. Exhaustion fails the new
logical open. An ID is never reused in the authenticated session. Consequently
a well-formed delayed frame for an absent or terminal `StreamId` is stale; it
can never name a future Product stream.

A valid `STARTUP` or `ORDINARY` open whose logical stream state is absent (for example,
after the responder restarts) MUST terminate that stream with
`STREAM_RESET(RemoteClosed)`. It MUST NOT create a replacement target socket
or fail the shared carrier. The responder records the terminal stream ID
atomically with the absent-state decision in its existing bounded closed-ID
retention. Neither enrollment phase may allocate replacement target state,
even when it is the first open observed after restart. Opens of any phase for
retained terminal IDs also receive a stream reset. This is not durable replay
deduplication of a pre-acceptance `CREATE` across responder state loss. Ordinary
attachment refusal, duplicate output refusal, and physical carrier retirement
remain attachment-local `STREAM_DETACH` outcomes.

An authenticated stream reset remains terminal when its carrier slot or
attachment-attempt generation has changed before the requester observes it.
The requester ends the lost logical stream and allows applications to open
fresh streams through the recovered carrier. Reconnecting carriers cannot
restore target sockets or byte-offset state destroyed by a responder restart.

The wire demand value is an immutable admission hint. A sender's live
throughput, latency, or realtime objective may change from local Product and
queue state without a wire update. That sender-local state controls its
direction only and cannot overwrite the peer's objective or the initial
attachment-consistency value.

One live carrier instance may have at most one live output attachment for a
given stream. Replacing a closed output creates a new attachment incarnation.
No flight, proof, rate, feedback, queue, or load state from the old incarnation
may be inherited merely because `StreamId` and `PathId` are unchanged.

Each endpoint-local attachment-incarnation sequence is checked and non-reusing
within its exact stream scope. Exhaustion fails that new local membership before
it mutates the attachment set, a closed predecessor, Product ownership, or
evidence. It does not revoke an existing attachment. An initiator may already
own a tentative peer-visible open and cumulative attach-control transaction;
that uncommitted carrier stream owns no local scheduling or evidence authority
and MUST follow ordinary detach-before-close retirement when local admission
fails. Such a tentative transaction does not require preallocating or recycling
a local incarnation. A receiver allocates its local output incarnation before
publishing the accepted output or mutating a closed predecessor.

Bound the payload by the largest applicable fixed overhead, including
the additional probe ID in a repeated requalification record. Split
reliable ACKs at their range limit, the 16-bit count or available frame
space, whichever comes first. Allow for the optional full-width scope
and both 64-bit boundaries of each interval. This per-record limit applies
only when emitting stream ACKs. Proof correlations and TCP receipt markers
retain the configured sparse-control count across separate records.
An optional PATH_METRICS
that cannot fit the carrier's codec envelope must be omitted before
submission. Required records retain their validation and error semantics.

Each sender begins without implicit MPP credit and waits for
`STREAM_MAX_DATA` from that direction's receiver. The first logical open has
two distinct phases: exact-carrier attachment admission and Product-target
establishment. Before handing a new stream to the target service for
DNS, routing or connection work, the receiving actor MUST commit its next
reply on the exact opening carrier. A closed or draining output cannot
admit a new attachment even if its control channel is still open. The reply consists of `STREAM_MAX_DATA(stream_id, 0)` followed by
any required validation challenge. The actor writes both in order before
taking another command, including a positive grant from a target that
responds immediately. The same reply order applies on later attachments.

This commitment reserves the current input turn and uses no feedback
queue slot. There is no intervening wait before successful handoff.
Actual I/O can finish after target work begins. The actor resumes normal
command service after its reply. A write failure after commitment
remains attachment-local. A surviving attachment retains the unique
target owner.

For retained ACK, grant and feedback-receipt work, a failed immediate
queue reservation leaves one FIFO capacity claim with the exact
output cursor in either direction. A later producer cannot take its
assigned slot. On service the cursor revalidates the live output and
uses its current ordered feedback. The claim contains no payload,
grants no peer credit and covers only one frame. A still-blocked
successor takes a new place at the tail. Release the claim on
cancellation, detach, replacement or closure. No pending slot on one
output may prevent service on another.

A server output awaiting publication of its first positive target grant
cannot carry response data, repair or FIN. Keep servicing mandatory
feedback on that output. Once the grant enters its control queue the
carrier preserves the dependency. A blocked sibling or a subsequent
credit increase cannot withdraw this output's existing permission.

For the initial open, the zero grant acknowledges only the carrier attachment;
the logical open remains pending. It is not evidence that routing or target
connect succeeded. After receiving it, the sender MUST NOT charge subsequent
target-establishment delay to that carrier's PTO or publish carrier failure
because that logical work is slow. The endpoint's logical Product-open deadline
still bounds the operation. A concrete attachment refusal or carrier failure
MAY select another carrier, but every retry MUST reuse the same `StreamId`.

The original election also fixes any already known physical identity.
Every backend generation checks that constraint before submitting its
OPEN, including after a retry on the same configured slot. A cold ordinal
can bind during setup. At positive-credit election, the result must
still name the elected physical carrier when one was specified, and the
returned stream and exact carrier must still permit Product admission.
A subsequent retirement belongs to the established stream's lifecycle.

Initial acquisition uses the caller's original absolute logical-open deadline
`T` and the same frozen candidate order. At a candidate's actual entry, freeze
its whole cold-setup allowance `A_i` and one path-open PTO `P_i` from the same
existing timing basis, observed-RTT treatment and bootstrap floor. Its setup
and initially unretained deadline is the immutable `S_i = min(start_i + A_i, T)`;
its alternative-decision deadline initially is `D_i = S_i`. Endpoint setup, native
pair allocation, partial OPEN/MAX writes, and the initial TCP flush retain `S_i`.

For an exact backend with an unattempted alternative, complete local OPEN/MAX
submission at `u_i` MUST contract only the shared alternative-start decision to
`D_i := min(D_i, u_i + P_i)`. Transport establishment and authenticated path join
have completed at this boundary; one carrier-admission exchange remains. QUIC
request response headers may still be pending, but outgoing OPEN/MAX data does
not wait for those headers before submission. This decision prices remaining
work before an alternative can compete. It does not assert that one PTO bounds
native recovery, remote service or admission latency. Positive target credit
remains a separate logical phase.

For TCP the cold setup allowance retains its bootstrap floor. At successful
local flush of both OPEN and MAX, a fresh authenticated peer timing sample
from the exact bound TCP carrier can shorten the remaining admission wait.
Take the earliest of the frozen `P_i`, that carrier's paired MPP peer
PTO and the first-observation peer PTO of its latest valid exchange.
Initialize the latter from that exchange R with variation R/2 as in
RFC 6298 rule (2.2). This also covers a recovered carrier chosen on a
recent short exchange while the paired clock retains previous delay.
An absent or stale sample leaves `P_i` unchanged. Do not modify the paired
clock or substitute a native socket RTT for the MPP exchange.
This only advances the opportunity to try a successor. It does not shorten
`S_i`, expire the submitted operation, or declare the carrier failed.

A live TCP command can wait behind another operation on the same
writer before either local frame has been written. When the elected
physical identity, the ready command actor and a fresh authenticated
TCP peer clock agree, the reference requester takes a second decision
time when it asks that actor for a control slot. The interval
includes waiting for space in the queue. Use the same capped peer
interval as for a completed TCP flush. Only an untried alternative
can use this opportunity.

The local decision belongs to that generation alone. Before full submission
the original MUST retain its setup deadline even if a competitor enters
or every remaining candidate refuses. The requester MUST NOT cancel a
partial write, extend it beyond `S_i`, or infer an emission from this
decision. A renewed backend loses this local decision. At full submission
retain the earlier of this decision and the ordinary contracted `D_i`.
If the competitor already entered or the inventory was exhausted, a
complete submission before `S_i` obtains the same retention under `T`
as any other fully submitted attempt. The original framing actor owns
any necessary ordered retirement after a competitor wins.

Only the exact current generation and bound carrier may publish this complete
submission. Repeated or stale callbacks MUST NOT restart or extend the decision.
A later backend generation inherits both immutable `S_i` and already contracted
absolute `D_i`; neither clock slides or restarts. Setup and partial writes use
`S_i`, masking `D_i` until that current generation fully submits. This setup
bound also applies when an earlier generation had gained retention: old
submission cannot extend a new partial operation to `T`. After full submission
before `S_i`, the current generation may again use its ordinal's retention
authority. For a singleton or final candidate with no unattempted alternative,
full submission MUST retain that exact backend until `T`. An RTT-derived setup
allowance is not evidence that submitted native work has failed; cancelling it
when no successor can offer service would abandon a recoverable logical open.
Only after full submission may an attempt awaiting its first MAX be retained.
Submission is not evidence of transmission, peer receipt or target establishment.

At an eligible attempt's `D_i` the logical acquisition coordinator
owns the next-candidate decision. The submitted attempt remains pending while
that decision is due; its backend MUST NOT independently retire it before the
coordinator can arbitrate actual first MAX against actual successor entry.
This scheduling interval remains bounded by `T`, logical cancellation, and
terminal authority. Being Due alone does not authorize new setup or a new
backend generation.
When the next frozen candidate actually enters its open operation, the exact
submitted predecessor may continue under `T`. Merely reserving a candidate or
preparing an unpolled future does not extend the predecessor. A prepared launch
MUST revalidate the current complete submission or a due current-generation
live TCP command opportunity. A renewed setup with neither condition fences
that preparation without consuming its ordinal or retaining its load lease.

If no successor is available after finite traversal or all prepared
successors fail before entry, the coordinator MUST consume the early
decision. A fully submitted backend retains its original `T`. The
coordinator MUST NOT cancel that work at `D_i` or `S_i`, select the
consumed decision again, reopen a settled
or expired attempt, or create another logical stream. Incomplete submission
retains `S_i`, even after alternatives are exhausted. Retention authorizes waiting
for the existing native operation; it does not authorize fresh setup or native
retries after `S_i`. Concrete transport failure, attachment refusal, authenticated
logical/session termination, caller cancellation, and `T` still end the
corresponding operation through the existing cleanup paths.

Actual first MAX, including zero, and successor entry are serialized under one
stream-scoped acquisition owner. A nominal decision observes the operation-wide
admission sequence before reserving or constructing its successor. Any first
MAX between that observation and actual successor entry fences that prepared
launch, even if a retained publisher has already settled. A live admitted owner
suppresses further timer-driven `CREATE` attempts. Positive credit still
decides logical success.

When the sole remaining attempt is the first admitted one and is on
TCP, the reference requester may check delivery of the pending grant.
Measure one current MPP peer PTO from admission or a later authenticated
peer observation on the same physical carrier. Without current timing,
use the frozen `P_i`. If target credit is still unavailable and the
frozen inventory has another candidate, ask that TCP FIFO for an
authenticated exchange. Give this check a peer PTO inside the original
logical deadline. A newer exchange can supply the observation. A missing
control slot leaves admission unchanged and permits another check after
one interval. Only an admitted challenge started since admission with
no timely peer reply can authorize a different delivery channel.
This observation says nothing about the progress of the target.

In that case resume the remaining frozen order with **noncreating**
`STARTUP` enrollments. Retain the same logical owner, stream ID, demand,
target, plan and absolute reverse credit. Enforce the usual setup,
submission and decision bounds on each subsequent attempt. The
first admitted owner remains live under `T`. It can still win. A
second admission, even at zero, fences further timed enrollment.
An expired check cannot follow a backend replacement. A newly prepared
attempt MUST revalidate the permitted phase at actual entry. A change
of phase cannot turn its invitation into a `CREATE`. Concrete attachment
failure and authenticated terminal outcomes retain their ordinary authority.
An idle target can incur control traffic. A delayed or dropped proof can
cause extra enrollment and retirement work without an earlier grant.

An authenticated first MAX from the exact still-live, fully submitted backend
MUST retain that backend under `T`, including when it arrives after `S_i` before
the coordinator resolves a Due decision. Actual peer admission supersedes the
setup estimate; it MUST NOT be rejected merely because no successor has yet
started or exhaustion has not yet been observed. The admission transition and
its sequence fence are atomic. Expired or settled attempts, stale generations,
and replies at or after `T` MUST NOT regain authority. A zero MAX still grants
no target success or data credit. Once that exact admitted attempt settles with
a concrete retryable failure, the coordinator MAY retry the next frozen
candidate under its ordinary budget. Settlement cannot revive a previously
fenced nominal launch and MUST NOT clear an authenticated logical or session
terminal reason.

The first accepted candidate with positive target credit wins only while its
frozen physical instance and logical/session authority remain current. Every
started loser owns its exact native retirement until custody transfers through
the existing ordered DETACH-before-close path; no loser survives logical-owner
drop as a selectable acquisition. Pending operations are local futures bounded
by the frozen candidate count, not detached acquisition tasks. Started losing
attempts and concretely rejected frozen candidates are settled as omitted
startup ordinals, without publishing path failure. Merely unstarted candidates,
including a nominal successor fenced before entry, retain their ordinary later
`STARTUP` eligibility until the frozen round closes. This policy can preserve
useful work already submitted when another path becomes eligible, at the cost
of overlapping native pairs,
carrier entries, load leases, and duplicate CREATE/control traffic. Contracting
the decision after submission may incur these costs earlier and more often;
the original fully submitted attempt remains able to win under `S_i`, or under
`T` once a successor enters, no successor remains, or actual first MAX admits
the exact backend. The Due interval adds coordinator scheduling dependency at
`D_i`. A singleton, final, or exhausted-plan
backend can keep its existing pair and load lease until `T`, rather than
fail early while its reliable transport is still recovering. This adds bounded
waiting and resource residence, not an additional publication or target connect.
Practical latency and resource benefit require whole-runtime measurement and
do not follow from earlier copy or open admission alone.

The receiver owns exactly one target-establishment operation for one
`(SessionId, StreamId)`. The original target, initial demand, authenticated
principal, and opening ingress remain immutable. A matching repeated
`OPEN_STREAM` while establishment is pending adds an attachment and MUST NOT
create a second target connection. When target establishment succeeds, the
receiver advances the retained grant from zero to the configured shared window
`W`, defined in Section 15.1, and publishes it to every live attachment. An
attachment added after establishment receives its
credit-neutral zero admission followed by the retained nonzero grant. A target
failure terminates the logical stream once across all attachments; an explicit
silent-drop policy MAY instead retire it without a refusal frame.

For an additional attachment, the zero grant is itself a complete attachment
acceptance because the sender retains the greatest logical grant already seen.
A receiver that refuses only the pending attachment sends `STREAM_DETACH` on
that carrier. `STREAM_RESET` is reserved for terminating the logical MPP stream
and MUST NOT be used to refuse an additional attachment.

Expiry, cancellation, or local rejection of a pending `OPEN_STREAM` settles
only that exact attachment attempt. If the open may already have entered the
carrier's ordered writer, settlement MUST preserve the normal
`STREAM_DETACH` ordering. The sender MAY reselect another attachment, but the
operation-local outcome MUST NOT by itself publish carrier-instance failure,
revoke carrier eligibility, discard exact-instance evidence, alter sibling
attachments, or release the carrier's endpoint-group reservation. The exact
operation's temporary scheduler-load reservation is settled normally.

Operation-local retry suppression MUST identify the exact carrier instance,
last no longer than one path-derived PTO, and apply consistently to every
attachment-selection path. After it expires, the same live carrier MAY own a
fresh attachment incarnation; a successor carrier instance bypasses it
immediately.

Retiring an attachment MUST fence queued and reserved work from that attachment
without marking the logical stream terminal. The fence MUST remain effective
while that old work exists, including reservations committed after retirement.
A repeated retirement of the old attachment MUST NOT detach its replacement.
Logical reset and final stream closure retain their separate terminal authority.
That authority MUST survive as long as any earlier command, prepared
claim or frame reservation can return on the carrier. A bounded history
of recent closed IDs cannot establish this property. A later unrelated
terminal event never grants permission to an earlier stream. Releasing
the last reference also releases the associated lifetime record.
An explicit stream detach withdraws the exact attachment's unissued
commands. Carrier retirement alone releases uncommitted capacity claims
but preserves admitted work for the ordered drain in Section 6.1.

### 8.2 Offset mapping and delivery

`STREAM_DATA(stream_id, offset, payload)` maps its bytes to:

```text
[offset, offset + payload.length)
```

Client-to-server and server-to-client directions maintain independent offsets,
retained ranges, acknowledgments, and receive limits. Equal numeric offsets in
opposite directions do not identify the same data.

The receiver MUST:

- reject offset arithmetic overflow and configured-limit violations;
- deduplicate overlapping copies;
- buffer out-of-order bytes only within configured bounds; and
- expose bytes to the application exactly once and in offset order.

The same range may arrive over TCP, QUIC, or both without changing identity.
The sender retains unacknowledged ranges only within its configured resource
envelope.

### 8.3 MPP Data ACK

`STREAM_ACK(stream_id, scope_start?, ranges)` carries a bounded list of
half-open positive Product ranges in one directional MPP stream offset space.
Every listed range is non-empty; the list itself MAY be empty. All listed
bytes have been received, regardless of scope.

When `scope_start=L` is present, the list is an authoritative description only
within `[L,H)`, where H is the greatest end of its listed ranges. The list MUST
be nonempty and L MUST be less than H. Omissions inside that interval establish
gap evidence; omission outside it is unknown. Without a scope, the frame
reports positive receipt only. No ACK field means end of stream.

The sender MUST retain explicit proven missing intervals, not replace the
union of separate scopes with their convex hull or greatest end. Previously
acknowledged bytes always override a delayed omission. Let U be the exact
retained unacknowledged Product coverage after applying the incoming positives,
G the previous proven missing set, R the incoming positive union and S its
scope (empty when absent). The new missing set is `(G union (S minus R))
intersection U`. A positive-only report can therefore fill a known gap but
cannot create one. A scope spanning only a contiguous received prefix proves
no missing tail. The sender's assigned offset is not receiver omission evidence.

These scoped facts limit negative range inference; they do not erase the sender's
positive local fact that current-epoch OriginalData remains retained and
unacknowledged on an exact attachment incarnation. Retained Product ownership
outside those scopes remains authoritative for exact Product ACK release and
Product recovery. It MUST NOT by itself extend Data ACK scope, establish
a Data ACK gap, or declare native transport loss.

Before mutation, the endpoint MUST structurally validate the complete frame and
immutably look up the Product stream direction. A structurally valid ACK for an
absent or terminal Product stream is a stale no-op. It MUST NOT create, reopen,
or mutate Product state. For a live Product stream, the endpoint freezes the
exact current send extent and validates and normalizes every range against that
extent before any mutation. Data ACK processing is one transaction:

1. validate and normalize the ranges;
2. compute each newly acknowledged unique Product byte once;
3. release every original or reinjected Product flight overlapping those bytes;
4. update local delivery and admission evidence without changing receive
   credit; and
5. publish carrier-specific progress only when attribution is unambiguous.

A malformed frame or a range invalid for a live Product stream changes no
state.

If a byte was outstanding on multiple carriers, the Data ACK proves delivery
but not which copy delivered it. No implementation may invent per-carrier
delivery evidence for that range.

Attribution is byte-exact: ambiguity in one part of an acknowledged original
MUST NOT discard its adjacent uniquely attributable bytes. Partition released
coverage at accepted-copy boundaries before projecting owner/epoch evidence.
For the same committed transmissions and acknowledged byte set, storage-frame
or ACK coalescing alone MUST NOT change the attributable byte union. These
partitions release the same total original/copy debt and do not create extra
independent rate observations or confidence samples within an ACK transaction.

Processing newly received unique Product bytes marks Data ACK state pending.
Materializing the next publication advances one local generation. Before the
serialized receive actor parks or yields its bounded cooperative turn, it MUST
offer the latest pending generation independently to every currently eligible
exact attachment with open control admission under Section 8.4.1. Several
frames processed in that turn coalesce into the
latest receive evidence; ACK publication never waits for an application read
or another Product frame.

Forced publication of unchanged state reuses the current generation. Queue
acceptance advances only that exact attachment incarnation's publication
fence; a blocked attachment remains pending and retries on carrier-capacity or
attachment-membership wakes. A newly accepted attachment starts without a
fence and receives the retained latest state. One latest logical state and one
finite unfinished publication job per output bound pending work. This adds no receive
window, congestion signal, stop-and-wait dependency, or carrier-delivery
attribution.

The logical receive range ledger remains the sole authority for receipt facts.
For an incremental publication it MUST retain every newly admitted positive
fact since the preceding materialization; a truthful positive superset is
permitted. If H0 was the preceding materialization's highest received offset,
all received coverage above H0 is new, so an update extending it may describe
scope `[H0,new_H)`. Non-extending updates report positives only. Duplicate or
rejected data adds no new fact. Generation fences are publication state, not
a decoding dependency or proof of remote receipt.

When the positive list covers the entire proposed scope, that scope adds no
negative fact and SHOULD be omitted. This preserves the same evidence without
extra scope bytes for ordinary contiguous progress.

Sorted cumulative catch-up chunks carry scopes starting at zero for the first
chunk and at the preceding chunk's greatest end thereafter. Incremental chunks
ending at or below H0 have no scope; each later chunk starts its scope at the
previously covered high-water. Each frame MUST be truthful independently, even
when preceding or succeeding chunks never arrive. Disjoint scopes MUST NOT be
merged across an unknown interval. Ready-only coalescing preserves the union
of positive coverage and of actual scoped omission evidence.

An exact attachment that accepted the immediately preceding generation may
receive the incremental update. A new, replaced or missed-generation output
receives cumulative catch-up. It advances its generation fence only after all
required chunks are accepted. If publication blocks, the output MUST retain
only that job's immutable unsent tail and finish it despite newer generations;
otherwise repeated first chunks can starve older higher receipt facts. An
incremental tail retains its already established preceding-generation ancestry.
After completing the job, the output bridges to the current desired state,
using cumulative catch-up when intervening generations were missed. Completing
an older job MUST NOT be reported as publication of the newer generation.

Admitted prefix frames MUST release their retained range storage. Immediate
publication requires no additional retained snapshot. At most one unsent job
per exact output is retained, bounded by the configured receive-range count;
there is no per-generation journal. Retiring an output drops its publication
tail even if unrelated sender flights await cleanup. This explicit memory cost
is distinct from the one shared latest projection and queued native frames;
it is not a whole-process memory bound. Frames remain independently valid and
idempotent. This service rule adds neither a preferred carrier nor a feedback
timer or mutable cross-frame decoding dictionary.

### 8.4 Shared flow control

`STREAM_MAX_DATA(stream_id, max_offset)` grants the greatest offset the sender
may assign in that direction. The maximum is shared by all attachments of that
stream and direction. Adding a carrier MUST NOT multiply it.

The sender retains the greatest observed maximum; a smaller value does not
revoke credit. A new attachment MAY therefore receive a credit-neutral
`STREAM_MAX_DATA(stream_id, 0)`. Only the logical receive owner grants new
credit.

The logical receive owner MUST retain its greatest grant as idempotent
connection state until the stream becomes terminal. When that grant advances,
the owner MUST attempt to publish the latest value independently on every
currently eligible attachment under Section 8.4.1. Acceptance by one attachment publishes the shared
grant and permits the receiver to admit bytes through that offset; an
attachment whose carrier queue is blocked remains pending rather than
consuming the publication. A newly attached carrier MUST receive the retained
latest value after its credit-neutral attachment acceptance. Carrier-capacity
notifications retry pending publication; this rule adds no independent timer,
window, or congestion control.

ACK chunks and the latest MAX share each exact output's feedback service.
When both are pending, successful admissions alternate between those kinds;
failed admission advances neither kind's turn. New ACK generations or MAX
revisions MUST NOT starve the other kind. Service continues while admission
is available, rather than parking on a capacity wake after voluntarily leaving
ready work. This is a service-opportunity bound, not a network timing promise.
Every service entrypoint MUST reconcile both ACK completion and actual granted
MAX credit, regardless of which kind triggered it. Shared admitted credit
survives output detach; publication outside the receive actor MUST remain
observable before that actor validates subsequent DATA. MAX-only admission
cannot satisfy a terminal ACK fence.

Let `a_r` be the greatest contiguous receive offset whose bytes have left the
MPP reorder/receive buffer for the target or local application. Subject to the
configured absolute stream bound, the retained grant is exactly the checked
monotone maximum of its prior value and `a_r + W`. The initial successful target
grant therefore equals `W`. Every advance of `a_r` immediately updates the
retained latest grant, and before the serialized receive actor parks or yields
its bounded cooperative turn it MUST offer that latest value on every eligible
attachment under Section 8.4.1. Several advances in one turn coalesce; queue blockage retains one
latest pending value and the exact capacity wake retries it. Arithmetic
exhaustion grants no wrapped credit and starts no new Product admission.

Thus a consuming receiver slides the full configured window without an ACK
threshold or timer, while a target/application that stops consuming exerts
intentional bounded backpressure. Data ACK publication remains independent:
receipt can release sender Product ownership before application consumption,
and credit can advance only when receive-buffer capacity is actually freed.

Contiguous receipt alone does not advance `a_r`. Bytes retained for a pending
target write still belong to the receive envelope; a buffered target writer
must complete its delivery/flush boundary before that prefix releases credit.
An interleaved receiver must retain exact partial-write progress, including a
pending flush, so servicing another protocol event cannot replay accepted bytes.

`STREAM_ACK` releases retained data and flight but grants no new offset.
`STREAM_MAX_DATA` grants offsets but acknowledges no byte. Transport enqueue
capacity and native congestion state are additional local constraints, not
alternate MPP receive windows.

### 8.4.1 Independent return service

ACK/MAX publication MUST independently serve every live exact attachment whose
control admission remains open, in both stream directions. Each output retains
its own actual publication fences. A blocked output MUST NOT suppress service
on a sibling, and another output's accepted generation or MAX MUST NOT be
borrowed as its own fence. First-generation, steady-state, new-attachment and
terminal feedback follow the same independent publication rule. A single live
output uses that same service without redundant copies.

The receive owner retains one latest truthful ACK/MAX state. Advances processed
within one cooperative turn coalesce before publication; an already-published
unchanged generation creates no new periodic work. Each blocked exact output
retains at most the finite unfinished ACK job and latest pending MAX defined in
Sections 8.3 and 8.4. Newer generations MUST NOT restart an immutable unsent ACK
tail. ACK chunks and pending MAX retain alternating successful service, so a
large catch-up job cannot starve released receive credit. Queue-capacity and
membership wakes retry only actual pending work. Closed control admission drops
that output's pending publication ownership while preserving the attachment's
existing lifecycle and flight obligations.

Publication is a nonblocking offer to each carrier queue, not a wait for every
carrier to transmit or acknowledge. Actual native admission, pacing, congestion
control and FIFO service remain in force. Duplicate ACKs remain idempotent
receipt facts, and repeated MAX values remain one shared monotone grant; they
create no extra receive window, flight release or delivery attribution.

Historical proof of FIFO/logical-owner/reply service is not current one-way
service evidence. Neither a transport-derived proof-validity interval nor a
receipt for an older feedback cut permits suppressing newer ACK/MAX on other
live attachments. This sender policy does not originate route-selection probes
or retain exclusive-selection validation deadlines. Independent publication
trades additional control traffic and processing for removal of that policy
wait. Per-output catch-up can retain cumulative range work, so bounded pending
storage does not imply negligible CPU, memory or shared-link cost.

`STREAM_FEEDBACK_PROBE(stream_id, token, max_offset)` and
`STREAM_FEEDBACK_RECEIPT(stream_id, token)` remain valid wire messages. A probe
received from a peer MUST retain its ordered logical-owner semantics. Only the
actual logical stream owner may reply, after applying preceding ACK transactions
and real received MAX through the probe's required offset. A coalesced MAX input
MUST be reconciled before this test. The probe's offset is a requirement, not a
credit grant. Registry enqueue success, native write completion, Ping/Pong, or
an unknown/closed stream does not supply this authority.

Retain at most one pending reply tuple per captured live reply output. Do not
retarget a tuple after waiting for mailbox or output capacity. Replies use the
ordinary FIFO, are single-copy, and do not elicit replies. Exact attachment
replacement, closure and terminal state retain their existing invalidation
rules. A received receipt MUST NOT release data or flight, grant credit,
requalify an attachment, select a feedback output, or create delivery samples
or progress-clock evidence. With no locally originated token, it is ignored as
having no actionable proof authority. Keeping peer-probe handling does not
adopt a peer's optional return-selection policy for this endpoint's own facts.

### 8.5 Completion, detach, and reset

`STREAM_FIN(stream_id, final_offset)` declares the final offset and may travel
on any live attachment. A receiver rejects an offset behind received data or
one conflicting with an earlier FIN. Data MUST NOT extend past an accepted
final offset. Otherwise FIN remains pending until contiguous delivery reaches
it. Matching duplicate FINs are idempotent.

An endpoint that repeats its terminal FIN, for example once after its send
queue drains, SHOULD use a different live attachment within its ordinary
eligible primary or backup pool. When alternatives have demonstrated forward
delivery for this stream in their current attachment generation, prefer those
with active, non-stale forward qualification. Within that set, or among the
ordinary alternatives when none has such evidence, prefer the attachment on
which the peer's latest stream data, FIN or attachment request arrived.
The first FIN already covers its own attachment. The peer may have retired
that attachment, such as the loser of an initial-open race, or its ordered
carrier may still be delivering earlier work. With a single admissible
attachment the repeat uses it. Both transmissions declare the same final
offset over their respective ordered carrier lanes.

`STREAM_DETACH(stream_id)` removes only the attachment on the carrier carrying
the frame. It also refuses a pending `OPEN_STREAM` on that carrier without
terminating an existing logical stream or any sibling attachment. It is not an
acknowledgment of peer-side flight or carrier quiescence. During TCP carrier
drain, an endpoint MUST retain the attachment state needed to receive
preceding frames, publish or process Data ACK, and complete recovery until the
ordered `PATH_CLOSE` boundary in Section 6.1.

When exact-carrier failure or retirement removes an attachment from local
scheduling, membership and scheduler load MUST be removed as one local state
transition before wire cleanup. `STREAM_DETACH` followed by local stream close
remains ordered on that carrier, but publishing that cleanup MUST NOT wait for
capacity in a bounded Product command queue or block scheduling on surviving
attachments. The carrier output owns this failed-attachment retirement. This
does not relax the ordered FIN path used for successful Product completion.

A reliable-stream owner MUST continue polling its ordered attachment-lifecycle
input until that logical stream becomes terminal. Product half-close, absence
of locally sendable payload, or zero retained flight MUST NOT suppress carrier
detach or failure processing. A blocked target write, flush or shutdown MUST
NOT prevent this ordered input service. Lifecycle input is independent of Product work;
its exact-instance transition may be required to release carrier retirement
while the remaining Product direction stays open.

Continued service preserves the input order: retirement MUST NOT skip earlier
Data ACK transactions or discard their exact-output attribution. Pending target
delivery remains within the existing shared receive grant under Section 8.4;
processing lifecycle grants no additional buffer or attachment ownership.

Retiring a Product input recipient MUST NOT cancel still-owned ordered terminal
output on its attachment; actual native transport failure remains independent.

`STREAM_RESET(stream_id, reason)` terminates the MPP stream.

When a QUIC response send half is stopped, its output MUST be withdrawn and its
failed writer buffers released before waiting for remaining request-side input.
The original authenticated receive owner may still carry logical data, feedback
and terminal frames. Preserve that input until native receive termination, the
original Product input closes, or its session/connection ends. This continuation
uses the existing logical lifetime, not a new fixed send-error grace period; it
MUST NOT translate native STOP into logical reset or revive a closed Product.

Output retirement MUST be idempotent for one output incarnation. Explicit detach
and later actor destruction share that retirement ownership. Once an output has
been detached, its old guard MUST NOT remove a replacement that reuses the same
carrier and logical stream. Receiver-only continuation grants no new scheduling,
copy, or command-buffer authority. Existing successful terminal-drain policy is
unchanged by this send-error rule.

Product FIN, detach, reset, or logical-stream terminal cancels only work
that remains locally removable under the exact queue and reservation owners.
It does not acknowledge native transport bytes or Product delivery. Already
published Product flight remains subject to Data ACK, recovery, and terminal
cleanup under its existing owner.

Native TCP EOF ends the carrier and is not stream FIN or detach. Native QUIC
stream FIN closes only that native byte-stream direction and MUST NOT be
interpreted as MPP FIN, detach, Product completion, or physical-carrier
failure. Operation-local HTTP/3 request completion follows the attachment or
flow lifecycle for that request; only a connection-level terminal event or the
nonclean carrier-control failure defined by Section 6.2 ends the QUIC carrier.
A native FIN inside an MPP record is truncation; a FIN at a record boundary is
a clean native half-close.

### 8.6 Attachment loss and retention

An endpoint MAY retain a stream for one configured absolute interval while it
has no live attachment. It preserves offsets, Data ACK, receive credit, FIN,
retained transmission, and reorder state. It MUST stop accepting new
application bytes when doing so would exceed the MPP resource envelope.

A newly authenticated carrier may attach to that retained stream. Attempts to
restore attachment MUST NOT extend the original no-attachment deadline.
Expiry retires the stream and its application connection. Ordinary application
idle on a live attachment is not attachment loss; it may independently reach
the Product payload-idle lifetime in Section 4.4.

Loss of the last carrier is not `SESSION_CLOSE`. While the MPP session or any
retained stream or datagram state remains within its original configured
absolute retention lifetime, the client session service may establish
bounded-pool replacements with the same `SessionId` and fresh carrier
instances. Reattachment uses ordinary authenticated admission and attachment;
no authority, attachment, transport evidence, queue, or Product flight
transfers from a failed instance. Reconnect attempts MUST NOT extend any
original retention deadline.

Lack of Product progress while attachments remain live is stream-local
recovery evidence, not carrier failure. The sender first evaluates retained
ranges and the currently attached outputs. That first recovery cycle MAY also
start one ordinarily ranked additional attachment for the same logical stream
on an eligible configured carrier that is not already attached. Multiple live
attachments do not prove that another output lacks a useful service opportunity;
acquiring one MUST NOT wait for a second recovery cycle solely because more than
one attachment remains live. Existing attachments and their native recovery
remain active.

Attachment acquisition grants no new missing-data authority. The first recovery
cycle MUST NOT infer omitted data outside the receiver's explicitly proven
missing set; independently authorized retained-owner fallback remains governed
by Section 8.7. If no Product progress follows that bounded cycle, recovery MAY
extend through the current retained send extent under those same recovery rules.
A new attachment MAY immediately carry otherwise eligible recovery data, with
unchanged owner-age, copy-coverage, Ready, credit and resource checks.
Start at most one new recovery attachment per eligible stall opportunity.
A pending attempt ordinarily holds the next opening. Once it is stale at
a persistent opportunity, it retains its own claim while another slot
may be tried. Never issue concurrent attempts on the same slot. The
configured attachment and carrier bounds, candidate policy, suppression
and retry intervals still apply.
Product progress ends the expansion. This decision uses Product progress and
exact attachment membership, not source address, interface, hardcoded protocol preference,
or an inferred physical-link identity.

### 8.7 Reinjection

Reinjection preserves `StreamId`, direction, offset, length, and payload. It
creates another flight record, never new stream offsets.

Before committing, the sender MUST revalidate:

- the exact carrier instance;
- the stream attachment incarnation;
- the current stream offset frontier and every placement fact on which the
  decision depends;
- shared receive credit;
- the command reservation or current direct writer opportunity;
- proof and evidence authority; and
- the retained range identity.

Reinjection SHOULD use a distinct eligible carrier when one exists. It MAY be
admitted for exact carrier failure, an authoritative persistent Data ACK gap,
or a bounded live-tail condition. It MUST remain within:

- shared receive credit;
- native carrier enqueue capacity;
- the MPP reorder envelope;
- retained unacknowledged ranges;
- exact carrier and attachment identity;
- repeat-delay suppression; and
- the exact configured-slot/range publication vacancy and target Product
  headroom defined in Section 15.2.

Missing MPP progress alone does not authorize unbounded copies. Native
transport recovery continues independently. The directional
`optional_reinjection_budget_percent` setting is accepted-recovery accounting
and diagnostic policy; it does not authorize or deny Product recovery.

## 9. Datagrams and IP Packets

### 9.1 Flow and datagram identity

`OPEN_DGRAM_FLOW(flow_id, target)` creates an MPP datagram association.
`DGRAM_DATA(flow_id, datagram_id, ttl_ms, payload)` carries one datagram.
`DGRAM_FEEDBACK(flow_id, received)` acknowledges datagram IDs admitted by the
peer. `DGRAM_CLOSE(flow_id)` closes that carrier's flow attachment.

A flow ID binds one target during its retained lifetime. Reuse with another
target is a protocol violation.

Target establishment and target socket errors belong to that logical flow,
not to the shared carrier. A terminal target failure MUST retire its live
attachments and pending requests without positive feedback for failed work;
unrelated flows and carriers remain usable. Parsing an outgoing proxy's reply
is part of target establishment. This does not relax authentication, incoming
MPP protocol validation, or native carrier failure handling. A successfully
published local `DGRAM_CLOSE` retires only its exact attachment's route; late
frames for that closed route are handled by bounded closed-flow history.

For native UDP responses the TCP attachment MUST enforce the same
payload envelope as the target receiver, at most the lesser of the MPP
payload limit and 65,535 bytes. Derive the number of DATA slots by dividing
the configured datagram byte budget by that envelope. Discard excess DATA
without granting feedback. The independent physical decode queue still
serves arbitrary valid MPP frames.

On a TCP datagram attachment, reverse DATA and positive feedback use
independent bounded admission to a single ordered inbox. The payload charge
stays with DATA through logical delivery or disposal. Feedback consumes only
a metadata slot until dequeue. Each class keeps its own count bound, so a
feedback burst cannot claim the payload allowance or reorder a close. A
full feedback class may discard positive feedback without acknowledging any
new data. Terminal control retains its separate flow-scoped authority.

An authenticated incoming `DGRAM_CLOSE` is terminal control, not droppable UDP
payload. If the local attachment inbox is full, the TCP client MUST retain the
close under that flow's existing admission limit until the inbox accepts it or
the attachment is canceled. Closing flows admit no new traffic. Capacity wakes
resume terminal delivery without blocking unrelated carrier work; delivery into
the inbox preserves its already-queued prefix and transfers custody to that
bounded inbox. Native carrier failure retains its ordinary terminal authority.

Datagram IDs are directional and monotonic within a flow. The full identity is
`(session_id, flow_id, direction, datagram_id)`. Direction is implicit in
authenticated frame travel. Equal numeric IDs in opposite directions are
distinct.

Fresh `datagram_id` values range from zero through `u64::MAX - 1` inclusive.
`u64::MAX` is reserved because the half-open feedback encoding cannot represent
its exclusive end. Once the next fresh ID would be reserved, the sender MUST
retire the flow rather than wrap, reuse an ID, or send that value.

Every retry or carrier copy of one identity MUST preserve its payload. Reuse
of a retained identity with another payload is a protocol violation. A
receiver MUST forward an admitted request identity to the target at most once
within retained state.

Each directional receipt history retains a finite count of the largest
admitted IDs and a permanent, monotonically increasing retirement watermark.
Sparse forward ID gaps alone MUST NOT advance this watermark. When admission
would exceed the history count, the smallest identity among the retained set
and incoming identity is retired. An incoming identity can therefore be
admitted once and immediately retired.

An ID at or below the watermark is discarded without positive admission
feedback: the excluded prefix can contain IDs never received. A matching
retained identity is duplicate evidence; a conflicting payload is a protocol
violation. An evicted identity MUST NOT become fresh again within the retained
flow and direction. Payload expiry or a new carrier attachment MUST NOT reset
that history. This finite resource policy allows bounded reordering; it does
not promise to admit every first arrival within its TTL.

### 9.2 TTL, feedback, and retry

During client request acquisition, a candidate is excluded when the remaining
TTL cannot cover its carrier estimate. Server response publication instead
requires an unexpired original deadline and the final admission checks below;
it does not promise arrival before expiry from a transit estimate. Local
queueing, forwarding and any retry consume the original local deadline; a
carrier change does not restart it.

At local UDP edge admission, the configured lifetime becomes one absolute
local deadline. Edge queue residence and outbound acquisition consume that
deadline; Product admission and retries MUST NOT recreate it from a remaining
relative duration. An expired request that has not begun a payload send is a
local discard and releases its accepted-request accounting exactly once.
This does not retract a native write already accepted by its transport or
change the relative-TTL wire representation.

Application UDP request queues MUST bound both retained payload and item count.
A native UDP packet envelope may be narrower than the shared MPP codec's limit;
using it to derive request capacity requires rejecting larger payloads before
queue custody. More request slots MUST NOT implicitly enlarge live-target or
response-completion limits. Local oversize, expiry and queue pressure are
discards without positive feedback, not carrier failures.

`DGRAM_FEEDBACK` reports directional MPP admission, not target execution or
end-to-end delivery. Request feedback stops request replay because target
processing may have begun. Response feedback permits cached response state to
retire. A positive receipt on an idle flow becomes due immediately.
Here idle means no feedback snapshot in the previous 5 ms. On an active
flow the first pending receipt sets a 5 ms deadline. Further arrivals
cannot defer that deadline. Reaching 16 receipts or the encoder's
range limit makes feedback due immediately. It remains due until the
writer takes a snapshot or the flow retires. Further admissions can
join the same due snapshot, so it can cover more than 16 IDs. The
encoder's range limit still applies. When necessary, discard positive
evidence without reporting a missing ID as received.
Metadata is bounded per exact attachment and flow. A due batch waits on
real writer capacity if blocked. Terminal closure or retirement supersedes
unpublished positives and removes their deadline. No pending state transfers
to a later use of the same ID. The 5 ms batching allowance is inside the
25 ms Product feedback-delay budget in Section 15.3.2. It does not bound
network, queue or scheduling delay. For a coalesced `DGRAM_FEEDBACK`, retire
all covered observations and sample the latest eligible local send time.
This avoids counting a separate RTT for each earlier packet. The sample
still includes the time spent waiting for feedback.

Before feedback, an alternative-carrier attempt preserves the same identity.
An authenticated `OPEN_DGRAM_FLOW` admits a response attachment. A duplicate
request validates its retained association without duplicate target forwarding
or a new response-copy opportunity. Target responses use an independent
reverse-direction ID space and need not correlate one-to-one with requests.

Each target UDP datagram accepted by the server creates a new reverse message
with one fixed local deadline. The compatibility profile uses the server's
configured session-retention duration (default 300 seconds) for this lifetime,
starting at that target receive. Cache residence, command queueing and further
response attempts consume it. A later request, feedback or reattachment MUST
NOT renew it. This response clock is independent of detached-flow retention,
even though both use the same configured duration. A request's TTL does not
set the lifetime of future reverse messages.

Relative wire TTL does not synchronize endpoint clocks or account for unknown
network transit. The response deadline also excludes target application time
and target socket receive-queue residence before the server accepts the data.
Native admission transfers custody to the transport; native queue expiry can
discard unpacketized data but cannot retract an encoded or transmitted packet.
Receiver-local expiry therefore does not establish a hard original end-to-end
application deadline.

Multiple bounded request identities may be outstanding on one flow.
`DGRAM_CLOSE` detaches that carrier binding. Another authenticated carrier may
reattach the same session, flow, and target within the configured retention
interval.

The exact bounded retry profile is specified in Section 15.

### 9.3 IP tunnel admission and ownership

`OPEN_IP_TUNNEL(tunnel_id)` attaches one authenticated carrier to a logical IP
tunnel. The server admits the request only when the carrier's authenticated
principal has an explicit allocation in that MPP inbound's address plan. It
replies with `IP_TUNNEL_READY(tunnel_id, mtu, addresses)` on that exact
attachment or `IP_TUNNEL_CLOSE(tunnel_id, POLICY_REJECTED)`.

An address plan contains server-owned IPv4 and/or IPv6 pools, the server's TUN
address in each enabled pool, and explicit principal-to-address allocations.
It MAY contain additional principal-owned prefixes for site routing. Pools and
prefixes are server configuration, not negotiated wire state. The server MUST
reject duplicate address ownership, cross-principal prefix overlap, an
allocation outside its pool, and any peer prefix containing a server address.
Credential rotation does not alter an allocation because ownership binds to
the authenticated principal, not to a credential ID or outer source address.

An MPP inbound admits at most one live logical IP tunnel for one principal.
Opening a different session or tunnel identity for that principal atomically
supersedes the previous attachment set. This is authenticated takeover for
restart and roaming; an outer source locator is neither consulted nor retained.

The ready address list contains at most one IPv4 and one IPv6 host address.
The receiver MUST NOT infer, publish, or install a route, DNS server, firewall
rule, or NAT rule from the ready frame. The MTU MUST be at least 576 and MUST
be at least 1280 when IPv6 is assigned. A client opens its packet device only
after this frame is accepted.

Every client-to-server packet MUST have a source address owned by the
authenticated principal. Every server-to-client packet MUST have a destination
address owned by that principal. The server drops a packet that fails parsing,
exceeds the negotiated MTU, or violates ownership. It MUST NOT use an outer
locator as peer identity and MUST NOT learn ownership from packet contents.

`IP_TUNNEL_CLOSE` removes only the tunnel attachment on the carrying carrier.
The logical tunnel remains available while another authenticated attachment
exists or can be established. Carrier loss has the same attachment effect
without requiring a close frame. A non-normal open rejection is local to that
exact carrier lifetime and MUST NOT be retried on the same carrier instance.
Lifecycle close delivery MUST NOT be discarded or blocked indefinitely behind
packet-payload queue pressure.

When the attachment set makes a true non-empty-to-empty transition, an endpoint
that retains the carrierless logical tunnel starts one absolute retention epoch
using `[session].retention_timeout_s`. A successful empty-to-non-empty
reattachment cancels that epoch. A failed, refused, duplicate, superseded, or
stale open or close does not start, restart, or extend it. If the deadline is
reached while the same principal, session, tunnel incarnation, retention epoch,
and empty attachment set remain current, the endpoint destroys that logical
tunnel. The server then releases the tunnel's retained authenticated-session
and principal-allocation ownership. A later attachment creates a new logical
incarnation through ordinary admission; it does not revive expired state.

### 9.4 IP packet delivery and carrier selection

`IP_PACKET(tunnel_id, packet_id, payload)` carries exactly one complete IPv4 or
IPv6 packet. `packet_id` is directional and monotonic within the logical
tunnel. It provides a bounded stale-handoff and duplicate-suppression identity;
it does not create MPP delivery acknowledgment, retransmission, ordering, or
flow control. The inner TTL or Hop Limit is forwarded unchanged.

On QUIC, `OPEN_IP_TUNNEL`, `IP_TUNNEL_READY`, and `IP_TUNNEL_CLOSE` use the
reliable request stream while `IP_PACKET` uses request-stream-associated QUIC
Datagrams and the bounded fragmentation envelope in Section 6.4. On TCP all
four frames use the carrier's ordered framing. TCP reliability therefore
applies to a TCP attachment; MPP MUST NOT add another retry or copy after the
frame is accepted by that carrier.

Each direction has one byte-bounded IP packet admission envelope shared by the
logical tunnel's attachments. Its bound MUST NOT be multiplied by attachment
count or derived from an application-stream record size. Packet lifecycle
commands use separate bounded headroom so packet pressure cannot prevent
attachment retirement or close processing.

Admission has exactly three outcomes:

- `Accepted`: the complete packet is retained until every byte has entered the
  selected carrier's final local queue;
- `Full`: the current packet is discarded before acceptance; and
- `Retired`: the exact carrier ceased to be usable before acceptance, so the
  sender MAY re-evaluate another eligible attachment once for that unaccepted
  packet.

An accepted packet MUST NOT later be displaced by a newer local packet. QUIC
therefore uses non-evicting native datagram admission: if its native send
buffer is full, the current IP packet is discarded and older queued packets
remain intact. TCP hands the frame to its existing bounded ordered carrier
queue. Recovery after either handoff belongs solely to the exact TCP or QUIC
transport. It does not create an MPP acknowledgment or authorize cross-carrier
retransmission.

Before the native QUIC datagram queue, an attachment retains at most the live
native QUIC congestion window of complete IP packets. This starts at QUIC's
initial flight, follows native path growth and contraction, and never exceeds
the shared directional byte envelope. TCP needs no duplicate handoff envelope
because its existing final ordered carrier queue performs admission. These are
packet-plane rules: they MUST NOT reuse or alter an application-stream record
count, reliable-stream window, or application-datagram admission rule.

TCP and QUIC attachments are equally eligible after authentication,
validation, readiness, usage, MTU, and queue admission. An implementation MUST
NOT select a carrier family from protocol name alone. Each direction applies
the structural policy tiers and its current implementation-defined advisory
rank independently. Native loss, congestion, queue state, and flow affinity
remain advisory observations and never replace native transport or structural
admission authority. A future allocator consuming the Section 10.2 component
may use only exact comparable pre-native queue work as `A`; that restriction
does not describe the current legacy rank.

The packet scheduler SHOULD retain a healthy exact-carrier binding for one
inner flow to avoid transport-damaging reordering. It MAY reselect immediately
after exact carrier failure, retirement, MTU incompatibility, or terminal queue
loss, and MAY reselect at a flowlet boundary derived from current transport
timing. A `Full` result drops the current packet, preserves the healthy flow
binding, and does not prove path failure or authorize a duplicate. Opposite
directions have independent affinity, so asymmetric carriers may be selected
independently. Direction-local packet-flow load MAY govern affinity activity,
flowlet reselection, and the current implementation-defined advisory rank. It
is not an input to the isolated Section 10.2 component. That evidence MUST age
with actual flow activity and MUST NOT be borrowed from
Product flow accounting. IP packet admission and its queue evidence are
independent of reliable-stream and application-datagram queues; changing them
MUST NOT change L4 proxy admission, retry, scheduling, or transport behavior.

## 10. Core Scheduling Requirements

### 10.1 Observe, decide, commit

One scheduling action is scoped to an exact logical output, attachment
incarnation, physical carrier instance, direction, command kind, and proposed
encoded MPP work. The scheduler evaluates an immutable observation and proposes
a finite order of actions. Before committing, the implementation
revalidates the exact identities, stream frontier, output-admission epoch,
command priority, work and any activation or rate-authority stamp on
which the proposal depends. A queued command requires its reservation.
A ready writer may claim prepared work directly in its current turn
without reserving a payload command slot. It charges the resulting frame
to the writer transaction. The accepted enqueue or direct claim and the
corresponding Product range ownership form one infallible publication.
A future consumer of Section 10.2 depends on its complete rate-authority
stamp. The current legacy rank retains its existing inputs.

An observation may contain:

- local carrier health and drain state;
- peer usage and local operator policy;
- RTT, RTT variation, and jitter;
- one typed directional service rate when available;
- MPP Data ACK progress;
- native and MPP queue and flight diagnostics;
- current demand; and
- evidence provenance and freshness.

The implementation MUST discard and recompute a proposal when any authority
that proposal depends on is stale. Replacing a depended-on rate inside an old
score is not revalidation. For the isolated Section 10.2 component, the
coherent timing tuple is frozen for one finite candidate evaluation; a future
consumer would use a later publication in its next pass without turning every
rank-only timing update into an Apply fence. The current legacy rank retains
its existing observation and commit fences.

A finite synchronous recovery query MAY share one lazily captured Native/health
observation across its candidate range evaluations. Its capture time and sampled
freshness remain unchanged. Independent health or control publication may still
advance during the query; this observation is advisory, not current commitment
authority. It MUST NOT survive into another query, an asynchronous wait, or final
writer Apply, which retains the ordinary current-authority checks.

Ranking is advisory. It cannot grant Product credit, queue capacity, native
send credit, path proof, lifecycle eligibility, or recovery authority. The
commit owner tries its captured finite action order until one exact reservation
succeeds or every structurally eligible action fails. The Section 10.2
component's `Unrankable` result and canonical fallback order constrain only a
future consumer of that component; the current legacy rank has no such result.
Failed and draining carriers, forbidden command classes, missing attachments,
exhausted configured resources, and failed exact reservations remain
structural ineligibility rather than score penalties.

Peer AVAILABLE versus BACKUP and local backup policy form the structural
regular-before-backup usage tier defined in Section 7.3. Reliable source
freshness may wrap that tier exactly as declared there. These are not numeric
timing penalties. Other explicit operator constraints such as control-only,
allow-bulk, or allow-datagrams are likewise structural. A policy described only
as costly or expensive MUST NOT be converted into an arbitrary RTT-, loss-, or
payload-scaled delay. A numeric/additive cost requires its own declared unit
and deterministic policy order; a categorical boolean such as `expensive`
instead requires the explicit tier in Section 7.3 and has no numeric unit.

### 10.2 Evidence provenance and advisory action-score component

Transport queue/flight and MPP queue/Data-ACK flight overlap in one delivery
pipeline. Sampled counters therefore cannot be added, maximized, divided by
flow count, or relabelled as one exact physical backlog. Product ownership,
bounded MPP queues, native flight, and native send capacity retain their own
owners and terminal rules.

This section defines a typed score for one exact action. Core Profile 9 does
not require the live candidate-order owner to consume this component, and this
component alone is not a sustained allocator. An implementation or future
profile that consumes it computes, at the Core millisecond service resolution:

    S_ms(a) = T_ms(a)
              + ceil(8000 * (A_bytes(a) + M_bytes(a)) / C_bps(a))

where:

- T(a) is a nonnegative duration-valued propagation projection for the exact
  action direction;
- M(a) is the canonical pre-native Core work of one unsplit logical action:
  the 10-byte MPTF header plus its declared fields and Product payload,
  excluding carrier-specific re-recording, native framing, headers, and
  retransmission;
- A(a) is exact local pre-native predecessor work in the same byte unit,
  ending when that work is handed to the native transport; and
- C(a) is a positive finite directional service rate in normalized-MPP bits
  per second whose scope includes that exact action.

The factor 8000 is exactly 8 bits per byte times 1000 milliseconds per second;
it is not a policy constant. Only the positive service duration is rounded
upward to a whole millisecond. T retains its validated duration precision.
Every addition, multiplication, division, and duration conversion is checked.
An unrepresentable score is unrankable rather than saturated into a win. A, M,
and C MUST name the same direction and declared work domain. If comparable A
cannot be proved for every candidate in one comparison, the formula without A,
equivalently `A_bytes = 0` uniformly, remains a valid score for one already
chosen action; a missing A on one candidate MUST NOT be interpreted as observed
zero. Missing evidence is not measured zero.

Uniform omission does not make the one-action score a sustained allocator.
With fixed observations and action size, repeated minimization selects the
same score winner; the canonical identity key only makes that static result
deterministic. A bounded writer slot does not supply allocation history because
it can reopen after native buffer acceptance, before native or MPP
acknowledgment, and the same winner can refill it.

This Core revision therefore defines the formula only as a finite-candidate
component when comparable A is absent; it makes no fairness or aggregate-
capacity claim for repeated uniform-`A=0` dispatch. A future profile making
such a claim must specify its allocation owner and bounded exploration. That
owner must make reservations atomic across logical streams sharing one
physical carrier and original-sender direction, align remaining-work lifetime
with the service boundary represented by its rate, and preserve subordinate
stream readiness. It cannot relabel native write/flush as network service,
shrink a configured high-BDP resource queue to manufacture spillover, or
interpret the canonical tie key as fairness state. A carrier known to share a
saturated bottleneck may legitimately provide no marginal service; bounded
exploration is required only while that marginal opportunity remains unknown.

For TCP, a socket RTT ends at the transport peer, which may be a terminating
relay. MPP completion ranking and Data-ACK recovery MUST instead use locally
correlated authenticated exchanges on the exact MPP carrier, or the declared
startup timing when no fresh peer observation exists. Generic Product-open
elapsed time can include destination work; a Data ACK can return over another
carrier. Neither is a same-carrier RTT sample. Native timing remains authoritative
for native transport shape and diagnostics. Native QUIC timing reaches its
cryptographically authenticated QUIC endpoint and retains its transport scope.
A fresh QUIC estimator can already have a nonzero startup RTT. Record
whether the estimator has obtained a real sample in the same active-path
observation as its RTT and variation. A startup value may price an offer.
It cannot establish observed timing, even if a previous path on the
connection had samples. The first actual sample establishes timing even
when both numbers equal the startup pair. A restored estimator retains
its own observation history.

TCP peer SRTT and RTT variation form one estimator: the first sample initializes
SRTT to the sample and variation to half that sample. Subsequent
rounds use the RFC 6298 paired update (alpha 1/8, beta 1/4, variation
using the previous SRTT). Multiple connections can elicit overlapping
exchanges on a single FIFO. A burst of replies can describe one delay.
As discussed in RFC 6298 Section 3 and RFC 7323 Section 4.2, giving each
reply a full update would shorten the estimator's history.

The reference estimator takes one update from the first valid exchange
that began at or after the completion used for its preceding update.
A later reply that was already in flight cannot advance this boundary.
Record the latest actual measurement, observation time and source even
when the pair remains unchanged. Process every individual proof and
receipt under its existing identity.

The first steady heartbeat or path proof replaces the readiness
estimate so admission delay does not affect steady timing. After one
configured heartbeat interval plus its timeout without a sample,
ranking uses the startup prior and
the next accepted exchange restarts the estimator. Also restart the
pair when its last contributing exchange has aged beyond that same
horizon. The last diagnostic sample keeps its original observation
time and source even when stale. Peer timing does
not change immutable Product assignment epochs, ownership, credit or native
write admission. Product delivery-rate epochs freeze their existing three-PTO
freshness horizon using peer timing; native rate epochs retain native timing.
Later timing samples cannot extend either epoch's already stored deadline.
No one-way-delay measurement is inferred from these exchanges.

Timing is projected at the producer boundary. A path's transport and MPP-peer
views MUST remain distinct immutable values; selecting peer timing MUST NOT
rewrite a native snapshot. Startup versus observed evidence travels with the
selected value, so native availability cannot remove a peer startup floor.
Completion consumers receive only the upstream-selected peer timing, service
rate, and relevant work. They have no access to native RTT, native pacing, or
diagnostic rate alternatives. Product outputs hold read-only access to their
physical carrier's peer estimator; authenticated carrier owners alone record
exchanges. Product flight/reorder geometry uses peer timing, while native
buffer admission and native rate epochs continue to use native timing.

The current Core profile has no synchronized one-way-delay authority. Its live timing input is
therefore one exact local tuple `(timing epoch, validated RTT, optional J)`
bound to the carrier instance and original-sender direction. It projects
`T = validated RTT / 2`. When J is present it MUST come from that same tuple; a
newer RTT cannot be combined with an older, configured, or differently scoped
J. Missing variation does not discard an otherwise valid scoped RTT, does not
mean measured zero, and does not authorize borrowing variation from another
source. In particular, absence of native RTT variation on a platform does not
change the independent authenticated peer estimator. Before a valid live RTT exists, the immutable
configured startup tuple is used, with the portable Section 15.1 values for
omitted fields. NaN, infinity, negative input, a scope mismatch, or an
unrepresentable present duration rejects that raw live publication rather than
clamping or combining it. Rejection does not replace a previously accepted
live tuple; when none exists, a valid exact-scope startup tuple is the fallback.
Only an action with no representable effective timing tuple is unrankable. The
timing tuple's provenance is checked when the immutable observation is
constructed and the tuple remains frozen through that finite candidate pass.
It is not an independent commit authority and MUST NOT be repurposed as a
high-frequency Apply fence. The directional rate-authority stamp and all
structural/Product/native reservation fences remain independently revalidated.

For the ordinary Core data actions with payload length `p`, canonical work is:

    STREAM_DATA:   M_bytes = p + 30
    IP_PACKET:     M_bytes = p + 30
    DATAGRAM_DATA: M_bytes = p + 34

The first two add the 10-byte MPTF header, two `u64` identities, and one `u32`
payload length. `DATAGRAM_DATA` additionally carries the `u32` TTL. Each value
MUST be constructed by an action-specific checked type; a caller MUST NOT pass
raw Product payload bytes or substitute a projected bulk horizon. Other frame
kinds require their own complete transaction model before they can claim an
exact Section 10.2 rank. In particular, path/open acquisition may project
future demand but is not an ordinary data action, and an advisory score alone
does not prove that a datagram meets a TTL or delivery deadline.

This normalized work boundary is intentionally carrier-neutral. If a carrier
adapter later splits or re-records the logical action, those additional MPTF
records and their native presentation overhead do not change M. A carrier-
specific physical-byte score would require a separately proven attributed
conversion and MUST NOT be silently substituted for this nominal Core domain.

Before a finite typed C exists, an Unknown startup rate uses the portable C_0
prior defined in Section 15.1. Explicit Unlimited is an ordering-only startup
sentinel: its service-duration term is defined as zero, so its startup score is
T(a). Unlimited is not a numeric C, cannot be combined with a measured rate,
and grants no Product bytes, native send credit, pacing, window, or capacity.
The first accepted Valid NativeOperational publication replaces either startup
basis for that activation.

A excludes Product or Data-ACK flight, native flight, native retransmission,
loss, confidence, active-flow count, and health labels. C MUST NOT be divided
by active-flow count, multiplied by path or flow count, or combined with an
independent rate by addition. A Product per-flow completion rate cannot be
silently compared as physical-carrier capacity; a physical-carrier rate cannot
be silently relabelled as one flow's guaranteed share. The rate-source contract
must state the comparison scope, normalized work projection, activation
identity, and freshness.

Loss, ECN, confidence, freshness, application-limited state, and Suspect may
determine whether a typed observation is valid or may trigger reconsideration,
but they do not add independent time to S. In particular, a Suspect label alone
cannot override a finite current typed rank. Native controller and exact
reservation state continue to constrain actual transmission.

A future profile that consumes this component and claims a finite candidate
order MUST use the complete exact action identity from Section 10.1 for equal
scores as a canonical lexicographic key, ordered by logical output identity, physical
carrier instance, attachment incarnation where applicable, original-sender
direction, command kind, and exact proposed Product/command identity. A bare
reusable PathId, configured vector position, cyclic cursor, and input order are
insufficient. This key is only deterministic ordering and conveys no topology
or capacity. Equal S uses this key in the canonical base order when no exact
incumbent is retained; the one incumbent promotion below is the only explicit
exception and does not reorder the remaining candidates.

Within one unchanged structural tier, rankable actions precede unrankable
actions. A rankable challenger displaces an unrankable incumbent; an
unrankable challenger never displaces a rankable incumbent; if both are
unrankable the canonical key orders them. Unrankability never changes
structural eligibility or suppresses an exact commit attempt.

Path retention uses a duration-valued uncertainty `U` separate from `S`. For a
rankable action `a`, let optional `J(a)` be a present nonnegative jitter value
from the same exact action, direction, and timing epoch as `T(a)`. A present
configured value is used with the startup RTT before live timing exists. Then:

    J present: U(a) = max(J(a), 1 ms)
    J absent:  U(a) = 1 ms

The absent case is a policy/timer-resolution floor, not measured zero.

`U` MUST NOT participate in a general sort comparator: its pair-dependent
relation need not be transitive across three candidates. That future consumer first
builds the canonical base order by structural tier, rankability, S, the
conditional evidence-free configured-order coordinate, and the complete
action key. If the exact incumbent is still eligible in the base-best
challenger's structural tier, it is compared only with that challenger.
Rankable challenger `c` displaces rankable incumbent `i` only when
`S(i) - S(c) > U(i) + U(c)`. Equality retains the incumbent. A rankable
challenger displaces an unrankable incumbent; an unrankable challenger does not
displace a rankable incumbent; two unrankable actions use the base order.

For such a consumer, when displacement fails, the incumbent is promoted to the first attempt and
all other candidates remain in canonical base order. If the incumbent's exact
commit fails, the owner continues that unmodified base order; retention cannot
hide the challenger or terminate fallback. A better structural tier appearing,
or the incumbent becoming structurally ineligible, is not gated by numeric
uncertainty. Jitter is not a statistical rate-confidence interval and does not
prove that an estimated percentage difference is significant. Rate confidence
may validate the typed `C`; it does not contribute to `U`. A percentage such
as ten percent is a validation comparison band or operator hint, never a hidden
path-swap threshold.

The formula is an advisory local-service coordinate, not an end-to-end
application-completion estimate or the shipped sustained allocation policy. It
proves monotonic response to lower T or A and higher C, and no intentional
double counting of the excluded stages. With the conditional consumer rules
above it also defines deterministic finite ordering. It does not prove receiver
completion, independent bottlenecks, finite native service, restart-free
recovery, fair sustained allocation, aggregate service, or superiority to a
baseline.

#### 10.2.1 NativeOperational rate authority

The authority reducer and activation fences in this subsection are live Core
requirements independently of whether the Section 10.2 score component is
consumed. They feed the typed sidecar and its legacy compatibility projection;
they do not by themselves install the future sustained allocator.

One exact (carrier instance, original-sender direction) owns one persistent
native scheduling-rate reducer. A native transport rate is authoritative only
through a named adapter that exports the current positive, finite, gain-free
operational bandwidth used by that same controller's live send model. This
value is denoted `B_op`. For the QuinnBbr3NativeOperationalV1 adapter it is
min(max_bw, bw_shortterm). A gain-scaled pacing rate, detached ACK-window
estimate, peer metric, Product-goodput estimate, or configured path count is
not that value.

The adapter exports one coherent observation:

```text
(E_N, I_N, kind, rate)

kind = Absent                    # no rate is present
     | Valid                     # rate = positive finite B_op
```

`Absent` is no authority event for an already initialized activation: it does
not clear a retained valid value or restore a startup prior. A new activation
with `Absent` retains only its own configured startup prior until its first
`Valid(B_op)` observation.

The transport owner publishes two distinct checked identities:

- E_N, the strictly increasing active-source activation serial; and
- I_N, the immutable controller identity within one E_N.

Every installation and every restoration of an active native PathData or
controller advances E_N, including restoration of the same object or identity.
A locator-only change that retains the exact active controller retains E_N. A
valid history may therefore be:

    (E1, I_N=A) -> (E2, I_N=B) -> (E3, I_N=A)

A proposal carrying E1 or E2 is stale after E3; equality of I_N cannot revive
it. Exhaustion fails closed without wrap or reuse.

The central reducer owns a separate checked, nonzero, non-reused revision G.
One accepted semantic change of active source, authority basis, or
NativeOperational rate advances G exactly once; an exact repetition is a no-op.
A scheduling snapshot contains the immutable reducer scope, E_N, I_N,
authority basis, normalized rate, and G. Every consumer revalidates the complete
stamp.

The current (E_N, I_N, kind, rate) MUST be read atomically from one active
native controller snapshot. Publication uses capture, coherent read, and compare-
apply against the captured G, followed by a current-E_N check. A failed
comparison discards the whole observation and rereads; it cannot pair a rate
from one activation with a later identity. Same-activation publishers are
serialized or compare-and-swap their complete captured stamp.

A transport activation switch publishes a durable wake atomically with the new
active pointer and E_N. Wakes may coalesce only to the then-current activation.
A central consumer that still names an earlier E_N parks or recomputes; it
cannot use predecessor authority on the successor activation. A briefly
published predecessor observation racing a later switch is unconsumable
because precommit also compares current transport E_N.

The successful final complete-stamp comparison and authority-dependent
ownership/enqueue commit MUST have one linearization order with native active-
pointer switching. An implementation may hold the switch fence through commit
or carry E_N into the native writer, which rejects it before ownership transfer
when it no longer names the current activation. A check followed by an unfenced
gap before commit is not precommit revalidation.

A configured initial rate is a sender-local startup prior for a fresh
activation before its first valid NativeOperational publication.
`[flow].initial_rate_mbps` supplies the optional default for every local MPP
TCP and QUIC path; it is a positive whole decimal-Mbit/s integer. An explicit
path `initial-rate-bps`, `initial-rate-kbps`, or `initial-rate-mbps` value
overrides it;
`initial-rate=unknown` explicitly suppresses it, and
`initial-rate=unlimited` selects the unbounded hint form. A path URI contains
at most one of those rate forms. Every numeric form is a positive integer and
its scaling MUST fit in `u64` bits per second. Omission at both scopes means
Unknown. The resolved prior is endpoint-local and is neither serialized nor
inferred for the peer: a client outbound controls client-to-server scheduling,
and a server inbound controls server-to-client scheduling.

On TCP the value is only an MPP scheduling prior and does not change native TCP
congestion control. On QUIC, a finite rate `R` and configured initial RTT `T`
(333 ms when omitted) use `MDS`, the maximum QUIC datagram size at controller
construction, and `IW10 = min(10*MDS, max(2*MDS, 14,720))` bytes, the RFC 9002
initial congestion window. They set the native initial window target to
`max(IW10, ceil(R*T/8))` bytes and the initial pacing target to `ceil(R/8)`
bytes per second. The configured targets seed neither BBR
bandwidth nor `max_bw` and do not otherwise change Quinn's controller model.
Configuration MUST reject a finite QUIC pair unless
`ceil(R/8) <= 2^53` bytes per second and
`ceil(R*T/8) <= u64::MAX`; it cannot round or saturate those targets silently.
This QUIC constraint does not apply to a TCP-only finite prior. Unknown and
Unlimited preserve the native BBR3 startup defaults.

For a finite QUIC prior, MPP retains that prior as scheduling authority until
the exact post-authentication native controller has supplied valid Data-space,
non-application-limited evidence in two distinct packet-timed source rounds.
The first Data-space packet after the local post-authentication
application-ready boundary fixes the packet-number floor. Pre-ready,
pre-floor, stale-revision, wrong-space, invalid, zero, unrepresentable,
application-limited, absent, and same-round records are no-ops. A fresh native
controller obtains a fresh floor; a retained clone or rollback retains its
handoff state. This qualification changes only which rate basis MPP projects;
native BBR consumes its evidence and controls window, pacing, loss, and
recovery throughout. Unknown and Unlimited bypass the qualification gate. The
first qualifying valid publication changes the MPP basis; later missing polls
or idleness do not restore the prior or erase a retained valid value. Explicit
structural invalidation is a separate fenced command, not a numeric sample. It
removes the invalid authority or terminalizes the exact carrier according to
the adapter contract; it cannot silently create a different rate source.

The adapter contract declares its carrier/direction scope, unit conversion,
activation and rollback behavior, application-limited rules, publication wake,
structural invalidation, exhaustion behavior, and finite stable-activation
publication bound `D_pub` within a declared environment that includes bounded
fair coordinator service. If one complete
`(E_N, I_N, kind, rate)` observation remains current for `D_pub`, every live
central consumer MUST receive that observation's authority revision within
`D_pub`. A faster activation or observation change waives only that
conditional deadline; it never waives the immediate current-`E_N` precommit
fence. The adapter MUST have
deterministic tests for install, restore,
same-identity clone, delayed predecessor rejection, capture/read/compare races,
wake publication, invalidation, and checked exhaustion. These obligations prove
authority chronology only; they are not a throughput theorem.

Other typed sources may be used only under their own declared scope and
freshness. A configured rate is a prior, a Product delivery rate is Product
evidence, and a TCP capacity receipt is a bounded measurement. None may be
merged with NativeOperational authority by taking an unqualified maximum.
Peer PATH_METRICS is detached diagnostic evidence and cannot serialize or
replace a local native-controller lifetime.

A stream grant MUST NOT depend on finding a second command slot for
diagnostics. The TCP writer supplies one current, instance-scoped
measurement in its existing opening prelude. The accepted stream returns
directly to the opener. QUIC may offer a current measurement on the
accepted stream, omitting the sample under queue pressure or on instance
replacement. This never masks a terminal result or changes reliable
control obligations. A client-to-server diagnostic can appear in the
carrier inventory but cannot update server-to-client response prices,
invalidate their evidence, evict a response observation needed for
later attachments or wake every response on the session. A report
naming another transport supplies no evidence for the receiving
carrier.

Native ACK evidence may establish native transport service within its carrier.
Only unambiguous MPP Data ACK coverage establishes unique Product delivery on
an output. Data ACK coverage of duplicated bytes MUST NOT be attributed to
either copy. A locator, interface, address, route, carrier family, or configured
path count establishes neither capacity nor bottleneck identity.

### 10.3 Native congestion control and MPP supply

Native TCP and QUIC own their congestion windows, native packet pacing and
retransmission. RTT, loss, ECN, jitter, queue, flight, pacing and delivery
observations MAY affect advisory ranking, typed-evidence validity, diagnostics,
and application record or batch size. MPP MUST NOT use those observations to:

- maintain an independent loss- or ECN-driven native congestion window;
- install a native-packet pacer;
- replace native retransmission; or
- make a native controller's packet-loss decision.

Core Profile 9 additionally restricts prepared TCP supply using the exact
ordered MPP peer-prefix account in Section 15.1.2. This adaptive payload-flight
limit can defer a prepared acquisition that native admission would otherwise
accept. It is an additional MPP feedback restriction, with its own measurement,
adaptation and pause costs; it is not equivalent to native backpressure and
cannot infer congestion or a shared bottleneck from a terminating proxy's ACK.
Its evidence, custody, exceptional recovery and bounds are explicitly defined
there. No other controller or implicit rate-derived admission is authorized.

The output carrying the contiguous stream frontier remains bounded by shared
MPP credit, enqueue capacity, configured Product resources, the applicable
peer-prefix supply condition, and its native controller. Additional-output
placement and repair retain their exact Product identity and Section 15 bounds.

### 10.4 Bounded work and fairness

At a serialized Product relay, incoming frames, queued transmission work, and
local source reads are independent service classes. Continuously ready work
in each class MUST receive fair opportunities within the existing finite
handler quanta and resource authorities. A replenished input queue MUST NOT
require drain-to-empty before source or sender service. A resource-eligible
but pending source read MUST NOT prevent ready input from being polled.
Synchronously ready MPP work MUST preserve the executor's cooperative service
boundary; selecting it cannot bypass a required yield from an input or I/O
resource. Fair class order alone does not ensure other actors make progress.
Already applied ACK, credit, lifecycle and terminal state informs every new
commitment; input retains FIFO and exact-incarnation validation. This does not
impose a total arrival order across independent carriers or permit bypassing
native precommit checks. A selected partial native or local write retains its
existing ownership and recovery obligations. Product actor service is distinct
from the final carrier writer's dependency and class priority below: control
priority there is not a blanket veto on the other Product direction here.

When TCP cannot accept a prepared source because its physical writer
or shared peer service is full, the writer retains the relative order of
waiting notices within each class. At the next handoff it MUST consider
the oldest live refusal of the selected class before newer prepared work
in that class. A notice retains only weak identity. It grants no payload,
credit or reservation, and releases any exclusive nomination or recovery
watch to its siblings at refusal. A later selection revalidates the
attachment, lifetime, native authority and Product state. A source
blocked on its own policy or credit waits independently. Control,
retirement and repair keep their normal precedence. This order applies
at the writer, including command service following input. It guarantees
opportunities on a progressing writer, without promising equal rates
across applications or overriding a failed carrier.

A bounded lane for admitted Control frames follows lifecycle work
and precedes real-time and latency payload. It uses the same item
limit as each ordinary channel. It grants no payload capacity.
A real-time datagram close follows its ordered data. Explicitly
ordered actions still follow their prerequisites. A feedback batch can
take its next control head but leaves prepared notices and repairs for
arbitration after the write. Before another reservation in a class can
consume every newly available slot, its older queued waiters must get
an opportunity to register. Return a queue slot even for a notice that
never produces a payload. Cancellation returns its permit before waking
another writer. This slot and the outstanding byte charge are separate.

A native handoff check is reusable only for the first selected
command at the matching published writer turn. Even an idle turn
does not by itself establish current native writability. Publish
the latest physical position before arbitration after deferred input,
and the received peer prefix before post-input work. Neither a stale
native permit nor an earlier FIFO position can cross a writer transaction.

A path measurement MUST remain available to the next service decision.
Concurrent publications advance the observed revision atomically, even
while a writer is between observing the revision and subscribing.
A server relay waiting only for input need not re-enter service on every
measurement. This applies when the local read is eligible, no response
is queued or outstanding and no feedback, output capacity or delivery
work needs attention. Stream changes MUST remain observable across this
wait, including changes just before it begins. Writers with work retain
their ordinary measurement subscriptions. Input, credit, lifecycle and
recovery deadlines remain independent.

A selected Input turn MAY service an ordered sequence of that stream's
`STREAM_ACK` and `STREAM_MAX_DATA` under one synchronous Product ownership
guard. Additional dequeue attempts MUST be bounded by one ready-item count
captured at entry, without waiting or replenishing that budget. This freezes
the count, not the contents of independently updated credit state; the existing
input service order still applies. Every ACK remains a separate fully validated
transaction, including receipt release, copy attribution and qualification,
sampling, scoped gap evidence, pruning and progress. MAX applies only actual
received credit. No ACK is merged or omitted. Any other frame, stream mismatch
or error ends the sequence without overtaking or losing that boundary; an
invalid ACK changes none of its state and does not undo preceding valid
transactions. On a fatal feedback error, terminal cleanup MUST revoke new
prepared claims before the guard is released; no final recovery discovery is
required for that terminating owner.

On successful completion of such a quantum, required fresh ACK-gap recovery
discovery MUST follow its feedback applications before queue-dependent
prepared-source publication, FIN eligibility decisions, or release of the
Product guard. Existing writer notices can act upon unlock, so postponing
publication alone is not that fence.
No guard spans an await, and no selected partial write is preempted to collect
feedback. Subsequent service retains fair class and executor boundaries and
independent capacity, model, membership and deadline wakes. No target authority
is retained across turns or native precommit validation bypassed. The finite
critical section may change sampling times and ACK/commit interleaving; it
preserves individual transactions, not their former timing, and establishes no
wall-clock service bound.

All MPP-owned scheduling, retention, reinjection, measurement, queue, and
diagnostic allocations MUST have byte and item bounds plus one exact
cancellation or terminal owner. A time bound is REQUIRED only where this RFC
defines a timer or absolute retention lifetime. Native-owned reliable debt has
no finite service-time guarantee while its native transport remains live.
Cancellation MUST reconcile each queue reservation, Product flight,
measurement ticket, load lease, and registry entry exactly once.

The shared reliable source-byte envelope charges unique bytes before a local
read and retains that charge through queued, prepared, flight and reinjection
ownership until Data ACK or exact terminal cleanup releases it. Moving or copying
those bytes does not grant more unique-source capacity. That byte bound alone
does not provide admission fairness: waking a reader does not reserve capacity
for it, and a releasing actor can otherwise reclaim every release before another
eligible actor runs.

The source read ceiling and an admitted grant are upper bounds, not required read
sizes. A reusable source buffer MUST consume its existing spare backing before
allocating a replacement, including when a supplied socket returns short reads.
Refill occurs only after that spare capacity is exhausted, using the caller's
existing source-read maximum before shared reservation. A partial grant controls
permission to read, not the size of the next backing allocation: choosing backing
from a small grant can truncate subsequent larger grants and repeatedly require
short reads, refunds and new admission turns. The local read remains bounded by
the actual grant; a shorter read at a backing boundary refunds unused capacity
through the ordinary permit. A local read which returns Pending owns
no bytes. Its complete grant MUST return to the session before suspension.
On a later wake it participates in ordinary grant order again. A request
still awaiting capacity keeps its existing cancellation and age rules.
This preserves shared, zero-copy payload ownership without repeatedly pinning
mostly unused old allocations. It can require an additional read/admission turn
at a backing boundary, and the larger partially filled backing per source is a
resource cost within the same arbitration and unique-byte envelope. Unique bytes
still differ from physical allocation capacity: an outstanding slice after partial ACK can pin an
otherwise consumed backing allocation, and each live source retains its current
buffer. Repair item/lifetime bounds and measured resource behavior still apply.

Among currently pending source reservations, the oldest unsatisfied request MUST
own the next positive grant. The grant is the smaller of currently available
capacity and that request's current positive maximum; admission MUST NOT wait for
the whole maximum while a smaller positive grant is available. Ordinary and
opportunistic reads share this arbitration. An assigned grant is immediately
charged to the same session envelope and cannot be stolen before its owner runs.
Only owners of actual grants need a capacity wake.

Cancelling a pending reservation withdraws its active registration and refunds any
assigned but unconsumed grant exactly once. The source retains only its order
identity across a losing input/control select while its demand remains eligible;
on re-entry it joins active arbitration with that identity and its current maximum.
A dormant identity reserves no bytes or admission turn and blocks no active reader.
Ineligibility or owner destruction withdraws the old demand. Consuming a grant
completes that admission turn, even if the following local read is partial or
cancelled; existing read-permit cleanup returns unused bytes. No admission turn
spans actual source I/O or an independently selected target write.

This is an explicit shared-resource policy revision, distinct from executor and
per-relay service-class fairness. Active requests use bounded per-source state and
ordered insertion/removal; grant and cancellation cost grows logarithmically with
pending demand rather than broadcasting each release to every source. A release
assigning k grants can perform k ordered removals and k wakes in one synchronous
turn; this concurrency cost requires resource validation. Uncontended admission
remains constant work. Assigned bytes can remain unavailable until their
owner is polled or cancelled, within the unchanged byte envelope. There is no
wall-clock service guarantee without capacity release, runnable owners and actual
source supply, and no proportional flow cap, new timer or native congestion policy.

Session admission and application demand are different observations.
Releasing a grant, a positive Data ACK, a waiting reader or an expired
deadline is not new application demand. A continuously ready source,
however, can be limited to small grants taken immediately by a writer.
In that case a single queue snapshot can miss its entire backlog.

For each local send direction retain the consecutive bytes from actual
reads that consumed their entire session grant while the grant was
smaller than the requested read. An unconstrained grant, a partial read,
a local read returning Pending, EOF, an error or the end of the demand
episode clears this observation. Waiting solely for shared space supplies
no new evidence. A subsequent positive source advance can satisfy the
same buffered-demand test as queued unsent bytes using this count instead.
Keep the existing minimum of a local opening window of such evidence
(bounded by the source buffer) and the existing cumulative demand required
to open an additional path. Never add the two overlapping observations.
They cannot create new credit or promote another direction or a future
episode. This permits prompt promotion of a continuously reading sender
even when only small pieces of the shared budget become available.

For an ordinary QUIC stream, the opening class initializes the priority
of that send direction. A committed Original MUST use the class of its
accepted work at the native writer. A class change takes effect before
submitting that data to QUIC. The next native scheduling decision can
therefore serve competing bulk streams at equal priority regardless of
their opening order. A refused offer, repeated OPEN or feedback on the
same FIFO MUST NOT give ordinary bulk a new priority.

An independent repair stream provides a different byte order. Its opening
preface is Control. Each admitted repeat MUST carry its effective payload
class through the repair queue. Apply that class to the native stream before
submitting the repeat. This preserves prompt interactive repair. A bulk
repeat can still bypass an earlier gap on its own Original stream, but
cannot use strict priority to starve unrelated bulk Originals or prevent
the packetization needed for their next turn (Section 15.1.1). The
transport schedules streams, so a change can affect bytes still pending
on that stream. Byte order and constructed packets are unchanged.

The final carrier writer preserves dependency and class boundaries while work
remains MPP-owned. At every command-selection boundary it serves
dependency-ready Control, lifecycle, and Data ACK work first, then Realtime and
Latency work, due cause-bounded recovery, ordinary Throughput, and optional
repair. It re-enters arbitration after each selected command; it need not wait
for native delivery or acknowledgment and therefore imposes no one-frame
stop-and-wait. Native-capacity release exposes pending higher-class work before
another lower-class command is handed off. Priority MUST NOT overtake an
earlier protocol prerequisite.

For a multiplexed TCP writer with native unsent-buffer admission support,
imminent Original ownership additionally requires a fresh native writable
opportunity. Structural actor idleness alone MUST NOT authorize that claim.
While unavailable, the source remains unclaimed and eligible on other writers;
one exact-carrier native wake returns through normal class arbitration. Waiting
for this opportunity MUST NOT park input, cancellation or lifecycle service, or
retain a selected bulk notice ahead of newly ready higher-class work. Cached
writable notifications may be spurious and MUST be revalidated without polling
timers or busy retries. A writable opportunity is not a complete-frame
reservation: the existing single partial protected transaction still completes
or terminates without interleaving or replay.

An unsent refill reserve is distinct from native congestion flight, total socket
memory and shared Product credit. It MAY bound how much future service loses
MPP arbitration, but MUST NOT become another congestion window, pacer or ACK
stop-and-wait. Its refill/wake and packetization costs require practical
validation; a smaller reserve is not intrinsically better. Unsupported native
capability retains the structural-only handoff contract explicitly, not invented
zero queue or measured native readiness.

A low-water writable predicate supplies an upper bound on unsent inventory, not
a minimum inventory remaining when the writer runs. Native packet batches and
work between wake and write can drain it further. Dividing the threshold by a
pacing rate therefore does not establish a refill time allowance or continuous
native supply. The ownership and arbitration contract requires no such guarantee.

This priority cannot preempt bytes already accepted by a shared TCP socket,
QUIC stream, kernel queue, or other native FIFO. No lower-class command still
owned by MPP may be selected ahead of dependency-ready higher-class work, but
the latter may wait behind bounded mandatory MPP predecessors and bounded
already-native debt. Core states no finite time bound for native debt at zero
service. Within one class, positive quanta from continuously ready streams
receive weakly fair turns and a blocked stream owns no writer turn. Persistent
higher-priority overload may starve lower classes; Core makes no contrary
capacity claim.

MPP does not claim RFC 6356 coupled fairness. Each carrier remains subject to
its native controller and the network's treatment of that independent
connection.

## 11. Measurement and Diagnostic Extensions

### 11.1 Path metrics

`PATH_METRICS` carries direction-scoped diagnostic fields:

```text
path_id:u16, underlay:u8, direction:u8, metric_epoch:u64,
metric_age_us:u32, rate_valid_for_us:u64, rate_observed:u8,
srtt_us:u32, rttvar_us:u32, jitter_us:u32,
delivery_rate_bps:u64, pacing_rate_bps:u64, pacing_rate_observed:u8,
loss_ppm:u32, ecn_ppm:u32,
loss_observed:u8, ecn_observed:u8, bytes_in_flight_observed:u8,
queue_observed:u8, bytes_in_flight:u64, queue_bytes:u64,
inflight_limit_bytes:u64, inflight_hi_bytes:u64, confidence_ppm:u32,
app_limited:u8, has_ack_derived_data_sample:u8, data_sample_count:u32,
data_sample_bytes:u64, approximate_metrics:u8
```

The trailing `approximate_metrics` byte is a diagnostic provenance bitmask:
`0x01` (`APPROXIMATE_RATE`) marks a substituted delivery-rate estimate,
`0x02` (`APPROXIMATE_PACING`) marks a substituted pacing-rate estimate,
`0x04` (`APPROXIMATE_LOSS`) marks a substituted loss estimate, and `0x08`
(`APPROXIMATE_QUALITY`) marks an approximate delivery-quality interpretation
associated with a substituted rate. The current Windows TCP fallback sets
`APPROXIMATE_RATE | APPROXIMATE_QUALITY` for its transmitted-byte rate
estimate, `APPROXIMATE_PACING` for its flight/RTT pacing estimate, and
`APPROXIMATE_LOSS` for its retransmission estimate. Unknown bits are invalid.
These bits are advisory provenance only: they never grant scheduling, delivery,
admission, liveness, or native-controller authority. A zero mask asserts no
substitute provenance; it does not turn an absent metric into measured zero.

The fixed `PATH_METRICS` record is 117 bytes. Offsets 24, 53, 64, and 65 from
the record start are respectively `rate_observed`, `pacing_rate_observed`,
`bytes_in_flight_observed`, and `queue_observed`; the corresponding flight and
queue 64-bit values begin at offsets 66 and 74. A peer-status path entry is
exactly `state:u8`, then `usage:u8`, then the 117-byte `PATH_METRICS` record,
then the 25-byte native delivery counter defined below: 144 bytes total.

The native delivery counter is `direction:u8, epoch:u64, sampled_at_us:u64,
acked_bytes:u64`. Direction zero means absence and MUST have all three
integers zero. Directions 1 (C→S) and 2 (S→C) identify the native sender;
a present zero byte count is measured zero. Epoch is an opaque counter-owner
identity, not a capacity epoch or a timestamp. `sampled_at_us` is elapsed
monotonic time within that owner. A replaced/reset byte counter MUST start a
new epoch. Counter values are exact cumulative native acknowledged bytes,
including transport accounting overhead, not unique Product goodput.
Comparable observations require equal owner and direction, advancing sample
time and nondecreasing bytes. Repeated snapshots MUST NOT refresh measured
delivery or create a new interval. Unavailable observations MUST NOT be
substituted with zero. These counters are diagnostic only: they MUST NOT
grant scheduling, congestion-control, admission or liveness authority.

Metrics are advisory and scoped to the authenticated carrier instance and
direction. `bytes_in_flight_observed` and `queue_observed` independently state
whether their corresponding numeric field is an actual observation; a true
flag with numeric zero means observed zero, while a false flag means unknown.
An endpoint MUST NOT interpret a queue or flight value whose corresponding
flag is false as measured zero, native debt, native credit, or scheduling
authority.
`metric_age_us` is the saturating diagnostic age of the selected rate sample.
`rate_valid_for_us` is the remaining receiver-relative diagnostic freshness
budget advertised with this record. A producer MUST derive it from the selected
sample's immutable freshness deadline, and every retained or forwarded copy
MUST only reduce it by local residence; it MUST NOT reconstruct or refresh the
budget from later RTT, RTT-variation, pacing, or application-limited shape.
A canonical value is at most `64,424,584,425` microseconds, the three-PTO
freshness budget obtained from the largest representable `srtt_us` and
`rttvar_us`; a decoder MUST reject a larger value and a local producer MUST cap
its value at this bound.
A zero budget marks the rate, pacing, and confidence stale while the raw
numeric values may remain diagnostic. Because endpoints do not share a
monotonic clock, this field is a remaining diagnostic horizon beginning at receipt,
not a cross-host absolute deadline; transport time cannot increase the
advertised duration.

The management projection exposes `loss_age_ms` and `ecn_age_ms` when the
local carrier has an actual native observation clock for those values. A
partial same-carrier poll that reports no loss or ECN value retains the
previous value and its observation age; a native carrier epoch reset clears
both. These fields are diagnostic freshness metadata and do not grant
scheduling, recovery, or Product-delivery authority. Peer advisory rows may
only expose the age of the shared `PATH_METRICS` bundle, because this wire
record has no independent loss/ECN timestamp; a management client therefore
marks those values stale conservatively from the available bundle horizon.
No `PATH_METRICS` wire-format change is implied by this management-only
projection.

The receiving peer MUST NOT install, reconstruct, refresh, or downshift a local
advisory rate or NativeOperational value from this detached record; only the
producer's exact local evidence owner may publish such local authority.
For Product UDP, receiving `PATH_METRICS` also MUST NOT create a local
request receipt, RTT/jitter observation, loss sample, or liveness success,
even when its numeric path, underlay, direction, and epoch appear to match.
It acknowledges no locally admitted datagram. Genuine `DGRAM_FEEDBACK`
continues to retire covered local identities; only an unambiguous local
send/receipt pair may supply its separate timing observation. Correlated
`PEER_STATUS` remains a diagnostic projection with its own source identity.

The producer publishes exactly the diagnostic rate selected by its temporary
compatibility projection: an exact Native shape has first refusal, otherwise a
qualified carrier sample, a qualified Product sample only when it won that
projection, or a generic sample only when no higher source was selected. A
lower, stale, scope-mismatched, or otherwise unqualified source MUST NOT donate
its value, lifetime, sample counters, or ACK provenance. With only startup,
configuration, Unlimited, or no selected observation, the producer publishes
the portable C0 placeholder `351472`, `rate_observed = false`, and zero
validity. A controller-local NativeOperational rate MAY be numerically visible,
but has no transferable measurement epoch and therefore also publishes
`rate_observed = false` and zero validity.

`rate_observed` is true only when the selected carrier, Product, or generic
diagnostic belongs to a real delivery epoch; it remains true after that epoch
expires while its validity becomes zero. A nonzero
`rate_valid_for_us` with `rate_observed = false` is noncanonical and MUST be
rejected. Producer-side freshness requires both `rate_observed = true` and a
nonzero remaining budget. Product `has_ack_derived_data_sample`, `data_sample_count`, and
`data_sample_bytes` retain their stronger meanings and MUST NOT be synthesized
merely to mark a native TCP rate as observed. Native-carrier rate, pacing,
sample count, sample bytes, confidence, and application-limited qualification
MUST be projected from one retained immutable epoch rather than combining an
older delivery timestamp with a later shape poll.

`pacing_rate_observed` is true only when `pacing_rate_bps` is a native pacing
observation belonging to the same qualified carrier-rate epoch. When false,
the numeric field is only an internal delivery-rate fallback and MUST be shown
as unavailable and MUST NOT be attributed to native pacing.
`pacing_rate_observed = true` with `rate_observed = false` is noncanonical and
MUST be rejected. All observation flags are canonical one-byte booleans: only
zero and one are valid encodings.
They grant no stream offset, flight ownership, usage, health, or capacity.

### 11.2 Reachability and capacity

`PATH_PROOF_DATA` and `PATH_PROOF_ACK` prove that one authenticated carrier can
exchange MPP frames. Proof identity is scoped to that carrier instance.
Initiator proof IDs are nonzero and strictly increase in local allocation
order; after `u64::MAX`, that initiator sends no further proof on the instance.
An exhausted allocator skips optional proof work. A TCP write requiring a
prefix marker MUST fail before emitting an unconfirmable transaction.
The initiator retains bounded pending proof correlations. Reachability proof
correlations expire under their existing liveness policy. A TCP sender MAY also
use an ordered proof receipt to confirm its preceding reliable-payload prefix,
as specified in Section 15.1.2. Those correlations remain bounded, but silence or
correlation eviction MUST NOT release the physical payload obligation.
`PATH_PROOF_ACK` echoes the initiator's ID without consuming the responder's
own sequence. A receiver MUST NOT infer arrival order from proof IDs because
QUIC request streams can reorder. Every proof-frame `path_id` equals the
carrying carrier's authenticated `PathId`.

TCP prefix confirmation matches the exact instance, proof ID, path and payload
length against the sender's own ordered write record; it does not infer order
from the numeric ID. It proves preceding MPP ingress on that carrier, not
contiguous application delivery, Data ACK, Product qualification or typed native
rate authority. It uses the existing proof frames without new wire fields.

`PATH_CAPACITY_DATA`, `PATH_CAPACITY_FINISH`, and
`PATH_CAPACITY_RECEIPT` form a bounded TCP-only measurement transaction.
Measurement payload consumes no stream offset and produces no Data ACK credit.
Measurement IDs, bytes, timers, reservation, and cleanup MUST be scoped to the
exact carrier instance. Transaction-initiator IDs are nonzero and strictly
increase in each direction of that carrier; after `u64::MAX`, that initiator
starts no further transaction on the instance. The receiver needs only the
current transaction and one high-water scalar. `PATH_CAPACITY_RECEIPT` echoes
the initiator's ID and neither consumes nor compares against the responder's
own initiation sequence. Every capacity-frame `path_id` equals the carrying
carrier's authenticated `PathId`. One transaction may span multiple ordered
`PATH_CAPACITY_DATA` frames within the frame and cumulative measurement bounds;
`PATH_CAPACITY_FINISH` declares their exact cumulative payload and one matching
receipt confirms it.

The transaction is an optional diagnostic extension, not a Core Product
acquisition phase. Core Profile 9 MUST NOT automatically initiate it as a
prerequisite for ordinary placement, qualification, carrier readiness, or
pool reconciliation. A receipt proves only ordered ingress of the declared
measurement payload on that exact carrier and direction. It establishes no
Product or typed Section 10.2 scheduling-rate authority. During the temporary
legacy-scorer compatibility period, a qualified receipt may still feed the
owner-specific historical scalar projection; that scalar grants no Product,
admission, pacing, or native-controller authority. A pending transaction or
receipt MUST NOT be a logical eligibility prerequisite or hold exclusive
writer ownership; after each bounded diagnostic frame, the writer MUST return
to ordinary arbitration so Product, Data ACK, control, and lifecycle work
retain their normal priority. An implementation MAY retain the raw interval
result for diagnostics, but Core attachment Product evidence comes only from
the exact Product rules in Sections 15.1 and 15.2.

Optional native telemetry may refine estimates. Every field is independently
optional. Absence means unknown, never measured zero, and MUST NOT make a
carrier ineligible by itself.

### 11.3 Peer status

An authenticated endpoint MAY send `PEER_STATUS_REQUEST(request_id)`. The peer
answers on the same carrier with
`PEER_STATUS_RESPONSE(request_id, code, paths)`, where `code` is `OK`,
`DISABLED`, or `UNAVAILABLE`. A non-`OK` response contains no paths.

Each path entry uses the exact 144-byte order defined in Section 11.1: local
`state:u8`, directional `usage:u8`, one `PATH_METRICS` record, then one native
delivery counter. Usage direction and measured sender direction are independent.
A response:

- MUST include only the authenticated requester's session;
- MUST NOT contain endpoints, targets, service labels, credentials, or local
  configuration ordinals;
- MUST be bounded by path count, frame size, request queue, outstanding count,
  timeout, and rate;
- MUST return `UNAVAILABLE` rather than a partial path set when the full set
  cannot fit; and
- MUST NOT update scheduling, health, flow control, capacity, or failover
  state.

Peer status is diagnostic presentation, not delivery evidence.

### 11.4 Local lifecycle webhooks

Optional HTTP webhooks are local Product observers and add no MPP wire fields.
They MUST observe committed carrier/session facts, preserve exact-incarnation
fences, and keep administrative policy distinct from transport availability.
An aggregate configured-path state belongs to the client configuration; a server
MUST NOT infer remote path names or pool membership from wire member slots.
Session attachment observations count ready carriers rather than application
flow references. QUIC address-change observations require successful native
path validation, not provisional migration destinations.

Publication MUST be bounded and nonblocking with respect to tunnel owners;
queue saturation or delivery failure MUST NOT hold up forwarding, alter path
policy, or recursively publish delivery-result events. Optional retries retain
stable event/delivery identity and obey both attempt and total-age limits.
Observers MUST NOT send external callbacks for an uncommitted runtime candidate.
The generation coordinator owns best-effort terminal notification and a bounded
drain before retiring transport owners; it MUST NOT delay host route withdrawal.
See [Webhooks](docs/WEBHOOKS.md) for the local event vocabulary and configuration.

## 12. Wire Format and Registry

### 12.1 Frame header

Every MPP frame begins with:

```text
0..4   magic          ASCII "MPTF"
4      version        16
5      frame kind     u8
6..10  payload length u32, network byte order
```

All multibyte integers use network byte order. A decoder MUST reject invalid
magic, unsupported version, unknown kind, truncation, trailing bytes, invalid
enum values, invalid ranges, zero target ports, arithmetic overflow, and
configured-limit violations.

The frame version is independent of TLS records, QUIC packets, and HTTP/3 DATA
frames.

### 12.2 Frame assignments

| Kind | Frame | Payload fields |
|---:|---|---|
| 1 | `SESSION_HELLO` | `session_id:u64` |
| 2 | `SESSION_READY` | none |
| 3 | `SESSION_CLOSE` | `reason:u8` |
| 4 | `PATH_JOIN` | `session_id:u64, credential_id, path_id:u16, configured_member_slot:u16, underlay:u8, nonce:16B, issued_at_unix_secs:u64, auth_tag:32B` |
| 7 | `OPEN_STREAM` | `stream_id:u64, target, demand:u8, trigger_bytes:u64, candidate_total:u8, candidate_tier:u8, phase:u8, candidate_ordinal:u8` |
| 8 | `STREAM_DATA` | `stream_id:u64, offset:u64, length:u32, bytes` |
| 9 | `STREAM_ACK` | `stream_id:u64, flags:u8, range_count:u16, scope_start?:varuint64, ranges[range_count]` |
| 10 | `STREAM_MAX_DATA` | `stream_id:u64, max_offset:u64` |
| 11 | `STREAM_RESET` | `stream_id:u64, reason:u8` |
| 12 | `OPEN_DGRAM_FLOW` | `flow_id:u64, target` |
| 13 | `DGRAM_DATA` | `flow_id:u64, datagram_id:u64, ttl_ms:u32, length:u32, bytes` |
| 14 | `DGRAM_CLOSE` | `flow_id:u64` |
| 16 | `PING` | `nonce:u64` |
| 17 | `PONG` | `nonce:u64` |
| 18 | `SESSION_AUTH` | `session_id:u64, credential_id, nonce:16B, issued_at_unix_secs:u64, auth_tag:32B` |
| 20 | `PATH_STATUS` | `path_id:u16, sequence:u64, usage:u8` |
| 21 | `PATH_DRAIN` | `path_id:u16` |
| 22 | `PATH_CLOSE` | `path_id:u16, reason:u8` |
| 23 | `DGRAM_FEEDBACK` | `flow_id:u64, count:u16, ranges[count]` |
| 24 | `PATH_METRICS` | fixed record in Section 11.1 |
| 27 | `STREAM_FIN` | `stream_id:u64, final_offset:u64` |
| 30 | `STREAM_DETACH` | `stream_id:u64` |
| 31 | `PATH_PROOF_DATA` | `path_id:u16, proof_id:u64, length:u32, bytes` |
| 32 | `PATH_PROOF_ACK` | `path_id:u16, proof_id:u64, payload_bytes:u32` |
| 33 | `PATH_CAPACITY_DATA` | `path_id:u16, measurement_id:u64, length:u32, bytes` |
| 34 | `PATH_CAPACITY_FINISH` | `path_id:u16, measurement_id:u64, payload_bytes:u64` |
| 35 | `PATH_CAPACITY_RECEIPT` | `path_id:u16, measurement_id:u64, received_payload_bytes:u64` |
| 36 | `PEER_STATUS_REQUEST` | `request_id:u64` |
| 37 | `PEER_STATUS_RESPONSE` | `request_id:u64, code:u8, count:u16, paths[count]`, each path `state:u8, usage:u8, PATH_METRICS:117B, native_delivery:25B` |
| 38 | `OPEN_IP_TUNNEL` | `tunnel_id:u64` |
| 39 | `IP_TUNNEL_READY` | `tunnel_id:u64, mtu:u16, address_count:u8, addresses[address_count]` |
| 40 | `IP_PACKET` | `tunnel_id:u64, packet_id:u64, length:u32, bytes` |
| 41 | `IP_TUNNEL_CLOSE` | `tunnel_id:u64, reason:u8` |
| 42 | `STREAM_REQUALIFY_DATA` | `stream_id:u64, probe_id:u64, offset:u64, length:u32, bytes` |
| 43 | `STREAM_REQUALIFY_ACK` | `stream_id:u64, probe_id:u64, offset:u64, payload_bytes:u32` |
| 49 | `STREAM_RETURN_PLAN_FINAL` | `stream_id:u64, retained_count:u8, retained_ordinals[retained_count]` |
| 50 | `OPEN_STREAM_REPAIR` | `stream_id:u64, parent_request_id:u64` |
| 51 | `STREAM_FEEDBACK_PROBE` | `stream_id:u64, token:u64, max_offset:u64` |
| 52 | `STREAM_FEEDBACK_RECEIPT` | `stream_id:u64, token:u64` |

Kinds 5, 6, 15, 19, 25, 26, 28, 29, and 44 through 48 are reserved and
MUST NOT be sent. A receiver rejects them as unknown kinds.

`SESSION_HELLO` and `SESSION_AUTH` are QUIC carrier-admission frames; TCP uses
the Section 6.1 prelude. `PATH_DRAIN`, `PATH_CLOSE`, and kinds 33 through 35
are TCP-only. Receiving a carrier-incompatible frame is a
protocol violation. `PATH_DRAIN` is client-to-server only; `PATH_CLOSE` is
server-to-client only and requires a matching `PATH_DRAIN`.

Kind50 is QUIC-only and client-to-server, valid only as the first frame of the
companion request defined in Section6.2. It carries neither a destination nor
Product admission authority. Unsupported versions are rejected; wire16 does
not silently fall back to the wire11 single-ordering-stream mapping.

Kinds 38 through 41 are valid only when the endpoint has enabled the IP packet
service. `OPEN_IP_TUNNEL` is client-to-server, `IP_TUNNEL_READY` is
server-to-client, and `IP_PACKET` and `IP_TUNNEL_CLOSE` are bidirectional.

Kinds 42 and 43 are the stream-directional requalification transaction from
Section 15.2. They are valid on TCP and QUIC and MUST name the stream attached
to the carrying authenticated carrier instance. For kind 42 the carrying
attachment is the proved forward target. For kind 43 the carrying attachment
is only authenticated return service; the sender's exact pending tuple names
the forward target. A reusable path ID or the ACK carrier cannot substitute
for either exact attachment incarnation.

Kind 49 carries the one-shot response-startup finalization from Section 8.1.
It is valid only for an existing reliable stream and may be sent on its current
attachments. The retained ordinals are strictly increasing, each is less than
the retained `candidate_total`, and each names an exact startup attachment
enrolled under the same frozen return-plan signature. An empty retained set is
valid. The first valid frame is absorbing; an equal duplicate is idempotent and
a different duplicate is a protocol violation.

Kinds 51 and 52 are bidirectional reliable-stream control on TCP and QUIC's
ordinary attached stream only, under Section 8.4.1. Their payloads are exactly
24 and 16 bytes; every field accepts its full u64 domain. The token is opaque
outside its owning transaction. Neither kind is valid on a repair companion
or datagram/IP service. Unsupported versions, including version 14, are rejected;
there is no optional-frame downgrade or compatibility mode.

### 12.3 Common field encodings

Each fixed `ranges[range_count]` entry is `start:u64, end:u64` and represents
`[start, end)`. `start` MUST be less than `end`.

For `STREAM_ACK`, flags bit0 indicates the presence of `scope_start`; bit1
selects packed ranges. When present, the scope offset follows `range_count`
using the minimal `varuint64` encoding below, before the range entries.
All other bits MUST be zero.
Fixed independent ranges retain arbitrary order and overlap for
subsequent Product validation and normalization. In packed form each entry is
`gap:varuint64, length:varuint64`: `start = previous_end + gap`,
`end = start + length`, with initial `previous_end = 0`. Length MUST be nonzero;
both additions MUST fit u64. This representation preserves the exact decoded
range list and scope; it does not change Section8.3 ACK authority.

`varuint64` is minimal unsigned base128, least-significant seven bits first;
bit7 indicates another byte. At most ten bytes are permitted, with the tenth
byte at most1. A multi-byte representation ending in zero, integer overflow,
or truncation MUST be rejected. Senders SHOULD select packed form only when
the entire range vector is ordered/nonoverlapping and its packed byte length
is less than16 times the range count. Otherwise use fixed form. The two forms
have the same optional-scope header size and range-count limit. Packing itself uses no state
from another frame.

A target begins with a type:

- domain `1`: `length:u16`, UTF-8 host bytes, nonzero `port:u16`;
- IPv4 `2`: four address bytes, nonzero `port:u16`; or
- IPv6 `3`: sixteen address bytes, nonzero `port:u16`.

A credential ID begins with a `u8` length from 1 through 64. Its first ASCII
byte is a lowercase letter or digit. Remaining bytes are lowercase letters,
digits, `.`, `_`, or `-`. Receivers reject rather than normalize noncanonical
text.

An assigned IP address begins with family `4` followed by four address bytes,
or family `6` followed by sixteen address bytes. A ready frame contains at
most one address of each family and at least one address.

Demand values are latency `1`, throughput `2`, and realtime `3`. Underlay
values are TCP `1` and UDP `2`. Directional wire fields use client-to-server
`1` and server-to-client `2`. Boolean fields use `0` or `1`.

Usage values are `AVAILABLE = 0` and `BACKUP = 1`.
Return-plan phase values are `STARTUP = 0`, `ORDINARY = 1`, and `CREATE = 2`.

The diagnostic `native_delivery` tuple and its canonical absence/epoch rules
are defined in Section 11.1.

Close reasons are normal `0`, protocol error `1`, authentication failed `2`,
and policy rejected `3`. Stream-reset reasons are refused `1`, timed out `2`,
remote closed `3`, and policy rejected `4`.

Peer-status states are active `0`, suspect `1`, draining `2`, and failed `3`.
Peer-status codes are OK `0`, disabled `1`, and unavailable `2`.

## 13. Limits and Error Scope

Endpoints MUST enforce configured bounds for:

- frame and payload bytes;
- acknowledgment ranges and host bytes;
- pending authentications and replay entries;
- sessions, carriers, streams, attachments, and datagram flows;
- shared receive credit and retained stream ranges;
- reorder bytes and intervals;
- carrier queues and flight;
- output-admission and attachment epochs, queue reservations, and Product
  flight records;
- datagram attempts, TTL, caches, fragments, and reassemblies;
- proof, capacity, metric, and peer-status work;
- TCP pool-member actors, reconciliation and reconnect attempts, group
  reservations, `PathId` allocation, and drain work;
- TCP group removal and bound-reduction drains and carrierless-session
  retention; and
- all teardown and no-attachment retention, including carrierless logical IP
  tunnels and their authenticated-session ownership.

A protocol violation closes the smallest safe scope: product flow, stream,
carrier, or session according to the corrupted state. Authentication failure
must not admit durable product state. A carrier failure invalidates only state
owned by that carrier instance; a logical stream may continue on surviving
attachments.

An operation-local deadline, cancellation, refusal, or queue-admission
failure MUST NOT by itself be escalated into carrier-instance failure. Such an
outcome may settle or reselect the exact proposed operation, but MUST NOT by
itself revoke carrier eligibility, discard exact-instance evidence, alter
sibling attachments, or release the carrier's endpoint-group reservation. The
exact operation's temporary scheduler-load reservation is settled normally.
Only an exact carrier-scoped terminal event may publish carrier failure.

Failure publication MUST carry exact carrier-instance identity. A delayed
status, ACK, measurement, or teardown from an older instance MUST NOT alter
newer state.

Loss of an established QUIC connection or non-clean terminal loss of its
HTTP/3 carrier-control request stream is a failure of that exact carrier
instance, not of every Product stream using the session. Carrier recovery
preserves the logical stream and its exact retained ranges on surviving
authenticated attachments. Frame-codec, authentication, configuration, and
Product protocol failures do not acquire that recovery authority merely
because they were observed through a QUIC carrier.
Native send-progress observation preserves the same failure scope as a direct
write: stopped or closed send streams retire their operation; connection loss
retains its exact connection cause. An unavailable or invalid observation does
not acquire transport-recovery authority.

Peer abandonment of one operation-scoped HTTP/3 request-stream direction with
application code zero is an operation-local, error-free shutdown signal. It
MUST NOT alone publish carrier failure or warn as a carrier runtime error; the
connection and sibling request streams remain authoritative. A nonzero
application error, malformed/truncated frame, or non-clean terminal loss of a
carrier-control stream keeps its ordinary smallest-safe-scope failure
semantics.

## 14. Security and Privacy

### 14.1 Authentication and replay

Transport encryption and transport authentication precede MPP admission.
Versioned HMAC contexts separate QUIC session authentication, TCP
transport-bound admission, common path join, Noise PSK/framing, and private
QUIC Initial derivation. Nonces and freshness windows limit MPP admission
replay.

The shared transport secret MUST be generated as 256 bits of cryptographic
randomness, stored as raw bytes, and protected as endpoint key material. It is
not a password and MUST NOT be reused as an MPP credential. Noise handshake
ephemerals provide forward secrecy for completed TCP transport keys, but the
group PSK does not identify an individual client.

The receiver MUST bound unauthenticated parsing, concurrent admission work,
silent rejection retention, transport and MPP replay state, credential scans,
and total admission duration. It MUST compare authentication material without
data-dependent early exit that discloses the matching credential.

Target authorization is enforced under the authenticated principal at the
receiving endpoint. A peer-supplied target, metric, usage, or `PathId` does not
grant policy or capacity.

### 14.2 Malicious evidence and resource exhaustion

Peer metrics, usage, and capacity-measurement receipts are authenticated input.
They MUST NOT:

- grant receive credit;
- release retained data;
- establish local delivery;
- declare local health;
- bypass queue or flight bounds; or
- transfer state to another carrier instance.

A peer cannot select the client's TCP pool size or member identity. The client
MUST bound every carrier group to its configured current members plus the sole
exact planned-replacement overlap in Section 7.2, all within the local session
resource envelope and independently of peer input. The server applies its
ordinary authenticated session/global carrier caps to both instances. Input
for a stale physical instance has no authority over a current member.

Datagram replay windows, response caches, pending native datagrams,
reassemblies, and target forwarding are bounded. Reused IDs with conflicting
payloads or targets are protocol violations.

### 14.3 Traffic classification

The QUIC candidate selector prevents a party without an active credential from
reaching the MPP frame parser or eliciting an MPP-specific response. The TCP
prelude and all MPP frames are encrypted. In the optional shared-secret
profile, a public or wrong-secret probe cannot elicit TCP response bytes or a
QUIC certificate flight. All rejected TCP first-flight prefixes and contents
send no response; while bounded silent-rejection capacity is available they
remain connected through the same absolute authentication deadline. Resource
exhaustion sheds excess rejected sockets immediately rather than consuming
authentication capacity. A replayed TCP first flight is rejected before a
response while it remains in the endpoint replay cache.

These properties do not provide indistinguishability. In the default profile,
passive observers can still observe TLS and QUIC fingerprints, SNI and
certificate identity, the `h3` ALPN, QUIC transport parameters, HTTP/3
settings, packet sizes, and timing. The optional profile removes the public
TCP ClientHello and prevents public QUIC Initial decryption, but Noise X25519
ephemerals and QUIC version, header shape, connection IDs, size, and timing
remain visible. Idle liveness uses independently renewed bounded delays rather
than an exact cross-carrier period, but encrypted frame sizes and the bounded
delay distribution remain observable. A captured, still-fresh Noise first
flight can elicit a padded Noise response after a process restart or against an
independent server process; it cannot disclose a certificate, authenticate
MPP, or admit Product state. A party holding the endpoint
transport secret can identify the transport service, and a party also holding
an authorized MPP credential can authenticate as that credential.

Implementations MUST NOT advertise MPP as a cover protocol or claim that its
carrier presentation defeats a source-aware classifier. Fixed private
cleartext protocol markers are avoided, but authenticated tunneling—not
traffic impersonation—is the security objective.

## 15. MPTunnel Core Profile 9

This section specifies the transport-neutral Core policy used with the wire
semantics above. It defines Core conformance, not peer interoperability.
Resource-envelope values described as configured are local bounds and are not
wire values. The timing formulas below are local MPP policy; they are not
native TCP, QUIC, MPTCP, or HTTP/3 timers.

### 15.1 Original placement

Within the regular or backup set selected by Section 7, ordinary original-data
placement uses the implementation's existing advisory candidate order subject
to shared receive credit, configured Product resources, current attachment/
output lifecycle, reorder bounds, and an imminent exact writer claim. Core Profile 9
does not require that candidate order to consume the Section 10.2 action-score
component. That component has no sustained allocation owner in this revision
and therefore cannot replace the existing order merely by repeatedly selecting
its static minimum. The advisory order likewise cannot deny the only action
whose authoritative owners admit the command, including the native commitment
condition below. Profile 9 makes no fairness or
aggregate-capacity conformance claim for a sustained sequence; a future profile
making either claim must supply the allocation owner required by Section 10.2.

Profile 9 adds TCP peer-prefix supply. It retains Profile 8's independently due
recovery service and native first-packetization boundary, and Profile 7's configured Product
resources, qualification, wire semantics and native congestion/reliability.
These additions make no universal allocation or physical-optimality claim.

For a prepared bulk request with an attached lower original range, the
lower owner supplies the ordering reference. For each admissible offer,
bound the advisory serialization forecast by the lesser of the geometric
scheduling horizon below and the sender's current staged payload including
the offer. Always price at least the feasible offer itself. The horizon is
an upper bound on lookahead. It cannot create demand. A saturated queue
can still fill the horizon. With no attached lower range, compare the
first offers at their actual sizes. This changes neither the amount
authorized nor the separate reference test for a measurement, ordered
recovery, or the choice to withhold an additional opportunity.

The output carrying the contiguous frontier is governed by shared MPP credit,
its native carrier and the applicable TCP peer-prefix supply. Before an
additional output in either stream direction
has durable, unambiguous Data ACK coverage for original transmissions, it may
own at most one bounded startup flight. Native TCP ACK or QUIC packet-ACK
evidence alone does not unlock mature additional-output placement.

That live-contiguous treatment applies only while no retained scoped Data ACK
proves the lowest outstanding range missing. When a scoped Data ACK omits
that range, the frontier becomes an authoritative-gap frontier. Its exact owner
remains the ordering, hysteresis, and recovery reference, but fresh originals
on that owner use the additional-output Product and reorder position until Data
ACK progress advances or resolves the gap. Other eligible outputs are not
globally paused. A positive-only ACK cannot create this state, and this
rule changes neither configured reorder resources nor native recovery.

An output does not become the contiguous-frontier owner merely because it is
the only output that can currently enqueue. While an unresolved lower original
range belongs to another output, the survivor remains an additional output and
retains the corresponding Product flight and reorder bounds.

For an active output, `q_i = 0` means unqualified and `q_i = 1` means
qualified. After current-generation unambiguous OriginalData Data ACK coverage
reaches the configured positive qualification floor, the output gains durable
qualification `q_i = 1` and its configured `P_i` assignment authority.
Duplicated Product bytes satisfy neither the volume floor nor a
carrier-specific delivery sample. NativeOperational evidence remains
independently scoped under Section 10.2.1. An application-limited native
observation has only the update effect
declared by that native-controller adapter and neither creates nor revokes
Product qualification.

Every scheduling projection, including a NativeOperational projection, MUST
preserve this exact output's Product qualification independently of its rate
basis. Selecting a native-only rate source MUST NOT reset `q_i` or demote a
qualified additional output to the startup envelope.

Reliable OriginalData uses separate Product-resource, lifecycle, and native-
transport authorities. Its Product byte authority is independent of traffic
class and TCP or QUIC underlay. Let:

    I_0 = 10 * 1460 = 14,600 Product payload bytes

    W   = min(configured stream window,
              configured repair window,
              configured reorder window)

    P_i = min(W, configured path-flight window)

    E_i = min(P_i,
              max(I_0,
                  configured qualification floor
                  + maximum atomic Product service quantum))

W is the shared logical-stream Product resource envelope. P_i is exact output
i's configured Product envelope for unique bytes awaiting MPP Data ACK. I_0 is
portable startup Product geometry, not a claim about TCP MSS, QUIC PMTU,
native congestion window, or achieved capacity. E_i is the Product risk cap
for an unqualified additional output, using the maximum atomic bulk Product
service quantum (`64 KiB` by default, rather than the relay staging buffer
length) so an unproven carrier retains at most one quantum of overshoot margin
above the qualification floor `F`. Native windows, native send credit,
pacing, or connection-wide QUIC limits cannot enlarge these Product resources;
they remain independently enforced below them. Publication of zero P_i is
complete negative output authority.

Traffic class controls arbitration priority, path activation, and maximum
atomic service quantum. It MUST NOT select a smaller W, P_i, initial reliable
receive grant, or Data-ACK release rule. The first positive STREAM_MAX_DATA
grant is W. Later grants are monotonic under Section 8. Advertising that authority
does not allocate W bytes and bypasses no stream, repair, reorder, sparse-node,
queue, or native-writer bound.

These Product envelopes are Data-ACK-clocked resource windows. If tau is the
elapsed time from assignment until advancing Data ACK can release authority, a
sole output can sustain no more than 8*P_i/tau bits per second from P_i alone,
all outputs together no more than 8*W/tau from W alone, and an unqualified
additional output no more than 8*E_i/tau until qualification. A profile
claiming Product rates therefore declares `R`, the claimed rate for a sole
output, and `R_aggregate`, the claimed aggregate rate across outputs. It needs
`P_i` at least `ceil(R*tau/8)` for the sole-output case and `W` at least
`ceil(R_aggregate*tau/8)` for the aggregate case over its claimed feedback-
delay envelope. This is a necessary resource condition, not a throughput
promise.

Let O be the stream's unique OriginalData debt and O_i the subset assigned to
exact output i. The effective assignment envelope is:

    L_i = P_i  for the first owner when O = 0;
          P_i  for the exact owner of a live contiguous frontier;
          P_i  for a qualified additional output;
          E_i  for an unqualified additional output.

An authoritative-gap frontier and a sole currently enqueueable survivor whose
lower range belongs to another output are additional outputs under this rule.
For an exact pending OriginalData quantum of N bytes, commitment requires
O+N <= W and O_i+N <= L_i, plus shared receive credit, structural eligibility,
reorder authority, and a current opportunity in the actual native writer's
bounded transaction. Queue vacancy alone is not such an opportunity. The complete
quantum must fit; there is no overshoot exception.

At that writer boundary, the sender revalidates the exact
output and attachment incarnations, output-admission epoch, current position
and qualification, W, P_i, E_i, receive credit, source frontier, selected writer
readiness and native authority. It atomically commits the source prefix, mux
cache and exact Original ownership before the native transaction can expose
bytes. Failed revalidation changes no Product range or source frontier. Data ACK or
terminal Product cleanup releases O and O_i exactly once; native ACK does not.

Core Profile 9 uses projected-path rank for ordinary placement. For a
new Latency CREATE the requester evaluates only the elected slots. Compare
regular before backup and ordinary cost before expensive, then a usable
authenticated owner before prospective setup in that class. A prior
positive instance can use only its own carrier. A suspect live service
follows an active one. A blocked or stale slot cannot set a price and
remains subject to independent reservation and terminal checks.

Compare the cost of completing the next exchange. For TCP use the latest
authenticated peer RTT if it is still fresh and belongs to the same paired
estimate. Otherwise use the paired estimate or prior. QUIC uses its peer
SRTT. Keep the paired estimator for recovery and loss. Charge queued work
even without a payload forecast. Discount only the part of native flight
that fits in one measured native bandwidth-delay product. This requires
observed carrier capacity and transport timing. A native sample can
establish this overlap even when it cannot forecast an application body.
No discount applies to unsent data and no credit changes.

For an active TCP writer, an authenticated prefix receipt can include
delay through a busy terminating relay absent from a local ACK or an
earlier unloaded exchange. Take the larger of the exchange cost and
this actual elapsed time. The two can include the same wait. Require
the same physical instance, unconfirmed bytes in the current busy
period and a marker with a positive measured interval. Its receipt must
fall within the peer timing lifetime, no later than evaluation and no
earlier than the current exchange sample. Drain, a new busy origin,
a replacement or an invalid interval withdraws that witness. Neither
this comparison nor a new opening updates the recovery clock.

Only an operator rate or this member's own qualified service adds the
serialization of I_0. An application-limited QUIC sample alone needs
a durable delivery window. A competing measurement cannot force an
unmeasured service to serialize a hypothetical body at the startup
prior. Include current loss. Existing reservations describe contention
but do not establish that an idle writer has work ahead of the opening.
A stalled interactive attachment can spend its opportunity only on
a currently reservable slot, including permitted setup. Filter known
unreservable slots in this same observation. This does not remove any
elected CREATE ordinal or replace reservation-time revalidation.
Order by increasing total cost. Break ties by latency-sensitive load,
total load and stable path order.

An additional attachment sought on an interrupted Latency stream also
needs a first exchange. Use the same estimate within its independent
recovery inventory. Stall eligibility, the order of previously attempted
slots, credit, retransmission and nomination on existing outputs retain
their own rules.

Ordinary capacity discovery retains its own pricing. With no service
evidence the existing bootstrap order uses a single minimum in each
class. Costs up to 1.25 times that minimum share a load-balancing group.
This lets load determine the order among similar initial estimates
during ordinary discovery. This grouping does not set the price of a
new Latency CREATE or the deadline of an already submitted attempt.

For a Latency stream opening on a joined QUIC member, include current
native packet loss in the comparison. The initial exchange uses one
packet. The payload-based rank uses the same byte count for serialization
and ordered loss, using the packet model defined below. Keep the
larger of the existing single-packet loss price and this native cost.
The native fraction counts lost bytes over sent bytes in the controller
path epoch. It is an estimate of ordered loss risk. The freshness clock
starts with observed native feedback. A new cumulative ACK or lost-byte
total can establish a new observation even if rounding leaves the fraction
unchanged. A send or repeated poll with both totals unchanged cannot
extend the observation. Freeze its three-PTO horizon on publication and
discard its opening price on expiry or controller path epoch change.
This is advisory ordering. It neither changes carrier status nor supplies
datagram feedback or capacity. TCP retransmissions can cover only an
adjacent relay, so no additional QUIC loss price applies to TCP.

For Throughput response OriginalData compare service on the server
writers ready in this turn. Writer priority, capacity and credit have
their own admission tests. A foreground Original awaiting a Data ACK
can retain its reservation across otherwise free writer turns. Do not
add one further PTO per such reservation to a ready offer. Preserve
real queue, flight, loss, load-based capacity sharing and the existing
first-owner, frontier and ordering checks. This rule does not remove
priority at the writer or reprice a request, control or repair operation.

For Throughput OriginalData with multiple live regular options, the sender
additionally applies two placement guards. Neither changes `W`, `P_i`, `E_i`
or receive credit. The guards estimate completion from local observations.
Native transmission and Product confirmation can each take multiple RTTs.

1. **Limit unqualified exploration.** Work in payload bytes. Let `m` be
   the model MSS and `C = max(m, floor(0.9 * cwnd))` when a native limit
   is available. The ten percent reserve allows for framing and transport
   overhead. Actual packetization, MTU, competing writes and a split TCP
   path can all change the cost of the offer.

   - QUIC with a known limit uses `C`. Account for unacknowledged
     stream bytes and carrier queue bytes when observed. In the presence of
     a faster observed regular peer or positive carrier loss, first take the
     maximum of native stream bytes and physical bytes in flight, then add
     the queue. With at most one active flow this estimate replaces logical
     original flight. With several, use the smaller of the estimate and
     that stream's original flight. Without a physical observation use
     original flight. Native ACKs may thus free room here before Product
     acknowledgment, subject to all Product limits.
   - TCP uses a ramp only with observed peer timing on both sides of
     `1.25 * min_observed_peer_srtt < self_observed_srtt` and no fresh
     sustained TCP service. Its budget is the smaller of `C` (when known)
     and `max(m, floor(0.9 * PATH_OPEN_SCORE_BYTES)) + delivered_bytes`.
     The initial ramp allowance is 13,140 bytes with the reference constants.
     Positive original delivery increases the allowance. With at most one
     active flow count the greater of original flight and available
     peer-unconfirmed plus queued bytes. With concurrent flows count only
     this stream's original flight.
   - Cap the offer at the remaining budget. If flight remains, withhold
     when less than the smaller of one model MSS and the offered payload
     fits. Qualified outputs bypass this guard. A fresh TCP sustained
     observation also bypasses the TCP ramp.

   A TCP ramp smaller than both the bulk service quantum and any available
   native budget cannot establish source backlog on its own. Otherwise the
   actual source and supply state decide sample provenance. Outside RTT
   refresh, a full supply pipe or backlogged work with at least one service
   quantum outstanding can provide non-app-limited evidence.

   The local TCP receipt estimator uses a BBR-style plateau and a separate
   round-minimum delay test. The latter borrows a signal from HyStart++
   (RFC 9406), with its own threshold and no congestion-control action.
   After an initial backlogged round, three eligible rounds without 25%
   growth against the saved peak, or a backlogged round whose minimum RTT
   reaches `min_rtt + max(min_rtt / 4, 10 ms)`, can mark the estimate
   sustained. Empty rounds contribute no plateau count. Growth of at least
   25% without this inflation can clear the plateau, including a clean
   demand-limited breakout. Consumers discard rate authority at age 10 s.
   A later eligible sample can replace the expired history. Neither signal
   proves bottleneck capacity or guarantees a particular qualification time.

2. **Earliest completion first (ECF)**. Compare a ready regular offer
   of `q` bytes to other live, non-stale regular peers for the same direction.
   Backup and expensive paths cannot suppress a regular offer. The latency
   floor uses half the MPP RTT, RTT variation, any suspect-state cost, and
   the estimated delay for an ordered QUIC quantum. For QUIC, use the larger
   observed datagram or carrier loss fraction `p`, bounded at 0.9. The
   independence approximation for `N = ceil(q / 1460)` packets is
   `PTO * sum(r >= 1, 1 - (1 - p^r)^N)`. The estimate uses the single-packet
   geometric result for one packet. For larger transfers it stops at a tail
   probability below 0.000001 or 64 rounds. TCP retransmissions cover a
   potentially different physical hop, so they cannot supply this end-to-end
   QUIC loss term.

   Only a positive lost-byte declaration on the current native controller
   activation can make the native fraction current in this comparison.
   Take the cumulative fraction of lost over sent bytes on the declaring
   controller lineage with the event. The time and fraction travel
   together. A delayed or detached metric cannot replace either half.
   Anchor its lifetime at that declaration. Freeze the same three-PTO
   interval as for native delivery evidence on its first coherent timing
   observation. A later receipt, poll, rate change or ECN indication
   without loss cannot renew it. An activation change clears it, including
   restoration of an older controller. Retain the observation watermark
   after expiry. A delayed poll cannot move it backward.

   In both roles, omit the native increment at or beyond this deadline,
   and bound an outstanding comparison by the next contributing expiry.
   Suppression can prevent the very data that would dilute a cumulative
   loss fraction. The deadline permits another comparison without such
   data. It grants no capacity or credit. Preserve independent datagram
   loss, the first exchange and repair rules, and the reported native
   totals. Repeated declarations on a damaged path renew the price.

   A peer can serve as a reference using a fresh TCP receipt rate if it has
   qualified on this stream or reached a sustained rate. A demand-limited
   sample can supply a conservative reference rate. A QUIC reference needs
   Product qualification and fresh bulk evidence. Price references at their
   marginal completion time. This adds serialization and queued work beyond
   a 1.25 BDP pipeline allowance to the floor, accounting separately for the
   physical carrier rate and the flow's share of that rate.

   On an active measured TCP service, a sustained increase can also
   put an ordinary flight above the smoothed BDP. For this marginal
   price only, let `M` be the carrier's authenticated minimum service
   RTT from its TCP prefix measurements. Let `B` be the peer interval
   supported for the reported-hole threshold in Section 15.2, before
   its multiplier. Use `max(SRTT, min(M, B))` for both pipeline
   allowances and for the propagation term in the marginal price.
   Without either observation use SRTT. Keep the existing floors
   for actual queued bytes and the same measured rate authorities.
   The same comparison applies to the ready offer and its references.

   A short native TCP hop cannot supply either observation. This
   calculation MUST NOT revise the paired estimator, variation, any
   loss or wake clock, the scheduling horizon, rate qualification or
   the optional price of a copy racing the ordered head.

   A candidate with sustained fresh TCP service uses this marginal price.
   QUIC uses it after native startup when qualified with fresh bulk evidence,
   or when a fresh non-app-limited observation has room for a service quantum
   in its congestion window. Otherwise use the latency floor. An unproven
   probe that cannot act as a reference uses at least one full service quantum
   for its loss estimate. A peer that **can** act as a reference MUST price
   the same `q` in both roles. Thus its candidate floor cannot exceed its
   own marginal price. A ready reference can suppress another ready reference
   only at a strictly lower marginal price, precluding circular waits
   in that observation. All ready references are qualified or have
   sustained TCP service, so exploration leaves their common offer intact.

   The follow-up demand is the staged backlog beyond the offer, looking
   ahead no further than the reorder limit and the largest of the scheduling
   horizon, two aggregate faster-peer BDPs, and one candidate one-way BDP.
   The last term requires a settled rate. For this calculation the reorder
   envelope uses the smallest configured path-flight, reorder and stream
   limit, raised to at least the base payload. The base is the larger of
   the current offer and the smaller of the configured relay chunk and the
   64 KiB service quantum, with a one-byte minimum. The scheduling horizon
   is the rounded geometric mean of that base and the reorder envelope,
   bounded by both. With a 64 KiB base and a 64 MiB envelope it is 2 MiB.
   This lookahead grants no Product credit.

   The reference cost is the earliest
   faster-peer completion plus the follow-up demand at the combined faster
   rate and a margin of
   `max(RTTVAR_ref, SRTT_ref / 2) + RTTVAR_candidate`. Suppress the
   candidate only when this cost is strictly lower.

   A non-ready peer must have outstanding carrier work and a known progress
   instant. Silence beyond one minimum RTT (or SRTT when unknown) adds
   elapsed time to its price. A peer with outstanding work and no progress
   for its peer PTO loses reference authority, even when its writer appears
   ready. This comparison clock does not change any repair deadline.
   A switch in the earliest reference can change its margin even
   before either reference exits. Include the crossing of a rising
   reference with a still-flat peer when computing the next wake.
   Re-evaluate by the earliest crossing, reference lapse, exit from the
   faster set, or rate expiry of the candidate or any contributing peer,
   subject to the 1 ms timer granularity. Use each timed rate's original
   deadline. If a Product rate raises the estimated service while a second
   observation licenses comparison, both deadlines apply. Exact operational
   QUIC controller evidence follows its activation and revision. It has no
   additional expiry. For a ready reference the retry bound is its grace
   interval. Only the suppressed writer may replace its
   ordinary wake sources. A suppressed regular offer does not authorize
   spilling onto a backup.

   Withholding can leave a drained QUIC sender unable to refresh the
   timing that caused the decision. For an observed QUIC offer with a
   positive native minimum below the smoothed RTT, ask whether the same
   offer could pass at the minimum with zero variation. Reprice the same
   quantum including any loss cost and pipeline allowance. Hold the
   measured rate inputs, loss fraction, reference set, follow-up bytes
   and other margins fixed. Remove the candidate variation from the
   margin as well. This lower-delay calculation authorizes only a
   request for fresh timing. It MUST NOT place data, release credit,
   change a deadline or substitute a new path measurement.

   Only a writer entering its own suppressed wait can make this request.
   Release Product ownership and the activation fence first. The exact
   established send half asks its validated native path for a sample.
   Decline on unsettled flight, queued STREAM work, pending retransmittable
   frames in the application packet number space, a pending PING or
   IMMEDIATE_ACK in that space, or no delay above the native minimum.
   A due ACK alone cannot solicit timing feedback. It retains its ordinary
   emission opportunity. Give pending validation frames and queued
   DATAGRAMs precedence. The latter can fill an entire packet. The connection
   coalesces requests across all streams. Schedule at most one native
   PING at the current transmitted STREAM frame count, unless the
   actual smoothed RTT has since fallen strictly below its value at the
   previous request. A new native path or estimator reset clears the
   request history. PINGs do not advance the STREAM count. Native loss
   recovery, pacing, congestion and normal idle handling still apply.

   After a request, the next native RTT observation wakes the existing
   metrics reader once. This can be an observation from other traffic.
   The reader resamples the current activation before publishing. The
   wake itself supplies neither delivery nor rate proof. Reconsider
   using actual evidence at the next ordinary scheduling opportunity.
   There is no separate retry timer and no change to MPP PING or PONG.
   RFC 9000 Section 19.2 defines the native PING and RFC 9002 Section 5
   defines RTT sampling. The demand and coalescing rules here are MPP
   policy.

That rank and those guards remain advisory placement policy and neither shrink
nor enlarge `W`, `P_i`, `E_i`, or shared receive credit. The exclusion of
native fields from the typed Section 10.2 component constrains only a future
consumer of that component; it is not a claim that the current legacy rank
already disappeared.

The selected TCP or QUIC writer, its bounded command admission, native socket
or stream backpressure, pacing, congestion control, and recovery remain final
native transport authority. TCP prepared acquisition additionally obeys the
carrier-owned MPP payload-supply condition in Section 15.1.2; this is an explicit
local policy restriction above native admission. Advisory rank alone MUST NOT
create or release that allowance. A native ACK may reopen native admission but
cannot release Product debt or the peer-prefix obligation. Recovery authority
remains separately bounded and cannot mint fresh OriginalData.

Attachment membership is not active path demand. A carrier-open transaction
may publish one prospective load claim while asynchronous I/O is outstanding,
but releases it when the attachment commits, fails, is cancelled, or is
rejected. A current attachment publishes active Product demand exactly while it
owns un-Data-ACKed unique OriginalData. ReinjectedData does not create or retain
that demand. Detach removes demand synchronously before asynchronous wire
cleanup; old-incarnation Product debt remains available for ACK and recovery
and MUST NOT be projected into a same-key physical successor.

Unclaimed source belongs to the logical direction, not to a future carrier
command. Let A be its source end, C the committed wire-offset end and U=A-C
the unnumbered prepared bytes. Preparation increases retained resource use;
claim converts an exact prefix of U into O_i without increasing U+O. Do not
charge the conversion as another source admission, qualify a path from U,
accept an ACK above C, or freeze FIN at C while U remains. EOF closes A;
FIN may publish that final offset after U is empty, without waiting for O=0.

TCP and QUIC in both directions use the same ownership boundary. A queued
prepared notice carries only weak source identity, not payload, offset or
Product credit. After normal class/dependency arbitration, an actual writer
claims its imminent protected transaction from the shared prefix. The source
remains available to other eligible writers until that claim commits. Already
claimed bytes cannot be returned to U merely because another path looks faster;
their exact ownership and recovery rules remain unchanged.

Readiness is separate from membership, qualification and native capacity. Keep
the full attachment set when deriving first/frontier/additional authority, and
try the existing eligible preference tiers using current Ready opportunities.
An occupied preferred writer must not mask the sole eligible Ready survivor.
Within one request decision, structural revalidation MUST preserve an explicitly
unavailable Native input rather than substitute cached healthy telemetry for
it. This negative observation cannot authorize the selected target: its current
exact Native commit authority and structural policy remain independently
required. The next decision obtains new Native observations.
Temporary writer occupancy or exhausted queue, flight, credit or pacing capacity
MUST NOT remove a non-stale structural alternative under Section 15.2. A stale
writer therefore cannot claim fresh OriginalData merely because it is the only
Ready writer. Its existing fallback applies when no non-stale active,
policy-eligible attachment remains schedulable.
Only the selected exact Ready epoch is consumed; an unselected writer's
withdrawal does not invalidate unchanged chosen authority. Busy claimants arm
their owner/change wake before a nonblocking attempt; they do not wait while
retaining a native fence or keep cancelled source alive. No ownership guard
crosses native I/O.

A response Product MAY retain one bounded negative recovery observation to
avoid repeating unchanged discovery. Such reuse MUST preserve the canonical
action, required clock effects and wake deadline. The implemented scopes are
complete current accepted-copy coverage without exceptional frontier work, and
an unreported Throughput range whose complete first uncovered range belongs to
one TCP Original assignment with initialized, unchanged recovery clocks. A
temporal eligibility hint or failed construction is not a negative proof.

The record MUST use the original coherent observation receipt, checked revisions
of the actual retained/recovery owners and current source, ACK/MAX, lane,
membership, timing and lifetime guards. Counter exhaustion disables reuse; it
MUST NOT revive an older receipt. Each writer still requires its actual Ready,
fresh change/deadline waits and selected Native terminal observation. It carries
and revalidates the same local receipt across Native observation and evaluates
ordinary recovery directly on a miss, without an actor or evaluator prerequisite.
Lookup and publication occur inside existing Product transactions; an older
reader MUST NOT erase a newer writer's published result. Negative metadata owns
no bytes, positive permission or native capacity. Expiry does not release accepted
copy debt, and every positive commitment retains the final Apply checks above.

The writer may synchronously claim successive bounded transactions without a
Product actor roundtrip or native/Data ACK between quanta. It re-enters class
and dependency arbitration at the existing transaction boundary; a claimed
batch must not wait for future coalescing work before its first write. Control
and ReinjectedData retain their existing priority admission and exact byte
accounting. Their queues, shared prepared source and configured Product/native
envelopes still bound resources; late claiming adds no new rate/window limit.

Current local controller application-limited state is separate from the
application-limited provenance of a qualified rate epoch. Retaining, replacing,
or invalidating evidence MUST NOT rewrite that native state, and peer telemetry
MUST NOT supply it. Native admission participates symmetrically in both
directions through exact writer reservation and native backpressure. There is
no request-only QUIC tie-break.

#### 15.1.1 Native Original opportunity

API write acceptance is permission to retain native stream bytes, not evidence
that they have been packetized. Product receipt can also release OriginalData
debt while accepted native bytes remain unpacketized. These distinct obligations
MUST NOT be declared retired by Product ACK, queue removal or a capacity estimate.

An adapter MAY supply an exact established-FIFO capability consisting of a
coherent accepted native end `E`, a monotonic first-unpacketized cursor `P`, and
a targeted end-crossing or terminal notification. First packet construction is
not socket emission, native ACK or ordered Product delivery. The capability is
bound to one exact FIFO lifetime; an early-data rewind or replacement stream
cannot inherit it. Unavailable capability MUST remain unavailable and MUST NOT
be replaced with zero or an approximate cursor.

For a FIFO with this capability, a new Original writer transaction is eligible
only when `E == P`. When `E > P`, leave new Original source unclaimed, including
when this is the sole Ready writer. Wait for the captured `E` to be packetized
or for exact FIFO termination. A past crossing resolves immediately. Product
ACK, elapsed policy time and exported capacity cannot clear this condition.

The transaction remains the existing bounded writer drain/flush unit, possibly
containing multiple frames. Claimed work retains its exact bytes, offsets and
charges through that complete transaction, including partial API writes. Do not
park a staged batch waiting for more source or first packetization of bytes that
have not yet been submitted. Before another transaction can claim Originals,
finish the existing write and capture its actual native boundary. The bound is
one existing transaction awaiting first packetization on each supported FIFO;
it is not one quantum per receiver ACK or a global concurrency restriction.

Existing control and admitted recovery work remain serviceable through their
ordinary priority and accounting. Other eligible Ready FIFOs remain able to
claim shared source. The next Original also respects unpacketized control or
recovery bytes already accepted on its own FIFO. Native transmission and loss
recovery continue independently. No operation-to-Product settlement ledger or
header geometry is needed to establish this native opportunity.

Capture native progress outside Product ownership. The invoking exclusive
writer's exact Ready epoch MUST still be current at final Original claim, so
another writer cannot append bytes between the captured empty boundary and that
claim. Other candidates likewise require their current Ready receipts. Within
that lifetime, a captured busy boundary is conservative because `P` cannot
rewind; arm its exact crossing wake rather than polling or manufacturing fresh
permission. No Product ownership guard crosses native I/O.

An observed send-half terminal state MUST reach that exact writer's ordinary
retirement path even if its receive half remains open. This retires the failed
output and its command ownership; it MUST NOT by itself destroy valid independent
receive/lifecycle input. In particular, native STOP on the response direction is
not evidence that request-side `STREAM_RESET` has been received or is invalid. A blocked prepared notice
retains a terminal wake independently of a packetization target. Observed failure
is not unavailable healthy capability; silently excluding that FIFO from
placement cannot substitute for its lifecycle transition.

Established Quinn streams supply this capability in both Product directions.
TCP adapters lacking the exact event retain native backpressure and Product
bounds, without an invented empty-FIFO receipt. This availability distinction
neither prefers a protocol nor asserts an exact guarantee for every platform.
QUIC FIFOs retain independent opportunities and share connection resources.

An adapter MAY couple a live writer actor to its native connection driver. The MPP
QUIC implementation uses this coupling for ordinary actors in both directions. At
native packetization or writable events, it forwards the exact event and offers
the signaled actor a poll before the next no-work classification. The native
state lock MUST be released while polling or destroying the actor. A pending
source, absent Product authority, or actual source exhaustion MUST retain normal
native application-limited classification; retained demand alone MUST NOT forge
supply, clear a mark, or change pacing. The native driver's existing datagram
budget spans these inline handoffs instead of restarting for each producer poll.
Coupled actors also share the driver task's cooperative scheduling budget, so
the driver MUST NOT offer them in a fixed order. A full pass rotates
the start by one position. Several passes can share one task budget.
If a signaled actor begins with that budget exhausted and remains pending,
start the next pass at the first such survivor, following its identity if
a removal moves its slot. A pass that begins exhausted preserves its
starting position, including while that actor awaits a deferred wake.
If the preceding pass had no allowance at entry and a source remains
ready, the next funded Connection input turn yields to the producers
after its first complete event or batch. Retain the inbox continuation.
Continue offering each signaled actor one poll per pass, since even an exhausted poll can complete
or arrange a wake. This changes neither the executor's replenishment
rule nor the Native send or expiry budgets. With a stable ready set
and recurring executor service, every continuously signaled actor
gets a turn with budget. A turn grants no Native or Product credit.

This coupling moves the whole existing ordinary actor, including partial writes,
command priority and receive arbitration; it does not grant a second transaction
or bypass Product admission. Cancellation of its owning attachment MUST wait
until the actual actor and its owned resources are destroyed, including a poll
already in progress. Publishing an empty actor slot before destruction completes
is not retirement. Actor panic MUST remain isolated from the shared native driver
and reach the original actor parent. A dedicated actor-execution guard may exclude
concurrent polling and destruction; cancellation MUST NOT acquire it while holding
Native or Product ownership locks. It is distinct from a Product ownership guard.
Send/receive half-close remains directional. Retiring a failed output also retires
its companion repair future; authenticated ordinary request input continues under
its own Product-input or native terminal lifetime, as specified in §8.5.
Native termination retains its observed connection-close cause and physical
carrier scope; unavailable cause remains explicit, never a fabricated error or an
attachment-local status. The cost of serialized actor polling and synchronous
cancellation remains visible.

Product relays, their TCP writers, and coupled Native connection drivers share
one explicit execution domain per authenticated session lifetime. Complete finite
polls and actual actor destruction MUST exclude one another within that domain;
an asynchronous wait releases execution ownership. The domain precedes source,
Product and Native locks, and does not replace their existing authority rules.
This execution rule preserves atomic ACK reconciliation and immediate inline
refill while avoiding concurrent Product claims observing an actor-owned mutex
as temporary supply exhaustion. It does not fabricate supply when selection is
actually pending. Actors from separate sessions remain independently executable.

Domain admission queues ready actors FIFO and wakes the next waiter, without a
scan of all streams or a wake-all on each turn. Synchronous actor destruction
waits only for finite executing work and takes precedence over queued async
polls, so worker threads cannot all wait for a task that needs a free worker.
Actual destruction completes before its cancellation or completion is observed.
Same-domain nested cleanup remains within the outer exclusive interval; generic
routers, DNS coordinators and global supervisors do not inherit a session domain.

A QUIC connection begins unbound. Authentication binds it once to the live
session's domain before application-ready or writer ownership is published. The
handoff MUST fence the complete prior driver poll, including intervals when the
Native lock is released. Binding cannot hold Product, Native or source locks and
cannot reassign a live connection to another domain. Retirement and late cleanup
retain the original domain identity independently of registry removal.

This model trades simultaneous CPU execution within a session for serial service
of its ownership graph. It adds no limit on admitted streams, paths or demand.
Endpoint input, other sessions and independent decoding remain concurrent.
Within-session CPU capacity, queued-memory retention and cancellation delay are
real costs to measure under ordinary concurrent and bidirectional workloads.

This rule bounds new Original inventory before first packetization, not its
residence time, packetized flight, qdisc queues or physical delivery. Native
packet and stream inventories overlap and MUST NOT be summed as disjoint work.
Control, recovery and concurrent FIFOs remain accounted through their existing
owners. Empty/refill handoffs can reduce service or create native application-
limited observations; those costs MUST remain visible. Practical acceptance must
assess healthy and impaired service, continuity, latency and actual copy costs.

Connection-wide source staging precedes stream-offset assignment and may
contain bounded work for several independently admitted outputs. It is
governed by the shared stream, repair, reorder, and configured resource
envelopes, not by one selected output's native congestion window. For reliable
bulk work, one coherent view first selects the eligible output tier and then
sets the allowance to:

    min(W, sum(P_i for each output in that selected tier))

Withdrawn, inactive, unschedulable, or zero-P_i outputs contribute zero.
The exact tier order is non-stale Regular cheap, non-stale Regular expensive,
non-stale Backup cheap, non-stale Backup expensive, stale Regular cheap, stale
Regular expensive, stale Backup cheap, then stale Backup expensive; only the
first nonempty eligible tier contributes. `expensive` here is the configured
categorical policy from Sections 7.3 and 10.1, never a numeric score penalty.
With one eligible output the allowance is exactly P_i. Traffic class may keep source
reads and each atomic service turn smaller, but it does not replace this
Product byte authority. Staging grants no output ownership or native
reservation; every assignment still passes the exact checks above.

An implementation MAY configure a local `max_response_prefetch_bytes` ceiling
for throughput-class response streams handled by an MPP inbound target relay.
Let `S` be that configured positive byte value and `Q` the queued original
response bytes that have not yet received a stream offset. The setting further
limits source-read permission to the smaller of the existing Product headroom
and `S - Q`, saturating at zero. This per-response-stream ceiling limits only
unassigned source staging. It does not count or cap retained Product bytes
after offset assignment, change `W`, `P_i`, shared session reservation, peer
credit, ownership, path flight, or native congestion/admission. It does not
apply to direct flows, request-source reads, or latency, control, and realtime
traffic classes. A full queue remains dispatchable; later source reads resume
when queue space and existing Product headroom are available. The value is local
configuration, not negotiated or sent on the wire. Omission adds no ceiling and
preserves the existing source-staging behavior. A configured zero is invalid.

When this policy is enabled, an implementation that performs additional
opportunistic source reads in the same service turn MUST use only the response
stream's current exclusively owned unused buffer capacity for those reads.
Each positive initialized prefix is frozen as an immutable queued payload
before a later read uses the disjoint suffix. The implementation MUST stop
when that capacity or existing queue/item limits are exhausted, or when the
next source/permit operation would wait; it MUST NOT allocate replacement
backing storage or wait for additional source data in this opportunistic drain.
Replenishing storage and waiting for pending work remain with the outer service
selection. Exhausting the suffix is not EOF; only a real subsequent source read
can observe EOF. This is a local service-turn bound and grants no protocol
credit or ownership.

An authenticated admission-active attachment may precede its first exact-
instance measurement. It remains unproven and uses only configured startup
priors and startup-flight bounds. Absence of measurement is not absence of an
output; source admission is zero when the coherent selected tier contains no
current eligible output with a positive Product envelope. Evidence from
another carrier incarnation with the same path key MUST NOT be substituted.

The optional Section 10.2 component uses the following typed portable priors
only where a more specific configured or valid typed observation is absent:

    M_0   = I_0 + 30 = 14,630 normalized MPP bytes
    RTT_0 = 333 ms
    T_0   = RTT_0 / 2
    J_0   = unavailable
    U_0   = 1 ms
    C_0   = 8 * M_0 / RTT_0, exactly 351,472 bit/s after upward rounding

The temporary legacy compatibility scalar is deliberately not normalized by
that model checkpoint. An exact activation-scoped QUIC Native shape has first
refusal. Until a future allocator replaces the scalar atomically, every
remaining non-Native branch retains its complete pre-`b5b4b5a` source
precedence, rate scope, and projection behavior. In particular, legacy Unknown
uses 14,600 bytes over 333 ms (approximately 350,751 bit/s), legacy Unlimited
uses the 1-Tbit/s ordering sentinel, and owner-specific observed Product,
carrier, peer, or generic branches retain their former precedence. These are
compatibility values consumed by the shipped projected-path rank, not typed
Section 10.2 C and not transport pacing or admission authority.

A low or missing C orders alternatives but does not rate-limit, window-limit,
or pace the sole admitting carrier. J is RTT variation, not unknown RTT; an
omitted startup jitter therefore remains unavailable and uses only the Section
10.2 one-millisecond uncertainty floor rather than inventing `RTT_0/2`
variation or calling absence measured zero.
Missing live evidence is never measured zero.

Each output-admission epoch is checked and non-reusing within its exact output
incarnation. Attachment admission creates the initial epoch. Revocation makes
that epoch non-admitting before asynchronous cleanup. Exact requalification
activates only the already-advanced successor epoch with q_i reset; it does not
inherit predecessor Product qualification, rate evidence, queue reservation,
or byte authority. A delayed predecessor event cannot revive the successor.
Exhaustion leaves the output non-admitting until attachment replacement.
Output or direction terminal revokes its current epoch without acknowledging
retained Product.

An OriginalData flight is evidence-eligible only when it was committed under
the named current output-admission epoch and exact attachment incarnation while
that output was admission-active and non-stale, and no later exact lifecycle
transition has invalidated that evidence. The bit is retained with the exact
flight and is cleared when that output enters stale/requalification authority;
it cannot be reconstructed from a current output that merely reuses the same
path key. Evidence eligibility grants no Product or native authority.

For each active unqualified output, one Product qualification generation begins
when the serialized stream owner commits its first current-epoch OriginalData
quantum to that output. The commit freezes the exact positive configured
qualification floor F_i and exact positive maximum atomic Product framing
ceiling N_i^max used by qualification accounting (distinct from the `64 KiB`
bulk service quantum used in `E_i` above). F_i MUST be representable by the
implementation's range-index and byte-measure integer types. A later commit in
the generation MUST present the same frozen pair; a mismatch fails without
mutation. The commit also records the exact output-admission epoch and a tagged
prefix of that OriginalData before publishing the already-reserved command.
The generation grants no rate, credit, recovery, pacing, or native authority.

Let T_i be the normalized set of nonempty disjoint outstanding tagged ranges,
M_i its byte measure, and V_i the exact uniquely Data-ACKed tag volume. Before
mutating the generation for an already admitted quantum, the implementation
MUST prove 0 < N <= N_i^max, that the range is fresh non-reinjected
OriginalData for this exact output and epoch, and that it overlaps no current
tag. It then tags only the deterministic prefix of length:

    x_i = min(N, F_i - V_i - M_i)

when the subtraction is positive. Only unambiguous MPP Data ACK coverage of
that exact current-generation OriginalData moves tag weight from M_i to V_i.
Reinjection, ambiguous coverage, or terminal cleanup removes overlapping
outstanding tag weight without increasing V_i. Let items(T_i) be the number of
retained ranges. Because every normalized integer range is nonempty, every
transition is clipped to the exact epoch and tagged ranges and preserves:

    items(T_i) <= M_i <= F_i
    0 <= V_i + M_i <= F_i

A first/frontier commit may carry an admitted surplus beyond the remaining tag
deficit; that surplus is useful Product but not qualification evidence. A
rejected parameter, range, overlap, or authority check changes no generation
state. No fallible step may remain between qualification/Product metadata
mutation and publication of the already-reserved command.

Accepted reinjection and Data ACK application for one stream direction share a
serialized order. Exact qualification metadata is recorded before publishing
the corresponding original command, and only an opaque receipt carried by the
exact overlapping OriginalData flight can release a tag. If reinjection is
recorded first, it removes overlapping current tags before a later ACK can
verify them. If exact ACK application occurs first, it may verify the still-
unique tag because a later duplicate cannot have caused that earlier ACK. An
ACK received earlier but applied after reinjection is conservatively ambiguous.
Native-carrier concurrency does not relax this Product-level serialization.

When V_i reaches F_i, q_i becomes one even if the same ACK has no usable timing
sample. Qualification is durable only for that active output incarnation and
epoch. Rate changes, usage, rank, and application-limited observations preserve
it. Stale or Requalifying entry, detach, or exact incarnation replacement
revokes it, advances the output epoch once for that inactive interval, and
resets q_i, V_i, and M_i without erasing unresolved Product debt. After exact
requalification, only a later current-incarnation OriginalData commit can
begin a new generation; predecessor tags cannot be reused.

The retained OriginalData debt invariants are:

    sum(O_i over all exact original owners) = O
    O <= min(W, configured reorder authority)
    O_i <= P_i

E_i is a prospective commit ceiling, not a retroactive debt invariant. Every
new unqualified-additional commit must leave O_i within its then-current E_i.
A first/frontier or previously qualified output may retain O_i greater than a
later E_i after a role transition, qualification revocation, or configured
envelope reduction. Those transitions preserve exact debt under P_i, W, and
reorder authority and admit no new unqualified-additional OriginalData until
Data ACK or terminal cleanup restores current E_i headroom.

Conservative exploratory admission limits the OriginalData an unproven output
may hold while a proven output is available. A qualified regular peer of exact
output i is a different current output of the same stream direction that is
admission-active, non-stale, and qualified, that is Regular by local policy
and by accepted directional usage and not locally `expensive`, and whose
health and lane policy permit payload scheduling on the lane being placed. As
for the structural predicate of Section 15.2, immediately available queue,
flight, receive-credit, or pacing capacity is not part of it.

As the one exception to the first-owner and live-contiguous-frontier rows of
L_i, while unqualified output i has a qualified regular peer, a
throughput-class placement decision MUST NOT apply either row to i. It places
i as an additional output, and only for a quantum of N bytes that satisfies:

    O_i + N <= min(P_i, F)

where F is the configured qualification floor that a generation on i freezes
as F_i. This bound never exceeds E_i, and it holds even when i is the only
output that can currently enqueue. A refused quantum is not consumed: it
remains for the peer or for a later decision. Latency-sensitive placement is
not changed.

F bounds new placement to one qualification window on an unqualified output
while the premise holds. Earlier debt above F remains outstanding. The rule
uses the full F so that a complete quantum may fit after earlier debt drains
even when very few tagged bytes remain to be verified. It admits no extra
quantum across the ceiling.

Outstanding OriginalData and outstanding qualification tags measure different
things. An accepted competing copy removes tag weight while the original
debt remains. Thus even at O_i = F the deficit F_i - V_i - M_i can be
positive. In that case this rule can defer a fresh quantum that would have
contributed evidence, delaying qualification.

Qualification establishes sufficient unique delivery in the current epoch.
It does not establish a current rate or guarantee that the peer can accept
this quantum. A peer can satisfy the structural predicate and fail a separate
capacity, writer, or credit check. Both outputs may then have to wait for
feedback, recovery, or a change of eligibility. The policy trades this risk
for a bound on new unqualified flight when there is a regular peer with
demonstrated delivery. A sole live output has no such peer.

This rule is admission only and is not part of the attachment lifecycle. A
placement decision evaluates it from q_i and the observation that decision
already uses. It ends with the first decision after i qualifies or the
premise fails, and writer-boundary revalidation does not re-evaluate it. It
MUST NOT make an output stale, revoke an output-admission epoch or a
qualification generation, change V_i, M_i, or T_i, or arm a timer. Withdrawal
of a live output for lack of progress remains the placement-persistence rule
of Section 15.2 alone.

An accepted competing copy of a Product range is not delivery evidence and
carries no failure authority. For the range's OriginalData owner, its only
qualification effect is the tag removal stated above. Neither the copy's
publication, nor the volume of such copies, nor a Data ACK that later covers
the overlapped range is evidence that the owner failed to deliver: none of
them may make that owner stale, revoke its epoch or generation, delay or
condition its requalification, or tighten the admission rule above.

Every ordinary positive quantum freezes the current owner's implementation-
defined finite candidate order. The owner tries candidates until one real
writer reservation and every Product authority succeed, then ends after that
one commitment. It does not allocate equal shares. Core Profile 9 does not
claim the Section 10.2 canonical key, `Unrankable` order, or incumbent-
uncertainty comparator as live placement behavior. A future T08b-style
sustained allocator that consumes the component must define and prove those
rules together with its allocation history rather than replacing the current
owner piecemeal.
Backup is considered only after every regular candidate in the current
freshness class fails the exact commit. A backup uses the same L_i rule and one
backup commitment never promotes it ahead of regular candidates for a
successor quantum.

Each exact writer-admission resource owns a checked monotonic capacity
generation. Reservation acquisition or refund, dequeue, close, policy or
class-limit change, and an applied native-ready event advance it when the
transition can change a positive reservation result. A captured proposal
revalidates that generation at commit. Exhaustion invalidates captured
proposals and prevents new reservation on that resource while preserving
dequeue, refund, and terminal cleanup; replacement uses a fresh resource
identity. This generation is a race detector, not byte credit or rate evidence.

A zero-commit regular pass records the membership, lifecycle, Product-
authority, and writer-capacity generations it exhausted. A backup proposal is
valid only while those generations remain unchanged. An external advance
before backup reservation restarts the regular pass. The generation advance
caused by the successful backup reservation is part of that same transaction
and cannot invalidate itself.

A zero-commit scan drops every temporary reservation, arms the relevant source,
Product-authority, writer-capacity, topology, and terminal wakes, rechecks exact
state, and then parks. It cannot spin or treat advisory queue readiness as a
reservation. Additions wait for a successor attempt; removal or replacement is
skipped by exact revalidation.

A positive ordinary commitment is durable successor work. While staged bytes
remain and one exact candidate currently satisfies Product resources, receive
credit, reorder authority, and writer readiness, the direction reconsiders
higher-priority work and attempts a successor quantum without waiting for an
unrelated socket, timer, ACK, or topology event. One actor turn may end after a
bounded number of commits for cooperative fairness, but publishes one coalesced
self-wake before yielding when that same exact predicate remains true. A raced
predicate makes the finite scan arm exact wakes and park; it cannot self-wake
again without positive work.

The response-startup return plan in Section 8.1 is a separate finite one-shot
prefix transaction. Its unresolved prefix ceiling does not refill on Data ACK,
does not become a recurring Product window, and does not alter later ordinary
ranking after finalization.

TCP pool establishment remains owned by Section 7.2 and independent of
instantaneous Product demand. A ready member enters the regular or backup set,
receives no fixed traffic share, and uses the same Product, rank, queue, and
native authorities as every other carrier. No Mbps value, transient utilization
percentage, source address, locator, interface identity, application-flow
count, laboratory condition, or fixed observation window may create, promote,
or revoke a TCP pool member. Exact native failure changes liveness immediately;
planned changes follow Section 7.2.

Core does not infer a common bottleneck from path membership or transient
comparative throughput. It makes no claim that more carriers aggregate
capacity, that two carriers are independent, or that one scalar group can model
overlapping shared resources. Such inference is outside Core Profile 9.

#### 15.1.2 TCP peer-prefix supply

Each exact TCP carrier actor owns one physical reliable-payload account per
original-sender direction. Every committed `STREAM_DATA` payload byte, including
recovery copies, increases that account. A matching authenticated ordered proof
receipt confirms its cumulative prefix. Logical Data ACK, cancelled source,
silence, discarded correlation and successor installation MUST NOT refund it.
Actor termination retires the account without transferring it to a successor.
Native retransmission, framing, datagrams, receiver reorder storage and
per-stream Product debt remain distinct units and owners.

After each data transaction, including a small final tail, the sender appends
an existing `PATH_PROOF_DATA` token, at most eight bytes within the payload limit,
in the same ordered write transaction. Retained correlations are bounded by
`max_ack_ranges`; saturation
preserves early receipt opportunities and the newest cumulative prefix. A
correlation retains its preceding emitted prefix and its original sending and
receipt interval provenance. Eviction discards measurement detail, never byte
custody. An authenticated receipt with unusable timing still confirms bytes;
it MUST NOT fabricate a timing sample.

Either TCP sender can also time an ordered peer exchange on the same
carrier from a matched proof for a write that began with the account
empty and covered at most one service quantum. The send and receipt
instants belong to that proof. A later write cannot borrow this scope.
A positive interval supplies one observation to the physical peer
clock under the same overlapping-exchange rule.
Preceding unconfirmed bytes, a larger transaction or invalid timing
supply no such observation. Like any later ordered exchange, a
qualifying observation can resolve a local check of the FIFO.
It cannot acknowledge a different proof ID, complete a heartbeat,
grant Product credit, qualify a rate or settle another prefix.
It does not replace a native RTT.

The actor estimates payload service as sampled bytes divided by the larger of
the sending and receipt intervals. It retains the maximum eligible rate over
ten completed-flight rounds. Lower source-limited or intentional probe-limited
samples do not reduce or expire capacity; higher ones may raise it. Subsequent
backlogged observations age previous maxima. Source limitation comes from the
exact Product claim and local supply state, not a later unrelated queue poll.

Receipt aggregation contributes the maximum observed excess over predicted
service from up to ten completed-flight rounds of the current busy period.
A new write after a fully drained interval of at least one minimum RTT
retires the prior excess before further supply. Recompute the preceding
pipe with its existing rate and gain and zero excess, applying both window
bounds. The new burst gain takes effect at the next timed receipt. Shorter
gaps and quiet periods with outstanding payload retain the existing
allowance. This transition changes neither the rate history nor ownership
of previously admitted bytes. Each excess observation is bounded by the
current supply target. A gap in retained correlations loses
arrival timing: the actor restarts the aggregation episode and counts only the
current transaction's volume, even though the receipt confirms the entire
cumulative prefix. Cumulative accounting jumps MUST NOT be treated as an
instantaneous observed delivery burst.

Before a prepared acquisition, reserve its maximum writer quantum against:

    pipe = rate_bytes_per_second * minimum_rtt_seconds
    floor = min(startup_floor_bytes, ceil(pipe) + 2 * writer_quantum_bytes)
    target = clamp(ceil(G * pipe) + extra_receipt_bytes,
                   floor, path_flight_ceiling_bytes)

Use this measured floor only after a backlogged measurement in the
current rate history and while that history is fresh. Before that,
or on expiry, use the startup floor. One quantum covers a partial
transaction awaiting its marker and one covers the next indivisible
writer reservation. Receipt aggregation and the pipe gain still apply.
This changes only the lower bound. Recompute at the ordinary receipt
and idle restart boundaries. If the allowance falls below committed
work, wait for the corresponding peer receipts. Do not recall, discard
or refund bytes already assigned.

The supply gain `G` is 2 for the first four completed-flight rounds and
5/4 thereafter. A write to an empty pipe at least one minimum RTT after
the previous receipt restarts both the custody and supply round counters.
The custody counter measures the age of this busy period. Two other
observations can restart just the supply counter, counting the current
round as its first.

* The first backlogged measurement in a rate history starts the supply
  count even if several small exploratory rounds preceded it. An eligible
  measurement replacing expired rate history starts a new count too.
* A demand-limited sample reaching 1.25 times the saved plateau reference
  without delay inflation starts a new count and clears the plateau.
  Backlogged growth is evaluated separately at the end of its rate round.

A new busy period can retain an earlier valid rate history. A small write
alone gives no guarantee of a new supply window. Several small writes can
fill the available pipe. The four-round horizon allows for measuring a
growing rate and three subsequent rounds of stable service. It is local
supply policy, independent of the congestion controller's startup state.

The initial extra pipe permits continued service as native and relay
windows restart. Under sustained load, one measured pipe keeps the ordered
carrier busy. The additional quarter covers estimation error and RTT
variation. Receipt bursts have a separate aggregation allowance. Increasing
supply can put more bytes into a terminating relay or bottleneck queue
ahead of latency-sensitive frames. A sustained RTT rise can be adopted
through the minimum-RTT refresh described below.

The startup floor is 512 KiB capped by the configured aggregate carrier
`max_path_flight_bytes`. The reserved quantum is at most 64 KiB, the configured
maximum payload and that ceiling. The ceiling is not one stream's `W`; each
actual claim still obeys its Product bounds. This condition also constrains
recovery selected inside prepared acquisition. Control and separately admitted
actor recovery retain their existing admission, and their `STREAM_DATA` copies
remain physically charged. The target is therefore not a hard bound on all
accepted physical work. It changes neither native TCP congestion windows,
pacing, loss recovery nor advertised MPP receive credit.

A lower or equal observed RTT refreshes the baseline immediately. Promoting a
higher baseline requires an observation after ten seconds without refresh,
starting with no prior unconfirmed `STREAM_DATA` and sending at most one writer
quantum. A natural idle exchange may supply it. Otherwise, the actor withholds
prepared acquisition while a captured prefix drains, then permits one clean
quantum. After its proof token is appended to the ordered transaction, later
prepared transactions MAY follow under the existing supply target: they cannot
precede that marker or revoke its issuance provenance. This requires at least
two correlation slots to retain the first probe and the newest tail; a single
slot retains the wait for the probe receipt. Higher RTT promotion still waits
for that exact unloaded receipt. Existing receipt events own these transitions; no
timer grants credit. If separate recovery keeps the pipe occupied at the
captured prefix, or correlation loss prevents a clean sample, the attempt ends
without promoting loaded RTT. Forced attempts are separated by at least ten seconds.
Probe-limited service cannot lower the capacity estimate.

This drain proves absence of prior owned reliable payload, not absence of
datagrams, other traffic, native retransmission or reverse-path queues. It
costs service time and can cause periodic pauses. Native loss detection and
existing path failure/requalification remain authoritative; neither an expired
minimum nor a silent receipt can declare delivery or manufacture healthy state.

A TCP attachment receives the original local window sample and the
observation and expiry instants of the corresponding rate under the
same instance read. Neither the carrier grant nor a later handoff to
the opening task renews them. The diagnostic wire representation cannot
extend the local evidence lifetime.

The actor also publishes its custody facts with the same identity: cumulative
written and confirmed prefix bytes, the instant of the latest confirmed
progress (or of the start of the current busy period), the issuance instant of
the newest confirmed proof token, the current service pace (the latest
sample, including source-limited ones, bounded by the capacity estimate), the
minimum RTT, the latest native observation that saw the socket retransmit, and
whether the current busy period is sustained. A writer issues a token after the frames of its transaction and
claims and writes an OriginalData before issuing any later token, so a
confirmed token issued after an Original's claim proves the peer read that
Original. Section 15.2.4 uses these facts.

Changed physical service snapshots publish with exact carrier identity and a
notification subscribed before observation. Advisory rank evaluates aggregate
physical debt at aggregate rate and per-flow logical debt and next quantum at
that flow's share. Overlapping native, physical and logical drain durations
are compared for Throughput; independently queued source retains its lane's
existing treatment. This private legacy-rank evidence
grants no Product qualification or typed Section 10.2 native-rate authority and
does not change the meaning of `PATH_METRICS` or dashboard native observations.

### 15.2 Reinjection authority, accounting, and timing

Reliable Product recovery is authorized by exact retained range, cause clock,
eligible target, configured-slot publication vacancy, target Product headroom,
and final queue/native admission. It is not authorized by a cumulative byte
percentage.

For QUIC, accepted repair is handed to the attachment's companion ordering
stream from Section6.2. This removes preceding ordinary stream bytes from its
native serialization dependency, not shared connection credit or actual native
service constraints. It grants no additional copy or requalification authority.
TCP retains its configured physical connections and native FIFO semantics;
the companion is not a reason to create an unconfigured TCP carrier.

The compatibility-named `[flow].optional_reinjection_budget_percent` setting
has a Product default of 20 percent. It sets a directional accepted-recovery
accounting and diagnostic target from the bounded startup allowance and unique
bytes acknowledged by MPP Data ACK. A matching MPP inbound/outbound performance
value overrides the local sender default; peers do not negotiate it. Changing
this percentage MUST NOT change Product recovery eligibility, wake time, byte
extent, target reachability, or final admission. Every accepted recovery byte
remains in the exact ledger of accepted Product recovery work, so
implementations can report the configured target and accepted recovery ratio.
Stale-path requalification payload retains the separate accounting and bounded
progress rules specified below. Native transport retransmission and MPP
control frames are outside this accepted-recovery target.

Exact carrier-instance failure permits immediate bounded reinjection on an
eligible live alternative. A measured survivor is preferred, but liveness is
sufficient when no measured survivor remains.

A scoped Data ACK may establish omitted ranges only inside its own scope.
Later positive-only ranges extend known progress but establish no omissions.

The MPP recovery interval uses the original carrier's underlay and
latest path snapshot. A present snapshot supplies its coherent measured
pair or startup prior. TCP uses the peer-scoped estimate. Native
first-leg RTT cannot set a clock for remote MPP progress.

With either pair use `SRTT = max(srtt, 1 ms)` and
`RTTVAR = max(jitter, SRTT / 8)`.

- TCP uses `max(SRTT + max(4 * RTTVAR, 1 ms), 200 ms)`. Only if the
  path snapshot is absent does it use `1 s` instead.
- QUIC uses `SRTT + max(4 * RTTVAR, 1 ms) + 25 ms`. With no path
  snapshot it uses `SRTT = 333 ms` and `RTTVAR = 166.5 ms`, yielding
  `1024 ms`.

These are MPP estimates. They do not read, reset, or replace a native TCP RTO
or QUIC PTO.

After a Data ACK transaction in either direction leaves a retained proven
missing interval, define two absolute clocks for every exact
OriginalData assignment span participating in the candidate extent:
`loss_at_j` is that span's immutable assignment epoch plus the local MPP
Data-ACK threshold, and `fallback_at_j` is that epoch plus the MPP recovery
interval. The aggregate candidate clocks are the maximum corresponding
absolute deadlines, as specified below. The thresholds are:

- For TCP use `5/4 * max(SRTT, supported)`. The support comes from
  measured MPP exchanges on this exact carrier. Without current
  measurements use the startup SRTT.
- For QUIC use `9/8 * SRTT`.

During a sustained increase in delay the paired estimate can lag.
As in the time threshold of RFC 9002 Section 6.1.2, taking the larger
value protects against premature repair during that change. A
single delayed MPP challenge can also describe a pause that has
already ended. Only an independent exchange can corroborate an
additional delay.

Use the same causal rounds as the paired estimator. Keep the
shortest actual interval within each round. The supported interval
is the smaller of the two consecutive round minima. Initialize
support to the first measurement when the estimator starts or
restarts. An overlapping return can shorten the current minimum,
but cannot raise support or spend another estimator update. The
first isolated rise therefore affects the ordinary pair without
renewing a full interruption as the price of a later hole. This
can cause extra copies before a sustained change is confirmed.

TCP socket feedback can terminate at a nearer relay and MUST NOT
supply this observation. This rule does not change the separately
computed fallback or move a retained deadline later.

For a candidate extent, let `loss_at` be the maximum applicable `loss_at_j`
and `fallback_at` the maximum applicable `fallback_at_j`. If any participating
span lacks `loss_at_j`, the aggregate `loss_at` is absent and this proven-gap pre-fallback
speculation is disabled. The separately bounded Latency completion authority in
Section 15.2.2 does not declare an omission or change these clocks. No earlier than `loss_at` and before `fallback_at`,
a sender MAY offer the exact frontier as
bounded speculative repair on a currently measured, distinct alternate,
subject to the exact publication, target, queue, flight, native, and
retained-range bounds defined below. The current recovery owner
ranks eligible alternate repair actions with its existing legacy projected-
path rank while using one common captured positive frontier payload, also
defined below. A future allocator may substitute the Section 10.2 component
only as one part of a proved sustained policy. Alternate ranking uses the
positive repair quantum. Separately, current pre-fallback timing eligibility
compares that alternate estimate with the exact owner's legacy projected-path
estimate using zero **additional** payload, since its retained OriginalData
already contributes to Product debt. This is not a zero-size Section 10.2
action or proof that the alternate will beat the exact retained OriginalData:
the legacy estimate includes aggregate queue and flight, not that range's
measured remaining residence. Exercising or declining this
optional opportunity is local policy and grants no additional traffic
authority. Without a current measured alternate there is no pre-fallback
target-bound candidate; the independent owner fallback remains retained.

The prepared response writer may decline a pre-fallback Throughput race for
a proven gap strictly beyond the current cumulative ACK frontier only if the
peer also reports the frontier byte missing. An unacknowledged lower byte
outside the reported scope cannot establish an earlier obstruction. A prior
copy covering that lower byte grants no evidence of receipt or loss.
This exception uses the exact live TCP owner's ordered marker. It applies
only when normal custody abstains from deciding
the race, newer bytes have been written behind that marker, and the peer has
confirmed progress since assignment within one measured minimum RTT. The
current busy period must have a timed receipt, positive pace and no recent
native repair. Estimate confirmation time as the greater of the unconfirmed
bytes through that marker divided by the current receipt pace and the remaining
time to one minimum RTT after assignment. If this estimate is no greater than
the alternate's arrival estimate, reconsider by the earlier of the original
fallback and one minimum RTT after that receipt. The sender does not restart
the recovery clock or skip that retained range. A newly exposed head, credit
exception, stale or failed owner, or missing evidence retains ordinary
recovery. Queued work and request-side decisions retain their own authority.

At or after `fallback_at`, an eligible measured distinct alternate may perform
bounded repair without an owner-completion comparison, except where an ordered
carrier's custody (Section 15.2.4) owns the decision. Crossing `fallback_at`
does not prove native failure or relax any exact Product or native bound. These
loss and fallback comparisons are
scheduling hints; they do not cap native rate, ordinary Product placement, or
path capacity. Later attempts follow the exact range/slot publication and
immutable repeat-delay rules below.

The repair uses exact target `t`'s current published Product envelope `P_t`,
already bounded by shared `W` and the configured repair and path-flight
envelopes. Recovery MUST NOT reconstruct `P_t` from an unscoped carrier rate or
from a native-window observation of an older epoch. Let `O_t` be exact
un-DataACKed OriginalData on that target and let `A_t^r` be one
repair-admission quantum. This symbol is distinct from the unqualified
OriginalData Product envelope `E_i` in Section 15.1.
Let `d(t)` be exact target `t`'s authenticated configured member slot, scoped
by its underlay. `B_t` is queued ReinjectedData bound to exact target `t`;
`U_s` is target-unbound queued ReinjectedData in the current stream and
direction; and `J_d(t)` is the byte measure of the interval union of every
un-DataACKed ReinjectedData range whose exact attachment remains in current
Product scheduling membership and owns publication in `d(t)`. Repeated
overlapping accepted Product publications for the same range and slot therefore
contribute their interval union rather than a per-attempt sum, while each
accepted Product recovery attempt remains separate in cumulative recovery-work
accounting. Repair bound to another target is excluded. Raw OriginalData
staging, control work, other streams, aggregate path-health Product flight,
and sampled native queue or packet flight are excluded from the repair
accounting below.
The target's Product repair capacity is:

```text
repair_cap_t = max(saturating_sub(P_t, O_t), A_t^r)
R_t = B_t + U_s + J_d(t)
K_t = repair_cap_t - R_t                 (saturating at zero)
```

Those excluded categories do not contribute to `R_t`.

For one logical-stream send direction `s` and byte `x`, let `O_s(x)` be the
complete set of live exact OriginalData output incarnations covering it and let
`A_s(x)` be the complete set of exact output incarnations with unresolved
OriginalData or accepted ReinjectedData covering it. The current query frontier
is the first uncovered retained byte reached under Section 15.2.1. It is distinct
from the positive Product ACK frontier `F`; crossing accepted recovery coverage
advances only the query. Recompute `I_s`, `H_s`, and `M_s` for every query.
Let `I_s` be the byte length of the maximal retained contiguous prefix from
that query frontier on which `O_s(x)` is the same non-empty singleton and `A_s(x)` is
unchanged. A cache or application-write boundary alone does not end `I_s`; a
retained-data hole, ambiguous owner, non-live owner, or exact identity-set
change does. Let `H_s` be the byte length of the uncovered portion of the
current query's retained frontier, let `Q_s^r` be the direction's common
immutable repair quantum captured for target ranking, and let
`M_s = min(Q_s^r, H_s, I_s)`. Ordinary optional repair in both
`Throughput` and `Latency` uses at most the initial-window scoring quantum
(`PATH_OPEN_SCORE_BYTES`, 14,600 bytes with the reference constants). This
limits speculative duplicate traffic. A response `head_race` on a uniformly owned
prefix meeting Section 15.2.3 may cover up to one bulk service quantum
(64 KiB by default) on a qualified strictly faster target. This permits one
rescue of a larger prefix, subject to retained coverage and credit.

For a reported missing response head of an unqualified owner, a selected
qualified regular TCP alternate MAY use Section 15.1's marginal
completion estimate for an earlier race. Require an active, non-expensive
output with observed peer timing, fresh physical rate and no active
latency-sensitive flow. Its nonempty pipe must have a timed receipt in
the current busy period, finite positive pace and no observed native
repair within its retransmission interval. The rate and FIFO observation
MUST belong to the same physical instance and publication.

This estimate discounts already travelling bytes. It retains unsent
queues and excess debt. Its authority ends by the earlier of rate expiry
and one minimum RTT from the last receipt. Recheck that bound for the
actual extent, including any widening. A pending earlier opportunity
arms the earlier wake. This estimate cannot change target ordering,
weaken an active progressing-owner comparison, postpone an existing
opportunity or skip any normal credit, coverage or Apply check.

When an ordinary prepared bulk response repair has a live owner
whose custody has not stalled, the selected Ready alternate can be
materially slower than a non-ready regular peer. The latter must be
active, non-stale, eligible for the repair, non-expensive, outside the
avoid set and have positive repair headroom. Apply the same frame
admission and cause-specific evidence checks as for a ready repair
target. In particular a persistent reported gap requires durable
Product progress or bulk rate evidence. TCP rate evidence here is
stream-local. QUIC can use a current operational rate for the exact
native direction, independently of the stream's own custody.
A live tail without such a report keeps its ordinary admission rule.
The peer must also have outstanding
work with a known progress instant less than one peer PTO ago. Use a
grace interval of one minimum RTT (or peer SRTT when unknown), with
a one millisecond minimum. Silence is the time beyond that grace.
If `peer_eta + peer_silence + peer_grace < selected_eta`, defer the
slower Ready target. Re-evaluate the current alternatives by the earlier
of price equality and loss of that peer's liveness, taking the earliest
such deadline across peers and respecting one millisecond timer granularity.
This response wait does not apply to a speculative early completion or
an early reported-head race.

For a retained candidate range `r` and target `t`, define:

- `M(s,r)`: `r` remains retained and missing at the Product layer;
- `T(s,r)`: the cause-specific immutable recovery clock is due;
- `E(s,r,t)`: `t` is live, policy-eligible, and distinct from every current
  owner of `r`;
- `V(s,r,d(t))`: no current attachment publication overlaps `r` in target
  slot `d(t)`;
- `S(s,r)`: no accepted ReinjectedData copy overlapping `r`, whose exact
  attachment remains in current Product membership, retains an unexpired
  immutable suppression deadline `D`;
- `C(s,r)`: the exact current ordered frontier has the matured
  authority specified in Section 15.2.3;
- `Q(s,r,t)`: the cause-specific retained service extent after the configured
  repair, path-flight, stream, and range bounds; and
- `N(t)`: the exact queue/native reservation can commit.

The final Product recovery authority and byte extent are:

```text
A(s,r,t) = M(s,r) && T(s,r) && E(s,r,t) && V(s,r,d(t)) && (S(s,r) || C(s,r))
             && K_t > 0 && N(t)
L(s,r,t) = min(K_t, bytes(r), Q(s,r,t))
```

Neither expression contains the accepted-recovery accounting percentage. The
lowest ranked frontier is a positive prefix of `r`. After selecting a bound
target, Apply defines its first repair quantum as:

```text
F_t^r = min(L(s,r,t), A_t^r, M_s)
```

Apply may therefore shrink the ranked frontier for exact target capacity but
may never enlarge or skip it. When the exact OriginalData owner remains live,
`F_t^r` is the complete accepted extent of this evaluation; target headroom up
to `L(s,r,t)` grants no suffix beyond the ranked frontier quantum. Exact
terminal carrier failure is separate: because no live owner remains, it may
service the complete cause-specific retained prefix up to `L(s,r,t)`, subject
to every range, slot, Product-capacity, queue, and native bound below.
Target-unbound repair has no independent Product-capacity grant. Before target
binding, its queued extent is bounded by the current query's retained frontier, captured
common repair quantum, retained repair debt, and configured repair and
path-flight envelopes. Queued target-unbound ReinjectedData `U_s` is
conservatively included in `R_t` for every eligible target. At dispatch, after
reserving the actual writer command, Apply recomputes that exact target's `K_t`
while excluding only the current front intent and commits the complete frame
only when its payload fits; otherwise it cancels the reservation and
reevaluates. Queueing unbound work neither creates nor preserves target service
authority.

For every OriginalData assignment span `j` intersecting `M_s`, retain its
immutable assignment time `a_j` and applicable owner recovery interval
`R_o,j`. The exact owner-fallback boundary is
`fallback_at = max_j(a_j + R_o,j)`; the early loss boundary is aggregated from
its corresponding absolute per-span deadlines. Therefore post-fallback
authority begins only after every byte in the ranked prefix has matured.

No earlier than `loss_at` and before `fallback_at`, a permitted speculative
authoritative-gap attempt uses the same `A(s,r,t)` and `L(s,r,t)` expressions.
At or after `fallback_at`, the owner-completion comparison is no longer needed,
but every other term remains unchanged. While the owner remains live, neither
side of `fallback_at` permits an accepted suffix beyond `F_t^r`. Exact terminal
carrier failure uses its separate cause-bounded timing and full-service path;
each slice up to `L(s,r,t)` MUST remain retained and unacknowledged, keep the
same exact identity sets, exclude target `t`, and pass fresh exact Product and
native admission. The first overlap, rejection, or identity change ends that
failure prefix without skipping ahead. All accepted bytes remain in
directional Product recovery-work accounting.

Retained-frontier fallback applies during active sending as well as final
drain. Its initial frontier is the sender's current positive Data-ACK/cache
frontier, refined to exact cached OriginalData ownership and the ranked prefix
above. A service traversal may continue as specified below; it never advances
that actual Product ACK frontier.
Source EOF, empty source staging and scope of historical ACK evidence
are not prerequisites. Suffix receipt or source activity MUST NOT postpone the
original owner's immutable fallback deadline. This local retained obligation
does not extend negative ACK scope or declare omitted/native data lost;
speculative authoritative-gap recovery retains its separate proven-omission
requirement. Existing accepted-copy suppression and exact target/native service
admission apply before another copy, including a copy to a third carrier.

For this retained fallback, an immature adjacent assignment MUST NOT make an
already mature lowest prefix wait. Limit the identity-uniform candidate to
the contiguous mature prefix before ranking, still no larger than `M_s`.
The assignments covering its first byte own its fallback wake; fresh suffix
assignments do not renew that wake. Adjacent mature assignments may share the
existing quantum regardless of cache boundaries. Retain each assignment's
absolute deadline from its first owner observation, subsequently only moving
it earlier. ACK fragmentation inherits that deadline; observing fragments of
one assignment cannot give them different first-observation intervals. This
does not relax maturity for any included byte or any target/native bound.

Product-queue insertion is provisional: it neither consumes final slot
publication authority nor grants native admission. Actual writer Apply owns the
atomic revalidation and commit boundary defined below. Cause clocks remain
immutable. The directional live-owner frontier-floor epoch `G_s` is a separate
successor observation recorded from eligible accepted Product-queue work; it
does not derive service ordering from the accounting percentage and does not
gate an otherwise due cause.

Global retained repair debt and configured resource ceilings further cap
`K_t`.

When ordinary target headroom is full, `A_t^r` is one single outstanding
emergency reserve for the exact directional recovery target. It is not renewed
per range, timer expiry, evaluation, actor wake, or native queue drain.
Target-unbound `U_s` reduces every eligible target's `K_t` until assignment; it
does not mint a separate reserve. After assignment it consumes only its exact
target's reserve. The actual bounded writer-command reservation is the native
admission boundary. After obtaining that reservation, the serialized Product
actor MUST revalidate the exact target incarnation and `K_t` while excluding
the current front intent from `B_t`/`U_s`, prove that no current attachment
Product publication overlaps the frame in `d(t)`, record the accepted exact
copy in `J_d(t)`, and only then commit the writer reservation. Failed
revalidation drops the reservation without recording the copy. The slot
remains occupied for the unacknowledged overlap until Product Data ACK clips it
or serialized removal of the owning exact attachment transfers the slot.
Queue removal, native drain, metric publication, port change, or reevaluation
cannot release or renew that authority.
If the highest-ranked target has neither ordinary service headroom nor
emergency reserve, recovery MUST continue through the remaining eligible
regular-before-backup targets and block only when none can admit the frontier.
Physical flight and deadlines MUST NOT transfer between exact targets. Current
Product repair debt is shared by replacement targets in the same configured
slot while their predecessor remains in current Product membership.
This is Data Sequence service authority, not native congestion
authority: the selected TCP or QUIC sender remains the final enqueue, pacing,
congestion, and recovery authority. These ratios are local approximations
inspired by transport time-threshold loss detection; the TCP ratio is not RFC
8985 RACK and the QUIC ratio is not QUIC's native RFC 9002 loss decision. A
multi-frame cumulative publication carries independently valid scoped frames;
absence of another chunk cannot establish an omission outside a received
chunk's scope. Positive-only updates may fill existing gaps but cannot create
negative evidence. Both directions use
the immutable epochs of every exact OriginalData assignment span in the
candidate extent. For the same exact gap and assignment spans, later owner
observations may move a threshold-derived deadline earlier but MUST NOT restart
an assignment epoch or aggregate clock later. Alternate eligibility and the
advisory action rank are evaluated from the current target; a departed target's
rank MUST NOT be inherited by its replacement. Exact ownership and a live
measured distinct alternate are required for target-bound live-owner repair;
otherwise ACK silence retains the one-interval `fallback_at`. Section 15.2.2
allows one separately accounted speculative completion copy per byte for the
current Latency demand objective; it does not erase or shorten this fallback.

Recovery target ranking and commitment MUST refer to the same first uncovered
extent selected by that query, with an unchanged
identity-uniform frontier. Decide ranks candidate targets using the common
captured payload `M_s`; after selection, Apply may shrink the ranked frontier
only to exact `F_t^r`. For a live owner, Apply MUST NOT extend total service
beyond `F_t^r`; `L(s,r,t)` remains a capacity bound, not authority to append an
unranked suffix.
Sharing the advisory observation under Section 10.1 does not cache a range's
recovery permission. Every examined extent retains its own exact ownership and
exclusion set, assignment-clock observation, target service checks, and traversal
order. A query with no extent requiring target scoring need not capture Native
or health state. A subsequent query and final writer Apply use fresh observations.
These ownership sets describe byte ranges, not stored frame-start keys: a
repair slice may start inside an earlier assignment. Current actor-attached
holders remain in the exclusion set even when temporarily ineligible for new
OriginalData; eligibility filtering does not release their accepted ranges.
Initial target ranking MUST consume the exact ranked extent's exclusion set.
Rejecting a selected current holder at final validation does not substitute
for considering another eligible distinct target at that same frontier.
The first committed repair frame has the same lowest offset, normalized
frontier identity, output incarnation, and writer-capacity generation used by
the current owner's frozen advisory target order, and its payload MUST NOT
exceed `M_s`.
If that frame cannot be committed, that quantum's Apply stops. A new service
query may cross earlier accepted, currently suppressed coverage under the
traversal below; provisional queue intent alone does not permit continuation.
A larger coalesced batch or whole-window throughput estimate MUST NOT replace
the exact frontier-quantum carrier rank or enlarge the resulting live-owner
commit.

#### 15.2.1 Recovery service at an imminent acquisition

Before ordinary coverage traversal, prepared acquisition considers the exact
mature ordered-frontier opportunity in Section 15.2.3. If it cannot produce
a currently committable action, ordinary uncovered recovery continues below;
an ineligible covered head MUST NOT hide otherwise authorized later work.

The actual contiguous Product ACK frontier moves only on positive Product
receipt. A separate service query begins with exact retained outstanding
coverage and may pass earlier coverage of accepted recovery copies whose
suppression remains current. This admits a distinct independently due quantum
without waiting for the preceding copy's ACK. Passing it neither declares
receipt nor releases its native, configured-slot or Product debt.

At the first uncovered retained extent, query that extent's own immutable
assignment clocks, cause/evidence, exact ownership sets and eligible target.
An immature or unauthorized uncovered extent stops traversal; no preceding
head's age or authority can be borrowed, and no attractive later suffix can be
skipped to. Provisional Product queue intent prevents duplicate proposal but
does not grant accepted-service continuation. Expired suppression makes the
older range eligible for reconsideration without vacating its occupied slot.
ACK, cancellation and attachment retirement reconcile their existing exact
coverage and debt, not a second persistent delivery ledger.

Each next positive quantum is independently ranked and revalidated under the
same `A(s,r,t)`, `K_t`, `M_s` and `F_t^r` bounds. Accepted coverage and occupancy
are updated before querying another extent. One quantum does not authorize an
unranked suffix or all younger assignments. Every publication counts against
finite existing writer-turn work bounds.

Before a prepared Original acquires a Ready target opportunity, the sender
MUST consider due executable recovery or an authorized Section 15.2.2 completion
copy for that opportunity. Keep higher
traffic-class arbitration and already owned partial or staged writes intact.
Use the existing normal repair reservation and atomic Product/copy/slot Apply,
with supplied Native observations and the current selected Native fence. Do not
resample Native while holding the final Product owner or nest another Native
fence inside it.

A recovery-queued acquisition result means the actual carrier repair command
and accepted-copy ledger committed, not that provisional Product intent was
queued or native packetization completed. It consumes that Ready epoch, leaves
unnumbered source and Original offsets/debt unchanged, and returns the weak
source notice through normal arbitration. A refused reservation changes none
of those owners. Subsequent acquisitions reconsider due recovery before fresh
Original commitment rather than waiting for a Product actor roundtrip or ACK.

Preserve and finish any previously staged Original batch across that handoff,
including deferred input and exact command charges. QUIC's separate repair
worker may transmit before an ordinary batch finishes; no cross-stream ordering
is promised. A policy requiring prior batch settlement must yield without
publishing repair until that settlement is complete. It may not discard an
owned batch to create apparent priority or queue vacancy.

#### 15.2.2 Bounded Latency completion opportunity

A quiet latency-oriented exchange may never produce later Data ACK evidence,
and an impaired owner's RTT/variance can make its recovery interval much longer
than useful interactive completion. Native recovery opportunity and duplicate
control remain the purpose of the ordinary fallback. They do not establish a
latency-completion budget. A sender therefore MAY spend one additional copy per
retained Original byte under its existing current `Latency` demand objective,
without waiting for `loss_at` or `fallback_at`. This is speculative completion,
not evidence of application blocking, loss, or native failure. A healthy reply
already delivered while its ACK returns can present the same local state.

The query uses Section 15.2.1's first serviceable retained prefix, one exact live
Original owner, and a distinct current Ready output. The completion output may
use its ordinary admitted startup prior; bulk qualification is not a prerequisite
for this bounded speculative opportunity. That prior remains unmeasured and MUST
NOT be published as healthy capacity evidence. The ordinary proven-gap and
matured-fallback target policy remains unchanged. If early completion is selected,
rank its targets with completion authority from the same captured observations,
including when the retained prefix also has proven-gap evidence. It retains
ordinary target ranking, source arbitration, common-extent bounds, Product/native/queue/slot
admission and all accounting. It MUST NOT skip an older unsuppressed obligation
to find an uncopied later suffix. For early authority the candidate MUST be
clipped before any overlapping previously accepted ReinjectedData byte. If such
a copy covers the first byte, early authority is spent there; only the existing
normal recovery rules can authorize another copy.

All raw accepted copies consume this per-byte opportunity, regardless of cause,
suppression expiry, output detach or replacement. Raw flight coverage remains
until positive Product ACK removes the corresponding Original need. ACK splitting
preserves exact surviving coverage. Final Apply MUST revalidate current Latency,
retained Original identity, distinct current target, and absence of *any* raw
accepted copy, atomically with normal flight publication. A queue refusal spends
nothing; an accepted copy remains spent even if its native write later fails.
No lane reset, timeout, fresh metric or path incarnation refills this authority.
The response flight-lock transaction and serialized request Product owner enforce
the same rule. No separate historical delivery ledger is required.

For Latency Original bytes `L`, added early-copy bytes `E` satisfy `E <= L`.
Overlapping copies also invalidate Original qualification uniqueness under the
existing rules; a short stream can remain on its startup prior. Native
retransmission and separately authorized normal recovery remain additional
accounted work; this is not a two-times total-wire bound. Continuous Latency work
may incur up to one full extra Product copy. Existing demand-episode admission
and promotion bound startup work before Throughput classification. Established
Throughput receives no new early authority. Current classification is a service
objective, not an application-message parser or proof of independent bottlenecks.
No payload size, port, protocol preference, new timer or concurrency cap selects
this opportunity. Shared constraints and many demanded latency flows can reduce
its benefit; ordinary comparative validation must include those traffic costs.

This authority is used by prepared acquisition and represented as a completion
copy, separately from the candidate's proven-gap or matured-fallback authority.
It does not change Original ownership, native first-packetization admission,
carrier congestion control, source offsets, native ACK meaning or the immutable
owner fallback. Control and already-owned writer batches retain their lifecycle.

Let `G_s` be the directional live-owner frontier-floor successor epoch. When a
target-bound live-owner gap or speculative-tail repair batch is accepted into
the Product queue at or after its owner boundary while the current `G_s` is due,
the successor value is fixed from the selected alternate's observed MPP
recovery interval. An accepted target-unbound tail instead uses the then-
observed original-owner tail interval. If one serialized batch admits frames
with different exact targets or owners, the interval is the maximum of every
actually admitted frame's applicable interval; rejected or overlapping frames
contribute nothing. Further accepted work while `G_s` is in the future does not
renew it. Contiguous unique Data-ACK frontier progress may extend `G_s` by one
retained recovery interval; sparse suffix ACK release, polling, target changes,
and metric changes do not. `G_s` is a non-gating observation and wake: an
otherwise due cause remains actionable while `G_s` is in the future. `G_s`
neither creates nor releases `J_d(t)`, configured-slot vacancy, Product
headroom, or native admission. A later target-bound attempt reselects a
currently measured alternate and remains bounded by its available Product
service window. ACK receipt, recovery deadlines, carrier-capacity release, and
output-model publication all return through the same stream-owner evaluation.

A contiguous live tail without an authoritative gap uses the same structural
authority and immutable repeat-delay model. After the owner boundary, its
complete accepted extent is the ranked quantum `F_t^r`; target-unbound native
dispatch revalidates exact `K_t`, slot vacancy, and the writer reservation. The
accounting percentage changes none of these outcomes.

For the finite-drain rule below, MPP Data ACK progress means newly
acknowledged unique Product bytes. Receipt or republication of an unchanged or
subsumed Data ACK remains stream activity but does not rewrite an
OriginalData range's assignment age.

Once the sending application fixes a final offset, a remaining exact
OriginalData range also has an immutable finite-drain age from its original
assignment. After one owning-path MPP recovery interval, the sender MAY race
one bounded frontier quantum of that range on a distinct output
when both outputs have current carrier service evidence and the current
ordinary advisory retention rule favors the alternate. A future Section 10.2
consumer may use its `S/U` comparison only after the sustained allocator is
specified. Because the OriginalData owner remains live, Apply cannot extend
this finite-drain attempt beyond its ranked frontier quantum `F_t^r`.
Partial Data
ACK progress shrinks the retained range but does not rewrite any remaining
original Product flight's assignment time.
This finite-tail rule does not mark the original attachment stale, withdraw it
from ordinary placement, or replace native recovery. Exact range identity,
repeat-delay suppression, shared receive credit, slot vacancy, queue, flight,
repair, and reorder bounds continue to apply.

When response finite-tail Decide ranks and sizes an exact alternate output,
the serialized intent MUST carry that exact output incarnation and a finite
validity deadline through Apply and native dispatch. Dispatch revalidates its
current Product and native admission and either commits that same output or
cancels the intent for fresh evaluation; it MUST NOT silently retarget the
already-ranked batch. Exact output replacement or validity expiry removes the
intent so it cannot remain as an impossible Product-queue head.

For placement persistence, a distinct structural Product alternative exists
only when, after excluding the candidate owner, ordinary regular-before-backup
selection for the effective current lane contains a current exact, non-stale
attachment whose carrier is authenticated and ready, whose Product admission
and accepted directional usage are active, and whose local health and lane
policy permit payload scheduling. Failed, draining, retired, control-only for
a payload lane, or otherwise lane-ineligible attachments do not qualify. A
native or Product rate sample and immediately available queue, flight,
receive-credit, or pacing capacity are not part of this structural predicate;
every actual recovery commitment still MUST pass those ordinary bounds.

While that distinct-alternative predicate holds, original placement in either
direction stops selecting a non-progressing attachment after four TCP MPP
recovery intervals or three QUIC MPP recovery intervals. Every exact
unacknowledged OriginalData range owned by that stale attachment then becomes
connection-level reinjection work on a distinct non-stale attachment. This is
placement withdrawal and bounded live-tail recovery, not negative evidence
that every such byte was lost. Native recovery remains active. The work is
admitted through the existing shared receive-credit, retained-range, repair,
queue, and native-enqueue bounds.

When several stale or detached OriginalData owners have due retained ranges,
their historical qualification-entry order MUST NOT define recovery service
order. The sender evaluates due byte ranges in increasing Data Sequence order,
including interleaved ranges belonging to different owners, against currently
eligible exact targets. A blocked target MUST NOT block an independently usable
target; accepted-copy suppression and configured-slot ownership still apply.
This orders currently eligible structural work, not a prediction that an
earlier Original will never arrive or that every lower range must be acknowledged
before a later range can enter service.

The preferred implementation keeps structural recovery obligations in the
retained source/flight ledger and selects them at the existing bounded sender
dispatch boundary. A transient range view may be collected once per dispatch
batch; it MUST NOT become a persistent suffix reservation that prevents a newly
eligible lower range from using the same target. Successive ranges can consume
the existing full structural service allowance within the same batch, without
an ACK-per-frame wait or the live-owner hedge quantum being imposed on failed-
owner recovery. Exact target selection and native Apply remain authoritative.
Direct recovery includes other queued repair debt in admission. An unrelated
queue head is not a reservation for the current range.

For direct request recovery, arm the carrier capacity wait before observing
service. Exclude a full repair command lane from the current range's
comparison before projecting delivery prices. Require current peer usage
and permission for the request's traffic class even when comparing the
cost of a prompt repair. This observation reserves no capacity, changes
no path state and cannot withdraw an accepted copy. Recheck availability
for the next range and reserve the exact command at publication.

A repair dequeue that makes room in a full lane wakes capacity waiters
without waiting for a native write. The writer retains its byte charge
until settlement. A wake is an opportunity to reconsider the lowest
pending offset and does not guarantee a free slot at the next attempt.

Recovery suppression is exact-range state, not one clock for the complete
owner. Pre-commit overlap in the sender-service queue suppresses duplicate
intent only until carrier commitment. With a reserved command slot or
direct writer opportunity on the selected exact recovery carrier, final
writer Apply samples that carrier's immutable observation, computes one
MPP recovery interval, and stores the absolute deadline
`D = accepted_at + interval` with the accepted ReinjectedData flight
before committing the work. `D` is
distinct from the provisional successor observation `G_s`. It covers only that
copy's Data Sequence range and MUST NOT delay a disjoint range with no current
overlapping recovery copy. Later RTT, jitter, rate-model, lane, policy, usage,
qualification, ordered-drain, port-hop, or incarnation changes alone MUST NOT
move `D` or mint another publication owner in the same configured slot.

While any overlapping accepted copy whose exact attachment remains in current
Product membership has `now < D`, `S(s,r)` is false: ordinary duplicate recovery
of that range is suppressed globally across the current target set, including
a different otherwise-vacant configured slot. Only the exact matured
ordered-frontier authority `C(s,r)` in Section 15.2.3 may bypass this
same-range delay; it does not change `D` or vacate any occupied slot.
After every such `D` expires,
another eligible structurally vacant slot may be evaluated. Expiry only ends
this global same-range suppression. It does not release `J_d(t)`, make the
accepted copy's own slot vacant, or satisfy any other term of `A(s,r,t)`. Native
queue drain, packet ACK, stream write completion, deadline expiry, and another
timer MUST NOT release `J_d(t)`; Product Data ACK or serialized exact-attachment
removal remains necessary for that publication transition.

The request's unbound tail-work producer MUST apply the same exact-output
exclusions and current target availability as dispatch before publishing work.
If no distinct eligible output exists, it MUST NOT repeatedly recreate a tail
proposal that dispatch removes without sending. An expired suppression clock
alone cannot change that result. Temporary carrier-capacity blockage or a
registered attachment awaiting its ordered terminal retains the existing
queued wait; final Apply still revalidates the selected output. New membership,
model publication and retained feedback may enable a later observation without
an additional retry timer or a release of accepted-copy custody.

Exact attachment removal closes further Product publication through that
attachment and transfers the configured-slot publication key to a successor.
Removal and final Apply MUST be serialized by the same membership boundary: an
Apply that loses the race cannot record Product flight or publish its reserved
native command. Removal does not assert peer settlement; predecessor bytes
already admitted to the native carrier may still arrive and are deduplicated
by Product offset. Any accepted Product recovery work for the predecessor
remains in cumulative recovery accounting, but no longer consumes current
attachment slot debt.
Product Data ACK clips or retires the retained range directly. The existing membership
notification MUST wake the serialized stream owner after removal; an
implementation MUST NOT depend on an unrelated timer, capacity, ACK, or metric
event to observe that transfer. The structural alternative predicate gates a
new Product recovery commitment; it is not the lifetime of a physical attempt
already committed. If no other exact target is eligible when recovery is
evaluated, MPP waits for Data ACK, a target-set change, a later cause wake, or
exact attachment removal instead of duplicating native recovery on the same
survivor. The successful commitment directly publishes `D` into the actor's
durable one-shot wake, even if `D` becomes due before the next serialized actor
observation. That next exact-state observation reconciles or cancels a future
wake after Data ACK or exact attachment removal. A due one-shot is consumed
by the serialized recovery pass before awaited topology work; an unrelated
ready event cannot erase it, and consuming one due deadline MUST preserve a
later deadline for a disjoint copy. A due `D` requests reevaluation; it does
not itself create or deny structural publication authority. Rejection of a
completed topology open MUST transfer the exact uncommitted stream to the
carrier-owned retirement mailbox,
which preserves detach-before-close ordering without making the Product actor
await bounded command capacity; completed-open ready-drain therefore cannot
hold the actor across an armed `D`. Thus every range is accepted at most once
by each exact reliable target incarnation until MPP Data ACK covers it or that
exact attachment is removed from current Product scheduling membership, while
the existing queue, exact Product flight, repair, native admission, and stable
slot/range bounds limit aggregate work. For any session,
direction, logical stream, Product range, underlay, and configured member slot,
at most one current attachment owns publication authority at a time. Repeated
definitive attachment or carrier failures may require repeated physical
attempts; no finite cumulative-attempt bound can also preserve liveness across
an unknown finite failure sequence.

Lifecycle and Product qualification are independent state axes. The
directional attachment lifecycle is `Active`, `Stale`, `Requalifying`, or
`Detached`; an active exact incarnation separately owns the `q_i` and
qualification generation defined in Section 15.1. Stale entry revokes that
Product qualification generation and makes `q_i = 0`. Entry into
`Requalifying` or `Detached` has the same output-local clearing rule. It does
not terminate the physical carrier or rewrite native-controller state.
Neither a later requalification nor an otherwise equal path identifier
inherits output-local Product evidence.
An exact requalification receipt moves
`Requalifying` to `Active(q_i=0)` under the already-advanced output-admission
epoch, and only the ordinary capped-volume rule can
later produce `Active(q_i=1)`. `Acquiring` is therefore a derived description
of an active unqualified attachment with a current generation, not a fifth
lifecycle state and not rate authority.

A stale attachment remains a sole-survivor fallback when no non-stale active
attachment is schedulable, but fallback use MUST NOT clear or rewrite its stale
evidence, start a qualification generation, or set `q_i`. Product drain or
ordered detachment already withdraws new placement and therefore MUST NOT
suspend retained stale-owner recovery through a distinct structural
alternative. Completion of exact detach transfers any remaining range to
exact-failure recovery without creating a Data ACK gap. The carrier remains
connected and native recovery continues throughout its owned lifetime.

Stale or requalifying payload evidence MUST NOT by itself suppress terminal
control such as `STREAM_FIN` on an otherwise eligible sole-survivor fallback.
An available non-stale active policy-eligible output retains preference over
that stale fallback; queue pressure alone does not remove the preference.
Terminal publication retains exact carrier admission and stream ordering; it
does not clear stale evidence, grant payload credit, or establish delivery of
the declared final offset. Losing the last fresh attachment therefore cannot
turn the remaining stale attachment's valid FIN operation into session closure.

Requalification arbitration owns one bounded cyclic cursor per stream
direction and never changes ordinary Product order or an attachment's
configured Regular/Backup usage. With no transaction pending, stale entry,
pending completion or expiry, retained-copy arrival, optional-budget or
critical-authority availability, writer-capacity change, topology or policy
change, and exact terminal change each trigger one pass. The pass freezes the
finite exact stale attachment incarnations that are currently authenticated,
policy-eligible, and able to carry the direction, beginning after the last
surviving cursor boundary. Locator strings and reusable path IDs are not cursor
identity. Regular and Backup attachments share this non-delivering maintenance
ring; successful proof never promotes Backup usage.

One pass visits each frozen target at most once. A removed, replaced, already
requalifying, locally blocked, or otherwise changed target is skipped without
rewind; a failed reservation is refunded; additions wait for a successor pass.
Successfully publishing one probe advances the cursor to that exact target,
moves it to `Requalifying`, and ends the pass. If no target commits, the actor
arms exact retained-data, budget/critical-authority, writer-capacity, topology,
policy, pending-deadline, and terminal wakes, rechecks, and parks. An empty
pass cannot poll or self-wake. Probe-ID exhaustion disables only new
requalification transactions for that session direction without wrapping;
ordinary Product recovery and exact cleanup continue.

Call a frozen target visit-admitting when, at its serialized visit, retained
copy identity, budget or critical authority, Product resources, and the exact
writer reservation all revalidate and that reservation succeeds.
For an initial finite eligible cohort of size `n` with no exogenous membership
or policy changes, suppose retained probe bytes and recurring budget or
critical authority exist, every still-stale target is visit-admitting when
visited, the actor and deadlines are fair, and each prior pending transaction
completes or expires. Within `n` successful probe publications, every initial
target has then either been selected or already left stale lifecycle through a
successful requalification or terminal. A failed target returns to `Stale` on
expiry after the cursor has advanced, while a successful target needs no
further attempt. If one target is locally blocked, the cursor does not let it
block the rest; if it later becomes admitting and publishes the exact capacity
wake, it is selected within `n` subsequent successful publications under the
same remaining premises. This is bounded attempt
fairness, not a delivery promise. Core claims no wall-clock recovery under zero
native or reverse service, persistent higher-priority starvation, absent
retained bytes, permanently unavailable writer authority, exhausted
identifiers, or continuously changing membership.

Re-entry uses `STREAM_REQUALIFY_DATA` and `STREAM_REQUALIFY_ACK`. At most one
requalification transaction may be pending in one stream direction. The
sender copies one bounded retained Product quantum and transmits that copy on
the selected stale attachment. The quantum MAY have any retained OriginalData
owner, including an evidence-ineligible sole-survivor fallback owned by the
selected attachment itself. Owner qualification is not a safety input: the
probe remains non-owning and the exact probe ACK enters only `Active(q_i=0)`.
The probe carries its stream ID, a nonzero
monotonically allocated probe ID, the copied range offset, and the bytes. It is
data-bearing for reachability, native service, queue admission, and extra-traffic
accounting, but it does not own or deliver that Product range: it is not
inserted in the receive map, does not extend Data ACK scope, and does not
enter Product flight or delivery evidence. OriginalData therefore remains the
only Product owner, and a lost or reordered probe cannot create Product
head-of-line blocking or make its OriginalData owner's ACK ambiguous.

The receiver authenticates and fully processes the frame under the ordinary
carrier session and returns `STREAM_REQUALIFY_ACK`, echoing the stream ID,
probe ID, offset, and payload length. For one session and stream direction,
define exact probe identity
`P = (stream_id, probe_id, offset, payload_bytes)`. The original sender's one
non-reused pending lookup binds `P` to one exact forward attachment incarnation
`T(P)`. The attachment `R` carrying the ACK is only authenticated reverse
service: it MUST be attached to the named stream in the same authenticated
session, but need not equal `T(P)` and MUST NOT select, replace, or inherit the
target.

The receiver owns at most one exact pending requalification receipt per stream
direction. In one finite pass it MUST attempt one identical ACK on every
currently attached authenticated reverse output whose control queue accepts it
immediately. The probe-carrying attachment MAY be visited first, but preference
is ordering only and MUST NOT end the pass. If at least one copy is accepted,
the pass completes the stream-owned receipt, no later capacity wake retries that
probe, and native reliability owns every accepted copy. If no copy is accepted,
the receipt remains with the logical stream rather than the ingress carrier.
The stream actor MUST prearm all current candidate control-capacity edges before
retry and MUST also wake on attachment membership and terminal changes.

Let `K` be the set of outputs that accept a copy in that pass and `W_ack` the
normalized encoded work of one ACK. The transaction accepts exactly
`|K| * W_ack` work, bounded by the configured live attachment count, and its
delivery delay is no greater than the minimum native service delay in `K`.
Thus fanout gives a finite recovery bound only when at least one accepting
reverse output has finite service. Core claims no such bound when every reverse
writer stalls. Queue admission alone cannot justify choosing one output: for
any deterministic single choice there is an indistinguishable execution where
that writer stalls while another queue-admitting writer has bounded service.

The receiver retains the greatest accepted exact probe tuple after publication.
A lower probe ID is a stale no-op. An equal ID with the same tuple coalesces
with a still-pending receipt and is otherwise a no-op; an equal ID with a
different tuple is a protocol violation. A greater ID supersedes an older
zero-publication pending receipt, which permits sender expiry and legal
cross-attachment reordering without unbounded replay fanout.

On ACK receipt the sender first authenticates `R`, fully validates `P`, resolves
only the exact pending `T(P)`, and then applies the dedicated requalification
effect. A different session,
unattached return carrier, mismatched field, reused ID, stale or absent target,
`PATH_PROOF`, or generic `STREAM_ACK` does not change
qualification state. Target terminal or expiry before effect application makes
the effect stale; a successor never inherits it. Return-attachment terminal
after accepted-receipt linearization cannot retroactively invalidate it.

An exact probe receipt proves only forward directional attachment reachability
plus authenticated reverse session service, activates the already-advanced
output-admission epoch described in Section 15.1, and moves only `T(P)` from
`Requalifying` to `Active(q_i=0)`. It grants no Product, qualification, rate,
usage, health, or native authority to `R`, and MUST NOT restore the target's
prior Product rate, qualification generation, or assignment authority.
Applying that exact effect retires the pending proof identity and publishes the
same successor cursor-pass wake as expiry. The first later exact
OriginalData commit on that attachment freezes a fresh `F_i` and starts the
successor generation under the bounded new-attachment acquisition envelope.
Only exact unique Data ACK coverage that advances its capped `V_i` to `F_i`
sets `q_i=1` and restores qualified `P_i` authority. One post-probe byte, a
native ACK, a capacity-measurement receipt, or a valid low-volume rate sample is
insufficient.

`STREAM_REQUALIFY_ACK` is Product-neutral recovery and settlement control. A
planned drain's Product-admission fence MUST NOT reject it while that carrier's
ordered-control queue remains open, and an accepted copy drains in order. A new
`STREAM_REQUALIFY_DATA` remains data-bearing and Product-admission-gated after
drain begins; a copy already accepted before drain is processed normally. ACK
publication neither cancels drain nor revives or qualifies its return carrier.

Loss of the probe leaves Product ownership unchanged. At successful
publication the transaction freezes the absolute
deadline `D = published_at + stale-attachment recovery interval` from that
exact attachment snapshot. The sender MUST compute `D` by checked addition
before publication; failure refunds every provisional reservation, publishes
no probe, advances the finite pass, and never saturates or wraps. Exhaustion of
the monotonic deadline domain for every candidate disables new
requalification deadlines for that exact session direction. Later metric, role, or policy
changes do not move `D`. At `D`, expiry cancels and refunds a still-removable
queued probe reservation. Work already accepted by the native transport
follows that transport's ordinary ownership and terminal path. Expiry retires
the pending proof identity, returns the target to `Stale`, publishes the next
cursor wake, and cannot leak or double-retire work. A late ACK's expired
requalification effect is a stale no-op. The next selected attempt
uses a fresh probe ID. Probe bytes consume the existing optional extra-traffic
budget and remain charged. Budget exhaustion MUST NOT permanently prevent
re-entry: one minimum useful recovery quantum may be sent per exact stale
interval as critical recovery debt, still subject to the single-pending,
retained-range, queue, pacing, and flight bounds. Thus one stream direction
can add at most one recovery quantum instantaneously and, under persistent
probe loss, at most one quantum per stale interval over time, excluding frame
headers. Later optional reinjection authority remains reduced by that debt.

The placement-persistence clock is independent for every exact attachment
incarnation that owns evidence-eligible OriginalData intersecting explicitly
proven Data ACK gaps. Positive ACK ranges are released before this decision;
neither an unknown interval between scopes nor its retained flights are
authoritative omissions. A positive-only ACK may fill an omission but cannot
create one. A successful OriginalData commitment, ACK silence outside the
proven missing set, and retained
work not covered by such an omission MUST NOT arm placement withdrawal.

When the distinct-alternative predicate holds, the first stream-owner
reconciliation that observes an authoritative omitted owner arms its clock.
The predicate is evaluated using the effective current Product traffic class,
not a control, reinjection, default, or enclosing-loop lane. At arm time,
compute the owning attachment's then-current MPP recovery interval from that
exact incarnation's underlay and snapshot. The placement-persistence interval
is four such intervals for TCP and three for QUIC, and the stored deadline is
the absolute arm instant plus that interval. While the authoritative omitted
owner and predicate remain valid, scheduler polls, timer wakes, queue or
capacity notifications, or RTT, jitter, loss, and model changes MUST NOT move
that absolute deadline earlier or later.

Only a Data ACK transaction that newly acknowledges evidence-eligible
OriginalData bytes unambiguously attributable to that exact owner and output-
admission epoch may replace its deadline. The attachment carrying the
`STREAM_ACK` is
irrelevant. If authoritative omitted owner bytes and the predicate remain after
that progress, the replacement deadline is the transaction observation instant
plus a newly computed then-current placement-persistence interval; otherwise
the clock is removed. An unchanged or subsumed ACK, ambiguous duplicate or
reinjected coverage, progress attributable to another owner, native TCP or QUIC
ACKs, `PATH_METRICS`, requalification ACKs, and polling MUST NOT replace or
restart it. Progress or gap repair elsewhere and movement of the lowest missing
frontier MUST NOT restart it.

Every transition that can change the predicate -- authoritative ACK gap set,
effective directional lane, exact attachment membership or incarnation,
readiness, accepted directional usage, local health or policy, drain,
retirement, or failure -- MUST trigger stream-owner reconciliation.
While any proven-gap request candidate exists, the client stream owner
MUST arm path-model publication from a generation captured before observing
the predicate. A generation change is reconciliation work even when no
alternate and therefore no placement-persistence clock existed previously; an
unchanged generation remains pending and MUST NOT create a polling loop.
Reconciliation uses the direction's current lane. It preserves an existing
absolute deadline unchanged when the authoritative omitted owner and predicate
remain valid, removes the clock when the owner has no authoritative outstanding
OriginalData, the predicate is false, or the exact incarnation departs, and
arms a missing clock at that reconciliation instant when both become true.
Reconciliation itself is neither assignment nor Data ACK progress and MUST NOT
restart a surviving clock. Attachment staleness remains stream-local; only
exact carrier-instance failure is session-wide.

Exact terminal carrier failure, persistent live-owner gaps, and live tails use
their respective cause clocks and the same structural Product authority, but
not the same service extent. Exact terminal failure may use the full
cause-specific extent `L(s,r,t)`; a persistent gap or tail whose OriginalData
owner remains live is limited to its exact ranked frontier quantum `F_t^r`.
The directional accounting target cannot deadlock or reduce either bounded
service. Every accepted recovery byte remains charged to exact Product
recovery-work accounting. Exact retained ranges, configured-slot publication
vacancy, queue, flight, distinct-output, target-capacity, and repeat-delay
bounds continue to apply.

#### 15.2.3 Credit-blocking or receiver-reported frontier recovery

An untimed prefix confirmation releases acknowledged bytes but cannot
supply an in-episode service witness. A still-progressing owner can lose
its lead without a further ACK. A pending optional race checks the first
instant of strict advantage together with the propagation gate, before
the independently due ordinary repair and custody expiry.

A prepared writer in either direction MAY race one uncopied Throughput
quantum at the current contiguous frontier when an applied scoped peer report
covers that exact missing range. This requires a sole live Original owner
whose carrier custody has not confirmed delivery and a distinct, currently
Product-qualified Ready output with ordinary repair space. The writer
revalidates the owner's qualification state and the applicable opportunity
at final selection.

**Established QUIC owner.** An earlier qualification proves past service.
It does not establish timely service of the reader's current missing byte.
Require the exact unresolved FIFO position, an observed QUIC RTT and a
positive minimum RTT on that connection. A long base RTT alone is
insufficient. Compare half the excess of current SRTT over minimum RTT
with the full delivery price of a regular, non-expensive qualified
alternate. Only a strict advantage for the alternate admits this race.
Give the Original at least one baseline round and at least one alternate
service interval from its assignment. The copy must still project arrival
strictly before both its ordinary repair opportunity and the original
fallback. Recheck at the first qualifying instant when a window remains.

This is the scheduler's one-way approximation. Reverse-path queuing may
inflate it. The exact receiver report, one-use rule, full alternate price
and single-assignment restriction limit this cost. The sender does not
declare a loss, rewrite either RTT, or disable native recovery. An
advancing native prefix alone cannot veto this separate opportunity
at the reported head.

**Unqualified owner.** Preserve the initial trial opportunity as follows.

An active bulk-regime `Progressing` owner first receives its normal
propagation opportunity. A race needs silence for at least
`min_rtt + min(rttvar, min_rtt)` or a FIFO backlog exceeding
`2 * min_rtt`. In the first case, an earlier visit can schedule a wake at
`progress_at + min_rtt + min(rttvar, min_rtt)`. Compare the alternate
against the silence-adjusted custody projection and the ordinary custody
repair deadline. Section 15.2.4 defines the additional FIFO check for
QUIC owners. With `Stalled` custody use the scheduler's completion
projections and the ordinary custody deadline. With absent custody or
`Progressing` outside that regime use the scheduler's projections and
the ordinary target deadline.

The alternate must have a faster current completion projection than the
owner. One alternate service interval must already have elapsed since the
Original assignment. Starting the copy now must still project arrival
before ordinary repair on that alternate would become due. Section 15.2
defines the limited marginal comparison if applicable. Both request and
response repair ranking account for estimated ordered-quantum loss
delay on QUIC. This cost can change the ranking without excluding QUIC
when it still offers the earliest service.

In the request direction, require a current native repair observation
on the exact Original FIFO. Its accepted payload position must include
the marked end of the range, and its confirmed position must still be
below that end. This is a risk to delivery, never proof that the Original
was lost. The offer expires no later than one owner recovery interval
from the observation. This leaves an unimpaired trial its chance to earn
exclusive acknowledgment and increase its allowance.

**Common scope.** Only a qualified regular, non-expensive alternate
may supply an early reported-head race in either direction, including
a trial owner at full price. This does not preclude ordinary recovery
on a policy fallback when due. For requests use the already selected
alternate at its full projected cost. Limit this opportunity to the
first retained frame, one Original assignment and the ordinary
service quantum. Price the exact uncovered and reported extent.
A qualifying response may instead widen the race to a uniform bulk
quantum as described in Section 15.2. The early race in either direction
cannot use a covered head, a second copy, an unscoped ACK or a grant
limit as evidence.

The final selected Native/Product transaction re-proves the head and the
current target. Apply checks the retained frame, exact assignment, output
incarnations and qualification, current Throughput lane, unspent raw copy
coverage, the service window and Ready before publishing the normal copy.
An accepted copy spends the opportunity for those bytes across all outputs.
Ordinary loss detection, credit-frontier recovery and new-data qualifications
retain their respective authorities. A later suffix needs its own
peer-confirmed head and current proof.

An accepted copy's repeat interval limits duplicate traffic while native
reliable delivery proceeds. That interval is not proof of useful service.
When the copy and its Original share a constrained resource, global repeat
suppression can leave an independent Ready output unused while an entire
stream receive window waits behind their missing prefix. An explicitly reported
missing ordered head can also block an application while its unused grant is
large: unused receive credit is not proof of ordered delivery. This profile
permits one exact frontier quantum to use an otherwise-vacant output opportunity
under the following current authority, symmetrically in both send directions.

Let `X` be the unique Original assignment end, `M` the peer's currently applied
maximum offset, and `F` the contiguous positive Product ACK frontier. `C(s,r)`
requires all of:

- Either `X == M` (no new unique byte fits the current grant), or an already
  applied, validated scoped Product ACK explicitly reports a gap covering every
  byte of `r` at `F`. Staged source bytes reserving the remaining grant
  (`M-X-U == 0`), an unscoped ACK, silence, or a gap beginning above `F` are
  insufficient. The receiver-reported branch clips `r` to that actual gap;
  it does not authorize an unknown earlier prefix or an unreported suffix.
- `r` is a positive retained prefix starting exactly at `F`, with one exact
  live Original owner and the ordinary uniform current ownership boundary.
- Every Original assignment participating in `r` has reached its retained
  immutable owner fallback boundary. A pre-fallback loss comparison or the
  separate early Latency completion authority cannot supply this proof.

The query MAY consider this prefix despite accepted-copy suppression. For
this query only, `H_s` is the retained prefix length rather than its portion
outside suppressed coverage; `I_s`, common ranking quantum `Q_s^r`, `M_s`,
exact target rank and final `F_t^r` still bound the action. It MUST NOT skip
the current frontier or admit an unranked suffix. The selected target must
be currently Ready and satisfy every ordinary eligibility, exact configured
slot, Product resource, native and queue condition. Existing holders stay
excluded. This authority changes only the global repeat-delay term of
recovery; it does not supply native capacity or bypass stream flow control.

Final Apply MUST revalidate the same current frontier, exact retained bytes,
retained Original identity and matured immutable fallback proof atomically with
exact flight publication. It MUST preserve which branch supplied authority.
New MAX withdraws exhausted-credit authority; it does not erase an explicitly
reported gap. Frontier progress or a positive ACK that clips any part of `r`
withdraws the corresponding old range proof even if `F` itself is unchanged.
The prepared callback evaluates the exact query under the final Product guard.
If the selected output requires a separate Native authority, acquire that fence
and repeat the query after reacquiring Product. A TCP writer with Product
continuously held from selection through Apply can use that selection directly.
Apply must still verify the selected proof, load, eligibility, source identity
and writer epoch. A scoped negative fact remains valid until positive Product ACK
removes it; carrying that fact cannot replace exact retained-frame and assignment
revalidation. Growing unrelated ACK evidence is not a new identity or a reason to
refresh an accepted copy's deadline. Refusal leaves normal uncovered recovery
available. Each accepted copy occupies its existing exact
slot and keeps its debt until the ordinary Product ACK or serialized attachment
removal; neither this authority nor an expired deadline renews that slot.

For an unchanged frontier quantum of size `q` and stable ownership with `v`
otherwise-vacant configured slots, additional accepted Product copy bytes are
bounded by `v*q`. This is not a one-extra-copy or total-wire bound. Native
retransmission, a sequence of advancing frontiers and serialized attachment
replacement retain their existing costs. Delayed ACK/MAX can cause unnecessary
copies, and shared capacity can turn those copies into competing traffic.
The scope intentionally permits frontier-paced recovery of successive quanta
rather than granting a whole-window speculative batch. Receiver-reported heads
with spare credit can consume additional native service and delay ordinary work;
this cost requires comparative small-object, bulk, CPU and lifecycle acceptance,
not merely a successful head-copy admission. No transport
preference, inferred bottleneck identity, new timer, threshold or concurrency
cap selects this authority. Its intended benefit is earlier contiguous
delivery and released credit; comparative acceptance must include those
events, ordinary service, latency and the additional traffic/resource cost.

#### 15.2.4 Ordered-carrier custody (TCP and QUIC owners)

A Data ACK that proves a gap behind bytes still queued on a progressing ordered
carrier is reordering evidence, not loss evidence: the carrier delivers its
bytes in order and repairs its own losses, and its delivery account owns
whether accepted bytes are still being served. A sender MAY therefore replace
the loss and fallback epochs above with the owner's custody for a candidate
whose every participating OriginalData assignment was claimed inside the same
exact writer's imminent transaction. Each such assignment records its exact
carrier instance and the FIFO end of its bytes: the payload position after
every StreamData byte that FIFO accepted before it, plus the frame's payload.
A queued command can trail later tokens and records no position.
Credit-frontier repair (Section 15.2.3) and assignments without a position
keep the epochs above.

The FIFO and its delivery account depend on the owner's carrier:

- **TCP**: the carrier connection is one FIFO for every stream on it. Its
  peer-prefix account (Section 15.1.2) publishes the written prefix, the
  confirmed prefix and the other facts below.
- **QUIC**: each stream attachment's native send stream is its own FIFO. Its
  writer counts StreamData payload as frames enter the next transaction, so a
  claim's FIFO end includes every earlier frame of that transaction, and
  records the native end of each written transaction. Native acknowledgement
  of a transaction's end confirms its payload prefix; MPP framing and adapter
  headers are native bytes only, so transactions are the exact correspondence.
  Progress is the latest native acknowledgement of that stream's bytes (or the
  start of its busy period), the pace is the stream's own confirmed-prefix rate
  sampled over at least one minimum RTT, the native repair instant is the
  latest loss the native stack declared on the stream, and the minimum RTT is
  the connection's. A stream that pauses restarts no native window: the
  congestion window and pacing belong to the connection, which the stream's
  siblings keep busy. Its busy periods are therefore always sustained and its
  last complete pace carries across a pause. Discard unfinished sample
  bytes and time at the next busy origin. A series of short separated
  bursts cannot create a single sustained pace sample. Confirmation is
  native receipt by the
  peer's QUIC stack, not proof that the peer endpoint read the bytes; the
  Delivered backstop below bounds a lagging reader.

The advancing native prefix rule below takes precedence for its exact
scope. Otherwise evaluate with the owner's current custody facts, the latest assignment
claim instant `c`, the FIFO end `e`, the owner's recovery interval `R` (its RTO,
or its PTO for QUIC) and the current instant `now`:

- **Delivered**: the confirmed prefix reaches `e`, or a confirmed token was
  issued after `c`. Repair waits until
  `fallback_at + (fallback_at - assignment_epoch)` for the Data ACK.
- **Stalled**: no confirmed progress for `R` while bytes are outstanding, as a
  TCP retransmission timer restarts on each advancing ACK. The loss epoch
  (after a later ACK) or the fallback epoch applies.
- **Abstain**: no bytes are outstanding; no timed receipt exists yet; the
  current busy period is still a burst (Section 15.1.2: native and relay
  windows are restarting, so neither the previous period's pace nor the first
  receipts project it, and a copy competes only with the burst's own
  completion); or the native carrier repaired loss within `R` (receipts
  cannot project bytes queued behind a native loss repair). The epochs above
  apply unchanged.
- **Progressing**: otherwise. The owner projection is
  `base = max((e - confirmed) / pace, c + min_rtt - now)`, growing by any
  silence beyond one minimum RTT after the latest progress.

Progressing custody owns the decision only in a stream's bulk regime: the
sustained-bulk lane (`Throughput`) with fresh source waiting, where a copy
displaces that stream's own data. There a candidate is offered at its epoch
only when the alternate's current completion beats the owner projection. An
ordered alternate with custody facts completes the copy no sooner than its own
projection of it, appended behind every byte that FIFO already holds, at its
pace, so the owner and the alternate are compared alike, when the owner's
custody is exact (below); otherwise the scheduler's completion estimate for
the alternate applies. The sender re-evaluates when continued silence would
let the alternate win, or when custody lapses. Interactive or completing transfers keep
the epochs above, except that Delivered and Stalled still apply.

Custody is exact when the owner is a native QUIC stream: its facts are that
stream's own bytes acknowledged by the peer's transport, with no intermediary.
A TCP carrier's peer prefix spans kernel and relay buffers it cannot see into;
on split (L7 relay) paths its FIFO projection can understate how long a hole
stays open, and holding repair on it delayed interactive transfers beside a
bulk download. Only exact custody prices an alternate by its FIFO or
can extend the queued fallback below. A TCP owner retains the scheduler's
alternate price and its original fallback.

A single request gap walk can defer every candidate in order. Use its
same-pass range index for the custody checks as well as for timing.
A different ledger, changed range geometry or a query outside that
view requires the original ordered traversal. The index supplies only
overlapping buckets. Each lookup still validates coverage, owner,
physical identity, mark and claim time against the live ledger.

For a due, priced ACK gap on TCP, the queue compares the alternate with
the position of the original in its own FIFO. Work accepted after this
position cannot delay it. This comparison applies only to a fully marked
range on a single active, non-stale output with available peer credit and
fresh bulk source waiting. The latest claim must match the priced
assignment epoch. If the confirmed prefix already covers the position,
the queue waits only until the original fallback. Otherwise, a sustained
FIFO with a later advancing receipt, a following write, and no recent
native repair may defer the queue while its projected confirmation is no
later than the alternate. Recheck by the earlier of the last progress
instant plus one minimum RTT and the retained fallback. Silence through
that recheck, a faster alternate or loss of the evidence ends this
deferral. An actual writer still evaluates its own earlier opportunity.
This gives no credit for delivery, changes no owner clock, and does not
apply to a tail, a failure, or a credit rescue.

A native QUIC stream can advance its contiguous acknowledged prefix
before completing a whole transaction, even if some packets were also
declared lost. For ordinary backlogged Throughput with positive send
credit, resolve that stronger observation first for both the reported
gap and unreported tail. Both the prepared writer and the independent
queues use the actual ranked prefix, including a gap that spans more
than one owner. Require a live, non-stale exact FIFO with a written
unconfirmed mark and a contiguous prefix advance after the latest
assignment in this busy period. Count staged bytes for ordering, but
only written positions can use this evidence. Staging later bytes
neither revokes nor renews an earlier mark's service. This evidence
alone neither confirms a payload nor releases credit.

For both Delivered and **Advancing** use the interval from the immutable
assignment to its retained fallback. Its duration may tighten on new
observations, never grow merely because the measured RTT changed. Use the
latest retained fallback and latest claim over the same selected extent.
The wake for its first byte can have an earlier deadline. Retain the
delivery clock even when source or credit is exhausted.
A positive prefix advance can postpone a copy by one such interval.
As with Delivered, limit protection to one further interval past
the retained fallback, with one distinction for initial packetization.
A transaction can spend that whole interval waiting for service of its
own bytes by a shared packetizer. Retain the last contiguous ACK instant
observed while the packetization cursor was still below the native
end of the oldest unconfirmed transaction. That ACK keeps its earned
interval even after packetization. With latest prefix time `p`, retained
fallback `f`, interval `R = f - c` and this optional time `s`, recheck at
`min(p, max(f, s)) + R`, taking `f` when `s` is absent.

A pending write behind a completed one cannot extend the latter's
service. Remove the packetization observation when its transaction is
confirmed. A poll, a new busy origin, a disjoint ACK, an additional
loss report or local packet construction alone cannot restart this
clock. When it lapses use the retained Stalled rule for that decision.
A later selective ACK cannot substitute the more general pace projection.
Closure, stale placement, finishing or interactive work, and the separate
credit-frontier proof keep their own recovery opportunities.

Exact custody is one decision per range, not one per repair path, and the
same in both sending directions. While it holds a range (Delivered until its
backstop; Progressing in the bulk regime until it lapses), the separately
clocked queued repair of that range (persistent ACK-gap repair, retained-
frontier tail repair, and the request direction's stall-driven live tail
repair) holds too, and its wake follows the hold; only the custody evaluation
above may offer an earlier copy.

Custody grants no Product, native or publication authority. It only declines
or advances an optional repair opportunity; every bound above still applies.

### 15.3 Datagram retry

#### 15.3.1 Client request acquisition and retry

The following acquisition ordering and request retry clocks apply to
client-to-server payloads. Server responses use Section 15.3.2.

A completed datagram refusal on a shared TCP carrier returns the
same post-input command opportunity as any other committed reply.
An uninterrupted series of refused flow opens cannot reserve all
output turns. This does not bypass a pending write or make a
refused flow eligible for delivery.

Datagram payload eligibility is independent of its traffic class: a `no_udp`
path MUST NOT be a candidate for a datagram classified as `Latency`.
Candidate policy and ordering inputs are frozen before the mixed-carrier
merge. Within each family retain eligible fallbacks through the TTL
and prior-attempt checks. Preserve family-local viability order inside
each usage and cost class. The mixed attempt order compares the two
family heads by regular before backup, normal before expensive cost,
live carrier before setup, estimated completion time, then the stable
configured path tie break. A later family member cannot bypass its preferred head;
adding a preferred head can therefore change cross-family placement.
This merge does not grant authority to an independent Product pacer or
change the native-controller requirement in Section 10.3.

Startup and measured-model preferences rank the acquisition inventory; they
MUST NOT erase an otherwise policy-, payload-, and TTL-eligible configured
alternative. Regular paths precede backups among the currently viable,
unattempted choices. Enumerating a cold alternative neither opens it nor
grants another payload attempt, and final native admission remains required.

Expiry of a datagram caller's acquisition deadline is operation-local,
including time spent waiting for an existing carrier owner. It MUST NOT
supply endpoint-health or carrier-failure evidence. Independently observed
native establishment errors and exact-instance terminal carrier failures
retain their authority; cancelling pending acquisition retires only its
owned, uncommitted work.

Before request feedback, one datagram identity has at most two possible
payload emissions. The sender MUST reserve an emission before asynchronous
payload handoff. Only an exact definite no-emission outcome refunds it;
partial or uncertain native writes keep the reservation. A failed acquisition
that emitted no payload can therefore leave another configured candidate
available without consuming the emission limit. Queue acceptance is not
native admission or peer delivery.

When a ranked, unattempted alternative exists, the first attempt waits one
modeled response timeout derived from that carrier. It may then retry on the
alternative while the original absolute TTL remains. Reopening the same
configured carrier is not an alternative.

For a request on an already bound TCP writer, start the modeled
feedback opportunity at transfer to that writer when another choice
remains. Local serialization can consume this interval. At expiry,
the association can select another eligible writer while the exact
native operation still owns its payload, original deadline and
reservation. The same separation allows later requests to proceed
when a retry is awaiting settlement. A row still publishing an earlier
payload is unavailable for another handoff until its receipt. Keep
such rows as fallbacks. If every choice is occupied, wait for a real
writer event or the existing expiry.

An incomplete publication can report only uncertainty unless matching
feedback has arrived. A late outcome MUST settle its own charge, MUST
NOT revive a retired request or complete the logical handoff twice,
and MUST NOT authorize an ambiguous RTT sample. The local wait alone
cannot qualify a path or declare a failure. A first OPEN still owns
its acquisition wait. A sole initial attempt keeps its native wait.

When the first feedback opportunity on TCP expires, a flow may ask
that same FIFO for an authenticated peer exchange. While unanswered,
consider other live members of the same operator tier first for later
payloads in this direction. Preserve ordinary fallback within the tier.
Clear this preference at a qualifying exchange on the same instance,
replacement, expiry of the triggering datagram, or one heartbeat
interval plus its timeout, whichever comes first. This cannot mark
the carrier failed or prevent another flow from using it. Apply the
same rule at the owner of reverse responses.

Overlapping checks on the same physical TCP queue may share one
`PATH_PROOF_DATA` challenge. An authenticated exchange covers a check
only if it began at or after its start. Control admission is optional.
Missing capacity does not start a check. The receiver records real
proofs normally. A check owns no payload, data credit or extra
transmission and has no independent retry loop.

When two unattempted live alternatives in one tier remain, the last
possible emission can wait for an ordered peer check. Use only actual
measured peer timing. The TCP member must have a nominal round no
longer than its competitor. Preserve the existing order on a tie between
two TCP members. Spend at most the smaller feedback opportunity on the
check and leave the larger opportunity for service. The first emission keeps
its own feedback clock. An answered check can move the tested member ahead
of the other. Otherwise try the other first. Preserve every fallback,
the neutral first-attempt preference, the original lifetime and ordinary
admission checks. A held queue slot cannot be used to wait for this
comparison. The one available alternative needs no comparison.

The check deadline bounds the wait without a reply. A confirming
exchange on that FIFO may resolve the choice sooner. Register before
rechecking the latest observation so that a shared reply arriving
before registration still counts.
The exchange must have started on the same physical instance
at or after the check began. An unrelated notification
MUST NOT move the deadline. The pending request or response owns
its wake interest through cancellation, expiry or selection.
On either wake, revalidate current membership, tier, prior expenditure,
feedback and lifetime before another native attempt.

The only or final attempt may wait three modeled response timeouts, capped by
the absolute TTL. TCP and QUIC derive their response estimates independently.
After matching request feedback, no further request attempt is permitted.

#### 15.3.2 Independent reverse responses

Every server-created reverse datagram keeps the identity, payload and original
absolute deadline defined in Section 9.2. It has at most two possible payload
emissions, on distinct underlay-qualified configured member slots. A physical
replacement in an already charged member MUST NOT create another copy credit.
Distinct member slots do not establish independent links or bottlenecks.

The response owner MUST reserve its emission before publishing a writer
command and may refund it only from that exact attempt's definite no-emission
settlement. A Started reliable write or uncertain termination remains possibly
emitted. Offering an alternative MUST NOT cancel a still-Queued original:
Product queue acceptance or native admission of the alternative proves no
peer delivery. Matching response feedback, original expiry, cache eviction or
flow termination cancels any remaining Queued work; it cannot retract Started
or native-accepted custody. After two irreversible possible emissions, replay
payload may be released while bounded identity state remains until retirement.
Attachment churn MUST NOT grant a third possible emission.

One eligible source is offered initially. Each successful publication freezes
an interval from that exact source's paired MPP peer timing:

```text
S = max(peer SRTT, 1 ms)
V = max(peer RTTVAR, S / 8)
opportunity = S + max(4 * V, 1 ms) + 25 ms
```

These are the existing round-trip variation, timer-granularity and Product
datagram feedback-delay terms, not a new pacer or loss verdict. TCP uses MPP
peer timing, with its coherent startup prior when unavailable; a near TCP
termination leg MUST NOT replace it. QUIC uses its exact native peer timing
or coherent prior. The Product feedback-delay term is independent of QUIC
packet ACK-delay tuning and excludes target processing.

Before settlement, the opportunity deadline is publication time plus the
frozen interval. If native admission is observed before that opportunity has
been offered, its deadline instead uses the recorded admission instant plus
the same interval. Observing a receipt late MUST NOT restart the clock, and a
later settlement MUST NOT reissue an already-offered opportunity. All such
deadlines are clipped to the original response deadline. A definite refusal
can reopen selection immediately under the refunded token and its exact
source condition.

An open opportunity is serviced independently of further requests. If no
candidate can currently serve it, the owner waits for actual attachment,
eligibility or capacity progress, or original expiry; an already-due
opportunity timer MUST NOT cause repeated polling. Eligible discovery retains
all current authenticated attachments, including temporarily ineligible
ones. The two-emission limit is not a two-candidate inventory limit.

A finite response pass observes regular sources before backups. Within each
tier, it first considers the flow's established source preference, then stable
first-authenticated attachment order. The first successful publication sets
the preference. Retirement of its exact source clears it. A later OPEN-only
standby MUST NOT displace it merely by arriving. Each source must still be
eligible. Neither TCP nor QUIC has a fixed preferred role.

For a new response on an established flow, target admission can quote
one other authenticated route. Rotate by attachment ordinal, skipping
the preferred ID. The quote is advisory. It reserves no bytes, attempt
or queue capacity. Only observed peer timing on both routes in the same
policy tier can change the first visit order. A TCP proxy's native
estimate, a startup prior or a registration alone cannot do so.
At observation, the cached QUIC timing must belong to the transport's
current activation. A migration or rollback can precede the next
publication of the scheduling shape. Use an unobserved prior during
that gap. A change of rate alone does not invalidate observed timing.
This check concerns the new reply's price. Existing paid attempts keep
their own clocks.

Let R be the preferred route's observed SRTT and P its feedback
opportunity. Let r and p be the corresponding observations on the other
route. With the Product feedback allowance D from above, require
r + D < R. This orders the nominal observations even when only the
other route's feedback is held for the full allowance. Also require
either p < R or p + R < P. The former gives the alternative a complete opportunity
inside the current round. The latter leaves time, on the same estimates,
to try the preferred route again before it would otherwise have offered
even the first retry. A tie retains the current preference. This prices
two possible orders. It does not assert either path will deliver on time.

Retain the response position for this extra visit. Recheck that route's
timing against the quoted pair before publication. A lost comparison
does not remove either member from ordinary service. Only a successful
first publication on the measured alternative can replace that exact
live preference. A retry or a held capacity slot cannot replace a live
preference. If retirement cleared it, the next successful publication
establishes a preference even on a retry or a held slot.
The final-attempt check in Section 15.3.1 applies here as well. The
response owner can compare the current uncharged choice with one other
source in the same tier of the frozen inventory. Inspect at most the
first three entries for that quote, allowing for the charged member,
the current member and one competitor. This limit applies only to
additional observation. It MUST NOT limit the ordinary candidate pass.

Every published response keeps its original deadline, attempt history
and existing feedback interval. No additional emission is authorized.
One quote for a new target response bounds the extra work for its first
publication even with many members. A shorter route can remain
undiscovered until its turn.

An absent preference consumes no route visit. With no preference the
same service turn considers the first stable route in the current tier.
While discovering the first preference, crossing a policy tier or
skipping an ordinal belonging to another tier retains the response
position at the head of its own ready queue. This ownership ends on a
real attempt or pass exhaustion. Every step still yields to ordinary
deadline, source, feedback and retirement arbitration.
This avoids rotating an older ready response behind a newer response
merely because a preference appeared between turns. Each turn still
offers a payload to at most one source. It may also observe a competitor
or resolve an outstanding service check. A tier with unanswered service
may be revisited once for fallback before continuing to a more expensive
tier. Datagrams remain unordered. A real queue or
transport refusal need not delay an independent eligible datagram.

The pass freezes its admitted-inventory horizon and preserves progress across
cooperative deferral. New attachments and structural changes request a later
pass, not a restart of the current prefix. Selected publication MUST recheck
current policy, exact flow/attachment/registration, queue and original-deadline
authority. Regular-before-backup specifies observed pass order, not atomic
availability across carriers: a regular source can become ready after it was
observed full while a backup commits. Its readiness MUST remain durable.

Product slot readiness grants only exact Product queue credit. Native refusal
conditions use the actual atomic batch charge, exact connection and encoding
provenance. Occupied-queue refusal remains valid only until native release or
capability change; an empty-queue size limit changes only with capability.
These two demand classes MUST retain independent progress observation.
Smaller encoded demands remain eligible for a fresh attempt. Product refunds,
peer-rate estimates, timers and spurious wakes MUST NOT fabricate native
progress; favorable projection never replaces final native admission. Local
queue pressure, codec exclusion and caller expiry are not carrier failures.

One retained response-feedback item may gate new publication while its
already-created ID horizon is processed. Feedback MUST NOT retire future
response IDs. Queued cancellation is per identity; an earlier Queued write can
start before its cancellation visit, still under the same two-emission bound.
After completing one item, the owner provides a response-specific round-robin
work unit before receiving another. That unit advances a persistent response
and candidate cursor and may publish at most one copy; this is not a bound on
other ordinary service before the next feedback item is selected.

This profile offers recovery when an eligible distinct source succeeds within
the retained lifetime. It does not guarantee delivery whenever some configured
link is healthy, repair singleton QUIC DATAGRAM loss, or guarantee delivery
after both possible emissions fail. Native congestion control, receipt-history
limits, cache eviction, flow/session retirement and original expiry retain
their independent authority.

#### 15.3.3 OPEN-only response standby

After the first successful request payload handoff, a retained client flow
prepares one additional eligible attachment using `OPEN_DGRAM_FLOW` only.
Preparation is flow-owned, independent of response delivery and the initiating
request TTL, and coalesces with an already pending demand acquisition for that
exact source. It uses a finite candidate pass and existing native, acquisition
and retained-flow limits, not a periodic setup loop. A successful existing
alternative satisfies preparation; the allowance is not a total-two limit on
attachments required by later payload demand.

For this OPEN-only standby, prefer a different configured endpoint
within the same live or setup class and operator tier. This can leave
a return route available when several slots on the same service stall.
Different endpoints do not establish independent failure.

After a second distinct reverse datagram demonstrates continued
return traffic, the requester can finish that pass with one further
OPEN-only attachment. The first standby provides a fallback. With
one paid emission, a choice between two unattempted options needs
one additional attachment. A single answer and its duplicates cannot
trigger this continuation. It requires no further application request.

Revalidate the original member and first standby as bound and live
in one operator tier. If no other such attachment already exists,
consider only currently live members of that same tier remaining in
the original pass. A demanded opening can satisfy preparation.
Neither failure nor membership change restarts the pass. There is
no additional payload reservation and no timer to refill inventory.

Preparation MUST NOT resend an acknowledged request, reserve a payload token,
renew a detached-flow retention epoch or prevent response service while it
waits. Bind-only eligibility uses the actual OPEN encoding and capability;
unknown future responses still validate their own size and current authority.
The wire provides no reverse-demand notification for an unseen response, so
this preparation also incurs control and retained attachment costs for flows
that never need the alternative.

#### 15.3.4 Native pre-route handoff

For native HTTP Datagrams that overtake their reliable flow open, the receiver
handoff bound is:

```text
min(remaining TTL, clamp(2 * current QUIC RTT, 25 ms, 250 ms))
```

## 16. Conformance Invariants

A conforming implementation preserves all of the following:

1. One stream byte has one `(session, stream, direction, offset)` identity
   across all copies.
2. Only MPP Data ACK or exact terminal Product cleanup releases retained MPP
   stream ranges; terminal cleanup proves no delivery and grants no progress or
   rate evidence.
3. Duplicate delivery creates no duplicate delivery or rate evidence.
4. Receive credit is shared by all attachments in one stream direction.
5. Opposite stream directions have independent offsets, acknowledgments, and
   credit.
6. TCP and QUIC retain native congestion control and recovery authority.
7. Within the applicable freshness class, regular precedes backup and
   normal cost precedes expensive within each usage class.
8. Usage, local health, authentication, and demand remain independent.
9. A locator and numeric `PathId` never replace carrier-instance identity.
10. A QUIC locator change does not create a new carrier when QUIC preserves
    the connection.
11. Scheduling observes immutable state and revalidates before commit.
12. Reinjection is evidence-driven, bounded, and preserves stream offsets.
13. No fixed attachment role determines future placement.
14. Optional native telemetry is never required for correctness.
15. Carrier-instance and attachment-incarnation lifetimes are separate fences.
16. One datagram preserves its session, flow, direction, ID, and payload across
    attempts.
17. A retained datagram request identity is forwarded to its target at most
    once.
18. Simultaneous TCP carriers within one MPP session always have distinct
    `PathId` values and distinct carrier instances.
19. Each TCP carrier group reconciles toward its configured healthy member
    maximum without exceeding it; only the sole planned-replacement overlap in
    Section 7.2 may temporarily raise its physical count to `MAX + 1`.
20. Every authenticated ready TCP pool member has only the Product
    permissions in its configured policy. Control-only members have no
    ordinary payload authority. Other members remain subject to directional `AVAILABLE`/`BACKUP` usage. Usage follows
    configured endpoint policy verbatim and never a throughput comparison.
21. Carrier presence never forces payload placement or duplication. The
    ordinary scheduler revalidates exact carrier health, usage, Product
    authority, writer-capacity generation, writer reservation, credit,
    output-admission epoch, and every captured authority on which its current
    advisory ordering depends before every commit.
22. Server `PATH_CLOSE` is the ordered aggregate acknowledgment of a matching
    client `PATH_DRAIN`; local emptiness or write completion cannot replace it.
23. `SESSION_CLOSE` retires the complete `SessionId`; carrier drain does not.
24. Configured capacity without a physical carrier is only an establishment
    candidate. It is not an authenticated carrier or path attachment and
    publishes no physical evidence; Product data follows only authentication
    and readiness.
25. One client session owner reconciles each TCP carrier group; each exact
    carrier instance has its own wire lifecycle, while a stream never owns
    group capacity or replacement.
26. A durable member ordinal persists across successive exact replacement
    instances. A planned replacement permits only one bounded predecessor/
    successor overlap in Section 7.2 and transfers no
    attachment, queue, flight, authority, or evidence.
27. A disabled TCP carrier group establishes no carrier and grants no new
    original placement. Every exact instance already in that group reaches
    terminal state through ordered carrier retirement; re-enable creates fresh
    instances and never cancels a drain already begun.
28. An IP packet's authenticated principal comes from carrier admission, never
    from an outer locator or a claimed inner source address.
29. IP packet delivery installs no MPP acknowledgment, retransmission, global
    reorder buffer, congestion window, route, DNS, firewall, or NAT state.
30. TCP and QUIC IP-tunnel attachments remain equally eligible; each direction
    preserves inner-flow affinity until an exact failure or a transport-derived
    flowlet boundary permits safe reselection.
31. Negative Data ACK inference and placement-persistence candidates remain
    explicitly scoped. A frozen per-owner deadline may be armed only for
    current-epoch OriginalData intersecting a proven missing interval;
    only newly acknowledged unique Data ACK progress unambiguously
    attributable to that exact owner may replace it.
32. Every authenticated, ready, admission-active, non-stale output owns its
    configured bounded unqualified Product authority without a capacity proof.
    Its Product generation begins with first exact current-generation
    OriginalData ownership, including when it is first or contiguous-frontier
    owner. Capped exact tags preserve `0 <= V_i + M_i <= F_i`; only unambiguous
    current-generation MPP Data ACK advancing `V_i` to the positive `F_i` may
    set durable same-incarnation `q_i=1`. Rate expiry preserves it; stale or
    requalifying entry, detach, or exact incarnation replacement revokes it.
    Stale fallback ownership neither starts acquisition nor clears stale state.
33. First and live contiguous-frontier owners retain `P_i`; passive acquisition
    cannot reduce them to `E_i`. Every new unqualified-additional commit must
    leave its exact current debt within the then-current `E_i`; role changes,
    lifecycle qualification revocation, and later `E_i` shrink preserve prior
    debt under `P_i` and shared `W` rather than retroactively reclassifying it.
    Rate expiry preserves exact-volume qualification and therefore cannot
    demote an active exact output from `P_i` to `E_i`. Concurrent outputs remain
    jointly bounded by shared receive credit, reorder, queue, native-transport,
    and ordinary recovery authority; no output owns a direction-global
    acquisition token. The first sentence has one exception, the conservative
    exploratory admission of Section 15.1: while an unqualified output has a
    qualified regular peer, throughput-class placement admits a new quantum
    on it, whatever its position, only within `min(P_i, F)`. That exception
    changes no lifecycle or qualification state and preserves prior debt.
34. The PATH_CAPACITY transaction is diagnostic in Core Profile 9. It
    creates no Product, lifecycle, usage, health, congestion-control, or typed
    Section 10.2 scheduling-rate authority and cannot gate unrelated Product
    work. A qualified result may temporarily feed the historical legacy rank
    scalar; that compatibility projection grants none of those authorities.
35. If an implementation computes the optional Section 10.2 action-score
    component, that component uses only a coherent RTT/2 propagation
    projection, exact comparable pre-native predecessor work when available,
    encoded action work, and one typed directional rate authority. Its finite-
    positive C uses `ceil(8000*(A_bytes+M_bytes)/C_bps)`; declared
    `UnlimitedStartup` contributes zero service duration. Both use checked
    arithmetic and never divide capacity by active-flow count. This does not
    make the component Core Profile 9's live candidate order.
36. Rank is not admission. Every current finite candidate order is revalidated
    against Product, lifecycle, queue, and native authorities. If a future
    owner consumes Section 10.2, an unrankable action sorts last but remains
    eligible for an exact commit attempt.
37. A future owner consuming Section 10.2 uses the complete canonical output,
    carrier-instance, attachment-incarnation, original-sender-direction,
    command-kind, and Product/command identity for equal-score and all-
    unrankable ties. Its incumbent hysteresis is one same-tier comparison
    against the base-best challenger, never a sort relation, and uses duration-
    valued uncertainty separate from the score. Core Profile 9 does not claim
    these as current placement behavior. A percentage hint is not a hidden
    eligibility gate in either policy.
38. Every active native PathData or controller installation and restoration is
    fenced by a distinct E_N, including same-identity restoration. Every
    accepted activation, basis, or NativeOperational rate change advances the
    central G. Scheduling and precommit compare the complete coherent stamp.
39. A locator-only migration that preserves the exact active controller
    preserves E_N. A replacement connection or active-controller transition
    cannot inherit a stale activation's native evidence merely because a path
    label, locator, or controller identity is equal.
40. A STREAM_ACK carries Product ranges only. Complete-frame validation and
    Product release are atomic; an absent or terminal non-reused StreamId makes
    the ACK stale and cannot resurrect Product state. Duplicated coverage
    proves no carrier attribution.
41. The response-startup return plan is one immutable finite transaction.
    Before FINAL, fresh unique response offsets cannot exceed trigger_bytes and
    ACK cannot refill that prefix. FINAL may retain only sorted enrolled
    ordinals, atomically withdraws omitted enrolled outputs before removing the
    ceiling, and is absorbing and idempotent only for an equal repetition. The
    contiguous h frontier closes requester startup membership without awaiting
    unfinished optional enrollment; its omission cannot declare a carrier failed.
42. Kinds 44 through 48 are reserved and MUST be rejected as unknown under
    version 16.
43. Stale requalification uses one finite cyclic exact-incarnation cursor and
    at most one pending proof and one stream-owned ACK publication per
    direction. The ACK carrier is authenticated return service only; the exact
    non-reused pending tuple selects the forward target. A bounded fanout pass
    may publish one identical ACK on each currently attached accepting output
    and makes no finite delivery claim when every reverse writer stalls.
44. STREAM_REQUALIFY_DATA is Product-neutral and cannot advance a receive map,
    Data ACK scope, Product flight, or delivery evidence.
    STREAM_REQUALIFY_ACK activates only its exact still-pending target's
    already-advanced output epoch with Product qualification reset.
45. Exact carrier, attachment, output-admission, writer-capacity, proof,
    measurement, requalification, and Product identities are independent
    fences. Terminal or exhaustion clears only the state owned by that exact
    scope and never implies Product delivery.
46. MPP-owned queue and Product resources have exact byte/item bounds and
    owners. Native transport debt may have no finite service time while the
    transport remains live; local write completion is neither MPP Data ACK nor
    proof of application delivery.
47. Optional reinjection accounting is directional and every published
    optional Product byte is charged once. It never alters native
    retransmission, native congestion control, or shared receive credit.
48. Peer PATH_METRICS is detached diagnostic evidence. Unknown is not measured
    zero, stale values remain visibly stale, and peer metrics cannot replace
    local NativeOperational chronology.
49. PATH_PROOF, PATH_CAPACITY, and STREAM_REQUALIFY acknowledgments carry
    exactly the fields assigned in Section 12.2; trailing fields are invalid.
50. Every new stream and attachment uses checked non-reused identity. The
    return-plan transaction, Product ACK, lifecycle, and cleanup rules remain
    bounded by configured frame, path, stream, queue, and retention limits.
51. TCP physical reliable-payload custody includes accepted copies and retires
    only on exact ordered peer-prefix confirmation or actor termination. Lost
    correlations and unusable timing cannot refund bytes or revoke valid receipt.
    Correlation gaps cannot fabricate instantaneous aggregation evidence.
52. TCP prepared acquisition observes both native admission and its separately
    owned peer-prefix supply. A higher RTT baseline needs unloaded provenance;
    expiry alone grants neither delivery nor a larger target. Separate recovery
    remains bounded and physically charged.

## 17. Relationship to Existing Standards

### 17.1 MPTCP

RFC 8684 provides the established principles of stable data identity across
subflows, a data-level acknowledgment distinct from transport ACKs, shared
connection flow control, reinjection, bounded path management, and backup
preference. MPP uses an explicit configured carrier bound rather than a
traffic-rate threshold. RFC 8684 Section 3.3.8 motivates regular-to-backup
transition.
RFC 8684 Section 2.6 permits one MPTCP subflow to close through ordinary TCP
FIN/ACK without closing the MPTCP connection; MPP's ordered per-carrier wire
transaction is independently defined as client `PATH_DRAIN` followed by
server `PATH_CLOSE`.

MPP follows those principles but is not MPTCP-conformant. Its offset space is
per direction of each MPP stream rather than one connection-level DSN space
per direction.
`STREAM_ACK` uses independently scoped ranges and positive-only updates rather than a
cumulative DSS Data ACK. MPP carriers are not MPTCP subflows.

Native TCP ACK through a terminating proxy does not confirm the far MPP
receiver. The separate TCP peer-prefix account therefore supplements Product
Data ACK rather than treating either local native ACK or an ambiguous copied
range as proof of the other's progress. Recovery retains MPP's existing scoped
loss timing, target comparison, copy slots and independent actor routes.

The peer-prefix supply model borrows the BBR draft's use of a two-pipe allowance,
recent flight-rate maxima, extra receipt volume and unloaded minimum-RTT
measurement. These are starting model choices, not a claim that native BBR
guarantees MPP performance. MPP uses ordered application-frame receipts and a
full owned-prefix drain; it does not inherit native packet ACK timing, pacing,
loss bounds or BBR's partial-drain cost. The finite histories allow adaptation
without interpreting each stalled receipt round as a new capacity. The existing
startup floor, writer quantum and carrier ceiling retain explicit resource
owners. No parameter is inferred from one link's configured rate or delay.

RFC 6356 documents why independently controlled subflows sharing a bottleneck
can be less fair than one TCP flow. MPP cannot install coupled control above
kernel TCP and does not claim coupled fairness or common-bottleneck detection.
The configured pool maximum is therefore the explicit resource and concurrency
policy, and each member retains native TCP congestion-control authority. A
member may remain idle because structural policy forbids it or because a
separately justified allocation owner finds no marginal service opportunity;
the static advisory tie key alone is not evidence of fairness or aggregation.

This Core Profile declares no named TCP NativeOperational adapter. Kernel TCP
delivery, pacing, congestion-window, and queue telemetry therefore remains
outside typed Section 10.2 authority unless a separately typed evidence source
satisfies Section 10.2.1. Qualified telemetry may temporarily feed the
historical legacy rank scalar, which grants no admission, pacing, Product, or
native-controller authority.
A future profile may define a native TCP adapter only by declaring that full
contract for a new carrier-incarnation and direction reducer.

### 17.2 QUIC

An ACK settles only its own packet number space. Sending an Initial or
Handshake ACK cannot cancel the delayed ACK deadline in the application
data space, even when a blocked sender emits only that ACK packet.

RFC 9000 and RFC 9002 govern each QUIC carrier's connection identity, network
paths, address validation, migration, congestion control, loss recovery, RTT,
ECN, and PMTU behavior. MPP does not redefine those mechanisms.

Native send metadata follows the transport packet's lifetime, not a fixed
number of younger delivery rounds. A controller MUST retain the paired send
evidence of a still-live packet until its owning transport supplies ACK, loss,
or discard. An ACK snapshot MAY remain through that ACK's ECN transaction;
discard is storage-only and MUST NOT synthesize delivery or congestion.
Every extant matching migration copy receives terminal cleanup even when
that copy cannot consume timing feedback. Key-space discard, Retry/0-RTT
rejection, lost MTU probes and validation-suppressed feedback therefore cannot
leave lifetime-growing packet metadata. A learned recovery deadline does not
authorize an independent cleanup clock to turn known live evidence into
unknown-loss authority. Native flight and the current ACK batch bound this
retention; the compensation journal has separate retained-proof authority.

The shipped BBRv3 controller uses separate RTT inputs for propagation and
ordinary flight. Raw minimum RTT retains propagation and ProbeRTT duties.
For ordinary Startup, Drain and ProbeBW flight sizing, the controller
uses packet-qualified low-flight RTT samples. Each ACK contributes at most
one eligible observation. Before two samples, the controller uses the raw
minimum. It then uses the higher of two samples and the median of the
most recent three. The ordinary gain applies to that operational BDP.
This local policy can reduce sensitivity to a single reordered fast sample
on a variable-delay path. It can also increase queueing.

A receiver can intentionally hold an ACK while awaiting the next
packet. The hold can inflate a sparse observation used to size a
subsequent busy flight. After handshake confirmation the reference
sender may remove the reported ACK Delay from a low-flight sample
in the Application Data space. Apply this only when the sample
belongs to the exact largest acknowledged packet of a new largest
ACK on the current path and controller. A different packet in the
same ACK cannot borrow its delay (RFC 9000 Section 19.3).

Use the transport's bound on the peer delay. As in RFC 9002
Section 5.3, keep the full interval if subtraction would fall
below the measured minimum. The controller needs its own raw
minimum and a positive result. Without those observations the
sample remains unchanged. This affects only the existing low-flight
observation. It cannot change the voting population, the raw
propagation measurement, the delivery-rate sample or the peer's
ACK policy for this transaction.

A Valid `QuinnBbr3NativeOperationalV1` adapter observation exports the
controller's current gain-free **operational bandwidth component** `B_op`,
specifically `min(max_bw, bw_shortterm)`, because that is the rate component
used by the controller's live send model. It MUST NOT export only the stale-high long-term
`max_bw` filter, a gain-scaled pacing rate, or an independently smoothed ACK
window. `B_op` is not asserted to be fresh achieved goodput: it may retain or
restore a probe opportunity before a new high sample, and its declared
loss-compensation domain may exceed raw delivered rate. With a ten-percent
authorized-loss allowance, that compensation alone is bounded by
`1/(1-0.10) = 10/9`, or about `11.11%`, over the aligned raw rate. This
operational state is advisory to Core scheduling; the native controller still
enforces cwnd, pacing, and recovery.

The adapter reads `(E_N, I_N, kind, rate)` from one atomic active Quinn
`PathData`/controller snapshot. The most recently allocated validation
candidate and an underlying controller identity are insufficient: the
candidate is not necessarily active, and same-IP `from_previous` may clone
state under an equal identity before the clones diverge. Every installation
and restoration of the active pointer therefore atomically advances the
transport-owned `E_N` and publishes its durable activation wake. Failed
validation can produce `A -> B -> A`, but the two `A` activation lifetimes
remain distinct. Port rebinding that retains the exact active `PathData`/
controller activation does not create a new fence merely because the locator
changed.

After Section 10.2.1 qualification, or immediately for Unknown or Unlimited,
the export changes whenever the active native controller changes this
component. A source change resets predecessor-owned initialization and rate
evidence and compare-applies only the coherent new active snapshot, as defined
in Section 10.2.1. MPP adds no independent smoothing, cap, maximum with another
rate source, expiry, or recovery timer. If that complete changed observation
remains current for `D_pub` in the adapter's declared stable environment,
every registered authority observer and compatibility projection receives its
central-authority revision within `D_pub`. Publication MUST detect a `B_op`
change directly and cannot depend
on a detached wrapper sample-count change. This asynchronous adapter exposes
transport `E_N` separately from central `G`; snapshots and precommits compare
both, including switches completed between polls. A consumer MUST discard and
recompute an old decision when any component of its complete applicable
authority fence fails precommit equality.

The controller's operational RTT is separate from the Section 10.2
peer timing tuple and its SRTT/2 projection. Low self-flight cannot prove
that a measured delay is unavoidable. For operational RTT above the raw
minimum, the nominal increase before rounding and other limits is
`gain * bandwidth_bps * (operational_rtt_s - minimum_rtt_s) / 8` bytes.
At 500 Mbps an extra second can therefore add tens of megabytes to the
target. A median filter does not bound persistent external queues or
guarantee equal loaded latency. Evaluate both delay and goodput.

On a path where sender-local policy authorizes an exogenous-loss allowance,
the preferred BBR-family model separates service estimation from
its residual congestion-loss objective.  Let `p0` be the sender-local
authorized loss-compensation fraction and let `q` be the controller's ordinary
residual loss objective, with exact domains `0 <= p0 < 1` and `0 <= q < 1`.
The `p0` configuration and the controller's `q` are each represented as checked
rational fixed-point values; NaN, infinity, negative, or unit-and-above values
are invalid.

For one aligned delivery sample, let `d >= 0` and `l >= 0` be its delivered and
declared-lost bytes, and let `r_raw >= 0` be its raw delivery rate.  When
`d + l > 0`, define:

```text
a      = min(p0, l / (d + l))
d_comp = d / (1 - a)
r_comp = r_raw / (1 - a)
```

When `d + l = 0`, no compensated sample exists.  Because
`a <= l / (d + l)`, `d <= d_comp <= d + l`; compensation cannot claim more
service than the aligned resolved volume.  A clean sample has `a = 0` and is
unchanged.  Missing or unalignable loss evidence uses the raw sample and no
allowance.  Integer implementations round compensated volume and rate down
and use checked widened arithmetic; inability to represent an input or result
takes the raw-authority transition below rather than wrapping, saturating
optimistically, panicking, or dropping evidence.

The reference sender can further restrict `a` for service estimation when
a queue persists. If every queue drop is credited as independent loss, at
20% compensation the down phase can still send at
`0.90 * 0.99 / 0.80 = 1.11375` times the bottleneck rate. A full queue
then need never drain. The implementation uses RTT relative to the
controller's existing inflight RTT reference, falling back to minimum RTT.
It never raises that reference for this decision.

For the native QUIC profile, a data sample above 1.25 times the reference
raises a queue indication. Once lower-delay evidence exists, cap the
service correction by the loss fraction learned on lower-delay rounds.
Keep that cap until two clean round boundaries follow the affected round
so delayed loss declarations cannot immediately feed the same estimate.
Only a boundary sample at or below 1.15 times the reference (or with no
reference yet) can teach a new fraction. The gap between the two levels
avoids learning from a marginal drain. A positive sample initializes the
estimate or receives half the weight. Four loss-free learning rounds halve
the estimate, discarding residue below 0.001. These are empirical
sender-local choices. RTT inflation can also arise from a changing route
or reverse delay, so this signal cannot classify individual packet losses.
The configured `p0`, residual congestion objective and burst accounting
below remain independent. Setting `p0` to zero disables the correction.

The compensated profile also bounds Startup pacing when a data delivery
sample has positive measured delivery, a queue indication and loss in
the same interval. Require a previous low-delay observation and a positive
non-application-limited full-pipe search baseline obtained in the Data
packet space. A handshake-only baseline cannot price the first application
flight. This is a reason for more cautious exploration,
not a loss classification or authority to exit Startup. While that search
persists and a positive operational rate exists, reprice pacing from the
operational rate using at most the controller's ProbeBW Up gain. Preserve
any lower phase gain and the normal pacing margin. The provisional
Startup pace can fall here. A ProbeRTT excursion alone cannot restart
the old burst. Reset this limit with the full-pipe search, including on
renewed qualifying growth. A transition to raw loss processing also
clears the limit without itself changing the current rate. Once full
bandwidth is reached the ordinary phase rules govern pacing.

The policy changes no congestion window directly and does not qualify an
application-limited round. The existing model can continue to learn a
higher rate. If the delay signal was unrelated to the loss, discovery
can take more rounds. The generic uncompensated controller retains its
ordinary pacing rule. This is a sender policy beyond the BBR draft,
which specifies the full-pipe test and the underlying probe and pacing
rules.

Loss-only observations also cannot distinguish an arbitrarily correlated
erasure burst from a drop-only policer. A nonzero `p0` profile therefore needs
an explicit burst envelope. For exact mathematical reasoning let:

```text
theta = 1 - (1 - p0) * (1 - q)
H     = 3 packet-timed operating rounds
E     = positive resolved volume for the current envelope epoch
A     = H * p0 * E
B     = (1 - theta) * A
```

`theta` is the exact dimensionless high-loss boundary. It is a population-rate
policy, not permission to compare every finite packet-timed round's point
estimate independently with the boundary. Doing so makes ordinary placement
variance repeatedly look like congestion; because the native response is
multiplicative, those false decisions can ratchet the bandwidth and flight
models downward. A fixed-sample confidence interval is not a clean repair:
repeated looks invalidate its coverage, and loss may be correlated rather than
Bernoulli.

`A` is the product policy's tolerated displacement of authorized lost bytes.
`B` is the corresponding excess-loss credit: a lost byte also contributes
`theta` credit as part of resolved volume, and therefore consumes
`1 - theta` net credit. Before the first complete non-application-limited
round, the retained positive initial window and the identity and nonnegative
transmit flight of the earliest-sent aligned lost packet are the **cold-start
anchor**; `E` is the larger positive value supplied by that anchor. Thereafter
only the preceding complete non-application-limited round's positive resolved
volume may replace `E`. If no positive representable `E` exists, this epoch has no
compensated decision and takes raw authority.  Three rounds is an explicit
MPTUNNEL product risk policy: at the default `p0 = 20%`, it permits at most `0.6 * E` lost
bytes to move across neighboring evidence rounds. It is not a BBR draft
constant, an inferred path property, or a value selected by a benchmark.
Integer implementations round `A`, `B`, and every credit addition down and
round loss debits up.

The sender maintains excess-loss credit `C` in `[0, B]`.  Creating the first
valid envelope initializes `C := B`; this initial full bucket is the premise
of the response-delay formula below. Replacing an envelope first applies the
closing epoch to the old `(C, B, E)`, then derives the new positive envelope
`E'`, `A' = H * p0 * E'`, and `B' = (1 - theta) * A'`, and atomically sets
`(C, B, E) := (min(C, B'), B', E')`. Thus a smaller bound clamps retained
credit and a larger bound never mints it. While compensation remains enabled,
every loss declaration admitted to its journal has one stable record carrying
its packet number space, packet number, byte count,
aligned send evidence when available, and recovery-transaction owner. Its
class is exactly one of ordinary, raw-authority, or proven-spurious. For one
immutable epoch, `delta_delivered` is the non-compensated, non-overlapping raw
count of uniquely delivered bytes, and `delta_ordinary_lost` is the raw byte
count of records still classified ordinary in the same resolved population.
The bucket never substitutes `d_comp` for `delta_delivered`; compensation is a
separate service-rate/volume output. Thus:

At declaration, a record is `ordinary` only when its aligned evidence is
complete and no raw bypass condition owns its cohort. Missing or unalignable
evidence, persistent congestion, or the `RawOnly` resource transition makes
the affected exact cohort `raw-authority` before the native response; its
checked raw-authority generation prevents that response from being applied a
second time. A valid late ACK owned by the exact retained native packet
may change either loss class to `proven-spurious`, even if another packet in
the same recovery transaction was genuinely lost. Individual packet-class
truth MUST NOT require whole-transaction native undo eligibility. No unrelated record,
packet-number space, callback batch, or later transaction can change it, and
no `proven-spurious` record becomes loss again. Every permitted class change
replays the bounded suffix before another controller decision observes it.

```text
raw = C + theta * delta_delivered
        - (1 - theta) * delta_ordinary_lost
round_high = raw < 0
C = clamp(raw, 0, B)
```

Exactly once at an ACK-discovered packet-timed boundary, the sender consumes
the non-overlapping lifetime-counter delta already resolved before that
callback. QUIC reports losses after ending the ACK batch; those losses
therefore enter the next boundary's delta rather than an open-round point
estimate. The deferral is at most one additional packet-timed boundary and no
byte is omitted or consumed twice.

The native ordinary-loss response may run at most once for that decision. A
population policy has no authoritative per-packet crossing point, so a
`round_high` decision during ProbeBW Up uses the native beta-scaled target
rather than retaining an open-round inflight sample. `E` and `B` are rebased
only at the same boundary using `delta_delivered +
max(delta_ordinary_lost, 0)` from a non-application-limited epoch. Earned raw
credit is retained and clamped as specified above. Negative debt is not
retained, so the first recovered
below-boundary round stops repeated multiplicative reductions.

While `p0 > 0`, compensated loss alone has no Startup-exit authority.  A
backlogged connection uses the compensated full-bandwidth plateau to decide
that Startup acquisition is complete; an application-limited epoch neither
proves that plateau nor forces an early exit.  ECN, persistent congestion, and
missing or unalignable evidence retain the draft controller's raw Startup-exit
authority.  This rule prevents a small, early, application-limited and lossy
burst from freezing a low bandwidth estimate immediately before backlog
arrives.  It deliberately changes only the allowance-enabled Startup decision:
ProbeBW loss response and all `p0 = 0` loss decisions retain their native
rules.  Because a nonzero allowance can also mask genuine drop congestion,
this burst policy has no universal fairness or latency-non-downgrade theorem;
it remains subject to the empirical acceptance gate below.

Startup's loss-event criterion counts discontiguous packet-number ranges from
the compensation journal's canonical records independently in each QUIC
packet-number space; callback
interleaving across spaces is not a range boundary. If missing evidence ends
ProbeBW Up before Quinn finishes the current loss callback batch, all later
declarations in that batch belong to the same raw decision and cannot open or
charge a second loss round.

QUIC may retain multiple recovery transactions for two PTOs, and a later ACK
may prove an older or several overlapping transactions spurious. Addition is
not an exact refund after `C` has clamped or `B` has rebased. The sender
therefore owns one complete replay checkpoint immediately before the earliest
still-reclassifiable record and a chronological suffix of immutable epoch
tuples plus canonical records.  The checkpoint contains every state variable
needed to replay the suffix, including `(C, B, E)`, consumed lifetime-counter
frontiers, the cold-start anchor, and raw-authority generation.  Changing raw
attribution or proving a late ACK reclassifies only the exact owned records and
replays the complete suffix. The resulting compensation replay state—`C`, `B`,
`E`, consumed counter frontiers, compensation classifications and generations,
and the cold-start anchor—is definitionally the same as processing those final
classes from the checkpoint, including overlapping transactions. This equality
does not claim rollback of native BBR state; the conservative native-undo rule
below may retain an earlier native response.

Retained recovery proof is identified by controller lineage and transaction,
not by whichever path is active when the proof terminates. Expiry, complete
late-ACK proof, and explicit disqualification MUST reach every extant owning
controller copy, including a parked migration rollback state. Partial expiry
disqualifies the whole exact transaction; final late-ACK completion still
requires all its packet-space evidence. Controller clones preserve existing
transaction identities but allocate divergent new episodes from a shared
non-reusing lineage sequence. Restoring a clone MUST NOT rewind that sequence.
These ownership notifications do not authorize delivery, RTT, or congestion
samples for another path, and cannot modify an unrelated controller lineage.

Packet-class proof and native-undo proof have distinct terminals. The exact
retained packet's ACK or expiry MUST reach every owning controller copy in a
batch before the next compensation decision. An acknowledged original changes
only its loss class; no delivery counter, rate sample or native window credit
is manufactured. Expiry finalizes its existing class without resurrection.
Partial transaction expiry or ECN still disqualifies whole-transaction native
undo, but MUST NOT finalize the individual proof of other retained packets.
Journal mutability follows these packet terminals, open loss cohorts and the
current callback batch, not a second transaction-retention list. Applying one
ACK's packet terminals MUST NOT replay the whole journal once per packet.

The journal has finite immutable byte and item authorities `J^B` and `J^I`.
After every insertion, reclassification, and recovery-transaction terminal,
the sender MUST advance the checkpoint through the maximal chronological
prefix for which neither an open loss-decision cohort nor retained native
late-ACK evidence can change any record class, then delete that prefix.  It
does so even while a newer reclassifiable suffix remains; waiting for the
entire suffix to become immutable permits rolling overlap to grow without
bound.  Prefix folding is exact because the checkpoint is the complete replay
state and later transitions depend on the prefix only through that state.

Before adding a record or tuple, the sender first performs that maximal-prefix
fold and proves that the new suffix fits both `J^B` and `J^I`.  If it still
cannot fit, or if any compensation counter, record identifier, or authority
generation cannot advance by checked non-reusing arithmetic, it atomically
enters `RawOnly` for the current native path epoch before classifying the
current event. If an unresolved newly declared loss cohort is present, that
cohort takes the native raw-authority path exactly once. If replay, late-ACK
reclassification, or compensation-only counter failure triggers the transition
without such a cohort, the transition synthesizes no native loss response. In
either case no new compensation record is inserted and future actual loss
cohorts use native raw semantics for that path epoch. Entering `RawOnly`
permanently invalidates and discards every
native controller-undo snapshot, open native-rollback transaction, replay
checkpoint, journal record, and compensation-only identifier for that path
epoch before the new raw response becomes visible. Later native ACK and loss
callbacks use ordinary raw controller semantics; optional diagnostic
tombstones, if retained, are separately bounded and have no class, replay, or
rollback authority. Thus no old generation can roll native state back across
the absorbing transition and no later event is required to replay arithmetic
whose representation already failed. Existing controller state is not rolled
back or described as bit-for-bit native state. The native controller's
ordinary bounded packet-number/range and recovery state remains authoritative
in `RawOnly`; it is not the discarded compensation journal. A new native path
epoch starts fresh. Resource
exhaustion therefore may conservatively lose compensation, but cannot panic,
wrap, silently omit loss, manufacture credit, or make replay state unbounded.

The implementation exposes `resources.max_quic_loss_journal_bytes` as an
independent per-native-path retained-allocation authority (default 64 MiB,
allocated only as needed). It counts record and epoch capacities, epoch ID
arrays, current callback-batch IDs, and retained transaction capacity. Each
stored item has nonzero size, so the byte authority also establishes a finite
item bound without a separate traffic-rate limit. This is not a process-RSS
limit: native transport buffers, allocator bookkeeping and temporary snapshots
have separate ownership. Changing payload flight capacity does not change this
metadata authority. Zero permits no journal: its first reservation enters
`RawOnly`. A fresh native path epoch starts with the same configured resource
policy.

For the current replay recurrence, the mutable checkpoint operands are `(C,B)`.
`E` is recoverable from `B = (1-theta) H p0 E` once initialized, and the cold
anchor is taken from the first retained epoch only when `B = 0`. Consumed
lifetime-counter frontiers and raw-authority generation are not rewound by
prefix folding or replay. This representation preserves the complete logical
checkpoint above without duplicating bookkeeping that is not a replay operand.

The envelope bounds loss displacement, not response time. At constant volume
and sustained loss fraction `r > theta`, a full bucket crosses after:

```text
floor(B / ((r - theta) * E)) + 1 rounds
```

With the preferred `p0 = 20%` and `theta = 21.6%`, sustained 30%, 24%, and 22%
loss cross after approximately 6, 20, and 118 operating rounds respectively.
The long delay close to `theta` is deliberate: loss-only observations cannot
distinguish such a small excess from allowed placement or correlation.

ECN, RFC 9002 persistent congestion, and missing or unalignable evidence
bypass the envelope and the compensated Startup gate, retaining whatever raw
native Startup authority applies. The exempt record cohort is the same cohort
consumed by that raw decision, so a missing snapshot or persistent batch cannot
receive a native response and later be charged again as ordinary loss.
Persistent congestion unconditionally terminates an active ProbeBW Up once per
batch; its authority cannot be diluted by whichever packet callback happened
last. ECN without actual loss exempts no bytes. A valid late-ACK proof
reclassifies only records owned by that exact recovery transaction; newer or
unrelated same-ACK evidence remains intact. Native BBR state rollback remains
limited to the exact current transaction and is refused when its snapshot
predates an older still-open decision cohort or any newer raw authority. Final
older state already represented by the snapshot is preserved. Bucket replay
remains exact and independent of that conservative native-undo gate. NAT
rebinding retains the controller and its envelope; a genuinely new path starts
fresh. With `p0 = 0`, the compensation factor, bucket, journal, compensated
full-bandwidth baseline, and allowance-specific loss decisions do not
participate; that loss-processing path remains raw.  This statement does not
cover the independent short-term bandwidth export or any separately enabled
experimental controller policy.

Changing `q` is not a substitute for changing `p0`: `q` controls the residual
loss boundary where the current controller state grants that decision
authority, whereas `p0` repairs the delivery and inflight evidence that would
otherwise ratchet downward under sustained post-service erasure. It does not
override the Startup gate above. The preferred MPTUNNEL profile uses `p0 =
20%` and retains the BBR draft's `q = 2%`, producing an aggregate boundary of
21.6%. A sender may select `p0 = 0` for uncompensated loss behavior. ECN,
persistent congestion, and unknown aggregate evidence continue to require the
controller's ordinary congestion response; the allowance does not create a
second MPP congestion controller.

A BBR-family implementation that uses this compensated serviced-rate estimate
should also use it for the full-bandwidth growth baseline. Retaining raw
delivered-rate samples only for that baseline makes its growth ratio depend on
changes in authorized erasure between rounds: a genuinely growing ProbeBW
round can then look like a plateau. The full-bandwidth baseline and its
existing 1.25 growth comparison therefore use compensated serviced rate
whenever the allowance has aligned loss evidence. A zero allowance preserves
the unmodified raw-rate comparison exactly. This alignment changes no
pacing/window gain, configured probe timer, or congestion threshold; by
preventing a false full-bandwidth plateau, it can change the loss-informed
timing of the current ProbeUP-to-ProbeDOWN transition.

This allowance is local traffic policy, not a measured path fact and not an
MPP protocol field. Each endpoint applies its own value only to its sending
direction; peers do not negotiate it and asymmetric values are valid.
Overstating it can classify real drop-based congestion as authorized loss and
can consume additional capacity. The preferred nonzero default is therefore
an explicit performance/fairness tradeoff, not an inference that every path
has 20% exogenous loss.

Product configuration names this sender policy
`quic_loss_compensation_percent`. A matching MPP inbound/outbound performance
value overrides `[flow]`; an explicit `loss-compensation-percent` on one QUIC
path URI overrides both. The complete resolution order is path URI, node
performance, `[flow]`, then the built-in preferred value of 20 percent.

The compensation value itself injects no packet. For reliable traffic under
an actual independent 20% post-service erasure rate, native retransmission
expands traffic by approximately `1 / (1 - 0.20) - 1 = 25%` relative to
delivered Product payload. If accepted MPP Product recovery work reaches its
independent 20% accounting target, the rough combined offered-payload
expansion is
`(1 + 0.20) / (1 - 0.20) - 1 = 50%`. These are directional, workload- and
loss-dependent estimates; they exclude packet headers, control traffic, and
the bounded startup floor. Neither setting guarantees a wire-overhead ceiling:
compensation is evidence policy, and the recovery target does not gate recovery.

Feedback ordering limits interpretation of the operational RTT samples. If the transport finalizes an ACK event before
delivering loss or ECN feedback caused by that same ACK, that later feedback
cannot retroactively certify the observation as loss- or ECN-free. A new vote
can move a sliding-window order statistic, and no sample-count or median filter
repairs this causal limitation or proves a latency bound.

This guidance is an implementation preference, not an MPP wire requirement.
The loss-compensation equations and replay rules establish bounded state,
single accounting, conservative arithmetic, and exact reclassification; they
do not prove that a nonzero allowance improves every network. In particular,
loss-only evidence cannot distinguish authorized erasure from a drop-based
shared bottleneck, so the built-in 20% policy is an explicit performance and
fairness choice rather than an inferred fact. Before an allowance-enabled
controller is accepted for release, time-series tests MUST separately cover
cold and warm short transfers, sustained single- and multi-flow goodput,
loaded latency, random and burst loss below and above `theta`, ECN, genuine
drop congestion, QoS downshift and recovery without restart, and wire
amplification. QUIC-only and mixed-carrier cases MUST show no material
downgrade against the currently accepted controller under the same trace;
competitive baseline comparison is an additional product criterion, not a
symbolic theorem.

This section records a possible defect in applying an unqualified one-delay or
one-loss form of a BBR-family model described by
`draft-ietf-ccwg-bbr-06`; it is not a defect in RFC 9000 or RFC 9002. CUBIC, an
implementation of the published BBR draft, or another native QUIC controller
remains permitted. In every case the QUIC controller—not MPP scheduling—owns
its packet window, pacing, loss response, and recovery.

The default profile uses the public RFC 9001 Initial key schedule. The optional
shared-secret profile deliberately substitutes the private Initial input in
Section 6.2 and is therefore not Initial-key interoperable with an endpoint
that lacks the secret. After Initial authentication it retains the same QUIC
connection and native transport ownership.

MPP uses multiple independent QUIC connections as carriers. It does not claim
Multipath QUIC conformance.

### 17.3 HTTP/3 and HTTP Datagrams

RFC 9114 supplies the HTTP/3 mapping and RFC 9297 supplies HTTP Datagrams,
Quarter Stream IDs, settings, association lifetime, and error behavior.

MPP defines a private encrypted request opt-in and its own datagram envelope.
It is deliberately not RFC 9298 CONNECT-UDP: it uses `POST`, MPP flow-open
frames, MPP IDs, feedback, TTL, and fragmentation.

### 17.4 Congestion-control coupling

RFC 6356 describes coupled congestion control for MPTCP subflows. MPP does not
apply that algorithm above independent TCP and QUIC carriers. This document's
fairness requirement is limited to preserving native transport authority and
bounded MPP work.

### 17.5 Layer-3 address ownership

WireGuard's cryptokey routing associates each authenticated peer with allowed
inner addresses and prefixes, using them as a source-ownership check on receive
and a peer lookup on send. Its tunnel interface remains separate from ordinary
host route configuration. MPP's IP-tunnel service follows those ownership and
interface boundaries, but binds them to an authenticated MPP principal and may
carry packets over eligible TCP and QUIC attachments.

OpenVPN 2.6 distinguishes server address pools, stable per-client address
assignment, and client-owned internal prefixes from host routing and gateway
redirection. MPP uses only explicit principal allocations inside configured
pools; it neither leases addresses dynamically nor installs host routes.

## 18. References

### 18.1 Normative

- [BCP 14: RFC 2119 and RFC 8174](https://www.rfc-editor.org/info/bcp14)
- [RFC 8446: The Transport Layer Security (TLS) Protocol Version
  1.3](https://www.rfc-editor.org/rfc/rfc8446.html)
- [RFC 9000: QUIC: A UDP-Based Multiplexed and Secure Transport](https://www.rfc-editor.org/rfc/rfc9000.html)
- [RFC 9001: Using TLS to Secure QUIC](https://www.rfc-editor.org/rfc/rfc9001.html)
- [RFC 9002: QUIC Loss Detection and Congestion Control](https://www.rfc-editor.org/rfc/rfc9002.html)
- [RFC 9114: HTTP/3](https://www.rfc-editor.org/rfc/rfc9114.html)
- [RFC 9221: An Unreliable Datagram Extension to QUIC](https://www.rfc-editor.org/rfc/rfc9221.html)
- [RFC 9297: HTTP Datagrams and the Capsule Protocol](https://www.rfc-editor.org/rfc/rfc9297.html)
- [The Noise Protocol Framework, Revision 34](https://noiseprotocol.org/noise.html)

### 18.2 Informative

- [BBR Congestion Control, Internet-Draft
  draft-ietf-ccwg-bbr-06](https://datatracker.ietf.org/doc/html/draft-ietf-ccwg-bbr-06)
- [RFC 6356: Coupled Congestion Control for Multipath
  Transport Protocols](https://www.rfc-editor.org/rfc/rfc6356.html)
- [RFC 8684: TCP Extensions for Multipath Operation with Multiple
  Addresses](https://www.rfc-editor.org/rfc/rfc8684.html)
- [RFC 8985: The RACK-TLP Loss Detection Algorithm for
  TCP](https://www.rfc-editor.org/rfc/rfc8985.html)
- [RFC 9298: Proxying UDP in HTTP](https://www.rfc-editor.org/rfc/rfc9298.html)
- [OpenVPN 2.6 Manual](https://openvpn.net/community-docs/community-articles/openvpn-2-6-manual.html)
- [WireGuard: Cryptokey Routing](https://www.wireguard.com/#cryptokey-routing)
