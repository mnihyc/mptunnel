# Architecture

This document explains how the Product layer, MPP Core, and native transports
fit together. `RFC.md` is the wire and behavioral specification.

Product routing, DNS, ingress, outbound, and operations stay above the MPP
Core. Protocol sequencing, delivery, recovery, scheduling, and carrier
lifecycle stay below that boundary.

Configuration compiles object-name selectors into typed `All`, `None`, or
nonempty identity sets. Omission is resolved by the field owner: routing filters
are unrestricted, diagnostic permissions are denied, and omitted webhook source
fields add no source-domain requirement. Explicit `[]` is never universal.
Simple name patterns expand once against the complete candidate catalog; the
traffic path only compares typed identities. Single-object references remain
exact. Validation, source/template scope, dependency analysis and route explanation
share those semantics. Inactive rules contribute no runtime egress/DNS roots or
webhook interval subscriptions, while their definitions still receive validation.
Configuration persistence retains authored patterns and reload resolves them in
the new generation. Universal diagnostic permission remains distinct from a
frozen selection that happens to contain every current principal.

## Layer model

The configured inbound protocols select one forwarding family. SOCKS5, HTTP
CONNECT, mixed proxy, port forwarding, TUN-L4, and MPP are L4. Experimental
`tun-l3` and `mpp-l3` select the raw IP-packet plane and do not admit L4 streams
or application datagrams. A document cannot mix the two families. Carrier
authentication and lifecycle remain shared; forwarding policy and performance
changes stay inside the selected family.

```text
L4 inbound protocols
  SOCKS5 / HTTP CONNECT / mixed proxy / port forward / TUN-L4 / MPP
    -> Product routing, DNS, admission, outbound selection
    -> MPP stream or application-datagram plane
       -> offsets, flow control, Data ACKs, bounded reinjection

L3 inbound protocols (experimental)
  TUN-L3 packet device / MPP-L3 server
    -> authenticated static address ownership + packet-flow affinity
    -> complete IPv4/IPv6 packet plane

selected MPP plane
    -> exact carrier-instance selection
       -> TCP carrier -> kernel TCP congestion control and recovery
       -> QUIC carrier -> Quinn congestion control and recovery over UDP
```

MPP unifies TCP and QUIC above their native recovery layers. It does not try to
make their packet controllers identical:

- TCP owns its byte ACKs, retransmission, congestion control, and socket queues.
- QUIC owns packet ACKs, loss detection, PTO, pacing, congestion control, and
  connection migration.
- MPP owns the stream ID, each direction's offset space, `STREAM_ACK`,
  each direction's shared receive window, exact range attribution, reinjection
  across paths, and carrier-neutral scheduling.

A native TCP ACK or QUIC packet ACK is path evidence. It never releases the MPP
connection-level flight ledger; only a `STREAM_ACK` for the MPP range does.

Each reliable relay asks for shared session space before polling its
local reader. A reader with no bytes ready returns that grant immediately.
Queued and unacknowledged bytes stay charged. A server relay waiting
only for input wakes for stream events while carrier measurements stay
available to active writers. This keeps an idle connection from competing
for another connection's buffer space on every delivery update.

When the shared buffer fills, a sustained download can consume each
small release immediately. Both send directions count consecutive
full reads limited by session admission as evidence of demand. They use
the same window and cumulative volume required of buffered data.
Waiting for the local application or reading fewer bytes breaks the
sequence. The reader keeps this evidence even if the writer empties
the queue before the next classification.

An interactive opening can become a long download or upload. On each
QUIC send stream the writer applies the current class when it accepts
original data. A later attachment to the same transfer competes with
other bulk traffic at the same priority. Feedback cannot promote a bulk
queue. The separate repair stream carries the class of each admitted
repeat. A bulk copy can bypass the original's ordered queue while other
bulk streams continue to receive packetization turns.

Each configured QUIC path owns its authenticated native connection. Each TCP
endpoint owns a bounded carrier group reconciled toward its configured maximum
(defaulting to three members for a lone regular TCP endpoint, or one when
multiple regular TCP endpoints are configured or the endpoint is `backup` or
`control-only`). Following authentication, join and readiness exchange, each
member retains its endpoint's regular or backup usage. Diagnostic reachability
probes run separately. TCP and QUIC keep their own handshake and liveness
mechanisms. The path layer measures path RTT from authenticated exchanges
after connection setup.

Carrier establishment may select one concrete destination port from a configured
inclusive set before resolution. Every address-family attempt for that
establishment uses the same selected port; a later physical carrier
establishment selects independently. Managed-VPN preparation therefore stores
resolved carrier IP addresses rather than freezing one selected port before
host routes are published. This local locator selection does not change MPP
path or carrier-instance identity.

TUN-L3 is deliberately separate from the Product plane. It does not create a
Product target, resolve DNS, run the TUN-L4 userspace stack, or select a normal
outbound. The authenticated principal selects a server-configured address
allocation. Host routing, forwarding, DNS, firewall policy, and NAT are outside
the packet-copy boundary.

## MPP neutral-attachment model (v9–v16)

`OPEN_STREAM` carries `stream_id`, `target`, initial `demand`, and `return_plan`. Opening
or attaching a stream does not assign a persistent primary, validation, or
recovery role to the path. Every accepted attachment is neutral membership in
the connection's path set.

Opening a stream has two phases. Before submitting DNS, routing or
connection work, the server actor reserves its next reply on that carrier.
It writes `STREAM_MAX_DATA(0)` and then any validation challenge before
reading the next command. No feedback slot is required. Target work can
begin before those writes complete.

The client treats zero as attachment admission. The logical open stays
pending without charging the target delay to the carrier PTO. A failed
attachment can retry on another carrier with the same `StreamId`. The
server retains one opening identity and one target task. Target success
publishes one retained nonzero grant to every live attachment. A later
attachment receives zero first and then inherits the retained grant.

A new request can wait in a live TCP actor's queue behind a busy
writer. The client can try a different elected carrier after one
measured peer opportunity there. The first operation keeps its
original setup deadline through the complete flush.

After admission, the target can be ready but its positive grant
can be stuck on the opening channel. With no other available
attachment, the client can check that TCP channel independently of
target setup. An unanswered check allows another delivery path to
join the same stream. The new attachment cannot start another target
connection. The client still needs positive credit to succeed.

`PATH_STATUS` carries a sequenced, directional `PathUsage` value:

- `Available`: the receiver permits ordinary use in that direction.
- `Backup`: the receiver asks the peer to use the path only after available
  paths cannot carry the work.

This follows the regular/backup preference in MPTCP and multipath QUIC. The
preference is independent of local health. Local states such as usable,
suspect, draining, or failed are never serialized as `PathUsage`.

Reliable source admission considers nonstale outputs before stale
outputs. Within the applicable freshness class, scheduling first
considers eligible `Available` paths. Only when that set has
no schedulable output does it fall back to eligible `Backup` paths. Within the
chosen set it ranks live RTT, rate, queue, flight, loss, jitter, confidence,
and current demand. A configured local `backup` policy may be stricter than the
peer preference.

`TrafficClass` is endpoint-local, mutable demand classification for queued work. It
is not a property or role of a link. A stream may move from latency-oriented to
throughput-oriented work and back as its live demand changes without reopening
the stream or relabeling a path.

## Reliable-stream data flow

Request and response directions use different state owners and independent
sequence, Data ACK, and receive-window state, but the same connection contract.
For each direction:

1. The source allocates monotonically increasing data sequence offsets.
2. Request flight ownership retains the exact attachment identity.
   Response dispatch revalidates the path instance and records the output
   incarnation on a successful assignment. A queued command requires its
   slot. A ready writer can claim prepared original data directly and
   charges that work to its current transaction.
3. The receiver records received ranges. `STREAM_ACK` may report sparse
   receipt before a hole closes or the application consumes those bytes.
   Any permitted return path can carry the acknowledgment.
4. The receiver delivers only the contiguous prefix in order. This can
   proceed independently of acknowledgment transmission.
5. The sender releases the Product records for every acknowledged copy and updates
   local ACK-clock/admission evidence without changing advertised flow-control
   credit. A copy already committed to a native carrier may still be in transit;
   logical acknowledgment cannot withdraw that physical work.
6. When data-level progress stalls and another path is eligible, the sender may
   reinject only the missing range under the configured flight and reorder
   envelopes.

When another carrier slot remains outside the attached set, the client
watches the first unconfirmed request byte. This includes an original
already covered by peer credit that is waiting for its first writer.
Multiple live writers can share one congested link. Each new local
write can show that the application is active even while the original
byte makes no progress. The client preserves that byte's first
service interval until its cumulative acknowledgment advances or the
attachment set changes. The existing timer can then seek another
writer. An earlier check that encounters a pending opening leaves the
request's own retry time intact. If every attempt finishes without
a new member while the same byte waits, the client can continue on a
previously untried slot. It cannot immediately repeat an exhausted pass.
The ordinary repair rules still govern sending a copy on a new
attachment. A busy return path can delay an acknowledgment and
cause an extra attachment even if the request has already arrived.

Reinjection is not TCP retransmission or QUIC packet recovery. Native recovery
continues below it. The range ledger avoids treating a second copy as new
MPP data and prevents unbounded duplication.

`STREAM_ACK` and `STREAM_MAX_DATA` are separate signals. Data ACK releases
MPP ranges and flight but grants no new offset. `STREAM_MAX_DATA` grants a
new maximum offset but acknowledges no byte. Its receiver-advertised window is
shared by all attachments in one stream direction; the opposite direction has
an independent maximum. Carrier windows and congestion windows remain separate
limits. Initial carrier admission publishes zero; target establishment then
publishes the logical receive owner's nonzero starting credit. Later TCP or
QUIC attachments are accepted with a zero maximum, which is credit-neutral
because senders retain the greatest advertised offset; path demand can never
widen the shared window.

Reliable Product recovery is structural. The range must remain retained and
missing, its immutable cause clock must be due, and the selected target must be
live, policy-eligible, distinct from every current owner, and vacant for that
range in its authenticated configured member slot. Exact target Product
headroom, shared receive credit, queue and flight limits, and the final native
writer reservation remain hard bounds. The admitted extent is the minimum of
the retained cause-specific service range and exact target headroom.

`optional_reinjection_budget_percent` is a compatibility-named directional
accepted-recovery accounting and diagnostic target. It does not change Product
recovery eligibility, wake time, extent, target reachability, or final
admission. Every accepted Product recovery byte remains in exact recovery-work
accounting. The default and per-node override therefore express an observable
traffic target, not another Product window or congestion controller.

A target-bound ranked quantum is capped to the maximal lowest prefix with one
exact live OriginalData owner and an unchanged exact copy-avoidance set;
application/cache chunk boundaries alone do not divide that prefix. While its
OriginalData owner remains live, Apply may shrink that ranked quantum for exact
target capacity but cannot append a suffix from the larger target service
window. Exact terminal failure instead may use the full cause-specific,
structurally bounded service extent because no live owner remains. A
pre-existing target-unbound tail retains only its bounded ranked unassigned
quantum and is revalidated against the exact target at dispatch. A response FIN
tail ranked from target-specific capacity remains bound to that exact output
incarnation through dispatch.

Product-queue insertion does not consume final publication authority. At
actual writer Apply, the actor reserves the exact native command, atomically
revalidates target headroom, incarnation, and stable-slot vacancy, records the
accepted range/slot publication, and commits. Product Data ACK clips or
releases that publication; serialized removal of the owning exact attachment
transfers the slot to its successor. Queue removal, native drain, metrics,
port hopping, or incarnation churn cannot release it. Exact path failure is
immediate, but uses the same retained-range, stable-slot, Product-capacity,
queue, and native bounds.

Only an explicitly scoped Data ACK can establish a missing interval.
Unscoped positives can fill an existing hole. They reveal nothing about
omitted offsets. Exact path failure permits immediate bounded recovery.
When a scoped report proves the omission, both senders can compare
alternate delivery from the exact assignment. TCP uses 5/4 of the
larger of the smoothed peer RTT and the delay supported by two
successive measurement rounds. Overlapping replies describe a single
round. Its shortest interval limits how much additional time this
round can support. One burst of delayed replies can affect the
smoothed estimate without imposing the entire pause on a subsequent
hole. QUIC uses 9/8 of its peer SRTT. A fragmented report proves nothing
outside its scope. Ordinary recovery during ACK silence has a separate
fallback clock based on that owner's RTO or PTO.

Ordered custody can distinguish a queued Original from a lost one. In
sustained bulk service an advancing owner can delay a speculative copy.
For QUIC, a contiguous acknowledgment on that exact stream is useful even
during native recovery. Before completing the first pending transaction,
the writer can still be waiting for packetization. The sender checks that
cursor and the acknowledged prefix together. Both repair producers use
the same retained owner clock, which selective acknowledgments cannot
extend. A later write cannot keep an earlier submitted transaction waiting.
For queued repairs only QUIC provides exact transport custody. A TCP proxy
can acknowledge locally before the far endpoint receives anything. A
prepared writer can race a trial or an established, delayed QUIC owner
at a receiver-reported missing head. For established QUIC the excess
one-way delay estimate alone must pay for a complete alternate delivery.
The baseline round, current qualification and remaining time to improve
on ordinary recovery all matter. Requests racing a trial additionally
require a recent native repair on the exact unconfirmed FIFO and use the first
frame of one assignment. Response widening up to one service quantum
requires uniform ownership, assignment and uncovered bytes across the
entire proposed prefix. The precise clocks and their limits are in RFC
Sections 15.2.3 and 15.2.4.

Accepted recovery retains immutable cause clocks. Acceptance of eligible live-owner work into the
Product queue may record a directional frontier-floor successor epoch `G_s`;
`G_s` is a non-gating observation and wake, so an otherwise due cause remains
actionable while `G_s` is in the future. Final writer Apply separately records
an immutable suppression deadline `D` with each accepted recovery copy. While
an overlapping copy's exact attachment remains current and `D` is in the
future, ordinary
same-range recovery is suppressed across all current Product slots. Only
the matured frontier exception in RFC Section 15.2.3 can use another
vacant slot early. The owner fallback must be due and the actual remaining
grant exhausted or the exact retained head reported missing. Expiry alone
never vacates a slot or cancels accepted debt.

The unbound request-tail producer checks the same output availability and
exact-copy exclusions as dispatch. Otherwise, expiry can create a no-progress
loop: enqueue an impossible duplicate, remove it as deferred, and immediately
enqueue it again. Capacity-blocked work retains its normal wait; a fresh
attachment or newly coherent Native model can enable a new observation.
Product Data ACK or serialized removal of the exact attachment remains the
publication transition. Sparse suffix ACK release does not extend `G_s`, and no
ACK or metric observation moves `D`. A request
carrier with no exact Data ACK progress becomes stale for new placement after
four TCP RTOs or three QUIC PTOs when an alternative exists, without stopping
its native recovery.

Version 9 gives a stale exact attachment a bounded requalification lifecycle:
`Qualified -> Stale -> Requalifying -> Acquiring -> Qualified`. A non-owning
copy of retained Product bytes and its exact attachment ACK prove only that
attachment's reachability. Only fresh, uniquely owned OriginalData acknowledged
after that proof can qualify the new Product generation. The first such
receipt can end acquisition of the path while the byte threshold for the
larger assignment allowance remains unmet. The probe supplies no new
sequence range or Product credit. Its retry remains subject to retained
data, queue, pacing and flight limits.

## Scheduling contract

The client can open more paths before it changes the stream's traffic
class. The ordinary volume trigger remains available. A smaller, continuing
transfer can justify earlier enrollment when fresh progress beyond its
first scoring allowance would fill a minimum service quantum per measured
peer PTO. This uses the current direction's active demand epoch. The first
flight by itself, idle time and repeated polls supply no extra work.
Placing data on those paths remains a separate decision.

The scheduling transaction has three steps.

1. **Observe** captures one immutable snapshot with path key, physical path
   instance, local health, peer usage, metric provenance, freshness, queue,
   flight, and relevant generations.
2. **Decide** ranks eligible paths by applicable freshness, usage and
   cost class before comparing delivery estimates. It returns identities
   and bounds.
3. **Apply** revalidates the exact path instance, data frontier, evidence,
   generations and window. It also checks the relevant capacity before
   committing to a queue slot or the current ready writer.

Request eligibility validation retains the decision's explicit absence of a
QUIC Native observation. Replacing that absence with cached healthy telemetry
would manufacture a changed eligibility set and reject an unchanged survivor.
This negative input lasts for one decision; the next observation resamples
Native. Current structural policy and the selected target's Native commit stamp
still fence publication. Rollback capacity notifications remain necessary for
other contenders and cannot substitute for a state-changing recovery decision.

Failure or cancellation leaves no partial flight, load, or queue reservation.
RAII claims and explicit rollback balance every enqueue, dequeue, receiver
drop, timeout, and task exit.

Response writers subscribe to binding path evidence directly. An active
relay reconciles membership and policy on evidence changes and publishes
any resulting Product queue change. When only input is pending, stream
changes still wake the relay. Carrier measurements remain available on
its next turn. It does not republish the same unchanged source
as a second wake. Native observations, recovery clocks and the writers' existing
retry dependencies remain owned by their original producers.

Response Product also owns one bounded record of unchanged negative recovery
work. Complete accepted-copy coverage can reuse the original observation's
receipt. A future TCP-owner recovery deadline can qualify only after read-only
construction proves the whole first uncovered range and unchanged clock effects.
Actual retained-byte, flight, clock and membership mutations invalidate their
owner revisions; current ACK/MAX, source, lane, timing and lifetime guards remain
separate. Revision exhaustion permanently disables reuse.

Lookup and publication use the writers' existing Product transactions. A writer
keeps its own receipt across Native observation and revalidates it on reentry;
another writer's publication cannot replace that local context. Every callback
still arms its existing fresh waits and checks current Ready and selected Native
termination. Expired, unsupported or invalidated results enter ordinary discovery
directly. This metadata carries no payload, positive admission, native credit or
actor dependency, and it never refunds accepted recovery debt.

Latency-sensitive demand prefers completion time and low queue/reorder cost.
Sustained throughput demand may use several available paths when measured
delivery opportunity exceeds the ordering and queue cost. Within a freshness class, ordinary paths
precede backup paths and cost preference applies within each tier.
For reliable source admission, a nonstale backup precedes a stale
ordinary path. Tier selection and completion ranking are separate.

The immutable snapshot keeps carrier queue/flight separate from MPP
queue/Data-ACK flight. Those views may overlap, so completion ranking uses their
maximum rather than their sum. Response ranking removes the connection-wide MPP
queue shared by every candidate and keeps only exact unique data on the selected
output as its data-level completion debt.

Loss, ECN and jitter evidence can change advisory ranking and reordering cost.
Native TCP and QUIC own packet pacing, retransmission and their congestion
windows. TCP prepared supply additionally observes the peer-prefix condition
below; it can defer work that native backpressure would admit.

Portable TCP follows the same boundary. Before exact product progress, one
bounded startup flight limits exploration. Once original Data ACK coverage is
durable, the shared receive/reorder windows and configured resource envelope
bound MPP work while writer/socket backpressure bounds native acceptance. Core
Profile 9 also bounds prepared TCP supply using the exact carrier's confirmed
MPP payload prefix. This matters when a nearby terminating proxy can accept
bytes much faster than the rest of the path can deliver them. It is an explicit
MPP admission restriction; native TCP still owns congestion control, pacing and
loss recovery.

For a prepared bulk request the source supplies the number of bytes still
staged, including the current offer. When a lower range already has an
attached owner, the controller uses that owner as its ordering reference.
It prices at least the offered bytes and looks ahead only as far as both
the staged work and the reorder geometry permit. A temporarily busy owner
can remain the reference without being able to accept the next write.
This forecast cannot increase a writer's grant or turn a repair into an
original transmission.

A longer measured TCP service can put a normal flight above its
smoothed bandwidth-delay product. To price marginal bulk placement,
take account of the increase supported by both the MPP exchanges and
the TCP service minimum on this carrier. The larger normal flight
comes with a longer propagation estimate. Unsent bytes still count
as queued, and a nearer proxy cannot supply this service time.

A QUIC peer can hold an acknowledgment while waiting for another
packet. For the operating window, the sender can discount that
reported delay from a sparse sample only when the ACK, packet,
path and controller agree. The controller retains the raw minimum
and delivery interval. The sender does not ask the receiver to
change its ACK timing.

On a fresh QUIC path the recovery estimator already has startup values.
The active path reports whether it has acquired an RTT sample alongside
those numbers. Timing comparisons requiring measured service must wait
for that sample. This matters when an established connection migrates.

The same comparison can keep an idle QUIC writer waiting after
its queue drains. If measured delay could change that decision, the
withheld writer can request native timing after dropping the scheduling
locks. One validated connection shares the request across all its streams.
A PING uses normal QUIC service. Further requests without intervening
STREAM traffic require a strictly improving smoothed RTT. The next
native timing sample wakes the existing metrics reader, which checks
the active path again. The sender still needs a real winning offer.

The TCP actor counts committed `STREAM_DATA` payload, including copies, and
appends a small existing path-proof token to each data transaction. Its matching
ordered receipt confirms all preceding payload on that exact carrier. Data ACK
cannot refund this physical obligation, and correlation eviction cannot erase
it. The bounded correlation table preserves early receipts and the newest tail.
It stores metadata without another payload inventory. Confirmation proves peer
ingress, not ordered application delivery or stream qualification.

Prepared acquisition reserves a maximum writer quantum against a
multiple of the recent payload rate times the minimum receipt RTT, plus
measured receipt aggregation. The supply estimator uses a gain of two
during growth and 5/4 after four flight rounds. A new measurement history
can restart supply growth separately from ordered custody. A larger
unpaced allowance can increase the standing queue in front of interactive
traffic. Once the sender has a fresh backlogged measurement, it limits
the startup floor to the smaller of the original floor and one measured
pipe rounded up to bytes plus two writer quanta. The aggregate carrier
ceiling still applies.
A fully drained interval of at least one minimum RTT retires the previous
receipt surplus. The first resumed supply uses the preceding pipe without
that excess. New receipts can rebuild the allowance.
Recovery inside the same prepared acquisition shares that limit.
Independently admitted actor recovery can exceed it and remains
physically charged.

Rate and aggregation use finite completed-flight histories. Low source-limited
samples cannot masquerade as a capacity decrease. Missing correlations still
confirm bytes but cannot turn lost arrival timing into an artificial receipt
burst. A higher RTT baseline requires a naturally unloaded exchange or a drain
followed by one measured quantum; expiry alone cannot enlarge the same queue
that caused a loaded RTT. Later transactions can follow its committed marker
under the old supply target if separate correlation slots preserve both that
probe and the newest tail. Their bytes cannot overtake the probe in the TCP
FIFO. A one-slot table retains the receipt wait. The prior drain still costs
service time. Other traffic, native retransmission and return queues can still
affect the sample.

The actor publishes changed service observations with its exact instance and
an event subscribed before reading state. The legacy rank projects aggregate
physical work at aggregate rate, per-flow work at its share, and compares
overlapping drain durations instead of double counting them. This private
evidence does not become dashboard native telemetry, typed native rate authority
or Product qualification. Proof frames, bounded metadata, publication wakes and
delayed adaptation are real costs; the model is not native TCP BBR.

## IP-packet data flow

One logical IP tunnel attaches to every eligible authenticated TCP and QUIC
carrier. The server accepts an attachment only when that carrier's principal
has an explicit address allocation. Complete inner IPv4/IPv6 packets retain
their bytes, TTL or Hop Limit, and transport headers.

Each direction keeps independent inner-flow affinity to one exact carrier
instance. A healthy binding performs no path-health lock or ranking allocation
per packet. Exact carrier loss invalidates it immediately; an idle boundary
derived from current carrier PTO permits fresh ranking from native RTT, rate,
loss, queue, and flight evidence. Regular carriers precede backups. Queue
fullness drops only the current packet and does not trigger a duplicate or
declare the path failed. Recent packet-flow load distributes cold bursts across
otherwise equal carriers and expires with flow activity instead of cache
residency.

On the client, accepted wire frames and carrier-membership updates enter one
ordered handoff. Lifecycle entries reserve independent bounded headroom, while
each packet retains a weighted byte permit through the separately bounded
packet-device writer. Host backpressure therefore cannot invert accepted
packet/close order, overtake attachment readiness or retirement, or grow packet
memory without bound.

TCP carries packet frames in its ordered carrier framing. QUIC carries
lifecycle frames on one reliable request stream and complete packets in that
stream's native QUIC Datagram association. MPP adds no packet ACK,
retransmission, congestion window, global reorder buffer, or UDP-first policy.

## Identity and ownership

Logical path identity is `(underlay, path_id)`. Physical carrier identity adds
`path_instance_id`. Evidence, flights, commands, and usage sequences cannot
cross a reconnect merely because a numeric path ID was reused.

A ranged QUIC path may replace its local UDP socket and external destination
port while retaining the same Quinn connection and `path_instance_id`. The
established server IP is pinned for this operation, each socket crosses the
same host-network protection boundary, and the preceding socket remains
available until traffic returns through the selected port. Quinn remains the
only owner of connection IDs, migration, path validation, recovery, and native
path state. No scheduler, attachment, MPP authentication, or wire state changes.
The locator change therefore does not cold-start the QUIC carrier or create a
new MPP evidence owner. A full QUIC reconnect does: it retains configured path
hints but never predecessor measurements, queues, flight, ACK ownership, or
sample authority. A ranged TCP path chooses a port only when creating a new TCP
connection, which always creates a new physical carrier instance. One TCP group
may own one transient authenticated successor beyond its configured
current-member count.
Publication swaps the member's current exact instance before predecessor drain;
the predecessor's existing attachments then use ordinary retirement recovery.
The overlap grants no exception to the receiver's session/global path caps and
ends before another member in that group may rotate.

Stream membership adds a separate incarnation. Request-side scheduling and
flight ownership carry `(path_instance_id, attachment_id)`. Response new-data
dispatch carries `(path_instance_id, output_incarnation)` plus the observed
response-model generation and revalidates all three before reserving
a command slot or assigning a prepared frame to a ready writer.
The committed response flight retains the logical path key plus the
stream-unique output incarnation; the physical instance was the apply-time
fence, not a duplicated ledger field. Replacing a carrier invalidates physical
evidence, while detach and reattach invalidates that stream's ownership even if
the carrier itself stayed live.

One configured TCP endpoint owns a bounded carrier group whose maximum is the
healthy target; omitting `max-tcp-carriers` defaults to three members for a lone
regular TCP endpoint, or one when multiple regular TCP endpoints are configured
or the endpoint is `backup` or `control-only`. Each physical carrier has its own
actor, encrypted reader/writer, `PathId`, instance identity, attachments,
queues, flight, evidence, and `PATH_STATUS` sequence. The session group owner
reconciles each missing member. The member owns a regular probe deadline
and can fit early retries with exponentially increasing spacing into the
first interval. Late scheduling creates no catch-up attempts.
Every ready member retains its configured
endpoint usage (regular or explicit `backup`), and live directional evidence
ranks members inside that eligible tier (with startup tie-breaking preferring
member ordinal zero of distinct endpoints before higher sibling ordinals). Flow
close or detach removes only its flow
or attachment and cannot create, retain, replace, or close a carrier.

Datagram failover keeps timing ownership below the carrier-neutral association.
TCP and QUIC each derive a modeled pre-feedback response timeout from their own
observations. After one such timeout without feedback, the association
can offer an alternative without cancelling a queued original. The final attempt
retains a three-timeout loss-tolerance budget.

On a bound TCP attachment with an alternative, the first interval
starts when the route takes the payload. The association can serve
other work after this interval even while a native write remains
outstanding. The writer keeps the payload charge and deadline, and
its late receipt cannot publish a second completion. Each route owns
one writer. A busy payload writer cannot admit another payload.

Both transports exclude the configured path already used by the
request. The carrier-neutral association allocates one
`(session_id, flow_id, direction, datagram_id)` request identity before
selection and preserves it for every carrier attempt. The server target worker
owns an independent response-ID space and replay state. The server registry
attaches attempts to one target socket and actor and suppresses duplicate target
execution. Matching request feedback ends request replay. Each target response
has its own reverse identity and creation deadline; it does not inherit a
request TTL or assume a request-response pairing.

The server response owner retains authenticated attachment inventory separately
from current eligibility. It considers regular sources before backups. For
each new response it can price one other authenticated route. The
alternative needs an earlier estimated round trip even after the
feedback delay allowance, plus a full service margin.
That margin can come from an earlier expected reply or from enough
time to return to the incumbent before it would have offered a retry.
Only a successful first publication within the same policy tier can
replace a live preference. Already published
responses keep their own attempt clocks. A distinct member can serve an
additional attempt after a peer-timing opportunity while the original
response deadline remains. At most
two possible emissions are reserved before writer publication; exact no-emission
settlement refunds a reservation. A still-Queued original survives alternative
publication. A client flow can prepare one OPEN-only standby after its first
payload handoff without replaying an acknowledged request or limiting later
demand to two attachments.

After a missed feedback opportunity, other datagrams on the same
flow can use a different live member in that tier while an authenticated
check is outstanding on the delayed TCP connection. The same rule
applies to responses. No control exchange adds a payload attempt.
The check ends on a confirming observation or its original deadline.
Each pending datagram owns its wake interest. Waiting for the
comparison reserves no writer capacity. Retiring the datagram
cancels the interest.

A continuing return flow can prepare one further live route of the
same tier. This lets the server compare
two available alternatives after the first emission. The response
still has at most two possible payload emissions.

Response rows keep constant copy state; negative native admission and Product
slot waits are shared by exact source. Ready metadata retains no payload or
native operation. A select-facing turn advances one response, source or
maintenance item; one response visit reaps at most its two attempt receipts.
Full candidate passes and response fanout retain cursors across turns. Total
selection can still require response-by-attachment work. Logical attachments
can outnumber physical connections.

Structural observers follow the exact attachment group, including intervals
without retained responses; they own only wake metadata. Response readiness
remains queued while feedback gates publication. Between feedback items, fair
service advances actual response readiness or a pending source-change fanout,
including retired-row cleanup. A receipt alone does not invalidate other
responses' routing decisions. Cancelling a shared capacity witness does require
rediscovery because other blocked responses may depend on that same source.

Exact lifetime retirement publications and a fixed-prefix Attach fence bound
historical route debt. Storage follows peak outstanding attachment-publication
custody plus bounded response rows, not the instantaneous eligible-route count.
Custody includes a final destructor before its terminal wake is published and
temporary publication/registration upgrades; one original pending Attach is
retained while its prefix drains. The existing weak close inventory still
requires attachment-wide work on creation/cleanup. Index capacity and native
transport storage are separate from cached payload-byte limits.

The initiator chooses the wire `path_id`; the receiver treats it as opaque.
Each underlay has a session-wide allocation namespace. QUIC establishment owns
one rotating wire-label reservation through resolution, address racing and
authentication, transferring it to the ready physical connection. Retirement
closes that exact connection before releasing its label. A replacement can
authenticate under another label while the peer still retains its predecessor;
both continue to count against ordinary server admission limits. The stable
configured member, wire label and local physical instance remain separate.
Client health publishes the actual label with its physical owner; stream proofs,
status validation and management consume that publication or the exact carrier.
Peer-status inventories contain authenticated carriers, not unconnected
configuration rows with fabricated wire labels.
Node composition retains the accepting listener's endpoint-local configuration
ordinal through carrier registration. Startup hints and the full local
`PathPolicy` come from that listener, never from a peer-ID lookup. Local
`backup` is additionally advertised as directional `PathUsage`; the remaining
policy fields stay off wire and apply only to the local sender.

A stream attachment identifies membership and output reachability for one
exact carrier instance. It does not own the target connection or assign a
persistent data role. On the server, one session registry owns the target
stream binding; TCP and QUIC carrier actors attach to that binding through
typed ports and never create duplicate target relays.

A product `STREAM_FIN` declares a final Data Sequence offset and remains
pending until the contiguous receive frontier reaches it. An offset behind any
received data is invalid, and later data cannot extend beyond an accepted final
offset. FIN does not remove the TCP or QUIC attachment, and post-FIN repair
below that offset remains valid.
`STREAM_DETACH` removes one attachment; `STREAM_RESET` terminates the logical
stream. Native TCP EOF terminates its physical carrier.

Each logical QUIC carrier stream is a full-duplex HTTP/3 `POST /` request.
The optional endpoint-wide transport secret changes only QUIC Initial key
derivation; TLS and HTTP/3 remain inside the authenticated QUIC connection.
The same file selects PSK-gated Noise instead of TLS for TCP carriers. Without
that file, the established TLS/QUIC profile is unchanged. MPP client
credentials remain a separate Product admission layer in either profile.
The gate requires HTTPS, authority equal to the negotiated TLS SNI, exactly
`/` without a query, and the canonical encrypted selector supplied by Product
credential authority before request DATA enters the bounded accepted queue or
MPP parser. QUIC path groups therefore require a DNS TLS identity, although
their carrier endpoints may be literal IP addresses. The first accepted
selector is connection-latched; later requests must match it while full
`SESSION_AUTH` and `PATH_JOIN` remain mandatory. This narrows parser exposure
but does not make H3 a cover protocol or prevent source-aware transport
fingerprinting.

Request and response DATA directions retain independent send and receive
ownership. HTTP/3 end-of-stream on one direction neither completes the MPP
stream nor substitutes for product `STREAM_FIN` or `STREAM_DETACH`; the actor
retains the writable response/request direction for final Data ACK and
teardown frames. Terminal product frames are processed before a following
clean DATA-stream EOF, while EOF inside a length-prefixed MPP record remains a
visible truncation error.

The reliable-stream actor, not a carrier, owns break-before-make retention.
At zero live attachments it preserves the existing sequence/ACK/FIN state,
stops source reads, and rotates one reconnect attempt at a time until the
absolute configured deadline. TCP heartbeat and native QUIC keep-alive/idle
timers only determine carrier liveness and never reset that logical deadline.
The client owns their bounded idle-renewal schedule; ordinary authenticated
traffic defers the current lease without changing an outstanding failure
deadline.

Shared locks protect one coherent aggregate. Scheduling does not hold them
while doing I/O. Hot frame and ACK paths use local actor state or immutable
snapshots rather than a session-wide lock for each packet.

The requester selects a return tier before opening a stream. The plan keeps
its wire ordinals even if the order of local attempts changes. Within the
same usage and cost preference, an eligible joined carrier can submit a
request before a configured member still waiting for its handshake. The
requester checks identity and health again at reservation. A busy writer
can still delay local submission. Only the peer can grant admission.

Each physical writer owns its service and FIFO observations. Advancing
the written cursor alone during a busy period avoids waking all competing
streams. A new receipt, delivery estimate or owner publishes a coherent
version before notification. Readers take the locked snapshot when an
update overlaps an optimistic read. Prepared work waits for changes to
the selected output, its service, or the underlying resource.

TCP carriers use independent socket halves. For TLS the reader can generate
a protocol reply while the application is also sending. One writer owns
the ordered records and the exact offset across a partial control flush.
QUIC connections sharing a UDP socket retain independent write waiters.

SOCKS5 UDP processes bounded batches of ready packets. After HTTP/3
datagrams have been negotiated, eligible datagrams can be handed to the
transport immediately. Both TUN modes use separate read and write tasks
on one device. The L3 flow table refreshes an unchanged active binding
without adding another expiry entry.

The single authenticated TCP connection multiplexes path-control,
reliable-stream, and datagram frames. QUIC applies the selector gate, then
retains the first fully authenticated request stream as a connection-control
stream and uses later selector-matched requests for product flows. All
reliable bytes use H3 DATA; only
`DGRAM_DATA` uses RFC 9297 native QUIC DATAGRAM, associated by Quarter Stream
ID with its request stream. Reliable `OPEN_DGRAM_FLOW`, `DGRAM_CLOSE`, and
`DGRAM_FEEDBACK` preserve association lifecycle and feedback without putting
unrelated UDP payloads behind one reliable control stream. Peer status uses
the existing reliable DATA channels symmetrically; it does not create a
diagnostic transport or convert remote observations into local path evidence.

The H3 request queue, QUIC concurrent bidirectional-stream credit, native
datagram routes, active inner flow IDs, pending pre-route packets, reassembly
count, and all retained native bytes are configured bounds. Each native
connection owns incomplete fragment buffers and their receipt-age and
per-registration deadline order. Receiver actors transfer fragments into that
pool and take completed payloads out; exact registration retirement removes
only that owner's remaining partials. Pressure can release the oldest partial
without waiting for an idle receiver to run. Complete single-fragment traffic
does not need partial-message credit, while actual packet owners retain their
byte charges through queueing and assembly. This prevents one receiver's lost
fragments from indefinitely monopolizing the shared partial-message limit.

The server H3 driver resolves requests in one task and applies bounded-channel backpressure;
it does not spawn one pre-admission task per request. At runtime, the
connection authentication permit is acquired before its connection task is
spawned. For valid settings each authenticated carrier connection has a
native bidirectional request limit of
`min(max_quic_concurrent_bidi_streams, 2 * max_streams + 1)`. The second
term allows a parent and a repair request per logical stream plus the
carrier control request. These are native request slots. Multiple
carriers do not multiply the logical stream limit. Listener and
connection loops reap completed child tasks before accepting more work so
completed-task outputs cannot accumulate under sustained churn.

The response output carrying the contiguous Data Sequence frontier is governed
by the shared MPP receive window and native carrier credit. An additional
output without durable, unambiguous Data ACK coverage receives at most one
bounded startup flight. Exact Data ACK coverage of original transmissions must
reach the startup sample floor before that additional output uses the mature
connection-window model. Native TCP ACK or QUIC packet-ACK evidence can
describe carrier service, but cannot by itself establish MPP progress.

The long-lived path actor publishes loss for its exact physical instance.
Relay cleanup can observe the same loss later, but the duplicate remains
retired even if a separate reachability probe recovers logical path health. A
newer authenticated carrier installation supersedes older reports, so delayed
status or teardown cannot poison its health projection. A TCP datagram
association owns attempt timeout, retry, and attachment release; it does not
create, close, or independently report loss for a second physical TCP carrier.

## Platform boundary

Protocol, models, scheduling, stream ownership, and relay behavior are
platform-neutral. Target-specific code is limited to host adapters:

- Linux and Android use the stable `TCP_INFO` UAPI prefix, macOS uses
  `TCP_CONNECTION_INFO`, and supported Windows versions use `SIO_TCP_INFO`.
  These adapters live under `src/transport/tcp_telemetry/` and normalize native
  units without inventing unavailable counters.
- Every native field is independently optional. Unsupported APIs, truncated
  records, and restricted hosts continue with MPP Data ACKs, configured hints,
  and carrier-neutral observations.
- Retransmission counters retain their native unit: segments on Linux/Android
  and bytes on Windows/macOS. Diagnostics may compare advancement on one exact
  socket instance, but the value is never a cross-platform rate or MPP Data ACK.
- Native TCP drain shortcuts require exact flight and unsent-queue counters
  from the same snapshot. Partial Windows/macOS window shape still informs
  service capacity, while reinjection uses exact MPP product flight.
- Quinn's native UDP adapter remains the normal QUIC socket owner. A Windows
  host that reports unsupported optional Winsock facilities may use a basic
  datagram adapter without ECN, GSO, or GRO. This changes host I/O capability,
  not QUIC recovery/congestion ownership or any MPP scheduling rule.
- TUN acquisition and carrier-network selection are injected host
  capabilities. Android hosts must establish the VPN descriptor and protect or
  bind carrier sockets outside the catch-all route.
- `src/platform/` owns packet-device construction and managed-VPN generation
  adapters, including target selection and Linux host preparation/publication.
  Generic node and TUN runtime code consumes only the resulting platform
  providers and opaque packet device.

No scheduler eligibility rule may require native telemetry, inspect an
interface name, or branch on the operating system. Windows client with Linux
server is a primary design target; Linux, macOS, Windows, and the Android
library target must compile without changing the protocol model.

TCP and QUIC evidence remain typed by provenance. Request TCP capacity receipts
and optional exact-socket telemetry do not create typed Section 10.2 authority;
qualified observations may temporarily feed the legacy rank scalar without
granting admission, pacing, Product, or native-controller authority. QUIC alone has the named
`QuinnBbr3NativeOperationalV1` adapter, whose exact local controller state may
replace its immutable startup rate for advisory ranking. Product delivery and
peer metric hints remain separately scoped diagnostics and cannot mint either
native rate or Product authority.
