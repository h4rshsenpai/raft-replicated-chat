---
title: Distributed chat architecture
description: Minimal C++ design for ordered durable chat across three servers
---

## 1. Scope and decisions

Follow the [scope report](scope_report.pdf) with three server processes,
terminal clients, and no external database or consensus library.
The implementation language is C++.

* Use C++20, CMake, gRPC, and Protocol Buffers.
* Configure the same three server IDs, addresses, and small fixed room list
  on every server. Create rooms at startup, not through a dynamic room API.
* Run one independent Raft replicated log per room. Its elected leader is
  the room owner and sequencer. Every server is a replica of every room.
* Require durable acceptance by two of three replicas before commitment.
* Connect clients directly to the room owner. Other servers return a leader
  hint; clients try the configured addresses if that hint is unavailable.
* Keep complete room history and retry identifiers. Do not implement
  snapshots, log compaction, or automatic ownership balancing.
* Add batching after the unbatched implementation passes failure tests.

Step 4 starts `general` and `spam` by default. Repeated `--room name` flags
replace that list; every server must receive the same list. Names contain
1-64 ASCII letters, digits, hyphens, or underscores and must be distinct.
Each name maps to `<name>.wal` in the server's data directory, preserving the
existing `general.wal` path. Unconfigured WALs are not removed.

Raft is the ownership and replication algorithm, not another service to deploy.
Implement its required rules in the project. Arbitrary owner selection followed
by taking the largest sequence number is not safe: that number might belong to
an uncommitted entry, and two owners might otherwise commit conflicting messages.

## 2. System layout

```text
 Terminal clients
       |
       | gRPC bidirectional Chat stream to each room's owner
       v
 +----------------+  RequestVote / AppendEntries  +----------------+
 | Server A       | <----------------------------> | Server B       |
 | room workers   |                                | room workers   |
 | local WALs     | <-----------+      +----------> | local WALs     |
 +----------------+             |      |            +----------------+
                                v      v
                           +----------------+
                           | Server C       |
                           | room workers   |
                           | local WALs     |
                           +----------------+
```

Ownership is per room, not per cluster. For example, A can own `general`,
B can own `spam`, and C can be a follower for both. Correctness does not depend
on distributing ownership evenly.

Each process contains:

* A gRPC service that validates requests and dispatches room events
* One room worker per configured room, owning all mutable room state
* A storage component for each room's append-only write-ahead log (WAL)
* Peer RPC clients and a bounded executor for outbound calls
* Client stream sessions with bounded outbound queues

Use the synchronous gRPC API initially. A stream has one reader and one writer;
room workers enqueue output rather than writing to a slow client themselves.
Workers process mailbox events and timer deadlines serially. Peer RPCs run
outside the worker and post their results back with the originating term and
request context. Ignore stale results.

Disk writes may block that room's worker in the first version. This is acceptable
for a small fixed room list and avoids a second asynchronous storage state machine.
Never hold a room worker waiting for a peer RPC or a client stream write.

## 3. Guarantees and limits

* Every room has a total order of committed messages, numbered from 1 without
  gaps. Different rooms have independent sequences.
* An ACK identifies one committed message. Losing any one server cannot remove
  that message, provided its surviving disks remain intact.
* The log stores at most one message for a given `(client_id, message_id)` within
  a room. Retries use exactly the same ID and payload.
* Network delivery is at least once. The client suppresses duplicates by room
  sequence so each message appears once in its conversation view.
* Reconnecting clients receive the committed suffix after their saved cursor.
* One failed server is tolerated. Without a communicating majority, new
  messages are not acknowledged. Progress requires an eventual stable network.

Assume crash-stop/crash-recovery failures, not malicious servers. `fsync` and
the filesystem must honor durability. Use Linux for final durability and
failure testing; a server must retain its data directory across restarts.
Do not run two processes with the same server identity and data directory.

The basic client retains its pending sends and cursors while disconnected.
Survival of a client process or machine crash is outside the first version;
that would additionally require a durable client outbox and cursor store.
No authentication, GUI, presence, attachments, dynamic membership, or automatic
failback is included.

## 4. Message and room state

A chat message contains:

```text
room_id, client_id, message_id, room_seq, payload
```

The client generates a random UUID for each new `message_id` and a stable
`client_id` for its running session. Neither changes when retrying.
The server assigns `room_seq`; clients cannot choose it.

Each replicated entry contains:

```text
log_index, term, kind = MESSAGE | NOOP, message_fields_if_MESSAGE
```

Keep `log_index` separate from `room_seq`. Raft needs internal NOOP entries
that are never displayed and never consume a visible sequence number.
MESSAGE entries have consecutive visible sequence numbers in log order.

Each room worker maintains:

* Durable `current_term`, `voted_for`, and the logical replicated log
* Volatile role, leader hint, election deadline, `commit_index`, and `last_applied`
* Leader replication progress: `next_index` and `match_index` per follower
* The committed sequence-to-message index for replay
* Committed ID-to-original-message mappings and pending ID-to-entry mappings
* Connected subscribers and their next outbound sequences

Rebuild indices from the WAL rather than storing separate mutable index files.
A recovering node starts as a follower and does not infer commitment merely
from the largest entry on its own disk.

## 5. Durable storage

Give each server a separate data directory. Under it, keep one WAL per room,
using a validated room ID or a safe encoded filename. WAL record kinds are:

* `HARD_STATE(term, voted_for)`
* `APPEND(entries)`
* `TRUNCATE_FROM(log_index)`

Encode records as a length, serialized payload, and checksum. Enforce a maximum
record size. `TRUNCATE_FROM` changes the logical replicated suffix during replay;
it does not physically rewrite the WAL. Never truncate committed entries.
Full-history WAL growth is an accepted project limit.

The Step 1 implementation uses an eight-byte `DCHATW01` version header.
Each record contains a little-endian 32-bit payload length, CRC32 of that
length, the serialized `WalRecord` protobuf payload, and CRC32 of the payload.
The payload limit is 1 MiB. Checking the length separately prevents a corrupted
length from being mistaken for an incomplete final record.

The WAL's parent directory must already exist. Opening takes an exclusive file
lock, repairs partial tails, and syncs recovered content before exposing it.
Truncation receives the room worker's current commit index and rejects any
attempt to remove that committed prefix. After restart, the room worker must
establish commitment through Raft before using that boundary or serving history.

Durability rules:

1. Persist a changed term/vote before granting a vote or sending election RPCs.
2. Persist local entries before counting the leader as a durable replica.
3. Persist follower suffix repairs and appended entries before returning
   successful AppendEntries responses.
4. For a suffix replacement, append the truncation and replacement records in
   order and `fsync` before success. A crash partway through may leave only an
   uncommitted suffix removed; the leader repairs it on the next attempt.
5. Handle partial writes. Flush userspace buffers, then call `fsync`; flush alone
   is insufficient. Sync the parent directory when initially creating WAL files.
6. On write or sync failure, report the error and take the replica out of
   participation. Never count that write or continue acknowledging messages.

On startup, scan records and reconstruct the logical log and hard state.
Discard an incomplete final record left by a partial write and report the repair.
A checksum mismatch or malformed complete record is a storage error, not an
excuse to silently discard acknowledged history.

`commit_index` need not be persisted in the first version. A restarted follower
learns it from a valid leader; a new leader establishes it using the activation
step below. Until then, locally stored entries are not exposed as history.

## 6. Ownership, election, and replication

Use standard Raft safety rules with fixed membership of three:

1. Followers reset their randomized election timers on valid current-term
   AppendEntries or a granted vote, not arbitrary peer traffic.
2. On timeout, a candidate increments and persists its term, votes for itself,
   and requests votes. Each replica durably votes at most once per term.
3. Grant a vote only if the candidate's log is at least as up to date, comparing
   last log term first and last log index second. Two votes elect a leader.
4. Every request and response carries a term. Observing a higher term causes
   immediate step-down and durable hard-state update before responding.
5. AppendEntries includes `prev_log_index`, `prev_log_term`, entries, and
   `leader_commit`. Reject an unmatched predecessor. Repair conflicting
   uncommitted suffixes, but retain matching entries and committed history.
6. A follower advances commitment only through the prefix proven consistent by
   that RPC: at most `min(leader_commit, last_index_matched_by_this_request)`.
   An empty heartbeat must not commit an unrelated local suffix.
7. A leader advances `commit_index` to an index replicated durably on a majority
   only when the entry at that index belongs to its current term. Earlier
   entries become committed with that prefix.

Count the leader plus either follower for the normal two-copy quorum; replicate
to both followers in parallel and catch the slower one up independently.
Track progress only from successful responses for the relevant term and request.
Use bounded RPC deadlines and at most one in-flight append per follower per room
initially, keeping response ordering straightforward.

### New owner activation

Before accepting sends or serving replay, a newly elected leader appends a
current-term NOOP, replicates it to a majority, and commits/applies through it.
This establishes a safe prefix, including any inherited entries that can now
commit. Rebuild retry mappings and the final visible sequence while applying it.
Only then mark the room ready.

The next MESSAGE takes the sequence after the last MESSAGE in the logical log.
Queued entries also reserve consecutive sequences. A new leader cannot reuse
a committed sequence; an overwritten uncommitted sequence was never visible.
If an inherited unacknowledged message commits during activation, its retry
receives the original sequence instead of creating another message.

An ACKed entry survives elections because every later election majority
intersects its replication majority, and the vote freshness rule prevents a
candidate missing the committed prefix from winning. Majority intersection
alone, without that voting rule, would not be sufficient.

An old owner in a minority may temporarily believe it is leader, but cannot
commit new entries without a majority. Higher-term replicas reject it.
Clients time out and discover the new owner; correctness does not depend on
clock synchronization or a lease.

The Step 2 runtime also steps down after one election-maximum interval without
a current-term response from either peer. This check reduces stale readiness
and leader hints; it is not a lease and does not replace quorum commitment.
One peer RPC is tracked at a time per room/peer. Catch-up sends at most 32
entries within the 1 MiB request limit; individual new proposals still use
individual durable writes until the batching milestone.
Peer channels use 100 ms initial reconnect backoff capped at one second.
Shutdown stops the room worker and outbound RPCs before draining the gRPC server,
so a server leaving gracefully does not continue running elections.

Initial timing values: heartbeats every 100 ms, randomized elections at
600-1000 ms, peer RPC deadlines around 200 ms, and client retries after about
2 seconds with bounded backoff and jitter. Treat these as tunable starting
values, not latency or recovery guarantees.

## 7. Sending, retries, and delivery

For each Send request, the ready owner processes:

1. Validate the room, identifiers, and payload size.
2. Look up `(client_id, message_id)` in the committed and pending mappings.
   A committed duplicate returns its original ACK. A pending duplicate attaches
   to the existing result. A different payload under the same ID returns an
   explicit conflict error.
3. For a new ID, reserve the next visible sequence and append a MESSAGE entry.
4. Persist the local append and replicate it to followers.
5. Advance commitment using the Raft rules and apply entries in log order.
6. For each newly applied MESSAGE, update the retry/replay indices, enqueue
   an ACK to the sender, and enqueue Message events to room subscribers.
7. Propagate the new commit index through subsequent appends or heartbeats.

The sender displays its message from the same Message event as everyone else,
not from an optimistic local echo. ACK confirms send completion; it does not
create a second conversation item. Do not require a fixed arrival order between
ACK and Message events.

A send deadline or lost stream means the outcome is unknown, not that the
message failed to commit. Keep the pending request and retry its original ID
and payload against the discovered owner. Do not cancel or remove a replicated
entry merely because its client disconnected.

The Step 3 runtime keeps the application indices on the room worker. A retry
from another stream with the same client ID uses the same committed/pending
mapping. It rebuilds the uncommitted ID index after suffix repair, including
repairs that leave the log length unchanged. Committed replay indices hold log
indices rather than pointers into a reallocating vector.

Batching groups queued MESSAGE entries into one local append/sync and one
AppendEntries payload per follower, subject to existing in-flight RPCs.
The defaults are a maximum of 32 messages or a 5 ms wait from the first queued
message, whichever occurs first. A 512 KiB byte budget reserves each serialized
message plus 64 bytes for maximum-width entry metadata and protobuf framing.
Flush before adding a message that would exceed this conservative budget.
Followers persist each received batch before replying.
ACK each message only after its entry is committed. A batch size of 1 with
zero wait provides the unbatched comparison.

The room worker stages unpersisted proposals without blocking its timer or peer
mailbox. Pending retries also search this bounded staging list, including retries
from overlapping sessions. Reserved log indices become real only when the whole
validated batch is appended and synced. Ownership loss discards staging and
closes old sessions; no queued proposal is acknowledged on the strength of a
reserved index. Logged proposals remain subject to normal Raft suffix repair.
Count/byte limits are hard bounds; the wait is a scheduling deadline, not a
real-time guarantee during blocking disk operations. The server flags are
`--batch-size` (1-32) and `--batch-wait-ms` (0-100).

## 8. Reconnection and replay

Use one stream per joined room in the first client. The initial Open request
contains `room_id`, `client_id`, and `after_seq`.

The owner serializes subscription registration with message application:

1. Validate `0 <= after_seq <= last_committed_room_seq`.
2. Register the session with `next_to_send = after_seq + 1`.
3. Feed committed messages into its outbound queue from that sequence upward.
4. Continue from the same cursor as new messages commit. Use bounded chunks
   for long history; do not make separate unsynchronized replay/live paths.

The client ignores a Message with `seq <= last_received_seq`. It displays and
advances the cursor only for `seq == last_received_seq + 1`. A larger sequence
is a gap: reconnect and replay from the unchanged cursor.
An impossible future cursor produces an explicit error, never a silent reset.

If a slow client fills its outbound queue, terminate that stream with a clear
retryable status. The client reconnects from its last processed sequence;
do not block replication or silently drop a Message.

When a stream fails, the client tries the known owner and then the configured
servers, follows leader hints, reopens with its cursor, and resends pending IDs.
Redirect hints are advisory and may be stale. Use deadlines and backoff.
Only a ready leader serves replay; followers redirect rather than serving a
potentially stale local log.

Step 3 bounds each session to 128 queued output events, 64 pending sends, and
each room to 64 subscribers. The worker pumps replay in chunks of up to 32
messages, and the writer wakes it after draining output. An initial replay
pauses at queue capacity; falling behind ongoing live traffic or exhausting
output with responses cancels the slow session. The cause is logged explicitly;
gRPC may report cancellation on the wire. Either case is retryable from the
client's processed cursor.

The terminal client keeps at most 64 pending sends and ignores already processed
sequences. A sequence gap causes reconnection without advancing its cursor.
Its stream has no deadline; HTTP/2 keepalive (5-second pings, 3-second timeout)
ends a blocked synchronous read when the server stops responding, and
reconnection retains both pending IDs and the cursor. An ACK removes a pending send
but does not display it. Normal exit waits for both ACKs and corresponding
Message delivery.

## 9. RPC surface

Keep one protocol file with two services. These are contract sketches, not
generated code.

```protobuf
service ChatService {
  rpc GetRoomInfo(RoomRequest) returns (RoomInfo);
  rpc Chat(stream ClientEvent) returns (stream ServerEvent);
}

service ReplicationService {
  rpc RequestVote(VoteRequest) returns (VoteResponse);
  rpc AppendEntries(AppendRequest) returns (AppendResponse);
}
```

`ClientEvent` is a `oneof` of Open and Send. `ServerEvent` is a `oneof` of
Ready, Ack, Message, Redirect, and Error.

* Ready confirms the accepted room subscription.
* Ack contains the original `message_id` and committed `room_seq`.
* Message contains the complete committed chat message.
* Redirect contains a leader ID/address if known and the observed term.
* Error contains a machine-readable code and a readable explanation.

RoomInfo reports room, known leader, term, and readiness, without claiming that
a follower's hint is authoritative. Both peer requests identify the room and
sender. Append responses include the term, success, and acknowledged match index.
Vote requests include candidate ID and last log index/term.

RoomInfo also reports the responding replica's `commit_index`, `last_log_index`,
and `last_committed_room_seq` for recovery diagnostics and tests. Only an
activated local leader sets `ready=true`. These fields are not a substitute
for a client ACK or a linearizable read.

Start with explicit limits: 16 KiB message payloads and 1 MiB replication
requests, including encoding overhead. Reject oversized messages before
assigning a sequence. Put cluster addresses, room names, data directory,
timeouts, and batch limits in a small configuration file or command-line flags.

## 10. Recovery example

Suppose A owns `general` and message 12 has been durably stored on A and B.
A ACKs it, then crashes before C receives it.

1. B and C time out and conduct an election.
2. C cannot win with a stale log: B rejects its vote request.
3. B eventually wins, appends its new-term NOOP, and repairs C's missing suffix.
4. B and C persist that prefix and NOOP. B commits/applies it and becomes ready.
5. Clients reconnect with sequence 11 or 12 and retry any unacknowledged IDs.
6. Replay supplies message 12 where needed. A retry of message 12 gets ACK 12.
   The next new message receives 13.
7. A restarts using its existing disk, learns the newer term, and catches up
   as a follower. Do not automatically transfer ownership back.

If A had appended another message only locally, that uncommitted suffix may
be overwritten. If a surviving leader inherits it, it may instead commit.
Both outcomes are valid because the client has not received a commitment
promise; retrying the same ID resolves the uncertainty.

## 11. Implementation boundaries and order

Keep the initial structure small:

```text
proto\chat.proto           Client and peer contracts
src\server_main.cpp       Configuration, startup, shutdown
src\room.h / room.cpp     Room worker, ordering, retry index, subscribers
src\raft.h / raft.cpp     Elections, log matching, quorum commitment
src\wal.h / wal.cpp       Framed durable records and replay
src\file_io.h             Shared file-descriptor ownership and durable sync
src\rpc.h / rpc.cpp       gRPC adapters and peer calls
src\channel.h             Shared channels and default server addresses
src\chat_limits.h         Shared message and identifier limits
src\chat_history.*        Committed replay and committed/pending retry indices
src\chat_session.*        Bounded output queues and RPC cancellation lifetime
src\client.h / client.cpp Resumable client networking, outbox, and cursor
src\client_main.cpp       Terminal interaction, retry, reconnect cursors
tools\                    Log verifier and scenario/measurement drivers
tests\                    Storage, protocol, and failure tests
```

Only the room worker mutates consensus/application state. The Raft component
decides protocol transitions; the WAL owns durable encoding; RPC adapters do
not implement a second ordering or election path.

The server owns a fixed map of room names to room instances. RPC adapters
dispatch RoomInfo, votes, appends, and the initial Chat Open by room name.
A Chat stream stays attached to that room for its lifetime. Unknown rooms
return NOT_FOUND, with an UNKNOWN_ROOM event for Chat; no request falls back
to `general`. The map does not change while RPCs are running.
Each instance owns its worker, two peer senders, WAL, Raft state, and chat state.
An instance's fatal storage/consistency error stops the server as before.
Shutdown stops every room and cancels its streams before draining gRPC, keeping
the room map alive until every handler has returned.

Develop in these increments:

1. Define protobuf contracts and WAL framing. Test append, restart, partial
   tails, hard state, and logical suffix replacement.
2. Implement three-node elections and log replication for one room, including
   durable votes, leader activation, log matching, and higher-term fencing.
3. Add client sends, committed delivery, deduplication, and replay for that room.
4. Run independent instances for the remaining configured rooms. Test owner
   failure, restart/catch-up, stale owners, and loss of majority.
5. Add bounded batching, the failure demo, log verification, and measurements.

Increments 1 through 5 are implemented. The runtime serves each configured room;
GetRoomInfo, both peer RPCs, and the client Chat stream are active.
The terminal client supports committed sending, stable-ID retries, discovery,
reconnection, and cursor-based replay.
Deterministic tests exercise storage, Raft, application indices and client
retry/gap behavior. The baseline process scenario verifies a preloaded durable
prefix through elections and restart. The conversation scenario also exercises
real sends, ACK loss, concurrent delivery, failover, no-majority recovery,
the terminal executable, and full restart against a send/ACK oracle.
The multi-room process scenario verifies default/custom configuration, separate
sequences and retry mappings, concurrent delivery, automatic clients during
owner failure, restart/catch-up, loss of majority, full restart, and replay.
It compares each room's committed WAL prefix on all three servers with that
room's send/ACK oracle. A deterministic test isolates and replaces a stale
owner in one room while another room retains its owner, term, and log.
All three process scenarios run in batched and unbatched modes. The standalone
`distchat_demo` runs a bounded pipelined workload, retry/disconnection/crash
demonstrations, captures recovery transitions, and compares all three stopped
WALs against an independent send/ACK oracle. `distchat_verify` checks a supplied
committed boundary read-only; it does not infer a boundary from persisted data.
The measured local results and environment are in [measurements.md](measurements.md).

Each increment must preserve its safety checks. Do not substitute a temporary
unsafe election scheme and then build retry/recovery behavior around it.
Use CTest with focused C++ test binaries and a process-level scenario driver.
Tests should control time and RPC outcomes for the Raft state machine, while
process tests exercise actual gRPC and disks.

## 12. Verification and measurements

Required acceptance scenarios:

* Concurrent senders: every client observes the same contiguous sequence and
  payload order in each room; ordering between different rooms is irrelevant.
* Dropped ACK: suppress the first ACK for a chosen ID, then retry it.
  Exactly one committed log message and one displayed item result.
* Client disconnect: retain the cursor, send more messages, reconnect, and
  verify the exact missing suffix. Include concurrent sends during replay.
* Owner crash: stop its process during traffic, reconnect, and verify that
  every observed ACK remains in the final committed history.
* Replication crash windows: stop the owner before replication, after a follower
  sync but before ACK, and after ACK but before commit notification.
* Stale owner: isolate an owner, elect a replacement in the majority, then
  restore connectivity. No conflicting entry can commit.
* No majority: isolate or stop two servers. A send may time out, but no new
  message may be acknowledged; recover and retry the same IDs afterward.
* Restart: retain server data folders and verify catch-up. Also test a full
  cluster restart without allocating duplicate committed sequence numbers.
* Storage failure: inject write/sync failure and verify that replica neither
  reports successful persistence nor grants an unpersisted vote.
* Batching: run the same correctness scenarios with batching disabled/enabled.

The verifier replays WAL operations, ignoring local hard state and physical
record layout when comparing replicated entries. Compare the agreed committed
prefix, not raw files: followers may lag and uncommitted suffixes may differ.
Do not label every persisted entry as committed. For process tests, retain
observed ACKs as an independent oracle.

For a final comparison, stop new sends, let a ready leader bring reachable
replicas through its reported commit index, and collect their applied indices.
Compare message tuples and terms/indices through that common boundary.
Report unavailable replicas and divergent suffixes separately. A difference
inside an agreed committed prefix, a sequence gap, or duplicate committed ID
fails verification. After a recovered replica catches up, include it too.

Report p50, p95, and p99 for a few thousand messages after a warm-up:

* ACK latency: client send to receipt of the matching commit ACK
* Delivery latency: client send to the sender's matching Message event
* Resume latency: optional diagnostic, not a required extra feature

Use one client's monotonic clock for each send-to-receive measurement.
For cross-node recipient latency, use a driver-mediated measurement or
document synchronized-clock accuracy; do not subtract unrelated monotonic
clocks. Report successful-send percentiles alongside timeouts, retries,
failures, workload, payload size, batch settings, and throughput.

The local demo uses one gRPC sender and a bounded window, then drains both ACKs
and deliveries for that window. It records send/ACK/Message observations on its
own monotonic clock and uses nearest-rank percentiles. Warm-up and failure demos
are excluded from steady-state latency/throughput. Any failed measured send
aborts the run without a success summary; partial output is retained for diagnosis.

For recovery, keep a probe sender active across the crash and record:

```text
t0  driver stops the owner
t1  future winning candidate starts the election that succeeds
t2  that candidate becomes leader
t3  new leader commits/applies its activation NOOP and becomes ready
t4  driver receives the first post-failure ACK from the new leader
```

Total recovery is `t4 - t0`. Attribute detection to `t1 - t0`, election to
`t2 - t1`, catch-up/activation to `t3 - t2`, and client reconnect/send overhead
to `t4 - t3`. This is a timeline breakdown; log failed election attempts too.
Use the same driver clock for total recovery. Across nodes, correlate structured
events with synchronized wall clocks and state their uncertainty, or report
server-local phase durations rather than claiming exact cross-host intervals.

For the implemented local driver, Linux processes share the host monotonic clock.
Room transition lines record `monotonic_ns`, node, room, term, role and readiness
before ACK delivery is pumped. The t1/t2/t3 boundaries are post-transition
observations: t1 includes durable self-vote work and t2 includes the local
activation-NOOP append. Therefore the phase attribution includes storage work
and observation delay, not exact internal function-entry timing. All observed
post-crash transitions, including unsuccessful elections, are saved. The driver
records t0 immediately before killing its owned server and t4 when it reads the
first recovery ACK from the replacement. It preserves a stable recovery-probe
ID across the interrupted old-stream write and retry.
Cross-machine clocks are not correlated by this local-only tool; RCE timings
must be collected separately rather than reusing its shared-host assumption.

Run locally with separate ports and data folders first. Repeat on RCE nodes
with the same protocol and configuration format. The final deliverable is
working correctness demos and measured results, not a predetermined latency
target.
