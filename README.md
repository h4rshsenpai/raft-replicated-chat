---
title: Distributed Chat
description: Fault-tolerant chat with three servers and durable ordered room logs
---

Fault-tolerant distributed chat: three servers, per-room sequencers, replicated durable logs, 

deduplicated retries, session resumption, and failover without sequence reuse.

Course project for (CS3.401) Distributed Systems. WIP.

## Overview

Three chat servers keep replicated logs for each chat room. Each room has one owner server that 

assigns sequence numbers, which define the order of messages in that room. A message is acknowledged 

only after enough servers have saved it to disk. Clients attach unique IDs to messages so retries 

never create duplicates, and reconnecting clients can ask for everything after the last sequence 

number they received. If a server fails, another server takes over its rooms without reusing any 

committed sequence number.

## Goals

- Per-room total ordering of messages
- Acknowledge messages only after majority durable replication
- Batch log writes for higher through-put
- Deduplicate client retries for message indempotency 
- Let reconnecting clients resume from their last received sequence number
- Recover room ownership after a server failure
- Demonstrate retries, disconnection, and failover, and report delivery latency and recovery time

- (undecided) Load-balance room ownership on failback

## Status

Step 1 is implemented: CMake build, generated gRPC/Protobuf contracts, and
durable per-room WAL storage with automated tests.

Step 2 is implemented: three server processes elect an owner for `general`,
durably replicate the room log, activate the owner with a current-term NOOP,
and recover after an owner failure or a full cluster restart.

Step 3 is implemented: terminal clients send over bidirectional chat streams,
receive ACKs only after durable majority commitment, deduplicate retries, and
resume ordered delivery from their last processed sequence after reconnecting.

Step 4 is implemented: `general` and `spam` are active by default, with an
optional fixed room list at startup. Each room has independent elections,
sequence numbers, retry tracking, subscribers, and a durable log on every server.

Step 5 is implemented: bounded durable batching, a repeatable local failure
demo and measurement driver, and read-only committed-prefix verification.
See the [local measurement report](docs/measurements.md) for measured latency,
throughput, recovery phases, and limitations. Remote RCE measurements have
not been run.

## Design

See the [development architecture](docs/architecture.md) for the C++ design,
replication and failover rules, client behavior, implementation order, and
verification criteria. It follows the [scope report](docs/scope_report.pdf).

## Setup and usage

Build inside Linux or Ubuntu on WSL2. Native Windows builds are not supported;
storage uses POSIX file operations and `fsync`.

### Dependencies

Install these packages inside Ubuntu:

```bash
sudo apt update
sudo apt install build-essential cmake ninja-build pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc
```

### Build and test

Open an Ubuntu/WSL terminal in the repository root, then run:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
```

The build generates protobuf and gRPC C++ files automatically. Do not edit or
commit generated files. Build output stays in the ignored `build` directory.
The nine storage tests cover restart/replay, durable term/vote rules, suffix replacement,
partial records, corruption, malformed operations, size limits, exclusive
ownership of a WAL, and failure during a write.

Twelve deterministic Raft tests cover elections, durable votes, activation,
majority/current-term commitment, proven heartbeat prefixes, conflicting logs,
stale owners, room isolation, batching, lost majority, malformed requests, and storage failure.
A baseline process-level test starts three real servers on temporary local ports,
stops the owner, restarts it, removes the majority, and restarts the full cluster.
It checks that the inherited message and agreed committed log prefix survive.
The baseline process test preloads its message fixture rather than sending through a client.
Each convergence phase allows 30 seconds for process startup and gRPC connection
establishment. This is a test deadline, not a measured recovery time.

Four chat-state tests cover recovered pending IDs, committed replay, suffix
replacement, duplicate-log rejection, and output backpressure. Three client
tests cover lost ACKs, sequence-gap repair, and waiting for delivery when an ACK
arrives first.

A second process-level scenario exercises real chat streams and the terminal
executable. It checks retries on overlapping sessions, ID conflicts, invalid
cursors and payload limits, disconnect/replay with concurrent live traffic,
long replay, concurrent senders, automatic failover, loss of majority, full
restart, and shutdown with an active stream. It compares all committed message
IDs, payloads, and sequences against the sends and observed ACKs.

A third process scenario exercises three configured rooms, including a custom
room. It checks room-name validation, concurrent isolated delivery, room-scoped
retry IDs, automatic clients during owner failure, catch-up, loss of majority,
full restart, replay, and shutdown with active streams. Each room's committed
WAL prefix on all three servers is compared against its send/ACK history.
The three process scenarios run with batching enabled and disabled.
Three verifier cases cover divergent prefixes, unchecked suffixes, invalid room
histories, distinct files, and non-mutating reads. Two executable demo tests
exercise the byte cap with 16 KiB payloads, recovery timestamps, saved CSVs,
the standalone verifier, and rejection of an existing output directory.
The complete suite contains 39 tests.

### Run three servers

After building, run each command in a separate Ubuntu terminal at the repository root:

```bash
./build/distchat_server --id a
```

```bash
./build/distchat_server --id b
```

```bash
./build/distchat_server --id c
```

The default addresses are `127.0.0.1:50051`, `127.0.0.1:50052`, and
`127.0.0.1:50053`. Data is stored under `data/a`, `data/b`, and `data/c`.
Both `general` and `spam` start automatically. Each server keeps a separate
`general.wal` and `spam.wal` inside its data folder. Existing `general` history
is retained when upgrading from Step 3.
Different rooms can have different owners.

#### Reading the server console

Each line shows the wall-clock time, node, room, Raft term (`T<n>`), the node's
role in that room, and what happened:

```text
18:15:32.450 a  general  T0    FOLLOWER  loaded WAL: empty (new room)
18:15:33.329 a  general  T1    CANDIDATE no leader heard within the election timeout -> election started, asking b, c for votes
18:15:33.332 a  general  T1    CANDIDATE peer b unreachable (Connection refused, gRPC 14); retrying every heartbeat
18:15:43.409 a  general  T14   CANDIDATE still no majority: 13 elections failed in 10.1 s
18:15:45.513 a  general  T17   LEADER    won election by majority (17 attempts) -> appended activation NOOP at log 1
18:15:45.515 a  general  T17   LEADER*   READY: activation NOOP at log 1 committed; history = 0 messages + 1 NOOP; next seq 1; accepting clients
18:15:50.441 a  general  T17   LEADER*   batch: 1 message -> log 2, seq 1 (125 B), replicating
18:15:50.443 a  general  T17   LEADER*   committed seq 1 from alice (msg a39ec7b8, log 2)
```

* `LEADER*` is a ready owner accepting clients; `LEADER` is a new owner whose
  activation NOOP has not committed yet. Followers print `following <id>`.
* `log` positions count every replicated entry; `seq` counts only chat messages.
  A NOOP is the marker a new leader commits to confirm everything before it. It
  uses a log position but never a message number and is never shown to clients,
  so an empty room can have NOOPs and `next seq 1`.
* Repeated failed elections and unreachable peers are summarized every 10 seconds
  instead of printed on every attempt. Leaders keep retrying a down peer each
  heartbeat so it catches up on restart.
* Colour is used only when the console is a terminal.

`--event-log file` additionally appends machine-readable `key=value` events
(role transitions with monotonic nanosecond timestamps, batches, peer
reachability). The demo driver parses those; nothing parses the console.

Stop a server with Ctrl+C and restart the same command to rejoin with its saved
data. It starts as a follower; subsequent elections may change the owner.
Do not remove or reassign data folders, change the three member identities,
or run multiple clusters against the same folders.
For a crash/failover demonstration, use the automated scenario:

```bash
ctest --test-dir build -R '^cluster[.]' --output-on-failure
```

Without a majority, no new log entries can commit. An isolated owner stops
advertising readiness after about one second without a current-term peer reply.
Election and recovery timing depends on scheduling and network conditions.

Use `--data-dir directory` for a different server data folder. For custom
addresses, provide the same complete membership list to every server, for example:

```bash
./build/distchat_server --id a --peer a=127.0.0.1:51051 --peer b=127.0.0.1:51052 --peer c=127.0.0.1:51053
```

Start the other two commands with `--id b` and `--id c` and the same peer list.
`--listen host:port` optionally sets the local bind address separately from the
advertised peer address. This unauthenticated course-project server is for
local development or a trusted cluster network, not public internet exposure.

### Configure rooms

Repeat `--room name` on each server to replace the default room list, for example:

```bash
./build/distchat_server --id a --room general --room spam --room project_1
```

Run the matching commands for `--id b` and `--id c` with the same room list.
Room names are case-sensitive, distinct, and contain 1-64 ASCII letters, digits,
hyphens, or underscores. Rooms are configured at startup; clients cannot create
them. Keep the same membership and room list on all three servers.
An omitted room's WAL is left untouched, not deleted.
There is no automatic ownership balancing or transfer back to a restarted server.

### Storage foundation

The [WAL implementation](src/wal.h) opens a room log inside an existing directory.
Each successful mutation completes an `fsync` before returning. Opening a log
replays its history, reports and removes an incomplete final record, and rejects
complete corrupted records. An I/O error makes that WAL instance unusable.

Stored entries are not necessarily committed messages. The
[Raft implementation](src/raft.h) establishes quorum commitment and assigns
visible sequences through its internal proposal API. Only the room worker
mutates Raft and storage state; peer RPCs run separately with bounded queues
and 200 ms deadlines. A storage or consistency failure stops the server.
Peer channels use 100 ms initial reconnect backoff, capped at one second.
Owners keep retrying an unreachable peer every heartbeat so it catches up on
restart, but log only when it becomes unreachable, a reminder every 10 seconds,
and when it answers again.
Client delivery and retry deduplication run on that same room worker.

File-descriptor ownership and durable sync operations share a small
[POSIX helper](src/file_io.h). Worker failures use one cleanup path that stops
the room and rejects pending requests. Comments explain durability and thread
lifetime constraints; protocol validation remains at the storage and consensus
boundaries.

### Join the conversation

With the three servers running, open two more Ubuntu terminals and run:

```bash
./build/distchat_client --client-id alice
```

```bash
./build/distchat_client --client-id bob
```

The client joins `general` unless you select another configured room:

```bash
./build/distchat_client --room spam --client-id alice
```

Use another client terminal for each room you want to join. Messages, sequence
numbers, and retry IDs are scoped to that room; the same client ID can be used
in different rooms without mixing their conversations.

Type a line and press Enter to send. Committed messages appear as
`[sequence] client: payload`; ACK diagnostics identify the message ID and its
original sequence. The sender displays the same committed Message event as
other subscribers, not a local echo.

Client IDs default to random UUIDs when `--client-id` is omitted. Every new
message gets its own UUID. Both IDs remain unchanged during retries.
The client automatically discovers the ready owner and reconnects on failure.

* `/retry` resends pending messages using their original IDs and payloads.
* `/disconnect` cancels the current stream and reconnects with the saved cursor.
* `/quit` or end-of-input waits up to 30 seconds for ACKs and their delivery.
  The client exits unsuccessfully if an outcome remains unknown.
* Ctrl+C stops promptly. Unconfirmed sends may still commit; it does not undo them.

For custom server addresses, provide the whole cluster list:

```bash
./build/distchat_client --room general --server 127.0.0.1:51051 --server 127.0.0.1:51052 --server 127.0.0.1:51053
```

The client retries unacknowledged sends after about two seconds and uses bounded,
jittered reconnect backoff. Chat streams have no deadline: an idle client keeps
one stream open indefinitely and never reconnects while its owner stays healthy.
HTTP/2 keepalive pings every 5 seconds, with a 3-second timeout, detect a server
that vanished without closing the connection (power loss, network partition,
stopped process). The client then rediscovers the owner, retaining its cursor
and pending sends. Servers accept these pings from clients.

#### Reading the client console

Chat lines (`[sequence] client: payload`) go to stdout and nothing else does, so
`2>/dev/null` leaves a clean transcript. Status goes to stderr as
`time symbol text`, where `*` is information, `+` success, `!` a problem,
`~` waiting, and `x` a rejection:

```text
18:49:10.623 + connected to room owner 127.0.0.1:52653; receiving after #0; nothing pending
18:49:11.559 + #1 committed on a majority (ack id=8da56a4a-80cc-4ffd-9383-01fda2ddcee3 seq=1)
18:49:19.560 ! lost owner 127.0.0.1:52653: keepalive watchdog timeout (UNAVAILABLE)
18:49:20.196 + connected to room owner 127.0.0.1:52652 after 0.6 s; receiving after #1; nothing pending
18:49:46.570 ~ looking for room owner: 1 of 3 servers reachable, none is a ready owner (election in progress or no majority)
18:49:47.562 ~ queued "while-no-majority" (msg 6c2bf7c8); not connected yet, will send when an owner is found
18:49:57.156 ~ still looking after 11.6 s (6 attempts): 1 of 3 servers reachable, none is a ready owner (election in progress or no majority)
18:49:59.420 + connected to room owner 127.0.0.1:52652 after 13.9 s; receiving after #2; resending 1 pending message (same IDs)
```

* A lost connection names the real cause: the owner stepped down or redirected,
  the connection dropped, keepalive timed out, or a sequence gap forced a replay.
* While no owner is available the client prints one line, then a summary every
  10 seconds that says whether servers are down or reachable without a ready
  owner. The next `connected` line confirms the room works again and how long
  the outage lasted.
* Messages typed while disconnected print `queued`; the first automatic resend
  of a message after 2 seconds without an ACK is reported once.
* Colour is used only when stderr is a terminal.

Client cursors and outboxes are in memory, not saved across client process
restarts. There is no durable client outbox in this milestone.
The client outbox and each server session allow 64 pending sends.
Each room allows 64 subscribers. Session output queues hold at most 128 events;
replay uses chunks of at most 32 messages. Slow streams are cancelled with an
explicit server-side error rather than blocking replication; clients replay
from their own processed cursors.

Run the complete conversation failure scenario with:

```bash
ctest --test-dir build -R '^cluster[.]chat$' --output-on-failure
```

Run the multi-room failure and isolation scenario with:

```bash
ctest --test-dir build -R '^cluster[.]rooms$' --output-on-failure
```

### Configure batching

The default owner batches up to 32 new messages, waiting up to 5 ms from the
first queued message. A conservative 512 KiB serialized-byte budget can flush
earlier. Timers continue running while messages wait; disk and scheduling
delays can extend the observed wait. Retries reuse their queued or logged entry,
and ACKs still require durable majority commitment.

To disable batching, use these flags on all three server commands:

```bash
./build/distchat_server --id a --batch-size 1 --batch-wait-ms 0
```

Batch sizes are 1-32 and waits are 0-100 ms. Batching settings need not match for
consensus safety, but use the same settings for a controlled comparison.

### Run the final demo and measurements

The driver starts three separate servers on reserved local ports using a fresh
data directory. It does not use or stop your manually running cluster.
It measures ACK/delivery latency, deliberately discards an ACK observation,
retries its original ID, disconnects and replays missed messages, crashes the
owner with SIGKILL, sends a recovery probe, restarts the server, and verifies all
three durable committed prefixes against the original sends and observed ACKs.

Run these comparisons sequentially inside Ubuntu:

```bash
./build/distchat_demo --server ./build/distchat_server --output build/results/unbatched --batch-size 1 --batch-wait-ms 0
./build/distchat_demo --server ./build/distchat_server --output build/results/batched --batch-size 32 --batch-wait-ms 5
```

Each command defaults to 100 warm-up messages, 3,000 measured messages, 128-byte
payloads, and a 32-message in-flight window. Options `--warmup`, `--messages`,
`--payload-bytes`, and `--window` select another workload. The window is at most
32. Use a new output directory for each run; existing output is never reused.
Results include `summary.txt`, per-message timestamps and payloads in
`messages.csv`, `recovery-events.csv`, server console logs (`<id>.log`),
machine-readable server events (`<id>.events`), and the three room WALs.
These files are under the ignored build directory.

The workload is fail-fast: an interrupted measurement exits nonzero rather than
printing success-only percentiles for partial results. A completed summary
includes success/error/retry counts; discovery errors are counted separately
from workload failures. Recovery is a single sample per run, not a percentile.
The recovery probe uses the driver's discovery loop rather than the interactive
client's reconnect backoff.

### Verify saved logs

Use the `committed_index` in a completed demo's summary:

```bash
./build/distchat_verify --room general --commit-index N build/results/batched/a/general.wal build/results/batched/b/general.wal build/results/batched/c/general.wal
```

Replace `N` with the recorded value. For another cluster, stop new sends, record
a common applied commit index from a ready owner and the caught-up replicas
through GetRoomInfo, and stop the servers or copy their quiesced data before
verification. Never infer commitment from the largest WAL index.

The verifier opens existing files read-only, takes shared locks, and never
repairs or creates a WAL. A running server's exclusive lock prevents concurrent
inspection. Missing/corrupt files, incomplete tails, behind replicas, divergent
committed entries, room mismatches, sequence gaps, and duplicate committed IDs
fail explicitly. Two replica paths are accepted with the third reported as
unchecked. Hard state and physical record boundaries need not match.
Entries beyond the supplied boundary are reported as unchecked suffixes;
they are not assumed committed or required to match.
