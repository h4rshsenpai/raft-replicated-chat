---
title: Distributed Chat Architecture
description: design for ordered, durable, fault-tolerant chat across three servers
---

## 1. System Overview & Design Decisions

`distchat` implements a crash-fault-tolerant chat service across three server processes (`a`, `b`, `c`) in C++20 using gRPC and Protocol Buffers, without external databases or consensus libraries.

* **Per-room Raft:** Each configured room (`general`, `spam`, or `--room` at startup) runs an independent 3-replica Raft instance whose elected leader is that room's owner and sequencer.
* **Quorum durability:** A message commits and is acknowledged only after at least 2 of 3 replicas persist it to disk via `fsync`.
* **Fixed membership & rooms:** All three servers share identical `--peer` and `--room` lists at startup; dynamic membership, snapshots/compaction, and automatic failback load balancing are out of scope.

```text
 Terminal clients ──(gRPC bidirectional Chat stream)──▶ Room Owner (Leader)
                                                           │
  +------------+   RequestVote / AppendEntries   +------------+
  |  Server A  | ◀─────────────────────────────▶ |  Server B  |
  | (per-room  |                                 | (per-room  |
  |  WAL/Raft) | ◀──────────┐        ┌─────────▶ |  WAL/Raft) |
  +------------+            ▼        ▼           +------------+
                          +------------+
                          |  Server C  |
                          +------------+
```

## 2. Concurrency & Threading Model

* **Single room worker:** Each room has one dedicated worker thread that owns all mutable Raft, WAL, retry-index, and subscriber state, processing mailbox events and timers serially.
* **Non-blocking I/O boundary:** Outbound peer RPCs (`200 ms` deadline, max 1 in-flight per follower/room) run on a bounded executor and post results back with their originating `term`; stale responses are ignored.
* **Bounded client sessions:** Each `Chat` stream uses one reader and one writer thread with a bounded outbound queue (`128` events). Slow clients are cancelled with a retryable status rather than blocking replication.

## 3. Durable Storage (WAL)

Each server stores `<room>.wal` inside its data directory under an exclusive file lock.

* **Binary framing:** `DCHATW01` 8-byte header followed by records containing a 32-bit length, CRC32(length), serialized `WalRecord` protobuf (`HardState`, `EntryBatch`, `truncate_from`), and CRC32(payload). Max record payload: `1 MiB`.
* **Durability invariants:**
  1. Persist `HardState(current_term, voted_for)` before granting votes or starting elections.
  2. Flush and `fsync` log appends (and suffix truncations) before counting the leader or replying to `AppendEntries`.
  3. Sync the parent directory when creating WAL files.
  4. On startup, truncate incomplete trailing writes; fail fast on checksum mismatches inside complete records or on any disk I/O error.

## 4. Consensus, Activation & Failover

* **Log separation:** `log_index` (Raft) is kept distinct from `room_seq` (visible message sequence). Internal `NOOP` entries consume `log_index` only.
* **Leader election & safety:** Heartbeats run every `100 ms`; randomized election timeouts are `600–1000 ms`. Votes are granted only if the candidate's log is at least as up-to-date (`last_log_term`, then `last_log_index`).
* **New-owner activation (Raft Figure 8 safety):** A newly elected leader appends a current-term `NOOP`, replicates it to a majority, commits/applies through it, rebuilds retry/replay indices, and only then sets `ready=true`. This guarantees committed sequences are never reused and inherited uncommitted entries either commit or get cleanly overwritten.
* **Stale-owner fencing:** A leader steps down immediately upon observing a higher `term` or after one election-max interval without a current-term peer reply. Minority owners cannot commit.

## 5. Client Protocol, Batching & Replay

### RPC Surface (`proto/chat.proto`)
* `ChatService`: `GetRoomInfo(RoomRequest) returns (RoomInfo)` for discovery, and `Chat(stream ClientEvent) returns (stream ServerEvent)` (`Open`/`Send` ↔ `Ready`/`Ack`/`Message`/`Redirect`/`Error`).
* `ReplicationService`: `RequestVote` and `AppendEntries`.
* **Limits:** `16 KiB` max message payload, `64` pending client sends, `64` subscribers per room, `1 MiB` max RPC size.

### Idempotency, Batching & Resumption
* **Retries:** Clients assign a UUID `message_id` per message and retry unacknowledged sends every `~2 s` with the same `message_id`. The owner's `(client_id, message_id)` index returns the original `room_seq` on duplicates and `ID_CONFLICT` if the payload differs.
* **Batching:** The owner batches up to `32` queued messages or waits up to `5 ms` (within a `512 KiB` serialized budget) into one local `fsync` and one `AppendEntries` RPC. ACKs are emitted only after commit.
* **Reconnection & replay:** Clients track `cursor` (last displayed `room_seq`) and send `Open(room_id, client_id, after_seq=cursor)`. The room worker atomically replays `seq > after_seq` in `32`-message chunks before streaming live commits. Sequence gaps trigger reconnect without advancing `cursor`; streams renew every `30 s` to bound synchronous I/O.

## 6. Codebase Layout

```text
proto/chat.proto            gRPC & WAL Protobuf schemas
src/server_main.cpp         Server CLI, startup, and shutdown
src/room.{h,cpp}            Per-room worker, batching, and Raft/chat glue
src/raft.{h,cpp}            Elections, log matching, and quorum commit
src/wal.{h,cpp}             CRC32-framed WAL, fsync, and recovery
src/chat_history.{h,cpp}    Committed replay and idempotency indices
src/chat_session.{h,cpp}    Bounded stream session queues
src/rpc.{h,cpp}             gRPC service adapters
src/client.{h,cpp}          Leader discovery, outbox retries, cursor replay
src/client_main.cpp         Terminal client CLI
tools/demo_main.cpp         Latency, throughput, and crash-recovery driver
tools/verify_main.cpp       Read-only committed WAL prefix verifier
tools/harness.h             Local 3-server cluster and raw Chat stream (demo + tests)
tools/process.h             Child process control and port reservation
tests/                      Unit and multi-process cluster tests (39 cases)
```
