---
title: Correctness and Performance Results (RCE Cluster)
description: Batched vs. unbatched latency, throughput, and crash-recovery measurements on IIIT RCE
---

## Environment and Workload

Measured on 2026-12-01 on the **IIIT RCE cluster** (`GCC 13.2.1`, `CMake 3.20.3`, `gRPC 1.74.1`, Debug build) using `distchat_demo` across three server processes on one node, plus a 5-node Slurm allocation (`node01–node03` servers, `node06–node07` clients) for live cross-node chat and `Ctrl+C` failover.

* **Benchmark cluster:** 1 room (`general`), 3 replicas, 2/3 majority required for commit
* **Workload:** 100 warm-up messages + 3,000 measured 128-byte messages (max 32 in-flight)
* **Timing:** Monotonic client clock from `Write` to matching `Ack` / `Message`; nearest-rank percentiles

## Latency and Throughput (RCE `distchat_demo`)

| Metric | Unbatched (`1` msg, `0 ms`) | Batched (`32` msgs, `5 ms`, `512 KiB`) |
| :--- | :---: | :---: |
| Successful messages | 3,000 | 3,000 |
| Timeouts / Retries / Failures | 0 / 0 / 0 | 0 / 0 / 0 |
| **ACK p50 / p95 / p99** | 4.872 / 6.399 / 6.857 ms | 7.382 / 8.840 / 18.192 ms |
| **Delivery p50 / p95 / p99** | 5.401 / 6.815 / 7.265 ms | 9.579 / 10.849 / 20.245 ms |
| **Throughput** | 3,500.490 msg/s | 2,672.265 msg/s |
| **Leader appends** (incl. warm-up/demo) | 3,104 | 102 (max batch: 32) |

*(Note: On fast RCE local storage, batching cut leader `fsync` appends by ~30x (`3,104` → `102`), while the `5 ms` batching wait increased individual-message latency compared to unbatched.)*

## Crash Recovery Sample (`SIGKILL` on Owner)

Single-run phase breakdown from killing the owner (`t0`) to first recovery ACK (`t4`), using shared-host monotonic timestamps:

| Recovery Phase | Unbatched | Batched |
| :--- | :---: | :---: |
| Failure detection (`t1 - t0`) | 730.492 ms | 656.723 ms |
| Election (`t2 - t1`) | 3.728 ms | 3.490 ms |
| Activation `NOOP` & ready (`t3 - t2`) | 1.215 ms | 1.198 ms |
| Client reconnect & recovery ACK (`t4 - t3`) | 18.799 ms | 44.020 ms |
| **Total recovery (`t4 - t0`)** | **754.233 ms** | **705.429 ms** |

## 5-Node Live RCE Verification & Scope Limits

* **5-node Slurm test (`node01–03` servers, `node06–07` clients):** Verified live 2-way chat (`seq 1–7`), `Ctrl+C` kill of leader `node01:5101`, automatic client failover to `node02:5102` in `1.5 s` (`receiving after #7`), and continued ordered delivery (`seq 8–9`) with zero gaps or duplicates.
* **Demo checks:** Both `distchat_demo` runs verified a dropped ACK retry (`seq=3101`), 2-message disconnect replay, `SIGKILL` owner failover, restarted-node catch-up, and `distchat_verify` agreement across all 3 WALs (`committed_index=3106`, `verified_messages=3104`, `suffixes_equal=1`).
* **Observation:** When running `distchat_client` under `srun` without `--pty`, `stdout` is block-buffered because `client.cpp` writes `\n` without `std::flush`; passing `srun --pty` flushes delivered chat lines immediately.
* **Excluded:** Authentication, GUI, dynamic room/cluster membership, log compaction, and automatic failback load balancing.

## Multi-Room / Multi-Client Load (RCE, 2026-12-14)

Follow-up to the question of how the system behaves beyond 1 room and 2 chatters. Same code as the runs above (`d441bf0` plus uncommitted CLI help text and formatting changes; no behavioural changes), same toolchain, Debug build.

* **Allocation:** Slurm job on `node01–07`, **4 CPUs and 8 GB per node** (16 CPUs/node was not available). Nodes were shared with other users' jobs, so absolute numbers are noisier than the 2026-12-01 runs.
* **Servers:** the same 3 replicas, `node01–03`, WALs on each node's local `/tmp` (xfs).
* **Clients:** `node04–07`. Each chatter is a real `distchat_client` process fed over stdin by a Python driver (closed loop, at most 32 unacknowledged messages per chatter, 128-byte payloads). Chatters are spread round-robin over the 4 client nodes.
* **Workload per room:** 3,000 measured messages split evenly across the room's chatters, plus ~100 warm-up messages.
* **ACK latency:** from writing the line to the client's stdin until the client logs the matching commit ACK (paired by `room_seq` through the delivered message). **Delivery latency:** until the sender sees its own message on stdout. Both include client-process and driver overhead, so they are **not directly comparable** to `distchat_demo`'s numbers.
* **Correctness check after every run:** every client exited 0 with all its messages ACKed, no delivered sequence gaps or duplicates (`seq_errors=0`), and `distchat_verify` over all 3 WALs of every room reported `suffixes_equal=1` with the expected message count.

### A. Baseline re-run (`distchat_demo`, 1 room, 1 client, all 3 servers on `node01`)

| Metric | Unbatched | Batched |
| :--- | :---: | :---: |
| ACK p50 / p95 / p99 | 11.4 / 18.1 / 19.5 ms | 8.7 / 11.5 / 12.2 ms |
| Throughput | 1,539 msg/s | 2,301 msg/s |
| Owner kill → recovery ACK | 902 ms | 801 ms |
| Verified | 3 WALs, 3,104 msgs | 3 WALs, 3,104 msgs |

Slower than the 2026-12-01 table because of the 4-CPU slice on a shared node. Unlike on 12-01, batching came out ahead here.

### B. Room scaling (2 chatters per room)

| Rooms | Clients | Leaders a/b/c (b · u) | Batched msg/s | Batched ACK p50 / p99 | Unbatched msg/s | Unbatched ACK p50 / p99 | Leader appends (b / u) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | 2 | 0/1/0 · 0/0/1 | 4,258 | 14 / 22 ms | 2,641 | 24 / 30 ms | 109 / 3,100 |
| 4 | 8 | 1/1/2 · 1/1/2 | **5,801** | 27 / 154 ms | **5,606** | 43 / 64 ms | 907 / 12,400 |
| 8 | 16 | 3/2/3 · 5/1/2 | 3,269 | 97 / 610 ms | 3,206 | 107 / 563 ms | 2,451 / 24,800 |
| 16 | 32 | 4/5/7 · 7/4/5 | 2,556 | 233 / 1,422 ms | 2,396 | 252 / 1,461 ms | 5,940 / 49,600 |

* Each room elects its own leader, so ownership spreads across all three servers on its own (e.g. 4/5/7 for 16 rooms), and rooms commit in parallel: aggregate throughput rises from ~4.3k to **~5.8k msg/s at 4 rooms**.
* Beyond 4 rooms the 4-CPU slices become the bottleneck (up to 16 room workers per server, up to 8 client processes plus the driver per client node). Throughput falls and latency climbs, but every message was still committed, delivered in order and verified.
* Batching reduces log appends ~8–30× in every configuration. With 8 or more rooms its throughput advantage disappears, because the CPU is the bottleneck, not fsync.

### C. Chatter scaling (1 room)

| Chatters | Batched msg/s | Batched ACK p50 / p99 | Unbatched msg/s | Unbatched ACK p50 / p99 | Client retries (b / u) |
| :---: | :---: | :---: | :---: | :---: | :---: |
| 2 | 4,456 | 14 / 21 ms | 2,647 | 24 / 28 ms | 0 / 0 |
| 8 | 2,369 | 95 / 146 ms | 1,686 | 149 / 162 ms | 0 / 0 |
| 32 | 68 | 3.7 / 40.7 s | 182 | 4.3 / 6.2 s | 1,949 / 2,241 |
| 60 | 106 | 9.5 / 18.2 s | 103 | 9.5 / 18.1 s | 2,522 / 2,568 |

* **Throughput collapses with many concurrent writers in one room.** All messages were still committed exactly once (verified), but throughput dropped from thousands of msg/s to ~100.
* **Cause at 32 chatters:** server logs show 612 "slow client" disconnects. Every chatter also subscribes to the whole room, so each commit fans out to 32 streams, and a subscriber whose 128-event outbound queue fills is dropped. It then reconnects, replays and retries.
* **Cause at 60 chatters:** there are no disconnects, but ACKs take ~9 s, far past the client's ~2 s retry timer, so nearly every message is resent. The duplicates are deduplicated by `(client_id, message_id)` but still cost server work.
* **Suggested fixes:** an adaptive client retry timeout, and a larger or separate outbound queue for live delivery.
* With 4 CPUs per client node, part of this ceiling is on the client side (15 client processes per node).

### D. Combined load: 8 rooms × 8 chatters (64 clients)

| Mode | msg/s | ACK p50 / p95 / p99 | Retries | Leaders a/b/c | Verified |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Batched | 712 | 2.4 / 3.8 / 4.4 s | 5,803 | 2/2/4 | 8 rooms × 3,104 msgs, 3 WALs |
| Unbatched | 680 | 2.4 / 3.9 / 4.7 s | 6,865 | 1/3/4 | 8 rooms × 3,104 msgs, 3 WALs |

### E. Failover under load (8 rooms × 8 chatters, 8,000 msgs/room, `SIGKILL` the server leading the most rooms 1.5 s in)

"Stall" is the longest gap between consecutive ACKs seen by one chatter during the run. Under this load it is already 2–3 s in rooms the failure did not touch.

| Mode | Killed (rooms led) | Stall p50 / max, affected rooms | Stall p50 / max, unaffected rooms | Restarted node caught up | Verified |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Batched | `c` (6 of 8) | 3.2 s / 112 s | 3.3 s / 6.5 s | 3.4 s | 8 rooms × 8,104 msgs, 3 WALs |
| Unbatched | `a` (4 of 8) | 3.5 s / 106 s | 2.3 s / 5.9 s | 19.7 s | 8 rooms × 8,104 msgs, 3 WALs |

* New leaders were elected on the surviving servers for every affected room. Every client finished with all messages ACKed and no gaps or duplicates.
* The killed server was restarted and caught up from the leaders' logs, after which all 3 WALs agreed in every room.
* **Open issue:** the median affected chatter resumed in ~3 s, but at least one chatter in an affected room went ~110 s without an ACK before recovering, in both runs. It recovered without intervention and lost nothing, but the cause (client rediscovery and backoff under load) is not yet diagnosed.
* An earlier unbatched attempt gave the restarted node only a fixed 8 s to catch up. Its WAL for one room was still behind at shutdown, so `distchat_verify` correctly refused it. The two up-to-date replicas (a majority) agreed on all 8,104 messages. The harness was changed to wait for catch-up, and the run above is the re-run.
