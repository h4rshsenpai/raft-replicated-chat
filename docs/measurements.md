---
title: Local Correctness and Performance Results
description: Batched vs. unbatched latency, throughput, and crash-recovery measurements on Ubuntu WSL2
---

## Environment and Workload

Measured on 2026-12-01 using three `distchat_server` processes on one host under Ubuntu WSL2 (`6.18.58.1-microsoft-standard-WSL2`, GCC 15.2.0, CMake 4.2.3, Debug build, WSL 9p filesystem). These are single-host development measurements; multi-node RCE measurements have not yet been collected.

* **Cluster:** 1 room (`general`), 3 replicas, 2/3 majority required for commit
* **Workload:** 100 warm-up messages + 3,000 measured 128-byte messages (max 32 in-flight)
* **Timing:** Monotonic client clock from `Write` to matching `Ack` / `Message`; nearest-rank percentiles

## Latency and Throughput

| Metric | Unbatched (`1` msg, `0 ms`) | Batched (`32` msgs, `5 ms`, `512 KiB`) |
| :--- | :---: | :---: |
| Successful messages | 3,000 | 3,000 |
| Timeouts / Retries / Failures | 0 / 0 / 0 | 0 / 0 / 0 |
| **ACK p50 / p95 / p99** | 58.210 / 104.064 / 110.394 ms | 14.293 / 15.924 / 16.583 ms |
| **Delivery p50 / p95 / p99** | 58.250 / 104.128 / 110.435 ms | 16.753 / 18.753 / 19.590 ms |
| **Throughput** | 299.840 msg/s | 1,723.387 msg/s (~5.75x) |
| **Leader appends** (incl. warm-up/demo) | 3,104 | 104 (max batch: 32) |

## Crash Recovery Sample (`SIGKILL` on Owner)

Single-run phase breakdown from killing the owner (`t0`) to first recovery ACK (`t4`), using shared-host monotonic timestamps:

| Recovery Phase | Unbatched | Batched |
| :--- | :---: | :---: |
| Failure detection (`t1 - t0`) | 844.612 ms | 620.598 ms |
| Election (`t2 - t1`) | 9.381 ms | 7.841 ms |
| Activation `NOOP` & ready (`t3 - t2`) | 3.735 ms | 3.536 ms |
| Client reconnect & recovery ACK (`t4 - t3`) | 36.345 ms | 17.522 ms |
| **Total recovery (`t4 - t0`)** | **894.072 ms** | **649.497 ms** |

*(Variance between modes reflects randomized `600–1000 ms` election timeouts rather than batching.)*

## Verification & Scope Limits

* **Automated suite:** All `39/39` `ctest` cases passed (WAL, Raft, chat state, client retry/gap, batched & unbatched cluster failover, and log verifier).
* **Demo checks:** Both runs verified a dropped ACK retry, 2-message disconnect replay, `SIGKILL` owner failover, restarted-node catch-up, and `distchat_verify` agreement across all 3 WALs through `commit_index=3106` (3,104 messages + 2 activation `NOOP`s).
* **Excluded / pending:** Multi-node RCE cluster benchmarks, authentication, GUI, dynamic room/cluster membership, log compaction, and automatic failback load balancing.
