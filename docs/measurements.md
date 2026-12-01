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