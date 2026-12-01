---
title: Local correctness and performance results
description: Reproducible batched and unbatched chat measurements on Ubuntu WSL2
---

## Environment and workload

Measured on 2026-12-01 using three separate server processes on one Windows
machine under Ubuntu WSL2. The Linux kernel was
`6.18.58.1-microsoft-standard-WSL2`, GCC was 15.2.0, and CMake was 4.2.3.
Both runs used the same Debug build and the Windows-mounted repository through
the WSL 9p filesystem. These are local development results, not native Linux
disk benchmarks or real-network/RCE results.

The runs were sequential, after the test suite finished. Each used:

* One room, three replicas, and two durable replicas required for commitment
* One gRPC probe sender with at most 32 messages in flight
* 100 warm-up messages, then 3,000 measured messages with 128-byte payloads
* Identical send/ACK/delivery logic and nearest-rank p50, p95, and p99
* Separate fresh data directories and a retained send/ACK oracle

The driver timestamps immediately before each Write and when it reads each
matching ACK or Message, using its own monotonic clock. Latency includes local
client read scheduling. Throughput spans the complete measured workload,
excluding warm-up and failure demonstrations.

## Latency and throughput

| Metric                   | Unbatched: 1 message, 0 ms | Batched: up to 32 messages, 5 ms |
|--------------------------|---------------------------|---------------------------------|
| Successful messages      | 3,000                     | 3,000                           |
| Workload timeouts         | 0                         | 0                               |
| Workload retransmissions  | 0                         | 0                               |
| Workload failures         | 0                         | 0                               |
| ACK p50                  | 58.210 ms                 | 14.293 ms                       |
| ACK p95                  | 104.064 ms                | 15.924 ms                       |
| ACK p99                  | 110.394 ms                | 16.583 ms                       |
| Delivery p50             | 58.250 ms                 | 16.753 ms                       |
| Delivery p95             | 104.128 ms                | 18.753 ms                       |
| Delivery p99             | 110.435 ms                | 19.590 ms                       |
| Throughput               | 299.840 messages/s        | 1,723.387 messages/s             |
| Largest observed batch   | 1                         | 32                              |
| Leader message appends   | 3,104                     | 104                             |

The append counts cover the entire run, including warm-up and demonstration
messages, not just the 3,000 measured messages. They exclude hard-state records,
NOOPs, follower writes, and truncation records. The batching byte budget was
512 KiB in both configurations. The batched run achieved approximately 5.75
times the throughput in this workload; this is not a general performance guarantee.
At low load, the batching wait can instead increase individual-message latency.

## Recovery sample

Each run also killed its current owner with SIGKILL, attempted a send through
the existing stream, discovered the replacement, retried the same probe ID,
received its durable ACK, restarted the failed server, and verified catch-up.

| Observed phase                  | Unbatched | Batched    |
|---------------------------------|-----------|------------|
| Failure to winning candidate    | 844.612 ms | 620.598 ms |
| Candidate to leader             | 9.381 ms  | 7.841 ms   |
| Leader to ready activation      | 3.735 ms  | 3.536 ms   |
| Ready to recovery ACK receipt   | 36.345 ms | 17.522 ms  |
| Total failure-to-ACK recovery   | 894.072 ms | 649.497 ms |

These are one sample per mode, not recovery percentiles. Random election
timeouts differ, so the results do not establish that batching improves
recovery time. The probe uses the demo driver's discovery polling, not the
terminal client's reconnect/backoff policy.

The total uses the driver's t0 just before stopping the owner and t4 on reading
the replacement's first probe ACK. Intermediate timestamps come from the
winning server's role/readiness logs on the shared Linux host monotonic clock.
They are post-transition observations: the candidate timestamp includes durable
self-voting, and the leader timestamp includes appending its activation NOOP.
Storage and observation overhead therefore cross the conceptual phase
boundaries. Rounded phase values may not sum exactly to the rounded total.
Failed election attempts, if any, remain in the saved recovery event CSV.

## Correctness evidence

All 39 automated tests passed. The baseline failover, full conversation, and
multi-room scenarios each ran with batching enabled and disabled. Additional
executable demo tests exercised 16 KiB payloads, forcing the byte cap to flush
before 32 entries, and exercised the standalone verifier.

Both measured runs additionally demonstrated:

* A deliberately unobserved ACK followed by one retry with its original ID
* Disconnection and replay of exactly two missed messages
* An interrupted owner connection and stable-ID recovery probe
* Catch-up of the restarted owner and graceful cluster shutdown
* Verification of 3,104 unique committed messages on all three durable replicas
  against the original payloads, IDs, sequences, and observed ACKs

The common verified commit index was 3,106, including two activation NOOPs.
Unchecked suffixes differed in the unbatched snapshot after sequential
shutdown; the verified committed prefix still matched. A later election or
lagging replica can leave different suffixes, so the verifier does not compare
raw files or label every persisted entry as committed.

Discovery recorded 151 unsuccessful RPCs in the unbatched run and 105 in the
batched run, including startup and recovery. These were outside the uninterrupted
measured workload. Each recovery probe made two stream-write attempts with one
stable ID. No failed measured sends were excluded from the percentiles: the
driver aborts instead of publishing a success summary for a partial workload.

## Reproduce and inspect

Build and run the complete suite inside Ubuntu:

```bash
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
```

Use fresh output names for another comparison:

```bash
./build/distchat_demo --server ./build/distchat_server --output build/results/unbatched --batch-size 1 --batch-wait-ms 0
./build/distchat_demo --server ./build/distchat_server --output build/results/batched --batch-size 32 --batch-wait-ms 5
```

The original raw outputs are retained locally under
`build/results/step5-unbatched` and `build/results/step5-batched`. Each contains
the summary, message timestamps/payloads, recovery events, server logs, and
three WALs. They are ignored build artifacts, not required checked-in inputs.
No manually running server or existing application data folder is used.

For these recorded snapshots, the standalone check is:

```bash
./build/distchat_verify --room general --commit-index 3106 build/results/step5-batched/a/general.wal build/results/step5-batched/b/general.wal build/results/step5-batched/c/general.wal
```

For other snapshots, supply their own common applied commit index. Verification
is read-only and refuses to repair incomplete files. A boundary supplied by the
operator is trusted as commitment evidence; matching WAL lengths alone cannot
prove that a message was committed.

## Remaining deployment limits

The planned code milestones are complete. RCE multi-machine deployment and
measurements have not been performed. Repeat the workload on real nodes before
making real-network latency or disk-durability claims; the local driver's
shared-clock phase attribution cannot be used across unsynchronized hosts.
The project still intentionally excludes authentication, a GUI, dynamic
membership/room creation, log compaction, durable client outboxes, and automatic
ownership load balancing.
