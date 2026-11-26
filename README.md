# Distributed Chat Application (CS3.401 Project 27) — Client/Server & Sequencer Boilerplate

This package implements **Divyansh's module** (client–server gRPC bidirectional streaming, per-room sequence numbering, idempotent retry/ACK handling, `last_seq` reconnection catch-up, and ACK-drop fault injection), along with clean C++17 interfaces (`ILogStore`, `IConsensusModule`) and runnable single-node stubs so the team can test end-to-end immediately and plug in Utkarsh's consensus module and the log-backup/cache module without refactoring.

## Directory Layout
- `proto/chat.proto` — Client-server (`ChatService`) and server-server (`PeerReplicationService`) gRPC contracts.
- `include/interfaces.hpp` — `ILogStore` (teammate #3) and `IConsensusModule` (Utkarsh) interfaces.
- `include/room_engine.hpp`, `src/room_engine.cpp` — Core per-room sequencer, deduplication, `last_seq` catch-up, and subscriber fan-out.
- `include/local_stubs.hpp`, `src/local_stubs.cpp` — Runnable `FileLogStore` (POSIX `fsync`) and `SingleOwnerConsensusStub`.
- `include/chat_service_impl.hpp`, `src/chat_service_impl.cpp` — Thread-safe gRPC `ChatStream` bidirectional stream handler.
- `src/server_main.cpp`, `src/client_main.cpp` — Server and client CLI binaries (including `--drop-ack-every` and `--benchmark`).
- `tests/test_room_engine.cpp` — Pure C++17 unit tests (no gRPC dependency).

## Build on RCE Cluster
### Option A: CMake (Recommended)
```bash
mkdir -p build && cd build
cmake ..
make -j$(nproc)
./test_room_engine
```

### Option B: Makefile (`pkg-config`)
```bash
make test
make all
```

## Quick Demo (Single-Node Baseline)
1. Start the server (drop every 3rd ACK to verify client retries):
```bash
./chat_server --id server-1 --port 50051 --data-dir ./data/s1 --drop-ack-every 3
```
2. Start client 1 (`alice`) in room `general`:
```bash
./chat_client --server 127.0.0.1:50051 --client-id alice --room general
```
3. Start client 2 (`bob`) reconnecting from `last_seq=1`:
```bash
./chat_client --server 127.0.0.1:50051 --client-id bob --room general --last-seq 1
```
4. Run latency benchmark (p50/p95/p99 over 2000 messages):
```bash
./chat_client --server 127.0.0.1:50051 --client-id bench --room general --benchmark 2000
```
