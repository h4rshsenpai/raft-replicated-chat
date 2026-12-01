# Distributed Chat (`distchat`)

Fault-tolerant C++20/gRPC distributed chat. See [docs/architecture.md](docs/architecture.md), [docs/measurements.md](docs/measurements.md), and [docs/scope_report.pdf](docs/scope_report.pdf) for design details and benchmarks.

## Dependencies

Linux (or Ubuntu on WSL2) is required; storage uses POSIX file operations and `fsync`.

**Ubuntu / Debian (`apt`):**
```bash
sudo apt update
sudo apt install -y build-essential cmake ninja-build pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc
```

**Fedora (`dnf`):**
```bash
sudo dnf install -y gcc-c++ cmake ninja-build pkgconf-pkg-config grpc-devel grpc-plugins protobuf-devel protobuf-compiler
```

**Arch Linux (`pacman`):**
```bash
sudo pacman -S --needed base-devel cmake ninja pkgconf grpc protobuf
```

**IIIT RCE Cluster (`module` + `gcc-toolset-13`):**
```bash
module load cmake/3.20.3 gRPC/1.74.1
source /opt/rh/gcc-toolset-13/enable
```

## Build and Test

**Ubuntu / Fedora / Arch:**
```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
```

**IIIT RCE Cluster:**
```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DCMAKE_PREFIX_PATH=/home/apps/grpc-1.74.1
cmake --build build --parallel 4
ctest --test-dir build --output-on-failure
```

Targeted test suites (`39` tests total):
```bash
ctest --test-dir build -R '^wal[.]' --output-on-failure
ctest --test-dir build -R '^raft[.]' --output-on-failure
ctest --test-dir build -R '^chat[.]' --output-on-failure
ctest --test-dir build -R '^client[.]' --output-on-failure
ctest --test-dir build -R '^verification[.]' --output-on-failure
ctest --test-dir build -R '^cluster[.]' --output-on-failure
ctest --test-dir build -R '^demo[.]' --output-on-failure
```

## Run Three Servers

Run each server in a separate terminal (defaults: `127.0.0.1:50051–50053`, rooms `general` and `spam`, data under `data/a|b|c`):

```bash
./build/distchat_server --id a
./build/distchat_server --id b
./build/distchat_server --id c
```

Custom cluster, rooms, and batching (pass identical `--peer` and `--room` flags to `a`, `b`, and `c`):
```bash
./build/distchat_server --id a --data-dir ./data/a \
  --peer a=127.0.0.1:51051 --peer b=127.0.0.1:51052 --peer c=127.0.0.1:51053 \
  --room general --room spam --room project_1 \
  --batch-size 32 --batch-wait-ms 5
```

- `--batch-size` (`1–32`, default `32`) and `--batch-wait-ms` (`0–100`, default `5`); use `--batch-size 1 --batch-wait-ms 0` to disable batching.
- `--listen host:port` overrides the local bind address separately from `--peer`.
- `--event-log file` appends machine-readable `key=value` events (the console output is for people only).

## Run Clients

The room defaults to `general`. `--client-id` is optional; if omitted, a random UUID is used.

```bash
./build/distchat_client --client-id alice
./build/distchat_client --client-id bob
```

Custom room or server addresses:
```bash
./build/distchat_client --room spam --client-id alice \
  --server 127.0.0.1:51051 --server 127.0.0.1:51052 --server 127.0.0.1:51053
```

Interactive commands: `/retry` (resend pending IDs), `/disconnect` (reconnect from saved cursor), `/quit` (flush pending ACKs and exit), `Ctrl+C` (exit immediately).

## Demo Benchmarks and Log Verification

Run unbatched vs. batched latency, throughput, and crash-recovery benchmarks. The demo starts its own three servers on temporary ports, and `--output` must be a directory that does not exist yet (remove old results before rerunning):
```bash
./build/distchat_demo --server ./build/distchat_server --output build/results/unbatched --batch-size 1 --batch-wait-ms 0
./build/distchat_demo --server ./build/distchat_server --output build/results/batched --batch-size 32 --batch-wait-ms 5
```

Other demo options: `--messages` (default `3000`), `--warmup` (`100`), `--window` (`1–32`, default `32`), `--payload-bytes` (`128`).

To check committed WAL prefixes yourself, stop writes, note a commit index that every replica has applied, then stop the servers (or copy their WALs) and run the read-only verifier on two or three replicas:
```bash
./build/distchat_verify --room general --commit-index N data/a/general.wal data/b/general.wal data/c/general.wal
```
WAL length alone is not evidence of commitment.
