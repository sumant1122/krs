# krs

A lightweight, fast Kubernetes-inspired container orchestrator written in Rust.

`krs` collapses Kubernetes' multi-process control plane into a single low-overhead binary (`krs-control`), replaces external `etcd` round-trips with an embedded revisioned state store (`redb` + in-memory watch cache), and pushes incremental pod assignments directly to worker nodes (`krs-agent`) over persistent framed TCP streams.

On Linux, `krs-agent` can embed [`Nucleus`](https://github.com/sumant1122/Nucleus) (`nucleus-core`) **directly in-process** with zero extra daemon hop — giving you real namespaces, cgroups v2, OverlayFS, `pivot_root`, bridge networking, and auto-pulled images.

## Highlights

- **Fast single-binary control plane** (`krs-control`): `axum` REST/SSE API + event-driven least-allocated scheduler + `Deployment` & node-lease failover controllers + push-based agent hub.
- **Embedded state store** (`krs-store`): lock-light in-memory hot cache with monotonic revisions, bounded watch replay ring buffer, and optional durable `redb` persistence.
- **Pluggable `ContainerRuntime`** (`krs-runtime`):
  - `mock`: instant in-memory simulation for fast dev & benchmarks.
  - `process`: native OS processes (works on macOS & Linux).
  - `nucleus` *(Linux, `--features nucleus`)*: real isolated Linux containers via `nucleus-core` (no daemon hop).
- **Benchmark**: schedules **1,000 pods across 50 nodes in ~22 ms (~45k pods/sec)** in `--release` mode.

## Workspace Layout

```text
crates/
├── krs-core/      # Shared specs, statuses, watch events, wire protocol
├── krs-store/     # In-memory revisioned store + optional redb persistence
├── krs-runtime/   # ContainerRuntime trait: Mock, Process, Nucleus (Linux)
├── krs-control/   # API server, scheduler, controllers, agent hub
├── krs-agent/     # Worker node daemon
└── krs-cli/       # krsctl CLI
examples/
└── demo.yaml      # Sample declarative Deployment manifest
```

## Quick Start

### macOS / Linux (process or mock runtime)

```bash
# Terminal 1: control plane (add --data-file state.redb for persistence)
cargo run -p krs-control

# Terminal 2 & 3: worker agents
cargo run -p krs-agent -- --node-name node-1 --runtime process
cargo run -p krs-agent -- --node-name node-2 --runtime process

# Terminal 4: CLI
cargo run -p krs-cli -- apply -f examples/demo.yaml
cargo run -p krs-cli -- get nodes
cargo run -p krs-cli -- get pods
cargo run -p krs-cli -- get deployments
cargo run -p krs-cli -- scale demo --replicas 6
cargo run -p krs-cli -- watch
```

### Linux with Nucleus (real containers)

Requires Linux kernel 4.18+ (cgroups v2, OverlayFS), `libseccomp-dev`, `iproute2`, `iptables`, and `util-linux`.

```bash
cargo build -p krs-control -p krs-cli
cargo build -p krs-agent --features nucleus

./target/debug/krs-control &
sudo ./target/debug/krs-agent --node-name linux-1 --runtime nucleus &
./target/debug/krsctl apply -f examples/demo.yaml
```

## Tests & Benchmarks

```bash
cargo test --workspace
cargo run --release -p krs-control --example bench
```

## License

Dual-licensed under [MIT](LICENSE) or Apache-2.0.
