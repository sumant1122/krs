# krs

A lightweight, fast Kubernetes-inspired container orchestrator written in Rust.

`krs` collapses Kubernetes' multi-process control plane into a single low-overhead binary (`krs-control`), replaces external `etcd` round-trips with an embedded revisioned state store (`redb` + in-memory watch cache), and pushes incremental pod assignments directly to worker nodes (`krs-agent`) over persistent framed TCP streams.

On Linux, `krs-agent` embeds [`Nucleus`](https://github.com/sumant1122/Nucleus) (`nucleus-core`) **directly in-process** with zero extra daemon hop — giving you real namespaces, cgroups v2, OverlayFS, `pivot_root`, bridge networking, persistent bind-mount volumes, and automatic OCI image pulling from Docker Hub / GHCR via `oci-client`.

## Highlights

- **Fast single-binary control plane** (`krs-control`): `axum` REST/SSE API, event-driven least-allocated scheduler, `Deployment` controller with zero-downtime rolling updates & exponential failure backoff, node-lease failover, and a lightweight L4 TCP round-robin `Service` proxy.
- **Embedded state store** (`krs-store`): lock-light in-memory hot cache with monotonic revisions, bounded watch replay ring buffer, and optional durable `redb` persistence.
- **In-process Linux runtime** (`krs-runtime`): embeds `nucleus-core` directly (no `docker`, `containerd`, or `runc` daemon), plus a built-in Rust OCI image puller (`oci-client`) for Docker Hub / GHCR images.
- **Developer ergonomics** (`krsctl`): `up` (single-command local cluster), `doctor` (host readiness check), multi-document YAML (`---`), `describe`, `logs -f`, `exec`, `scale`, and `watch`.
- **Observability & probes**: container crash monitoring with restart policies, HTTP/TCP liveness & readiness probes.
- **Benchmark**: schedules **1,000 pods across 50 nodes in ~22 ms (~45k pods/sec)** in `--release` mode.

## Workspace Layout

```text
crates/
├── krs-core/      # Shared specs, statuses, Services, watch events, wire protocol
├── krs-store/     # In-memory revisioned store + optional redb persistence
├── krs-runtime/   # ContainerRuntime trait: Nucleus (Linux) + OCI image puller
├── krs-control/   # API server, scheduler, controllers, service proxy, agent hub
├── krs-agent/     # Worker node daemon
└── krs-cli/       # krsctl CLI (including `up` and `doctor`)
examples/
├── nginx.yaml     # Single Deployment manifest (nginx:alpine)
└── stack.yaml     # Multi-doc Deployment + Service manifest
ROADMAP.md         # Known caveats and planned features
```

## Quick Start (Linux with Nucleus)

Requires Linux kernel 4.18+ (cgroups v2, OverlayFS).

### Option 1: Download prebuilt release (no Rust needed)

Install runtime packages (Ubuntu / Debian):
```bash
sudo apt-get update && sudo apt-get install -y \
  libseccomp2 iproute2 iptables util-linux curl
```

Download and extract the latest release (`x86_64` or `aarch64`):
```bash
VERSION=v0.1.0
ARCH=$(uname -m) # x86_64 or aarch64
curl -LO "https://github.com/sumant1122/krs/releases/download/${VERSION}/krs-${VERSION}-linux-${ARCH}.tar.gz"
tar -xzf "krs-${VERSION}-linux-${ARCH}.tar.gz"
cd "krs-${VERSION}-linux-${ARCH}"
```

Check host readiness and start `krs`:
```bash
sudo ./krsctl doctor
sudo ./krsctl up --runtime nucleus
```

### Option 2: Build from source

Requires Rust 1.85+ and `libseccomp-dev`:
```bash
sudo apt-get update && sudo apt-get install -y \
  build-essential pkg-config libseccomp-dev iproute2 iptables util-linux curl git

cargo build --release -p krs-control -p krs-cli
cargo build --release -p krs-agent --features nucleus

sudo ./target/release/krsctl doctor
sudo ./target/release/krsctl up --runtime nucleus
```

*(For multi-node setups, run `krs-control` and `sudo krs-agent --node-name <name> --control-addr <control-ip>:9090 --runtime nucleus` separately.)*

### Deploy & interact (in a second terminal)

```bash
# Multi-document YAML: Deployment (nginx:alpine) + Service proxy on port 8088
./krsctl apply -f examples/stack.yaml
./krsctl get nodes
./krsctl get pods
./krsctl get services

# Hit the round-robin Service proxy
curl http://127.0.0.1:8088

# Inspect, stream logs, exec, scale, clean up
./krsctl describe deployment web
./krsctl describe pod <pod-name>
./krsctl logs -f <pod-name>
./krsctl exec <pod-name> -- uname -a
./krsctl scale web --replicas 4
./krsctl delete service web-svc
./krsctl delete deployment web
```
*(Prefix with `./target/release/` if running from a source build.)*

See [ROADMAP.md](ROADMAP.md) for current caveats and upcoming v0.2 features.

## Tests & Benchmarks

```bash
cargo test --workspace
cargo run --release -p krs-control --example bench
```

## License

Dual-licensed under [MIT](LICENSE) or Apache-2.0.
