# `krs` Roadmap & Known Caveats

Living backlog of known issues encountered during testing and features planned for future iterations.

## Known Caveats & Bugs

### Upstream (`sumant1122/Nucleus`)
- [ ] **`krsctl exec` fails with `nsenter: unrecognized option '--fork'`**
  - Encountered on Ubuntu (`krs-dev` Linux 7.2.12 aarch64, `util-linux`).
  - The full RPC round-trip (`krsctl` → `krs-control` → `krs-agent` → `nucleus_core::exec_command`) works; the flag passed by `Nucleus`'s `exec_command` needs fixing upstream, then bump the pinned `rev` in `crates/krs-runtime/Cargo.toml`.
- [ ] **Loopback host-port forwarding (`127.0.0.1:<host_port>`)**
  - `curl http://127.0.0.1:8088` did not connect to a DNAT-mapped `Nucleus` container port without `route_localnet`.
  - Workaround: reach containers via their pod IP (`10.0.0.x:port`) or via a `krs` `Service` manifest (TCP round-robin proxy on `127.0.0.1:<service.port>`).
- [ ] **`WorkingDir: "/"` rejected by `Nucleus`**
  - Workaround currently lives in `krs-runtime` (`oci.rs` and `nucleus.rs` normalize `"/"` to `None`). Consider accepting `"/"` directly in `Nucleus`.
- [ ] **OCI image pulling currently lives in `krs-runtime`**
  - Works with `Nucleus` today (`crates/krs-runtime/src/oci.rs`), but could optionally move upstream into `nucleus-core` so standalone `Nucleus` users also get Docker Hub / GHCR support.

### `krs` Core
- [ ] **Merge `nucleus-runtime` into `main`** once Linux testing on a second machine looks good, so a plain `git clone` gets everything by default.
- [ ] **Clean up `Service` proxy listeners on node/agent disconnect** and add pod-IP reachability verification across multiple nodes (currently assumes pod IP is directly routable from `krs-control`).
- [ ] **Node agent reconnect & graceful pod re-adoption** after `krs-agent` restarts without killing running `Nucleus` containers.
- [ ] **OCI pull edge cases**:
  - Private registry auth (GHCR tokens / Docker credentials).
  - Layer caching / deduplication across images sharing base layers.
  - `krsctl images` / image pruning.
- [ ] **Log streaming cleanup**: check trailing newlines & very large log files on `krsctl logs`.
- [ ] **Remove unused `anyhow` warning on non-Linux builds** (`crates/krs-runtime/Cargo.toml` can move `anyhow` under `[target.'cfg(target_os = "linux")'.dependencies]`).

---

## Planned Features (Hobbyist-Friendly Small Clusters)

### High Priority (DX & Daily Usability)
- [ ] **Multi-document YAML (`---`)** in `krsctl apply -f` so an entire app (`Deployment` + `Service`) can live in one file.
- [ ] **`krsctl describe <pod|deployment|service>`** showing events, status messages, restart count, probes, and container ID.
- [ ] **Live log streaming (`krsctl logs -f <pod>`)** instead of one-shot tail.
- [ ] **Persistent volumes (bind mounts / named host dirs)** mapped to `Nucleus`'s `ContainerConfig.volumes` so stateful apps (Postgres, Redis, SQLite) survive restarts.
- [ ] **Rolling updates on `Deployment`** — hash `PodSpec` and replace pods incrementally when image/env/command changes instead of leaving old pods running.
- [ ] **`krsctl doctor`** — verify host kernel version, cgroups v2, OverlayFS, `libseccomp`, `ip`, `iptables`, and `nsenter`.
- [ ] **Single-command local runner (`krs dev` / `krs up`)** — spin up `krs-control` + a local `krs-agent` in one command.

### Medium Priority (App Networking & Config)
- [ ] **Service discovery by name** (embedded DNS responder or managed `/etc/hosts`) so pods can reach `http://redis:6379` by name.
- [ ] **`ConfigMap` & `Secret`** (simple `redb`-backed key/value objects injected as pod `env`).
- [ ] **CPU/memory usage reporting (`krsctl top`)** using `nucleus_core::ContainerStats`.

### Deferred (Production / Large Clusters)
- [ ] **Multi-node HA / Raft** (`openraft`) so multiple `krs-control` instances share consensus and fail over automatically.
- [ ] **mTLS / auth tokens** between `krsctl`, `krs-control`, and `krs-agent` for untrusted networks.
- [ ] **Cross-node overlay networking** so pods on different Linux hosts can reach each other's pod IPs directly.
