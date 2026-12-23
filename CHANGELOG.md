# Changelog

All notable changes to `krs` are documented in this file.

## [0.1.0] - 2026-12-23

### Added
- **Control plane (`krs-control`)**: single-binary `axum` REST/SSE API, event-driven least-allocated scheduler (~45k pods/sec in release benchmark), `Deployment` controller with zero-downtime 1-surge rolling updates and exponential failure backoff, node-lease failover, and lightweight L4 TCP round-robin `Service` proxy.
- **Embedded state store (`krs-store`)**: lock-light in-memory revisioned hot cache with watch replay ring buffer and optional durable `redb` persistence.
- **Linux runtime (`krs-runtime`)**: in-process `Nucleus` (`nucleus-core v0.5.0`) backend behind `--features nucleus`, plus a built-in Rust OCI image puller (`oci-client`) supporting Docker Hub / GHCR images, multi-arch resolution, whiteouts, and `Entrypoint`/`Cmd`/`Env`/`WorkingDir` defaults.
- **Persistent volumes**: bind-mount support (`source:destination[:ro]`) forwarded to `Nucleus`.
- **Worker agent (`krs-agent`)**: framed TCP push sync, crash monitoring with restart policies (`Always`/`OnFailure`/`Never`), HTTP/TCP liveness & readiness probes, and RPC handlers for `logs` and `exec`.
- **CLI (`krsctl`)**: `up` (single-command local cluster), `doctor` (host check), multi-document YAML (`---`) `apply`, `get`, `describe`, `scale`, `delete`, `logs [-f]`, `exec`, and `watch`.
- **Release automation**: GitHub Actions workflows for CI and tagged `x86_64` / `aarch64` Linux release tarballs with `SHA256SUMS`.
