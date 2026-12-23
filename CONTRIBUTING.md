# Contributing to `krs`

Thanks for your interest in contributing to `krs`!

## Development Setup

- **Rust**: 1.85+ (workspace uses `edition = "2024"`)
- **macOS / cross-platform core work**: works directly with `cargo test --workspace` (the `nucleus` feature is Linux-only).
- **Linux container runtime testing** (`--features nucleus`): requires Linux kernel 4.18+ (cgroups v2, OverlayFS), `libseccomp-dev`, `pkg-config`, `iproute2`, `iptables`, and `util-linux`.

```bash
cargo test --workspace
cargo build -p krs-agent --features nucleus   # Linux only
```

## Branch Workflow

- `nucleus-runtime` is the active staging/development branch.
- `main` only receives changes after automated tests pass and manual validation is complete.
- Please open pull requests against `nucleus-runtime` (or `main` for documentation-only fixes).

## Pull Request Checklist

- Keep changes small and focused.
- Run `cargo test --workspace` before submitting.
- Update `ROADMAP.md` or `README.md` if behavior or CLI flags change.
- For Linux runtime changes, note how you verified them (e.g., Ubuntu kernel version, `krsctl up --runtime nucleus`, sample manifest).

## License

By contributing, you agree that your contributions will be licensed under the [Apache License, Version 2.0](LICENSE).
