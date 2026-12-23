# Security Policy

## Scope Note for `v0.1.0`

`krs` `v0.1.0` is designed for **learning, local development, and trusted single-host or LAN clusters**. It does **not** yet implement mTLS, authentication, RBAC, or multi-tenant isolation between `krsctl`, `krs-control`, and `krs-agent`. Do **not** expose the `krs-control` HTTP API (`8080`) or agent hub (`9090`) directly to the public internet.

## Reporting a Vulnerability

If you find a security issue, please avoid opening a public issue with exploit details. Instead, report it privately via GitHub Security Advisories on [`sumant1122/krs`](https://github.com/sumant1122/krs/security/advisories/new) or contact the maintainer directly.
