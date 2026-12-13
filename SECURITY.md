# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in `localhop` or `localhop-server`, please **do not** open a public GitHub issue.

Instead, report it privately via GitHub Security Advisories on this repository (`Security → Advisories → Report a vulnerability`), or contact the maintainer directly. Please include:

- Steps to reproduce or a minimal proof of concept
- Affected crate(s) and version(s)
- Potential impact

We aim to acknowledge reports within 48 hours and release a fix as quickly as possible.

## Security Architecture Notes

- **Relay Authentication (`LOCALHOP_AUTH_TOKEN`):** Verified using constant-time byte comparison to prevent timing side-channels.
- **Per-Tunnel Basic Auth (`--basic-auth user:pass`):** Enforced at the relay edge in constant time before forwarding traffic to your local machine.
- **Abuse & Resource Limits:** `localhop-server` enforces configurable caps on simultaneous tunnels (`--max-tunnels`), per-IP simultaneous tunnels (`--max-tunnels-per-ip`), request body size (`--max-body-bytes`), per-IP request and tunnel-registration rate limits (`--rate-limit-rps`), per-request timeouts (`--timeout-secs`), and idle/zombie tunnel eviction (`--idle-timeout-secs`). Proxy headers (`X-Forwarded-For`, `X-Forwarded-Host`, `X-Forwarded-Proto`) are ignored unless `--trust-proxy` (`LOCALHOP_TRUST_PROXY=true`) is explicitly enabled. With it enabled, the client IP is the `X-Forwarded-For` entry `--trusted-proxy-hops` positions from the right (default `1`), because entries further left are supplied by the client and can be forged. Set the hop count to match the number of proxies in front of your relay.
- **Path Mode vs. Subdomain Origin Isolation:** In path routing mode (`/t/<id>/`), all tunnels on a relay share a single browser origin (`https://<relay-host>`), so cookies, `localStorage`, and same-origin scripts are shared across tunnels. Shared or multi-tenant relays should always use subdomain mode (`LOCALHOP_BASE_DOMAIN`) so each tunnel gets its own isolated origin (`https://<id>.<base-domain>`).
- **Local Inspector (`127.0.0.1:4040`):** Binds exclusively to loopback (`127.0.0.1`), validates the HTTP `Host` header on every route to block DNS-rebinding attacks, and validates the HTTP `Origin` header on mutating endpoints (`/api/replay`, `/api/chaos`, `/api/clear`) to block cross-origin browser CSRF attacks.
- **TLS:** Always run public relays behind HTTPS/WSS (e.g., Render, Cloudflare, Caddy, or Nginx TLS termination) so tunnel traffic and credentials are encrypted in transit.
