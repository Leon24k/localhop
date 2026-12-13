# Changelog

All notable changes to `localhop` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
- **One slow client no longer freezes a whole tunnel.** All streams of a tunnel share one WebSocket, and the relay waited on each stream's buffer while it read that socket. A public client that stopped reading a large download (or a proxied WebSocket) therefore blocked every other request on the same tunnel, and a local app that read an upload slowly did the same in the other direction. Streamed bodies and proxied WebSockets now use per-stream flow control (see below), so a slow consumer pauses only its own stream.
- **Abort signals are never dropped.** `Cancel` frames from the relay were sent with a non-blocking `try_send` and were lost when the outbound queue was full, which left the CLI streaming a response that nobody read. They are now always delivered.
- **Requests that arrive while a tunnel disconnects fail at once.** A request could look up a tunnel, and register itself just after the relay had cleaned that tunnel up. It then waited for the full upstream timeout (60 s by default) before answering. The relay now marks a session closed before the cleanup and such a request gets `502` immediately.
- **A public client that leaves early no longer leaves work behind.** When a public client disconnected before the response started, the relay told nobody, and the local app kept working on a response that had no reader. The relay now sends `Cancel` for that request, and the CLI drops its connection to the local app. The same applies to a WebSocket: the CLI now gets `WsClose` when the public client leaves during the upgrade, or when the local app does not accept the WebSocket in time.
- **Unread uploads stop crossing the tunnel.** When the local app answers before it has read the whole request body, the relay stops forwarding the rest of that upload to the CLI.

### Added
- **Per-stream flow control (`WindowUpdate`, tag `0x13`):** Each streamed request or response body, and each direction of a proxied WebSocket, has a `1 MiB` credit window, in the style of HTTP/2. The sender waits when the window is empty, and the receiver returns credit as the public client (or the local app) reads. The relay enforces the window: a client that sends past its credit loses only that stream, so relay memory per stream stays bounded. HTTP body data is split into frames of at most `256 KiB`; a WebSocket message costs at most `512 KiB` of credit, and every frame costs at least `256` bytes, so empty frames cannot pile up in a queue for free.
- **Protocol version negotiation:** `Hello` and `Welcome` now carry `protocol_version` (currently `2`). Each side uses the highest version both know. A `0.3.x` CLI works with a new relay and a new CLI works with a `0.3.x` relay; those tunnels run without flow control. `GET /_localhop/health` reports the relay's `protocol_version`.
- **First-run hint when the relay is unreachable:** `localhop 3000` without `--server` targets a relay on `127.0.0.1:8080`. When nothing listens there, the CLI now prints how to start `localhop-server` or point at a deployed relay, once, instead of only repeating `Connection refused`. For a remote relay it prints the health-check URL to try.
- **End-to-end test suite:** The real CLI session loop now runs against the real relay in tests, covering stalled downloads, stalled uploads, stalled WebSockets, 12 MiB bodies in both directions, reconnecting after a dropped connection, and chaos faults.
- **Trusted proxy hop count (`--trusted-proxy-hops` / `LOCALHOP_TRUSTED_PROXY_HOPS`, default `1`):** With `--trust-proxy`, `localhop-server` now takes the client IP from the `X-Forwarded-For` entry that many positions from the right. Relays behind more than one proxy (for example a CDN and a load balancer) can now rate limit real clients instead of the nearest proxy. The resolved address and the full chain are logged at `debug` level when a tunnel connects.

### Changed
- **Benchmark covers more and samples more:** `./scripts/bench.sh` now sends `30,000` requests (was `3,000`) and adds a `512 MiB` streamed download, the path that uses multi-frame streaming and flow control. `BENCH_REQUESTS`, `BENCH_CONCURRENCY` and `BENCH_DOWNLOAD_MIB` change the run without a rebuild. All figures in the README and on the website were measured again with this version (median of three runs); the older figures came from several different versions.
- **Minimum Rust version is declared and checked:** the crates now set `rust-version = "1.88"`, so `cargo install` on an older toolchain fails with a clear message instead of a syntax error. The docs said `1.85`, which never worked. CI checks the workspace on 1.88.
- **Relay Docker image:** built with `--locked` from `Cargo.lock`, and runs as a non-root user.
- **CI:** tests now also run on macOS and Windows, the shell installer and the npm wrapper are run against the latest release, and the relay Docker image is built and health-checked on every push.

### Security
- **Frame decoder bounds:** `localhop-protocol` now checks the header count and inline body length against the bytes that remain in the frame before it reserves memory. Fuzz-style tests cover truncated, corrupted and random frames.

## [0.3.1] - 2026-12-13

### Fixed
- **Truncated body integrity across relay and CLI:**
  - Streaming uploads that exceed `--max-body-bytes` now send `Frame::Cancel` (instead of `Frame::RequestEnd`) so the local app does not receive a cut-off request as complete, and return `413 Payload Too Large` to the public client. Public upload read errors also cancel rather than terminating cleanly.
  - Streaming local responses that fail mid-body now send `Frame::Cancel` (instead of `Frame::ResponseEnd`), causing `localhop-server` to abort the public HTTP response body with an error rather than delivering a short body as complete.
  - Inline local response body read errors now return `502 Bad Gateway` and record an error in the Inspector instead of serving an empty body with the original status.
  - Tunnel teardown on `localhop-server` now fails all in-flight streamed downloads with an I/O error before clearing pending entries.
- **CLI half-open relay detection:** `localhop` now applies a 20-second read timeout to the relay WebSocket loop, ends the session if the 5-second ping sender fails, and aborts all in-flight HTTP forwarding tasks on disconnect.

### Security
- **Reverse-proxy header trust (`--trust-proxy` / `LOCALHOP_TRUST_PROXY`, default `false`):** `localhop-server` no longer trusts client-supplied `X-Forwarded-For`, `X-Forwarded-Host`, or `X-Forwarded-Proto` headers unless `--trust-proxy` is enabled (enabled in `render.yaml`). When enabled, rate limiting uses the last `X-Forwarded-For` entry appended by the nearest proxy.
- **Bounded rate-limiter eviction:** `IpRateLimiter` now throttles expired-entry sweeps to at most once per second and refuses unbounded map growth when at capacity.
- **Tunnel registration limits:** Added per-IP simultaneous tunnel caps (`--max-tunnels-per-ip` / `LOCALHOP_MAX_TUNNELS_PER_IP`, default `10`, `0` = unlimited), atomic global `max_tunnels` slot reservation, and per-IP rate limiting on `/_localhop/ws`.
- **Installer SHA-256 verification:** Both `npm/localhop/install.js` and `scripts/install.sh` now download `SHA256SUMS.txt` from the GitHub Release and verify the archive SHA-256 checksum before extracting.
- **Inspector DNS-rebinding protection:** All local Inspector routes (`/`, `/api/state`, `/api/events`, and POST endpoints) now reject requests with `403 Forbidden` unless the `Host` header exactly matches `127.0.0.1:<port>`, `localhost:<port>`, or `[::1]:<port>`.

## [0.3.0] - 2026-11-23

### Added
- **Zero-JSON binary header codec (`localhop-protocol`):** Replaced `serde_json` on hot-path `RequestHead` and `ResponseHead` frames with a compact length-prefixed binary wire format.
- **Single-frame inline HTTP transport (`RequestInline` `0x11`, `ResponseInline` `0x12`):** Small requests and responses up to `16 KiB` (REST JSON APIs, Stripe/GitHub webhooks) cross the tunnel in 1 binary frame in and 1 binary frame out with zero streaming channel allocations on the relay.
- **Built-in Live Chaos & Fault Injection:** Simulate artificial latency (`--chaos-delay-ms`), random jitter (`--chaos-jitter-ms`), synthetic HTTP error rates (`--chaos-fail-rate`, `--chaos-fail-status`), and path-prefix scoping (`--chaos-path`) from the CLI or live in real time inside the `:4040` Inspector UI (`POST /api/chaos`). Zero overhead when disabled (single relaxed atomic check).

## [0.2.0] - 2026-11-22

### Added
- **Stream cancellation (`Frame::Cancel`, tag `0x10`):** When a public client disconnects mid-stream, `localhop-server` immediately cancels the in-flight upstream task on the CLI client to prevent wasted local CPU and bandwidth.
- **Automatic `gzip` and `deflate` preview decompression** in the Live Inspector UI (`flate2`, bounded to `128 KiB`), so compressed API JSON renders cleanly instead of `<binary payload>`.
- **Per-IP token-bucket rate limiter** on `localhop-server` (`--rate-limit-rps` / `LOCALHOP_RATE_LIMIT_RPS`, returning `429 Too Many Requests` with `Retry-After: 1`; enabled at `100 req/s` in `render.yaml`).
- **Path-routing `Location` redirect rewriting:** Relative `Location: /...` headers are automatically prefixed with `/t/<id>` in path-routing mode.
- **Custom header injection (`-H "Key: Value"`)** and **multi-tunnel configuration (`--config localhop.toml`)** so multiple local ports can run together under one inspector.
- **Automated release pipeline:** GitHub Actions upgrades to Node 24-native actions, generates a `localhop.rb` Homebrew formula on every tag release, and supports automatic `crates.io` + `npm` publishing via repository secrets (`CARGO_REGISTRY_TOKEN`, `NPM_TOKEN`), plus `./scripts/release.sh`.
- **1-Click Deploy to Render** buttons in README and live website, plus real Inspector UI screenshot in README.

### Performance
- **Zero-body request fast path (`has_body`):** Skips body-streaming task spawning, extra `mpsc` channels, and `RequestEnd` frames for empty-body HTTP requests (`GET`, `HEAD`, `DELETE`).
- **Batched WebSocket writer (`feed` + `try_recv` + `flush`):** Coalesces up to 32 queued tunnel frames (such as `ResponseHead` + `ResponseBody` + `ResponseEnd`) into a single TCP write syscall.
- **`TCP_NODELAY` on tunnel WebSockets:** Enabled `disable_nagle = true` in `tokio-tungstenite` client connections to eliminate Nagle/Delayed-ACK latency stalls.
- **Zero-overhead headless mode (`--no-inspector`):** Completely bypasses body preview copying, decompression, and inspector `RwLock` contention when disabled.
- **Zero-allocation header filtering:** Replaced `to_ascii_lowercase()` heap allocations in `is_hop_by_hop_header` with `eq_ignore_ascii_case`.

### Fixed
- Fixed `.github/workflows/release.yml` job-level `secrets.*` validation error by moving token checks into step-level environment guards.
- Fixed multi-tunnel replay routing in the Live Inspector so replayed requests target the original tunnel port.
- Normalized `npm/localhop/package.json` `repository.url` to `git+https://github.com/Leon24k/localhop.git`.

## [0.1.0] - 2026-11-22

### Added
- **Zero-copy binary multiplexing protocol** (`localhop-protocol`) over a single persistent WebSocket tunnel with `9 B` body frame headers and continuous `Ping`/`Pong` RTT telemetry.
- **Lock-free Axum streaming relay** (`localhop-server`) supporting zero-config path routing (`/t/<id>/...`) and optional wildcard subdomain routing (`LOCALHOP_BASE_DOMAIN`).
- **Full WebSocket passthrough** for proxied local apps (Vite HMR, Next.js Fast Refresh, Socket.IO, custom WebSocket servers).
- **Seamless CLI** (`localhop <port>`) with automatic reconnect & backoff reset, keep-alive pooled Hyper forwarding, `--basic-auth`, `--preserve-host`, and `--quiet`.
- **Built-in Live HTTP & Webhook Inspector UI (`127.0.0.1:4040`)** with live SSE streaming, bounded 200-entry ring buffer, 1-click Replay, Edit & Replay, Copy as cURL, offline JSON fixture Export/Import, and localhost Origin CSRF protection.
- **Relay security & abuse hardening:** constant-time token & Basic Auth verification, `--max-tunnels`, `--max-body-bytes` (`413 Payload Too Large`), and idle/zombie tunnel eviction (`--idle-timeout-secs`).
- **Distribution & deployment:** published on `crates.io` and `npm`, multi-stage `Dockerfile`, Render free-tier `render.yaml`, GitHub Actions CI & cross-platform release workflows, macOS/Linux `install.sh`, and live GitHub Pages website & docs.
