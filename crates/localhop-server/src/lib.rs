use axum::{
    Json, Router,
    body::{Body, HttpBody},
    extract::{
        ConnectInfo, FromRequest, Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use clap::Parser;
use dashmap::DashMap;
use futures_util::{SinkExt, Stream, StreamExt};
use http_body_util::BodyExt;
use localhop_protocol::{
    FLOW_CONTROL_VERSION, Frame, Hello, INLINE_BODY_LIMIT, PROTOCOL_VERSION, ProtocolErrorMsg,
    RequestHead, RequestInline, ResponseHead, ResponseInline, Welcome, WsOpen, WsOpened,
    constant_time_eq,
    flow::{
        Push, STREAM_WINDOW, SendWindow, StreamReceiver, StreamSender, split_body, stream_channel,
    },
    format_basic_auth_header, is_hop_by_hop_header, is_valid_tunnel_id, negotiate_version,
};
use rand::Rng;
use serde::Serialize;
use std::{
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

const OUTBOUND_CHANNEL_CAPACITY: usize = 512;
const MAX_TRACKED_RATE_LIMIT_IPS: usize = 10_000;
const RELAY_LANDING_HTML: &str = include_str!("landing.html");

#[derive(Parser, Debug, Clone)]
#[command(
    name = "localhop-server",
    version,
    about = "Ultra-low-latency public relay server for localhop"
)]
pub struct Config {
    /// Interface address to bind to
    #[arg(long, env = "LOCALHOP_BIND", default_value = "0.0.0.0")]
    pub bind: String,

    /// Port to listen on (Render/Fly/Shuttle set PORT automatically)
    #[arg(short, long, env = "PORT", default_value_t = 8080)]
    pub port: u16,

    /// Optional public base URL (e.g. https://hop.example.com). Auto-detected if omitted.
    #[arg(long, env = "LOCALHOP_PUBLIC_URL")]
    pub public_url: Option<String>,

    /// Optional base domain for subdomain routing (e.g. hop.example.com -> <id>.hop.example.com)
    #[arg(long, env = "LOCALHOP_BASE_DOMAIN")]
    pub base_domain: Option<String>,

    /// Optional shared secret required by CLI clients to open tunnels
    #[arg(long, env = "LOCALHOP_AUTH_TOKEN")]
    pub auth_token: Option<String>,

    /// Per-request upstream response timeout in seconds
    #[arg(long, env = "LOCALHOP_TIMEOUT_SECS", default_value_t = 60)]
    pub timeout_secs: u64,

    /// Maximum simultaneous active tunnels allowed on this relay
    #[arg(long, env = "LOCALHOP_MAX_TUNNELS", default_value_t = 1000)]
    pub max_tunnels: usize,

    /// Maximum simultaneous active tunnels allowed per client IP (0 = unlimited)
    #[arg(long, env = "LOCALHOP_MAX_TUNNELS_PER_IP", default_value_t = 10)]
    pub max_tunnels_per_ip: usize,

    /// Maximum allowed HTTP request body size in bytes (default: 50 MiB)
    #[arg(long, env = "LOCALHOP_MAX_BODY_BYTES", default_value_t = 52_428_800)]
    pub max_body_bytes: u64,

    /// Disconnect idle/zombie tunnels if no frame or ping arrives within this many seconds
    #[arg(long, env = "LOCALHOP_IDLE_TIMEOUT_SECS", default_value_t = 45)]
    pub idle_timeout_secs: u64,

    /// Per-IP HTTP request rate limit in requests/sec (0 = unlimited)
    #[arg(long, env = "LOCALHOP_RATE_LIMIT_RPS", default_value_t = 0)]
    pub rate_limit_rps: u32,

    /// Trust X-Forwarded-For, X-Forwarded-Host, and X-Forwarded-Proto from a reverse proxy
    #[arg(long, env = "LOCALHOP_TRUST_PROXY", default_value_t = false)]
    pub trust_proxy: bool,

    /// Number of trusted reverse proxies in front of the relay. With `--trust-proxy`,
    /// the client IP is the Nth `X-Forwarded-For` entry counted from the right.
    #[arg(long, env = "LOCALHOP_TRUSTED_PROXY_HOPS", default_value_t = 1)]
    pub trusted_proxy_hops: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1".to_string(),
            port: 8080,
            public_url: None,
            base_domain: None,
            auth_token: None,
            timeout_secs: 60,
            max_tunnels: 1000,
            max_tunnels_per_ip: 10,
            max_body_bytes: 52_428_800,
            idle_timeout_secs: 45,
            rate_limit_rps: 0,
            trust_proxy: false,
            trusted_proxy_hops: 1,
        }
    }
}

impl Config {
    /// How many `X-Forwarded-For` entries, counted from the right, were appended by
    /// proxies the operator trusts. Zero means the header is ignored.
    fn proxy_hops(&self) -> usize {
        if self.trust_proxy {
            self.trusted_proxy_hops.max(1)
        } else {
            0
        }
    }
}

struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

struct IpRateLimiter {
    rps: f64,
    burst: f64,
    buckets: DashMap<IpAddr, TokenBucket>,
    started_at: Instant,
    last_sweep_ms: AtomicU64,
}

impl IpRateLimiter {
    fn new(rps: u32) -> Self {
        let rps_f = f64::from(rps);
        let burst = (rps_f * 2.0).max(1.0);
        Self {
            rps: rps_f,
            burst,
            buckets: DashMap::new(),
            started_at: Instant::now(),
            last_sweep_ms: AtomicU64::new(0),
        }
    }

    fn consume_token(entry: &mut TokenBucket, now: Instant, rps: f64, burst: f64) -> bool {
        let elapsed = now.duration_since(entry.last_refill).as_secs_f64();
        entry.tokens = (entry.tokens + elapsed * rps).min(burst);
        entry.last_refill = now;

        if entry.tokens >= 1.0 {
            entry.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    fn allow(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        if let Some(mut entry) = self.buckets.get_mut(&ip) {
            return Self::consume_token(&mut entry, now, self.rps, self.burst);
        }

        if self.buckets.len() >= MAX_TRACKED_RATE_LIMIT_IPS {
            let now_ms = now.duration_since(self.started_at).as_millis() as u64 + 1_000;
            let last = self.last_sweep_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last) >= 1_000
                && self
                    .last_sweep_ms
                    .compare_exchange(last, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                self.buckets
                    .retain(|_, b| now.duration_since(b.last_refill) < Duration::from_secs(60));
            }
            if self.buckets.len() >= MAX_TRACKED_RATE_LIMIT_IPS {
                return false;
            }
        }

        let mut entry = self.buckets.entry(ip).or_insert_with(|| TokenBucket {
            tokens: self.burst,
            last_refill: now,
        });
        Self::consume_token(&mut entry, now, self.rps, self.burst)
    }
}

type BodyItem = Result<Bytes, std::io::Error>;

enum IncomingResponse {
    /// Single-frame small response (`<= 16 KiB`): zero streaming channel allocation.
    Inline(ResponseInline),
    /// Multi-frame streamed response (large files, SSE, chunked bodies).
    Streamed(ResponseHead, StreamReceiver<BodyItem>),
}

enum PendingHttp {
    AwaitingHead(oneshot::Sender<IncomingResponse>),
    Streaming(StreamSender<BodyItem>),
}

/// One proxied WebSocket message: `(is_binary, payload)`.
type WsItem = (bool, Bytes);

struct PendingWs {
    opened_tx: Option<oneshot::Sender<WsOpened>>,
    msg_tx: StreamSender<WsItem>,
}

struct TunnelSession {
    outbound_tx: mpsc::Sender<Bytes>,
    pending_http: DashMap<u64, PendingHttp>,
    pending_ws: DashMap<u64, PendingWs>,
    next_req_id: AtomicU64,
    expected_basic_auth: Option<String>,
    /// True when the client negotiated per-stream flow control (protocol revision 2+).
    flow_control: bool,
    /// Send-side credit for everything streamed to the client: request bodies that
    /// are being uploaded and messages of proxied WebSockets, keyed by stream id.
    send_windows: DashMap<u64, Arc<SendWindow>>,
    /// Set when the tunnel connection has ended, before its pending requests are
    /// failed. A request that registers itself after that point must not wait.
    closed: AtomicBool,
}

impl TunnelSession {
    fn new(
        outbound_tx: mpsc::Sender<Bytes>,
        basic_auth: Option<String>,
        flow_control: bool,
    ) -> Self {
        Self {
            outbound_tx,
            pending_http: DashMap::new(),
            pending_ws: DashMap::new(),
            next_req_id: AtomicU64::new(1),
            expected_basic_auth: basic_auth.map(|creds| format_basic_auth_header(&creds)),
            flow_control,
            send_windows: DashMap::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// True once the tunnel connection has ended.
    ///
    /// A handler looks up the session and registers its request in two steps, and
    /// the tunnel can go away in between. Teardown sets this flag first and clears
    /// the pending maps second, so a handler that checks the flag right after it
    /// registered is either cleared by teardown or sees the flag. Without the check
    /// such a request would sit in a dead session until the upstream timeout.
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Queues a small control frame from a context that cannot wait.
    ///
    /// A lost `Cancel` leaves the client working for nobody and a lost `WindowUpdate`
    /// stalls a stream for good, so a full outbound queue hands the frame to a task
    /// instead of dropping it.
    fn send_control(&self, frame: Frame) {
        let Ok(bytes) = frame.encode() else {
            return;
        };
        if let Err(mpsc::error::TrySendError::Full(bytes)) = self.outbound_tx.try_send(bytes)
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let outbound_tx = self.outbound_tx.clone();
            runtime.spawn(async move {
                let _ = outbound_tx.send(bytes).await;
            });
        }
    }

    /// Stops sending on a stream (an upload or a proxied WebSocket): nobody will
    /// read the rest. A sender that waits for credit wakes up and gives up.
    fn close_send(&self, req_id: u64) {
        if let Some((_, window)) = self.send_windows.remove(&req_id) {
            window.close();
        }
    }

    /// Forgets a request that ended without a response from the tunnel.
    fn abandon(&self, req_id: u64) {
        self.pending_http.remove(&req_id);
        self.close_send(req_id);
    }

    /// Ends a proxied WebSocket in both directions.
    fn close_ws(&self, req_id: u64) {
        self.pending_ws.remove(&req_id);
        self.close_send(req_id);
    }
}

/// Streams body chunks from a tunnel and automatically sends `Frame::Cancel`
/// if the public HTTP client disconnects before `ResponseEnd`.
///
/// Each chunk handed to the public connection frees room in the stream window, and
/// that credit goes back to the client so it can send more. A public client that
/// stops reading therefore pauses only its own stream.
struct CancelOnDropStream {
    inner: StreamReceiver<BodyItem>,
    session: Arc<TunnelSession>,
    req_id: u64,
    completed: bool,
}

impl Stream for CancelOnDropStream {
    type Item = BodyItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let res = this.inner.poll_recv(cx);
        match &res {
            Poll::Ready(None | Some(Err(_))) => this.completed = true,
            Poll::Ready(Some(Ok(_))) => {
                if this.session.flow_control
                    && let Some(credit) = this.inner.take_credit()
                {
                    this.session.send_control(Frame::WindowUpdate {
                        req_id: this.req_id,
                        credit,
                    });
                }
            }
            Poll::Pending => {}
        }
        res
    }
}

impl Drop for CancelOnDropStream {
    fn drop(&mut self) {
        self.session.close_send(self.req_id);
        if !self.completed {
            self.session.pending_http.remove(&self.req_id);
            self.session.send_control(Frame::Cancel {
                req_id: self.req_id,
            });
        }
    }
}

/// Cleans up a request whose handler ends before the response arrives.
///
/// The HTTP server drops the handler when the public client disconnects, and no
/// code after the current `await` runs in that case. Without this guard the tunnel
/// client is never told: the local app keeps working for a reader that is gone, and
/// a streamed response then waits for stream credit that nobody will send.
struct PendingRequestGuard {
    session: Arc<TunnelSession>,
    req_id: u64,
    /// True once the request is on its way to the tunnel client, which must then
    /// be told to stop.
    sent: bool,
    armed: bool,
}

impl PendingRequestGuard {
    /// The response arrived: the request is no longer pending.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for PendingRequestGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.session.abandon(self.req_id);
        if self.sent {
            self.session.send_control(Frame::Cancel {
                req_id: self.req_id,
            });
        }
    }
}

/// Ends a proxied WebSocket when its handler ends, for whatever reason.
///
/// This covers the normal end of the bridge and also the cases where no code
/// runs afterwards: the local app does not answer in time, or the public client
/// disconnects during the upgrade.
struct WsGuard {
    session: Arc<TunnelSession>,
    req_id: u64,
    /// True once the tunnel client knows about this WebSocket and must be told
    /// that it is over.
    sent: bool,
}

impl Drop for WsGuard {
    fn drop(&mut self) {
        self.session.close_ws(self.req_id);
        if self.sent {
            self.session.send_control(Frame::WsClose {
                req_id: self.req_id,
            });
        }
    }
}

pub struct AppState {
    pub config: Config,
    tunnels: DashMap<String, Arc<TunnelSession>>,
    tunnels_per_ip: DashMap<IpAddr, usize>,
    reserved_tunnels: AtomicUsize,
    rate_limiter: Option<IpRateLimiter>,
    total_requests: AtomicU64,
    started_at: Instant,
}

struct TunnelSlotGuard {
    state: Arc<AppState>,
    per_ip: Option<IpAddr>,
    tunnel_id: Option<String>,
}

impl Drop for TunnelSlotGuard {
    fn drop(&mut self) {
        if let Some(id) = self.tunnel_id.take() {
            self.state.tunnels.remove(&id);
        }
        if let Some(ip) = self.per_ip.take() {
            use dashmap::mapref::entry::Entry;
            if let Entry::Occupied(mut o) = self.state.tunnels_per_ip.entry(ip) {
                if *o.get() <= 1 {
                    o.remove();
                } else {
                    *o.get_mut() -= 1;
                }
            }
        }
        self.state.reserved_tunnels.fetch_sub(1, Ordering::AcqRel);
    }
}

fn try_reserve_global_tunnel(state: &AppState) -> bool {
    let max = state.config.max_tunnels;
    let mut cur = state.reserved_tunnels.load(Ordering::Acquire);
    loop {
        if cur >= max {
            return false;
        }
        match state.reserved_tunnels.compare_exchange_weak(
            cur,
            cur + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
}

fn try_reserve_per_ip_tunnel(state: &AppState, ip: IpAddr) -> bool {
    let limit = state.config.max_tunnels_per_ip;
    if limit == 0 {
        return true;
    }
    use dashmap::mapref::entry::Entry;
    match state.tunnels_per_ip.entry(ip) {
        Entry::Occupied(mut o) => {
            if *o.get() >= limit {
                return false;
            }
            *o.get_mut() += 1;
            true
        }
        Entry::Vacant(v) => {
            v.insert(1);
            true
        }
    }
}

impl AppState {
    pub fn active_tunnels(&self) -> usize {
        self.tunnels.len()
    }
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    active_tunnels: usize,
    max_tunnels: usize,
    total_requests: u64,
    uptime_secs: u64,
    subdomain_routing: bool,
    auth_required: bool,
    rate_limit_rps: u32,
    protocol_version: u32,
}

pub fn build_router(config: Config) -> (Router, Arc<AppState>) {
    let rate_limiter = if config.rate_limit_rps > 0 {
        Some(IpRateLimiter::new(config.rate_limit_rps))
    } else {
        None
    };

    let state = Arc::new(AppState {
        config,
        tunnels: DashMap::new(),
        tunnels_per_ip: DashMap::new(),
        reserved_tunnels: AtomicUsize::new(0),
        rate_limiter,
        total_requests: AtomicU64::new(0),
        started_at: Instant::now(),
    });

    let app = Router::new()
        .route("/_localhop/ws", get(ws_handler))
        .route("/_localhop/health", get(health_handler))
        .route("/t/{id}", axum::routing::any(path_tunnel_root))
        .route("/t/{id}/{*rest}", axum::routing::any(path_tunnel_rest))
        .fallback(fallback_handler)
        .with_state(state.clone());

    (app, state)
}

async fn health_handler(State(state): State<Arc<AppState>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        active_tunnels: state.tunnels.len(),
        max_tunnels: state.config.max_tunnels,
        total_requests: state.total_requests.load(Ordering::Relaxed),
        uptime_secs: state.started_at.elapsed().as_secs(),
        subdomain_routing: state.config.base_domain.is_some(),
        auth_required: state.config.auth_token.is_some(),
        rate_limit_rps: state.config.rate_limit_rps,
        protocol_version: PROTOCOL_VERSION,
    })
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    extensions: http::Extensions,
    State(state): State<Arc<AppState>>,
) -> Response {
    let peer_ip = extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let client_ip = extract_client_ip(&headers, peer_ip, state.config.proxy_hops());
    debug!(
        ?peer_ip,
        ?client_ip,
        forwarded_for = ?headers.get_all("x-forwarded-for").iter().collect::<Vec<_>>(),
        "tunnel client address resolved"
    );
    if let Some(limiter) = &state.rate_limiter
        && let Some(ip) = client_ip
        && !limiter.allow(ip)
    {
        return Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(http::header::RETRY_AFTER, "1")
            .body(Body::from("localhop: rate limit exceeded"))
            .unwrap_or_else(|_| StatusCode::TOO_MANY_REQUESTS.into_response());
    }

    let inferred_base = infer_public_base(&headers, &state.config);
    ws.on_upgrade(move |socket| handle_tunnel_socket(socket, state, inferred_base, client_ip))
}

fn infer_public_base(headers: &HeaderMap, config: &Config) -> String {
    if let Some(url) = &config.public_url {
        return url.trim_end_matches('/').to_string();
    }
    let host = if config.trust_proxy {
        headers
            .get("x-forwarded-host")
            .or_else(|| headers.get(http::header::HOST))
    } else {
        headers.get(http::header::HOST)
    }
    .and_then(|v| v.to_str().ok())
    .unwrap_or("127.0.0.1:8080");

    let proto = if config.trust_proxy {
        headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
    } else {
        None
    }
    .unwrap_or_else(|| {
        if host.starts_with("localhost") || host.starts_with("127.0.0.1") {
            "http"
        } else {
            "https"
        }
    });

    format!("{proto}://{host}")
}

fn build_public_url(tunnel_id: &str, inferred_base: &str, config: &Config) -> String {
    if let Some(base_domain) = &config.base_domain {
        let scheme = if base_domain.contains("localhost") || base_domain.starts_with("127.") {
            "http"
        } else {
            "https"
        };
        format!("{scheme}://{tunnel_id}.{base_domain}")
    } else {
        format!("{inferred_base}/t/{tunnel_id}")
    }
}

fn generate_tunnel_id() -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::rng();
    (0..8)
        .map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char)
        .collect()
}

async fn handle_tunnel_socket(
    socket: WebSocket,
    state: Arc<AppState>,
    inferred_base: String,
    client_ip: Option<IpAddr>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();

    let hello = match tokio::time::timeout(Duration::from_secs(10), ws_rx.next()).await {
        Ok(Some(Ok(Message::Binary(raw)))) => match Frame::decode(raw) {
            Ok(Frame::Hello(h)) => h,
            Ok(_) => {
                let _ = send_error_frame(&mut ws_tx, "expected Hello frame first").await;
                return;
            }
            Err(e) => {
                let _ = send_error_frame(&mut ws_tx, &format!("invalid frame: {e}")).await;
                return;
            }
        },
        _ => return,
    };

    if let Some(expected) = &state.config.auth_token {
        let ok = hello
            .token
            .as_deref()
            .is_some_and(|provided| constant_time_eq(provided.as_bytes(), expected.as_bytes()));
        if !ok {
            let _ =
                send_error_frame(&mut ws_tx, "unauthorized: invalid or missing auth token").await;
            return;
        }
    }

    if let Some(ref creds) = hello.basic_auth
        && !creds.contains(':')
    {
        let _ = send_error_frame(&mut ws_tx, "invalid basic_auth format: expected user:pass").await;
        return;
    }

    if !try_reserve_global_tunnel(&state) {
        let _ = send_error_frame(
            &mut ws_tx,
            "relay capacity reached: too many active tunnels",
        )
        .await;
        return;
    }

    let mut slot_guard = TunnelSlotGuard {
        state: state.clone(),
        per_ip: None,
        tunnel_id: None,
    };

    if state.config.max_tunnels_per_ip > 0
        && let Some(ip) = client_ip
    {
        if !try_reserve_per_ip_tunnel(&state, ip) {
            let _ = send_error_frame(
                &mut ws_tx,
                "per-ip tunnel limit reached: too many active tunnels from your ip",
            )
            .await;
            return;
        }
        slot_guard.per_ip = Some(ip);
    }

    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Bytes>(OUTBOUND_CHANNEL_CAPACITY);
    let protocol_version = negotiate_version(hello.protocol_version);
    let session = Arc::new(TunnelSession::new(
        outbound_tx.clone(),
        hello.basic_auth.clone(),
        protocol_version >= FLOW_CONTROL_VERSION,
    ));

    let tunnel_id = match register_tunnel(&state, hello, session.clone()) {
        Ok(id) => id,
        Err(msg) => {
            let _ = send_error_frame(&mut ws_tx, &msg).await;
            return;
        }
    };
    slot_guard.tunnel_id = Some(tunnel_id.clone());

    let public_url = build_public_url(&tunnel_id, &inferred_base, &state.config);
    info!(
        tunnel_id = %tunnel_id,
        public_url = %public_url,
        protocol_version,
        "tunnel connected"
    );

    let welcome = Frame::Welcome(Welcome {
        tunnel_id: tunnel_id.clone(),
        public_url,
        protocol_version: Some(protocol_version),
    });
    if let Ok(bytes) = welcome.encode()
        && ws_tx.send(Message::Binary(bytes)).await.is_err()
    {
        return;
    }

    let writer_handle = tokio::spawn(async move {
        while let Some(frame_bytes) = outbound_rx.recv().await {
            if ws_tx.feed(Message::Binary(frame_bytes)).await.is_err() {
                break;
            }
            for _ in 0..31 {
                match outbound_rx.try_recv() {
                    Ok(more) => {
                        if ws_tx.feed(Message::Binary(more)).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => break,
                }
            }
            if ws_tx.flush().await.is_err() {
                break;
            }
        }
    });

    let idle_timeout = Duration::from_secs(state.config.idle_timeout_secs);
    loop {
        let next_msg = match tokio::time::timeout(idle_timeout, ws_rx.next()).await {
            Ok(Some(Ok(msg))) => msg,
            Ok(Some(Err(e))) => {
                debug!(tunnel_id = %tunnel_id, error = %e, "tunnel read error");
                break;
            }
            Ok(None) => break,
            Err(_) => {
                warn!(
                    tunnel_id = %tunnel_id,
                    "evicting idle/zombie tunnel after {}s",
                    state.config.idle_timeout_secs
                );
                break;
            }
        };

        match next_msg {
            Message::Binary(raw) => match Frame::decode(raw) {
                Ok(Frame::ResponseInline(inline)) => {
                    session.close_send(inline.req_id);
                    if let Some((_, PendingHttp::AwaitingHead(tx))) =
                        session.pending_http.remove(&inline.req_id)
                    {
                        let _ = tx.send(IncomingResponse::Inline(inline));
                    }
                }
                Ok(Frame::ResponseHead(head)) => {
                    let req_id = head.req_id;
                    if let Some((_, PendingHttp::AwaitingHead(tx))) =
                        session.pending_http.remove(&req_id)
                    {
                        let (body_tx, body_rx) = stream_channel();
                        session
                            .pending_http
                            .insert(req_id, PendingHttp::Streaming(body_tx));
                        if tx.send(IncomingResponse::Streamed(head, body_rx)).is_err() {
                            // The handler is gone, so nobody will read this body or
                            // return credit for it. Stop the client now.
                            session.abandon(req_id);
                            session.send_control(Frame::Cancel { req_id });
                        }
                    }
                }
                Ok(Frame::ResponseBody { req_id, chunk }) => {
                    let body_tx = session.pending_http.get(&req_id).and_then(|e| match &*e {
                        PendingHttp::Streaming(tx) => Some(tx.clone()),
                        PendingHttp::AwaitingHead(_) => None,
                    });
                    if let Some(tx) = body_tx {
                        let len = chunk.len();
                        let outcome = tx.push(Ok(chunk), len);
                        let broke_window = session.flow_control
                            && (outcome == Ok(Push::Overrun) || len > STREAM_WINDOW as usize);
                        match outcome {
                            Ok(_) if broke_window => {
                                // The client sent past its credit. Fail this one stream
                                // so the relay never buffers more than a window for it.
                                warn!(
                                    tunnel_id = %tunnel_id,
                                    req_id,
                                    "client ignored the stream flow-control window"
                                );
                                session.pending_http.remove(&req_id);
                                let _ = tx.push(
                                    Err(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "tunnel client ignored the flow-control window",
                                    )),
                                    0,
                                );
                                session.send_control(Frame::Cancel { req_id });
                            }
                            // A client without flow control can only be slowed down by
                            // not reading its socket, which pauses the whole tunnel.
                            Ok(Push::Overrun) => tx.wait_for_room().await,
                            Ok(Push::Queued) => {}
                            Err(_) => {
                                session.pending_http.remove(&req_id);
                            }
                        }
                    }
                }
                Ok(Frame::ResponseEnd { req_id }) => {
                    session.pending_http.remove(&req_id);
                    session.close_send(req_id);
                }
                Ok(Frame::Cancel { req_id }) => {
                    session.close_send(req_id);
                    if let Some((_, PendingHttp::Streaming(body_tx))) =
                        session.pending_http.remove(&req_id)
                    {
                        let _ = body_tx.push(
                            Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "upstream response aborted",
                            )),
                            0,
                        );
                    }
                }
                Ok(Frame::WindowUpdate { req_id, credit }) => {
                    if let Some(window) = session.send_windows.get(&req_id) {
                        window.grant(credit);
                    }
                }
                Ok(Frame::WsOpened(opened)) => {
                    if let Some(mut entry) = session.pending_ws.get_mut(&opened.req_id)
                        && let Some(tx) = entry.opened_tx.take()
                    {
                        let _ = tx.send(opened);
                    }
                }
                Ok(Frame::WsMessage {
                    req_id,
                    is_binary,
                    payload,
                }) => {
                    let msg_tx = session.pending_ws.get(&req_id).map(|e| e.msg_tx.clone());
                    if let Some(tx) = msg_tx {
                        let len = payload.len();
                        match tx.push((is_binary, payload), len) {
                            Ok(Push::Queued) => {}
                            Ok(Push::Overrun) if session.flow_control => {
                                warn!(
                                    tunnel_id = %tunnel_id,
                                    req_id,
                                    "client ignored the websocket flow-control window"
                                );
                                session.close_ws(req_id);
                                session.send_control(Frame::WsClose { req_id });
                            }
                            Ok(Push::Overrun) => tx.wait_for_room().await,
                            Err(_) => session.close_ws(req_id),
                        }
                    }
                }
                Ok(Frame::WsClose { req_id }) => {
                    session.close_ws(req_id);
                }
                Ok(Frame::Ping { ts_us }) => {
                    if let Ok(pong) = (Frame::Pong { ts_us }).encode() {
                        let _ = outbound_tx.try_send(pong);
                    }
                }
                Ok(other) => {
                    debug!(?other, "ignoring unexpected client frame");
                }
                Err(e) => {
                    warn!(tunnel_id = %tunnel_id, error = %e, "frame decode error");
                }
            },
            Message::Close(_) => break,
            _ => {}
        }
    }

    drop(slot_guard);
    session.closed.store(true, Ordering::Release);
    for entry in session.pending_http.iter() {
        if let PendingHttp::Streaming(body_tx) = entry.value() {
            // Queued behind the chunks that already arrived, so the public client
            // sees an aborted body instead of a short one that looks complete.
            let _ = body_tx.push(
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "tunnel disconnected mid-response",
                )),
                0,
            );
        }
    }
    session.pending_http.clear();
    for entry in session.send_windows.iter() {
        entry.value().close();
    }
    session.send_windows.clear();
    session.pending_ws.clear();
    writer_handle.abort();
    info!(tunnel_id = %tunnel_id, "tunnel disconnected");
}

fn register_tunnel(
    state: &AppState,
    hello: Hello,
    session: Arc<TunnelSession>,
) -> Result<String, String> {
    if let Some(req_id) = hello.requested_id {
        let clean = req_id.to_ascii_lowercase();
        if !is_valid_tunnel_id(&clean) {
            return Err(
                "invalid tunnel id: use 3-32 lowercase letters, digits, or hyphens".to_string(),
            );
        }
        use dashmap::mapref::entry::Entry;
        match state.tunnels.entry(clean.clone()) {
            Entry::Vacant(v) => {
                v.insert(session);
                Ok(clean)
            }
            Entry::Occupied(_) => Err(format!("tunnel id '{clean}' is already in use")),
        }
    } else {
        for _ in 0..16 {
            let candidate = generate_tunnel_id();
            use dashmap::mapref::entry::Entry;
            if let Entry::Vacant(v) = state.tunnels.entry(candidate.clone()) {
                v.insert(session);
                return Ok(candidate);
            }
        }
        Err("failed to allocate tunnel id".to_string())
    }
}

async fn send_error_frame(
    ws_tx: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    message: &str,
) -> Result<(), axum::Error> {
    if let Ok(bytes) = Frame::Error(ProtocolErrorMsg {
        message: message.to_string(),
    })
    .encode()
    {
        ws_tx.send(Message::Binary(bytes)).await?;
    }
    Ok(())
}

async fn path_tunnel_root(
    Path(id): Path<String>,
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
) -> Response {
    let query = req
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let target_path = format!("/{query}");
    let prefix = format!("/t/{id}");
    proxy_to_tunnel(state, &id, target_path, Some(&prefix), req).await
}

async fn path_tunnel_rest(
    Path((id, rest)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
) -> Response {
    let query = req
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let target_path = format!("/{rest}{query}");
    let prefix = format!("/t/{id}");
    proxy_to_tunnel(state, &id, target_path, Some(&prefix), req).await
}

async fn fallback_handler(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    if let Some(base_domain) = &state.config.base_domain {
        let subdomain = req
            .headers()
            .get(http::header::HOST)
            .and_then(|h| h.to_str().ok())
            .and_then(|host| {
                let host_no_port = host.split(':').next().unwrap_or(host);
                let suffix = format!(".{base_domain}");
                host_no_port
                    .strip_suffix(&suffix)
                    .filter(|sub| !sub.is_empty() && !sub.contains('.'))
                    .map(str::to_string)
            });

        if let Some(sub) = subdomain {
            let path_and_query = req
                .uri()
                .path_and_query()
                .map(|pq| pq.as_str().to_string())
                .unwrap_or_else(|| "/".to_string());
            return proxy_to_tunnel(state, &sub, path_and_query, None, req).await;
        }
    }

    if req.uri().path() == "/" {
        let active = state.tunnels.len().to_string();
        let total = state.total_requests.load(Ordering::Relaxed).to_string();
        let html = RELAY_LANDING_HTML
            .replace("__ACTIVE_TUNNELS__", &active)
            .replace("__TOTAL_REQUESTS__", &total)
            .replace("__VERSION__", env!("CARGO_PKG_VERSION"));
        return Html(html).into_response();
    }

    (StatusCode::NOT_FOUND, "localhop: tunnel or route not found").into_response()
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    let has_upgrade = headers
        .get(http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let has_connection_upgrade = headers
        .get(http::header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("upgrade"))
        });
    has_upgrade && has_connection_upgrade
}

fn check_basic_auth(session: &TunnelSession, headers: &HeaderMap) -> bool {
    let Some(expected) = &session.expected_basic_auth else {
        return true;
    };
    headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|provided| constant_time_eq(provided.as_bytes(), expected.as_bytes()))
}

fn unauthorized_basic_response() -> Response {
    Response::builder()
        .status(StatusCode::UNAUTHORIZED)
        .header(
            http::header::WWW_AUTHENTICATE,
            "Basic realm=\"localhop\", charset=\"UTF-8\"",
        )
        .body(Body::from("localhop: authentication required"))
        .unwrap_or_else(|_| StatusCode::UNAUTHORIZED.into_response())
}

/// Resolves the address used for rate limiting and per-IP tunnel caps.
///
/// Each trusted proxy appends the address it received the connection from, so with
/// `trusted_hops` proxies in front of the relay the client is the entry that many
/// positions from the right. Everything further left was supplied by the client and
/// can be forged. A chain that is too short or unparsable falls back to the peer.
fn extract_client_ip(
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
    trusted_hops: usize,
) -> Option<IpAddr> {
    if trusted_hops > 0
        && let Some(ip) = headers
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|s| s.split(','))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .nth_back(trusted_hops - 1)
            .and_then(|entry| entry.parse::<IpAddr>().ok())
    {
        return Some(ip);
    }
    peer_ip
}

fn rewrite_location_for_path_prefix(val: &str, path_prefix: &str) -> String {
    let already_prefixed = val == path_prefix
        || (val.starts_with(path_prefix) && val.as_bytes().get(path_prefix.len()) == Some(&b'/'));
    if val.starts_with('/') && !val.starts_with("//") && !already_prefixed {
        format!("{path_prefix}{val}")
    } else {
        val.to_string()
    }
}

fn collect_forwarded_headers(
    headers: &HeaderMap,
    peer_ip: Option<String>,
    tunnel_id: &str,
    trust_proxy: bool,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::with_capacity(headers.len() + 4);
    for (name, val) in headers {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        if !trust_proxy
            && (name.as_str().eq_ignore_ascii_case("x-forwarded-proto")
                || name.as_str().eq_ignore_ascii_case("x-forwarded-host")
                || name.as_str().eq_ignore_ascii_case("x-forwarded-for"))
        {
            continue;
        }
        if let Ok(v) = val.to_str() {
            out.push((name.as_str().to_string(), v.to_string()));
        }
    }

    let has_proto = trust_proxy && headers.contains_key("x-forwarded-proto");
    let has_host = trust_proxy && headers.contains_key("x-forwarded-host");

    if !has_host
        && let Some(host) = headers
            .get(http::header::HOST)
            .and_then(|v| v.to_str().ok())
    {
        out.push(("x-forwarded-host".to_string(), host.to_string()));
    }
    if !has_proto {
        let host = headers
            .get(http::header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let proto = if host.starts_with("localhost") || host.starts_with("127.0.0.1") {
            "http"
        } else {
            "https"
        };
        out.push(("x-forwarded-proto".to_string(), proto.to_string()));
    }
    if let Some(ip) = peer_ip {
        let xff_val = if trust_proxy {
            headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .map(|v| format!("{v}, {ip}"))
                .unwrap_or(ip)
        } else {
            ip
        };
        out.retain(|(k, _)| !k.eq_ignore_ascii_case("x-forwarded-for"));
        out.push(("x-forwarded-for".to_string(), xff_val));
    }
    out.push(("x-localhop-tunnel-id".to_string(), tunnel_id.to_string()));
    out
}

fn apply_response_headers(
    builder: &mut http::response::Builder,
    headers: Vec<(String, String)>,
    path_prefix: Option<&str>,
    local_latency_us: u64,
    total_us: u64,
) {
    if let Some(hdrs) = builder.headers_mut() {
        for (name, val) in headers {
            if is_hop_by_hop_header(&name) {
                continue;
            }
            let effective_val = if name.eq_ignore_ascii_case("location")
                && let Some(prefix) = path_prefix
            {
                rewrite_location_for_path_prefix(&val, prefix)
            } else {
                val
            };
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(&effective_val),
            ) {
                hdrs.append(hn, hv);
            }
        }
        if let Ok(v) = HeaderValue::from_str(&local_latency_us.to_string()) {
            hdrs.insert(HeaderName::from_static("x-localhop-local-us"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&total_us.to_string()) {
            hdrs.insert(HeaderName::from_static("x-localhop-total-us"), v);
        }
    }
}

enum UploadError {
    PayloadTooLarge,
    ReadError,
}

/// Streams a public request body to the tunnel client as `RequestBody` frames.
///
/// With flow control the task waits for stream credit before each frame, so a local
/// app that reads slowly holds back only this upload. When the response finishes
/// first the window is closed: the rest of the body is then read and thrown away,
/// which lets the public client finish its upload and read the response instead of
/// getting a connection reset.
async fn pump_upload(
    session: &TunnelSession,
    req_id: u64,
    mut body: Body,
    window: Option<Arc<SendWindow>>,
    max_body: u64,
    err_tx: oneshot::Sender<UploadError>,
) {
    let outbound_tx = &session.outbound_tx;
    let mut streamed: u64 = 0;
    let mut discarding = false;

    while let Some(frame_res) = body.frame().await {
        let data = match frame_res {
            Ok(frame) => match frame.into_data() {
                Ok(data) if !data.is_empty() => data,
                _ => continue,
            },
            Err(_) => {
                if !discarding {
                    if let Ok(cancel) = (Frame::Cancel { req_id }).encode() {
                        let _ = outbound_tx.send(cancel).await;
                    }
                    let _ = err_tx.send(UploadError::ReadError);
                }
                return;
            }
        };

        streamed = streamed.saturating_add(data.len() as u64);
        if streamed > max_body {
            if !discarding {
                if let Ok(cancel) = (Frame::Cancel { req_id }).encode() {
                    let _ = outbound_tx.send(cancel).await;
                }
                let _ = err_tx.send(UploadError::PayloadTooLarge);
            }
            return;
        }
        if discarding {
            if outbound_tx.is_closed() {
                // The tunnel is gone, so there is no response to wait for either.
                return;
            }
            continue;
        }

        for part in split_body(data) {
            if let Some(window) = &window
                && window.reserve(part.len()).await.is_err()
            {
                discarding = true;
                break;
            }
            if let Ok(bytes) = (Frame::RequestBody {
                req_id,
                chunk: part,
            })
            .encode()
                && outbound_tx.send(bytes).await.is_err()
            {
                return;
            }
        }
    }

    if !discarding && let Ok(end) = (Frame::RequestEnd { req_id }).encode() {
        let _ = outbound_tx.send(end).await;
    }
}

async fn proxy_to_tunnel(
    state: Arc<AppState>,
    tunnel_id: &str,
    path_and_query: String,
    path_prefix: Option<&str>,
    req: Request<Body>,
) -> Response {
    let peer_addr = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());

    if let Some(limiter) = &state.rate_limiter
        && let Some(ip) = extract_client_ip(req.headers(), peer_addr, state.config.proxy_hops())
        && !limiter.allow(ip)
    {
        return Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(http::header::RETRY_AFTER, "1")
            .body(Body::from("localhop: rate limit exceeded"))
            .unwrap_or_else(|_| StatusCode::TOO_MANY_REQUESTS.into_response());
    }

    let Some(session) = state.tunnels.get(tunnel_id).map(|e| e.value().clone()) else {
        return (
            StatusCode::BAD_GATEWAY,
            format!("localhop: tunnel '{tunnel_id}' is not connected"),
        )
            .into_response();
    };

    if !check_basic_auth(&session, req.headers()) {
        return unauthorized_basic_response();
    }

    if is_websocket_upgrade(req.headers()) {
        return proxy_ws_to_tunnel(state, session, tunnel_id, path_and_query, req).await;
    }

    let declared_len = req
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    if let Some(cl) = declared_len
        && cl > state.config.max_body_bytes
    {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "localhop: request body exceeds limit of {} bytes",
                state.config.max_body_bytes
            ),
        )
            .into_response();
    }

    let started = Instant::now();
    state.total_requests.fetch_add(1, Ordering::Relaxed);
    let req_id = session.next_req_id.fetch_add(1, Ordering::Relaxed);

    let peer_ip = peer_addr.map(|ip| ip.to_string());

    let (parts, body) = req.into_parts();
    let headers =
        collect_forwarded_headers(&parts.headers, peer_ip, tunnel_id, state.config.trust_proxy);
    let method = parts.method.as_str().to_string();

    let (resp_tx, resp_rx) = oneshot::channel();
    session
        .pending_http
        .insert(req_id, PendingHttp::AwaitingHead(resp_tx));
    // From here on, every way out of this function that is not a response from the
    // tunnel (an error, the timeout, the public client going away) forgets the request.
    let mut pending = PendingRequestGuard {
        session: session.clone(),
        req_id,
        sent: false,
        armed: true,
    };
    if session.is_closed() {
        return (StatusCode::BAD_GATEWAY, "tunnel disconnected").into_response();
    }

    let is_empty = body.is_end_stream();
    let inline_eligible = !is_empty
        && declared_len
            .or_else(|| body.size_hint().exact())
            .is_some_and(|n| n <= INLINE_BODY_LIMIT as u64);

    let mut upload_err_rx: Option<oneshot::Receiver<UploadError>> = None;

    if is_empty {
        // Fast path 1: empty-body request -> 1 single binary frame
        let Ok(encoded) = Frame::RequestHead(RequestHead {
            req_id,
            method,
            path_and_query,
            headers,
            has_body: false,
        })
        .encode() else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to encode request",
            )
                .into_response();
        };
        if session.outbound_tx.send(encoded).await.is_err() {
            return (StatusCode::BAD_GATEWAY, "tunnel disconnected").into_response();
        }
        pending.sent = true;
    } else if inline_eligible {
        // Fast path 2: small request body (<= 16 KiB, e.g. JSON webhooks) -> 1 single binary frame
        let collected = match body.collect().await {
            Ok(c) => c.to_bytes(),
            Err(_) => {
                return (StatusCode::BAD_REQUEST, "failed to read request body").into_response();
            }
        };
        if collected.len() as u64 > state.config.max_body_bytes {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "localhop: request body exceeds limit of {} bytes",
                    state.config.max_body_bytes
                ),
            )
                .into_response();
        }
        let Ok(encoded) = Frame::RequestInline(RequestInline {
            req_id,
            method,
            path_and_query,
            headers,
            body: collected,
        })
        .encode() else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to encode request",
            )
                .into_response();
        };
        if session.outbound_tx.send(encoded).await.is_err() {
            return (StatusCode::BAD_GATEWAY, "tunnel disconnected").into_response();
        }
        pending.sent = true;
    } else {
        // Streaming path for large/chunked uploads
        let Ok(encoded_head) = Frame::RequestHead(RequestHead {
            req_id,
            method,
            path_and_query,
            headers,
            has_body: true,
        })
        .encode() else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to encode request",
            )
                .into_response();
        };
        // The window must exist before the client can answer the request head. A
        // response that came first would find nothing to close, and the upload
        // would then wait for credit from a client that has stopped reading.
        let window = session.flow_control.then(|| {
            let window = SendWindow::new();
            session.send_windows.insert(req_id, window.clone());
            window
        });
        if session.outbound_tx.send(encoded_head).await.is_err() {
            return (StatusCode::BAD_GATEWAY, "tunnel disconnected").into_response();
        }
        pending.sent = true;

        let (err_tx, err_rx) = oneshot::channel();
        upload_err_rx = Some(err_rx);
        let upload_session = session.clone();
        let max_body = state.config.max_body_bytes;
        tokio::spawn(async move {
            pump_upload(&upload_session, req_id, body, window, max_body, err_tx).await;
            upload_session.send_windows.remove(&req_id);
        });
    }

    let timeout = Duration::from_secs(state.config.timeout_secs);
    let wait_resp = async {
        if let Some(mut err_rx) = upload_err_rx {
            tokio::pin!(resp_rx);
            tokio::select! {
                res = &mut resp_rx => Ok(res),
                err = &mut err_rx => match err {
                    Ok(upload_err) => Err(upload_err),
                    Err(_) => Ok(resp_rx.await),
                }
            }
        } else {
            Ok(resp_rx.await)
        }
    };

    let incoming = match tokio::time::timeout(timeout, wait_resp).await {
        Ok(Ok(Ok(resp))) => resp,
        Ok(Ok(Err(_))) => {
            return (StatusCode::BAD_GATEWAY, "tunnel closed before response").into_response();
        }
        Ok(Err(UploadError::PayloadTooLarge)) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "localhop: request body exceeds limit of {} bytes",
                    state.config.max_body_bytes
                ),
            )
                .into_response();
        }
        Ok(Err(UploadError::ReadError)) => {
            return (
                StatusCode::BAD_REQUEST,
                "localhop: failed to read request body",
            )
                .into_response();
        }
        Err(_) => {
            return (StatusCode::GATEWAY_TIMEOUT, "localhop: upstream timed out").into_response();
        }
    };
    // A streamed body has its own guard from here on (`CancelOnDropStream`).
    pending.disarm();

    let total_us = started.elapsed().as_micros() as u64;

    match incoming {
        IncomingResponse::Inline(inline) => {
            let status = StatusCode::from_u16(inline.status).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            apply_response_headers(
                &mut builder,
                inline.headers,
                path_prefix,
                inline.local_latency_us,
                total_us,
            );
            builder.body(Body::from(inline.body)).unwrap_or_else(|_| {
                (StatusCode::INTERNAL_SERVER_ERROR, "response build error").into_response()
            })
        }
        IncomingResponse::Streamed(resp_head, body_rx) => {
            let status = StatusCode::from_u16(resp_head.status).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            apply_response_headers(
                &mut builder,
                resp_head.headers,
                path_prefix,
                resp_head.local_latency_us,
                total_us,
            );
            let stream = CancelOnDropStream {
                inner: body_rx,
                session,
                req_id,
                completed: false,
            };
            builder.body(Body::from_stream(stream)).unwrap_or_else(|_| {
                (StatusCode::INTERNAL_SERVER_ERROR, "response build error").into_response()
            })
        }
    }
}

async fn proxy_ws_to_tunnel(
    state: Arc<AppState>,
    session: Arc<TunnelSession>,
    tunnel_id: &str,
    path_and_query: String,
    req: Request<Body>,
) -> Response {
    let peer_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip().to_string());
    let headers =
        collect_forwarded_headers(req.headers(), peer_ip, tunnel_id, state.config.trust_proxy);

    let ws_upgrade = match WebSocketUpgrade::from_request(req, &state).await {
        Ok(ws) => ws,
        Err(rejection) => return rejection.into_response(),
    };

    state.total_requests.fetch_add(1, Ordering::Relaxed);
    let req_id = session.next_req_id.fetch_add(1, Ordering::Relaxed);

    let (opened_tx, opened_rx) = oneshot::channel();
    let (msg_tx, mut msg_rx) = stream_channel::<WsItem>();
    // Credit for messages from the public client towards the local app.
    let window = session.flow_control.then(|| {
        let window = SendWindow::new();
        session.send_windows.insert(req_id, window.clone());
        window
    });

    session.pending_ws.insert(
        req_id,
        PendingWs {
            opened_tx: Some(opened_tx),
            msg_tx,
        },
    );
    let mut guard = WsGuard {
        session: session.clone(),
        req_id,
        sent: false,
    };
    if session.is_closed() {
        return (StatusCode::BAD_GATEWAY, "tunnel disconnected").into_response();
    }

    let open_frame = Frame::WsOpen(WsOpen {
        req_id,
        path_and_query,
        headers,
    });
    let Ok(encoded) = open_frame.encode() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "ws encode error").into_response();
    };
    if session.outbound_tx.send(encoded).await.is_err() {
        return (StatusCode::BAD_GATEWAY, "tunnel disconnected").into_response();
    }
    guard.sent = true;

    match tokio::time::timeout(Duration::from_secs(10), opened_rx).await {
        Ok(Ok(opened)) if opened.accepted => {}
        Ok(Ok(opened)) => {
            let msg = opened
                .error
                .unwrap_or_else(|| "local upstream rejected websocket upgrade".to_string());
            return (StatusCode::BAD_GATEWAY, msg).into_response();
        }
        _ => {
            return (
                StatusCode::GATEWAY_TIMEOUT,
                "localhop: websocket upstream timed out",
            )
                .into_response();
        }
    }

    ws_upgrade.on_upgrade(move |socket| async move {
        // Dropped when this bridge ends, or when the upgrade never completes.
        let _guard = guard;
        let (mut pub_tx, mut pub_rx) = socket.split();

        let credit_session = session.clone();
        let to_public = tokio::spawn(async move {
            while let Some((is_binary, payload)) = msg_rx.recv().await {
                let msg = if is_binary {
                    Message::Binary(payload)
                } else {
                    match String::from_utf8(payload.to_vec()) {
                        Ok(text) => Message::Text(text.into()),
                        Err(e) => Message::Binary(Bytes::from(e.into_bytes())),
                    }
                };
                if pub_tx.send(msg).await.is_err() {
                    break;
                }
                // The public client took the message: let the local app send more.
                if credit_session.flow_control
                    && let Some(credit) = msg_rx.take_credit()
                    && let Ok(update) = (Frame::WindowUpdate { req_id, credit }).encode()
                    && credit_session.outbound_tx.send(update).await.is_err()
                {
                    break;
                }
            }
            let _ = pub_tx.send(Message::Close(None)).await;
        });

        // False once the local side has ended the WebSocket.
        let mut forwarding = true;
        while let Some(Ok(msg)) = pub_rx.next().await {
            let (is_binary, payload) = match msg {
                Message::Text(text) => (false, Bytes::copy_from_slice(text.as_bytes())),
                Message::Binary(data) => (true, data),
                Message::Close(_) => break,
                _ => continue,
            };
            if !forwarding {
                continue;
            }
            // Wait until the local app has taken earlier messages. The window is
            // closed when the other side ends the WebSocket.
            if let Some(window) = &window
                && window.reserve(payload.len()).await.is_err()
            {
                // The local side is done, but what it sent before that can still
                // be on its way to the public client. Leave the socket open until
                // that client closes it, and only stop forwarding.
                forwarding = false;
                continue;
            }
            if let Ok(bytes) = (Frame::WsMessage {
                req_id,
                is_binary,
                payload,
            })
            .encode()
                && session.outbound_tx.send(bytes).await.is_err()
            {
                break;
            }
        }

        to_public.abort();
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn extract_client_ip_respects_trust_proxy() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.1.1.1, 2.2.2.2"),
        );
        let peer = Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)));

        assert_eq!(extract_client_ip(&headers, peer, 0), peer);
        assert_eq!(
            extract_client_ip(&headers, peer, 1),
            Some(IpAddr::V4(Ipv4Addr::new(2, 2, 2, 2)))
        );

        // Multiple XFF headers: still uses the LAST value
        headers.append("x-forwarded-for", HeaderValue::from_static("3.3.3.3"));
        assert_eq!(
            extract_client_ip(&headers, peer, 1),
            Some(IpAddr::V4(Ipv4Addr::new(3, 3, 3, 3)))
        );

        // Invalid last entry falls back to peer
        headers.append("x-forwarded-for", HeaderValue::from_static("not-an-ip"));
        assert_eq!(extract_client_ip(&headers, peer, 1), peer);
    }

    #[test]
    fn extract_client_ip_counts_trusted_hops_from_the_right() {
        // forged by client, real client, CDN edge, load balancer
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("6.6.6.6, 1.1.1.1, 2.2.2.2"),
        );
        headers.append("x-forwarded-for", HeaderValue::from_static("3.3.3.3"));
        let peer = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let ip = |a, b, c, d| Some(IpAddr::V4(Ipv4Addr::new(a, b, c, d)));

        assert_eq!(extract_client_ip(&headers, peer, 1), ip(3, 3, 3, 3));
        assert_eq!(extract_client_ip(&headers, peer, 2), ip(2, 2, 2, 2));
        assert_eq!(extract_client_ip(&headers, peer, 3), ip(1, 1, 1, 1));

        // A chain shorter than the configured hop count is not trusted at all.
        assert_eq!(extract_client_ip(&headers, peer, 5), peer);

        let mut cfg = Config::default();
        assert_eq!(cfg.proxy_hops(), 0);
        cfg.trust_proxy = true;
        assert_eq!(cfg.proxy_hops(), 1);
        cfg.trusted_proxy_hops = 0;
        assert_eq!(cfg.proxy_hops(), 1);
        cfg.trusted_proxy_hops = 3;
        assert_eq!(cfg.proxy_hops(), 3);
    }

    #[test]
    fn infer_public_base_respects_trust_proxy() {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::HOST,
            HeaderValue::from_static("127.0.0.1:8080"),
        );
        headers.insert("x-forwarded-host", HeaderValue::from_static("evil.example"));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));

        let mut cfg = Config::default();
        assert_eq!(infer_public_base(&headers, &cfg), "http://127.0.0.1:8080");

        cfg.trust_proxy = true;
        assert_eq!(infer_public_base(&headers, &cfg), "https://evil.example");
    }

    #[test]
    fn rate_limiter_bounds_tracked_ips() {
        let limiter = IpRateLimiter::new(10);
        let now = Instant::now();
        for i in 0..MAX_TRACKED_RATE_LIMIT_IPS {
            let ip = IpAddr::V4(Ipv4Addr::from((i as u32) + 1));
            limiter.buckets.insert(
                ip,
                TokenBucket {
                    tokens: 10.0,
                    last_refill: now,
                },
            );
        }
        assert_eq!(limiter.buckets.len(), MAX_TRACKED_RATE_LIMIT_IPS);

        // Untracked IP rejected while over cap without growing map
        let untracked = IpAddr::V4(Ipv4Addr::new(10, 255, 255, 254));
        assert!(!limiter.allow(untracked));
        assert_eq!(limiter.buckets.len(), MAX_TRACKED_RATE_LIMIT_IPS);

        // Already-tracked IP is still served normally
        let tracked = IpAddr::V4(Ipv4Addr::from(1u32));
        assert!(limiter.allow(tracked));
    }
}
