use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{
        Html, IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use bytes::Bytes;
use flate2::read::{DeflateDecoder, GzDecoder};
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    convert::Infallible,
    io::Read,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, broadcast};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};

use crate::{
    chaos::{ChaosConfig, ChaosController},
    forwarder::LocalForwarder,
};

const MAX_RECORDS: usize = 200;
pub const MAX_PREVIEW_BYTES: usize = 128 * 1024;
const INSPECTOR_HTML: &str = include_str!("inspector.html");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrafficRecord {
    pub id: u64,
    pub timestamp_ms: u64,
    pub source: String,
    #[serde(default)]
    pub target: String,
    pub method: String,
    pub path_and_query: String,
    pub request_headers: Vec<(String, String)>,
    pub request_body: String,
    pub request_bytes: usize,
    pub status: u16,
    pub response_headers: Vec<(String, String)>,
    pub response_body: String,
    pub response_bytes: usize,
    pub local_latency_us: u64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TunnelStatus {
    pub connected: bool,
    pub public_url: Option<String>,
    pub target: String,
    pub relay_server: String,
    pub rtt_us: Option<u64>,
    pub total_requests: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InspectorEvent {
    Record { record: TrafficRecord },
    Status { status: TunnelStatus },
    Chaos { chaos: ChaosConfig },
    Cleared,
}

pub struct InspectorHub {
    records: RwLock<VecDeque<TrafficRecord>>,
    status: RwLock<TunnelStatus>,
    events_tx: broadcast::Sender<InspectorEvent>,
    next_id: AtomicU64,
    total_requests: AtomicU64,
}

impl InspectorHub {
    pub fn new(target: String, relay_server: String) -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            records: RwLock::new(VecDeque::with_capacity(MAX_RECORDS)),
            status: RwLock::new(TunnelStatus {
                connected: false,
                public_url: None,
                target,
                relay_server,
                rtt_us: None,
                total_requests: 0,
            }),
            events_tx,
            next_id: AtomicU64::new(1),
            total_requests: AtomicU64::new(0),
        })
    }

    pub fn next_record_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub async fn push_record(&self, record: TrafficRecord) {
        let total = self.total_requests.fetch_add(1, Ordering::Relaxed) + 1;
        {
            let mut guard = self.records.write().await;
            if guard.len() >= MAX_RECORDS {
                guard.pop_back();
            }
            guard.push_front(record.clone());
        }
        {
            let mut st = self.status.write().await;
            st.total_requests = total;
        }
        let _ = self.events_tx.send(InspectorEvent::Record { record });
    }

    pub async fn set_connected(&self, connected: bool, public_url: Option<String>) {
        let snapshot = {
            let mut st = self.status.write().await;
            st.connected = connected;
            if public_url.is_some() || !connected {
                st.public_url = public_url;
            }
            if !connected {
                st.rtt_us = None;
            }
            st.clone()
        };
        let _ = self
            .events_tx
            .send(InspectorEvent::Status { status: snapshot });
    }

    pub async fn set_rtt_us(&self, rtt_us: u64) {
        let snapshot = {
            let mut st = self.status.write().await;
            st.rtt_us = Some(rtt_us);
            st.clone()
        };
        let _ = self
            .events_tx
            .send(InspectorEvent::Status { status: snapshot });
    }

    pub async fn clear(&self) {
        self.records.write().await.clear();
        let _ = self.events_tx.send(InspectorEvent::Cleared);
    }

    pub fn broadcast_chaos(&self, chaos: ChaosConfig) {
        let _ = self.events_tx.send(InspectorEvent::Chaos { chaos });
    }

    #[cfg(test)]
    pub async fn records_snapshot_for_test(&self) -> Vec<TrafficRecord> {
        self.records.read().await.iter().cloned().collect()
    }
}

pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn format_body_preview(buf: &[u8], total_len: usize) -> String {
    format_body_preview_with_encoding(buf, total_len, None)
}

/// Formats a captured payload preview, automatically decompressing `gzip` or
/// `deflate` bodies (bounded by `MAX_PREVIEW_BYTES`) so compressed API JSON
/// renders cleanly in the Live Inspector.
pub fn format_body_preview_with_encoding(
    buf: &[u8],
    total_len: usize,
    content_encoding: Option<&str>,
) -> String {
    if buf.is_empty() {
        return String::new();
    }

    if let Some(enc) = content_encoding {
        let lower = enc.to_ascii_lowercase();
        let decoded = if lower.contains("gzip") {
            let mut out = Vec::new();
            GzDecoder::new(buf)
                .take(MAX_PREVIEW_BYTES as u64)
                .read_to_end(&mut out)
                .ok()
                .map(|_| out)
        } else if lower.contains("deflate") {
            let mut out = Vec::new();
            DeflateDecoder::new(buf)
                .take(MAX_PREVIEW_BYTES as u64)
                .read_to_end(&mut out)
                .ok()
                .map(|_| out)
        } else {
            None
        };

        if let Some(plain) = decoded
            && let Ok(text) = std::str::from_utf8(&plain)
        {
            return text.to_string();
        }
    }

    let suffix = if total_len > buf.len() {
        format!(
            "\n… [truncated, showing {} of {} bytes]",
            buf.len(),
            total_len
        )
    } else {
        String::new()
    };
    match std::str::from_utf8(buf) {
        Ok(s) => format!("{s}{suffix}"),
        Err(_) => format!("<binary payload: {total_len} bytes>"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    #[test]
    fn decompresses_gzip_preview() {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(br#"{"ok":true,"compressed":"gzip"}"#)
            .unwrap();
        let gz = enc.finish().unwrap();

        let rendered = format_body_preview_with_encoding(&gz, gz.len(), Some("gzip"));
        assert_eq!(rendered, r#"{"ok":true,"compressed":"gzip"}"#);
    }

    #[test]
    fn host_header_blocks_dns_rebinding() {
        let make_headers = |hosts: &[&str]| {
            let mut h = HeaderMap::new();
            for val in hosts {
                h.append(
                    http::header::HOST,
                    http::HeaderValue::from_str(val).unwrap(),
                );
            }
            h
        };

        assert!(is_allowed_local_host(
            &make_headers(&["127.0.0.1:4040"]),
            4040
        ));
        assert!(is_allowed_local_host(
            &make_headers(&["localhost:4040"]),
            4040
        ));
        assert!(is_allowed_local_host(&make_headers(&["[::1]:4040"]), 4040));

        assert!(!is_allowed_local_host(&make_headers(&[]), 4040));
        assert!(!is_allowed_local_host(
            &make_headers(&["evil.com:4040"]),
            4040
        ));
        assert!(!is_allowed_local_host(
            &make_headers(&["localhost.evil.com:4040"]),
            4040
        ));
        assert!(!is_allowed_local_host(
            &make_headers(&["127.0.0.1:9999"]),
            4040
        ));
        assert!(!is_allowed_local_host(&make_headers(&["localhost"]), 4040));
        assert!(!is_allowed_local_host(
            &make_headers(&["127.0.0.1:4040", "evil.com:4040"]),
            4040
        ));
    }

    #[tokio::test]
    async fn inspector_routes_enforce_host_header() {
        use http_body_util::Full;
        use hyper_util::{
            client::legacy::{Client, connect::HttpConnector},
            rt::TokioExecutor,
        };

        let chaos = ChaosController::new(ChaosConfig::default());
        let fwd = LocalForwarder::new("127.0.0.1".into(), 3000, false, true, vec![], chaos.clone());
        let hub = InspectorHub::new("http://127.0.0.1:3000".into(), "ws://127.0.0.1:8080".into());
        let addr = start_inspector_server(0, hub, vec![fwd], chaos)
            .await
            .unwrap();
        let port = addr.port();

        let client: Client<HttpConnector, Full<Bytes>> =
            Client::builder(TokioExecutor::new()).build(HttpConnector::new());

        for path in ["/", "/api/state", "/api/events"] {
            let bad_req = http::Request::builder()
                .uri(format!("http://{addr}{path}"))
                .header(http::header::HOST, format!("rebind.evil.test:{port}"))
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = client.request(bad_req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "expected 403 for DNS-rebinding Host on {path}"
            );
        }

        for path in ["/", "/api/state"] {
            let good_req = http::Request::builder()
                .uri(format!("http://{addr}{path}"))
                .header(http::header::HOST, format!("127.0.0.1:{port}"))
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = client.request(good_req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "expected 200 for valid local Host on {path}"
            );
        }
    }
}

struct InspectorAppState {
    hub: Arc<InspectorHub>,
    forwarders: Vec<Arc<LocalForwarder>>,
    chaos: Arc<ChaosController>,
    bound_port: u16,
}

#[derive(Serialize)]
struct SnapshotResponse {
    status: TunnelStatus,
    chaos: ChaosConfig,
    records: Vec<TrafficRecord>,
}

#[derive(Deserialize)]
struct ReplayRequest {
    method: String,
    path_and_query: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
    #[serde(default)]
    body: String,
    #[serde(default)]
    target: Option<String>,
}

/// Guards all inspector routes against DNS-rebinding attacks.
fn is_allowed_local_host(headers: &HeaderMap, port: u16) -> bool {
    let mut hosts = headers.get_all(http::header::HOST).iter();
    let Some(first) = hosts.next() else {
        return false;
    };
    if hosts.next().is_some() {
        return false;
    }
    let Ok(host) = first.to_str() else {
        return false;
    };
    host == format!("127.0.0.1:{port}")
        || host == format!("localhost:{port}")
        || host == format!("[::1]:{port}")
}

async fn require_local_host(
    State(state): State<Arc<InspectorAppState>>,
    req: Request,
    next: Next,
) -> Response {
    if !is_allowed_local_host(req.headers(), state.bound_port) {
        return (StatusCode::FORBIDDEN, "invalid Host header").into_response();
    }
    next.run(req).await
}

/// Guards mutating localhost APIs against cross-origin browser CSRF.
fn is_allowed_local_origin(headers: &HeaderMap, port: u16) -> bool {
    let Some(origin) = headers
        .get(http::header::ORIGIN)
        .and_then(|v| v.to_str().ok())
    else {
        // Non-browser clients (curl/CLI) omit Origin
        return true;
    };
    origin == format!("http://127.0.0.1:{port}")
        || origin == format!("http://localhost:{port}")
        || origin == format!("http://[::1]:{port}")
}

fn build_inspector_router(state: Arc<InspectorAppState>) -> Router {
    Router::new()
        .route("/", get(|| async { Html(INSPECTOR_HTML) }))
        .route("/api/state", get(get_state))
        .route("/api/events", get(sse_events))
        .route("/api/replay", post(replay_handler))
        .route("/api/chaos", post(chaos_handler))
        .route("/api/clear", post(clear_handler))
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(state, require_local_host))
}

pub async fn start_inspector_server(
    port: u16,
    hub: Arc<InspectorHub>,
    forwarders: Vec<Arc<LocalForwarder>>,
    chaos: Arc<ChaosController>,
) -> Result<SocketAddr, std::io::Error> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;

    let state = Arc::new(InspectorAppState {
        hub,
        forwarders,
        chaos,
        bound_port: local_addr.port(),
    });

    let app = build_inspector_router(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    Ok(local_addr)
}

async fn get_state(State(state): State<Arc<InspectorAppState>>) -> Json<SnapshotResponse> {
    let status = state.hub.status.read().await.clone();
    let chaos = state.chaos.get().await;
    let records = state.hub.records.read().await.iter().cloned().collect();
    Json(SnapshotResponse {
        status,
        chaos,
        records,
    })
}

async fn chaos_handler(
    State(state): State<Arc<InspectorAppState>>,
    headers: HeaderMap,
    Json(next): Json<ChaosConfig>,
) -> impl IntoResponse {
    if !is_allowed_local_origin(&headers, state.bound_port) {
        return (StatusCode::FORBIDDEN, "cross-origin chaos update blocked").into_response();
    }
    let updated = state.chaos.update(next).await;
    state.hub.broadcast_chaos(updated.clone());
    (StatusCode::OK, Json(updated)).into_response()
}

async fn sse_events(
    State(state): State<Arc<InspectorAppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.hub.events_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(event) => serde_json::to_string(&event)
            .ok()
            .map(|data| Ok(Event::default().data(data))),
        Err(_) => None,
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn replay_handler(
    State(state): State<Arc<InspectorAppState>>,
    headers: HeaderMap,
    Json(req): Json<ReplayRequest>,
) -> impl IntoResponse {
    if !is_allowed_local_origin(&headers, state.bound_port) {
        return (StatusCode::FORBIDDEN, "cross-origin replay blocked").into_response();
    }

    let body_bytes = Bytes::from(req.body.into_bytes());
    let forwarder = req
        .target
        .as_deref()
        .and_then(|t| state.forwarders.iter().find(|f| f.target_display() == t))
        .unwrap_or(&state.forwarders[0]);
    let record = forwarder
        .replay_request(
            state.hub.next_record_id(),
            req.method,
            req.path_and_query,
            req.headers,
            body_bytes,
        )
        .await;

    state.hub.push_record(record.clone()).await;
    (StatusCode::OK, Json(record)).into_response()
}

async fn clear_handler(
    State(state): State<Arc<InspectorAppState>>,
    headers: HeaderMap,
) -> StatusCode {
    if !is_allowed_local_origin(&headers, state.bound_port) {
        return StatusCode::FORBIDDEN;
    }
    state.hub.clear().await;
    StatusCode::NO_CONTENT
}
