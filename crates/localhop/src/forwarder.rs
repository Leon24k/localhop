use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body as HyperBody, Frame as HyperFrame};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use localhop_protocol::{
    Frame, INLINE_BODY_LIMIT, RequestHead, RequestInline, ResponseHead, ResponseInline, WsOpen,
    WsOpened,
    flow::{SendWindow, StreamReceiver, split_body},
    is_hop_by_hop_header,
};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message as TungMsg, client::IntoClientRequest},
};

use crate::{
    chaos::{ChaosAction, ChaosController},
    inspector::{
        InspectorHub, MAX_PREVIEW_BYTES, TrafficRecord, format_body_preview,
        format_body_preview_with_encoding, now_millis,
    },
};

type StreamingBody = StreamBody<ReceiverStream<Result<HyperFrame<Bytes>, io::Error>>>;

/// Flow-control state shared by every stream of one relay session.
///
/// A streamed response may only send as many body bytes as the relay has granted
/// credit for. The relay grants credit as the public client reads, so a slow client
/// pauses its own response here instead of filling the tunnel for everyone.
#[derive(Clone, Default)]
pub struct TunnelFlow {
    /// Send-side credit per streamed response. `None` when the relay is too old for
    /// flow control, in which case bodies are sent without waiting.
    windows: Option<Arc<DashMap<u64, Arc<SendWindow>>>>,
}

impl TunnelFlow {
    pub fn new(enabled: bool) -> Self {
        Self {
            windows: enabled.then(|| Arc::new(DashMap::new())),
        }
    }

    pub fn enabled(&self) -> bool {
        self.windows.is_some()
    }

    /// Applies a `WindowUpdate` from the relay.
    pub fn grant(&self, req_id: u64, credit: u32) {
        if let Some(windows) = &self.windows
            && let Some(window) = windows.get(&req_id)
        {
            window.grant(credit);
        }
    }

    /// Wakes the sender of one stream. Used when the relay ends a WebSocket.
    pub fn close(&self, req_id: u64) {
        if let Some(windows) = &self.windows
            && let Some(window) = windows.get(&req_id)
        {
            window.close();
        }
    }

    /// Wakes every response that waits for credit. Used when the session ends.
    pub fn close_all(&self) {
        if let Some(windows) = &self.windows {
            for entry in windows.iter() {
                entry.value().close();
            }
            windows.clear();
        }
    }

    /// Opens the send window of one stream. `None` when the relay has no flow control.
    ///
    /// For a WebSocket, call this before the relay can send `WsClose` for the
    /// stream. A close that comes first would find no window to close.
    pub fn open(&self, req_id: u64) -> Option<StreamWindow> {
        let windows = self.windows.clone()?;
        let window = SendWindow::new();
        windows.insert(req_id, window.clone());
        Some(StreamWindow {
            windows,
            req_id,
            credit: window,
        })
    }
}

/// Credit for one stream towards the relay (a streamed response body or the
/// messages of a proxied WebSocket). Unregisters itself when the task that owns it
/// finishes or is aborted by a `Cancel` from the relay.
pub struct StreamWindow {
    windows: Arc<DashMap<u64, Arc<SendWindow>>>,
    req_id: u64,
    credit: Arc<SendWindow>,
}

impl Drop for StreamWindow {
    fn drop(&mut self) {
        self.windows.remove(&self.req_id);
    }
}

/// The task that feeds a streamed request body to the local app.
struct UploadTask {
    /// Returns the start of the body for the inspector, and the bytes seen in total.
    task: tokio::task::JoinHandle<(Vec<u8>, usize)>,
    /// Tells the task that the response is finished. Dropping it does the same.
    stop: oneshot::Sender<()>,
}

impl UploadTask {
    /// Stops the upload and returns what the task saw of the request body.
    ///
    /// Call this only when the response is finished. From that point the relay
    /// throws the rest of the request body away, so a task that still waits for
    /// the next chunk would wait forever.
    async fn finish(self) -> (Vec<u8>, usize) {
        let _ = self.stop.send(());
        self.task.await.unwrap_or_default()
    }
}

pub struct LocalForwarder {
    host: String,
    port: u16,
    preserve_host: bool,
    quiet: bool,
    custom_headers: Vec<(String, String)>,
    chaos: Arc<ChaosController>,
    stream_client: Client<HttpConnector, StreamingBody>,
    simple_client: Client<HttpConnector, Full<Bytes>>,
}

impl LocalForwarder {
    pub fn new(
        host: String,
        port: u16,
        preserve_host: bool,
        quiet: bool,
        custom_headers: Vec<(String, String)>,
        chaos: Arc<ChaosController>,
    ) -> Arc<Self> {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(5)));

        let stream_client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(30))
            .build(connector.clone());

        let simple_client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(30))
            .build(connector);

        Arc::new(Self {
            host,
            port,
            preserve_host,
            quiet,
            custom_headers,
            chaos,
            stream_client,
            simple_client,
        })
    }

    pub fn target_display(&self) -> String {
        format!("http://{}:{}", self.host, self.port)
    }

    fn build_upstream_request_parts(
        &self,
        method_str: &str,
        path_and_query: &str,
        headers: &[(String, String)],
    ) -> http::request::Builder {
        let uri = format!("http://{}:{}{}", self.host, self.port, path_and_query);
        let method = Method::from_bytes(method_str.as_bytes()).unwrap_or(Method::GET);

        let mut builder = Request::builder().method(method).uri(&uri);
        if let Some(hdrs) = builder.headers_mut() {
            for (k, v) in headers {
                if is_hop_by_hop_header(k) {
                    continue;
                }
                if !self.preserve_host && k.eq_ignore_ascii_case("host") {
                    continue;
                }
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    hdrs.append(hn, hv);
                }
            }
            if !self.preserve_host
                && let Ok(hv) = HeaderValue::from_str(&format!("{}:{}", self.host, self.port))
            {
                hdrs.insert(http::header::HOST, hv);
            }
            for (k, v) in &self.custom_headers {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    hdrs.insert(hn, hv);
                }
            }
        }
        builder
    }

    /// Single-frame fast path for small requests (`<= 16 KiB`, e.g. JSON webhooks).
    pub async fn forward_inline_request(
        &self,
        inline: RequestInline,
        outbound_tx: mpsc::Sender<Bytes>,
        hub: Option<Arc<InspectorHub>>,
        flow: TunnelFlow,
    ) {
        let started = Instant::now();
        let req_id = inline.req_id;
        let capture = hub.is_some();

        let chaos_delay_ms = match self.apply_chaos(&inline.path_and_query).await {
            Ok(delay_ms) => delay_ms,
            Err((status, delay_ms)) => {
                let req_bytes = inline.body.len();
                let req_preview = if capture {
                    inline.body[..req_bytes.min(MAX_PREVIEW_BYTES)].to_vec()
                } else {
                    Vec::new()
                };
                self.emit_chaos_fault(
                    req_id,
                    status,
                    delay_ms,
                    inline.method,
                    inline.path_and_query,
                    inline.headers,
                    req_preview,
                    req_bytes,
                    started,
                    outbound_tx,
                    hub,
                )
                .await;
                return;
            }
        };

        let req_bytes = inline.body.len();
        let req_preview = if capture {
            inline.body[..req_bytes.min(MAX_PREVIEW_BYTES)].to_vec()
        } else {
            Vec::new()
        };

        let builder = self.build_upstream_request_parts(
            &inline.method,
            &inline.path_and_query,
            &inline.headers,
        );
        let Ok(http_req) = builder.body(Full::new(inline.body)) else {
            let _ = send_inline_error(&outbound_tx, req_id, 500, "invalid request").await;
            return;
        };

        let resp_res = self.simple_client.request(http_req).await;
        let local_latency_us = started.elapsed().as_micros() as u64;

        self.finish_response(
            req_id,
            inline.method,
            inline.path_and_query,
            inline.headers,
            resp_res,
            local_latency_us,
            started,
            chaos_delay_ms,
            Some((req_preview, req_bytes)),
            None,
            outbound_tx,
            hub,
            &flow,
        )
        .await;
    }

    /// Forwards a multiplexed tunnel request (empty-body fast path or streaming upload).
    pub async fn forward_tunnel_request(
        &self,
        head: RequestHead,
        req_body_rx: Option<StreamReceiver<Result<Bytes, io::Error>>>,
        outbound_tx: mpsc::Sender<Bytes>,
        hub: Option<Arc<InspectorHub>>,
        flow: TunnelFlow,
    ) {
        let started = Instant::now();
        let req_id = head.req_id;
        let capture = hub.is_some();

        let chaos_delay_ms = match self.apply_chaos(&head.path_and_query).await {
            Ok(delay_ms) => delay_ms,
            Err((status, delay_ms)) => {
                drop(req_body_rx);
                self.emit_chaos_fault(
                    req_id,
                    status,
                    delay_ms,
                    head.method,
                    head.path_and_query,
                    head.headers,
                    Vec::new(),
                    0,
                    started,
                    outbound_tx,
                    hub,
                )
                .await;
                return;
            }
        };

        let builder =
            self.build_upstream_request_parts(&head.method, &head.path_and_query, &head.headers);

        let (resp_res, req_preview_task) = match req_body_rx {
            None => {
                let Ok(http_req) = builder.body(Full::new(Bytes::new())) else {
                    let _ = send_inline_error(&outbound_tx, req_id, 500, "invalid request").await;
                    return;
                };
                (self.simple_client.request(http_req).await, None)
            }
            Some(mut body_rx) => {
                let (upstream_tx, upstream_rx) =
                    mpsc::channel::<Result<HyperFrame<Bytes>, io::Error>>(32);
                let credit_tx = flow.enabled().then(|| outbound_tx.clone());
                let (stop, mut stopped) = oneshot::channel::<()>();
                let task = tokio::spawn(async move {
                    let mut preview = Vec::new();
                    let mut total_bytes = 0usize;
                    loop {
                        let item = tokio::select! {
                            biased;
                            // The response is finished: nobody needs the rest.
                            _ = &mut stopped => break,
                            item = body_rx.recv() => item,
                        };
                        let Some(item) = item else {
                            break;
                        };
                        // Hand the consumed bytes back to the relay so it can send more.
                        // The bounded channel to the local app below is what slows this
                        // loop down when the app reads slowly.
                        if let Some(credit_tx) = &credit_tx
                            && let Some(credit) = body_rx.take_credit()
                            && let Ok(update) = (Frame::WindowUpdate { req_id, credit }).encode()
                        {
                            let _ = credit_tx.send(update).await;
                        }
                        match item {
                            Ok(chunk) => {
                                total_bytes += chunk.len();
                                if capture && preview.len() < MAX_PREVIEW_BYTES {
                                    let take = (MAX_PREVIEW_BYTES - preview.len()).min(chunk.len());
                                    preview.extend_from_slice(&chunk[..take]);
                                }
                                if upstream_tx.send(Ok(HyperFrame::data(chunk))).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = upstream_tx.send(Err(e)).await;
                                break;
                            }
                        }
                    }
                    (preview, total_bytes)
                });

                let body = StreamBody::new(ReceiverStream::new(upstream_rx));
                let Ok(http_req) = builder.body(body) else {
                    let _ = send_inline_error(&outbound_tx, req_id, 500, "invalid request").await;
                    return;
                };
                (
                    self.stream_client.request(http_req).await,
                    Some(UploadTask { task, stop }),
                )
            }
        };

        let local_latency_us = started.elapsed().as_micros() as u64;

        self.finish_response(
            req_id,
            head.method,
            head.path_and_query,
            head.headers,
            resp_res,
            local_latency_us,
            started,
            chaos_delay_ms,
            None,
            req_preview_task,
            outbound_tx,
            hub,
            &flow,
        )
        .await;
    }

    /// Evaluates chaos policy with a single relaxed atomic check when disabled.
    /// Returns `Ok(injected_delay_ms)` to continue forwarding, or `Err((status, delay_ms))` to inject a fault.
    async fn apply_chaos(&self, path: &str) -> Result<u64, (u16, u64)> {
        if !self.chaos.is_active() {
            return Ok(0);
        }
        match self.chaos.evaluate(path).await {
            ChaosAction::Pass => Ok(0),
            ChaosAction::Delay(d) => {
                let ms = d.as_millis() as u64;
                tokio::time::sleep(d).await;
                Ok(ms)
            }
            ChaosAction::Fault { delay, status } => {
                let ms = if let Some(d) = delay {
                    let ms = d.as_millis() as u64;
                    tokio::time::sleep(d).await;
                    ms
                } else {
                    0
                };
                Err((status, ms))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn emit_chaos_fault(
        &self,
        req_id: u64,
        status: u16,
        delay_ms: u64,
        method: String,
        path_and_query: String,
        req_headers: Vec<(String, String)>,
        req_preview: Vec<u8>,
        req_bytes: usize,
        started: Instant,
        outbound_tx: mpsc::Sender<Bytes>,
        hub: Option<Arc<InspectorHub>>,
    ) {
        let body_str = format!(
            r#"{{"error":"localhop chaos fault injected","status":{status},"delay_ms":{delay_ms}}}"#
        );
        let body_bytes = Bytes::from(body_str.clone());
        let resp_headers = vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-localhop-chaos".to_string(),
                format!("fault={status};delay_ms={delay_ms}"),
            ),
        ];
        let local_latency_us = started.elapsed().as_micros() as u64;

        if let Ok(encoded) = Frame::ResponseInline(ResponseInline {
            req_id,
            status,
            headers: resp_headers.clone(),
            local_latency_us,
            body: body_bytes,
        })
        .encode()
        {
            let _ = outbound_tx.send(encoded).await;
        }

        if !self.quiet {
            print_access_line(
                status,
                &method,
                &path_and_query,
                local_latency_us,
                local_latency_us,
                true,
            );
        }

        if let Some(hub) = hub {
            let id = hub.next_record_id();
            hub.push_record(TrafficRecord {
                id,
                timestamp_ms: now_millis(),
                source: "chaos".to_string(),
                target: self.target_display(),
                method,
                path_and_query,
                request_headers: req_headers,
                request_body: format_body_preview(&req_preview, req_bytes),
                request_bytes: req_bytes,
                status,
                response_headers: resp_headers,
                response_body: body_str.clone(),
                response_bytes: body_str.len(),
                local_latency_us,
                error: Some(format!("chaos fault injected ({status})")),
            })
            .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_response(
        &self,
        req_id: u64,
        method: String,
        path_and_query: String,
        req_headers: Vec<(String, String)>,
        resp_res: Result<http::Response<hyper::body::Incoming>, hyper_util::client::legacy::Error>,
        local_latency_us: u64,
        started: Instant,
        chaos_delay_ms: u64,
        inline_req_preview: Option<(Vec<u8>, usize)>,
        req_preview_task: Option<UploadTask>,
        outbound_tx: mpsc::Sender<Bytes>,
        hub: Option<Arc<InspectorHub>>,
        flow: &TunnelFlow,
    ) {
        let capture = hub.is_some();

        match resp_res {
            Ok(mut resp) => {
                let status = resp.status().as_u16();
                let is_sse = resp
                    .headers()
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));

                let declared_len = resp
                    .headers()
                    .get(http::header::CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .or_else(|| resp.body().size_hint().exact());

                let mut resp_headers = Vec::with_capacity(resp.headers().len() + 1);
                for (n, v) in resp.headers() {
                    if !is_hop_by_hop_header(n.as_str())
                        && let Ok(val) = v.to_str()
                    {
                        resp_headers.push((n.as_str().to_string(), val.to_string()));
                    }
                }
                if chaos_delay_ms > 0 {
                    resp_headers.push((
                        "x-localhop-chaos".to_string(),
                        format!("delay_ms={chaos_delay_ms}"),
                    ));
                }

                let inline_eligible =
                    !is_sse && declared_len.is_some_and(|n| n <= INLINE_BODY_LIMIT as u64);

                let (effective_status, resp_preview, resp_bytes, saved_resp_headers, resp_error) =
                    if inline_eligible {
                        // Single-frame fast path: collect small body and emit 1 ResponseInline frame
                        match resp.into_body().collect().await {
                            Ok(collected) => {
                                let body_bytes = collected.to_bytes();
                                let resp_bytes = body_bytes.len();
                                let preview = if capture {
                                    body_bytes[..resp_bytes.min(MAX_PREVIEW_BYTES)].to_vec()
                                } else {
                                    Vec::new()
                                };
                                let saved_hdrs = if capture {
                                    resp_headers.clone()
                                } else {
                                    Vec::new()
                                };
                                if let Ok(encoded) = Frame::ResponseInline(ResponseInline {
                                    req_id,
                                    status,
                                    headers: resp_headers,
                                    local_latency_us,
                                    body: body_bytes,
                                })
                                .encode()
                                {
                                    let _ = outbound_tx.send(encoded).await;
                                }
                                (status, preview, resp_bytes, saved_hdrs, None)
                            }
                            Err(err) => {
                                let err_msg = format!("failed to read local response body: {err}");
                                let _ =
                                    send_inline_error(&outbound_tx, req_id, 502, &err_msg).await;
                                let preview = err_msg.as_bytes().to_vec();
                                let resp_bytes = preview.len();
                                (502, preview, resp_bytes, Vec::new(), Some(err_msg))
                            }
                        }
                    } else {
                        // Streaming path for large files, chunked responses, and SSE streams
                        let saved_hdrs = if capture {
                            resp_headers.clone()
                        } else {
                            Vec::new()
                        };
                        if let Ok(bytes) = Frame::ResponseHead(ResponseHead {
                            req_id,
                            status,
                            headers: resp_headers,
                            local_latency_us,
                        })
                        .encode()
                        {
                            let _ = outbound_tx.send(bytes).await;
                        }

                        let mut preview = Vec::new();
                        let mut total_bytes = 0usize;
                        let mut stream_err: Option<String> = None;
                        let mut outbound_closed = false;
                        let window = flow.open(req_id);
                        let body_stream = resp.body_mut();
                        while let Some(frame_res) = body_stream.frame().await {
                            match frame_res {
                                Ok(frame) => {
                                    if let Ok(data) = frame.into_data()
                                        && !data.is_empty()
                                    {
                                        total_bytes += data.len();
                                        if capture && preview.len() < MAX_PREVIEW_BYTES {
                                            let take =
                                                (MAX_PREVIEW_BYTES - preview.len()).min(data.len());
                                            preview.extend_from_slice(&data[..take]);
                                        }
                                        for part in split_body(data) {
                                            // Wait for the relay to have room for this
                                            // stream. Not reading the local socket here
                                            // is what slows the local app down in turn.
                                            if let Some(window) = &window
                                                && window.credit.reserve(part.len()).await.is_err()
                                            {
                                                outbound_closed = true;
                                                break;
                                            }
                                            if let Ok(bytes) = (Frame::ResponseBody {
                                                req_id,
                                                chunk: part,
                                            })
                                            .encode()
                                                && outbound_tx.send(bytes).await.is_err()
                                            {
                                                outbound_closed = true;
                                                break;
                                            }
                                        }
                                        if outbound_closed {
                                            break;
                                        }
                                    }
                                }
                                Err(err) => {
                                    stream_err =
                                        Some(format!("local response body aborted: {err}"));
                                    break;
                                }
                            }
                        }

                        if !outbound_closed {
                            if stream_err.is_some() {
                                if let Ok(cancel) = (Frame::Cancel { req_id }).encode() {
                                    let _ = outbound_tx.send(cancel).await;
                                }
                            } else if let Ok(end) = (Frame::ResponseEnd { req_id }).encode() {
                                let _ = outbound_tx.send(end).await;
                            }
                        }
                        (status, preview, total_bytes, saved_hdrs, stream_err)
                    };

                if !self.quiet {
                    let total_us = started.elapsed().as_micros() as u64;
                    print_access_line(
                        effective_status,
                        &method,
                        &path_and_query,
                        local_latency_us,
                        total_us,
                        chaos_delay_ms > 0,
                    );
                }

                if let Some(hub) = hub {
                    let id = hub.next_record_id();
                    let (req_preview, req_bytes) = if let Some(p) = inline_req_preview {
                        p
                    } else if let Some(upload) = req_preview_task {
                        upload.finish().await
                    } else {
                        (Vec::new(), 0)
                    };
                    let request_body = {
                        let req_encoding = req_headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("content-encoding"))
                            .map(|(_, v)| v.as_str());
                        format_body_preview_with_encoding(&req_preview, req_bytes, req_encoding)
                    };
                    let response_body = {
                        let resp_encoding = saved_resp_headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("content-encoding"))
                            .map(|(_, v)| v.as_str());
                        format_body_preview_with_encoding(&resp_preview, resp_bytes, resp_encoding)
                    };

                    hub.push_record(TrafficRecord {
                        id,
                        timestamp_ms: now_millis(),
                        source: if chaos_delay_ms > 0 {
                            "chaos".to_string()
                        } else {
                            "tunnel".to_string()
                        },
                        target: self.target_display(),
                        method,
                        path_and_query,
                        request_headers: req_headers,
                        request_body,
                        request_bytes: req_bytes,
                        status: effective_status,
                        response_headers: saved_resp_headers,
                        response_body,
                        response_bytes: resp_bytes,
                        local_latency_us,
                        error: resp_error,
                    })
                    .await;
                }
            }
            Err(err) => {
                let err_msg = format!(
                    "could not reach local server at http://{}:{}: {err}",
                    self.host, self.port
                );
                let _ = send_inline_error(&outbound_tx, req_id, 502, &err_msg).await;

                if !self.quiet {
                    print_access_line(
                        502,
                        &method,
                        &path_and_query,
                        local_latency_us,
                        local_latency_us,
                        chaos_delay_ms > 0,
                    );
                }

                if let Some(hub) = hub {
                    let id = hub.next_record_id();
                    let (req_preview, req_bytes) = if let Some(p) = inline_req_preview {
                        p
                    } else if let Some(upload) = req_preview_task {
                        upload.finish().await
                    } else {
                        (Vec::new(), 0)
                    };
                    hub.push_record(TrafficRecord {
                        id,
                        timestamp_ms: now_millis(),
                        source: "tunnel".to_string(),
                        target: self.target_display(),
                        method,
                        path_and_query,
                        request_headers: req_headers,
                        request_body: format_body_preview(&req_preview, req_bytes),
                        request_bytes: req_bytes,
                        status: 502,
                        response_headers: vec![],
                        response_body: err_msg.clone(),
                        response_bytes: err_msg.len(),
                        local_latency_us,
                        error: Some(err_msg),
                    })
                    .await;
                }
            }
        }
    }

    /// Bridges a tunneled WebSocket upgrade directly to the local dev server.
    pub async fn forward_ws_connection(
        &self,
        open: WsOpen,
        mut from_tunnel_rx: StreamReceiver<(bool, Bytes)>,
        outbound_tx: mpsc::Sender<Bytes>,
        hub: Option<Arc<InspectorHub>>,
        window: Option<StreamWindow>,
    ) {
        let started = Instant::now();
        let req_id = open.req_id;
        let ws_uri = format!("ws://{}:{}{}", self.host, self.port, open.path_and_query);

        let mut req = match ws_uri.into_client_request() {
            Ok(r) => r,
            Err(e) => {
                let _ = send_ws_opened(&outbound_tx, req_id, false, Some(e.to_string())).await;
                return;
            }
        };

        for (k, v) in &open.headers {
            let lower = k.to_ascii_lowercase();
            if is_hop_by_hop_header(&lower)
                || lower == "host"
                || (lower.starts_with("sec-websocket-") && lower != "sec-websocket-protocol")
            {
                continue;
            }
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                req.headers_mut().append(hn, hv);
            }
        }

        let ws_conn = connect_async_with_config(req, None, true).await;
        let local_latency_us = started.elapsed().as_micros() as u64;

        match ws_conn {
            Ok((local_ws, _resp)) => {
                if send_ws_opened(&outbound_tx, req_id, true, None)
                    .await
                    .is_err()
                {
                    return;
                }

                if !self.quiet {
                    print_access_line(
                        101,
                        "WS",
                        &open.path_and_query,
                        local_latency_us,
                        local_latency_us,
                        false,
                    );
                }

                if let Some(hub) = hub {
                    let id = hub.next_record_id();
                    hub.push_record(TrafficRecord {
                        id,
                        timestamp_ms: now_millis(),
                        source: "websocket".to_string(),
                        target: self.target_display(),
                        method: "WS".to_string(),
                        path_and_query: open.path_and_query,
                        request_headers: open.headers,
                        request_body: String::new(),
                        request_bytes: 0,
                        status: 101,
                        response_headers: vec![("upgrade".to_string(), "websocket".to_string())],
                        response_body: "WebSocket connection established".to_string(),
                        response_bytes: 0,
                        local_latency_us,
                        error: None,
                    })
                    .await;
                }

                let (mut local_tx, mut local_rx) = local_ws.split();

                // `window` is the credit for messages from the local app towards the
                // public client. It exists only when the relay has flow control.
                let credit_tx = window.is_some().then(|| outbound_tx.clone());
                let to_local = tokio::spawn(async move {
                    while let Some((is_binary, payload)) = from_tunnel_rx.recv().await {
                        let msg = if is_binary {
                            TungMsg::Binary(payload)
                        } else {
                            match String::from_utf8(payload.to_vec()) {
                                Ok(t) => TungMsg::Text(t.into()),
                                Err(e) => TungMsg::Binary(Bytes::from(e.into_bytes())),
                            }
                        };
                        if local_tx.send(msg).await.is_err() {
                            break;
                        }
                        // The local app took the message: let the public client send more.
                        if let Some(credit_tx) = &credit_tx
                            && let Some(credit) = from_tunnel_rx.take_credit()
                            && let Ok(update) = (Frame::WindowUpdate { req_id, credit }).encode()
                            && credit_tx.send(update).await.is_err()
                        {
                            break;
                        }
                    }
                    let _ = local_tx.send(TungMsg::Close(None)).await;
                });

                // False once the relay has ended the WebSocket.
                let mut forwarding = true;
                while let Some(Ok(msg)) = local_rx.next().await {
                    let (is_binary, payload) = match msg {
                        TungMsg::Text(t) => (false, Bytes::copy_from_slice(t.as_bytes())),
                        TungMsg::Binary(data) => (true, data),
                        TungMsg::Close(_) => break,
                        _ => continue,
                    };
                    if !forwarding {
                        continue;
                    }
                    // Wait until the public client has taken earlier messages. The
                    // window is closed when the relay ends the WebSocket.
                    if let Some(window) = &window
                        && window.credit.reserve(payload.len()).await.is_err()
                    {
                        // The public side is done, but what it sent before that can
                        // still be on its way to the local app. Leave the socket
                        // open until the app closes it, and only stop forwarding.
                        forwarding = false;
                        continue;
                    }
                    if let Ok(b) = (Frame::WsMessage {
                        req_id,
                        is_binary,
                        payload,
                    })
                    .encode()
                        && outbound_tx.send(b).await.is_err()
                    {
                        break;
                    }
                }

                if let Ok(close) = (Frame::WsClose { req_id }).encode() {
                    let _ = outbound_tx.send(close).await;
                }
                to_local.abort();
            }
            Err(err) => {
                let msg = format!("local websocket upgrade failed: {err}");
                let _ = send_ws_opened(&outbound_tx, req_id, false, Some(msg.clone())).await;

                if !self.quiet {
                    print_access_line(
                        502,
                        "WS",
                        &open.path_and_query,
                        local_latency_us,
                        local_latency_us,
                        false,
                    );
                }

                if let Some(hub) = hub {
                    let id = hub.next_record_id();
                    hub.push_record(TrafficRecord {
                        id,
                        timestamp_ms: now_millis(),
                        source: "websocket".to_string(),
                        target: self.target_display(),
                        method: "WS".to_string(),
                        path_and_query: open.path_and_query,
                        request_headers: open.headers,
                        request_body: String::new(),
                        request_bytes: 0,
                        status: 502,
                        response_headers: vec![],
                        response_body: msg.clone(),
                        response_bytes: msg.len(),
                        local_latency_us,
                        error: Some(msg),
                    })
                    .await;
                }
            }
        }
    }

    /// Replays a captured (or edited) request directly against the local dev server.
    pub async fn replay_request(
        &self,
        record_id: u64,
        method_str: String,
        path_and_query: String,
        headers: Vec<(String, String)>,
        body: Bytes,
    ) -> TrafficRecord {
        let started = Instant::now();
        let req_bytes = body.len();
        let req_preview =
            format_body_preview(&body[..body.len().min(MAX_PREVIEW_BYTES)], req_bytes);

        let normalized_path = if path_and_query.starts_with('/') {
            path_and_query
        } else {
            format!("/{path_and_query}")
        };
        let uri = format!("http://{}:{}{}", self.host, self.port, normalized_path);
        let method = Method::from_bytes(method_str.as_bytes()).unwrap_or(Method::GET);

        let mut builder = Request::builder().method(method).uri(&uri);
        if let Some(hdrs) = builder.headers_mut() {
            for (k, v) in &headers {
                if is_hop_by_hop_header(k)
                    || k.eq_ignore_ascii_case("host")
                    || k.eq_ignore_ascii_case("content-length")
                {
                    continue;
                }
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    hdrs.append(hn, hv);
                }
            }
            if let Ok(hv) = HeaderValue::from_str(&format!("{}:{}", self.host, self.port)) {
                hdrs.insert(http::header::HOST, hv);
            }
        }

        let http_req = match builder.body(Full::new(body)) {
            Ok(r) => r,
            Err(e) => {
                return TrafficRecord {
                    id: record_id,
                    timestamp_ms: now_millis(),
                    source: "replay".to_string(),
                    target: self.target_display(),
                    method: method_str,
                    path_and_query: normalized_path,
                    request_headers: headers,
                    request_body: req_preview,
                    request_bytes: req_bytes,
                    status: 0,
                    response_headers: vec![],
                    response_body: e.to_string(),
                    response_bytes: 0,
                    local_latency_us: 0,
                    error: Some(e.to_string()),
                };
            }
        };

        let resp_res = self.simple_client.request(http_req).await;
        let local_latency_us = started.elapsed().as_micros() as u64;

        match resp_res {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let response_headers: Vec<(String, String)> = resp
                    .headers()
                    .iter()
                    .filter(|(n, _)| !is_hop_by_hop_header(n.as_str()))
                    .filter_map(|(n, v)| {
                        v.to_str()
                            .ok()
                            .map(|val| (n.as_str().to_string(), val.to_string()))
                    })
                    .collect();

                let body_bytes = resp
                    .into_body()
                    .collect()
                    .await
                    .map(|c| c.to_bytes())
                    .unwrap_or_default();
                let resp_bytes = body_bytes.len();
                let resp_encoding = response_headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("content-encoding"))
                    .map(|(_, v)| v.as_str());
                let resp_preview = format_body_preview_with_encoding(
                    &body_bytes[..body_bytes.len().min(MAX_PREVIEW_BYTES)],
                    resp_bytes,
                    resp_encoding,
                );

                if !self.quiet {
                    print_access_line(
                        status,
                        &method_str,
                        &normalized_path,
                        local_latency_us,
                        local_latency_us,
                        false,
                    );
                }

                TrafficRecord {
                    id: record_id,
                    timestamp_ms: now_millis(),
                    source: "replay".to_string(),
                    target: self.target_display(),
                    method: method_str,
                    path_and_query: normalized_path,
                    request_headers: headers,
                    request_body: req_preview,
                    request_bytes: req_bytes,
                    status,
                    response_headers,
                    response_body: resp_preview,
                    response_bytes: resp_bytes,
                    local_latency_us,
                    error: None,
                }
            }
            Err(err) => {
                let msg = format!("replay failed: {err}");
                TrafficRecord {
                    id: record_id,
                    timestamp_ms: now_millis(),
                    source: "replay".to_string(),
                    target: self.target_display(),
                    method: method_str,
                    path_and_query: normalized_path,
                    request_headers: headers,
                    request_body: req_preview,
                    request_bytes: req_bytes,
                    status: 502,
                    response_headers: vec![],
                    response_body: msg.clone(),
                    response_bytes: msg.len(),
                    local_latency_us,
                    error: Some(msg),
                }
            }
        }
    }
}

async fn send_ws_opened(
    outbound_tx: &mpsc::Sender<Bytes>,
    req_id: u64,
    accepted: bool,
    error: Option<String>,
) -> Result<(), ()> {
    let frame = Frame::WsOpened(WsOpened {
        req_id,
        accepted,
        error,
    });
    if let Ok(b) = frame.encode() {
        outbound_tx.send(b).await.map_err(|_| ())?;
    }
    Ok(())
}

async fn send_inline_error(
    outbound_tx: &mpsc::Sender<Bytes>,
    req_id: u64,
    status: u16,
    message: &str,
) -> Result<(), ()> {
    let frame = Frame::ResponseInline(ResponseInline {
        req_id,
        status,
        headers: vec![(
            "content-type".to_string(),
            "text/plain; charset=utf-8".to_string(),
        )],
        local_latency_us: 0,
        body: Bytes::copy_from_slice(message.as_bytes()),
    });
    if let Ok(b) = frame.encode() {
        let _ = outbound_tx.send(b).await;
    }
    Ok(())
}

fn print_access_line(
    status: u16,
    method: &str,
    path: &str,
    local_us: u64,
    total_us: u64,
    chaos: bool,
) {
    let color = match status {
        100..=199 => "\x1b[35m",
        200..=299 => "\x1b[32m",
        300..=399 => "\x1b[36m",
        400..=499 => "\x1b[33m",
        _ => "\x1b[31m",
    };
    let chaos_tag = if chaos { " \x1b[33m[chaos]\x1b[0m" } else { "" };
    let local_ms = local_us as f64 / 1000.0;
    let total_ms = total_us as f64 / 1000.0;
    println!(
        "  {color}{status:3}\x1b[0m  {method:<6} {path:<40} \x1b[90mlocal {local_ms:.2}ms · total {total_ms:.2}ms\x1b[0m{chaos_tag}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chaos::ChaosConfig;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_raw_http_server(raw_response: &'static [u8]) -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(raw_response).await;
                let _ = sock.shutdown().await;
            }
        });
        port
    }

    #[tokio::test]
    async fn streamed_response_waits_for_credit_from_the_relay() {
        use localhop_protocol::flow::{MAX_BODY_CHUNK, STREAM_WINDOW};
        const TOTAL: usize = 3 * 1024 * 1024;

        let mut raw = format!("HTTP/1.1 200 OK\r\nContent-Length: {TOTAL}\r\n\r\n").into_bytes();
        raw.extend(std::iter::repeat_n(b'x', TOTAL));
        let port = spawn_raw_http_server(Box::leak(raw.into_boxed_slice())).await;

        let chaos = ChaosController::new(ChaosConfig::default());
        let fwd = LocalForwarder::new("127.0.0.1".into(), port, false, true, vec![], chaos);
        let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(4096);
        let flow = TunnelFlow::new(true);

        let task = {
            let flow = flow.clone();
            tokio::spawn(async move {
                fwd.forward_tunnel_request(
                    RequestHead {
                        req_id: 3,
                        method: "GET".into(),
                        path_and_query: "/big".into(),
                        headers: vec![],
                        has_body: false,
                    },
                    None,
                    out_tx,
                    None,
                    flow,
                )
                .await;
            })
        };

        // The relay returns no credit. The forwarder uses up the window (it stops
        // when the next frame no longer fits) and must then send nothing more.
        let window = STREAM_WINDOW as usize;
        let mut sent = 0usize;
        let mut idle = Duration::from_secs(10);
        while let Ok(Some(raw)) = tokio::time::timeout(idle, out_rx.recv()).await {
            match Frame::decode(raw).unwrap() {
                Frame::ResponseHead(head) => assert_eq!(head.status, 200),
                Frame::ResponseBody { req_id: 3, chunk } => sent += chunk.len(),
                other => panic!("unexpected frame before any credit: {other:?}"),
            }
            if sent > window - MAX_BODY_CHUNK {
                idle = Duration::from_millis(300);
            }
        }
        assert!(
            sent > window - MAX_BODY_CHUNK,
            "only {sent} bytes arrived, the window was never used up"
        );
        assert!(
            sent <= window,
            "sent {sent} bytes without credit, window is {window}"
        );
        assert!(!task.is_finished(), "response must still be waiting");

        // Credit comes back as the public client reads, and the rest follows.
        flow.grant(3, sent as u32);
        let mut ended = false;
        while let Ok(Some(raw)) = tokio::time::timeout(Duration::from_secs(10), out_rx.recv()).await
        {
            match Frame::decode(raw).unwrap() {
                Frame::ResponseBody { chunk, .. } => {
                    sent += chunk.len();
                    flow.grant(3, chunk.len() as u32);
                }
                Frame::ResponseEnd { req_id: 3 } => {
                    ended = true;
                    break;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
        assert!(ended, "response did not finish after credit was returned");
        assert_eq!(sent, TOTAL);

        task.await.unwrap();
        assert!(
            flow.windows.as_ref().unwrap().is_empty(),
            "finished response left its window registered"
        );
    }

    #[tokio::test]
    async fn inline_body_read_error_sends_502_and_records_inspector_error() {
        // Content-Length says 100 bytes (inline-eligible), but server closes after 2 bytes.
        let port = spawn_raw_http_server(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhi").await;
        let chaos = ChaosController::new(ChaosConfig::default());
        let fwd = LocalForwarder::new("127.0.0.1".into(), port, false, true, vec![], chaos);
        let hub = InspectorHub::new(fwd.target_display(), "ws://127.0.0.1:8080".into());
        let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(16);

        fwd.forward_tunnel_request(
            RequestHead {
                req_id: 1,
                method: "GET".into(),
                path_and_query: "/truncated-inline".into(),
                headers: vec![],
                has_body: false,
            },
            None,
            out_tx,
            Some(hub.clone()),
            TunnelFlow::default(),
        )
        .await;

        let raw = out_rx.recv().await.expect("expected 502 ResponseInline");
        match Frame::decode(raw).unwrap() {
            Frame::ResponseInline(resp) => {
                assert_eq!(resp.req_id, 1);
                assert_eq!(resp.status, 502);
            }
            other => panic!("expected 502 ResponseInline, got {other:?}"),
        }
        assert!(out_rx.try_recv().is_err(), "expected no extra frames");

        let snap = hub.records_snapshot_for_test().await;
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].status, 502);
        assert!(snap[0].error.is_some());
    }

    #[tokio::test]
    async fn streamed_body_read_error_sends_cancel_not_response_end() {
        // Chunked response closes without final 0\r\n\r\n chunk.
        let port = spawn_raw_http_server(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
        )
        .await;
        let chaos = ChaosController::new(ChaosConfig::default());
        let fwd = LocalForwarder::new("127.0.0.1".into(), port, false, true, vec![], chaos);
        let hub = InspectorHub::new(fwd.target_display(), "ws://127.0.0.1:8080".into());
        let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(16);

        fwd.forward_tunnel_request(
            RequestHead {
                req_id: 2,
                method: "GET".into(),
                path_and_query: "/truncated-stream".into(),
                headers: vec![],
                has_body: false,
            },
            None,
            out_tx,
            Some(hub.clone()),
            TunnelFlow::default(),
        )
        .await;

        let mut frames = Vec::new();
        while let Ok(raw) = out_rx.try_recv() {
            frames.push(Frame::decode(raw).unwrap());
        }

        assert!(
            matches!(frames.first(), Some(Frame::ResponseHead(h)) if h.req_id == 2 && h.status == 200),
            "expected ResponseHead first, got {frames:?}"
        );
        assert!(
            frames
                .iter()
                .any(|f| matches!(f, Frame::Cancel { req_id: 2 })),
            "expected Frame::Cancel on truncated stream, got {frames:?}"
        );
        assert!(
            !frames
                .iter()
                .any(|f| matches!(f, Frame::ResponseEnd { .. })),
            "must NOT send Frame::ResponseEnd on truncated stream, got {frames:?}"
        );

        let snap = hub.records_snapshot_for_test().await;
        assert_eq!(snap.len(), 1);
        assert!(snap[0].error.is_some());
    }
}
