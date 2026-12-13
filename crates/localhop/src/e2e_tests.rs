//! End-to-end tests: the real CLI session loop talking to the real relay, with a
//! local app behind it and public HTTP clients in front.

use crate::{
    chaos::{ChaosConfig, ChaosController},
    forwarder::LocalForwarder,
    inspector::InspectorHub,
    run_reconnect_loop,
};
use axum::{
    Router,
    body::Body,
    extract::{
        Query, State,
        ws::{Message as AxumWsMsg, WebSocketUpgrade},
    },
    routing::{get, post},
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame as HyperFrame;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use localhop_server::{Config, build_router};
use std::{
    collections::HashMap,
    convert::Infallible,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, task::JoinHandle};
use tokio_stream::wrappers::ReceiverStream;
use tokio_tungstenite::{connect_async, tungstenite::Message as TungMsg};

const MIB: usize = 1024 * 1024;
const CHUNK: usize = 64 * 1024;

/// Byte that fills chunk `index` of a generated body, so a reader can tell whether
/// data was lost, repeated or reordered on the way.
fn fill_byte(index: usize) -> u8 {
    (index % 251) as u8
}

fn patterned_body(len: usize) -> Bytes {
    let mut out = Vec::with_capacity(len);
    for index in 0..len.div_ceil(CHUNK) {
        let take = CHUNK.min(len - out.len());
        out.extend(std::iter::repeat_n(fill_byte(index), take));
    }
    Bytes::from(out)
}

fn assert_patterned(body: &[u8], expected_len: usize) {
    assert_eq!(
        body.len(),
        expected_len,
        "body length changed in the tunnel"
    );
    for (index, chunk) in body.chunks(CHUNK).enumerate() {
        assert!(
            chunk.iter().all(|b| *b == fill_byte(index)),
            "chunk {index} arrived corrupted or out of order"
        );
    }
}

/// What a test can steer and see inside the local app.
#[derive(Default)]
struct LocalApp {
    /// Lets `/slow-sink` and `/gated-big` go on.
    release: Notify,
    /// True while a `/gated-big` request waits for `release`.
    gated_waiting: AtomicBool,
    /// True once the local app is done with a `/gated-big` request, whether it
    /// sent the whole body or the request was dropped.
    gated_done: AtomicBool,
    /// Bytes that `/ws-slow-reader` has received.
    ws_received: AtomicUsize,
    /// True once the WebSocket of `/ws-slow-reader` has ended.
    ws_ended: AtomicBool,
}

/// Records the end of a `/gated-big` request, however it ends.
struct GatedRequest(Arc<LocalApp>);

impl Drop for GatedRequest {
    fn drop(&mut self) {
        self.0.gated_done.store(true, Ordering::SeqCst);
    }
}

/// The local app that the tunnel exposes.
async fn spawn_local_app(local: Arc<LocalApp>) -> SocketAddr {
    let app =
        Router::new()
            .route("/hello", get(|| async { "world" }))
            .route(
                "/big",
                get(|Query(q): Query<HashMap<String, usize>>| async move {
                    let chunks = q.get("mib").copied().unwrap_or(1) * MIB / CHUNK;
                    Body::from_stream(futures_util::stream::iter((0..chunks).map(|index| {
                        Ok::<_, Infallible>(Bytes::from(vec![fill_byte(index); CHUNK]))
                    })))
                }),
            )
            .route(
                "/gated-big",
                get(
                    |State(local): State<Arc<LocalApp>>,
                     Query(q): Query<HashMap<String, usize>>| async move {
                        let request = GatedRequest(local.clone());
                        // Answer only when the test says so.
                        local.gated_waiting.store(true, Ordering::SeqCst);
                        local.release.notified().await;
                        let chunks = q.get("mib").copied().unwrap_or(1) * MIB / CHUNK;
                        Body::from_stream(futures_util::stream::iter((0..chunks).map(
                            move |index| {
                                // The stream owns the request marker until it is dropped.
                                let _ = &request;
                                Ok::<_, Infallible>(Bytes::from(vec![fill_byte(index); CHUNK]))
                            },
                        )))
                    },
                ),
            )
            .route("/mirror", post(|body: Bytes| async move { body }))
            // Answers at once and never reads the upload.
            .route("/early", post(|| async { "early" }))
            .route(
                "/slow-sink",
                post(
                    |State(local): State<Arc<LocalApp>>, body: Body| async move {
                        // Leave the upload unread until the test says so.
                        local.release.notified().await;
                        let len = body.collect().await.map(|b| b.to_bytes().len());
                        format!("len={}", len.unwrap_or(0))
                    },
                ),
            )
            .route(
                "/ws",
                get(
                    |Query(q): Query<HashMap<String, usize>>, ws: WebSocketUpgrade| async move {
                        let flood_chunks = q.get("flood_mib").copied().unwrap_or(0) * MIB / CHUNK;
                        ws.on_upgrade(move |mut socket| async move {
                            // Push the whole flood without waiting for the peer to read.
                            for index in 0..flood_chunks {
                                let msg = AxumWsMsg::Binary(vec![fill_byte(index); CHUNK].into());
                                if socket.send(msg).await.is_err() {
                                    return;
                                }
                            }
                            // Then echo text back.
                            while let Some(Ok(msg)) = socket.next().await {
                                if let AxumWsMsg::Text(text) = msg {
                                    let reply = AxumWsMsg::Text(format!("echo:{text}").into());
                                    if socket.send(reply).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        })
                    },
                ),
            )
            .route(
                "/ws-burst-then-close",
                get(
                    |Query(q): Query<HashMap<String, usize>>, ws: WebSocketUpgrade| async move {
                        let chunks = q.get("mib").copied().unwrap_or(1) * MIB / CHUNK;
                        ws.on_upgrade(move |mut socket| async move {
                            // Send everything, close, then wait for the peer to finish.
                            for index in 0..chunks {
                                let msg = AxumWsMsg::Binary(vec![fill_byte(index); CHUNK].into());
                                if socket.send(msg).await.is_err() {
                                    return;
                                }
                            }
                            let _ = socket.send(AxumWsMsg::Close(None)).await;
                            while let Some(Ok(_)) = socket.next().await {}
                        })
                    },
                ),
            )
            .route(
                "/ws-slow-reader",
                get(
                    |State(local): State<Arc<LocalApp>>, ws: WebSocketUpgrade| async move {
                        ws.on_upgrade(move |socket| async move {
                            let (mut tx, mut rx) = socket.split();
                            // Talks all the time, and reads slowly.
                            let talker = tokio::spawn(async move {
                                loop {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                    if tx.send(AxumWsMsg::Text("tick".into())).await.is_err() {
                                        break;
                                    }
                                }
                            });
                            while let Some(Ok(msg)) = rx.next().await {
                                if let AxumWsMsg::Binary(data) = msg {
                                    local.ws_received.fetch_add(data.len(), Ordering::SeqCst);
                                    tokio::time::sleep(Duration::from_millis(3)).await;
                                }
                            }
                            talker.abort();
                            local.ws_ended.store(true, Ordering::SeqCst);
                        })
                    },
                ),
            )
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(local);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

struct Tunnel {
    /// Public base URL of the tunnel, without a trailing slash.
    base: String,
    /// Address of the relay, for tests that talk to it over a plain socket.
    relay: SocketAddr,
    id: String,
    local: Arc<LocalApp>,
    relay_state: Arc<localhop_server::AppState>,
    /// The CLI's TCP connections to the relay, so a test can cut them.
    relay_links: Arc<Mutex<Vec<JoinHandle<()>>>>,
    cli: JoinHandle<()>,
}

impl Tunnel {
    /// Cuts every connection between the CLI and the relay, like a network drop.
    fn cut_relay_connection(&self) {
        for link in self.relay_links.lock().unwrap().drain(..) {
            link.abort();
        }
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.cli.abort();
    }
}

/// Plain TCP forwarder in front of the relay. The CLI connects through it, which
/// gives tests a way to break the connection without stopping either side.
async fn spawn_cuttable_link(relay: SocketAddr) -> (SocketAddr, Arc<Mutex<Vec<JoinHandle<()>>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let links: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
    let accepted = links.clone();
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let link = tokio::spawn(async move {
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(relay).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
            accepted.lock().unwrap().push(link);
        }
    });
    (addr, links)
}

async fn start_tunnel(id: &str) -> Tunnel {
    start_tunnel_with(id, ChaosConfig::default(), None).await
}

/// `hub` switches the inspector on, as it is by default in the real CLI.
async fn start_tunnel_with(id: &str, chaos: ChaosConfig, hub: Option<Arc<InspectorHub>>) -> Tunnel {
    let (relay_app, relay_state) = build_router(Config::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            relay_app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });

    let local = Arc::new(LocalApp::default());
    let local_app = spawn_local_app(local.clone()).await;
    let forwarder = LocalForwarder::new(
        "127.0.0.1".into(),
        local_app.port(),
        false,
        true,
        vec![],
        ChaosController::new(chaos),
    );
    let (link, relay_links) = spawn_cuttable_link(relay).await;
    let cli = tokio::spawn(run_reconnect_loop(
        format!("ws://{link}/_localhop/ws"),
        Some(id.to_string()),
        None,
        None,
        forwarder,
        hub,
    ));

    tokio::time::timeout(Duration::from_secs(10), async {
        while relay_state.active_tunnels() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("CLI did not open its tunnel");

    Tunnel {
        base: format!("http://{relay}/t/{id}"),
        relay,
        id: id.to_string(),
        local,
        relay_state,
        relay_links,
        cli,
    }
}

fn http_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

async fn fetch(url: String) -> (http::response::Parts, String) {
    let req = Request::builder()
        .uri(url)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (parts, body) = http_client().request(req).await.unwrap().into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    (parts, String::from_utf8_lossy(&body).into_owned())
}

async fn get_text(url: String) -> String {
    let (parts, body) = fetch(url).await;
    assert_eq!(parts.status, StatusCode::OK);
    body
}

/// Sends small requests through the tunnel and fails if any of them hangs.
async fn assert_tunnel_responsive(tunnel: &Tunnel, why: &str) {
    for _ in 0..25 {
        let body = tokio::time::timeout(
            Duration::from_secs(5),
            get_text(format!("{}/hello", tunnel.base)),
        )
        .await
        .unwrap_or_else(|_| panic!("tunnel stalled {why}"));
        assert_eq!(body, "world");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_download_does_not_stall_other_requests() {
    const BIG_MIB: usize = 48;
    let tunnel = start_tunnel("e2e-slow-download").await;

    // A public client asks for a large download and then reads nothing.
    let req = Request::builder()
        .uri(format!("{}/big?mib={BIG_MIB}", tunnel.base))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let stalled = http_client().request(req).await.unwrap();
    assert_eq!(stalled.status(), StatusCode::OK);

    // Long enough for every buffer between the local app and that client to fill.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_tunnel_responsive(&tunnel, "behind a download that nobody reads").await;

    // When the slow client reads again it gets every byte, in order.
    let body = tokio::time::timeout(Duration::from_secs(60), stalled.into_body().collect())
        .await
        .expect("paused download did not resume")
        .expect("paused download failed")
        .to_bytes();
    assert_patterned(&body, BIG_MIB * MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_local_app_does_not_stall_other_requests() {
    const UPLOAD: usize = 8 * MIB;
    let tunnel = start_tunnel("e2e-slow-upload").await;

    // The local app accepts this upload but does not read it yet.
    let url = format!("{}/slow-sink", tunnel.base);
    let upload = tokio::spawn(async move {
        let req = Request::builder()
            .method("POST")
            .uri(url)
            .body(Full::new(patterned_body(UPLOAD)))
            .unwrap();
        let resp = http_client().request(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    });

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_tunnel_responsive(&tunnel, "behind an upload that the local app does not read").await;

    tunnel.local.release.notify_one();
    let (status, body) = tokio::time::timeout(Duration::from_secs(60), upload)
        .await
        .expect("paused upload did not resume")
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, format!("len={UPLOAD}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_bodies_cross_the_tunnel_intact_in_both_directions() {
    const SIZE: usize = 12 * MIB;
    let tunnel = start_tunnel("e2e-mirror").await;

    let req = Request::builder()
        .method("POST")
        .uri(format!("{}/mirror", tunnel.base))
        .body(Full::new(patterned_body(SIZE)))
        .unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(60), http_client().request(req))
        .await
        .expect("mirror request timed out")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = tokio::time::timeout(Duration::from_secs(60), resp.into_body().collect())
        .await
        .expect("mirror response timed out")
        .unwrap()
        .to_bytes();
    assert_patterned(&body, SIZE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_websocket_reader_does_not_stall_other_requests() {
    const FLOOD_MIB: usize = 24;
    let tunnel = start_tunnel("e2e-slow-ws").await;

    // The local app floods this WebSocket, and the public client reads nothing.
    let ws_url = format!(
        "{}/ws?flood_mib={FLOOD_MIB}",
        tunnel.base.replacen("http://", "ws://", 1)
    );
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(ws_url))
        .await
        .expect("websocket upgrade through the tunnel timed out")
        .unwrap();

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_tunnel_responsive(&tunnel, "behind a websocket that nobody reads").await;

    // When the client reads again it gets every message, in order.
    let drain = async {
        for index in 0..FLOOD_MIB * MIB / CHUNK {
            match socket.next().await {
                Some(Ok(TungMsg::Binary(data))) => {
                    assert_eq!(data.len(), CHUNK);
                    assert!(
                        data.iter().all(|b| *b == fill_byte(index)),
                        "websocket message {index} arrived corrupted or out of order"
                    );
                }
                other => panic!("websocket ended early at message {index}: {other:?}"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), drain)
        .await
        .expect("paused websocket did not resume");

    // And the same socket still works in the other direction.
    socket.send(TungMsg::Text("ping".into())).await.unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(10), socket.next())
        .await
        .expect("no echo after the flood");
    match reply {
        Some(Ok(TungMsg::Text(text))) => assert_eq!(text.as_str(), "echo:ping"),
        other => panic!("unexpected websocket reply: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_reconnects_and_keeps_its_tunnel_id_after_a_connection_drop() {
    let tunnel = start_tunnel("e2e-reconnect").await;
    assert_eq!(get_text(format!("{}/hello", tunnel.base)).await, "world");

    tunnel.cut_relay_connection();

    // The CLI comes back on its own, under the same public URL.
    let recovered = async {
        loop {
            let (parts, body) = fetch(format!("{}/hello", tunnel.base)).await;
            if parts.status == StatusCode::OK {
                return body;
            }
            assert_eq!(
                parts.status,
                StatusCode::BAD_GATEWAY,
                "unexpected answer while the tunnel was down: {body}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let body = tokio::time::timeout(Duration::from_secs(20), recovered)
        .await
        .expect("CLI did not reconnect after the connection was cut");
    assert_eq!(body, "world");
    assert_eq!(tunnel.relay_state.active_tunnels(), 1);
    assert!(
        !tunnel.relay_links.lock().unwrap().is_empty(),
        "the tunnel must be served by a new connection"
    );

    // And it survives a second drop just the same.
    tunnel.cut_relay_connection();
    let recovered_again = async {
        loop {
            let (parts, _) = fetch(format!("{}/hello", tunnel.base)).await;
            if parts.status == StatusCode::OK && tunnel.relay_state.active_tunnels() == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), recovered_again)
        .await
        .expect("CLI did not reconnect after a second drop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_faults_reach_the_public_client_only_on_the_configured_path() {
    let tunnel = start_tunnel_with(
        "e2e-chaos",
        ChaosConfig {
            enabled: true,
            fail_rate_pct: 100.0,
            fail_status: 503,
            path_prefix: "/big".into(),
            ..ChaosConfig::default()
        },
        None,
    )
    .await;

    // Inside the chaos path: every request gets the injected fault.
    for _ in 0..5 {
        let (parts, body) = fetch(format!("{}/big?mib=1", tunnel.base)).await;
        assert_eq!(parts.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            parts.headers.contains_key("x-localhop-chaos"),
            "an injected fault must be labelled as one"
        );
        assert!(body.contains("chaos fault injected"), "{body}");
    }

    // Outside it: the local app answers as usual.
    for _ in 0..5 {
        let (parts, body) = fetch(format!("{}/hello", tunnel.base)).await;
        assert_eq!(parts.status, StatusCode::OK);
        assert!(!parts.headers.contains_key("x-localhop-chaos"));
        assert_eq!(body, "world");
    }
}

/// A request body that the test feeds chunk by chunk.
type FedBody = StreamBody<ReceiverStream<Result<HyperFrame<Bytes>, Infallible>>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn response_before_the_end_of_an_upload_still_finishes_the_request() {
    let hub = InspectorHub::new("test".into(), "test".into());
    let tunnel = start_tunnel_with("e2e-early", ChaosConfig::default(), Some(hub.clone())).await;

    // The public client starts a streamed upload. The local app answers at once
    // and never reads it.
    let (chunks, body) = tokio::sync::mpsc::channel(4);
    let client: Client<HttpConnector, FedBody> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::builder()
        .method("POST")
        .uri(format!("{}/early", tunnel.base))
        .body(StreamBody::new(ReceiverStream::new(body)))
        .unwrap();
    let chunk = || Ok(HyperFrame::data(Bytes::from(vec![1u8; CHUNK])));
    chunks.send(chunk()).await.unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(10), client.request(req))
        .await
        .expect("no response while the upload was still open")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let answer = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&answer[..], b"early");

    // The client keeps uploading after it has the answer, then ends the body.
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_millis(30)).await;
        if chunks.send(chunk()).await.is_err() {
            break;
        }
    }
    drop(chunks);

    // The CLI must finish the request. The inspector record is the last thing it
    // writes, so a request task that hangs never produces one.
    let recorded = async {
        loop {
            let records = hub.records_snapshot_for_test().await;
            if records.iter().any(|r| r.path_and_query == "/early") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), recorded)
        .await
        .expect("the CLI never finished a request that was answered before its upload ended");
    assert_tunnel_responsive(&tunnel, "after an early response").await;
}

/// Waits until `flag` is set, or fails with `why`.
async fn wait_for_flag(flag: &AtomicBool, within: Duration, why: &str) {
    let set = async {
        while !flag.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(within, set)
        .await
        .unwrap_or_else(|_| panic!("{why}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_that_leaves_before_the_response_frees_the_local_app() {
    use tokio::io::AsyncWriteExt;
    let tunnel = start_tunnel("e2e-gone-early").await;

    // A public client asks for a large download that the local app is slow to start.
    let mut public = tokio::net::TcpStream::connect(tunnel.relay).await.unwrap();
    let request = format!(
        "GET /t/{}/gated-big?mib=8 HTTP/1.1\r\nHost: {}\r\n\r\n",
        tunnel.id, tunnel.relay
    );
    public.write_all(request.as_bytes()).await.unwrap();
    wait_for_flag(
        &tunnel.local.gated_waiting,
        Duration::from_secs(10),
        "the request never reached the local app",
    )
    .await;

    // The client gives up before the response starts. Only then is the local app
    // ready to answer, with a body much larger than one stream window.
    drop(public);
    tokio::time::sleep(Duration::from_millis(300)).await;
    tunnel.local.release.notify_one();

    // Nobody reads that response. The request must end anyway, and not sit in the
    // CLI with a full window and a connection to the local app that stays open.
    wait_for_flag(
        &tunnel.local.gated_done,
        Duration::from_secs(10),
        "the local app was left with a response that nobody reads",
    )
    .await;
    assert_tunnel_responsive(&tunnel, "after a client left before its response").await;
}

/// One side sends a burst and closes while the other side still talks. The burst
/// is larger than a stream window, so part of it is still queued in the tunnel
/// when the close arrives. All of it must be delivered, to a slow reader too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_burst_before_close_reaches_a_public_client_that_keeps_sending() {
    const BURST_MIB: usize = 4;
    let tunnel = start_tunnel("e2e-ws-tail-down").await;
    let ws_url = format!(
        "{}/ws-burst-then-close?mib={BURST_MIB}",
        tunnel.base.replacen("http://", "ws://", 1)
    );
    let (socket, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(ws_url))
        .await
        .expect("websocket upgrade through the tunnel timed out")
        .unwrap();
    let (mut tx, mut rx) = socket.split();

    let talker = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if tx.send(TungMsg::Text("tick".into())).await.is_err() {
                break;
            }
        }
    });

    let read = async {
        let mut messages = 0usize;
        loop {
            match rx.next().await {
                Some(Ok(TungMsg::Binary(data))) => {
                    assert_eq!(data.len(), CHUNK);
                    assert!(
                        data.iter().all(|b| *b == fill_byte(messages)),
                        "websocket message {messages} arrived corrupted or out of order"
                    );
                    messages += 1;
                    tokio::time::sleep(Duration::from_millis(3)).await;
                }
                Some(Ok(TungMsg::Close(_))) => return (messages, true),
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return (messages, false),
            }
        }
    };
    let (messages, clean_close) = tokio::time::timeout(Duration::from_secs(60), read)
        .await
        .expect("websocket never ended");
    talker.abort();
    assert_eq!(
        messages,
        BURST_MIB * MIB / CHUNK,
        "the end of the burst was lost"
    );
    assert!(clean_close, "the public client got no Close frame");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_burst_before_close_reaches_a_local_app_that_keeps_sending() {
    const BURST: usize = 4 * MIB;
    let tunnel = start_tunnel("e2e-ws-tail-up").await;
    let ws_url = format!(
        "{}/ws-slow-reader",
        tunnel.base.replacen("http://", "ws://", 1)
    );
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(ws_url))
        .await
        .expect("websocket upgrade through the tunnel timed out")
        .unwrap();

    // The public client sends its burst and closes at once.
    for _ in 0..BURST / CHUNK {
        socket
            .send(TungMsg::Binary(vec![3u8; CHUNK].into()))
            .await
            .unwrap();
    }
    let _ = socket.close(None).await;
    let _ = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(Ok(_)) = socket.next().await {}
    })
    .await;

    wait_for_flag(
        &tunnel.local.ws_ended,
        Duration::from_secs(30),
        "the websocket to the local app never ended",
    )
    .await;
    assert_eq!(
        tunnel.local.ws_received.load(Ordering::SeqCst),
        BURST,
        "the end of the burst never reached the local app"
    );
}
