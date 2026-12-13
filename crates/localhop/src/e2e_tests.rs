//! End-to-end tests: the real CLI session loop talking to the real relay, with a
//! local app behind it and public HTTP clients in front.

use crate::{
    chaos::{ChaosConfig, ChaosController},
    forwarder::LocalForwarder,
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
use http_body_util::{BodyExt, Full};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use localhop_server::{Config, build_router};
use std::{collections::HashMap, convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{sync::Notify, task::JoinHandle};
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

/// The local app that the tunnel exposes.
async fn spawn_local_app(release_sink: Arc<Notify>) -> SocketAddr {
    let app = Router::new()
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
        .route("/mirror", post(|body: Bytes| async move { body }))
        .route(
            "/slow-sink",
            post(
                |State(release): State<Arc<Notify>>, body: Body| async move {
                    // Leave the upload unread until the test says so.
                    release.notified().await;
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
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(release_sink);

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
    release_sink: Arc<Notify>,
    cli: JoinHandle<()>,
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.cli.abort();
    }
}

async fn start_tunnel(id: &str) -> Tunnel {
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

    let release_sink = Arc::new(Notify::new());
    let local_app = spawn_local_app(release_sink.clone()).await;
    let forwarder = LocalForwarder::new(
        "127.0.0.1".into(),
        local_app.port(),
        false,
        true,
        vec![],
        ChaosController::new(ChaosConfig::default()),
    );
    let cli = tokio::spawn(run_reconnect_loop(
        format!("ws://{relay}/_localhop/ws"),
        Some(id.to_string()),
        None,
        None,
        forwarder,
        None,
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
        release_sink,
        cli,
    }
}

fn http_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

async fn get_text(url: String) -> String {
    let req = Request::builder()
        .uri(url)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = http_client().request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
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

    tunnel.release_sink.notify_one();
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
