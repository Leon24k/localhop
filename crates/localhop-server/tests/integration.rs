use axum::{
    Router,
    extract::ws::{Message as AxumWsMsg, WebSocketUpgrade},
    http::{HeaderMap, Request, StatusCode},
    routing::{get, post},
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame as HyperFrame;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use localhop_protocol::{
    Frame, Hello, PROTOCOL_VERSION, ResponseHead, ResponseInline, Welcome, WsOpened,
    flow::{MAX_BODY_CHUNK, STREAM_WINDOW, SendWindow},
    format_basic_auth_header,
};
use localhop_server::{Config, build_router};
use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_tungstenite::{connect_async, tungstenite::Message as TungMsg};

async fn spawn_relay(config: Config) -> (SocketAddr, Arc<localhop_server::AppState>) {
    let (app, state) = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    (addr, state)
}

async fn spawn_upstream() -> SocketAddr {
    let app = Router::new()
        .route(
            "/echo",
            post(|headers: HeaderMap, body: Bytes| async move {
                let fwd_proto = headers
                    .get("x-forwarded-proto")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let fwd_host = headers
                    .get("x-forwarded-host")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let resp = format!("{fwd_proto}|{fwd_host}|len={}", body.len());
                (StatusCode::CREATED, resp)
            }),
        )
        .route(
            "/hello",
            get(|| async { (StatusCode::OK, "world-from-local") }),
        )
        .route(
            "/redirect",
            get(|| async {
                (
                    StatusCode::FOUND,
                    [(http::header::LOCATION, "/dashboard?tab=1")],
                )
            }),
        )
        .route(
            "/ws",
            get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut socket| async move {
                    while let Some(Ok(msg)) = socket.next().await {
                        match msg {
                            AxumWsMsg::Text(t) => {
                                let _ = socket
                                    .send(AxumWsMsg::Text(format!("echo:{t}").into()))
                                    .await;
                            }
                            AxumWsMsg::Binary(b) => {
                                let mut out = b.to_vec();
                                out.reverse();
                                let _ = socket.send(AxumWsMsg::Binary(out.into())).await;
                            }
                            AxumWsMsg::Close(_) => break,
                            _ => {}
                        }
                    }
                })
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

/// Minimal in-process tunnel agent that bridges `localhop-server` to `upstream`
/// so tests run deterministically with zero subprocess flakiness.
async fn connect_agent(
    relay_addr: SocketAddr,
    upstream_addr: SocketAddr,
    hello: Hello,
) -> Result<(String, tokio::task::JoinHandle<()>), String> {
    let ws_url = format!("ws://{relay_addr}/_localhop/ws");
    let (ws_stream, _) = connect_async(&ws_url).await.map_err(|e| e.to_string())?;
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    ws_tx
        .send(TungMsg::Binary(Frame::Hello(hello).encode().unwrap()))
        .await
        .map_err(|e| e.to_string())?;

    let public_url = match ws_rx.next().await {
        Some(Ok(TungMsg::Binary(raw))) => match Frame::decode(raw).unwrap() {
            Frame::Welcome(w) => w.public_url,
            Frame::Error(e) => return Err(e.message),
            other => return Err(format!("unexpected frame: {other:?}")),
        },
        other => return Err(format!("unexpected ws reply: {other:?}")),
    };

    let handle = tokio::spawn(async move {
        let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(256);
        let writer = tokio::spawn(async move {
            while let Some(b) = out_rx.recv().await {
                if ws_tx.send(TungMsg::Binary(b)).await.is_err() {
                    break;
                }
            }
        });

        let client: Client<HttpConnector, Full<Bytes>> =
            Client::builder(TokioExecutor::new()).build(HttpConnector::new());
        let pending_http: Arc<dashmap::DashMap<u64, (localhop_protocol::RequestHead, Vec<u8>)>> =
            Arc::new(dashmap::DashMap::new());
        let pending_ws: Arc<dashmap::DashMap<u64, mpsc::Sender<(bool, Bytes)>>> =
            Arc::new(dashmap::DashMap::new());

        while let Some(Ok(TungMsg::Binary(raw))) = ws_rx.next().await {
            match Frame::decode(raw).unwrap() {
                Frame::RequestInline(inline) => {
                    let req_id = inline.req_id;
                    let client = client.clone();
                    let out_tx = out_tx.clone();
                    tokio::spawn(async move {
                        let uri = format!("http://{upstream_addr}{}", inline.path_and_query);
                        let mut builder =
                            Request::builder().method(inline.method.as_str()).uri(uri);
                        for (k, v) in inline.headers {
                            if !k.eq_ignore_ascii_case("host") {
                                builder = builder.header(k, v);
                            }
                        }
                        let req = builder.body(Full::new(inline.body)).unwrap();
                        let resp = client.request(req).await.unwrap();
                        let status = resp.status().as_u16();
                        let resp_headers: Vec<(String, String)> = resp
                            .headers()
                            .iter()
                            .filter_map(|(k, v)| {
                                v.to_str()
                                    .ok()
                                    .map(|val| (k.as_str().to_string(), val.to_string()))
                            })
                            .collect();
                        let resp_bytes = resp.into_body().collect().await.unwrap().to_bytes();

                        out_tx
                            .send(
                                Frame::ResponseInline(ResponseInline {
                                    req_id,
                                    status,
                                    headers: resp_headers,
                                    local_latency_us: 80,
                                    body: resp_bytes,
                                })
                                .encode()
                                .unwrap(),
                            )
                            .await
                            .unwrap();
                    });
                }
                Frame::RequestHead(head) => {
                    let req_id = head.req_id;
                    let has_body = head.has_body;
                    pending_http.insert(req_id, (head, Vec::new()));
                    if !has_body && let Some((_, (head, body))) = pending_http.remove(&req_id) {
                        let client = client.clone();
                        let out_tx = out_tx.clone();
                        tokio::spawn(async move {
                            let uri = format!("http://{upstream_addr}{}", head.path_and_query);
                            let mut builder =
                                Request::builder().method(head.method.as_str()).uri(uri);
                            for (k, v) in head.headers {
                                if !k.eq_ignore_ascii_case("host") {
                                    builder = builder.header(k, v);
                                }
                            }
                            let req = builder.body(Full::new(Bytes::from(body))).unwrap();
                            let resp = client.request(req).await.unwrap();
                            let status = resp.status().as_u16();
                            let resp_headers: Vec<(String, String)> = resp
                                .headers()
                                .iter()
                                .filter_map(|(k, v)| {
                                    v.to_str()
                                        .ok()
                                        .map(|val| (k.as_str().to_string(), val.to_string()))
                                })
                                .collect();
                            let resp_bytes = resp.into_body().collect().await.unwrap().to_bytes();

                            out_tx
                                .send(
                                    Frame::ResponseHead(ResponseHead {
                                        req_id,
                                        status,
                                        headers: resp_headers,
                                        local_latency_us: 100,
                                    })
                                    .encode()
                                    .unwrap(),
                                )
                                .await
                                .unwrap();
                            out_tx
                                .send(
                                    Frame::ResponseBody {
                                        req_id,
                                        chunk: resp_bytes,
                                    }
                                    .encode()
                                    .unwrap(),
                                )
                                .await
                                .unwrap();
                            out_tx
                                .send(Frame::ResponseEnd { req_id }.encode().unwrap())
                                .await
                                .unwrap();
                        });
                    }
                }
                Frame::RequestBody { req_id, chunk } => {
                    if let Some(mut entry) = pending_http.get_mut(&req_id) {
                        entry.1.extend_from_slice(&chunk);
                    }
                }
                Frame::RequestEnd { req_id } => {
                    if let Some((_, (head, body))) = pending_http.remove(&req_id) {
                        let client = client.clone();
                        let out_tx = out_tx.clone();
                        tokio::spawn(async move {
                            let uri = format!("http://{upstream_addr}{}", head.path_and_query);
                            let mut builder =
                                Request::builder().method(head.method.as_str()).uri(uri);
                            for (k, v) in head.headers {
                                if !k.eq_ignore_ascii_case("host") {
                                    builder = builder.header(k, v);
                                }
                            }
                            let req = builder.body(Full::new(Bytes::from(body))).unwrap();
                            let resp = client.request(req).await.unwrap();
                            let status = resp.status().as_u16();
                            let resp_headers: Vec<(String, String)> = resp
                                .headers()
                                .iter()
                                .filter_map(|(k, v)| {
                                    v.to_str()
                                        .ok()
                                        .map(|val| (k.as_str().to_string(), val.to_string()))
                                })
                                .collect();
                            let resp_bytes = resp.into_body().collect().await.unwrap().to_bytes();

                            out_tx
                                .send(
                                    Frame::ResponseHead(ResponseHead {
                                        req_id,
                                        status,
                                        headers: resp_headers,
                                        local_latency_us: 100,
                                    })
                                    .encode()
                                    .unwrap(),
                                )
                                .await
                                .unwrap();
                            out_tx
                                .send(
                                    Frame::ResponseBody {
                                        req_id,
                                        chunk: resp_bytes,
                                    }
                                    .encode()
                                    .unwrap(),
                                )
                                .await
                                .unwrap();
                            out_tx
                                .send(Frame::ResponseEnd { req_id }.encode().unwrap())
                                .await
                                .unwrap();
                        });
                    }
                }
                Frame::Cancel { req_id } => {
                    pending_http.remove(&req_id);
                }
                Frame::WsOpen(open) => {
                    let req_id = open.req_id;
                    let (in_tx, mut in_rx) = mpsc::channel::<(bool, Bytes)>(64);
                    pending_ws.insert(req_id, in_tx);
                    let out_tx = out_tx.clone();
                    tokio::spawn(async move {
                        let uri = format!("ws://{upstream_addr}{}", open.path_and_query);
                        match connect_async(&uri).await {
                            Ok((local_ws, _)) => {
                                let _ = out_tx
                                    .send(
                                        Frame::WsOpened(WsOpened {
                                            req_id,
                                            accepted: true,
                                            error: None,
                                        })
                                        .encode()
                                        .unwrap(),
                                    )
                                    .await;
                                let (mut ltx, mut lrx) = local_ws.split();
                                let to_local = tokio::spawn(async move {
                                    while let Some((is_bin, p)) = in_rx.recv().await {
                                        let m = if is_bin {
                                            TungMsg::Binary(p)
                                        } else {
                                            TungMsg::Text(
                                                String::from_utf8(p.to_vec()).unwrap().into(),
                                            )
                                        };
                                        if ltx.send(m).await.is_err() {
                                            break;
                                        }
                                    }
                                });
                                while let Some(Ok(msg)) = lrx.next().await {
                                    match msg {
                                        TungMsg::Text(t) => {
                                            let _ = out_tx
                                                .send(
                                                    Frame::WsMessage {
                                                        req_id,
                                                        is_binary: false,
                                                        payload: Bytes::copy_from_slice(
                                                            t.as_bytes(),
                                                        ),
                                                    }
                                                    .encode()
                                                    .unwrap(),
                                                )
                                                .await;
                                        }
                                        TungMsg::Binary(b) => {
                                            let _ = out_tx
                                                .send(
                                                    Frame::WsMessage {
                                                        req_id,
                                                        is_binary: true,
                                                        payload: b,
                                                    }
                                                    .encode()
                                                    .unwrap(),
                                                )
                                                .await;
                                        }
                                        TungMsg::Close(_) => break,
                                        _ => {}
                                    }
                                }
                                let _ = out_tx
                                    .send(Frame::WsClose { req_id }.encode().unwrap())
                                    .await;
                                to_local.abort();
                            }
                            Err(e) => {
                                let _ = out_tx
                                    .send(
                                        Frame::WsOpened(WsOpened {
                                            req_id,
                                            accepted: false,
                                            error: Some(e.to_string()),
                                        })
                                        .encode()
                                        .unwrap(),
                                    )
                                    .await;
                            }
                        }
                    });
                }
                Frame::WsMessage {
                    req_id,
                    is_binary,
                    payload,
                } => {
                    if let Some(tx) = pending_ws.get(&req_id).map(|e| e.value().clone()) {
                        let _ = tx.send((is_binary, payload)).await;
                    }
                }
                Frame::WsClose { req_id } => {
                    pending_ws.remove(&req_id);
                }
                _ => {}
            }
        }
        writer.abort();
    });

    Ok((public_url, handle))
}

fn http_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

#[tokio::test]
async fn http_streaming_forwarded_headers_and_concurrency() {
    let upstream = spawn_upstream().await;
    let (relay, _state) = spawn_relay(Config::default()).await;

    let (public_url, agent) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("app1".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();
    assert!(public_url.ends_with("/t/app1"));

    let client = http_client();

    // 0. Small inline webhook POST (<= 16 KiB) -> single-frame RequestInline + ResponseInline
    let small_payload = Bytes::from_static(br#"{"event":"payment.succeeded"}"#);
    let req_small = Request::builder()
        .method("POST")
        .uri(format!("http://{relay}/t/app1/echo"))
        .header("content-length", small_payload.len().to_string())
        .body(Full::new(small_payload.clone()))
        .unwrap();
    let resp_small = client.request(req_small).await.unwrap();
    assert_eq!(resp_small.status(), StatusCode::CREATED);
    let body_small = String::from_utf8(
        resp_small
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        body_small.contains(&format!("len={}", small_payload.len())),
        "expected inline webhook body: {body_small}"
    );

    // 1. Large 256 KiB POST body + X-Forwarded-* verification
    let big_payload = Bytes::from(vec![b'x'; 256 * 1024]);
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{relay}/t/app1/echo"))
        .body(Full::new(big_payload))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert!(resp.headers().contains_key("x-localhop-local-us"));
    assert!(resp.headers().contains_key("x-localhop-total-us"));
    let body = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("http|"), "expected x-forwarded-proto: {body}");
    assert!(
        body.contains("len=262144"),
        "expected full 256KiB body: {body}"
    );

    // 2. 50 concurrent multiplexed requests over 1 tunnel
    let mut tasks = Vec::new();
    for _ in 0..50 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let req = Request::builder()
                .uri(format!("http://{relay}/t/app1/hello"))
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = client.request(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(bytes.as_ref(), b"world-from-local");
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    agent.abort();
}

#[tokio::test]
async fn auth_token_and_max_tunnels_and_duplicate_id() {
    let upstream = spawn_upstream().await;
    let cfg = Config {
        auth_token: Some("top-secret".into()),
        max_tunnels: 1,
        ..Config::default()
    };
    let (relay, state) = spawn_relay(cfg).await;

    // Missing/wrong token rejected
    let err = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("one".into()),
            token: Some("wrong".into()),
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("unauthorized"), "{err}");

    // Valid token accepted
    let (_url, agent1) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("one".into()),
            token: Some("top-secret".into()),
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(state.active_tunnels(), 1);

    // Second tunnel blocked by max_tunnels = 1
    let err2 = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("two".into()),
            token: Some("top-secret".into()),
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err2.contains("capacity"), "{err2}");

    agent1.abort();
}

#[tokio::test]
async fn basic_auth_edge_enforcement_and_subdomain_routing() {
    let upstream = spawn_upstream().await;
    let cfg = Config {
        base_domain: Some("hop.test".into()),
        ..Config::default()
    };
    let (relay, _state) = spawn_relay(cfg).await;

    let (public_url, agent) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("demo".into()),
            token: None,
            basic_auth: Some("dev:pass123".into()),
            protocol_version: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(public_url, "https://demo.hop.test");

    let client = http_client();

    // Without credentials -> 401 + WWW-Authenticate
    let unauth = Request::builder()
        .uri(format!("http://{relay}/hello"))
        .header("host", "demo.hop.test")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = client.request(unauth).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert!(resp.headers().contains_key("www-authenticate"));

    // With valid Basic Auth over subdomain -> 200
    let authed = Request::builder()
        .uri(format!("http://{relay}/hello"))
        .header("host", "demo.hop.test")
        .header("authorization", format_basic_auth_header("dev:pass123"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = client.request(authed).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"world-from-local");

    agent.abort();
}

#[tokio::test]
async fn websocket_passthrough_text_and_binary() {
    let upstream = spawn_upstream().await;
    let (relay, _state) = spawn_relay(Config::default()).await;

    let (_url, agent) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("wstest".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();

    let (mut pub_ws, _) = connect_async(format!("ws://{relay}/t/wstest/ws"))
        .await
        .expect("public websocket upgrade through tunnel failed");

    // Text frame echo
    pub_ws
        .send(TungMsg::Text("hello hmr".into()))
        .await
        .unwrap();
    match pub_ws.next().await.unwrap().unwrap() {
        TungMsg::Text(t) => assert_eq!(t.as_str(), "echo:hello hmr"),
        other => panic!("expected text echo, got {other:?}"),
    }

    // Binary frame reversed echo
    pub_ws
        .send(TungMsg::Binary(Bytes::from_static(&[1, 2, 3, 4])))
        .await
        .unwrap();
    match pub_ws.next().await.unwrap().unwrap() {
        TungMsg::Binary(b) => assert_eq!(b.as_ref(), &[4, 3, 2, 1]),
        other => panic!("expected binary echo, got {other:?}"),
    }

    let _ = pub_ws.close(None).await;
    agent.abort();
}

#[tokio::test]
async fn rejects_oversized_request_body() {
    let upstream = spawn_upstream().await;
    let cfg = Config {
        max_body_bytes: 1024,
        ..Config::default()
    };
    let (relay, _state) = spawn_relay(cfg).await;

    let (_url, agent) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("lim".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();

    let client = http_client();
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{relay}/t/lim/echo"))
        .body(Full::new(Bytes::from(vec![b'a'; 2048])))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    agent.abort();
}

#[tokio::test]
async fn rewrites_relative_location_in_path_mode_and_enforces_rate_limit() {
    let upstream = spawn_upstream().await;
    let cfg = Config {
        rate_limit_rps: 2, // burst = 4
        ..Config::default()
    };
    let (relay, _state) = spawn_relay(cfg).await;

    let (_url, agent) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("redir".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();

    let client = http_client();

    // 1. Verify relative Location header gets prefixed with /t/redir
    let req = Request::builder()
        .uri(format!("http://{relay}/t/redir/redirect"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FOUND);
    assert_eq!(
        resp.headers()
            .get(http::header::LOCATION)
            .and_then(|v| v.to_str().ok()),
        Some("/t/redir/dashboard?tab=1")
    );

    // 2. Burst past rate limit -> expect 429 Too Many Requests
    let mut saw_429 = false;
    for _ in 0..10 {
        let req = Request::builder()
            .uri(format!("http://{relay}/t/redir/hello"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = client.request(req).await.unwrap();
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(
                resp.headers()
                    .get(http::header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok()),
                Some("1")
            );
            saw_429 = true;
            break;
        }
    }
    assert!(
        saw_429,
        "expected 429 Too Many Requests when exceeding rate_limit_rps"
    );

    agent.abort();
}

#[tokio::test]
async fn emits_cancel_frame_when_public_client_drops_stream_early() {
    let (relay, _state) = spawn_relay(Config::default()).await;
    let ws_url = format!("ws://{relay}/_localhop/ws");
    let (ws_stream, _) = connect_async(&ws_url).await.unwrap();
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    ws_tx
        .send(TungMsg::Binary(
            Frame::Hello(Hello {
                requested_id: Some("canceltest".into()),
                token: None,
                basic_auth: None,
                protocol_version: None,
            })
            .encode()
            .unwrap(),
        ))
        .await
        .unwrap();

    // Read Welcome
    let _ = ws_rx.next().await.unwrap().unwrap();

    // Start a public HTTP request and drop the response body early
    let public_task = tokio::spawn(async move {
        let client = http_client();
        let req = Request::builder()
            .uri(format!("http://{relay}/t/canceltest/stream"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = client.request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        // Drop `resp` without consuming the unfinished body!
        drop(resp);
    });

    // Agent receives RequestHead, responds with ResponseHead + 1 chunk (no ResponseEnd)
    let mut got_req_id = None;
    let mut got_cancel = false;
    while let Some(Ok(TungMsg::Binary(raw))) = ws_rx.next().await {
        match Frame::decode(raw).unwrap() {
            Frame::RequestHead(head) => {
                got_req_id = Some(head.req_id);
                ws_tx
                    .send(TungMsg::Binary(
                        Frame::ResponseHead(ResponseHead {
                            req_id: head.req_id,
                            status: 200,
                            headers: vec![("content-type".into(), "text/event-stream".into())],
                            local_latency_us: 10,
                        })
                        .encode()
                        .unwrap(),
                    ))
                    .await
                    .unwrap();
                ws_tx
                    .send(TungMsg::Binary(
                        Frame::ResponseBody {
                            req_id: head.req_id,
                            chunk: Bytes::from_static(b"data: chunk1\n\n"),
                        }
                        .encode()
                        .unwrap(),
                    ))
                    .await
                    .unwrap();
            }
            Frame::Cancel { req_id } => {
                assert_eq!(Some(req_id), got_req_id);
                got_cancel = true;
                break;
            }
            _ => {}
        }
    }

    public_task.await.unwrap();
    assert!(
        got_cancel,
        "expected Frame::Cancel when client dropped stream early"
    );
}

#[tokio::test]
async fn streamed_over_limit_upload_returns_413_and_cancels_upstream() {
    let cfg = Config {
        max_body_bytes: 1024,
        ..Config::default()
    };
    let (relay, _state) = spawn_relay(cfg).await;

    let ws_url = format!("ws://{relay}/_localhop/ws");
    let (ws_stream, _) = connect_async(&ws_url).await.unwrap();
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    ws_tx
        .send(TungMsg::Binary(
            Frame::Hello(Hello {
                requested_id: Some("streamlim".into()),
                token: None,
                basic_auth: None,
                protocol_version: None,
            })
            .encode()
            .unwrap(),
        ))
        .await
        .unwrap();
    let _ = ws_rx.next().await.unwrap().unwrap(); // Welcome

    // Track whether the agent sees Cancel vs RequestEnd
    let agent_task = tokio::spawn(async move {
        let mut saw_head = false;
        let mut saw_cancel = false;
        let mut saw_end = false;
        while let Ok(Some(Ok(TungMsg::Binary(raw)))) =
            tokio::time::timeout(Duration::from_secs(3), ws_rx.next()).await
        {
            match Frame::decode(raw).unwrap() {
                Frame::RequestHead(_) => saw_head = true,
                Frame::RequestEnd { .. } => {
                    saw_end = true;
                    break;
                }
                Frame::Cancel { .. } => {
                    saw_cancel = true;
                    break;
                }
                _ => {}
            }
        }
        (saw_head, saw_cancel, saw_end)
    });

    // Send a chunked upload (no Content-Length) that exceeds 1024 bytes.
    type TestStreamBody = StreamBody<ReceiverStream<Result<HyperFrame<Bytes>, Infallible>>>;
    let (chunk_tx, chunk_rx) = mpsc::channel::<Result<HyperFrame<Bytes>, Infallible>>(4);
    let stream_body = StreamBody::new(ReceiverStream::new(chunk_rx));
    let stream_client: Client<HttpConnector, TestStreamBody> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());

    tokio::spawn(async move {
        for _ in 0..3 {
            if chunk_tx
                .send(Ok(HyperFrame::data(Bytes::from(vec![b'z'; 512]))))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{relay}/t/streamlim/upload"))
        .body(stream_body)
        .unwrap();
    let resp = stream_client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let (saw_head, saw_cancel, saw_end) = agent_task.await.unwrap();
    assert!(saw_head, "expected RequestHead to reach tunnel");
    assert!(
        saw_cancel,
        "expected Frame::Cancel when streamed upload exceeded max_body_bytes"
    );
    assert!(
        !saw_end,
        "must NOT send Frame::RequestEnd when streamed upload exceeded max_body_bytes"
    );
}

#[tokio::test]
async fn aborted_upstream_response_and_tunnel_disconnect_fail_public_body() {
    let (relay, _state) = spawn_relay(Config::default()).await;
    let client = http_client();

    // Case A: agent sends ResponseHead + partial chunk + Frame::Cancel (local app died mid-stream)
    {
        let ws_url = format!("ws://{relay}/_localhop/ws");
        let (ws_stream, _) = connect_async(&ws_url).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws_stream.split();

        ws_tx
            .send(TungMsg::Binary(
                Frame::Hello(Hello {
                    requested_id: Some("abortresp".into()),
                    token: None,
                    basic_auth: None,
                    protocol_version: None,
                })
                .encode()
                .unwrap(),
            ))
            .await
            .unwrap();
        let _ = ws_rx.next().await.unwrap().unwrap();

        let (abort_tx, abort_rx) = tokio::sync::oneshot::channel::<()>();
        let agent = tokio::spawn(async move {
            while let Some(Ok(TungMsg::Binary(raw))) = ws_rx.next().await {
                if let Frame::RequestHead(head) = Frame::decode(raw).unwrap() {
                    ws_tx
                        .send(TungMsg::Binary(
                            Frame::ResponseHead(ResponseHead {
                                req_id: head.req_id,
                                status: 200,
                                headers: vec![],
                                local_latency_us: 10,
                            })
                            .encode()
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    ws_tx
                        .send(TungMsg::Binary(
                            Frame::ResponseBody {
                                req_id: head.req_id,
                                chunk: Bytes::from_static(b"partial-data"),
                            }
                            .encode()
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    let _ = abort_rx.await;
                    ws_tx
                        .send(TungMsg::Binary(
                            Frame::Cancel {
                                req_id: head.req_id,
                            }
                            .encode()
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    // Keep tunnel open briefly so disconnect isn't what aborts the body
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    break;
                }
            }
        });

        let req = Request::builder()
            .uri(format!("http://{relay}/t/abortresp/file"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let mut resp = client.request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let first_frame = resp.body_mut().frame().await.unwrap().unwrap();
        assert_eq!(first_frame.into_data().unwrap().as_ref(), b"partial-data");
        let _ = abort_tx.send(());
        let rest_res = resp.into_body().collect().await;
        assert!(
            rest_res.is_err(),
            "expected aborted public response body on Frame::Cancel, got {rest_res:?}"
        );
        agent.await.unwrap();
    }

    // Case B: tunnel WebSocket drops mid-stream (teardown must fail in-flight downloads)
    {
        let ws_url = format!("ws://{relay}/_localhop/ws");
        let (ws_stream, _) = connect_async(&ws_url).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws_stream.split();

        ws_tx
            .send(TungMsg::Binary(
                Frame::Hello(Hello {
                    requested_id: Some("droptunnel".into()),
                    token: None,
                    basic_auth: None,
                    protocol_version: None,
                })
                .encode()
                .unwrap(),
            ))
            .await
            .unwrap();
        let _ = ws_rx.next().await.unwrap().unwrap();

        let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
        let agent = tokio::spawn(async move {
            while let Some(Ok(TungMsg::Binary(raw))) = ws_rx.next().await {
                if let Frame::RequestHead(head) = Frame::decode(raw).unwrap() {
                    ws_tx
                        .send(TungMsg::Binary(
                            Frame::ResponseHead(ResponseHead {
                                req_id: head.req_id,
                                status: 200,
                                headers: vec![],
                                local_latency_us: 10,
                            })
                            .encode()
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    ws_tx
                        .send(TungMsg::Binary(
                            Frame::ResponseBody {
                                req_id: head.req_id,
                                chunk: Bytes::from_static(b"before-disconnect"),
                            }
                            .encode()
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    let _ = drop_rx.await;
                    // Drop the WebSocket without sending ResponseEnd
                    drop(ws_tx);
                    drop(ws_rx);
                    break;
                }
            }
        });

        let req = Request::builder()
            .uri(format!("http://{relay}/t/droptunnel/file"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let mut resp = client.request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let first_frame = resp.body_mut().frame().await.unwrap().unwrap();
        assert_eq!(
            first_frame.into_data().unwrap().as_ref(),
            b"before-disconnect"
        );
        let _ = drop_tx.send(());
        let rest_res = resp.into_body().collect().await;
        assert!(
            rest_res.is_err(),
            "expected aborted public response body on tunnel disconnect, got {rest_res:?}"
        );
        agent.await.unwrap();
    }
}

#[tokio::test]
async fn xff_spoofing_blocked_without_trust_proxy_and_uses_last_with_trust_proxy() {
    let upstream = spawn_upstream().await;
    let client = http_client();

    // 1. trust_proxy = false (default): rotating spoofed X-Forwarded-For does NOT bypass rate limit
    {
        let cfg = Config {
            rate_limit_rps: 2, // burst = 4
            trust_proxy: false,
            ..Config::default()
        };
        let (relay, _state) = spawn_relay(cfg).await;
        let (_url, agent) = connect_agent(
            relay,
            upstream,
            Hello {
                requested_id: Some("notrust".into()),
                token: None,
                basic_auth: None,
                protocol_version: None,
            },
        )
        .await
        .unwrap();

        // First request checks that spoofed X-Forwarded-Proto/Host are ignored
        let echo_req = Request::builder()
            .method("POST")
            .uri(format!("http://{relay}/t/notrust/echo"))
            .header("x-forwarded-for", "10.0.0.1")
            .header("x-forwarded-proto", "https")
            .header("x-forwarded-host", "evil.example")
            .body(Full::new(Bytes::from_static(b"hi")))
            .unwrap();
        let echo_resp = client.request(echo_req).await.unwrap();
        assert_eq!(echo_resp.status(), StatusCode::CREATED);
        let echo_body = String::from_utf8(
            echo_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(
            echo_body.starts_with("http|") && !echo_body.contains("evil.example"),
            "spoofed x-forwarded-* must be ignored when trust_proxy=false: {echo_body}"
        );

        let mut saw_429 = false;
        for i in 2..12 {
            let req = Request::builder()
                .uri(format!("http://{relay}/t/notrust/hello"))
                .header("x-forwarded-for", format!("10.0.0.{i}"))
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = client.request(req).await.unwrap();
            if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                saw_429 = true;
                break;
            }
        }
        assert!(
            saw_429,
            "spoofed X-Forwarded-For must not bypass rate limit when trust_proxy=false"
        );
        agent.abort();
    }

    // 2. trust_proxy = true: uses the LAST X-Forwarded-For entry, not the first
    {
        let cfg = Config {
            rate_limit_rps: 2, // burst = 4
            trust_proxy: true,
            ..Config::default()
        };
        let (relay, _state) = spawn_relay(cfg).await;
        let (_url, agent) = connect_agent(
            relay,
            upstream,
            Hello {
                requested_id: Some("trust".into()),
                token: None,
                basic_auth: None,
                protocol_version: None,
            },
        )
        .await
        .unwrap();

        let mut saw_429 = false;
        for i in 1..12 {
            let req = Request::builder()
                .uri(format!("http://{relay}/t/trust/hello"))
                .header("x-forwarded-for", format!("198.51.100.{i}, 203.0.113.9"))
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = client.request(req).await.unwrap();
            if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                saw_429 = true;
                break;
            }
        }
        assert!(
            saw_429,
            "expected 429 when LAST X-Forwarded-For entry is constant"
        );

        // A different LAST entry still has fresh tokens
        let other_ip_req = Request::builder()
            .uri(format!("http://{relay}/t/trust/hello"))
            .header("x-forwarded-for", "198.51.100.1, 203.0.113.42")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = client.request(other_ip_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        agent.abort();
    }
}

#[tokio::test]
async fn per_ip_tunnel_cap_rejects_excess_and_frees_slot_on_disconnect() {
    let upstream = spawn_upstream().await;
    let cfg = Config {
        max_tunnels: 100,
        max_tunnels_per_ip: 2,
        ..Config::default()
    };
    let (relay, state) = spawn_relay(cfg).await;

    let (_u1, agent1) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("cap1".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();
    let (_u2, agent2) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("cap2".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(state.active_tunnels(), 2);

    // 3rd tunnel from same IP is rejected with a transient (non-fatal) error frame
    let err = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("cap3".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("per-ip"), "unexpected error message: {err}");
    assert!(!err.contains("unauthorized"));
    assert!(!err.contains("invalid tunnel id"));
    assert!(!err.contains("invalid basic_auth"));

    // Disconnect one tunnel and wait for relay teardown to free its slot
    agent1.abort();
    for _ in 0..50 {
        if state.active_tunnels() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state.active_tunnels(), 1);

    // Now a new tunnel from the same IP succeeds
    let (_u3, agent3) = connect_agent(
        relay,
        upstream,
        Hello {
            requested_id: Some("cap3".into()),
            token: None,
            basic_auth: None,
            protocol_version: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(state.active_tunnels(), 2);

    agent2.abort();
    agent3.abort();
}

#[tokio::test]
async fn tunnel_registration_respects_per_ip_rate_limiter() {
    let cfg = Config {
        rate_limit_rps: 1, // burst = 2
        ..Config::default()
    };
    let (relay, _state) = spawn_relay(cfg).await;
    let ws_url = format!("ws://{relay}/_localhop/ws");

    let mut saw_429 = false;
    for _ in 0..6 {
        match connect_async(&ws_url).await {
            Ok((mut ws, _)) => {
                let _ = ws.close(None).await;
            }
            Err(tokio_tungstenite::tungstenite::Error::Http(resp))
                if resp.status() == StatusCode::TOO_MANY_REQUESTS =>
            {
                saw_429 = true;
                break;
            }
            Err(e) => panic!("unexpected ws connect error: {e}"),
        }
    }
    assert!(
        saw_429,
        "expected HTTP 429 when exceeding rate_limit_rps on /_localhop/ws"
    );
}

type AgentSink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    TungMsg,
>;
type AgentSource = futures_util::stream::SplitStream<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
>;

/// Opens a tunnel as a hand-driven agent, so a test controls every frame it sends.
async fn connect_raw_agent(
    relay: SocketAddr,
    id: &str,
    protocol_version: Option<u32>,
) -> (AgentSink, AgentSource, Welcome) {
    let (ws_stream, _) = connect_async(format!("ws://{relay}/_localhop/ws"))
        .await
        .unwrap();
    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    ws_tx
        .send(TungMsg::Binary(
            Frame::Hello(Hello {
                requested_id: Some(id.into()),
                token: None,
                basic_auth: None,
                protocol_version,
            })
            .encode()
            .unwrap(),
        ))
        .await
        .unwrap();
    let welcome = match ws_rx.next().await {
        Some(Ok(TungMsg::Binary(raw))) => match Frame::decode(raw).unwrap() {
            Frame::Welcome(w) => w,
            other => panic!("expected Welcome, got {other:?}"),
        },
        other => panic!("expected Welcome, got {other:?}"),
    };
    (ws_tx, ws_rx, welcome)
}

async fn send_frame(ws_tx: &mut AgentSink, frame: Frame) {
    ws_tx
        .send(TungMsg::Binary(frame.encode().unwrap()))
        .await
        .unwrap();
}

async fn next_frame(ws_rx: &mut AgentSource) -> Frame {
    loop {
        match ws_rx.next().await {
            Some(Ok(TungMsg::Binary(raw))) => return Frame::decode(raw).unwrap(),
            Some(Ok(_)) => continue,
            other => panic!("tunnel closed while waiting for a frame: {other:?}"),
        }
    }
}

#[tokio::test]
async fn welcome_reports_the_negotiated_protocol_version() {
    let (relay, _state) = spawn_relay(Config::default()).await;

    let (_tx, _rx, legacy) = connect_raw_agent(relay, "legacy-client", None).await;
    assert_eq!(legacy.protocol_version, Some(1));

    let (_tx, _rx, current) =
        connect_raw_agent(relay, "current-client", Some(PROTOCOL_VERSION)).await;
    assert_eq!(current.protocol_version, Some(PROTOCOL_VERSION));

    // A client from the future is answered with the newest revision the relay knows.
    let (_tx, _rx, future) = connect_raw_agent(relay, "future-client", Some(999)).await;
    assert_eq!(future.protocol_version, Some(PROTOCOL_VERSION));
}

#[tokio::test]
async fn download_credit_is_returned_as_the_public_client_reads() {
    const TOTAL: usize = 6 * 1024 * 1024;
    const CHUNK: usize = 64 * 1024;

    let (relay, _state) = spawn_relay(Config::default()).await;
    let (mut ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "flow-download", Some(PROTOCOL_VERSION)).await;

    let public = tokio::spawn(async move {
        let req = Request::builder()
            .uri(format!("http://{relay}/t/flow-download/big"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = http_client().request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        resp.into_body().collect().await.unwrap().to_bytes()
    });

    let req_id = match next_frame(&mut ws_rx).await {
        Frame::RequestHead(head) => head.req_id,
        other => panic!("expected RequestHead, got {other:?}"),
    };
    send_frame(
        &mut ws_tx,
        Frame::ResponseHead(ResponseHead {
            req_id,
            status: 200,
            headers: vec![],
            local_latency_us: 1,
        }),
    )
    .await;

    // A well-behaved client: it sends only what the window allows. Six windows of
    // data can only get through if the relay keeps returning credit.
    let window = SendWindow::new();
    let credit_window = window.clone();
    let credits = tokio::spawn(async move {
        loop {
            if let Frame::WindowUpdate { req_id: id, credit } = next_frame(&mut ws_rx).await {
                assert_eq!(id, req_id);
                credit_window.grant(credit);
            }
        }
    });

    let sender = async {
        let mut sent = 0usize;
        while sent < TOTAL {
            window.reserve(CHUNK).await.unwrap();
            let chunk = Bytes::from(vec![(sent / CHUNK) as u8; CHUNK]);
            send_frame(&mut ws_tx, Frame::ResponseBody { req_id, chunk }).await;
            sent += CHUNK;
        }
        send_frame(&mut ws_tx, Frame::ResponseEnd { req_id }).await;
    };
    tokio::time::timeout(Duration::from_secs(20), sender)
        .await
        .expect("relay stopped returning credit: the download stalled");

    let body = tokio::time::timeout(Duration::from_secs(20), public)
        .await
        .expect("public client did not receive the whole body")
        .unwrap();
    assert_eq!(body.len(), TOTAL);
    for (i, chunk) in body.chunks(CHUNK).enumerate() {
        assert!(
            chunk.iter().all(|b| *b == i as u8),
            "chunk {i} arrived corrupted or out of order"
        );
    }
    credits.abort();
}

#[tokio::test]
async fn client_that_ignores_the_window_loses_only_that_stream() {
    const CHUNK: usize = 64 * 1024;
    const FLOOD: usize = 64 * 1024 * 1024;

    let (relay, _state) = spawn_relay(Config::default()).await;
    let (mut ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "flow-flood", Some(PROTOCOL_VERSION)).await;

    // The public client takes the response head and then reads nothing.
    let req = Request::builder()
        .uri(format!("http://{relay}/t/flow-flood/big"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let stalled_client = http_client();
    let stalled = tokio::spawn(async move { stalled_client.request(req).await.unwrap() });

    let req_id = match next_frame(&mut ws_rx).await {
        Frame::RequestHead(head) => head.req_id,
        other => panic!("expected RequestHead, got {other:?}"),
    };
    send_frame(
        &mut ws_tx,
        Frame::ResponseHead(ResponseHead {
            req_id,
            status: 200,
            headers: vec![],
            local_latency_us: 1,
        }),
    )
    .await;
    let stalled_resp = stalled.await.unwrap();
    assert_eq!(stalled_resp.status(), StatusCode::OK);

    // Flood far past the window without waiting for any credit.
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        loop {
            if let Frame::Cancel { req_id: id } = next_frame(&mut ws_rx).await {
                let _ = cancel_tx.send(id);
                return ws_rx;
            }
        }
    });
    let chunk = Bytes::from(vec![7u8; CHUNK]);
    for _ in 0..FLOOD / CHUNK {
        send_frame(
            &mut ws_tx,
            Frame::ResponseBody {
                req_id,
                chunk: chunk.clone(),
            },
        )
        .await;
    }
    let cancelled = tokio::time::timeout(Duration::from_secs(20), cancel_rx)
        .await
        .expect("relay kept buffering a stream that ignored its window")
        .unwrap();
    assert_eq!(cancelled, req_id);
    let mut ws_rx = reader.await.unwrap();

    // The stalled download ends in an error, never as a short but "complete" body.
    let body = tokio::time::timeout(Duration::from_secs(20), stalled_resp.into_body().collect())
        .await
        .expect("aborted download never finished");
    assert!(body.is_err(), "a flooded stream must fail, not end cleanly");

    // The tunnel itself is still healthy.
    let healthy = tokio::spawn(async move {
        let req = Request::builder()
            .uri(format!("http://{relay}/t/flow-flood/ping"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = http_client().request(req).await.unwrap();
        (
            resp.status(),
            resp.into_body().collect().await.unwrap().to_bytes(),
        )
    });
    let next_id = loop {
        if let Frame::RequestHead(head) = next_frame(&mut ws_rx).await {
            break head.req_id;
        }
    };
    send_frame(
        &mut ws_tx,
        Frame::ResponseInline(ResponseInline {
            req_id: next_id,
            status: 200,
            headers: vec![],
            local_latency_us: 1,
            body: Bytes::from_static(b"pong"),
        }),
    )
    .await;
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), healthy)
        .await
        .expect("tunnel stopped serving requests after one stream was cancelled")
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"pong");
}

#[tokio::test]
async fn upload_waits_for_stream_credit_from_the_client() {
    const TOTAL: usize = 3 * 1024 * 1024;
    let window = STREAM_WINDOW as usize;

    let (relay, _state) = spawn_relay(Config::default()).await;
    let (mut ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "flow-upload", Some(PROTOCOL_VERSION)).await;

    let public = tokio::spawn(async move {
        let req = Request::builder()
            .method("POST")
            .uri(format!("http://{relay}/t/flow-upload/upload"))
            .body(Full::new(Bytes::from(vec![9u8; TOTAL])))
            .unwrap();
        http_client().request(req).await.unwrap().status()
    });

    let req_id = match next_frame(&mut ws_rx).await {
        Frame::RequestHead(head) => {
            assert!(head.has_body);
            head.req_id
        }
        other => panic!("expected RequestHead, got {other:?}"),
    };

    // No credit returned yet. The relay uses up the window (it stops when the next
    // frame no longer fits) and must then send nothing more.
    let mut received = 0usize;
    let mut idle = Duration::from_secs(10);
    while let Ok(frame) = tokio::time::timeout(idle, next_frame(&mut ws_rx)).await {
        match frame {
            Frame::RequestBody { req_id: id, chunk } => {
                assert_eq!(id, req_id);
                received += chunk.len();
            }
            other => panic!("unexpected frame before any credit: {other:?}"),
        }
        if received > window - MAX_BODY_CHUNK {
            idle = Duration::from_millis(300);
        }
    }
    assert!(
        received > window - MAX_BODY_CHUNK,
        "only {received} bytes arrived, the window was never used up"
    );
    assert!(
        received <= window,
        "relay sent {received} bytes without credit, window is {window}"
    );
    assert!(
        TOTAL - received >= window,
        "test needs the upload to be held back"
    );

    // Return credit as a consumer would, and the rest arrives.
    send_frame(
        &mut ws_tx,
        Frame::WindowUpdate {
            req_id,
            credit: received as u32,
        },
    )
    .await;
    let finished = async {
        loop {
            match next_frame(&mut ws_rx).await {
                Frame::RequestBody { chunk, .. } => {
                    received += chunk.len();
                    send_frame(
                        &mut ws_tx,
                        Frame::WindowUpdate {
                            req_id,
                            credit: chunk.len() as u32,
                        },
                    )
                    .await;
                }
                Frame::RequestEnd { req_id: id } => {
                    assert_eq!(id, req_id);
                    break;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), finished)
        .await
        .expect("upload did not resume after credit was returned");
    assert_eq!(received, TOTAL);

    send_frame(
        &mut ws_tx,
        Frame::ResponseInline(ResponseInline {
            req_id,
            status: 201,
            headers: vec![],
            local_latency_us: 1,
            body: Bytes::new(),
        }),
    )
    .await;
    assert_eq!(public.await.unwrap(), StatusCode::CREATED);
}

/// Answers the `WsOpen` for the next proxied WebSocket and returns its stream id.
async fn accept_next_websocket(ws_tx: &mut AgentSink, ws_rx: &mut AgentSource) -> u64 {
    let req_id = loop {
        if let Frame::WsOpen(open) = next_frame(ws_rx).await {
            break open.req_id;
        }
    };
    send_frame(
        ws_tx,
        Frame::WsOpened(WsOpened {
            req_id,
            accepted: true,
            error: None,
        }),
    )
    .await;
    req_id
}

#[tokio::test]
async fn websocket_messages_wait_for_credit_in_both_directions() {
    const MSG: usize = 64 * 1024;
    const DOWN_MSGS: usize = 96; // 6 MiB towards the public client
    const UP_MSGS: usize = 48; // 3 MiB towards the tunnel client
    let window = STREAM_WINDOW as usize;

    let (relay, _state) = spawn_relay(Config::default()).await;
    let (mut ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "flow-ws", Some(PROTOCOL_VERSION)).await;

    let public =
        tokio::spawn(async move { connect_async(format!("ws://{relay}/t/flow-ws/ws")).await });
    let req_id = accept_next_websocket(&mut ws_tx, &mut ws_rx).await;
    let (public_ws, _) = public.await.unwrap().unwrap();
    let (mut public_tx, mut public_rx) = public_ws.split();

    // Towards the public client: six windows of messages only get through if the
    // relay returns credit while the public client reads.
    let reader = tokio::spawn(async move {
        let mut seen = 0usize;
        while seen < DOWN_MSGS {
            match public_rx.next().await {
                Some(Ok(TungMsg::Binary(data))) => {
                    assert_eq!(data.len(), MSG);
                    assert!(
                        data.iter().all(|b| *b == seen as u8),
                        "message {seen} arrived corrupted or out of order"
                    );
                    seen += 1;
                }
                Some(Ok(_)) => {}
                other => panic!("public websocket ended early: {other:?}"),
            }
        }
        public_rx
    });
    let send_window = SendWindow::new();
    let download = async {
        let mut sent = 0usize;
        while sent < DOWN_MSGS {
            tokio::select! {
                reserved = send_window.reserve(MSG) => {
                    reserved.unwrap();
                    send_frame(
                        &mut ws_tx,
                        Frame::WsMessage {
                            req_id,
                            is_binary: true,
                            payload: Bytes::from(vec![sent as u8; MSG]),
                        },
                    )
                    .await;
                    sent += 1;
                }
                frame = next_frame(&mut ws_rx) => {
                    if let Frame::WindowUpdate { req_id: id, credit } = frame {
                        assert_eq!(id, req_id);
                        send_window.grant(credit);
                    }
                }
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), download)
        .await
        .expect("relay stopped returning websocket credit");
    let _public_rx = tokio::time::timeout(Duration::from_secs(20), reader)
        .await
        .expect("public client did not receive every message")
        .unwrap();

    // Towards the tunnel client: with no credit returned the relay stops at one window.
    let uploader = tokio::spawn(async move {
        for i in 0..UP_MSGS {
            public_tx
                .send(TungMsg::Binary(Bytes::from(vec![i as u8; MSG])))
                .await
                .unwrap();
        }
        public_tx
    });
    let mut received = 0usize;
    let mut idle = Duration::from_secs(10);
    while let Ok(frame) = tokio::time::timeout(idle, next_frame(&mut ws_rx)).await {
        match frame {
            Frame::WsMessage {
                req_id: id,
                payload,
                ..
            } => {
                assert_eq!(id, req_id);
                received += payload.len();
            }
            Frame::WindowUpdate { .. } => {}
            other => panic!("unexpected frame before any credit: {other:?}"),
        }
        if received > window - MSG {
            idle = Duration::from_millis(300);
        }
    }
    assert!(
        received > window - MSG,
        "only {received} bytes arrived, the window was never used up"
    );
    assert!(
        received <= window,
        "relay sent {received} bytes without credit, window is {window}"
    );

    send_frame(
        &mut ws_tx,
        Frame::WindowUpdate {
            req_id,
            credit: received as u32,
        },
    )
    .await;
    let rest = async {
        while received < UP_MSGS * MSG {
            if let Frame::WsMessage { payload, .. } = next_frame(&mut ws_rx).await {
                received += payload.len();
                send_frame(
                    &mut ws_tx,
                    Frame::WindowUpdate {
                        req_id,
                        credit: payload.len() as u32,
                    },
                )
                .await;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), rest)
        .await
        .expect("websocket upload did not resume after credit was returned");
    assert_eq!(received, UP_MSGS * MSG);
    let _public_tx = uploader.await.unwrap();
}

#[tokio::test]
async fn websocket_flood_closes_only_that_socket() {
    const MSG: usize = 64 * 1024;
    const FLOOD: usize = 64 * 1024 * 1024;

    let (relay, _state) = spawn_relay(Config::default()).await;
    let (mut ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "flow-ws-flood", Some(PROTOCOL_VERSION)).await;

    // The public client opens a WebSocket and then reads nothing.
    let public =
        tokio::spawn(
            async move { connect_async(format!("ws://{relay}/t/flow-ws-flood/ws")).await },
        );
    let req_id = accept_next_websocket(&mut ws_tx, &mut ws_rx).await;
    let _stalled_socket = public.await.unwrap().unwrap();

    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        loop {
            if let Frame::WsClose { req_id: id } = next_frame(&mut ws_rx).await {
                let _ = closed_tx.send(id);
                return ws_rx;
            }
        }
    });
    let payload = Bytes::from(vec![7u8; MSG]);
    for _ in 0..FLOOD / MSG {
        send_frame(
            &mut ws_tx,
            Frame::WsMessage {
                req_id,
                is_binary: true,
                payload: payload.clone(),
            },
        )
        .await;
    }
    let closed = tokio::time::timeout(Duration::from_secs(20), closed_rx)
        .await
        .expect("relay kept buffering a websocket that ignored its window")
        .unwrap();
    assert_eq!(closed, req_id);
    let mut ws_rx = reader.await.unwrap();

    // The tunnel itself is still healthy.
    let healthy = tokio::spawn(async move {
        let req = Request::builder()
            .uri(format!("http://{relay}/t/flow-ws-flood/ping"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        http_client().request(req).await.unwrap().status()
    });
    let next_id = loop {
        if let Frame::RequestHead(head) = next_frame(&mut ws_rx).await {
            break head.req_id;
        }
    };
    send_frame(
        &mut ws_tx,
        Frame::ResponseInline(ResponseInline {
            req_id: next_id,
            status: 200,
            headers: vec![],
            local_latency_us: 1,
            body: Bytes::from_static(b"pong"),
        }),
    )
    .await;
    let status = tokio::time::timeout(Duration::from_secs(10), healthy)
        .await
        .expect("tunnel stopped serving requests after one websocket was closed")
        .unwrap();
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_that_races_with_tunnel_teardown_fails_fast() {
    // The agent never answers, so a request that slips into a session that is being
    // torn down would wait for the full upstream timeout (60 s by default).
    let (relay, _state) = spawn_relay(Config::default()).await;

    for round in 0..150 {
        let id = format!("teardown-{round}");
        let (ws_tx, ws_rx, _) = connect_raw_agent(relay, &id, Some(PROTOCOL_VERSION)).await;

        let requests: Vec<_> = (0..4)
            .map(|_| {
                let url = format!("http://{relay}/t/{id}/anything");
                tokio::spawn(async move {
                    let req = Request::builder()
                        .uri(url)
                        .body(Full::new(Bytes::new()))
                        .unwrap();
                    http_client().request(req).await.unwrap().status()
                })
            })
            .collect();
        // Let the requests start, each round at a slightly different moment.
        for _ in 0..round % 5 {
            tokio::task::yield_now().await;
        }
        drop(ws_tx);
        drop(ws_rx);

        for request in requests {
            let status = tokio::time::timeout(Duration::from_secs(5), request)
                .await
                .unwrap_or_else(|_| {
                    panic!("round {round}: request hung in a tunnel that was already gone")
                })
                .unwrap();
            assert_eq!(status, StatusCode::BAD_GATEWAY);
        }
    }
}

/// Sends the head of a public request over a plain socket, so a test can drop the
/// connection at any moment.
async fn open_public_request(relay: SocketAddr, request_head: String) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;
    let mut socket = tokio::net::TcpStream::connect(relay).await.unwrap();
    socket.write_all(request_head.as_bytes()).await.unwrap();
    socket
}

#[tokio::test]
async fn public_client_that_leaves_before_the_response_cancels_the_request() {
    let (relay, _state) = spawn_relay(Config::default()).await;
    let (mut ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "gone-early", Some(PROTOCOL_VERSION)).await;

    let public = open_public_request(
        relay,
        format!("GET /t/gone-early/slow HTTP/1.1\r\nHost: {relay}\r\n\r\n"),
    )
    .await;
    let req_id = loop {
        if let Frame::RequestHead(head) = next_frame(&mut ws_rx).await {
            break head.req_id;
        }
    };

    // The public client gives up while the local app is still working.
    drop(public);
    let cancelled = async {
        loop {
            if let Frame::Cancel { req_id: id } = next_frame(&mut ws_rx).await {
                return id;
            }
        }
    };
    let cancelled = tokio::time::timeout(Duration::from_secs(5), cancelled)
        .await
        .expect("the client was never told that nobody waits for this response");
    assert_eq!(cancelled, req_id);

    // A response that was already on its way is dropped without harm, and the
    // tunnel keeps serving other requests.
    send_frame(
        &mut ws_tx,
        Frame::ResponseHead(ResponseHead {
            req_id,
            status: 200,
            headers: vec![],
            local_latency_us: 1,
        }),
    )
    .await;
    send_frame(
        &mut ws_tx,
        Frame::ResponseBody {
            req_id,
            chunk: Bytes::from_static(b"too late"),
        },
    )
    .await;

    let healthy = tokio::spawn(async move {
        let req = Request::builder()
            .uri(format!("http://{relay}/t/gone-early/ping"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        http_client().request(req).await.unwrap().status()
    });
    let next_id = loop {
        if let Frame::RequestHead(head) = next_frame(&mut ws_rx).await {
            break head.req_id;
        }
    };
    send_frame(
        &mut ws_tx,
        Frame::ResponseInline(ResponseInline {
            req_id: next_id,
            status: 200,
            headers: vec![],
            local_latency_us: 1,
            body: Bytes::from_static(b"pong"),
        }),
    )
    .await;
    let status = tokio::time::timeout(Duration::from_secs(10), healthy)
        .await
        .expect("tunnel stopped serving requests after a client left early")
        .unwrap();
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn public_client_that_leaves_during_a_websocket_upgrade_closes_the_stream() {
    let (relay, _state) = spawn_relay(Config::default()).await;
    let (_ws_tx, mut ws_rx, _) =
        connect_raw_agent(relay, "ws-gone-early", Some(PROTOCOL_VERSION)).await;

    let public = open_public_request(
        relay,
        format!(
            "GET /t/ws-gone-early/ws HTTP/1.1\r\nHost: {relay}\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
        ),
    )
    .await;
    let req_id = loop {
        if let Frame::WsOpen(open) = next_frame(&mut ws_rx).await {
            break open.req_id;
        }
    };

    // The public client gives up before the local app has accepted the WebSocket.
    drop(public);
    let closed = async {
        loop {
            if let Frame::WsClose { req_id: id } = next_frame(&mut ws_rx).await {
                return id;
            }
        }
    };
    let closed = tokio::time::timeout(Duration::from_secs(5), closed)
        .await
        .expect("the client was never told that the websocket has no public side");
    assert_eq!(closed, req_id);
}
