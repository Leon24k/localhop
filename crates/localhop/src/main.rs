mod chaos;
mod config;
#[cfg(test)]
mod e2e_tests;
mod forwarder;
mod inspector;

use bytes::Bytes;
use clap::Parser;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use localhop_protocol::{
    FLOW_CONTROL_VERSION, Frame, Hello, PROTOCOL_VERSION,
    flow::{Push, StreamSender, stream_channel},
    negotiate_version,
};
use std::{
    io,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const RELAY_READ_TIMEOUT: Duration = Duration::from_secs(20);
use tokio::{sync::mpsc, task::AbortHandle};
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};

use crate::{
    chaos::{ChaosConfig, ChaosController},
    config::{TunnelSpec, load_config, parse_header_arg},
    forwarder::{LocalForwarder, TunnelFlow},
    inspector::{InspectorHub, start_inspector_server},
};

#[derive(Parser, Debug)]
#[command(
    name = "localhop",
    version,
    about = "Seamless, ultra-low-latency Rust localhost tunnel with live HTTP/webhook inspector & replay"
)]
struct Cli {
    /// Local port to expose (e.g. `localhop 3000`). Omit when using `--config`.
    port: Option<u16>,

    /// Path to a multi-tunnel TOML configuration file (e.g. `--config localhop.toml`)
    #[arg(short = 'c', long)]
    config: Option<PathBuf>,

    /// Local host to forward requests to
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// Public localhop relay server URL (http/https/ws/wss)
    #[arg(long, env = "LOCALHOP_SERVER", default_value = "ws://127.0.0.1:8080")]
    server: String,

    /// Optional custom tunnel ID / subdomain (e.g. `-s myapp`)
    #[arg(short = 's', long = "id", alias = "subdomain")]
    tunnel_id: Option<String>,

    /// Optional relay authentication token
    #[arg(long, env = "LOCALHOP_AUTH_TOKEN")]
    token: Option<String>,

    /// Protect the public tunnel URL with HTTP Basic Auth (`user:pass`)
    #[arg(long, env = "LOCALHOP_BASIC_AUTH")]
    basic_auth: Option<String>,

    /// Inject custom HTTP headers into forwarded requests (repeatable: `-H "X-Env: preview"`)
    #[arg(short = 'H', long = "header")]
    headers: Vec<String>,

    /// Preserve incoming Host header instead of rewriting to `<host>:<port>`
    #[arg(long, default_value_t = false)]
    preserve_host: bool,

    /// Suppress per-request terminal access logs
    #[arg(short, long, default_value_t = false)]
    quiet: bool,

    /// Port for the built-in live HTTP & webhook inspector UI
    #[arg(long, default_value_t = 4040)]
    inspector_port: u16,

    /// Disable the local web inspector UI (zero-overhead headless mode)
    #[arg(long, default_value_t = false)]
    no_inspector: bool,

    /// Chaos testing: add artificial delay in milliseconds to forwarded requests
    #[arg(long, default_value_t = 0)]
    chaos_delay_ms: u64,

    /// Chaos testing: add random extra jitter (0..=ms) on top of chaos delay
    #[arg(long, default_value_t = 0)]
    chaos_jitter_ms: u64,

    /// Chaos testing: percentage (0..=100) of requests to fail with synthetic fault status
    #[arg(long, default_value_t = 0.0)]
    chaos_fail_rate: f64,

    /// Chaos testing: HTTP status code returned for synthetic faults (default 503)
    #[arg(long, default_value_t = 503)]
    chaos_fail_status: u16,

    /// Chaos testing: only apply chaos to paths starting with this prefix (e.g. `/api`)
    #[arg(long, default_value = "")]
    chaos_path: String,
}

enum SessionEnd {
    Disconnected { was_connected: bool },
    Fatal(String),
    Transient { err: String, was_connected: bool },
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "localhop=warn".into()),
        )
        .init();

    let cli = Cli::parse();

    let (server_raw, token, inspector_port, no_inspector, quiet, tunnels) = if let Some(
        ref cfg_path,
    ) = cli.config
    {
        let cfg = match load_config(cfg_path) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("\x1b[31merror:\x1b[0m {e}");
                std::process::exit(2);
            }
        };
        (
            cfg.server.unwrap_or(cli.server.clone()),
            cfg.token.or(cli.token.clone()),
            cfg.inspector_port.unwrap_or(cli.inspector_port),
            cfg.no_inspector || cli.no_inspector,
            cfg.quiet || cli.quiet,
            cfg.tunnels,
        )
    } else {
        let Some(port) = cli.port else {
            eprintln!(
                "\x1b[31merror:\x1b[0m provide a local port (e.g. `localhop 3000`) or `--config localhop.toml`"
            );
            std::process::exit(2);
        };
        let spec = TunnelSpec {
            port,
            host: cli.host.clone(),
            id: cli.tunnel_id.clone(),
            basic_auth: cli.basic_auth.clone(),
            preserve_host: cli.preserve_host,
            headers: cli.headers.clone(),
        };
        (
            cli.server.clone(),
            cli.token.clone(),
            cli.inspector_port,
            cli.no_inspector,
            cli.quiet,
            vec![spec],
        )
    };

    let chaos_enabled =
        cli.chaos_delay_ms > 0 || cli.chaos_jitter_ms > 0 || cli.chaos_fail_rate > 0.0;
    let chaos = ChaosController::new(ChaosConfig {
        enabled: chaos_enabled,
        delay_ms: cli.chaos_delay_ms,
        jitter_ms: cli.chaos_jitter_ms,
        fail_rate_pct: cli.chaos_fail_rate,
        fail_status: cli.chaos_fail_status,
        path_prefix: cli.chaos_path.clone(),
    });

    let mut prepared = Vec::with_capacity(tunnels.len());
    for spec in tunnels {
        if let Some(ref creds) = spec.basic_auth
            && !creds.contains(':')
        {
            eprintln!("\x1b[31merror:\x1b[0m basic_auth must be in `user:pass` format");
            std::process::exit(2);
        }
        let mut parsed_headers = Vec::with_capacity(spec.headers.len());
        for raw in &spec.headers {
            match parse_header_arg(raw) {
                Ok(pair) => parsed_headers.push(pair),
                Err(e) => {
                    eprintln!("\x1b[31merror:\x1b[0m {e}");
                    std::process::exit(2);
                }
            }
        }
        let forwarder = LocalForwarder::new(
            spec.host.clone(),
            spec.port,
            spec.preserve_host,
            quiet,
            parsed_headers,
            chaos.clone(),
        );
        prepared.push((spec, forwarder));
    }

    let ws_url = normalize_ws_url(&server_raw);
    let target_summary = if prepared.len() == 1 {
        prepared[0].1.target_display()
    } else {
        format!("{} local targets", prepared.len())
    };

    let (hub, inspector_url) = if no_inspector {
        (None, None)
    } else {
        let hub = InspectorHub::new(target_summary, ws_url.clone());
        let all_forwarders: Vec<Arc<LocalForwarder>> =
            prepared.iter().map(|(_, f)| f.clone()).collect();
        match start_inspector_server(inspector_port, hub.clone(), all_forwarders, chaos.clone())
            .await
        {
            Ok(addr) => (Some(hub), Some(format!("http://{addr}"))),
            Err(e) => {
                eprintln!(
                    "\x1b[33mwarn:\x1b[0m could not bind inspector on port {inspector_port}: {e}"
                );
                (None, None)
            }
        }
    };

    println!();
    println!("  \x1b[1;36mlocalhop\x1b[0m v{}", env!("CARGO_PKG_VERSION"));
    println!("  \x1b[90m────────────────────────────────────────────────────────\x1b[0m");
    for (spec, fwd) in &prepared {
        let auth_note = if spec.basic_auth.is_some() {
            " \x1b[33m[basic-auth]\x1b[0m"
        } else {
            ""
        };
        println!("  Forwarding   ->  {}{auth_note}", fwd.target_display());
    }
    if let Some(url) = &inspector_url {
        println!("  Inspector    ->  \x1b[36m{url}\x1b[0m");
    }
    if chaos.is_active() {
        println!(
            "  Chaos        ->  \x1b[33mACTIVE\x1b[0m (delay {}ms, jitter {}ms, fail {}% -> {})",
            cli.chaos_delay_ms, cli.chaos_jitter_ms, cli.chaos_fail_rate, cli.chaos_fail_status
        );
    }
    println!("  Relay        ->  {ws_url}");
    println!();

    let mut handles = Vec::with_capacity(prepared.len());
    for (spec, forwarder) in prepared {
        let ws_url = ws_url.clone();
        let token = token.clone();
        let hub = hub.clone();
        handles.push(tokio::spawn(async move {
            run_reconnect_loop(ws_url, spec.id, token, spec.basic_auth, forwarder, hub).await;
        }));
    }

    let _ = tokio::signal::ctrl_c().await;
    println!("\n  \x1b[90mShutting down localhop…\x1b[0m");
    for h in handles {
        h.abort();
    }
}

async fn run_reconnect_loop(
    ws_url: String,
    tunnel_id: Option<String>,
    token: Option<String>,
    basic_auth: Option<String>,
    forwarder: Arc<LocalForwarder>,
    hub: Option<Arc<InspectorHub>>,
) {
    let base_backoff = Duration::from_millis(400);
    let mut backoff = base_backoff;
    let mut hint_shown = false;

    loop {
        let outcome = run_session(
            &ws_url,
            tunnel_id.clone(),
            token.clone(),
            basic_auth.clone(),
            forwarder.clone(),
            hub.clone(),
        )
        .await;
        if let Some(ref h) = hub {
            h.set_connected(false, None).await;
        }
        match outcome {
            SessionEnd::Fatal(err) => {
                eprintln!("  \x1b[31m! Fatal error:\x1b[0m {err}");
                std::process::exit(1);
            }
            SessionEnd::Disconnected { was_connected } => {
                if was_connected {
                    backoff = base_backoff;
                }
                println!(
                    "  \x1b[33m! Relay disconnected. Reconnecting in {}ms…\x1b[0m",
                    backoff.as_millis()
                );
            }
            SessionEnd::Transient { err, was_connected } => {
                if was_connected {
                    backoff = base_backoff;
                }
                eprintln!("  \x1b[31m! Connection error:\x1b[0m {err}");
                if !was_connected && !hint_shown {
                    hint_shown = true;
                    for line in connection_hint(&ws_url).lines() {
                        eprintln!("  \x1b[90m  {line}\x1b[0m");
                    }
                }
                println!("  \x1b[90m  Retrying in {}ms…\x1b[0m", backoff.as_millis());
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(10));
    }
}

async fn run_session(
    ws_url: &str,
    requested_id: Option<String>,
    token: Option<String>,
    basic_auth: Option<String>,
    forwarder: Arc<LocalForwarder>,
    hub: Option<Arc<InspectorHub>>,
) -> SessionEnd {
    // disable_nagle = true -> sets TCP_NODELAY on the tunnel socket to eliminate Nagle stalls
    let (ws_stream, _) = match connect_async_with_config(ws_url, None, true).await {
        Ok(ok) => ok,
        Err(e) => {
            return SessionEnd::Transient {
                err: format!("failed to connect to relay {ws_url}: {e}"),
                was_connected: false,
            };
        }
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    let hello = match Frame::Hello(Hello {
        requested_id,
        token,
        basic_auth,
        protocol_version: Some(PROTOCOL_VERSION),
    })
    .encode()
    {
        Ok(b) => b,
        Err(e) => return SessionEnd::Fatal(e.to_string()),
    };

    if let Err(e) = ws_tx.send(Message::Binary(hello)).await {
        return SessionEnd::Transient {
            err: e.to_string(),
            was_connected: false,
        };
    }

    let welcome = match tokio::time::timeout(Duration::from_secs(10), ws_rx.next()).await {
        Ok(Some(Ok(Message::Binary(raw)))) => match Frame::decode(raw) {
            Ok(Frame::Welcome(w)) => w,
            Ok(Frame::Error(e)) => {
                if e.message.contains("unauthorized")
                    || e.message.contains("invalid tunnel id")
                    || e.message.contains("invalid basic_auth")
                {
                    return SessionEnd::Fatal(e.message);
                }
                return SessionEnd::Transient {
                    err: e.message,
                    was_connected: false,
                };
            }
            Ok(other) => {
                return SessionEnd::Transient {
                    err: format!("unexpected handshake frame: {other:?}"),
                    was_connected: false,
                };
            }
            Err(e) => {
                return SessionEnd::Transient {
                    err: format!("handshake decode error: {e}"),
                    was_connected: false,
                };
            }
        },
        Ok(Some(Err(e))) => {
            return SessionEnd::Transient {
                err: format!("websocket error: {e}"),
                was_connected: false,
            };
        }
        Ok(None) => {
            return SessionEnd::Transient {
                err: "relay closed connection during handshake".to_string(),
                was_connected: false,
            };
        }
        Ok(_) => {
            return SessionEnd::Transient {
                err: "unexpected non-binary handshake message".to_string(),
                was_connected: false,
            };
        }
        Err(_) => {
            return SessionEnd::Transient {
                err: "handshake timed out".to_string(),
                was_connected: false,
            };
        }
    };

    if let Some(ref h) = hub {
        h.set_connected(true, Some(welcome.public_url.clone()))
            .await;
    }

    println!(
        "  \x1b[1;32m● LIVE\x1b[0m  {}  ->  \x1b[1;32m{}\x1b[0m",
        forwarder.target_display(),
        welcome.public_url
    );
    println!("  \x1b[90m────────────────────────────────────────────────────────\x1b[0m");

    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Bytes>(512);
    // An old relay sends no version: it has no flow control, so do not use it either.
    let flow_control = negotiate_version(welcome.protocol_version) >= FLOW_CONTROL_VERSION;
    let flow = TunnelFlow::new(flow_control);
    let in_flight_http: Arc<DashMap<u64, StreamSender<Result<Bytes, io::Error>>>> =
        Arc::new(DashMap::new());
    let in_flight_http_tasks: Arc<DashMap<u64, AbortHandle>> = Arc::new(DashMap::new());
    let in_flight_ws: Arc<DashMap<u64, StreamSender<(bool, Bytes)>>> = Arc::new(DashMap::new());

    // Batched WS writer: coalesce ResponseHead + ResponseBody + ResponseEnd into 1 syscall
    let writer = tokio::spawn(async move {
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

    let ping_tx = outbound_tx.clone();
    let mut pinger = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            let ts_us = now_micros();
            if let Ok(bytes) = (Frame::Ping { ts_us }).encode()
                && ping_tx.send(bytes).await.is_err()
            {
                break;
            }
        }
    });

    let outcome = loop {
        let next = tokio::select! {
            res = tokio::time::timeout(RELAY_READ_TIMEOUT, ws_rx.next()) => res,
            _ = &mut pinger => {
                break SessionEnd::Transient {
                    err: "relay connection lost (ping send failed)".to_string(),
                    was_connected: true,
                };
            }
        };

        let msg_res = match next {
            Ok(Some(msg_res)) => msg_res,
            Ok(None) => {
                break SessionEnd::Disconnected {
                    was_connected: true,
                };
            }
            Err(_) => {
                break SessionEnd::Transient {
                    err: format!(
                        "relay connection timed out (no frame received in {}s)",
                        RELAY_READ_TIMEOUT.as_secs()
                    ),
                    was_connected: true,
                };
            }
        };

        match msg_res {
            Ok(Message::Binary(raw)) => match Frame::decode(raw) {
                Ok(Frame::RequestInline(inline)) => {
                    let req_id = inline.req_id;
                    let fwd = forwarder.clone();
                    let out = outbound_tx.clone();
                    let hub_clone = hub.clone();
                    let task_map = in_flight_http_tasks.clone();
                    let flow = flow.clone();
                    let handle = tokio::spawn(async move {
                        fwd.forward_inline_request(inline, out, hub_clone, flow)
                            .await;
                        task_map.remove(&req_id);
                    });
                    in_flight_http_tasks.insert(req_id, handle.abort_handle());
                }
                Ok(Frame::RequestHead(head)) => {
                    let req_id = head.req_id;
                    let body_rx = if head.has_body {
                        let (body_tx, body_rx) = stream_channel::<Result<Bytes, io::Error>>();
                        in_flight_http.insert(req_id, body_tx);
                        Some(body_rx)
                    } else {
                        None
                    };

                    let fwd = forwarder.clone();
                    let out = outbound_tx.clone();
                    let hub_clone = hub.clone();
                    let body_map = in_flight_http.clone();
                    let task_map = in_flight_http_tasks.clone();
                    let has_body = head.has_body;
                    let flow = flow.clone();
                    let handle = tokio::spawn(async move {
                        fwd.forward_tunnel_request(head, body_rx, out, hub_clone, flow)
                            .await;
                        if has_body {
                            body_map.remove(&req_id);
                        }
                        task_map.remove(&req_id);
                    });
                    in_flight_http_tasks.insert(req_id, handle.abort_handle());
                }
                Ok(Frame::RequestBody { req_id, chunk }) => {
                    let tx = in_flight_http.get(&req_id).map(|e| e.value().clone());
                    if let Some(tx) = tx {
                        let len = chunk.len();
                        // With flow control the relay stays inside the stream window, so
                        // this never waits. Without it, waiting here is the only way to
                        // slow an upload down to the speed of the local app.
                        if tx.push(Ok(chunk), len) == Ok(Push::Overrun) && !flow_control {
                            tx.wait_for_room().await;
                        }
                    }
                }
                Ok(Frame::WindowUpdate { req_id, credit }) => {
                    flow.grant(req_id, credit);
                }
                Ok(Frame::RequestEnd { req_id }) => {
                    in_flight_http.remove(&req_id);
                }
                Ok(Frame::Cancel { req_id }) => {
                    if let Some((_, abort_handle)) = in_flight_http_tasks.remove(&req_id) {
                        abort_handle.abort();
                    }
                    if let Some((_, tx)) = in_flight_http.remove(&req_id) {
                        let _ = tx.push(
                            Err(io::Error::new(
                                io::ErrorKind::ConnectionAborted,
                                "request cancelled by relay",
                            )),
                            0,
                        );
                    }
                }
                Ok(Frame::WsOpen(open)) => {
                    let req_id = open.req_id;
                    let (ws_in_tx, ws_in_rx) = stream_channel::<(bool, Bytes)>();
                    in_flight_ws.insert(req_id, ws_in_tx);

                    let fwd = forwarder.clone();
                    let out = outbound_tx.clone();
                    let hub_clone = hub.clone();
                    let map = in_flight_ws.clone();
                    // Opened here, and not in the task, so that a `WsClose` that
                    // follows at once always finds the window.
                    let window = flow.open(req_id);
                    tokio::spawn(async move {
                        fwd.forward_ws_connection(open, ws_in_rx, out, hub_clone, window)
                            .await;
                        map.remove(&req_id);
                    });
                }
                Ok(Frame::WsMessage {
                    req_id,
                    is_binary,
                    payload,
                }) => {
                    let tx = in_flight_ws.get(&req_id).map(|e| e.value().clone());
                    if let Some(tx) = tx {
                        let len = payload.len();
                        if tx.push((is_binary, payload), len) == Ok(Push::Overrun) && !flow_control
                        {
                            tx.wait_for_room().await;
                        }
                    }
                }
                Ok(Frame::WsClose { req_id }) => {
                    in_flight_ws.remove(&req_id);
                    flow.close(req_id);
                }
                Ok(Frame::Pong { ts_us }) => {
                    if let Some(ref h) = hub {
                        let now = now_micros();
                        if now >= ts_us {
                            h.set_rtt_us(now - ts_us).await;
                        }
                    }
                }
                Ok(Frame::Error(e)) => {
                    break SessionEnd::Transient {
                        err: e.message,
                        was_connected: true,
                    };
                }
                _ => {}
            },
            Ok(Message::Close(_)) => {
                break SessionEnd::Disconnected {
                    was_connected: true,
                };
            }
            Err(e) => {
                break SessionEnd::Transient {
                    err: e.to_string(),
                    was_connected: true,
                };
            }
            _ => {}
        }
    };

    writer.abort();
    pinger.abort();
    for entry in in_flight_http_tasks.iter() {
        entry.value().abort();
    }
    in_flight_http_tasks.clear();
    for entry in in_flight_http.iter() {
        let _ = entry.value().push(
            Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "relay session closed",
            )),
            0,
        );
    }
    in_flight_http.clear();
    flow.close_all();
    in_flight_ws.clear();
    outcome
}

fn normalize_ws_url(input: &str) -> String {
    let trimmed = input.trim().trim_end_matches('/');
    let with_scheme = if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if trimmed.starts_with("ws://") || trimmed.starts_with("wss://") {
        trimmed.to_string()
    } else if trimmed.starts_with("localhost") || trimmed.starts_with("127.0.0.1") {
        format!("ws://{trimmed}")
    } else {
        format!("wss://{trimmed}")
    };

    if with_scheme.ends_with("/_localhop/ws") {
        with_scheme
    } else {
        format!("{with_scheme}/_localhop/ws")
    }
}

/// What to try when the relay cannot be reached, shown once per tunnel.
///
/// `localhop 3000` with no `--server` targets a relay on this machine, which a new
/// user has usually not started yet, so that case gets its own instructions.
fn connection_hint(ws_url: &str) -> String {
    let host = ws_url
        .split_once("://")
        .map_or(ws_url, |(_, rest)| rest)
        .split('/')
        .next()
        .unwrap_or_default();
    let is_local =
        host.starts_with("127.0.0.1") || host.starts_with("localhost") || host.starts_with("[::1]");
    if is_local {
        let port = host.rsplit_once(':').map_or("8080", |(_, port)| port);
        format!(
            "No relay is listening on this machine. Start one in another terminal:\n    localhop-server --port {port}\nOr use a relay you deployed:\n    localhop <port> --server https://your-relay.example.com"
        )
    } else {
        format!(
            "Check that the relay is running and that the --server URL is correct.\nHealth check: {}",
            health_url(ws_url)
        )
    }
}

/// HTTP(S) health endpoint that belongs to a relay WebSocket URL.
fn health_url(ws_url: &str) -> String {
    let http = if let Some(rest) = ws_url.strip_prefix("wss://") {
        format!("https://{rest}")
    } else if let Some(rest) = ws_url.strip_prefix("ws://") {
        format!("http://{rest}")
    } else {
        ws_url.to_string()
    };
    match http.strip_suffix("/_localhop/ws") {
        Some(base) => format!("{base}/_localhop/health"),
        None => http,
    }
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{connection_hint, health_url, normalize_ws_url};

    #[test]
    fn connection_hint_explains_how_to_get_a_relay() {
        let local = connection_hint("ws://127.0.0.1:8080/_localhop/ws");
        assert!(local.contains("localhop-server --port 8080"), "{local}");
        assert!(local.contains("--server"), "{local}");

        let custom_port = connection_hint("ws://localhost:9000/_localhop/ws");
        assert!(
            custom_port.contains("localhop-server --port 9000"),
            "{custom_port}"
        );

        let remote = connection_hint("wss://hop.example.com/_localhop/ws");
        assert!(!remote.contains("localhop-server --port"), "{remote}");
        assert!(
            remote.contains("https://hop.example.com/_localhop/health"),
            "{remote}"
        );
    }

    #[test]
    fn health_url_follows_the_relay_scheme() {
        assert_eq!(
            health_url("ws://127.0.0.1:8080/_localhop/ws"),
            "http://127.0.0.1:8080/_localhop/health"
        );
        assert_eq!(
            health_url("wss://hop.example.com/_localhop/ws"),
            "https://hop.example.com/_localhop/health"
        );
    }

    #[test]
    fn normalizes_relay_urls() {
        assert_eq!(
            normalize_ws_url("https://hop.onrender.com/"),
            "wss://hop.onrender.com/_localhop/ws"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:8080"),
            "ws://127.0.0.1:8080/_localhop/ws"
        );
        assert_eq!(
            normalize_ws_url("hop.example.com"),
            "wss://hop.example.com/_localhop/ws"
        );
        assert_eq!(
            normalize_ws_url("wss://hop.example.com/_localhop/ws"),
            "wss://hop.example.com/_localhop/ws"
        );
    }
}
