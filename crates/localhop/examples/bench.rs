use axum::{Router, body::Body, extract::Query, routing::get};
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Empty};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const MIB: usize = 1024 * 1024;
const BLOB_CHUNK: usize = 64 * 1024;

/// Reads a positive number from the environment, so a run can be made longer or
/// shorter without a rebuild (`BENCH_REQUESTS=100000 ./scripts/bench.sh`).
fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

/// Downloads one large streamed body and reports throughput. This is the path that
/// uses multi-frame streaming and per-stream flow control, which the small-request
/// load above never touches.
async fn run_download(label: &str, url: String, mib: usize) -> f64 {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    let client: Client<HttpConnector, Empty<Bytes>> =
        Client::builder(TokioExecutor::new()).build(connector);

    let started = Instant::now();
    let req = Request::builder().uri(&url).body(Empty::new()).unwrap();
    let resp = client.request(req).await.expect("download request failed");
    assert_eq!(resp.status(), 200);
    let mut body = resp.into_body();
    let mut received = 0usize;
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.expect("download body failed").into_data() {
            received += data.len();
        }
    }
    let elapsed = started.elapsed().as_secs_f64();
    assert_eq!(received, mib * MIB, "download was cut short");

    let rate = mib as f64 / elapsed;
    println!("{label:<22} | {mib:>5} MiB in {elapsed:>5.2}s | {rate:>7.0} MiB/s");
    rate
}

async fn run_load(
    label: &str,
    url: String,
    total_requests: usize,
    concurrency: usize,
) -> (f64, f64, f64, f64, f64) {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    let client: Client<HttpConnector, Empty<Bytes>> = Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(concurrency)
        .build(connector);

    // Warmup
    for _ in 0..50 {
        let req = Request::builder().uri(&url).body(Empty::new()).unwrap();
        let resp = client.request(req).await.expect("warmup request failed");
        let _ = resp.into_body().collect().await;
    }

    let counter = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);

    for _ in 0..concurrency {
        let client = client.clone();
        let url = url.clone();
        let counter = counter.clone();
        handles.push(tokio::spawn(async move {
            let mut lats_us = Vec::with_capacity(total_requests / concurrency + 16);
            loop {
                let idx = counter.fetch_add(1, Ordering::Relaxed);
                if idx >= total_requests {
                    break;
                }
                let t0 = Instant::now();
                let req = Request::builder().uri(&url).body(Empty::new()).unwrap();
                let resp = client.request(req).await.expect("bench request failed");
                assert_eq!(resp.status(), 200);
                let _ = resp.into_body().collect().await.unwrap();
                lats_us.push(t0.elapsed().as_micros() as u64);
            }
            lats_us
        }));
    }

    let mut all = Vec::with_capacity(total_requests);
    for h in handles {
        all.extend(h.await.unwrap());
    }
    let elapsed = started.elapsed().as_secs_f64();
    all.sort_unstable();

    let pct = |p: f64| -> f64 {
        let idx = ((all.len() as f64 * p).ceil() as usize).saturating_sub(1);
        all[idx.min(all.len() - 1)] as f64 / 1000.0
    };

    let rps = all.len() as f64 / elapsed;
    let p50 = pct(0.50);
    let p95 = pct(0.95);
    let p99 = pct(0.99);
    let p999 = pct(0.999);
    println!(
        "{label:<22} | {rps:>8.0} req/s | p50 {p50:>5.2}ms | p95 {p95:>5.2}ms | p99 {p99:>5.2}ms | p99.9 {p999:>5.2}ms"
    );
    (rps, p50, p95, p99, p999)
}

#[tokio::main]
async fn main() {
    let target_url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:18080/t/bench/ping".to_string());

    if target_url == "--upstream" {
        let port: u16 = std::env::args()
            .nth(2)
            .and_then(|s| s.parse().ok())
            .unwrap_or(13001);
        let app = Router::new()
            .route("/ping", get(|| async { r#"{"ok":true}"# }))
            .route(
                "/blob",
                get(|Query(q): Query<HashMap<String, usize>>| async move {
                    let chunks = q.get("mib").copied().unwrap_or(1) * MIB / BLOB_CHUNK;
                    let chunk = Bytes::from(vec![0xA5u8; BLOB_CHUNK]);
                    Body::from_stream(futures_util::stream::iter(
                        (0..chunks).map(move |_| Ok::<_, Infallible>(chunk.clone())),
                    ))
                }),
            );
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .unwrap();
        axum::serve(listener, app).await.unwrap();
        return;
    }

    let total_requests = env_usize("BENCH_REQUESTS", 30_000);
    let concurrency = env_usize("BENCH_CONCURRENCY", 32);
    let download_mib = env_usize("BENCH_DOWNLOAD_MIB", 512);

    println!("Benchmarking {total_requests} requests @ concurrency {concurrency}");
    let _ = run_load(
        "direct (localhost)",
        "http://127.0.0.1:13001/ping".to_string(),
        total_requests,
        concurrency,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = run_load(
        "through localhop",
        target_url.clone(),
        total_requests,
        concurrency,
    )
    .await;

    // Same tunnel, large streamed response instead of small inline ones.
    if let Some(tunnel_base) = target_url.strip_suffix("/ping") {
        println!("Streaming one {download_mib} MiB download");
        let _ = run_download(
            "direct (localhost)",
            format!("http://127.0.0.1:13001/blob?mib={download_mib}"),
            download_mib,
        )
        .await;
        let _ = run_download(
            "through localhop",
            format!("{tunnel_base}/blob?mib={download_mib}"),
            download_mib,
        )
        .await;
    }
}
