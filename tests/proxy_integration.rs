use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use axum::routing::{any, get};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustoctane::config::{CacheRule, ConcurrencyRule, Config, RateLimitRule};
use rustoctane::proxy::AppState;
use rustoctane::shield::ClientPeer;
use rustoctane::{NoDelayTcpListener, build_router};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Notify;

struct UpstreamMockState {
    hits: AtomicUsize,
    version: AtomicUsize,
    slow_gate: Notify,
}

async fn spawn_upstream(state: Arc<UpstreamMockState>) -> SocketAddr {
    let app = Router::new()
        .route(
            "/reports/slow",
            get(|State(st): State<Arc<UpstreamMockState>>| async move {
                st.hits.fetch_add(1, Ordering::SeqCst);
                st.slow_gate.notified().await;
                "report-done"
            }),
        )
        .fallback(any(
            |State(st): State<Arc<UpstreamMockState>>, req: Request<Body>| async move {
                let n = st.hits.fetch_add(1, Ordering::SeqCst) + 1;
                let method = req.method().clone();
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let host = req
                    .headers()
                    .get("host")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let req_body = req.into_body().collect().await.unwrap().to_bytes();

                if path == "/api/settings" && method == Method::POST {
                    st.version.fetch_add(1, Ordering::SeqCst);
                    return Response::builder()
                        .status(StatusCode::OK)
                        .body(Body::from("updated"))
                        .unwrap();
                }

                if path == "/api/settings/with-cookie" {
                    return Response::builder()
                        .status(StatusCode::OK)
                        .header("set-cookie", "a=1")
                        .header("set-cookie", "b=2")
                        .body(Body::from(format!("cookie-hit-{n}")))
                        .unwrap();
                }

                if path == "/api/settings" {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let ver = st.version.load(Ordering::SeqCst);
                    return Response::builder()
                        .status(StatusCode::OK)
                        .body(Body::from(format!("settings-v{ver}-hit{n}")))
                        .unwrap();
                }

                let body_str = String::from_utf8_lossy(&req_body);
                Response::builder()
                    .status(StatusCode::OK)
                    .header("set-cookie", "s1=x")
                    .header("set-cookie", "s2=y")
                    .body(Body::from(format!(
                        "{method} {path}?{query} host={host} body={body_str}"
                    )))
                    .unwrap()
            },
        ))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

mod futures_core_stream {
    use bytes::Bytes;
    use hyper::body::{Body as HyperBody, Frame};
    use std::convert::Infallible;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    pub struct ChunkedStreamBody {
        chunks: std::collections::VecDeque<Bytes>,
    }

    impl ChunkedStreamBody {
        pub fn new(chunks: Vec<Bytes>) -> Self {
            Self {
                chunks: chunks.into(),
            }
        }
    }

    impl HyperBody for ChunkedStreamBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Poll::Ready(self.chunks.pop_front().map(|c| Ok(Frame::data(c))))
        }
    }
}

async fn spawn_proxy(mut cfg: Config, upstream_addr: SocketAddr) -> SocketAddr {
    cfg.server.listen_addr = "127.0.0.1:0".to_string();
    cfg.server.upstream_url = format!("http://{upstream_addr}");
    cfg.validate().unwrap();

    let state = AppState::new(cfg);
    let router = build_router(state).into_make_service_with_connect_info::<ClientPeer>();
    let listener = NoDelayTcpListener(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let addr = axum::serve::Listener::local_addr(&listener).unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

fn test_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build_http()
}

#[tokio::test]
async fn proxies_headers_cookies_post_and_blocks_scanners() {
    let upstream_state = Arc::new(UpstreamMockState {
        hits: AtomicUsize::new(0),
        version: AtomicUsize::new(1),
        slow_gate: Notify::new(),
    });
    let upstream_addr = spawn_upstream(Arc::clone(&upstream_state)).await;

    let mut cfg = Config::default();
    cfg.rate_limit.default_rps = 100.0;
    cfg.rate_limit.default_burst = 100.0;
    let proxy_addr = spawn_proxy(cfg, upstream_addr).await;
    let client = test_client();

    // 1. Proxy POST with Host, query string, body, and multiple Set-Cookie headers
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{proxy_addr}/api/invoices?page=2"))
        .header("host", "erpqc.vritico.com")
        .body(Full::new(Bytes::from_static(b"hello-erp")))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cookies: Vec<_> = resp
        .headers()
        .get_all("set-cookie")
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .collect();
    assert_eq!(cookies, vec!["s1=x", "s2=y"]);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        String::from_utf8_lossy(&body),
        "POST /api/invoices?page=2 host=erpqc.vritico.com body=hello-erp"
    );

    let hits_before_shield = upstream_state.hits.load(Ordering::SeqCst);

    // 2. Shield blocks /.env and /wp-login.php without reaching upstream
    for bad in ["/.env", "/wp-login.php"] {
        let resp = client
            .get(format!("http://{proxy_addr}{bad}").parse().unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(upstream_state.hits.load(Ordering::SeqCst), hits_before_shield);

    // 3. Health endpoint allows loopback but rejects remote X-Forwarded-For
    let ok_health = client
        .get(
            format!("http://{proxy_addr}/_rustoctane/health")
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_health.status(), StatusCode::OK);

    let remote_health = client
        .request(
            Request::builder()
                .uri(format!("http://{proxy_addr}/_rustoctane/health"))
                .header("x-forwarded-for", "203.0.113.55")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(remote_health.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn rate_limit_and_route_concurrency_isolation() {
    let upstream_state = Arc::new(UpstreamMockState {
        hits: AtomicUsize::new(0),
        version: AtomicUsize::new(1),
        slow_gate: Notify::new(),
    });
    let upstream_addr = spawn_upstream(Arc::clone(&upstream_state)).await;

    let mut cfg = Config::default();
    cfg.rate_limit.default_rps = 100.0;
    cfg.rate_limit.default_burst = 100.0;
    cfg.rate_limit.rules.push(RateLimitRule {
        prefix: "/login".to_string(),
        rps: 1.0,
        burst: 2.0,
    });
    cfg.concurrency.rules.push(ConcurrencyRule {
        prefix: "/reports".to_string(),
        max_concurrent: 1,
        queue_timeout_ms: 40,
    });

    let proxy_addr = spawn_proxy(cfg, upstream_addr).await;
    let client = test_client();

    // Rate limit check on /login
    for _ in 0..2 {
        let r = client
            .get(format!("http://{proxy_addr}/login").parse().unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }
    let r3 = client
        .get(format!("http://{proxy_addr}/login").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::TOO_MANY_REQUESTS);

    // Concurrency isolation: hold 1 /reports/slow request open
    let client_slow = client.clone();
    let slow_task = tokio::spawn(async move {
        client_slow
            .get(format!("http://{proxy_addr}/reports/slow").parse().unwrap())
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Second /reports/slow hits 503 while /api/invoices stays fast (200 OK)
    let r_busy = client
        .get(format!("http://{proxy_addr}/reports/slow").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(r_busy.status(), StatusCode::SERVICE_UNAVAILABLE);

    let r_fast = client
        .get(format!("http://{proxy_addr}/api/invoices").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(r_fast.status(), StatusCode::OK);

    upstream_state.slow_gate.notify_waiters();
    let slow_resp = slow_task.await.unwrap();
    assert_eq!(slow_resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn cache_single_flight_cookie_bypass_and_write_invalidation() {
    let upstream_state = Arc::new(UpstreamMockState {
        hits: AtomicUsize::new(0),
        version: AtomicUsize::new(1),
        slow_gate: Notify::new(),
    });
    let upstream_addr = spawn_upstream(Arc::clone(&upstream_state)).await;

    let mut cfg = Config::default();
    cfg.rate_limit.enabled = false;
    cfg.cache.enabled = true;
    cfg.cache.rules.push(CacheRule {
        prefix: "/api/settings".to_string(),
        ttl_secs: 60,
        stale_secs: 0,
        vary_by_auth: true,
        invalidate_on_writes: true,
        single_flight: true,
    });

    let proxy_addr = spawn_proxy(cfg, upstream_addr).await;
    let client = test_client();

    // 1. Single-Flight: 8 concurrent identical misses trigger only 1 upstream call.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            let resp = c
                .request(
                    Request::builder()
                        .uri(format!("http://{proxy_addr}/api/settings"))
                        .header("authorization", "Bearer token-1")
                        .body(Full::new(Bytes::new()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let tag = resp
                .headers()
                .get("x-rustoctane-cache")
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static(""));
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            (tag, body)
        }));
    }

    let mut saw_miss = 0;
    let mut saw_coalesced_or_hit = 0;
    for h in handles {
        let (tag, body) = h.await.unwrap();
        assert_eq!(String::from_utf8_lossy(&body), "settings-v1-hit1");
        if tag == "MISS" {
            saw_miss += 1;
        } else if tag == "COALESCED" || tag == "HIT" {
            saw_coalesced_or_hit += 1;
        }
    }
    assert_eq!(saw_miss, 1);
    assert_eq!(saw_coalesced_or_hit, 7);
    assert_eq!(upstream_state.hits.load(Ordering::SeqCst), 1);

    // 2. Subsequent GET is a cached HIT
    let hit_resp = client
        .request(
            Request::builder()
                .uri(format!("http://{proxy_addr}/api/settings"))
                .header("authorization", "Bearer token-1")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hit_resp.headers().get("x-rustoctane-cache").unwrap(), "HIT");
    assert_eq!(upstream_state.hits.load(Ordering::SeqCst), 1);

    // 3. Successful POST invalidates the cached GET entries
    let post_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{proxy_addr}/api/settings"))
                .header("authorization", "Bearer token-1")
                .body(Full::new(Bytes::from_static(b"{}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);

    let after_write = client
        .request(
            Request::builder()
                .uri(format!("http://{proxy_addr}/api/settings"))
                .header("authorization", "Bearer token-1")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_write.headers().get("x-rustoctane-cache").unwrap(), "MISS");
    let body = after_write.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&body).starts_with("settings-v2-"));

    // 4. Set-Cookie responses are NEVER cached
    let c1 = client
        .get(
            format!("http://{proxy_addr}/api/settings/with-cookie")
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(c1.headers().get("x-rustoctane-cache").unwrap(), "BYPASS");
    let c2 = client
        .get(
            format!("http://{proxy_addr}/api/settings/with-cookie")
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(c2.headers().get("x-rustoctane-cache").unwrap(), "BYPASS");
}

#[tokio::test]
async fn streams_large_chunked_response_exceeding_buffer_limit() {
    let app = Router::new().route(
        "/chunked/large",
        get(|| async {
            let body = Body::new(futures_core_stream::ChunkedStreamBody::new(vec![
                Bytes::from(vec![b'a'; 1500]),
                Bytes::from(vec![b'b'; 1500]),
                Bytes::from(vec![b'c'; 1096]),
            ]));
            Response::builder().status(StatusCode::OK).body(body).unwrap()
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let mut cfg = Config::default();
    cfg.server.max_response_buffer_bytes = 1024;
    let proxy_addr = spawn_proxy(cfg, upstream_addr).await;

    let resp = test_client()
        .get(format!("http://{proxy_addr}/chunked/large").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(bytes.len(), 4096);
}

#[tokio::test]
async fn preserves_content_length_on_head_requests() {
    let app = Router::new().route(
        "/file.pdf",
        axum::routing::head(|| async {
            Response::builder()
                .status(StatusCode::OK)
                .header("content-length", "12345")
                .body(Body::empty())
                .unwrap()
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let proxy_addr = spawn_proxy(Config::default(), upstream_addr).await;
    let req = Request::builder()
        .method(Method::HEAD)
        .uri(format!("http://{proxy_addr}/file.pdf"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = test_client().request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("content-length").unwrap(), "12345");
}

#[cfg(unix)]
#[tokio::test]
async fn proxies_over_unix_domain_socket() {
    let upstream_state = Arc::new(UpstreamMockState {
        hits: AtomicUsize::new(0),
        version: AtomicUsize::new(1),
        slow_gate: Notify::new(),
    });
    let upstream_addr = spawn_upstream(Arc::clone(&upstream_state)).await;

    let sock_path = std::env::temp_dir().join(format!("rustoctane-test-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock_path);

    let mut cfg = Config::default();
    cfg.server.listen_addr = format!("unix:{}", sock_path.display());
    cfg.server.upstream_url = format!("http://{upstream_addr}");
    cfg.validate().unwrap();

    let state = AppState::new(cfg);
    let router = build_router(state).into_make_service_with_connect_info::<ClientPeer>();
    let listener = UnixListener::bind(&sock_path).unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let stream = UnixStream::connect(&sock_path).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    // 1. Proxied GET over Unix socket preserves Host
    let req = Request::builder()
        .uri("/api/orders?status=open")
        .header("host", "erpqc.vritico.com")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        String::from_utf8_lossy(&body),
        "GET /api/orders?status=open host=erpqc.vritico.com body="
    );

    // 2. Health endpoint works locally over Unix socket
    let health_req = Request::builder()
        .uri("/_rustoctane/health")
        .header("host", "localhost")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let health_resp = sender.send_request(health_req).await.unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);

    // 3. Remote X-Forwarded-For over Unix socket is blocked from /_rustoctane/health
    let remote_health_req = Request::builder()
        .uri("/_rustoctane/health")
        .header("host", "localhost")
        .header("x-forwarded-for", "203.0.113.44")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let remote_health_resp = sender.send_request(remote_health_req).await.unwrap();
    assert_eq!(remote_health_resp.status(), StatusCode::FORBIDDEN);

    let _ = std::fs::remove_file(&sock_path);
}

#[tokio::test]
async fn security_hardening_strips_server_headers_adds_defaults_and_blocks_trace() {
    let app = Router::new().route(
        "/api/ping",
        get(|| async {
            Response::builder()
                .status(StatusCode::OK)
                .header("server", "swoole-http-server")
                .header("x-powered-by", "PHP/8.4.27")
                .header("x-frame-options", "DENY")
                .body(Body::from("pong"))
                .unwrap()
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let proxy_addr = spawn_proxy(Config::default(), upstream_addr).await;
    let client = test_client();

    let resp = client
        .get(format!("http://{proxy_addr}/api/ping").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    // Stripped leaky fingerprints
    assert!(resp.headers().get("server").is_none());
    assert!(resp.headers().get("x-powered-by").is_none());
    // Preserved custom upstream header while adding missing security headers
    assert_eq!(resp.headers().get("x-frame-options").unwrap(), "DENY");
    assert_eq!(
        resp.headers().get("x-content-type-options").unwrap(),
        "nosniff"
    );
    assert_eq!(
        resp.headers().get("referrer-policy").unwrap(),
        "strict-origin-when-cross-origin"
    );

    // HTTP TRACE is rejected
    let trace_req = Request::builder()
        .method(Method::TRACE)
        .uri(format!("http://{proxy_addr}/api/ping"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let trace_resp = client.request(trace_req).await.unwrap();
    assert_eq!(trace_resp.status(), StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn stale_while_revalidate_serves_stale_then_refreshes() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = Arc::clone(&counter);
    let app = Router::new().route(
        "/api/currencies",
        get(move || {
            let c = Arc::clone(&counter_clone);
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                format!("currencies-v{n}")
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let mut cfg = Config::default();
    cfg.rate_limit.enabled = false;
    cfg.cache.enabled = true;
    cfg.cache.rules.push(CacheRule {
        prefix: "/api/currencies".to_string(),
        ttl_secs: 1,
        stale_secs: 10,
        vary_by_auth: false,
        invalidate_on_writes: false,
        single_flight: true,
    });
    let proxy_addr = spawn_proxy(cfg, upstream_addr).await;
    let client = test_client();

    let r1 = client
        .get(format!("http://{proxy_addr}/api/currencies").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(r1.headers().get("x-rustoctane-cache").unwrap(), "MISS");
    assert_eq!(
        String::from_utf8_lossy(&r1.into_body().collect().await.unwrap().to_bytes()),
        "currencies-v1"
    );

    // Wait just past 1s fresh TTL (still well within 10s stale window)
    tokio::time::sleep(Duration::from_millis(1100)).await;

    let r2 = client
        .get(format!("http://{proxy_addr}/api/currencies").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(r2.headers().get("x-rustoctane-cache").unwrap(), "STALE");
    assert_eq!(
        String::from_utf8_lossy(&r2.into_body().collect().await.unwrap().to_bytes()),
        "currencies-v1"
    );

    // Background refresh completes shortly after and updates cache to v2
    tokio::time::sleep(Duration::from_millis(100)).await;
    let r3 = client
        .get(format!("http://{proxy_addr}/api/currencies").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(r3.headers().get("x-rustoctane-cache").unwrap(), "HIT");
    assert_eq!(
        String::from_utf8_lossy(&r3.into_body().collect().await.unwrap().to_bytes()),
        "currencies-v2"
    );
}

#[test]
fn config_example_toml_is_valid() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
    let cfg = Config::load(Some(&path)).expect("config.example.toml should load and validate");
    assert_eq!(cfg.server.listen_addr, "127.0.0.1:8080");
    assert_eq!(cfg.server.upstream_url, "http://127.0.0.1:8000");
    assert!(!cfg.cache.enabled);
}
