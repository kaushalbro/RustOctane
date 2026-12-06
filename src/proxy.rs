use crate::cache::{CachedResponse, FlightRole, LeaderGuard, ResponseCache};
use crate::concurrency::{ConcurrencyGuard, ConcurrencyPermits};
use crate::config::{Config, SecurityConfig};
use crate::metrics::{InFlightGuard, Metrics};
use crate::shield::{ClientPeer, RateLimiter, Shield, extract_client_ip};
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::uri::{Authority, Scheme};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body as HttpBody, Frame, Incoming};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::collections::VecDeque;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tracing::warn;

type UpstreamClient = Client<HttpConnector, Full<Bytes>>;

static X_CACHE_HEADER: HeaderName = HeaderName::from_static("x-rustoctane-cache");
static X_CONTENT_TYPE_OPTIONS: HeaderName = HeaderName::from_static("x-content-type-options");
static X_FRAME_OPTIONS: HeaderName = HeaderName::from_static("x-frame-options");
static REFERRER_POLICY: HeaderName = HeaderName::from_static("referrer-policy");

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub upstream_authority: Authority,
    pub client: UpstreamClient,
    pub shield: Arc<Shield>,
    pub rate_limiter: Arc<RateLimiter>,
    pub concurrency: Arc<ConcurrencyGuard>,
    pub cache: Arc<ResponseCache>,
    pub metrics: Arc<Metrics>,
}

impl AppState {
    pub fn new(config: Config) -> Self {
        let mut connector = HttpConnector::new();
        connector.enforce_http(true);
        connector.set_nodelay(true);
        connector.set_keepalive(Some(Duration::from_secs(30)));

        let client = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(config.server.pool_max_idle_per_host)
            .pool_idle_timeout(Duration::from_secs(config.server.pool_idle_timeout_secs))
            .build(connector);

        let upstream_uri: Uri = config
            .server
            .upstream_url
            .parse()
            .expect("Config::validate guarantees valid upstream_url");
        let upstream_authority = upstream_uri
            .authority()
            .cloned()
            .expect("Config::validate guarantees upstream authority");

        Self {
            shield: Arc::new(Shield::new(&config.shield)),
            rate_limiter: Arc::new(RateLimiter::new(&config.rate_limit)),
            concurrency: Arc::new(ConcurrencyGuard::new(&config.concurrency)),
            cache: Arc::new(ResponseCache::new(&config.cache)),
            metrics: Arc::new(Metrics::new()),
            upstream_authority,
            client,
            config: Arc::new(config),
        }
    }
}

pub async fn handle_request(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<ClientPeer>,
    req: Request<Body>,
) -> Response<Body> {
    Metrics::inc(&state.metrics.requests_total);
    let in_flight = InFlightGuard::new(Arc::clone(&state.metrics));

    let path = req.uri().path();
    let method = req.method();
    let client_ip = extract_client_ip(
        req.headers(),
        &peer,
        state.config.server.trust_proxy_headers,
    );

    if state.config.security.enabled
        && state.config.security.block_trace_method
        && (*method == Method::TRACE || method.as_str().eq_ignore_ascii_case("TRACK"))
    {
        return text_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    }

    if path == state.config.metrics.health_path && (*method == Method::GET || *method == Method::HEAD) {
        return handle_health(&state, &peer, client_ip);
    }

    if state.shield.is_blocked(path) {
        Metrics::inc(&state.metrics.shield_blocked);
        return text_response(
            StatusCode::from_u16(state.shield.status_code()).unwrap_or(StatusCode::FORBIDDEN),
            "Blocked by RustOctane shield",
        );
    }

    if !state.rate_limiter.check(client_ip, path) {
        Metrics::inc(&state.metrics.rate_limited);
        return rate_limited_response();
    }

    if *method == Method::GET {
        if let Some(rule_idx) = state.cache.match_rule(path) {
            return handle_cacheable_get(&state, req, client_ip, rule_idx, in_flight).await;
        }
    }

    let permits = match acquire_permits(&state, path).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };

    let write_path = if state.cache.is_enabled() && is_write_method(method) {
        Some(path.to_string())
    } else {
        None
    };

    let (resp, status) = forward_to_upstream(&state, req, client_ip, permits, in_flight).await;
    if let Some(ref p) = write_path {
        if status.is_some_and(|s| s.is_success()) {
            let count = state.cache.invalidate_matching(p);
            if count > 0 {
                state
                    .metrics
                    .cache_invalidations
                    .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    resp
}

fn handle_health(state: &AppState, peer: &ClientPeer, client_ip: IpAddr) -> Response<Body> {
    if state.config.metrics.loopback_only && (!peer.is_trusted_local() || !client_ip.is_loopback()) {
        return text_response(StatusCode::FORBIDDEN, "Forbidden");
    }
    let payload = serde_json::to_vec_pretty(&state.metrics.snapshot())
        .unwrap_or_else(|_| b"{\"status\":\"ok\"}".to_vec());
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Body::from(payload))
        .unwrap_or_else(|_| text_response(StatusCode::INTERNAL_SERVER_ERROR, "Serialization error"))
}

async fn handle_cacheable_get(
    state: &AppState,
    req: Request<Body>,
    client_ip: IpAddr,
    rule_idx: usize,
    in_flight: InFlightGuard,
) -> Response<Body> {
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let key = state.cache.build_key(rule_idx, path_and_query, req.headers());

    if let Some(cached) = state.cache.get(&key).await {
        Metrics::inc(&state.metrics.cache_hits);
        if cached.is_stale() {
            if let Some(swr_guard) = state.cache.try_claim_swr(key.clone()) {
                let bg_state = state.clone();
                let bg_uri = req.uri().clone();
                let bg_headers = req.headers().clone();
                tokio::spawn(async move {
                    let _swr = swr_guard;
                    let mut bg_req = Request::builder().method(Method::GET).uri(bg_uri);
                    if let Some(h) = bg_req.headers_mut() {
                        *h = bg_headers;
                    }
                    if let Ok(bg_req) = bg_req.body(Body::empty()) {
                        let path = bg_req.uri().path().to_string();
                        if let Ok(_permits) = acquire_permits(&bg_state, &path).await {
                            if let Ok(UpstreamOutcome::Buffered {
                                status,
                                headers,
                                body,
                            }) = execute_upstream_buffered(&bg_state, bg_req, client_ip).await
                            {
                                let _ = bg_state
                                    .cache
                                    .insert_if_cacheable(key, status, &headers, &body)
                                    .await;
                            }
                        }
                    }
                });
            }
            return build_cached_response(&cached, "STALE");
        }
        return build_cached_response(&cached, "HIT");
    }

    let leader_guard: Option<LeaderGuard> = if state.cache.single_flight_enabled(rule_idx) {
        match state.cache.enter_single_flight(key.clone()) {
            FlightRole::Leader(guard) => Some(guard),
            FlightRole::Follower(flight) => {
                if let Some(cached) = ResponseCache::wait_for_flight(&flight).await {
                    Metrics::inc(&state.metrics.cache_hits);
                    Metrics::inc(&state.metrics.single_flight_coalesced);
                    return build_cached_response(&cached, "COALESCED");
                }
                // Leader did not produce a cacheable response; fall through to direct upstream.
                None
            }
        }
    } else {
        None
    };

    Metrics::inc(&state.metrics.cache_misses);

    let permits = match acquire_permits(state, req.uri().path()).await {
        Ok(p) => p,
        Err(resp) => {
            if let Some(guard) = leader_guard {
                guard.finish_uncacheable();
            }
            return resp;
        }
    };

    let buffered = match execute_upstream_buffered(state, req, client_ip).await {
        Ok(res) => res,
        Err(err_resp) => {
            if let Some(guard) = leader_guard {
                guard.finish_uncacheable();
            }
            return err_resp;
        }
    };

    if let UpstreamOutcome::Buffered {
        status,
        headers,
        body,
    } = buffered
    {
        if let Some(cached) = state
            .cache
            .insert_if_cacheable(key, status, &headers, &body)
            .await
        {
            if let Some(guard) = leader_guard {
                guard.finish_cached(cached);
            }
            return build_buffered_response(status, headers, body, Some("MISS"));
        }
        if let Some(guard) = leader_guard {
            guard.finish_uncacheable();
        }
        return build_buffered_response(status, headers, body, Some("BYPASS"));
    }

    if let Some(guard) = leader_guard {
        guard.finish_uncacheable();
    }

    buffered.into_response(Some("BYPASS"), permits, in_flight)
}

async fn acquire_permits(state: &AppState, path: &str) -> Result<ConcurrencyPermits, Response<Body>> {
    match state.concurrency.acquire(path).await {
        Ok(permits) => Ok(permits),
        Err(()) => {
            Metrics::inc(&state.metrics.concurrency_rejected);
            Err(Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header("retry-after", "2")
                .header("content-type", "text/plain")
                .body(Body::from("Server busy; please retry shortly"))
                .unwrap_or_else(|_| text_response(StatusCode::SERVICE_UNAVAILABLE, "Server busy")))
        }
    }
}

enum UpstreamOutcome {
    Buffered {
        status: StatusCode,
        headers: HeaderMap,
        body: Bytes,
    },
    Streaming(Response<Body>),
}

impl UpstreamOutcome {
    fn status(&self) -> StatusCode {
        match self {
            Self::Buffered { status, .. } => *status,
            Self::Streaming(resp) => resp.status(),
        }
    }

    fn into_response(
        self,
        cache_tag: Option<&'static str>,
        permits: ConcurrencyPermits,
        in_flight: InFlightGuard,
    ) -> Response<Body> {
        match self {
            Self::Buffered {
                status,
                headers,
                body,
            } => {
                drop(permits);
                drop(in_flight);
                build_buffered_response(status, headers, body, cache_tag)
            }
            Self::Streaming(mut resp) => {
                if let Some(tag) = cache_tag {
                    resp.headers_mut()
                        .insert(X_CACHE_HEADER.clone(), HeaderValue::from_static(tag));
                }
                resp.map(|inner| {
                    Body::new(PermitHoldingBody {
                        inner,
                        _permits: permits,
                        _in_flight: in_flight,
                    })
                })
            }
        }
    }
}

struct PermitHoldingBody {
    inner: Body,
    _permits: ConcurrencyPermits,
    _in_flight: InFlightGuard,
}

impl HttpBody for PermitHoldingBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }
}

async fn forward_to_upstream(
    state: &AppState,
    req: Request<Body>,
    client_ip: IpAddr,
    permits: ConcurrencyPermits,
    in_flight: InFlightGuard,
) -> (Response<Body>, Option<StatusCode>) {
    match execute_upstream_buffered(state, req, client_ip).await {
        Ok(outcome) => {
            let status = outcome.status();
            (outcome.into_response(None, permits, in_flight), Some(status))
        }
        Err(err_resp) => (err_resp, None),
    }
}

async fn execute_upstream_buffered(
    state: &AppState,
    req: Request<Body>,
    client_ip: IpAddr,
) -> Result<UpstreamOutcome, Response<Body>> {
    let (parts, body) = req.into_parts();
    let is_head = parts.method == Method::HEAD;
    let skip_body_collect =
        matches!(parts.method, Method::GET | Method::HEAD) || body.size_hint().exact() == Some(0);

    let path_and_query = parts
        .uri
        .into_parts()
        .path_and_query
        .unwrap_or_else(|| axum::http::uri::PathAndQuery::from_static("/"));

    let mut uri_parts = axum::http::uri::Parts::default();
    uri_parts.scheme = Some(Scheme::HTTP);
    uri_parts.authority = Some(state.upstream_authority.clone());
    uri_parts.path_and_query = Some(path_and_query);
    let target_uri = Uri::from_parts(uri_parts)
        .map_err(|_| text_response(StatusCode::BAD_REQUEST, "Invalid request URI"))?;

    // Fast path: skip body collector & Tokio timer wheel on GET/HEAD/empty-body requests.
    // Otherwise buffer slow mobile/POS uploads in Rust before touching a PHP worker.
    let req_bytes = if skip_body_collect {
        Bytes::new()
    } else {
        let limited_body = Limited::new(body, state.config.server.max_body_bytes);
        let body_timeout = Duration::from_secs(state.config.server.body_read_timeout_secs);
        match timeout(body_timeout, limited_body.collect()).await {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(err)) => {
                if err.is::<http_body_util::LengthLimitError>() {
                    return Err(text_response(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "Request body too large",
                    ));
                }
                return Err(text_response(
                    StatusCode::BAD_REQUEST,
                    "Failed reading request body",
                ));
            }
            Err(_) => {
                return Err(text_response(
                    StatusCode::REQUEST_TIMEOUT,
                    "Request body timed out",
                ));
            }
        }
    };

    let mut builder = Request::builder().method(parts.method).uri(target_uri);
    if let Some(headers) = builder.headers_mut() {
        copy_request_headers(
            &parts.headers,
            headers,
            client_ip,
            state.config.server.trust_proxy_headers,
        );
    }

    let upstream_req = builder
        .body(Full::new(req_bytes))
        .map_err(|_| text_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to build upstream request"))?;

    let started = Instant::now();
    let timeout_dur = Duration::from_secs(state.config.server.upstream_timeout_secs);
    let upstream_resp = match timeout(timeout_dur, state.client.request(upstream_req)).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            Metrics::inc(&state.metrics.upstream_errors);
            warn!(error = %err, "upstream request failed");
            return Err(text_response(StatusCode::BAD_GATEWAY, "Bad Gateway"));
        }
        Err(_) => {
            Metrics::inc(&state.metrics.upstream_errors);
            warn!("upstream request timed out");
            return Err(text_response(StatusCode::GATEWAY_TIMEOUT, "Gateway Timeout"));
        }
    };

    let status = upstream_resp.status();
    let stream_directly =
        should_stream_response(upstream_resp.headers(), state.config.server.max_response_buffer_bytes);
    let resp_headers = filter_response_headers(
        upstream_resp.headers(),
        stream_directly || is_head,
        &state.config.security,
    );

    if stream_directly {
        state
            .metrics
            .record_upstream_latency(started.elapsed().as_micros() as u64);
        return build_streaming_outcome(status, resp_headers, Body::new(upstream_resp.into_body()));
    }

    // Buffer normal responses into Rust memory immediately so Swoole's worker is freed
    // even if the downstream client downloads slowly. Fall back to streaming if a chunked
    // response exceeds `max_response_buffer_bytes`.
    let mut incoming = upstream_resp.into_body();
    let max_buf = state.config.server.max_response_buffer_bytes;
    let mut buffered_frames: VecDeque<Frame<Bytes>> = VecDeque::new();
    let mut buffered_len: usize = 0;

    while let Some(frame_res) = incoming.frame().await {
        let frame = match frame_res {
            Ok(f) => f,
            Err(err) => {
                Metrics::inc(&state.metrics.upstream_errors);
                warn!(error = %err, "failed reading upstream response body");
                return Err(text_response(StatusCode::BAD_GATEWAY, "Upstream body error"));
            }
        };

        let data_len = frame.data_ref().map_or(0, Bytes::len);
        if buffered_len.saturating_add(data_len) > max_buf {
            buffered_frames.push_back(frame);
            state
                .metrics
                .record_upstream_latency(started.elapsed().as_micros() as u64);
            let stream_body = Body::new(PrefixThenTailBody {
                prefix: buffered_frames,
                tail: incoming,
            });
            return build_streaming_outcome(status, resp_headers, stream_body);
        }
        buffered_len += data_len;
        buffered_frames.push_back(frame);
    }

    // Zero-copy fast path when the upstream response fits in a single data frame.
    let body_bytes = if buffered_frames.len() == 1 {
        match buffered_frames.pop_front().unwrap().into_data() {
            Ok(chunk) => chunk,
            Err(_) => Bytes::new(),
        }
    } else if buffered_len == 0 {
        Bytes::new()
    } else {
        let mut total = bytes::BytesMut::with_capacity(buffered_len);
        for frame in buffered_frames {
            if let Ok(chunk) = frame.into_data() {
                total.extend_from_slice(&chunk);
            }
        }
        total.freeze()
    };

    state
        .metrics
        .record_upstream_latency(started.elapsed().as_micros() as u64);

    Ok(UpstreamOutcome::Buffered {
        status,
        headers: resp_headers,
        body: body_bytes,
    })
}

fn build_streaming_outcome(
    status: StatusCode,
    resp_headers: HeaderMap,
    body: Body,
) -> Result<UpstreamOutcome, Response<Body>> {
    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    *resp.headers_mut() = resp_headers;
    Ok(UpstreamOutcome::Streaming(resp))
}

struct PrefixThenTailBody {
    prefix: VecDeque<Frame<Bytes>>,
    tail: Incoming,
}

impl HttpBody for PrefixThenTailBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(frame) = self.prefix.pop_front() {
            return Poll::Ready(Some(Ok(frame)));
        }
        Pin::new(&mut self.tail).poll_frame(cx)
    }
}

fn copy_request_headers(
    src: &HeaderMap,
    dst: &mut HeaderMap,
    client_ip: IpAddr,
    trust_proxy_headers: bool,
) {
    let conn_tokens = connection_header_tokens(src);

    for (name, value) in src.iter() {
        let lower = name.as_str();
        if is_hop_by_hop(lower)
            || (!conn_tokens.is_empty() && conn_tokens.iter().any(|t| t == lower))
            || lower == "content-length"
        {
            continue;
        }
        if !trust_proxy_headers
            && matches!(lower, "x-real-ip" | "x-forwarded-for" | "remote-addr")
        {
            continue;
        }
        dst.append(name, value.clone());
    }

    let missing_real_ip = !dst.contains_key("x-real-ip");
    let missing_xff = !dst.contains_key("x-forwarded-for");
    if missing_real_ip || missing_xff {
        if let Ok(val) = HeaderValue::from_str(&client_ip.to_string()) {
            if missing_real_ip {
                dst.insert(HeaderName::from_static("x-real-ip"), val.clone());
            }
            if missing_xff {
                dst.insert(HeaderName::from_static("x-forwarded-for"), val);
            }
        }
    }
}

fn filter_response_headers(
    src: &HeaderMap,
    keep_content_length: bool,
    security: &SecurityConfig,
) -> HeaderMap {
    let conn_tokens = connection_header_tokens(src);
    let mut out = HeaderMap::with_capacity(src.len() + 3);

    for (name, value) in src.iter() {
        let lower = name.as_str();
        if is_hop_by_hop(lower)
            || (!conn_tokens.is_empty() && conn_tokens.iter().any(|t| t == lower))
            || (!keep_content_length && lower == "content-length")
        {
            continue;
        }
        if security.enabled
            && security.strip_server_headers
            && matches!(lower, "server" | "x-powered-by")
        {
            continue;
        }
        out.append(name, value.clone());
    }

    if security.enabled && security.add_default_headers {
        if !out.contains_key(&X_CONTENT_TYPE_OPTIONS) {
            out.insert(
                X_CONTENT_TYPE_OPTIONS.clone(),
                HeaderValue::from_static("nosniff"),
            );
        }
        if !out.contains_key(&X_FRAME_OPTIONS) {
            out.insert(
                X_FRAME_OPTIONS.clone(),
                HeaderValue::from_static("SAMEORIGIN"),
            );
        }
        if !out.contains_key(&REFERRER_POLICY) {
            out.insert(
                REFERRER_POLICY.clone(),
                HeaderValue::from_static("strict-origin-when-cross-origin"),
            );
        }
    }

    out
}

fn connection_header_tokens(headers: &HeaderMap) -> Vec<String> {
    if !headers.contains_key("connection") {
        return Vec::new();
    }
    headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|part| part.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

fn is_hop_by_hop(name_lower: &str) -> bool {
    matches!(
        name_lower,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn should_stream_response(headers: &HeaderMap, max_buffer_bytes: usize) -> bool {
    if let Some(ct) = headers.get("content-type").and_then(|v| v.to_str().ok()) {
        if ct.to_ascii_lowercase().starts_with("text/event-stream") {
            return true;
        }
    }
    if let Some(len) = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok())
    {
        return len > max_buffer_bytes;
    }
    false
}

fn is_write_method(method: &Method) -> bool {
    matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    )
}

fn build_cached_response(cached: &CachedResponse, tag: &'static str) -> Response<Body> {
    build_buffered_response(
        cached.status,
        cached.headers.clone(),
        cached.body.clone(),
        Some(tag),
    )
}

fn build_buffered_response(
    status: StatusCode,
    mut headers: HeaderMap,
    body: Bytes,
    cache_tag: Option<&'static str>,
) -> Response<Body> {
    if let Some(tag) = cache_tag {
        headers.insert(X_CACHE_HEADER.clone(), HeaderValue::from_static(tag));
    }
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = status;
    *resp.headers_mut() = headers;
    resp
}

fn rate_limited_response() -> Response<Body> {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("retry-after", "1")
        .header("content-type", "text/plain")
        .body(Body::from("Too Many Requests"))
        .unwrap_or_else(|_| text_response(StatusCode::TOO_MANY_REQUESTS, "Too Many Requests"))
}

fn text_response(status: StatusCode, msg: &'static str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .body(Body::from(msg))
        .unwrap_or_else(|_| Response::new(Body::from(msg)))
}
