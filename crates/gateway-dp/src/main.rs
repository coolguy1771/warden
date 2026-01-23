#![forbid(unsafe_code)]

mod protocol;

use std::collections::HashMap;
use std::convert::Infallible;
use std::hash::Hasher;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use arc_swap::ArcSwap;
use bytes::Bytes;
use gateway_core::{
    CompiledRoute, CompiledUpstream, GatewaySnapshot, HttpMethod, PolicyGraph, RequestContext,
    RouteIR, RouteId, UpstreamId,
};
use gateway_filters::{
    FilterChain, FilterOutcome, HttpRequest, HttpResponse,
    builtins::{AccessLogFilter, OpenApiValidationFilter, RequestIdFilter},
};
use gateway_proxy::UpstreamManager;
use gateway_router::CompiledRouter;
use gateway_validate::schema::RequestValidator;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;

#[tokio::main]
async fn main() -> Result<()> {
    gateway_observe::init_tracing("gateway-dp")?;
    tracing::info!(crate = "gateway-dp", "starting");
    let snapshot = default_snapshot();
    let metrics = gateway_observe::Metrics::new()?;
    let state = Arc::new(AppState {
        snapshot: ArcSwap::from(snapshot),
        client: default_client(),
        metrics: metrics.clone(),
    });
    
    // Spawn snapshot task if CP_ENDPOINT is set
    if let Ok(cp_endpoint) = std::env::var("CP_ENDPOINT") {
        let state_clone = state.clone();
        let metrics_clone = metrics.clone();
        tokio::spawn(async move {
            snapshot_task(cp_endpoint, state_clone, metrics_clone).await;
        });
    }
    
    let addr: std::net::SocketAddr = "127.0.0.1:8080".parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let state = state.clone();
        tokio::spawn(async move {
            let service = service_fn(move |req| handle(req, state.clone()));
            if let Err(err) = http1::Builder::new().serve_connection(io, service).await {
                tracing::error!(error = %err, "connection error");
            }
        });
    }
}

type Snapshot = GatewaySnapshot<CompiledRouter, RequestValidator>;
type HyperClient = hyper_util::client::legacy::Client<
    hyper_util::client::legacy::connect::HttpConnector,
    http_body_util::Full<Bytes>,
>;

struct AppState {
    snapshot: ArcSwap<Snapshot>,
    client: HyperClient,
    metrics: gateway_observe::Metrics,
}

impl AppState {
    fn apply_snapshot(&self, snapshot: Snapshot) {
        self.snapshot.store(Arc::new(snapshot));
    }
}

async fn handle(
    req: Request<Incoming>,
    state: Arc<AppState>,
) -> Result<Response<http_body_util::Full<Bytes>>, Infallible> {
    let result = handle_inner(req, &state).await;
    let response = match result {
        Ok(resp) => {
            let (parts, body) = resp.into_parts();
            Response::from_parts(parts, http_body_util::Full::new(body))
        }
        Err(err) => {
            let resp = error_response(err);
            let (parts, body) = resp.into_parts();
            Response::from_parts(parts, http_body_util::Full::new(body))
        }
    };
    Ok(response)
}

async fn handle_inner(
    req: Request<Incoming>,
    state: &AppState,
) -> Result<Response<Bytes>, anyhow::Error> {
    let snapshot = state.snapshot.load();
    let gateway_req = to_gateway_request(req).await?;
    if let Some(resp) = health_response(&gateway_req, &snapshot, &state.metrics) {
        return Ok(resp);
    }
    let route_match = match_route(&snapshot.router, &gateway_req)?;
    let (route, validator) = load_route(&snapshot, route_match.route_id)?;
    if let Some(policy) = &route.rollout {
        let key = rollout_key(&gateway_req);
        let allowed = rollout_allows(policy, &key);
        if !allowed && !policy.shadow {
            return Ok(not_found_response());
        }
        if !allowed && policy.shadow {
            tracing::info!(
                route_id = %route.route_id.0,
                "shadow rollout hit"
            );
        }
    }
    let mut ctx = build_context(route, route_match, &gateway_req);
    let chain = build_chain(validator.clone());
    let mut gateway_req = gateway_req;
    let outcome = chain.run_request(&mut ctx, &mut gateway_req).await?;
    let response = match outcome {
        FilterOutcome::Respond(resp) => resp,
        FilterOutcome::Continue(executed) => {
            let upstream = proxy_request(state, &snapshot, route.route_id, gateway_req).await?;
            let mut resp = upstream;
            chain.run_response(&mut ctx, &mut resp, executed).await?;
            resp
        }
    };
    let duration = ctx.start_instant.elapsed().as_secs_f64();
    state.metrics.record_request(
        &route.route_id.0.to_string(),
        response.status().as_u16(),
        duration,
    );
    Ok(response)
}

fn build_chain(validator: RequestValidator) -> FilterChain {
    let filters: Vec<Arc<dyn gateway_filters::Filter>> = vec![
        Arc::new(RequestIdFilter),
        Arc::new(AccessLogFilter),
        Arc::new(OpenApiValidationFilter { validator }),
    ];
    FilterChain::new(filters)
}

fn build_context(
    route: &gateway_core::CompiledRoute,
    route_match: gateway_router::RouteMatch,
    req: &HttpRequest,
) -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::new_v4(),
        route_id: route.route_id,
        spec_id: route.spec_id,
        operation_id: route.operation_id.clone(),
        start_instant: Instant::now(),
        original_path: req.uri().path().to_string(),
        path_params: route_match.path_params,
        attributes: HashMap::new(),
    }
}

async fn proxy_request(
    _state: &AppState,
    snapshot: &Snapshot,
    route_id: RouteId,
    req: HttpRequest,
) -> Result<HttpResponse, anyhow::Error> {
    let route = snapshot
        .route_table
        .get(&route_id)
        .ok_or_else(|| anyhow::anyhow!("missing route"))?;
    let upstreams = UpstreamManager::from_compiled(&snapshot.upstreams);
    let pool = upstreams
        .pool(route.upstream_id)
        .ok_or_else(|| anyhow::anyhow!("upstream missing"))?;

    let retry_policy = gateway_proxy::RetryPolicy {
        max_attempts: 3,
        base_delay_ms: 100,
        max_delay_ms: 1000,
        retry_statuses: vec![502, 503, 504],
        retry_on_connect_error: true,
    };

    let mut last_error = None;
    for attempt in 0..retry_policy.max_attempts {
        let lease = pool
            .select_target_with_lease(None)
            .ok_or_else(|| anyhow::anyhow!("no upstream targets"))?;
        let target = lease.target();
        if !is_safe_target(&target.url) {
            return Err(anyhow::anyhow!("unsafe upstream target"));
        }
        let (upstream_uri, host) = build_upstream_uri(target.url.as_str(), req.uri())?;
        let upstream_req = rebuild_request(&req, upstream_uri, host)?;

        let connect_timeout = Duration::from_millis(route.timeouts.connect_timeout_ms);
        let request_timeout = Duration::from_millis(route.timeouts.request_timeout_ms);

        let client = create_client_with_timeout(connect_timeout);
        let request_future = client.request(upstream_req);

        match tokio::time::timeout(request_timeout, request_future).await {
            Ok(Ok(resp)) => {
                let gateway_resp = to_gateway_response(resp).await?;
                let status = gateway_resp.status().as_u16();
                pool.record_result(&target.url, status < 500);
                if !retry_policy.should_retry_status(status)
                    || attempt == retry_policy.max_attempts - 1
                {
                    return Ok(gateway_resp);
                }
                last_error = Some(anyhow::anyhow!("retryable status: {}", status));
            }
            Ok(Err(err)) => {
                pool.record_result(&target.url, false);
                if !retry_policy.retry_on_connect_error || attempt == retry_policy.max_attempts - 1
                {
                    return Err(anyhow::anyhow!("request failed: {}", err));
                }
                last_error = Some(anyhow::anyhow!("connection error: {}", err));
            }
            Err(_) => {
                pool.record_result(&target.url, false);
                if attempt == retry_policy.max_attempts - 1 {
                    return Err(anyhow::anyhow!("request timeout"));
                }
                last_error = Some(anyhow::anyhow!("request timeout"));
            }
        }

        if attempt < retry_policy.max_attempts - 1 {
            let delay = retry_policy.next_delay(attempt);
            tokio::time::sleep(delay).await;
        }
    }

    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("max retries exceeded")))
}

fn create_client_with_timeout(connect_timeout: Duration) -> HyperClient {
    use hyper_util::client::legacy::connect::HttpConnector;
    use hyper::service::Service;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::future::Future;
    
    struct TimeoutConnector<C> {
        inner: C,
        timeout: Duration,
    }
    
    impl<C> Service<hyper::Uri> for TimeoutConnector<C>
    where
        C: Service<hyper::Uri> + Send + 'static,
        C::Response: Send + 'static,
        C::Future: Send + 'static,
        C::Error: From<std::io::Error> + Send + 'static,
    {
        type Response = C::Response;
        type Error = C::Error;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
        
        fn call(&self, req: hyper::Uri) -> Self::Future {
            let future = self.inner.call(req);
            let timeout = self.timeout;
            Box::pin(async move {
                tokio::time::timeout(timeout, future)
                    .await
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "connection timeout",
                        )
                    })?
            })
        }
        
        fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }
    }
    
    let inner_connector = HttpConnector::new();
    let connector = TimeoutConnector {
        inner: inner_connector,
        timeout: connect_timeout,
    };
    hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build(connector)
}

fn build_upstream_uri(base: &str, uri: &http::Uri) -> Result<(http::Uri, Option<String>), anyhow::Error> {
    let path = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
    let base = base.trim_end_matches('/');
    let combined: http::Uri = format!("{}{}", base, path)
        .parse()
        .map_err(|e| anyhow::anyhow!("failed to parse upstream URI '{}': {}", format!("{}{}", base, path), e))?;
    let host = combined.host().map(|value| value.to_string());
    Ok((combined, host))
}

async fn to_gateway_request(req: Request<Incoming>) -> Result<HttpRequest, anyhow::Error> {
    let (parts, body) = req.into_parts();
    let body = body.collect().await?.to_bytes();
    let mut builder = Request::builder()
        .method(parts.method)
        .uri(parts.uri)
        .version(parts.version);
    for (key, value) in parts.headers.iter() {
        builder = builder.header(key, value);
    }
    Ok(builder.body(body)?)
}

fn rebuild_request(
    req: &HttpRequest,
    uri: http::Uri,
    host: Option<String>,
) -> Result<Request<http_body_util::Full<Bytes>>, anyhow::Error> {
    let mut builder = Request::builder()
        .method(req.method().clone())
        .uri(uri)
        .version(req.version());
    for (key, value) in req.headers() {
        if is_hop_header(key) {
            continue;
        }
        builder = builder.header(key, value);
    }
    if let Some(host) = host {
        builder = builder.header("host", host);
    }
    let body_bytes = req.body().clone();
    let body = http_body_util::Full::new(body_bytes);
    Ok(builder.body(body)?)
}

async fn to_gateway_response(resp: Response<Incoming>) -> Result<HttpResponse, anyhow::Error> {
    let (parts, body) = resp.into_parts();
    let body = body.collect().await?.to_bytes();
    let mut builder = Response::builder()
        .status(parts.status)
        .version(parts.version);
    for (key, value) in parts.headers.iter() {
        if is_hop_header(key) {
            continue;
        }
        builder = builder.header(key, value);
    }
    Ok(builder.body(body)?)
}

fn match_route(
    router: &CompiledRouter,
    req: &HttpRequest,
) -> Result<gateway_router::RouteMatch, anyhow::Error> {
    let host = req
        .headers()
        .get("host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let method = HttpMethod::from(req.method());
    router
        .match_route(host, &method, req.uri().path())
        .ok_or_else(|| anyhow::anyhow!("route not found"))
}

fn health_response(
    req: &HttpRequest,
    snapshot: &Snapshot,
    metrics: &gateway_observe::Metrics,
) -> Option<Response<Bytes>> {
    let path = req.uri().path();
    if path == "/healthz" {
        return Some(Response::new(Bytes::from("ok")));
    }
    if path == "/readyz" {
        let ready = !snapshot.route_table.is_empty();
        let status = if ready {
            http::StatusCode::OK
        } else {
            http::StatusCode::SERVICE_UNAVAILABLE
        };
        let body = if ready {
            Bytes::from("ready")
        } else {
            Bytes::from("not ready")
        };
        let mut resp = Response::new(body);
        *resp.status_mut() = status;
        return Some(resp);
    }
    if path == "/metrics" {
        match metrics.render() {
            Ok(metrics_text) => {
                let mut resp = Response::new(Bytes::from(metrics_text));
                resp.headers_mut().insert(
                    http::header::CONTENT_TYPE,
                    http::HeaderValue::from_static("text/plain; version=0.0.4"),
                );
                return Some(resp);
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to render metrics");
                let mut resp = Response::new(Bytes::from("error"));
                *resp.status_mut() = http::StatusCode::INTERNAL_SERVER_ERROR;
                return Some(resp);
            }
        }
    }
    None
}

fn load_route<'a>(
    snapshot: &'a Snapshot,
    route_id: RouteId,
) -> Result<(&'a gateway_core::CompiledRoute, &'a RequestValidator), anyhow::Error> {
    let route = snapshot
        .route_table
        .get(&route_id)
        .ok_or_else(|| anyhow::anyhow!("route missing"))?;
    let validator = snapshot
        .validators
        .by_route
        .get(&route_id)
        .ok_or_else(|| anyhow::anyhow!("validator missing"))?;
    Ok((route, validator))
}

fn error_response(err: anyhow::Error) -> Response<Bytes> {
    let body = Bytes::from(err.to_string());
    let mut resp = Response::new(body);
    *resp.status_mut() = http::StatusCode::BAD_GATEWAY;
    resp
}

fn not_found_response() -> Response<Bytes> {
    let mut resp = Response::new(Bytes::from("not found"));
    *resp.status_mut() = http::StatusCode::NOT_FOUND;
    resp
}

fn rollout_key(req: &HttpRequest) -> String {
    let host = req
        .headers()
        .get("host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    format!("{}:{}:{}", host, req.method(), req.uri().path())
}

fn rollout_allows(policy: &gateway_core::RolloutPolicy, key: &str) -> bool {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(key, &mut hasher);
    let bucket = hasher.finish() % 100;
    bucket < policy.percentage as u64
}

fn is_hop_header(name: &http::HeaderName) -> bool {
    matches!(
        name.as_str().to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn is_safe_target(url: &str) -> bool {
    use std::net::{IpAddr, ToSocketAddrs};
    
    let Ok(uri) = url.parse::<http::Uri>() else {
        return false;
    };
    let Some(host) = uri.host() else {
        return false;
    };
    
    // Resolve host to IP address
    let ip_addr = if let Ok(addr) = host.parse::<IpAddr>() {
        addr
    } else {
        // Try to resolve hostname
        let socket_addr = format!("{}:0", host).to_socket_addrs();
        match socket_addr {
            Ok(mut addrs) => {
                if let Some(addr) = addrs.next() {
                    addr.ip()
                } else {
                    return false;
                }
            }
            Err(_) => return false,
        }
    };
    
    // Check loopback addresses
    if ip_addr.is_loopback() {
        return false;
    }
    
    // Check IPv4 private ranges
    if let IpAddr::V4(ipv4) = ip_addr {
        use ipnet::Ipv4Net;
        let private_ranges = [
            Ipv4Net::new("10.0.0.0".parse().unwrap(), 8).unwrap(),
            Ipv4Net::new("172.16.0.0".parse().unwrap(), 12).unwrap(),
            Ipv4Net::new("192.168.0.0".parse().unwrap(), 16).unwrap(),
            Ipv4Net::new("169.254.0.0".parse().unwrap(), 16).unwrap(),
        ];
        for range in &private_ranges {
            if range.contains(&ipv4) {
                return false;
            }
        }
    }
    
    // Check IPv6 ULA and loopback
    if let IpAddr::V6(ipv6) = ip_addr {
        use ipnet::Ipv6Net;
        // Check IPv6 ULA (fc00::/7)
        let ula_range = Ipv6Net::new("fc00::".parse().unwrap(), 7).unwrap();
        if ula_range.contains(&ipv6) {
            return false;
        }
        // Check IPv6 loopback
        if ipv6.is_loopback() {
            return false;
        }
        // Check IPv4-mapped IPv6 addresses (::ffff:127.0.0.1)
        if let Some(ipv4_mapped) = ipv6.to_ipv4_mapped() {
            if ipv4_mapped.is_loopback() {
                return false;
            }
            // Check if mapped IPv4 is in private ranges
            use ipnet::Ipv4Net;
            let private_ranges = [
                Ipv4Net::new("10.0.0.0".parse().unwrap(), 8).unwrap(),
                Ipv4Net::new("172.16.0.0".parse().unwrap(), 12).unwrap(),
                Ipv4Net::new("192.168.0.0".parse().unwrap(), 16).unwrap(),
                Ipv4Net::new("169.254.0.0".parse().unwrap(), 16).unwrap(),
            ];
            for range in &private_ranges {
                if range.contains(&ipv4_mapped) {
                    return false;
                }
            }
        }
    }
    
    true
}

fn default_client() -> HyperClient {
    let connector = hyper_util::client::legacy::connect::HttpConnector::new();
    hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build(connector)
}

async fn snapshot_task(
    cp_endpoint: String,
    state: Arc<AppState>,
    metrics: gateway_observe::Metrics,
) {
    let mut backoff_ms = 1000u64;
    loop {
        match snapshot_task_inner(&cp_endpoint, &state, &metrics).await {
            Ok(()) => {
                backoff_ms = 1000;
                tracing::info!("snapshot stream ended, reconnecting");
            }
            Err(err) => {
                tracing::error!(error = %err, "snapshot task error, retrying");
                tokio::time::sleep(tokio::time::Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(30000);
            }
        }
    }
}

async fn snapshot_task_inner(
    cp_endpoint: &str,
    state: &Arc<AppState>,
    metrics: &gateway_observe::Metrics,
) -> Result<(), anyhow::Error> {
    let (client, mut stream) = protocol::SnapshotClient::connect(cp_endpoint.to_string()).await?;
    tracing::info!("connected to control plane");

    while let Some(snapshot_msg) = stream.next().await {
        let version_id = snapshot_msg.version_id;
        match deserialize_and_apply_snapshot(snapshot_msg, state, metrics).await {
            Ok(_) => {
                client.ack(version_id, true, None).await?;
                tracing::info!(version_id = %version_id.0, "snapshot applied");
            }
            Err(err) => {
                client.ack(version_id, false, Some(err.to_string())).await?;
                tracing::error!(version_id = %version_id.0, error = %err, "failed to apply snapshot");
            }
        }
    }
    Ok(())
}

#[derive(Debug, serde::Deserialize)]
struct SnapshotData {
    version_id: gateway_core::ConfigVersionId,
    published_at_unix_ms: i64,
    routes: Vec<RouteIR>,
    route_table: HashMap<RouteId, CompiledRoute>,
    upstreams: HashMap<UpstreamId, CompiledUpstream>,
    policy_graph: PolicyGraph,
}

async fn deserialize_and_apply_snapshot(
    snapshot_msg: protocol::SnapshotMessage,
    state: &Arc<AppState>,
    metrics: &gateway_observe::Metrics,
) -> Result<gateway_core::ConfigVersionId, anyhow::Error> {
    // Validate checksum before deserializing
    use sha2::{Sha256, Digest};
    let mut hasher = Sha256::new();
    hasher.update(&snapshot_msg.payload);
    let computed_checksum = hex::encode(hasher.finalize());
    
    if computed_checksum != snapshot_msg.checksum {
        return Err(anyhow::anyhow!(
            "checksum mismatch: expected {}, got {}",
            snapshot_msg.checksum,
            computed_checksum
        ));
    }
    
    let data: SnapshotData = serde_json::from_slice(&snapshot_msg.payload)?;
    let mut router = CompiledRouter::new();
    let mut validators = HashMap::new();

    for route in &data.routes {
        let validator =
            gateway_validate::schema::compile_request_validator(&route.request_validation);
        validators.insert(route.route_id, validator);
        router.insert_route(
            &route.hostnames,
            route.method.clone(),
            &route.path_template,
            route.route_id,
            route.priority,
        );
    }

    let snapshot = GatewaySnapshot {
        version_id: data.version_id,
        published_at_unix_ms: data.published_at_unix_ms,
        router,
        route_table: data.route_table,
        upstreams: data.upstreams,
        policy_graph: data.policy_graph,
        validators: gateway_core::ValidatorStore {
            by_route: validators,
        },
    };

    state.apply_snapshot(snapshot);
    metrics.set_config_version(&data.version_id.0.to_string());

    Ok(data.version_id)
}

fn default_snapshot() -> Arc<Snapshot> {
    Arc::new(GatewaySnapshot {
        version_id: gateway_core::ConfigVersionId(uuid::Uuid::nil()),
        published_at_unix_ms: 0,
        router: CompiledRouter::new(),
        route_table: HashMap::new(),
        upstreams: HashMap::new(),
        policy_graph: gateway_core::PolicyGraph {
            global_chain: gateway_core::FilterChainRef(gateway_core::FilterChainId(
                uuid::Uuid::nil(),
            )),
            per_route: HashMap::new(),
        },
        validators: gateway_core::ValidatorStore {
            by_route: HashMap::new(),
        },
    })
}
