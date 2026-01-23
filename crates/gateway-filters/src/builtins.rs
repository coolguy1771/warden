use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use gateway_core::{RequestContext, ValidationFailure};
use gateway_validate::schema::RequestValidator;
use gateway_validate::validation::{RequestParts, validate_request};
use http::{HeaderName, HeaderValue, StatusCode, Uri};
use serde_json::json;
use tracing::info;
use url::form_urlencoded;
use uuid::Uuid;

use crate::{Filter, FilterDecision, FilterError, FilterResult, HttpRequest, HttpResponse};

pub struct RequestIdFilter;

#[async_trait]
impl Filter for RequestIdFilter {
    fn name(&self) -> &'static str {
        "request_id"
    }

    async fn on_request(&self, ctx: &mut RequestContext, req: &mut HttpRequest) -> FilterResult {
        let request_id = Uuid::new_v4();
        ctx.request_id = request_id;
        let header = HeaderName::from_static("x-request-id");
        let value = HeaderValue::from_str(&request_id.to_string())
            .map_err(|e| FilterError::Failed(e.to_string()))?;
        req.headers_mut().insert(header, value);
        Ok(FilterDecision::Continue)
    }
}

pub struct AccessLogFilter;

#[async_trait]
impl Filter for AccessLogFilter {
    fn name(&self) -> &'static str {
        "access_log"
    }

    async fn on_request(&self, ctx: &mut RequestContext, req: &mut HttpRequest) -> FilterResult {
        info!(
            request_id = %ctx.request_id,
            route_id = %ctx.route_id.0,
            operation_id = %ctx.operation_id,
            method = %req.method(),
            path = %req.uri().path(),
            "request_start"
        );
        Ok(FilterDecision::Continue)
    }

    async fn on_response(&self, ctx: &mut RequestContext, resp: &mut HttpResponse) -> FilterResult {
        let duration_ms = ctx.start_instant.elapsed().as_millis();
        info!(
            request_id = %ctx.request_id,
            route_id = %ctx.route_id.0,
            operation_id = %ctx.operation_id,
            duration_ms,
            status = %resp.status().as_u16(),
            "request_end"
        );
        Ok(FilterDecision::Continue)
    }
}

pub struct OpenApiValidationFilter {
    pub validator: RequestValidator,
}

#[async_trait]
impl Filter for OpenApiValidationFilter {
    fn name(&self) -> &'static str {
        "openapi_validation"
    }

    async fn on_request(&self, ctx: &mut RequestContext, req: &mut HttpRequest) -> FilterResult {
        let query_params = parse_query(req.uri());
        let headers = to_header_map(req);
        let body = if req.body().is_empty() {
            None
        } else {
            Some(
                serde_json::from_slice(req.body())
                    .map_err(|e| FilterError::Failed(format!("invalid json body: {}", e)))?,
            )
        };
        let parts = RequestParts {
            path_params: &ctx.path_params,
            query_params: &query_params,
            headers: &headers,
            body: body.as_ref(),
        };
        let errors = validate_request(&self.validator, parts);
        if errors.is_empty() {
            return Ok(FilterDecision::Continue);
        }
        let failure = ValidationFailure {
            request_id: ctx.request_id,
            operation_id: ctx.operation_id.clone(),
            error: "validation_failed".to_string(),
            details: errors,
        };
        let resp = json_response(StatusCode::BAD_REQUEST, &failure)?;
        Ok(FilterDecision::Respond(resp))
    }
}

pub struct JwtFilter;

#[async_trait]
impl Filter for JwtFilter {
    fn name(&self) -> &'static str {
        "jwt"
    }

    async fn on_request(&self, _ctx: &mut RequestContext, _req: &mut HttpRequest) -> FilterResult {
        Ok(FilterDecision::Continue)
    }
}

pub struct RateLimitFilter {
    pub max_per_minute: u64,
    state: Arc<Mutex<RateLimitState>>,
}

impl RateLimitFilter {
    pub fn new(max_per_minute: u64) -> Self {
        Self {
            max_per_minute,
            state: Arc::new(Mutex::new(RateLimitState::new())),
        }
    }
}

#[async_trait]
impl Filter for RateLimitFilter {
    fn name(&self) -> &'static str {
        "rate_limit"
    }

    async fn on_request(&self, _ctx: &mut RequestContext, _req: &mut HttpRequest) -> FilterResult {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| FilterError::Failed("lock poisoned".into()))?;
        if guard.allow(self.max_per_minute) {
            return Ok(FilterDecision::Continue);
        }
        let resp = json_response(
            StatusCode::TOO_MANY_REQUESTS,
            &json!({"error": "rate_limited"}),
        )?;
        Ok(FilterDecision::Respond(resp))
    }
}

pub struct CorsFilter {
    pub allow_origin: String,
}

#[async_trait]
impl Filter for CorsFilter {
    fn name(&self) -> &'static str {
        "cors"
    }

    async fn on_request(&self, _ctx: &mut RequestContext, _req: &mut HttpRequest) -> FilterResult {
        Ok(FilterDecision::Continue)
    }

    async fn on_response(
        &self,
        _ctx: &mut RequestContext,
        resp: &mut HttpResponse,
    ) -> FilterResult {
        resp.headers_mut().insert(
            HeaderName::from_static("access-control-allow-origin"),
            HeaderValue::from_str(&self.allow_origin)
                .map_err(|e| FilterError::Failed(e.to_string()))?,
        );
        Ok(FilterDecision::Continue)
    }
}

pub struct HeaderTransformFilter {
    pub add: HashMap<String, String>,
    pub remove: Vec<String>,
}

#[async_trait]
impl Filter for HeaderTransformFilter {
    fn name(&self) -> &'static str {
        "header_transform"
    }

    async fn on_request(&self, _ctx: &mut RequestContext, req: &mut HttpRequest) -> FilterResult {
        for key in &self.remove {
            if let Ok(name) = HeaderName::from_bytes(key.as_bytes()) {
                req.headers_mut().remove(name);
            }
        }
        for (key, value) in &self.add {
            let name = HeaderName::from_bytes(key.as_bytes())
                .map_err(|e| FilterError::Failed(e.to_string()))?;
            let value =
                HeaderValue::from_str(value).map_err(|e| FilterError::Failed(e.to_string()))?;
            req.headers_mut().insert(name, value);
        }
        Ok(FilterDecision::Continue)
    }
}

pub struct PathRewriteFilter {
    pub from_prefix: String,
    pub to_prefix: String,
}

#[async_trait]
impl Filter for PathRewriteFilter {
    fn name(&self) -> &'static str {
        "path_rewrite"
    }

    async fn on_request(&self, _ctx: &mut RequestContext, req: &mut HttpRequest) -> FilterResult {
        let path = req.uri().path().to_string();
        if let Some(rewritten) = path.strip_prefix(&self.from_prefix) {
            let new_path = format!("{}{}", self.to_prefix, rewritten);
            let mut parts = req.uri().clone().into_parts();
            parts.path_and_query = Some(
                http::uri::PathAndQuery::from_maybe_shared(new_path)
                    .map_err(|e| FilterError::Failed(e.to_string()))?,
            );
            let new_uri = Uri::from_parts(parts).map_err(|e| FilterError::Failed(e.to_string()))?;
            *req.uri_mut() = new_uri;
        }
        Ok(FilterDecision::Continue)
    }
}

struct RateLimitState {
    window_start: Instant,
    count: u64,
}

impl RateLimitState {
    fn new() -> Self {
        Self {
            window_start: Instant::now(),
            count: 0,
        }
    }

    fn allow(&mut self, max_per_minute: u64) -> bool {
        if self.window_start.elapsed() > Duration::from_secs(60) {
            self.window_start = Instant::now();
            self.count = 0;
        }
        self.count += 1;
        self.count <= max_per_minute
    }
}

fn parse_query(uri: &Uri) -> HashMap<String, Vec<String>> {
    let mut params: HashMap<String, Vec<String>> = HashMap::new();
    let query = uri.query().unwrap_or("");
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        params
            .entry(key.to_string())
            .or_default()
            .push(value.to_string());
    }
    params
}

fn to_header_map(req: &HttpRequest) -> HashMap<String, String> {
    let mut map: HashMap<String, String> = HashMap::new();
    for (key, value) in req.headers() {
        if let Ok(value) = value.to_str() {
            map.insert(key.as_str().to_ascii_lowercase(), value.to_string());
        }
    }
    map
}

fn json_response<T: serde::Serialize>(
    status: StatusCode,
    payload: &T,
) -> Result<HttpResponse, FilterError> {
    let body = serde_json::to_vec(payload).map_err(|e| FilterError::Failed(e.to_string()))?;
    let mut resp = HttpResponse::new(body.into());
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("application/json"),
    );
    Ok(resp)
}
