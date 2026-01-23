use std::collections::HashMap;

use gateway_core::{
    CompiledRoute, CompiledUpstream, ConfigVersionId, FilterChainId, FilterChainRef,
    GatewaySnapshot, HttpMethod, PathRewriteCompiled, PathRewriteKind, PolicyGraph,
    RequestValidationIR, RouteIR, RouteId, RouteTimeouts, SpecId, UpstreamId, UpstreamRef,
    UpstreamTarget, ValidationRef,
};
use gateway_router::CompiledRouter;
use gateway_validate::schema::{RequestValidator, compile_request_validator};
use openapiv3::OpenAPI;
use uuid::Uuid;

pub struct CompilationInput {
    pub spec_id: SpecId,
    pub upstream_id: UpstreamId,
    pub hostnames: Vec<String>,
    pub base_path: String,
    pub version_id: ConfigVersionId,
    pub targets: Vec<UpstreamTarget>,
}

pub struct CompilationOutput {
    pub snapshot: GatewaySnapshot<CompiledRouter, RequestValidator>,
    pub routes: Vec<RouteIR>,
}

pub fn compile_openapi(doc: &OpenAPI, input: &CompilationInput) -> CompilationOutput {
    let mut router = CompiledRouter::new();
    let mut route_table = HashMap::new();
    let mut validators = HashMap::new();
    let mut routes = Vec::new();

    for (path, item) in doc.paths.iter() {
        let path_item = match item {
            openapiv3::ReferenceOr::Item(item) => item,
            _ => continue,
        };
        for (method, op) in method_ops(path_item) {
            let route_id = RouteId(Uuid::new_v4());
            let path_template = format!("{}{}", input.base_path, path);
            let validation = default_validation();
            let route_ir = RouteIR {
                route_id,
                spec_id: input.spec_id,
                operation_id: op
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| format!("{}_{}", method_string(&method), path)),
                hostnames: input.hostnames.clone(),
                method: method.clone(),
                path_template: path_template.clone(),
                priority: 0,
                upstream: UpstreamRef {
                    upstream_id: input.upstream_id,
                    base_path: input.base_path.clone(),
                    rewrite: gateway_core::PathRewriteIR::None,
                },
                policies: Vec::new(),
                request_validation: validation.clone(),
            };
            let compiled = compile_request_validator(&validation);
            validators.insert(route_id, compiled);
            router.insert_route(
                &input.hostnames,
                method.clone(),
                &path_template,
                route_id,
                0,
            );
            let compiled_route = CompiledRoute {
                route_id,
                spec_id: input.spec_id,
                operation_id: route_ir.operation_id.clone(),
                upstream_id: input.upstream_id,
                upstream_base_path: input.base_path.clone(),
                rewrite: PathRewriteCompiled {
                    kind: PathRewriteKind::None,
                    from: None,
                    to: None,
                    pattern: None,
                    replace: None,
                },
                chain: FilterChainRef(FilterChainId(Uuid::nil())),
                validation_ref: ValidationRef { route_id },
                rollout: None,
                timeouts: RouteTimeouts {
                    connect_timeout_ms: 1000,
                    request_timeout_ms: 30000,
                    idle_timeout_ms: 60000,
                },
            };
            route_table.insert(route_id, compiled_route);
            routes.push(route_ir);
        }
    }

    if input.targets.is_empty() {
        return CompilationOutput {
            snapshot: GatewaySnapshot {
                version_id: input.version_id,
                published_at_unix_ms: chrono::Utc::now().timestamp_millis(),
                router: CompiledRouter::new(),
                route_table: HashMap::new(),
                upstreams: HashMap::new(),
                policy_graph: PolicyGraph {
                    global_chain: FilterChainRef(FilterChainId(Uuid::nil())),
                    per_route: HashMap::new(),
                },
                validators: gateway_core::ValidatorStore {
                    by_route: HashMap::new(),
                },
            },
            routes: Vec::new(),
        };
    }

    let upstreams = HashMap::from([(
        input.upstream_id,
        CompiledUpstream {
            upstream_id: input.upstream_id,
            targets: input.targets.clone(),
            lb_policy: gateway_core::LoadBalancingPolicy::RoundRobin,
            health_policy: gateway_core::HealthPolicy {
                active: true,
                passive: true,
                consecutive_failures: 3,
                error_rate_threshold: 0.5,
            },
            tls_policy: gateway_core::TlsPolicy {
                enabled: false,
                ca_bundle_path: None,
                client_cert_path: None,
                client_key_path: None,
            },
        },
    )]);

    let snapshot = GatewaySnapshot {
        version_id: input.version_id,
        published_at_unix_ms: chrono::Utc::now().timestamp_millis(),
        router,
        route_table,
        upstreams,
        policy_graph: PolicyGraph {
            global_chain: FilterChainRef(FilterChainId(Uuid::nil())),
            per_route: HashMap::new(),
        },
        validators: gateway_core::ValidatorStore {
            by_route: validators,
        },
    };

    CompilationOutput { snapshot, routes }
}

/// Extracts HTTP method operations from an OpenAPI PathItem.
///
/// Supported methods: GET, POST, PUT, PATCH, DELETE
///
/// Note: HEAD, OPTIONS, TRACE, and CONNECT operations are not currently
/// supported. If an OpenAPI spec contains these methods, they will be
/// ignored and no routes will be generated for them.
fn method_ops(item: &openapiv3::PathItem) -> Vec<(HttpMethod, &openapiv3::Operation)> {
    let mut ops = Vec::new();
    if let Some(op) = item.get.as_ref() {
        ops.push((HttpMethod::Get, op));
    }
    if let Some(op) = item.post.as_ref() {
        ops.push((HttpMethod::Post, op));
    }
    if let Some(op) = item.put.as_ref() {
        ops.push((HttpMethod::Put, op));
    }
    if let Some(op) = item.patch.as_ref() {
        ops.push((HttpMethod::Patch, op));
    }
    if let Some(op) = item.delete.as_ref() {
        ops.push((HttpMethod::Delete, op));
    }
    ops
}

fn method_string(method: &HttpMethod) -> &'static str {
    match method {
        HttpMethod::Get => "get",
        HttpMethod::Post => "post",
        HttpMethod::Put => "put",
        HttpMethod::Patch => "patch",
        HttpMethod::Delete => "delete",
        HttpMethod::Head => "head",
        HttpMethod::Options => "options",
        HttpMethod::Trace => "trace",
        HttpMethod::Connect => "connect",
        HttpMethod::Other(_) => "other",
    }
}

fn default_validation() -> RequestValidationIR {
    RequestValidationIR {
        allow_unknown_query: true,
        allow_unknown_headers: true,
        max_body_bytes: 1024 * 1024,
        content_types: vec!["application/json".to_string()],
        path_params: Vec::new(),
        query_params: Vec::new(),
        header_params: Vec::new(),
        body: None,
    }
}
