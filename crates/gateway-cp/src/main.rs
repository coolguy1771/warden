#![forbid(unsafe_code)]

mod compiler;
mod protocol;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{Request, StatusCode},
    middleware::{self, Next},
    routing::{get, post},
};
use gateway_core::{
    CompiledRoute, CompiledUpstream, ConfigVersionId, PolicyGraph, RouteIR, SpecId, UpstreamId,
    UpstreamTarget,
};
use gateway_store::{
    ConfigVersionRecord, PolicyRecord, RouteRecord, SpecRecord, Storage, UpstreamRecord,
};
use gateway_validate::openapi::{OpenApiDocument, OpenApiError};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<()> {
    gateway_observe::init_tracing("gateway-cp")?;
    let store = Arc::new(MemoryStore::new());
    let broadcaster = protocol::SnapshotBroadcaster::new();
    let app = router(store.clone(), broadcaster.clone());
    let http_addr = std::env::var("CP_HTTP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8081".to_string())
        .parse()
        .map_err(|e| anyhow::anyhow!("failed to parse CP_HTTP_ADDR: {}", e))?;
    tracing::info!(%http_addr, "control plane HTTP listening");

    let grpc_addr: SocketAddr = if let Ok(addr_str) = std::env::var("CP_GRPC_ADDR") {
        addr_str
            .parse()
            .map_err(|e| anyhow::anyhow!("failed to parse CP_GRPC_ADDR: {}", e))?
    } else {
        let port = std::env::var("CP_GRPC_PORT")
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(50051);
        format!("127.0.0.1:{}", port)
            .parse()
            .map_err(|e| anyhow::anyhow!("failed to parse gRPC address: {}", e))?
    };
    let service = protocol::ControlPlaneService::new(broadcaster);
    let grpc_server = tonic::transport::Server::builder()
        .add_service(protocol::proto::control_plane_server::ControlPlaneServer::new(service))
        .serve(grpc_addr);
    tracing::info!(%grpc_addr, "control plane gRPC listening");

    tokio::select! {
        result = axum::serve(tokio::net::TcpListener::bind(http_addr).await?, app) => {
            result?;
        }
        result = grpc_server => {
            result?;
        }
    }
    Ok(())
}

fn router(store: Arc<dyn Storage>, broadcaster: protocol::SnapshotBroadcaster) -> Router {
    Router::new()
        .route("/admin/v1/specs", post(upload_spec))
        .route("/admin/v1/specs/{spec_id}/publish", post(publish_spec))
        .route("/admin/v1/specs/{spec_id}/routes", get(list_routes))
        .route("/admin/v1/specs/{spec_id}/validate", post(validate_spec))
        .route("/admin/v1/config/versions", get(list_versions))
        .route(
            "/admin/v1/config/rollback/{version_id}",
            post(rollback_version),
        )
        .with_state(AppState { store, broadcaster })
        .layer(middleware::from_fn(admin_auth))
}

async fn admin_auth(
    req: Request<axum::body::Body>,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    let token = std::env::var("ADMIN_TOKEN").ok();
    let Some(token) = token else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let header = req
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let expected = format!("Bearer {}", token);
    if header == expected {
        Ok(next.run(req).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

#[derive(Clone)]
struct AppState {
    store: Arc<dyn Storage>,
    broadcaster: protocol::SnapshotBroadcaster,
}

#[derive(Debug, Deserialize)]
struct SpecUpload {
    service_id: String,
    version: String,
    raw_spec: serde_json::Value,
    metadata: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct SpecUploadResponse {
    spec_id: String,
}

#[derive(Debug, Deserialize)]
struct UpstreamTargetInput {
    host: String,
    port: u16,
    #[serde(default)]
    scheme: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PublishRequest {
    hostnames: Vec<String>,
    base_path: Option<String>,
    targets: Option<Vec<UpstreamTargetInput>>,
}

async fn upload_spec(
    State(state): State<AppState>,
    Json(payload): Json<SpecUpload>,
) -> Result<Json<SpecUploadResponse>, ApiError> {
    let spec_id = SpecId(Uuid::new_v4());
    let record = SpecRecord {
        spec_id,
        service_id: payload.service_id,
        version: payload.version,
        raw_spec: payload.raw_spec,
        metadata: payload.metadata,
        created_at_unix_ms: chrono::Utc::now().timestamp_millis(),
    };
    state.store.insert_spec(record).await?;
    Ok(Json(SpecUploadResponse {
        spec_id: spec_id.0.to_string(),
    }))
}

async fn publish_spec(
    State(state): State<AppState>,
    Path(spec_id): Path<String>,
    Json(payload): Json<PublishRequest>,
) -> Result<Json<ConfigVersionResponse>, ApiError> {
    let spec_id = SpecId(Uuid::parse_str(&spec_id)?);
    let spec = state
        .store
        .get_spec(spec_id)
        .await?
        .ok_or_else(|| ApiError::not_found(anyhow::anyhow!("spec not found")))?;
    let doc: openapiv3::OpenAPI = serde_json::from_value(spec.raw_spec)?;
    let upstream_id = UpstreamId(Uuid::new_v4());
    let version_id = ConfigVersionId(Uuid::new_v4());
    let targets = payload
        .targets
        .unwrap_or_default()
        .into_iter()
        .map(|t| {
            let scheme = t.scheme.unwrap_or_else(|| {
                if t.port == 443 {
                    "https".to_string()
                } else {
                    "http".to_string()
                }
            });
            UpstreamTarget {
                url: format!("{}://{}:{}", scheme, t.host, t.port),
                weight: 1,
                metadata: HashMap::new(),
            }
        })
        .collect();
    if targets.is_empty() {
        return Err(ApiError::bad_request(anyhow::anyhow!(
            "no upstream targets provided"
        )));
    }
    let input = compiler::CompilationInput {
        spec_id,
        upstream_id,
        hostnames: payload.hostnames,
        base_path: payload.base_path.unwrap_or_default(),
        version_id,
        targets,
    };
    let output = compiler::compile_openapi(&doc, &input);

    let mut route_records = Vec::new();
    for route in &output.routes {
        let compiled = output
            .snapshot
            .route_table
            .get(&route.route_id)
            .ok_or_else(|| {
                ApiError::internal(anyhow::anyhow!(
                    "compiler consistency error: route {} missing from route_table",
                    route.route_id.0
                ))
            })?;
        route_records.push(RouteRecord {
            route_id: route.route_id.0.to_string(),
            spec_id,
            operation_id: route.operation_id.clone(),
            compiled_route: serde_json::to_value(compiled)?,
        });
    }

    let version_record = ConfigVersionRecord {
        version_id,
        created_at_unix_ms: chrono::Utc::now().timestamp_millis(),
        created_by: "system".to_string(),
        checksum: "pending".to_string(),
        status: "active".to_string(),
    };

    let snapshot_data = SnapshotData {
        version_id,
        published_at_unix_ms: output.snapshot.published_at_unix_ms,
        routes: output.routes.clone(),
        route_table: output.snapshot.route_table.clone(),
        upstreams: output.snapshot.upstreams.clone(),
        policy_graph: output.snapshot.policy_graph.clone(),
    };
    let snapshot_payload = serde_json::to_vec(&snapshot_data)?;

    state
        .store
        .batch_insert_publish(route_records, version_record, snapshot_payload.clone())
        .await?;
    let snapshot_msg = protocol::serialize_snapshot(version_id, snapshot_payload);
    state.broadcaster.publish(snapshot_msg);
    Ok(Json(ConfigVersionResponse {
        version_id: version_id.0.to_string(),
    }))
}

async fn list_routes(
    State(state): State<AppState>,
    Path(spec_id): Path<String>,
    Query(params): Query<PublishRequest>,
) -> Result<Json<Vec<RoutePreview>>, ApiError> {
    let spec_id = SpecId(Uuid::parse_str(&spec_id)?);
    let spec = state
        .store
        .get_spec(spec_id)
        .await?
        .ok_or_else(|| ApiError::not_found(anyhow::anyhow!("spec not found")))?;
    let doc: openapiv3::OpenAPI = serde_json::from_value(spec.raw_spec)?;
    let targets = params
        .targets
        .unwrap_or_default()
        .into_iter()
        .map(|t| {
            let scheme = t.scheme.unwrap_or_else(|| {
                if t.port == 443 {
                    "https".to_string()
                } else {
                    "http".to_string()
                }
            });
            UpstreamTarget {
                url: format!("{}://{}:{}", scheme, t.host, t.port),
                weight: 1,
                metadata: HashMap::new(),
            }
        })
        .collect();
    let input = compiler::CompilationInput {
        spec_id,
        upstream_id: UpstreamId(Uuid::new_v4()),
        hostnames: params.hostnames,
        base_path: params.base_path.unwrap_or_default(),
        version_id: ConfigVersionId(Uuid::new_v4()),
        targets,
    };
    let output = compiler::compile_openapi(&doc, &input);
    let previews = output
        .routes
        .into_iter()
        .map(|route| RoutePreview {
            route_id: route.route_id.0.to_string(),
            method: format!("{:?}", route.method),
            path: route.path_template,
        })
        .collect();
    Ok(Json(previews))
}

async fn validate_spec(
    State(state): State<AppState>,
    Path(spec_id): Path<String>,
) -> Result<Json<ValidationResult>, ApiError> {
    let spec_id = SpecId(Uuid::parse_str(&spec_id)?);
    let spec = state
        .store
        .get_spec(spec_id)
        .await?
        .ok_or_else(|| ApiError::not_found(anyhow::anyhow!("spec not found")))?;
    let raw = serde_json::to_string(&spec.raw_spec)?;
    OpenApiDocument::parse_json(&raw)?;
    Ok(Json(ValidationResult { ok: true }))
}

async fn list_versions(
    State(state): State<AppState>,
) -> Result<Json<Vec<ConfigVersionResponse>>, ApiError> {
    let versions = state.store.list_config_versions().await?;
    let mapped = versions
        .into_iter()
        .map(|v| ConfigVersionResponse {
            version_id: v.version_id.0.to_string(),
        })
        .collect();
    Ok(Json(mapped))
}

async fn rollback_version(
    State(state): State<AppState>,
    Path(version_id): Path<String>,
) -> Result<Json<ValidationResult>, ApiError> {
    let version_id = ConfigVersionId(Uuid::parse_str(&version_id)?);
    
    // Get all versions to find the previous active one
    let versions = state.store.list_config_versions().await?;
    
    // Find the version being rolled back
    let current_version = versions
        .iter()
        .find(|v| v.version_id == version_id)
        .ok_or_else(|| ApiError::not_found(anyhow::anyhow!("version not found")))?;
    
    // Verify the version is active before allowing rollback
    if current_version.status != "active" {
        return Err(ApiError::bad_request(anyhow::anyhow!(
            "version not active: cannot rollback version with status '{}'",
            current_version.status
        )));
    }
    
    // Find the previous active version (most recent active version created before current)
    let previous_active = versions
        .iter()
        .filter(|v| {
            v.status == "active"
                && v.version_id != version_id
                && v.created_at_unix_ms < current_version.created_at_unix_ms
        })
        .max_by_key(|v| v.created_at_unix_ms)
        .ok_or_else(|| {
            ApiError::bad_request(anyhow::anyhow!(
                "no previous active version found to rollback to"
            ))
        })?;
    
    // Get the snapshot for the previous active version
    let snapshot_blob = state
        .store
        .get_snapshot(previous_active.version_id)
        .await?
        .ok_or_else(|| {
            ApiError::not_found(anyhow::anyhow!(
                "snapshot not found for previous active version"
            ))
        })?;
    
    // Mark current version as rolled back
    state
        .store
        .update_config_status(version_id, "rolled_back".to_string())
        .await
        .map_err(|e| {
            if e.to_string().contains("not found") {
                ApiError::not_found(e)
            } else {
                ApiError::from(e)
            }
        })?;
    
    // Broadcast the snapshot to restore the previous configuration
    let snapshot_msg = protocol::serialize_snapshot(previous_active.version_id, snapshot_blob);
    state.broadcaster.publish(snapshot_msg);
    
    Ok(Json(ValidationResult { ok: true }))
}

#[derive(Debug, Serialize)]
struct ConfigVersionResponse {
    version_id: String,
}

#[derive(Debug, Serialize)]
struct RoutePreview {
    route_id: String,
    method: String,
    path: String,
}

#[derive(Debug, Serialize)]
struct ValidationResult {
    ok: bool,
}

#[derive(Debug, Serialize)]
struct SnapshotData {
    version_id: ConfigVersionId,
    published_at_unix_ms: i64,
    routes: Vec<RouteIR>,
    route_table: std::collections::HashMap<gateway_core::RouteId, CompiledRoute>,
    upstreams: std::collections::HashMap<UpstreamId, CompiledUpstream>,
    policy_graph: PolicyGraph,
}

#[derive(Debug)]
struct ApiError(StatusCode, anyhow::Error);

impl ApiError {
    fn not_found(err: anyhow::Error) -> Self {
        Self(StatusCode::NOT_FOUND, err)
    }

    fn bad_request(err: anyhow::Error) -> Self {
        Self(StatusCode::BAD_REQUEST, err)
    }

    fn internal(err: anyhow::Error) -> Self {
        Self(StatusCode::INTERNAL_SERVER_ERROR, err)
    }
}

impl From<uuid::Error> for ApiError {
    fn from(err: uuid::Error) -> Self {
        Self::bad_request(err.into())
    }
}

impl From<serde_json::Error> for ApiError {
    fn from(err: serde_json::Error) -> Self {
        Self::bad_request(err.into())
    }
}

impl From<OpenApiError> for ApiError {
    fn from(err: OpenApiError) -> Self {
        Self::bad_request(err.into())
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(err: anyhow::Error) -> Self {
        Self::internal(err)
    }
}

impl axum::response::IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let body = Json(serde_json::json!({
            "error": self.1.to_string()
        }));
        (self.0, body).into_response()
    }
}

struct MemoryStore {
    specs: Mutex<HashMap<SpecId, SpecRecord>>,
    versions: Mutex<Vec<ConfigVersionRecord>>,
    routes: Mutex<Vec<RouteRecord>>,
    upstreams: Mutex<Vec<UpstreamRecord>>,
    policies: Mutex<Vec<PolicyRecord>>,
    snapshots: Mutex<HashMap<ConfigVersionId, Vec<u8>>>,
}

impl MemoryStore {
    fn new() -> Self {
        Self {
            specs: Mutex::new(HashMap::new()),
            versions: Mutex::new(Vec::new()),
            routes: Mutex::new(Vec::new()),
            upstreams: Mutex::new(Vec::new()),
            policies: Mutex::new(Vec::new()),
            snapshots: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait::async_trait]
impl Storage for MemoryStore {
    async fn insert_spec(&self, record: SpecRecord) -> Result<()> {
        self.specs.lock().await.insert(record.spec_id, record);
        Ok(())
    }

    async fn get_spec(&self, spec_id: SpecId) -> Result<Option<SpecRecord>> {
        Ok(self.specs.lock().await.get(&spec_id).cloned())
    }

    async fn list_config_versions(&self) -> Result<Vec<ConfigVersionRecord>> {
        Ok(self.versions.lock().await.clone())
    }

    async fn insert_route(&self, record: RouteRecord) -> Result<()> {
        self.routes.lock().await.push(record);
        Ok(())
    }

    async fn list_routes_by_spec(&self, spec_id: SpecId) -> Result<Vec<RouteRecord>> {
        let routes = self.routes.lock().await;
        Ok(routes
            .iter()
            .filter(|route| route.spec_id == spec_id)
            .cloned()
            .collect())
    }

    async fn insert_upstream(&self, record: UpstreamRecord) -> Result<()> {
        self.upstreams.lock().await.push(record);
        Ok(())
    }

    async fn list_upstreams(&self) -> Result<Vec<UpstreamRecord>> {
        Ok(self.upstreams.lock().await.clone())
    }

    async fn insert_policy(&self, record: PolicyRecord) -> Result<()> {
        self.policies.lock().await.push(record);
        Ok(())
    }

    async fn list_policies(&self) -> Result<Vec<PolicyRecord>> {
        Ok(self.policies.lock().await.clone())
    }

    async fn insert_config_version(&self, record: ConfigVersionRecord) -> Result<()> {
        self.versions.lock().await.push(record);
        Ok(())
    }

    async fn update_config_status(
        &self,
        version_id: ConfigVersionId,
        status: String,
    ) -> Result<()> {
        let mut versions = self.versions.lock().await;
        let record = versions
            .iter_mut()
            .find(|v| v.version_id == version_id)
            .ok_or_else(|| anyhow::anyhow!("config version not found"))?;
        record.status = status;
        Ok(())
    }

    async fn insert_snapshot(&self, version_id: ConfigVersionId, blob: Vec<u8>) -> Result<()> {
        self.snapshots.lock().await.insert(version_id, blob);
        Ok(())
    }

    async fn get_snapshot(&self, version_id: ConfigVersionId) -> Result<Option<Vec<u8>>> {
        Ok(self.snapshots.lock().await.get(&version_id).cloned())
    }

    /// Insert routes, config version, and snapshot.
    ///
    /// # Non-atomicity Warning
    ///
    /// This in-memory implementation is **not atomic**. It acquires three separate
    /// async mutexes sequentially (`routes`, `versions`, `snapshots`) and may leave
    /// partial state if a panic or cancellation occurs between acquisitions.
    ///
    /// Lock acquisition order: routes -> versions -> snapshots
    ///
    /// Transactional guarantees are not provided by this in-memory store. Callers or
    /// alternative Storage implementors should provide their own atomicity if required.
    async fn batch_insert_publish(
        &self,
        routes: Vec<RouteRecord>,
        version: ConfigVersionRecord,
        snapshot_blob: Vec<u8>,
    ) -> Result<()> {
        // Lock order: routes -> versions -> snapshots (always acquire in this order)
        let mut routes_guard = self.routes.lock().await;
        let mut versions_guard = self.versions.lock().await;
        let mut snapshots_guard = self.snapshots.lock().await;

        let version_id = version.version_id;
        routes_guard.extend(routes);
        versions_guard.push(version);
        snapshots_guard.insert(version_id, snapshot_blob);

        Ok(())
    }
}
