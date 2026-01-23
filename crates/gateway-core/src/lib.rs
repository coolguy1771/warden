#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use http::Method;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const CRATE_NAME: &str = "gateway-core";

pub type Id = Uuid;

macro_rules! id_type {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
        pub struct $name(pub Id);
    };
}

id_type!(RouteId);
id_type!(SpecId);
id_type!(UpstreamId);
id_type!(PolicyId);
id_type!(ConfigVersionId);
id_type!(FilterChainId);

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct FilterChainRef(pub FilterChainId);

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum HttpMethod {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
    Trace,
    Connect,
    Other(String),
}

impl From<&Method> for HttpMethod {
    fn from(method: &Method) -> Self {
        match *method {
            Method::GET => Self::Get,
            Method::POST => Self::Post,
            Method::PUT => Self::Put,
            Method::PATCH => Self::Patch,
            Method::DELETE => Self::Delete,
            Method::HEAD => Self::Head,
            Method::OPTIONS => Self::Options,
            Method::TRACE => Self::Trace,
            Method::CONNECT => Self::Connect,
            _ => Self::Other(method.as_str().to_string()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RouteIR {
    pub route_id: RouteId,
    pub spec_id: SpecId,
    pub operation_id: String,
    pub hostnames: Vec<String>,
    pub method: HttpMethod,
    pub path_template: String,
    pub priority: i32,
    pub upstream: UpstreamRef,
    pub policies: Vec<PolicyBindingIR>,
    pub request_validation: RequestValidationIR,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpstreamRef {
    pub upstream_id: UpstreamId,
    pub base_path: String,
    pub rewrite: PathRewriteIR,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PathRewriteIR {
    None,
    Prefix { from: String, to: String },
    Regex { pattern: String, replace: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PolicyBindingIR {
    pub policy_id: PolicyId,
    pub config: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestValidationIR {
    pub allow_unknown_query: bool,
    pub allow_unknown_headers: bool,
    pub max_body_bytes: usize,
    pub content_types: Vec<String>,
    pub path_params: Vec<ParamSchemaIR>,
    pub query_params: Vec<ParamSchemaIR>,
    pub header_params: Vec<ParamSchemaIR>,
    pub body: Option<BodySchemaIR>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParamSchemaIR {
    pub name: String,
    pub required: bool,
    pub schema: SchemaIR,
    pub style: ParamStyle,
    pub explode: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ParamStyle {
    Form,
    Simple,
    SpaceDelimited,
    PipeDelimited,
    DeepObject,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BodySchemaIR {
    pub schema: SchemaIR,
    pub additional_properties: AdditionalPropsPolicy,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AdditionalPropsPolicy {
    Allow,
    Deny,
    AllowWithSchema(Box<SchemaIR>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SchemaIR {
    Null,
    Bool,
    Int {
        min: Option<i64>,
        max: Option<i64>,
    },
    Num {
        min: Option<f64>,
        max: Option<f64>,
    },
    Str {
        min_len: Option<usize>,
        max_len: Option<usize>,
        pattern: Option<String>,
    },
    Uuid,
    DateTime,
    Array {
        items: Box<SchemaIR>,
        min_items: Option<usize>,
        max_items: Option<usize>,
    },
    Object {
        required: Vec<String>,
        props: BTreeMap<String, SchemaIR>,
        additional: AdditionalPropsPolicy,
    },
    OneOf(Vec<SchemaIR>),
    AnyOf(Vec<SchemaIR>),
    AllOf(Vec<SchemaIR>),
    Enum(Vec<serde_json::Value>),
}

#[derive(Clone, Debug)]
pub struct RequestContext {
    pub request_id: Uuid,
    pub route_id: RouteId,
    pub spec_id: SpecId,
    pub operation_id: String,
    pub start_instant: Instant,
    pub original_path: String,
    pub path_params: HashMap<String, String>,
    pub attributes: HashMap<String, serde_json::Value>,
}

pub struct GatewaySnapshot<R, V> {
    pub version_id: ConfigVersionId,
    pub published_at_unix_ms: i64,
    pub router: R,
    pub route_table: HashMap<RouteId, CompiledRoute>,
    pub upstreams: HashMap<UpstreamId, CompiledUpstream>,
    pub policy_graph: PolicyGraph,
    pub validators: ValidatorStore<V>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompiledRoute {
    pub route_id: RouteId,
    pub spec_id: SpecId,
    pub operation_id: String,
    pub upstream_id: UpstreamId,
    pub upstream_base_path: String,
    pub rewrite: PathRewriteCompiled,
    pub chain: FilterChainRef,
    pub validation_ref: ValidationRef,
    pub rollout: Option<RolloutPolicy>,
    pub timeouts: RouteTimeouts,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompiledUpstream {
    pub upstream_id: UpstreamId,
    pub targets: Vec<UpstreamTarget>,
    pub lb_policy: LoadBalancingPolicy,
    pub health_policy: HealthPolicy,
    pub tls_policy: TlsPolicy,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpstreamTarget {
    pub url: String,
    pub weight: u32,
    pub metadata: HashMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum LoadBalancingPolicy {
    RoundRobin,
    WeightedRoundRobin,
    LeastConnections,
    RingHash,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HealthPolicy {
    pub active: bool,
    pub passive: bool,
    pub consecutive_failures: u32,
    pub error_rate_threshold: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TlsPolicy {
    pub enabled: bool,
    pub ca_bundle_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PathRewriteCompiled {
    pub kind: PathRewriteKind,
    pub from: Option<String>,
    pub to: Option<String>,
    pub pattern: Option<String>,
    pub replace: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PathRewriteKind {
    None,
    Prefix,
    Regex,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationRef {
    pub route_id: RouteId,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RouteTimeouts {
    pub connect_timeout_ms: u64,
    pub request_timeout_ms: u64,
    pub idle_timeout_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutPolicy {
    pub percentage: u8,
    pub shadow: bool,
}

pub struct ValidatorStore<V> {
    pub by_route: HashMap<RouteId, V>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PolicyGraph {
    pub global_chain: FilterChainRef,
    pub per_route: HashMap<RouteId, FilterChainRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationError {
    pub location: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationFailure {
    pub request_id: Uuid,
    pub operation_id: String,
    pub error: String,
    pub details: Vec<ValidationError>,
}
