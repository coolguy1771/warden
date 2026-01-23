#![forbid(unsafe_code)]

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use gateway_core::RequestContext;
use http::{Request, Response};
use thiserror::Error;

pub const CRATE_NAME: &str = "gateway-filters";

pub type HttpRequest = Request<Bytes>;
pub type HttpResponse = Response<Bytes>;

pub mod builtins;

#[async_trait]
pub trait Filter: Send + Sync {
    fn name(&self) -> &'static str;

    async fn on_request(&self, ctx: &mut RequestContext, req: &mut HttpRequest) -> FilterResult;

    async fn on_response(&self, ctx: &mut RequestContext, resp: &mut HttpResponse) -> FilterResult {
        let _ = (ctx, resp);
        Ok(FilterDecision::Continue)
    }
}

pub type FilterResult = Result<FilterDecision, FilterError>;

#[derive(Clone, Debug)]
pub enum FilterDecision {
    Continue,
    Respond(HttpResponse),
}

#[derive(Debug, Error)]
pub enum FilterError {
    #[error("filter failed: {0}")]
    Failed(String),
}

pub struct FilterChain {
    filters: Vec<Arc<dyn Filter>>,
}

impl FilterChain {
    pub fn new(filters: Vec<Arc<dyn Filter>>) -> Self {
        Self { filters }
    }

    pub async fn run_request(
        &self,
        ctx: &mut RequestContext,
        req: &mut HttpRequest,
    ) -> Result<FilterOutcome, FilterError> {
        let mut executed = Vec::new();
        for filter in &self.filters {
            match filter.on_request(ctx, req).await? {
                FilterDecision::Continue => executed.push(filter.clone()),
                FilterDecision::Respond(resp) => return Ok(FilterOutcome::Respond(resp)),
            }
        }
        Ok(FilterOutcome::Continue(ExecutedFilters {
            filters: executed,
        }))
    }

    pub async fn run_response(
        &self,
        ctx: &mut RequestContext,
        resp: &mut HttpResponse,
        executed: ExecutedFilters,
    ) -> Result<(), FilterError> {
        for filter in executed.filters.into_iter().rev() {
            match filter.on_response(ctx, resp).await? {
                FilterDecision::Continue => {}
                FilterDecision::Respond(response) => {
                    *resp = response;
                }
            }
        }
        Ok(())
    }
}

pub enum FilterOutcome {
    Continue(ExecutedFilters),
    Respond(HttpResponse),
}

pub struct ExecutedFilters {
    filters: Vec<Arc<dyn Filter>>,
}
