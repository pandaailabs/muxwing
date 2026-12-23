use crate::providers::{AdapterError, OpenAiRequest};
use bytes::Bytes;
use std::num::{NonZeroU32, NonZeroUsize};

pub struct PlanningLimits {
    pub max_images: u32,
    pub max_response_bytes: usize,
    pub image_concurrency: usize,
}

/// Operation planning is independent of provider routing and transport. A repeated
/// request uses the same pinned configuration and total deadline for every child.
pub enum ExecutionPlan {
    Direct(OpenAiRequest),
    CollectJson {
        request: OpenAiRequest,
        count: NonZeroU32,
        concurrency: NonZeroUsize,
        collector: Box<dyn JsonResponseCollector>,
    },
}

impl ExecutionPlan {
    pub fn request(&self) -> &OpenAiRequest {
        match self {
            Self::Direct(request) | Self::CollectJson { request, .. } => request,
        }
    }
}

pub trait RequestPlanner: Send + Sync {
    fn plan(
        &self,
        request: OpenAiRequest,
        limits: PlanningLimits,
    ) -> Result<ExecutionPlan, AdapterError>;
}

#[derive(Clone, serde::Serialize)]
pub struct SubrequestFailure {
    pub subrequest_index: u32,
    pub status: u16,
    pub code: &'static str,
}

/// Collect completed children independently. A failure cannot erase already
/// collected results; the response reports partial success explicitly.
pub trait JsonResponseCollector: Send + Sync {
    fn collect(&mut self, index: u32, body: Bytes) -> Result<(), AdapterError>;
    fn failed(&mut self, failure: SubrequestFailure);
    fn finish(self: Box<Self>) -> Result<Bytes, AdapterError>;
}
