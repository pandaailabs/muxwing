/// State shared by transport and inference for the lifetime of one HTTP request.
pub struct RequestContext {
    pub request_id: String,
    /// Caller correlation only; internal request IDs remain unique for accounting.
    pub client_request_id: Option<String>,
    pub model: String,
    pub business: Option<String>,
    pub(crate) video_http_error: Option<(muxwing_core::domain::DeploymentId, u16, String)>,
    pub(crate) video_task: Option<muxwing_core::protocol::videos::VideoTaskResponse>,
    pub(crate) video_target: Option<muxwing_core::protocol::videos::VideoTaskBinding>,
    pub output_committed: bool,
    pub business_failed: bool,
    /// Only the failure returned to the client, never an intermediate retry.
    pub(crate) failure: Option<crate::execution::ExecutionError>,
    pub media_options: muxwing_core::media::MediaUploadOptions,
    pub(crate) http_observation: Option<crate::metrics::HttpObservation>,
    pub(crate) started_at: std::time::Instant,
}

impl Default for RequestContext {
    fn default() -> Self {
        Self {
            request_id: format!("req_{}", uuid::Uuid::new_v4().simple()),
            client_request_id: None,
            model: String::new(),
            business: None,
            video_http_error: None,
            video_task: None,
            video_target: None,
            output_committed: false,
            business_failed: false,
            failure: None,
            media_options: Default::default(),
            http_observation: None,
            started_at: std::time::Instant::now(),
        }
    }
}
