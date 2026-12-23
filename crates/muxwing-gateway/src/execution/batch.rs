use super::{
    AttemptSequence, ExecutionEngine, ExecutionError, OutputDelivery, buffer::ResponseBudget,
};
use crate::context::RequestContext;
use futures_util::{StreamExt, stream};
use muxwing_config::Snapshot;
use muxwing_core::{
    domain::CallerId,
    planning::{JsonResponseCollector, SubrequestFailure},
    providers::{OpenAiRequest, Operation},
};
use pingora::prelude::Session;
use std::{collections::BTreeSet, time::Duration};
use tokio::time::{Instant, sleep_until, timeout};

impl ExecutionEngine {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn batch(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        caller: &CallerId,
        endpoint: Operation,
        request: &OpenAiRequest,
        count: u32,
        concurrency: usize,
        mut collector: Box<dyn JsonResponseCollector>,
        deadline: Instant,
    ) -> Result<(), ExecutionError> {
        let sequence = AttemptSequence::default();
        let budget = ResponseBudget::new(snapshot.config.limits.max_response_bytes);
        let request_id = ctx.request_id.clone();
        let model = ctx.model.clone();
        let media_options = ctx.media_options.clone();
        let client_request_id = ctx.client_request_id.clone();
        let mut children = stream::iter(0..count)
            .map(|index| {
                let sequence = AttemptSequence {
                    number: sequence.number.clone(),
                    subrequest_index: Some(index),
                };
                let budget = budget.clone();
                let mut ctx = RequestContext {
                    request_id: request_id.clone(),
                    client_request_id: client_request_id.clone(),
                    model: model.clone(),
                    business: ctx.business.clone(),
                    video_http_error: None,
                    video_task: None,
                    video_target: None,
                    output_committed: false,
                    business_failed: false,
                    failure: None,
                    media_options: media_options.clone(),
                    http_observation: None,
                    started_at: std::time::Instant::now(),
                };
                async move {
                    let mut response = None;
                    let result = if Instant::now() >= deadline {
                        Err(ExecutionError::deadline())
                    } else {
                        self.attempts(
                            None,
                            &mut ctx,
                            snapshot,
                            caller,
                            endpoint,
                            request,
                            deadline,
                            &mut OutputDelivery::Buffered {
                                response: &mut response,
                                budget,
                            },
                            &sequence,
                        )
                        .await
                    };
                    (
                        index,
                        result.and_then(|()| response.ok_or_else(ExecutionError::protocol)),
                    )
                }
            })
            .buffer_unordered(concurrency);
        let mut completed = BTreeSet::new();
        let mut retained = Vec::new();
        let mut last_error = ExecutionError::upstream();
        loop {
            tokio::select! {
                biased;
                _ = session.as_downstream_mut().read_body_or_idle(true) => {
                    return Err(ExecutionError::CLIENT_DISCONNECTED);
                }
                result = children.next() => {
                    let Some((index, result)) = result else { break; };
                    completed.insert(index);
                    let result = result.and_then(|response| {
                        collector.collect(index, response.body).map_err(|_| ExecutionError::protocol())?;
                        retained.push((response.reservation, response.memory));
                        Ok(())
                    });
                    if let Err(error) = result {
                        collector.failed(SubrequestFailure { subrequest_index: index, status: error.status, code: error.code });
                        last_error = error;
                    }
                }
                _ = sleep_until(deadline) => {
                    for index in (0..count).filter(|index| !completed.contains(index)) {
                        collector.failed(SubrequestFailure { subrequest_index: index, status: 504, code: "deadline_exceeded" });
                    }
                    last_error = ExecutionError::deadline();
                    break;
                }
            }
        }
        // Cancellation drops in-flight accounting guards and account permits before
        // serializing the successes. It never replays an accepted generation.
        drop(children);
        if retained.is_empty() {
            return Err(last_error);
        }
        let body = collector.finish().map_err(|_| ExecutionError::protocol())?;
        // Retain child allocations through collector serialization and downstream delivery.
        // The inference deadline ends generation, not delivery of already produced
        // images. Sending that final response has its own bounded write timeout.
        timeout(
            Duration::from_millis(snapshot.config.limits.response_write_timeout_ms),
            crate::response::send_json_bytes(
                session,
                ctx,
                200,
                body,
                &[("x-muxwing-revision", snapshot.config.revision.as_str())],
            ),
        )
        .await
        .map_err(|_| ExecutionError::deadline())?
        .map_err(|_| ExecutionError::CLIENT_DISCONNECTED)
    }
}
