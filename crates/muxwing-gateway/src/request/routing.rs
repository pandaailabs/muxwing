use crate::{context::RequestContext, execution::ExecutionError};
use muxwing_config::{Snapshot, routing::RoutePlanError};
use muxwing_core::providers::OpenAiRequest;

/// Run after model authorization and before provider/media preparation.
pub(crate) fn configure(
    request: &mut OpenAiRequest,
    snapshot: &Snapshot,
    ctx: &RequestContext,
) -> Result<(), ExecutionError> {
    snapshot.apply_route(request).map_err(|error| {
        let message = match error {
            RoutePlanError::InvalidLabels => {
                "Expected bounded unique string labels in muxwing.routing.labels"
            }
            RoutePlanError::UnknownLabel => "Unknown routing label key or value",
            RoutePlanError::UnsupportedModel => {
                "Request labels are not configured for this logical model"
            }
            RoutePlanError::NoMatchingRule => "No routing rule matches these request labels",
        };
        ExecutionError::new(400, "invalid_routing_labels", message)
    })?;
    if let Some(plan) = &request.route_plan {
        tracing::info!(request_id = %ctx.request_id, model = %plan.model,
            revision = %plan.revision, route_rule = plan.rule_id.as_deref().unwrap_or("<default>"),
            eligible_deployments = plan.deployments.len(), "request route constrained");
    }
    Ok(())
}
