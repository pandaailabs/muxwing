use crate::{context::RequestContext, execution::ExecutionError};
use muxwing_core::{providers::OpenAiRequest, usage::UsageAttribution};

pub(crate) fn configure(
    request: &mut OpenAiRequest,
    ctx: &mut RequestContext,
) -> Result<(), ExecutionError> {
    let Some(raw) = request.muxwing.usage.take() else {
        return Ok(());
    };
    let attribution: UsageAttribution = serde_json::from_str(raw.get()).map_err(|_| invalid())?;
    if !attribution.validate() {
        return Err(invalid());
    }
    ctx.business = Some(attribution.business);
    Ok(())
}

fn invalid() -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_usage_attribution",
        "Expected muxwing.usage.business: 1..64 lowercase ASCII letters, digits, underscore, dot or hyphen",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn business_is_optional_validated_and_never_forwarded_or_used_as_routing() {
        let mut request: OpenAiRequest = serde_json::from_value(
            json!({"model":"model","muxwing":{"usage":{"business":"image_center"}}}),
        )
        .unwrap();
        let mut ctx = RequestContext::default();
        configure(&mut request, &mut ctx).unwrap();
        assert_eq!(ctx.business.as_deref(), Some("image_center"));
        assert!(request.muxwing.usage.is_none() && request.muxwing.routing.is_none());
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            json!({"model":"model"})
        );
        let mut legacy: OpenAiRequest = serde_json::from_value(json!({"model":"model"})).unwrap();
        let mut ctx = RequestContext::default();
        configure(&mut legacy, &mut ctx).unwrap();
        assert!(ctx.business.is_none());
        for value in [
            json!(null),
            json!({}),
            json!({"business":""}),
            json!({"business":"Upper"}),
            json!({"business":"a".repeat(65)}),
            json!({"business":"chat\n"}),
            json!({"business":"chat","caller_id":"spoof"}),
        ] {
            let mut request: OpenAiRequest =
                serde_json::from_value(json!({"model":"model","muxwing":{"usage":value}})).unwrap();
            assert_eq!(
                configure(&mut request, &mut RequestContext::default())
                    .unwrap_err()
                    .status,
                400
            );
        }
    }
}
