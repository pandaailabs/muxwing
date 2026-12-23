use super::{media, request, response::GoogleChatResponse};
use bytes::Bytes;
use muxwing_core::providers::{
    AdapterContext, AdapterError, AttemptPolicy, AttemptPreparation, OpenAiRequest, Operation,
    PreparationContext, PreparedAttempt, ProviderAdapter, ResponseDecoder, UpstreamRequest,
};

pub struct GoogleChatAdapter;

impl ProviderAdapter for GoogleChatAdapter {
    fn validate_request(
        &self,
        upstream_model: &str,
        request: &OpenAiRequest,
    ) -> Result<(), AdapterError> {
        request::validate_target(request, upstream_model)
    }
    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        let parameters = match muxwing_core::protocol::chat::ChatParameters::parse(request) {
            Ok(parameters) => parameters,
            Err(error) => return AttemptPreparation::Ready(Err(error)),
        };
        if let Err(error) = request::validate(request, &parameters, context.adapter.upstream_model)
        {
            return AttemptPreparation::Ready(Err(error));
        }
        let urls = match media::image_urls(&parameters.messages) {
            Ok(urls) => urls,
            Err(error) => return AttemptPreparation::Ready(Err(error)),
        };
        if urls.is_empty() {
            return AttemptPreparation::Ready(
                request::convert_parameters(
                    request,
                    parameters,
                    &media::ImageMimeTypes::new(),
                    context.adapter.upstream_model,
                )
                .and_then(|body| prepared(&context, request, body.into())),
            );
        }
        AttemptPreparation::Deferred(Box::pin(async move {
            let options = super::GoogleAccountOptions::parse(context.adapter.account_options)
                .map_err(|_| AdapterError::InvalidRequest)?
                .image_inputs;
            let images = media::resolve(&urls, context.deadline, &options).await?;
            let body = request::convert_parameters(
                request,
                parameters,
                &images.images,
                context.adapter.upstream_model,
            )?;
            let mut attempt = prepared(&context, request, images.body(body)?)?;
            // Cache preparation can rewrite JSON; retain the same permit on that body too.
            attempt.request = images.retain(attempt.request)?;
            Ok(attempt)
        }))
    }

    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        crate::replay::policy(Operation::Chat, request)
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let body = request::convert(request, context.upstream_model)?;
        super::wire::prepare(context, Bytes::from(body), request.stream == Some(true))
    }

    fn response_decoder(
        &self,
        request: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(GoogleChatResponse::new(request, max_event_bytes))
    }
}

fn prepared(
    context: &PreparationContext<'_>,
    request: &OpenAiRequest,
    body: Bytes,
) -> Result<PreparedAttempt, AdapterError> {
    let (upstream, recovery) = super::context_cache::prepare(
        context,
        &request.model,
        body,
        request.stream == Some(true),
        request.muxwing.prefix_cache,
    )?;
    let mut decoder = GoogleChatResponse::new(request, context.max_event_bytes);
    decoder.cache_recovery = recovery;
    Ok(PreparedAttempt {
        request: upstream,
        decoder: Box::new(decoder),
    })
}
