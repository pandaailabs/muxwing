//! Stateless OpenAI Responses over official Vertex GenerateContent wire types.
use bytes::Bytes;
use muxwing_core::providers::{
    AdapterContext, AdapterError, AttemptPolicy, AttemptPreparation, OpenAiRequest, Operation,
    PreparationContext, PreparedAttempt, ProviderAdapter, RequestAffinity, ResponseDecoder,
    UpstreamRequest,
};

mod encrypted;
mod events;
pub(super) mod request;
mod response;

pub struct GoogleResponsesAdapter;

impl ProviderAdapter for GoogleResponsesAdapter {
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
        if let Err(error) = self.validate_request(context.adapter.upstream_model, request) {
            return AttemptPreparation::Ready(Err(error));
        }
        let mut parameters = match request::parse(request) {
            Ok(parameters) => parameters,
            Err(error) => return AttemptPreparation::Ready(Err(error)),
        };
        let crypto = context
            .continuation_keys
            .clone()
            .map(|keys| encrypted::Crypto {
                caller: context.caller.into(),
                target: context.target_binding.into(),
                keys,
            });
        if crypto.is_none() && request::encrypted_output(&parameters) {
            return AttemptPreparation::Ready(Err(AdapterError::UnsupportedParameter(
                "Google encrypted continuation requires a configured keyring",
            )));
        }
        if let Some(crypto) = &crypto
            && let Err(error) = crypto.restore(&mut parameters)
        {
            return AttemptPreparation::Ready(Err(error));
        }
        let decoder: Box<dyn ResponseDecoder> = Box::new(
            response::GoogleResponsesResponse::new(request, context.max_event_bytes).with_crypto(
                if request::encrypted_output(&parameters) {
                    crypto
                } else {
                    None
                },
            ),
        );
        let messages = match request::messages(&parameters) {
            Ok(messages) => messages,
            Err(error) => return AttemptPreparation::Ready(Err(error)),
        };
        let urls = match super::media::image_urls(&messages) {
            Ok(urls) => urls,
            Err(error) => return AttemptPreparation::Ready(Err(error)),
        };
        if urls.is_empty() {
            return AttemptPreparation::Ready(
                request::convert_messages(
                    &parameters,
                    &messages,
                    &super::media::ImageMimeTypes::new(),
                    context.adapter.upstream_model,
                )
                .and_then(|body| {
                    Ok(PreparedAttempt {
                        request: super::wire::prepare(
                            context.adapter,
                            Bytes::from(body),
                            request.stream == Some(true),
                        )?,
                        decoder,
                    })
                }),
            );
        }
        AttemptPreparation::Deferred(Box::pin(async move {
            let options = super::GoogleAccountOptions::parse(context.adapter.account_options)
                .map_err(|_| AdapterError::InvalidRequest)?
                .image_inputs;
            let images = super::media::resolve(&urls, context.deadline, &options).await?;
            let body = request::convert_messages(
                &parameters,
                &messages,
                &images.images,
                context.adapter.upstream_model,
            )?;
            Ok(PreparedAttempt {
                request: super::wire::prepare(
                    context.adapter,
                    images.body(body)?,
                    request.stream == Some(true),
                )?,
                decoder,
            })
        }))
    }

    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        crate::replay::policy(Operation::Responses, request)
    }
    fn request_affinity(
        &self,
        request: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        request::affinity(request)
    }

    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        self.validate_request(context.upstream_model, request)?;
        let parameters = request::parse(request)?;
        if request::encrypted_output(&parameters) {
            return Err(AdapterError::UnsupportedParameter(
                "Google encrypted continuation requires per-attempt preparation",
            ));
        }
        let body = request::convert(&parameters, context.upstream_model)?;
        super::wire::prepare(context, Bytes::from(body), request.stream == Some(true))
    }

    fn response_decoder(
        &self,
        request: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(response::GoogleResponsesResponse::new(
            request,
            max_event_bytes,
        ))
    }
}
