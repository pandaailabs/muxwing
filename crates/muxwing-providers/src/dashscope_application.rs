//! Native application calls are distinct from DashScope's compatible model API.
use muxwing_core::{
    credentials::{CredentialError, CredentialResolver, SecretRef, UpstreamCredential},
    domain::ProviderKind,
    providers::{
        AdapterContext, AdapterError, AttemptPreparation, FallbackScope, OpenAiRequest, Operation,
        PreparationContext, PreparedAttempt, Provider, ProviderAdapter, ProviderOptions,
        RequestAffinity, ResponseDecoder, UpstreamRequest,
    },
};
use std::sync::Arc;

mod request;
mod response;

pub struct DashscopeApplicationProvider;

impl Provider for DashscopeApplicationProvider {
    fn prepare_credential(
        &self,
        reference: &SecretRef,
        options: &ProviderOptions,
        secrets: &dyn CredentialResolver,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        let account: request::AccountOptions =
            serde_json::from_value(serde_json::Value::Object(options.clone())).map_err(|_| {
                CredentialError::InvalidOptions("invalid DashScope application account options")
            })?;
        if account.workspace.as_ref().is_some_and(|workspace| {
            workspace.trim().is_empty() || http::HeaderValue::from_str(workspace).is_err()
        }) {
            return Err(CredentialError::InvalidOptions(
                "invalid DashScope workspace",
            ));
        }
        Ok(Arc::new(secrets.resolve(reference)?))
    }

    fn adapter(&self, operation: Operation) -> Option<&dyn ProviderAdapter> {
        (operation == Operation::Chat).then_some(&DashscopeApplicationAdapter)
    }
}

pub struct DashscopeApplicationAdapter;

impl ProviderAdapter for DashscopeApplicationAdapter {
    fn request_affinity(
        &self,
        request: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        Ok(
            request::Options::parse(request)?.map(|options| RequestAffinity {
                provider: ProviderKind::DashscopeApplication,
                binding: options.binding,
                require_unique_target: options.resume_legacy_session,
            }),
        )
    }

    fn fallback_scope(&self) -> FallbackScope {
        FallbackScope::UpstreamResource
    }

    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Ready((|| {
            if request::Options::parse(request)?
                .and_then(|options| options.binding)
                .is_some_and(|binding| binding != context.target_binding)
            {
                return Err(AdapterError::UnsupportedParameter(
                    "Application session belongs to another upstream target",
                ));
            }
            let prepared = self.prepare(context.adapter, request)?;
            Ok(PreparedAttempt {
                request: prepared,
                decoder: Box::new(
                    response::ApplicationResponse::new(request, context.max_event_bytes)
                        .with_binding(context.target_binding.to_owned()),
                ),
            })
        })())
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        request::prepare(context, request)
    }

    fn response_decoder(
        &self,
        request: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(response::ApplicationResponse::new(request, max_event_bytes))
    }
}
