//! Native image-synthesis tasks; compatible model and application APIs remain separate.
use crate::auxiliary::Auxiliary;
use muxwing_core::{
    credentials::{CredentialError, CredentialResolver, SecretRef, UpstreamCredential},
    providers::{
        AdapterContext, AdapterError, AttemptPreparation, OpenAiRequest, Operation,
        PreparationContext, PreparedAttempt, Provider, ProviderAdapter, ProviderOptions,
        ResponseDecoder, UpstreamRequest,
    },
};
use std::sync::{Arc, OnceLock};

mod request;
mod response;

#[derive(Default)]
pub struct DashscopeImageProvider {
    adapter: DashscopeImageAdapter,
}

impl Provider for DashscopeImageProvider {
    fn prepare_credential(
        &self,
        reference: &SecretRef,
        options: &ProviderOptions,
        secrets: &dyn CredentialResolver,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        request::AccountOptions::parse(options).map_err(|_| {
            CredentialError::InvalidOptions(
                "invalid DashScope image polling/download configuration",
            )
        })?;
        Ok(Arc::new(secrets.resolve(reference)?))
    }

    fn adapter(&self, operation: Operation) -> Option<&dyn ProviderAdapter> {
        (operation == Operation::ImageGenerations).then_some(&self.adapter)
    }
}

#[derive(Default)]
pub struct DashscopeImageAdapter {
    client: OnceLock<reqwest::Client>,
}

impl DashscopeImageAdapter {
    fn client(&self) -> Result<reqwest::Client, AdapterError> {
        if let Some(client) = self.client.get() {
            return Ok(client.clone());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        let _ = self.client.set(client.clone());
        Ok(self.client.get().cloned().unwrap_or(client))
    }
}

impl ProviderAdapter for DashscopeImageAdapter {
    fn request_affinity(
        &self,
        request: &OpenAiRequest,
    ) -> Result<Option<muxwing_core::providers::RequestAffinity>, AdapterError> {
        if !request.fields.contains_key(request::EXTENSION) {
            return Ok(None);
        }
        request::Plan::parse(request)?;
        Ok(Some(muxwing_core::providers::RequestAffinity {
            provider: muxwing_core::domain::ProviderKind::DashscopeImages,
            binding: None,
            require_unique_target: false,
        }))
    }
    fn requires_media_storage(&self, request: &OpenAiRequest) -> bool {
        request::Plan::parse(request)
            .is_ok_and(|p| p.format == muxwing_core::protocol::images::ImageResponseFormat::Url)
    }

    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Ready((|| {
            let options = request::AccountOptions::parse(context.adapter.account_options)?;
            let plan = request::Plan::parse(request)?;
            let base_url = context.adapter.base_url.clone();
            let upstream = self.prepare(context.adapter, request)?;
            Ok(PreparedAttempt {
                request: upstream,
                decoder: Box::new(response::ImageTaskResponse::new(plan).prepared(
                    Auxiliary {
                        client: self.client()?,
                        credential: context.credential,
                        deadline: context.deadline,
                        max_response_bytes: context.max_response_bytes,
                    },
                    base_url,
                    options,
                )),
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

    fn response_decoder(&self, request: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        Box::new(response::ImageTaskResponse::unprepared(
            request::Plan::parse(request),
        ))
    }
}
