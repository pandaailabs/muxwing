//! Speech v2 batch recognition uses GCS input and one pinned long-running operation.
use super::{GoogleAccountOptions, wire};
use bytes::Bytes;
use muxwing_core::providers::{
    AdapterContext, AdapterError, AttemptPreparation, OpenAiRequest, PreparationContext,
    PreparedAttempt, ProviderAdapter, ResponseDecoder, UpstreamRequest,
};
use std::{sync::OnceLock, time::Duration};

mod cleanup;
mod http;
pub(super) mod options;
mod request;
mod response;
mod storage;

pub use options::TranscriptionOptions;

#[derive(Default)]
pub struct GoogleTranscriptionAdapter {
    client: OnceLock<reqwest::Client>,
    cleanup: cleanup::CleanupQueue,
}

impl GoogleTranscriptionAdapter {
    fn client(&self) -> Result<reqwest::Client, AdapterError> {
        if let Some(client) = self.client.get() {
            return Ok(client.clone());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        // Concurrent first requests may each build a client. Only one is retained.
        let _ = self.client.set(client.clone());
        Ok(self.client.get().cloned().unwrap_or(client))
    }

    async fn prepare_batch(
        &self,
        context: PreparationContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<PreparedAttempt, AdapterError> {
        let account = GoogleAccountOptions::parse(context.adapter.account_options)
            .map_err(|_| AdapterError::InvalidRequest)?;
        let options = account
            .transcription
            .ok_or(AdapterError::UnsupportedParameter(
                "Google transcription requires an account staging bucket and location",
            ))?;
        let plan = request::Plan::new(
            request,
            &account.project,
            context.adapter.upstream_model,
            &options,
        )?;
        let file = request
            .uploads
            .audio()
            .ok_or(AdapterError::InvalidRequest)?;
        let auxiliary = http::Auxiliary {
            client: self.client()?,
            credential: context.credential,
            deadline: context.deadline,
            max_response_bytes: context.max_response_bytes,
        };
        let object = storage::upload(&auxiliary, &options, file).await?;
        let mut plan = plan.with_input(&object.uri);
        let mut lease = cleanup::Lease {
            object,
            operation: None,
            terminal: true,
            http: auxiliary,
            timeout: Duration::from_millis(options.cleanup_timeout_ms),
            poll_interval: Duration::from_millis(options.poll_interval_ms),
            cleanup: self.cleanup.sender(),
        };
        // Upload can outlive the token acquired by routing; refresh the same account.
        let token = lease
            .http
            .credential
            .token()
            .await
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        // The official REST binding removes path parameters from the JSON body.
        let recognizer = std::mem::take(&mut plan.native.recognizer);
        let path = format!(
            "{}/{}:batchRecognize",
            context.adapter.base_url.path().trim_end_matches('/'),
            recognizer
        );
        let body = Bytes::from(
            serde_json::to_vec(&plan.native).map_err(|_| AdapterError::InvalidRequest)?,
        );
        let upstream = wire::prepare_json(
            AdapterContext {
                credential: &token,
                ..context.adapter
            },
            path,
            body,
        )?;
        let metadata = response::metadata(file.bytes.len(), plan.input_duration);
        // After handing the request to Pingora, a lost submission response is
        // ambiguous. Retain its input until completion or bucket lifecycle expiry.
        lease.terminal = false;
        Ok(PreparedAttempt {
            request: upstream,
            decoder: Box::new(response::TranscriptionResponse {
                prepared: Some(response::PreparedResponse {
                    lease,
                    plan,
                    base_url: context.adapter.base_url.clone(),
                    project: account.project,
                    location: options.location,
                }),
                metadata,
            }),
        })
    }
}

impl ProviderAdapter for GoogleTranscriptionAdapter {
    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Deferred(Box::pin(self.prepare_batch(context, request)))
    }
    fn prepare(
        &self,
        _: AdapterContext<'_>,
        _: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        Err(AdapterError::UnsupportedParameter(
            "Google batch transcription requires asynchronous preparation",
        ))
    }
    fn response_decoder(&self, _: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        Box::new(response::TranscriptionResponse::default())
    }
}
