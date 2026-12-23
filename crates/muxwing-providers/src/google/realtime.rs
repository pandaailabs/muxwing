//! Google Speech v2 streaming recognition through the official Rust SDK.
//! Each manual commit half-closes one RPC; the gateway owns subsequent attempts.
mod native;
mod options;
mod recognition;
mod session;

pub use native::{NativeStream, SdkStreamFactory, SpeechStreamFactory};
pub use options::RealtimeOptions;

use muxwing_core::{
    protocol::realtime::{ClientAction, TranscriptionSession},
    providers::{
        AdapterContext, AdapterError,
        realtime::{
            ConnectError, RealtimeAcknowledgement, RealtimeAdapter, RealtimeConnector,
            RealtimeContext, RealtimeLimits, RealtimeSession,
            native::{NativeContext, NativeTranscriptionAdapter, NativeTranscriptionSession},
        },
    },
};
use std::sync::Arc;

pub struct GoogleRealtimeAdapter {
    factory: Arc<dyn SpeechStreamFactory>,
}

impl Default for GoogleRealtimeAdapter {
    fn default() -> Self {
        Self::new(Arc::new(SdkStreamFactory))
    }
}

impl GoogleRealtimeAdapter {
    pub fn new(factory: Arc<dyn SpeechStreamFactory>) -> Self {
        Self { factory }
    }

    async fn recognition(
        &self,
        adapter: &AdapterContext<'_>,
        session: &TranscriptionSession,
        limits: &RealtimeLimits,
    ) -> Result<(Box<dyn NativeTranscriptionSession>, RealtimeOptions, String), ConnectError> {
        let account = super::GoogleAccountOptions::parse(adapter.account_options)
            .map_err(|_| AdapterError::InvalidRequest)?;
        let options = account.realtime.ok_or(AdapterError::UnsupportedParameter(
            "Google realtime account configuration is missing",
        ))?;
        let request = options.request(session, &account.project, adapter.upstream_model)?;
        // Reject an unusable audio budget before opening the native RPC.
        options.native_limits(session, limits)?;
        let stream = self
            .factory
            .open(adapter.base_url, adapter.credential, request)
            .await?;
        let recognition = recognition::GoogleRecognitionSession::new(
            stream,
            &options,
            session,
            limits,
            adapter.upstream_model,
        )?;
        Ok((Box::new(recognition), options, account.project))
    }
}

#[async_trait::async_trait]
impl RealtimeAdapter for GoogleRealtimeAdapter {
    fn native_transcription(&self) -> Option<&dyn NativeTranscriptionAdapter> {
        Some(self)
    }

    async fn connect(
        &self,
        context: RealtimeContext<'_>,
        _: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn RealtimeSession>, ConnectError> {
        let continuation = context.continuation.map(|value| value.acknowledgement);
        let valid = match &context.initial_event.action {
            ClientAction::SessionUpdate { extensions, .. } => extensions.is_empty(),
            ClientAction::Clear { extensions } => {
                extensions.is_empty()
                    && matches!(continuation, Some(RealtimeAcknowledgement::AudioCleared))
            }
            ClientAction::Commit { extensions } => {
                extensions.is_empty()
                    && matches!(continuation, Some(RealtimeAcknowledgement::InputCommitted))
            }
            _ => false,
        };
        if !valid {
            return Err(AdapterError::InvalidEvent.into());
        }
        let (native, options, project) = self
            .recognition(&context.adapter, context.session, context.limits)
            .await?;
        Ok(Box::new(session::GoogleSession::new(
            context, options, project, native,
        )?))
    }
}

#[async_trait::async_trait]
impl NativeTranscriptionAdapter for GoogleRealtimeAdapter {
    fn validate_native(
        &self,
        session: &TranscriptionSession,
        limits: &RealtimeLimits,
        account_options: &serde_json::Map<String, serde_json::Value>,
        upstream_model: &str,
    ) -> Result<(), AdapterError> {
        let account = super::GoogleAccountOptions::parse(account_options)
            .map_err(|_| AdapterError::InvalidRequest)?;
        let options = account.realtime.ok_or(AdapterError::UnsupportedParameter(
            "Google realtime account configuration is missing",
        ))?;
        options.request(session, &account.project, upstream_model)?;
        options.native_limits(session, limits)?;
        Ok(())
    }

    async fn connect_native(
        &self,
        context: NativeContext<'_>,
        _: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn NativeTranscriptionSession>, ConnectError> {
        self.validate_native(
            context.session,
            context.limits,
            context.adapter.account_options,
            context.adapter.upstream_model,
        )?;
        let (native, _, _) = self
            .recognition(&context.adapter, context.session, context.limits)
            .await?;
        Ok(native)
    }
}
