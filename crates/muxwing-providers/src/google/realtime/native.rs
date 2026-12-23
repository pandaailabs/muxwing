use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider, EntityTag};
use google_cloud_gax::{
    options::RequestOptionsBuilder,
    streaming::{RequestSender, ResponseStream},
};
use google_cloud_speech_v2::{
    client::Speech,
    model::{StreamingRecognizeRequest, StreamingRecognizeResponse},
};
use http::{Extensions, HeaderMap, HeaderValue, header::AUTHORIZATION};
use muxwing_core::{
    credentials::Secret,
    providers::{AdapterError, realtime::ConnectError},
};
use url::Url;

pub struct NativeStream {
    pub sender: Option<RequestSender<StreamingRecognizeRequest>>,
    pub responses: ResponseStream<StreamingRecognizeResponse>,
}

/// Native gRPC boundary. The production implementation uses Google's pinned SDK;
/// fixtures supply the same SDK messages and bounded streaming handles.
#[async_trait::async_trait]
pub trait SpeechStreamFactory: Send + Sync {
    async fn open(
        &self,
        endpoint: &Url,
        credential: &Secret,
        request: StreamingRecognizeRequest,
    ) -> Result<NativeStream, ConnectError>;
}

#[derive(Default)]
pub struct SdkStreamFactory;

#[async_trait::async_trait]
impl SpeechStreamFactory for SdkStreamFactory {
    async fn open(
        &self,
        endpoint: &Url,
        credential: &Secret,
        request: StreamingRecognizeRequest,
    ) -> Result<NativeStream, ConnectError> {
        if !matches!(endpoint.path(), "/" | "/v2" | "/v2/")
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(AdapterError::UnsupportedParameter(
                "Google realtime requires a Speech API endpoint",
            )
            .into());
        }
        let mut token = HeaderValue::from_str(&format!("Bearer {}", credential.expose()))
            .map_err(|_| AdapterError::InvalidCredential)?;
        token.set_sensitive(true);
        let client = Speech::builder()
            .with_endpoint(endpoint.origin().ascii_serialization())
            .with_credentials(FixedToken {
                token,
                tag: EntityTag::new(),
            })
            .with_retry_policy(google_cloud_gax::retry_policy::NeverRetry)
            .build()
            .await
            .map_err(|_| ConnectError::Transport)?;
        // Two native chunks bound queued audio independently of microphone speed.
        let (sender, responses) = client
            .streaming_recognize()
            .with_request_stream_channel_capacity(2)
            .build();
        sender
            .send(request)
            .await
            .map_err(|_| ConnectError::Transport)?;
        Ok(NativeStream {
            sender: Some(sender),
            responses,
        })
    }
}

struct FixedToken {
    token: HeaderValue,
    tag: EntityTag,
}
impl std::fmt::Debug for FixedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GoogleRealtimeCredential")
    }
}
impl CredentialsProvider for FixedToken {
    async fn headers(
        &self,
        _: Extensions,
    ) -> Result<CacheableResource<HeaderMap>, google_cloud_auth::errors::CredentialsError> {
        Ok(CacheableResource::New {
            entity_tag: self.tag.clone(),
            data: HeaderMap::from_iter([(AUTHORIZATION, self.token.clone())]),
        })
    }
    async fn universe_domain(&self) -> Option<String> {
        None
    }
}
