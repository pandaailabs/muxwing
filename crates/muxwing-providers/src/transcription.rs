//! OpenAI file transcription. Native providers share the route and upload model.
use crate::multipart;
use http::{
    HeaderMap, HeaderValue, Method,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
};
use muxwing_core::{
    protocol::transcription::{FILE, STREAM, TranscriptionParameters},
    providers::{
        AdapterContext, AdapterError, OpenAiRequest, Operation, ProviderAdapter, ResponseDecoder,
        UpstreamRequest,
    },
};
use reqwest::multipart::Form;

mod response;
pub struct CompatibleTranscriptionAdapter;

impl ProviderAdapter for CompatibleTranscriptionAdapter {
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let parameters = TranscriptionParameters::parse(request)?;
        let file = request
            .uploads
            .audio()
            .ok_or(AdapterError::InvalidRequest)?;
        let mut form = Form::new()
            .text("model", context.upstream_model.to_owned())
            .part(FILE, multipart::file(file)?);
        for (name, value) in &request.fields {
            form = multipart::field(
                form,
                name.clone(),
                serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        if let Some(stream) = request.stream {
            form = form.text(STREAM, stream.to_string());
        }
        let (content_type, body) = multipart::encode(form)?;
        let mut headers = HeaderMap::new();
        let mut credential =
            HeaderValue::from_str(&format!("Bearer {}", context.credential.expose()))
                .map_err(|_| AdapterError::InvalidCredential)?;
        credential.set_sensitive(true);
        headers.insert(AUTHORIZATION, credential);
        headers.insert(CONTENT_TYPE, content_type);
        headers.insert(
            ACCEPT,
            HeaderValue::from_static(if request.stream == Some(true) {
                "text/event-stream, application/json"
            } else {
                parameters.response_format.content_type()
            }),
        );
        Ok(UpstreamRequest {
            method: Method::POST,
            path: format!(
                "{}/{}",
                context.base_url.path().trim_end_matches('/'),
                Operation::Transcription.suffix()
            ),
            headers,
            body,
        })
    }

    fn response_decoder(&self, request: &OpenAiRequest, limit: usize) -> Box<dyn ResponseDecoder> {
        Box::new(response::CompatibleTranscriptionResponse::new(
            request, limit,
        ))
    }
}
