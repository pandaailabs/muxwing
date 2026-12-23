//! OpenAI video jobs, including Wan Animate's portrait and driving clip inputs.
use crate::openrouter::videos::{job_decoder, job_request, valid_id};
use bytes::Bytes;
use http::Method;
use muxwing_core::{domain::ProviderKind, protocol::videos::*, providers::*};
use reqwest::multipart::Form;
pub(crate) struct OpenAiVideoAdapter(pub Operation);
impl ProviderAdapter for OpenAiVideoAdapter {
    fn validate_request(&self, model: &str, r: &OpenAiRequest) -> Result<(), AdapterError> {
        if self.0 == Operation::VideoGenerations {
            body(model, r)?;
        }
        Ok(())
    }
    fn request_affinity(&self, r: &OpenAiRequest) -> Result<Option<RequestAffinity>, AdapterError> {
        Ok(r.video_task
            .as_ref()
            .filter(|t| t.provider == ProviderKind::OpenAi)
            .map(|t| RequestAffinity {
                provider: t.provider,
                binding: Some(t.target_binding.clone()),
                require_unique_target: false,
            }))
    }
    fn video_deletion_policy(&self) -> VideoDeletionPolicy {
        VideoDeletionPolicy::LocalAfterCompletion
    }
    fn prepare(
        &self,
        c: AdapterContext<'_>,
        r: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let root = format!("{}/videos", c.base_url.path().trim_end_matches('/'));
        let credential = c.credential.expose();
        match self.0 {
            Operation::VideoGenerations => {
                let (mime, encoded) = crate::multipart::encode(body(c.upstream_model, r)?)?;
                let mut request = job_request(Method::POST, root, Bytes::new(), credential)?;
                request.headers.insert(http::header::CONTENT_TYPE, mime);
                request.body = encoded;
                Ok(request)
            }
            Operation::VideoRetrieve => {
                let id = &r
                    .video_task
                    .as_ref()
                    .ok_or(AdapterError::InvalidRequest)?
                    .native_id;
                if !valid_id(id) {
                    return Err(AdapterError::InvalidRequest);
                }
                job_request(
                    Method::GET,
                    format!("{root}/{id}"),
                    Bytes::new(),
                    credential,
                )
            }
            _ => Err(AdapterError::UnsupportedParameter(
                "Local deletion after completion",
            )),
        }
    }
    fn response_decoder(&self, r: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        job_decoder(r, true)
    }
}
fn body(model: &str, request: &OpenAiRequest) -> Result<Form, AdapterError> {
    let p = VideoParameters::parse(request)?;
    if model != "wan-animate-2" {
        if request.muxwing.video.is_some()
            || p.input_reference.is_some()
            || !request.uploads.is_empty()
        {
            return Err(AdapterError::UnsupportedParameter(
                "Standard text-to-video accepts only prompt, seconds and size",
            ));
        }
        return Ok(Form::new()
            .text("model", model.to_owned())
            .text("prompt", p.prompt)
            .text("seconds", p.seconds.to_string())
            .text("size", p.size));
    }
    if p.options.watermark {
        return Err(AdapterError::UnsupportedParameter(
            "Wan does not support a watermark",
        ));
    }
    let mut portrait = p.input_reference;
    if let Some(files) = request.uploads.images() {
        use base64::Engine;
        let [file] = files.images.as_slice() else {
            return Err(AdapterError::InvalidRequest);
        };
        if portrait.is_some() || files.mask.is_some() {
            return Err(AdapterError::InvalidRequest);
        }
        let mime = image::guess_format(file)
            .map_err(|_| AdapterError::InvalidRequest)?
            .to_mime_type();
        portrait = Some(format!(
            "data:{mime};base64,{}",
            base64::engine::general_purpose::STANDARD.encode(file)
        ));
    }
    let mut clip = None;
    for reference in p.options.references {
        let slot = match (reference.kind, reference.role) {
            (ReferenceType::Image, ReferenceRole::Reference | ReferenceRole::FirstFrame) => {
                &mut portrait
            }
            (ReferenceType::Video, ReferenceRole::Reference) => &mut clip,
            _ => {
                return Err(AdapterError::UnsupportedParameter(
                    "Unsupported Wan reference role",
                ));
            }
        };
        if slot.replace(reference.url).is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "Wan requires one portrait and one driving video",
            ));
        }
    }
    let (Some(portrait), Some(clip)) = (portrait, clip) else {
        return Err(AdapterError::UnsupportedParameter(
            "Wan requires a portrait and driving video",
        ));
    };
    let mut form = Form::new()
        .percent_encode_noop()
        .text("model", model.to_owned())
        .text("prompt", p.prompt.to_owned())
        .text("size", p.size)
        .text("input_reference", portrait)
        .text("driving_video", clip);
    form = match p.options.num_frames {
        Some(n) => form.text("num_frames", n.to_string()),
        None => form.text("seconds", p.seconds.to_string()),
    };
    if let Some(control) = p.options.motion_control {
        let value = serde_json::to_value(control).map_err(|_| AdapterError::InvalidRequest)?;
        form = crate::multipart::field(form, "motion_control".to_owned(), value);
    }
    if let Some(seed) = p.options.seed {
        if seed < 0 {
            return Err(AdapterError::InvalidRequest);
        }
        form = form.text("seed", seed.to_string());
    }
    Ok(form)
}
