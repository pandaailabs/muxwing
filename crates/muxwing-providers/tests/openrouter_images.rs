use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::ProviderKind,
    protocol::{
        images::{ImageResponseFormat, ImageUploads},
        uploads::RequestUploads,
    },
    providers::{
        AdapterContext, AdapterError, AdapterResolver, DecodedResponse, OpenAiRequest, Operation,
    },
};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use serde_json::{Value, json};
use std::sync::Arc;

fn registry() -> ProviderRegistry {
    let mut r = ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut r).unwrap();
    r
}
fn image() -> Bytes {
    let mut b = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut b, image::ImageFormat::Png)
        .unwrap();
    b.into_inner().into()
}
fn prepare(request: &OpenAiRequest, op: Operation) -> Result<Value, AdapterError> {
    prepare_model(request, op, "bytedance-seed/seedream-5-0-flash")
}
fn prepare_model(
    request: &OpenAiRequest,
    op: Operation,
    model: &str,
) -> Result<Value, AdapterError> {
    let r = registry();
    let adapter = r.resolve(ProviderKind::OpenRouter, op).unwrap();
    let key = Secret::parse("fixture-key", &SecretRef::Inline("fixture-key".into())).unwrap();
    let result = adapter.prepare(
        AdapterContext {
            base_url: &"https://openrouter.ai/api/v1".parse().unwrap(),
            credential: &key,
            upstream_model: model,
            account_options: &Default::default(),
        },
        request,
    )?;
    assert_eq!(result.path, "/api/v1/images");
    assert_eq!(result.headers["authorization"], "Bearer fixture-key");
    Ok(serde_json::from_slice(result.body.as_bytes().unwrap()).unwrap())
}

#[test]
fn muse_forwards_requested_size_and_delivers_successful_output_with_different_dimensions() {
    let request:OpenAiRequest=serde_json::from_value(json!({"model":"muse-image","prompt":"teapot","size":"1024x1024","response_format":"b64_json"})).unwrap();
    let body = prepare_model(&request, Operation::ImageGenerations, "meta/muse-image").unwrap();
    assert_eq!(body["size"], "1024x1024");
    let r = registry();
    let adapter = r
        .resolve(ProviderKind::OpenRouter, Operation::ImageGenerations)
        .unwrap();
    let mut decoder = adapter.response_decoder(&request, 1024 * 1024);
    // The actual fixture is 2x2: differing dimensions must not discard a valid image.
    let decoded=decoder.decode_buffered(json!({"created":123,"model":"meta/muse-image","data":[{"b64_json":STANDARD.encode(image()),"media_type":"image/png"}]}).to_string().into());
    assert!(matches!(decoded, Ok(DecodedResponse::Images(_))));
}

#[test]
fn grok_size_quality_and_reference_limits_preserve_caller_intent_before_submission() {
    let model = "x-ai/grok-imagine-image-2.0";
    for (size, resolution) in [("1024x1024", "1K"), ("2048x2048", "2K")] {
        let request: OpenAiRequest = serde_json::from_value(
            json!({"model":"image-fast","prompt":"red cup","size":size,"quality":"low"}),
        )
        .unwrap();
        let before = serde_json::to_value(&request).unwrap();
        let body = prepare_model(&request, Operation::ImageGenerations, model).unwrap();
        assert_eq!(body["resolution"], resolution);
        assert_eq!(body["aspect_ratio"], "1:1");
        assert_eq!(body["quality"], "low");
        assert!(body.get("size").is_none());
        assert_eq!(serde_json::to_value(&request).unwrap(), before);
    }
    let r = registry();
    let adapter = r
        .resolve(ProviderKind::OpenRouter, Operation::ImageEdits)
        .unwrap();
    for extra in [
        json!({"size":"1536x1024"}),
        json!({"quality":"high"}),
        json!({"image":["https://example/a.png","https://example/b.png","https://example/c.png","https://example/d.png"]}),
    ] {
        let mut body =
            json!({"model":"image-fast","prompt":"red cup","image":"https://example/ref.png"});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let req = serde_json::from_value(body).unwrap();
        assert!(matches!(
            adapter.validate_request(model, &req),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    let req=serde_json::from_value(json!({"model":"image-fast","prompt":"red cup","quality":"medium","image":["https://example/a.png","https://example/b.png","https://example/c.png"]})).unwrap();
    let body = prepare_model(&req, Operation::ImageEdits, model).unwrap();
    assert_eq!(body["quality"], "medium");
    assert_eq!(body["input_references"].as_array().unwrap().len(), 3);
}

#[test]
fn generation_and_edit_share_native_api_without_mutating_input_or_exposing_gateway_fields() {
    for uploaded in [false, true] {
        let mut req:OpenAiRequest=serde_json::from_value(json!({"model":"image-fast","prompt":"Make this cup red","n":1,"size":"1024x1024","response_format":"url","muxwing":{"media":{"upload_to_storage":true}}})).unwrap();
        let op = if uploaded {
            req.uploads = RequestUploads::Images(ImageUploads {
                images: vec![image()],
                mask: None,
            });
            Operation::ImageEdits
        } else {
            Operation::ImageGenerations
        };
        let before = serde_json::to_value(&req).unwrap();
        let output = prepare(&req, op).unwrap();
        assert_eq!(serde_json::to_value(&req).unwrap(), before);
        assert_eq!(output["model"], "bytedance-seed/seedream-5-0-flash");
        assert_eq!(output["size"], "1024x1024");
        assert!(output.get("response_format").is_none());
        assert!(output.get("muxwing").is_none());
        assert!(output.get("stream").is_none());
        assert_eq!(output["provider"]["allow_fallbacks"], false);
        if uploaded {
            let url = output["input_references"][0]["image_url"]["url"]
                .as_str()
                .unwrap();
            assert_eq!(
                STANDARD
                    .decode(url.strip_prefix("data:image/png;base64,").unwrap())
                    .unwrap(),
                image()
            );
        }
    }
    for fields in [
        json!({"image":["https://images.example/ref.png"]}),
        json!({"images":[{"image_url":"https://images.example/ref.png"}]}),
    ] {
        let mut body = json!({"model":"image-fast","prompt":"change cup","n":1});
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let req: OpenAiRequest = serde_json::from_value(body).unwrap();
        let out = prepare(&req, Operation::ImageEdits).unwrap();
        assert_eq!(
            out["input_references"][0]["image_url"]["url"],
            "https://images.example/ref.png"
        );
    }
}

#[test]
fn unsupported_controls_and_masks_skip_before_billable_requests() {
    let r = registry();
    let a = r
        .resolve(ProviderKind::OpenRouter, Operation::ImageGenerations)
        .unwrap();
    for fields in [
        json!({"stream":true}),
        json!({"partial_images":1}),
        json!({"background":"transparent"}),
        json!({"mask":"https://example/mask.png"}),
        json!({"n":2}),
        json!({"output_format":"png"}),
    ] {
        let mut body = json!({"model":"image-fast","prompt":"draw cup"});
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let req = serde_json::from_value(body).unwrap();
        assert!(matches!(
            a.validate_request("model", &req),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    for fields in [
        json!({"prompt":""}),
        json!({"n":0}),
        json!({"size":"0x10"}),
        json!({"size":"invalid"}),
        json!({"response_format":"invalid"}),
        json!({"image":"file:///tmp/private"}),
    ] {
        let mut body = json!({"model":"image-fast","prompt":"draw cup"});
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let req = serde_json::from_value(body).unwrap();
        assert!(matches!(
            a.validate_request("model", &req),
            Err(AdapterError::InvalidRequest)
        ));
    }
}

#[test]
fn native_images_use_shared_media_delivery_and_retain_true_billing() {
    let r = registry();
    let a = r
        .resolve(ProviderKind::OpenRouter, Operation::ImageGenerations)
        .unwrap();
    for format in [None, Some("url"), Some("b64_json")] {
        let mut body = json!({"model":"image-fast","prompt":"draw cup"});
        if let Some(f) = format {
            body["response_format"] = json!(f);
        }
        let req = serde_json::from_value(body).unwrap();
        assert_eq!(a.requires_media_storage(&req), format != Some("b64_json"));
        let mut decoder = a.response_decoder(&req, 1024 * 1024);
        let native = json!({"created":123,"data":[{"b64_json":STANDARD.encode(image()),"media_type":"image/png"}],"usage":{"prompt_tokens":22,"completion_tokens":4096,"total_tokens":4118,"cost":0.018}});
        let DecodedResponse::Images(out) =
            decoder.decode_buffered(native.to_string().into()).unwrap()
        else {
            panic!("must use gateway delivery");
        };
        assert_eq!(out.images[0].object.bytes, image());
        assert_eq!(
            out.format,
            if format == Some("b64_json") {
                ImageResponseFormat::B64Json
            } else {
                ImageResponseFormat::Url
            }
        );
        assert_eq!(decoder.metadata().usage.total, Some(4118));
        assert_eq!(
            decoder.metadata().usage.raw.as_ref().unwrap()["cost"],
            0.018
        );
        assert!(matches!(
            decoder.decode_buffered(Bytes::new()),
            Err(AdapterError::AfterTerminal)
        ));
    }
    let req = serde_json::from_value(json!({"model":"image-fast","prompt":"draw"})).unwrap();
    for data in [
        json!([]),
        json!([{"b64_json":"not base64"}]),
        json!([{"b64_json":STANDARD.encode(image()),"media_type":"image/jpeg"}]),
    ] {
        let mut decoder = a.response_decoder(&req, 1024 * 1024);
        assert!(
            decoder
                .decode_buffered(
                    json!({"created":123,"data":data,"usage":{"total_tokens":12,"cost":0.018}})
                        .to_string()
                        .into()
                )
                .is_err()
        );
        assert_eq!(decoder.metadata().usage.total, Some(12));
    }
}
