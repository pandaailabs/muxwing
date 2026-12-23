use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::ProviderKind,
    protocol::images::ImageUploads,
    providers::{
        AdapterContext, AdapterError, AdapterResolver, OpenAiRequest, Operation, ProviderAdapter,
    },
};
use muxwing_providers::{
    compatible::CompatibleProvider,
    registry::ProviderRegistry,
    seedream::{self, SeedreamAdapter, SeedreamEditAdapter},
};
use serde_json::{Value, json};

fn prepare(value: Value) -> Result<Value, AdapterError> {
    prepare_profile(value, None)
}

fn prepare_profile(
    value: Value,
    profile: Option<muxwing_core::protocol::images::ImageModelProfile>,
) -> Result<Value, AdapterError> {
    let url = url::Url::parse("https://example.com/api/v3").unwrap();
    let credential = Secret::parse("key", &SecretRef::Env("test".into())).unwrap();
    let mut request: OpenAiRequest = serde_json::from_value(value).unwrap();
    request.image_profile = profile;
    let prepared = SeedreamAdapter.prepare(
        AdapterContext {
            base_url: &url,
            credential: &credential,
            upstream_model: "seedream-deployment",
            account_options: &Default::default(),
        },
        &request,
    )?;
    assert_eq!(prepared.path, "/api/v3/images/generations");
    assert_eq!(prepared.headers["authorization"], "Bearer key");
    Ok(serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap())
}

fn seedream55(extra: Value) -> Result<Value, AdapterError> {
    let mut value = json!({"model":"seedream-5-5","prompt":"blue teapot","n":1});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    prepare_profile(
        value,
        Some(muxwing_core::protocol::images::ImageModelProfile::Seedream55),
    )
}

#[test]
fn seedream55_preserves_requested_sizes_transparency_formats_and_watermark() {
    for size in [
        "1K",
        "1.5K",
        "2K",
        "1024x1024",
        "2048x1152",
        "2048x2048",
        "512x512",
        "4K",
        "4096x4096",
        "1x1000000",
        "10xabc",
    ] {
        let output =
            seedream55(json!({"size":size,"background":"transparent","output_format":"png"}))
                .unwrap();
        assert_eq!(output["size"], size);
        assert_eq!(output["background"], "transparent");
        assert_eq!(output["output_format"], "png");
        assert_eq!(output["watermark"], false);
        assert!(output.get("image_profile").is_none());
    }
    let output = seedream55(
        json!({"size":"auto","background":"auto","watermark":true,"output_format":"jpeg"}),
    )
    .unwrap();
    assert!(output.get("size").is_none());
    assert_eq!(output["background"], "auto");
    assert_eq!(output["watermark"], true);
    assert_eq!(output["output_format"], "jpeg");
}

#[test]
fn seedream55_rejects_incompatible_semantics_before_submission() {
    for extra in [
        json!({"background":"transparent","output_format":"jpeg"}),
        json!({"output_format":"webp"}),
        json!({"sequential_image_generation":"disabled"}),
        json!({"optimize_prompt_options":{"mode":"fast"}}),
        json!({"seed":3}),
        json!({"layer_decomposition":true}),
    ] {
        assert!(
            matches!(
                seedream55(extra.clone()),
                Err(AdapterError::UnsupportedParameter(_))
            ),
            "{extra}"
        );
    }
    for extra in [json!({"watermark":"false"}), json!({"background":"bad"})] {
        assert!(
            matches!(seedream55(extra.clone()), Err(AdapterError::InvalidRequest)),
            "{extra}"
        );
    }
    assert!(seedream55(json!({"optimize_prompt_options":{"mode":"standard"}})).is_ok());
}

#[test]
fn seedream55_reference_shapes_limits_and_conflicts_are_checked() {
    let url = "https://images.example/a.png?signature=a%2Bb";
    for extra in [
        json!({"image":url}),
        json!({"image":[url]}),
        json!({"images":[{"image_url":url}]}),
    ] {
        let out = seedream55(extra).unwrap();
        assert!(out.get("images").is_none());
        assert!(out["image"] == url || out["image"] == json!([url]));
    }
    assert!(seedream55(json!({"image":vec![url;10]})).is_ok());
    assert!(matches!(
        seedream55(json!({"image":vec![url;11]})),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    for extra in [
        json!({"image":[]}),
        json!({"image":"file:///tmp/a.png"}),
        json!({"image":url,"images":[{"image_url":url}]}),
    ] {
        assert!(matches!(
            seedream55(extra),
            Err(AdapterError::InvalidRequest)
        ));
    }
}

#[test]
fn missing_watermark_is_disabled_for_text_and_json_reference_images() {
    for references in [Value::Null, json!(["https://example.com/reference.png"])] {
        let mut request = json!({"model":"alias","prompt":"Draw a blue cup","n":1});
        if !references.is_null() {
            request["image"] = references;
        }
        let output = prepare(request).unwrap();
        assert_eq!(output["watermark"], false);
    }
    for value in [false, true] {
        let output =
            prepare(json!({"model":"alias","prompt":"Draw a blue cup","watermark":value})).unwrap();
        assert_eq!(output["watermark"], value);
    }
}

#[test]
fn uploaded_images_use_detected_mime_and_keep_binary_contents() {
    let first = Bytes::from_static(b"\x89PNG\r\n\x1a\nfixture");
    let second = Bytes::from_static(b"\xff\xd8\xfffixture");
    let mut request: OpenAiRequest = serde_json::from_value(
        json!({"model":"alias","prompt":"Combine images","n":1,"watermark":"false"}),
    )
    .unwrap();
    request.uploads = muxwing_core::protocol::uploads::RequestUploads::Images(ImageUploads {
        images: vec![first.clone(), second.clone()],
        mask: None,
    });
    let url = url::Url::parse("https://example.com/api/v3").unwrap();
    let credential = Secret::parse("key", &SecretRef::Env("test".into())).unwrap();
    let prepare = |request: &OpenAiRequest| {
        SeedreamEditAdapter.prepare(
            AdapterContext {
                base_url: &url,
                credential: &credential,
                upstream_model: "seedream-deployment",
                account_options: &Default::default(),
            },
            request,
        )
    };
    let prepared = prepare(&request).unwrap();
    assert_eq!(prepared.path, "/api/v3/images/generations");
    let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(body["watermark"], false);
    for (index, prefix, source) in [
        (0, "data:image/png;base64,", first),
        (1, "data:image/jpeg;base64,", second),
    ] {
        let encoded = body["image"][index]
            .as_str()
            .unwrap()
            .strip_prefix(prefix)
            .unwrap();
        assert_eq!(STANDARD.decode(encoded).unwrap(), source);
    }
    request.fields.remove("watermark");
    let prepared = prepare(&request).unwrap();
    let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(body["watermark"], false);
    request.fields.insert(
        "watermark".into(),
        serde_json::value::to_raw_value("true").unwrap(),
    );
    let prepared = prepare(&request).unwrap();
    let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(body["watermark"], true);
    request.uploads.images_mut().unwrap().mask = Some(Bytes::from_static(b"mask"));
    assert!(matches!(
        prepare(&request),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    request.uploads.images_mut().unwrap().mask = None;
    request.uploads.images_mut().unwrap().images = vec![Bytes::from_static(b"invalid image")];
    assert!(prepare(&request).is_err());
}

#[test]
fn registration_is_operation_specific() {
    use muxwing_core::providers::Provider;
    let mut provider = CompatibleProvider::default();
    assert!(provider.adapter(Operation::ImageGenerations).is_none());
    seedream::register(&mut provider).unwrap();
    assert!(seedream::register(&mut provider).is_err());
    let mut registry = ProviderRegistry::new(std::sync::Arc::new(
        muxwing_config::credentials::LocalCredentials,
    ));
    registry.register(ProviderKind::Byteplus, provider).unwrap();
    assert!(
        registry
            .resolve(ProviderKind::Byteplus, Operation::ImageGenerations)
            .is_some()
    );
    assert!(
        registry
            .resolve(ProviderKind::Google, Operation::ImageGenerations)
            .is_none()
    );
    assert!(!Operation::ImageGenerations.allows_ambiguous_replay());
    assert!(Operation::Chat.allows_ambiguous_replay());
}

#[test]
fn default_url_and_explicit_base64_keep_reference_images_and_vendor_fields() {
    let request = json!({"model":"alias","prompt":"Draw a crab","n":1,"size":"auto",
        "image":["https://cdn.example/a.png?signature=a%2Bb", "https://cdn.example/b.png"],
        "watermark":false,"opaque":{"keep":true}});
    let output = prepare(request.clone()).unwrap();
    assert_eq!(output["response_format"], "url");
    assert!(output.get("sequential_image_generation").is_none());
    assert_eq!(output["model"], "seedream-deployment");
    assert!(output.get("n").is_none());
    assert!(output.get("size").is_none());
    for name in ["image", "prompt", "watermark", "opaque"] {
        assert_eq!(output[name], request[name]);
    }
    let output = prepare(json!({"model":"alias","prompt":"Draw a crab","response_format":"b64_json",
        "size":"2048x2048","sequential_image_generation":"auto","sequential_image_generation_options":{"max_images":3}})).unwrap();
    assert_eq!(output["response_format"], "b64_json");
    assert_eq!(output["size"], "2048x2048");
    assert_eq!(output["sequential_image_generation"], "auto");
    assert_eq!(
        output["sequential_image_generation_options"]["max_images"],
        3
    );
}

#[test]
fn explicit_single_image_option_is_preserved() {
    let output = prepare(json!({"model":"alias","prompt":"Draw a crab","n":1,
        "sequential_image_generation":"disabled"}))
    .unwrap();
    assert_eq!(output["sequential_image_generation"], "disabled");
}

#[test]
fn unsupported_semantics_fail_before_the_billable_request() {
    for fields in [
        json!({"n":2}),
        json!({"n":0}),
        json!({"n":1,"sequential_image_generation":"auto"}),
        json!({"stream":true}),
        json!({"background":"transparent"}),
        json!({"quality":"high"}),
        json!({"style":"vivid"}),
    ] {
        let mut request = json!({"model":"alias","prompt":"Draw a crab"});
        request
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert!(matches!(
            prepare(request),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    assert!(prepare(json!({"model":"alias","prompt":" "})).is_err());
}

#[test]
fn response_preserves_image_usage_and_signed_urls_even_on_partial_failure() {
    let request: OpenAiRequest =
        serde_json::from_value(json!({"model":"alias","prompt":"draw"})).unwrap();
    let response = json!({"model":"seedream-deployment","created":123,"data":[{"url":"https://cdn.example/img?sig=a%2Bb","size":"2048x2048"}],
        "usage":{"generated_images":1,"output_tokens":16384,"total_tokens":16384}});
    let source = Bytes::from(serde_json::to_vec(&response).unwrap());
    let mut decoder = SeedreamAdapter.response_decoder(&request, 1024);
    let normalized: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(source)
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert!(normalized.get("usage").is_none());
    assert_eq!(normalized["muxwing"]["provider_usage"], response["usage"]);
    assert_eq!(normalized["data"], response["data"]);
    assert_eq!(decoder.metadata().usage.output, Some(16384));
    assert_eq!(decoder.metadata().usage.input, None);
    assert_eq!(
        decoder.metadata().usage.raw.as_ref().unwrap()["generated_images"],
        1
    );
    let mut failed = response.clone();
    failed["data"]
        .as_array_mut()
        .unwrap()
        .push(json!({"error":{"code":"GenerationFailed"}}));
    let partial = decoder
        .decode_buffered(Bytes::from(serde_json::to_vec(&failed).unwrap()))
        .unwrap();
    let partial: Value = serde_json::from_slice(&partial.into_json().unwrap()).unwrap();
    assert_eq!(partial["data"], response["data"]);
    assert!(partial.get("usage").is_none());
    assert_eq!(partial["muxwing"]["provider_usage"], response["usage"]);
    assert_eq!(partial["muxwing"]["status"], "partial_success");
    assert_eq!(partial["muxwing"]["image_errors"][0]["image_index"], 1);
    assert!(!decoder.metadata().failed);
    assert!(decoder.metadata().partial);
    assert_eq!(decoder.metadata().usage.output, Some(16384));
    for response in [
        json!({"created":123,"data":[]}),
        json!({"created":123,"data":[{}]}),
        json!({"created":123,"data":[{"url":""}]}),
        json!({"error":{"code":"Failed"}}),
    ] {
        let mut decoder = SeedreamAdapter.response_decoder(&request, 1024);
        assert!(
            decoder
                .decode_buffered(Bytes::from(serde_json::to_vec(&response).unwrap()))
                .is_err()
        );
    }
}

#[test]
fn null_native_usage_is_not_returned_as_standard_image_usage() {
    let request: OpenAiRequest =
        serde_json::from_value(json!({"model":"alias","prompt":"draw"})).unwrap();
    let response = json!({"created":123,"data":[{"url":"https://cdn.example/image"}],"usage":null});
    let mut decoder = SeedreamAdapter.response_decoder(&request, 1024);
    let normalized: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(Bytes::from(serde_json::to_vec(&response).unwrap()))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert!(normalized.get("usage").is_none());
    assert_eq!(normalized["data"], response["data"]);
    assert_eq!(decoder.metadata().usage.input, None);
    assert_eq!(decoder.metadata().usage.total, None);
}
