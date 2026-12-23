use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::ProviderKind,
    providers::{AdapterContext, OpenAiRequest, ProviderAdapter},
};
use muxwing_providers::dashscope_images::DashscopeImageAdapter;
use serde_json::{Value, json};

fn request(extra: Value) -> OpenAiRequest {
    let mut value = json!({"model":"image-alias","prompt":"a blue bird"});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

fn prepare(
    request: &OpenAiRequest,
    options: Value,
) -> Result<muxwing_core::providers::UpstreamRequest, muxwing_core::providers::AdapterError> {
    DashscopeImageAdapter::default().prepare(
        AdapterContext {
            base_url: &"https://example.test/api/v1".parse().unwrap(),
            credential: &Secret::parse("image-key", &SecretRef::Inline("image-key".into()))
                .unwrap(),
            upstream_model: "wan2.2-t2i-flash",
            account_options: options.as_object().unwrap(),
        },
        request,
    )
}

fn options() -> Value {
    json!({"image_origins":["https://images.example.test"]})
}

#[test]
fn native_submission_preserves_business_options_and_uses_explicit_image_count() {
    let upstream = prepare(&request(json!({"n":2,"size":"1024x768","response_format":"url",
        "dashscope_images":{"negative_prompt":"blur","seed":42,"steps":20,"prompt_extend":false,"watermark":true}
    })), options()).unwrap();
    assert_eq!(upstream.method, http::Method::POST);
    assert_eq!(
        upstream.path,
        "/api/v1/services/aigc/text2image/image-synthesis"
    );
    assert_eq!(upstream.headers["x-dashscope-async"], "enable");
    assert_eq!(upstream.headers["authorization"], "Bearer image-key");
    assert!(upstream.headers["authorization"].is_sensitive());
    let body: Value = serde_json::from_slice(upstream.body.as_bytes().unwrap()).unwrap();
    assert_eq!(
        body,
        json!({"model":"wan2.2-t2i-flash","input":{"prompt":"a blue bird","negative_prompt":"blur"},
        "parameters":{"n":2,"size":"1024*768","seed":42,"steps":20,"prompt_extend":false,"watermark":true}})
    );
    let upstream = prepare(&request(json!({})), options()).unwrap();
    let body: Value = serde_json::from_slice(upstream.body.as_bytes().unwrap()).unwrap();
    assert_eq!(
        body["parameters"]["n"], 1,
        "do not inherit the provider's four-image default"
    );
}

#[test]
fn unsupported_or_malformed_parameters_fail_before_task_submission() {
    for extra in [
        json!({"n":0}),
        json!({"n":5}),
        json!({"prompt":" "}),
        json!({"stream":true}),
        json!({"size":"1024*1024"}),
        json!({"size":"0x1024"}),
        json!({"quality":"hd"}),
        json!({"background":"transparent"}),
        json!({"output_format":"jpeg"}),
        json!({"user":"test"}),
        json!({"dashscope_images":{"steps":0}}),
        json!({"dashscope_images":{"seed":2147483648_u64}}),
        json!({"dashscope_images":{"unknown":true}}),
    ] {
        assert!(
            prepare(&request(extra.clone()), options()).is_err(),
            "accepted {extra}"
        );
    }
}

#[test]
fn account_options_validate_polling_limits_and_trusted_download_origins() {
    for invalid in [
        json!({}),
        json!({"image_origins":[]}),
        json!({"image_origins":["file:///tmp/image"]}),
        json!({"image_origins":["https://key@images.example.test"]}),
        json!({"image_origins":["https://images.example.test/subpath"]}),
        json!({"image_origins":["https://images.example.test?key=value"]}),
        json!({"image_origins":["https://images.example.test#fragment"]}),
    ] {
        assert!(
            prepare(&request(json!({})), invalid.clone()).is_err(),
            "accepted {invalid}"
        );
    }
    for extra in [
        json!({"poll_interval_ms":0}),
        json!({"poll_interval_ms":30001}),
        json!({"download_timeout_ms":0}),
        json!({"max_image_bytes":0}),
        json!({"unknown":1}),
    ] {
        let mut invalid = options();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(prepare(&request(json!({})), invalid).is_err());
    }
}

#[test]
fn extension_affinity_prevents_fallback_to_a_different_protocol() {
    let adapter = DashscopeImageAdapter::default();
    let native = request(json!({"dashscope_images":{"seed":7}}));
    let affinity = adapter.request_affinity(&native).unwrap().unwrap();
    assert_eq!(affinity.provider, ProviderKind::DashscopeImages);
    assert!(adapter.requires_media_storage(&native));
    let base64 = request(json!({"response_format":"b64_json"}));
    assert!(adapter.request_affinity(&base64).unwrap().is_none());
    assert!(!adapter.requires_media_storage(&base64));
}
