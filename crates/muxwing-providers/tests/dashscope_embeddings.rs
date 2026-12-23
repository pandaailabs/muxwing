use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use muxwing_config::credentials::LocalCredentials;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::ProviderKind,
    providers::{
        AdapterContext, AdapterError, AdapterResolver, OpenAiRequest, Operation, ProviderAdapter,
        ResponseMode,
    },
};
use muxwing_providers::{
    dashscope_embeddings::DashscopeEmbeddingAdapter,
    registry::{ProviderRegistry, register_builtin},
};
use serde_json::{Value, json};
use std::sync::Arc;

fn request(input: Value, extra: Value) -> OpenAiRequest {
    let mut value = json!({"model":"business-embedding","input":input});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

fn prepare(
    adapter: &dyn ProviderAdapter,
    request: &OpenAiRequest,
    model: &str,
) -> Result<muxwing_core::providers::UpstreamRequest, AdapterError> {
    adapter.prepare(
        AdapterContext {
            base_url: &"https://dashscope.example/compatible-mode/v1/"
                .parse()
                .unwrap(),
            credential: &Secret::parse("fixture-key", &SecretRef::Env("fixture".into())).unwrap(),
            upstream_model: model,
            account_options: &Default::default(),
        },
        request,
    )
}

fn native(dimensions: usize, count: usize) -> Value {
    let vector = (0..dimensions)
        .map(|index| [1.0, -2.5, 0.0, 0.125][index % 4])
        .collect::<Vec<_>>();
    json!({"object":"list","model":"text-embedding-v3","id":"vendor-request",
        "data":(0..count).map(|index| json!({"object":"embedding","index":index,"embedding":vector})).collect::<Vec<_>>(),
        "usage":{"total_tokens":7},"vendor_extension":{"preserved":true}})
}

fn decode(
    request: &OpenAiRequest,
    native: &Value,
) -> Result<(Value, muxwing_core::providers::ResponseMetadata), AdapterError> {
    let mut decoder = DashscopeEmbeddingAdapter.response_decoder(request, 8192);
    let body = decoder
        .decode_buffered(Bytes::from(native.to_string()))?
        .into_json()?;
    Ok((
        serde_json::from_slice(&body).unwrap(),
        decoder.metadata().clone(),
    ))
}

#[test]
fn registry_composes_the_embedding_adapter_without_changing_other_compatible_providers() {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    let request = request(
        json!(["first", "second"]),
        json!({"encoding_format":"base64","dimensions":64}),
    );
    let dashscope = registry
        .resolve(ProviderKind::Dashscope, Operation::Embeddings)
        .unwrap();
    let prepared = prepare(dashscope, &request, "text-embedding-v3").unwrap();
    assert_eq!(prepared.path, "/compatible-mode/v1/embeddings");
    assert!(prepared.headers["authorization"].is_sensitive());
    let native: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(native["model"], "text-embedding-v3");
    assert_eq!(native["input"], json!(["first", "second"]));
    assert_eq!(native["dimensions"], 64);
    assert_eq!(native["encoding_format"], "float");
    let xai = registry
        .resolve(ProviderKind::Xai, Operation::Embeddings)
        .unwrap();
    let prepared = prepare(xai, &request, "other-model").unwrap();
    let native: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(native["encoding_format"], "base64");
    for operation in [Operation::Chat, Operation::Responses] {
        assert!(
            registry
                .resolve(ProviderKind::Dashscope, operation)
                .is_some()
        );
    }
}

#[test]
fn requests_validate_the_documented_profile_and_do_not_swallow_unknown_fields() {
    for input in [
        Value::Null,
        json!(""),
        json!([]),
        json!(["valid", ""]),
        json!([1, 2]),
        json!([[1, 2]]),
        json!(vec!["text"; 11]),
    ] {
        assert!(
            prepare(
                &DashscopeEmbeddingAdapter,
                &request(input.clone(), json!({})),
                "text-embedding-v3"
            )
            .is_err(),
            "accepted {input}"
        );
    }
    for fields in [
        json!({"dimensions":0}),
        json!({"dimensions":65}),
        json!({"dimensions":2048}),
        json!({"dimensions":64.0}),
        json!({"dimensions":null}),
        json!({"encoding_format":null}),
        json!({"encoding_format":"binary"}),
        json!({"encoding_format":1}),
        json!({"user":"no-native-equivalent"}),
        json!({"unexpected":true}),
        json!({"stream":false}),
        json!({"stream":true}),
    ] {
        assert!(
            prepare(
                &DashscopeEmbeddingAdapter,
                &request(json!("text"), fields.clone()),
                "text-embedding-v3"
            )
            .is_err(),
            "accepted {fields}"
        );
    }
    assert!(
        prepare(
            &DashscopeEmbeddingAdapter,
            &request(json!(vec!["text"; 10]), json!({"dimensions":64})),
            "text-embedding-v3"
        )
        .is_ok()
    );
    assert!(matches!(
        prepare(
            &DashscopeEmbeddingAdapter,
            &request(json!("text"), json!({})),
            "text-embedding-v4"
        ),
        Err(AdapterError::UnsupportedParameter(_))
    ));
}

#[test]
fn omitted_and_explicit_float_preserve_vectors_and_map_only_actual_input_usage() {
    for fields in [json!({}), json!({"encoding_format":"float"})] {
        let native = native(1024, 1);
        let (response, metadata) = decode(&request(json!("text"), fields), &native).unwrap();
        assert_eq!(response["data"], native["data"]);
        assert_eq!(response["vendor_extension"], native["vendor_extension"]);
        assert_eq!(
            response["usage"],
            json!({"prompt_tokens":7,"total_tokens":7})
        );
        assert_eq!(response["muxwing"]["provider_usage"], native["usage"]);
        assert_eq!(
            response["muxwing"]["usage_derivations"]["prompt_tokens"],
            "total_tokens"
        );
        assert_eq!(metadata.actual_model.as_deref(), Some("text-embedding-v3"));
        assert_eq!(metadata.response_id.as_deref(), Some("vendor-request"));
        assert_eq!(metadata.usage.input, Some(7));
        assert_eq!(metadata.usage.total, Some(7));
        assert_eq!(metadata.usage.raw.as_ref(), Some(&native["usage"]));
        assert!(
            metadata.usage.output.is_none()
                && metadata.usage.cached.is_none()
                && metadata.usage.reasoning.is_none()
        );
    }
}

#[test]
fn base64_is_float32_little_endian_with_complete_index_binding() {
    let request = request(
        json!(["first", "second"]),
        json!({"dimensions":64,"encoding_format":"base64"}),
    );
    let mut native = native(64, 2);
    native["data"].as_array_mut().unwrap().swap(0, 1);
    let (response, _) = decode(&request, &native).unwrap();
    assert_eq!(response["data"][0]["index"], 1);
    assert_eq!(response["data"][1]["index"], 0);
    for item in response["data"].as_array().unwrap() {
        let bytes = STANDARD
            .decode(item["embedding"].as_str().unwrap())
            .unwrap();
        assert_eq!(bytes.len(), 64 * 4);
        assert_eq!(
            &bytes[..16],
            &[
                0x00, 0x00, 0x80, 0x3f, 0x00, 0x00, 0x20, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x3e
            ]
        );
        for (index, bytes) in bytes.chunks_exact(4).enumerate() {
            assert_eq!(
                f32::from_le_bytes(bytes.try_into().unwrap()),
                [1.0, -2.5, 0.0, 0.125][index % 4]
            );
        }
    }
}

#[test]
fn malformed_vectors_indexes_models_or_usage_never_become_success() {
    let request = request(
        json!(["first", "second"]),
        json!({"dimensions":64,"encoding_format":"base64"}),
    );
    for mutation in [
        "missing",
        "extra",
        "duplicate",
        "negative",
        "outside",
        "short",
        "long",
        "null",
        "string",
        "overflow",
        "wrong_object",
        "wrong_model",
        "missing_usage",
        "missing_total",
        "negative_total",
        "float_total",
        "prompt_mismatch",
        "error",
    ] {
        let mut value = native(64, 2);
        match mutation {
            "missing" => {
                value["data"].as_array_mut().unwrap().pop();
            }
            "extra" => {
                let duplicate = value["data"][0].clone();
                value["data"].as_array_mut().unwrap().push(duplicate);
            }
            "duplicate" => value["data"][1]["index"] = json!(0),
            "negative" => value["data"][0]["index"] = json!(-1),
            "outside" => value["data"][1]["index"] = json!(2),
            "short" => {
                value["data"][0]["embedding"].as_array_mut().unwrap().pop();
            }
            "long" => value["data"][0]["embedding"]
                .as_array_mut()
                .unwrap()
                .push(json!(1.0)),
            "null" => value["data"][0]["embedding"][0] = Value::Null,
            "string" => value["data"][0]["embedding"][0] = json!("1.0"),
            "overflow" => value["data"][0]["embedding"][0] = json!(1e300),
            "wrong_object" => value["data"][0]["object"] = json!("message"),
            "wrong_model" => value["model"] = json!("text-embedding-v4"),
            "missing_usage" => {
                value.as_object_mut().unwrap().remove("usage");
            }
            "missing_total" => value["usage"] = json!({}),
            "negative_total" => value["usage"]["total_tokens"] = json!(-1),
            "float_total" => value["usage"]["total_tokens"] = json!(7.0),
            "prompt_mismatch" => value["usage"]["prompt_tokens"] = json!(3),
            "error" => value["error"] = json!({"message":"failed"}),
            _ => unreachable!(),
        }
        assert!(decode(&request, &value).is_err(), "accepted {mutation}");
    }
}

#[test]
fn invalid_response_retains_vendor_billing_and_rejects_streaming() {
    let request = request(json!("text"), json!({"dimensions":64}));
    let mut value = native(64, 1);
    value["data"][0]["embedding"] = json!([1.0]);
    let mut decoder = DashscopeEmbeddingAdapter.response_decoder(&request, 8192);
    assert!(
        decoder
            .decode_buffered(Bytes::from(value.to_string()))
            .is_err()
    );
    assert_eq!(decoder.metadata().usage.raw.as_ref(), Some(&value["usage"]));
    assert_eq!(decoder.metadata().usage.input, Some(7));
    assert!(decoder.metadata().usage.output.is_none());
    let headers = HeaderMap::from_iter([(
        "content-type".parse().unwrap(),
        HeaderValue::from_static("application/json"),
    )]);
    assert!(matches!(
        decoder.mode(&headers).unwrap(),
        ResponseMode::Buffered
    ));
    let headers = HeaderMap::from_iter([(
        "content-type".parse().unwrap(),
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    )]);
    assert!(decoder.mode(&headers).is_err());
    assert!(decoder.stream(Bytes::from_static(b"data: {}\n\n")).is_err());
    assert!(decoder.finish_stream().is_err());
}
