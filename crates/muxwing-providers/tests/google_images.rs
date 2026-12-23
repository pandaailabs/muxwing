#![cfg(feature = "google")]
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::images::ImageUploads,
    providers::{AdapterContext, DecodedResponse, OpenAiRequest, ProviderAdapter},
};
use muxwing_providers::google::GoogleImageAdapter;
use serde_json::{Value, json};

fn image() -> Bytes {
    let mut out = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut out, image::ImageFormat::Png)
        .unwrap();
    out.into_inner().into()
}

fn request(value: Value) -> OpenAiRequest {
    serde_json::from_value(value).unwrap()
}
fn prepare(request: &OpenAiRequest) -> Result<Value, muxwing_core::providers::AdapterError> {
    let credential = Secret::parse("test-token", &SecretRef::Inline("test-token".into())).unwrap();
    let prepared = GoogleImageAdapter::generation().prepare(
        AdapterContext {
            base_url: &"https://aiplatform.googleapis.com/v1".parse().unwrap(),
            credential: &credential,
            upstream_model: "configured-image-model",
            account_options: json!({"project":"test-project","location":"global"})
                .as_object()
                .unwrap(),
        },
        request,
    )?;
    assert_eq!(
        prepared.path,
        if request.stream == Some(true) {
            "/v1/projects/test-project/locations/global/publishers/google/models/configured-image-model:streamGenerateContent?alt=sse"
        } else {
            "/v1/projects/test-project/locations/global/publishers/google/models/configured-image-model:generateContent"
        }
    );
    assert_eq!(prepared.headers["authorization"], "Bearer test-token");
    Ok(serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap())
}

#[test]
fn legacy_java_image_sizes_keep_their_aspect_ratio() {
    for (size, ratio) in [
        ("1024x1024", "1:1"),
        ("832x1248", "2:3"),
        ("1248x832", "3:2"),
        ("864x1184", "3:4"),
        ("1184x864", "4:3"),
        ("896x1152", "4:5"),
        ("1152x896", "5:4"),
        ("768x1344", "9:16"),
        ("1344x768", "16:9"),
        ("1536x672", "21:9"),
    ] {
        let native = prepare(&request(
            json!({"model":"image-alias","prompt":"Test","size":size}),
        ))
        .unwrap();
        assert_eq!(
            native["generationConfig"]["imageConfig"]["aspectRatio"],
            ratio
        );
        assert!(
            native["generationConfig"]["imageConfig"]
                .get("imageSize")
                .is_none()
        );
    }
    assert!(
        prepare(&request(
            json!({"model":"image-alias","prompt":"Test","size":"1344x768",
        "google":{"image_config":{"aspectRatio":"1:1"}}})
        ))
        .is_err()
    );
}

#[test]
fn custom_pixel_sizes_translate_without_a_local_preset_whitelist() {
    for (size, ratio, resolution) in [
        ("2048x1152", "16:9", Some("2K")),
        ("1152x2048", "9:16", Some("2K")),
        ("2040x1360", "3:2", Some("2K")),
        ("1024x1536", "2:3", Some("2K")),
        ("1664x2496", "2:3", Some("2K")),
        ("4096x2304", "16:9", Some("4K")),
        ("1000x700", "10:7", None),
        ("1008x432", "21:9", None),
    ] {
        let native = prepare(&request(
            json!({"model":"image-alias","prompt":"Test","size":size}),
        ))
        .unwrap();
        let image = &native["generationConfig"]["imageConfig"];
        assert_eq!(image["aspectRatio"], ratio);
        assert_eq!(image["imageSize"].as_str(), resolution);
    }
}

#[test]
fn generation_edits_and_url_references_use_official_vertex_types() {
    let mut req =
        request(json!({"model":"image-alias","prompt":"Draw a circle","n":1,"size":"2048x2048"}));
    let native = prepare(&req).unwrap();
    assert_eq!(
        native["generationConfig"]["responseModalities"],
        serde_json::to_value([
            google_cloud_aiplatform_v1::model::generation_config::Modality::Text,
            google_cloud_aiplatform_v1::model::generation_config::Modality::Image
        ])
        .unwrap()
    );
    assert_eq!(
        native["generationConfig"]["imageConfig"],
        json!({"aspectRatio":"1:1","imageSize":"2K"})
    );
    req.uploads = muxwing_core::protocol::uploads::RequestUploads::Images(ImageUploads {
        images: vec![image(), image()],
        mask: None,
    });
    let native = prepare(&req).unwrap();
    let parts = native["contents"][0]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(
        STANDARD
            .decode(parts[1]["inlineData"]["data"].as_str().unwrap())
            .unwrap(),
        image()
    );
    assert_eq!(parts[2]["inlineData"]["mimeType"], "image/png");
    let req = request(
        json!({"model":"image-alias","prompt":"Edit","image":["https://cdn.example/a.png?signature=test"],"google":{"image_config":{"aspectRatio":"16:9","imageSize":"2K"}}}),
    );
    assert_eq!(
        prepare(&req).unwrap()["contents"][0]["parts"][1]["fileData"]["fileUri"],
        "https://cdn.example/a.png?signature=test"
    );
}

#[test]
fn native_image_parts_preserve_successes_text_signature_and_billable_usage() {
    let req = request(json!({"model":"image-alias","prompt":"Draw"}));
    let mut decoder = GoogleImageAdapter::generation().response_decoder(&req, 65536);
    let native = json!({"responseId":"google-image-response","modelVersion":"native-image-model","createTime":"2026-01-01T00:00:00Z",
    "usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":100,"thoughtsTokenCount":3,"totalTokenCount":108},
    "candidates":[{"finishReason":"STOP","content":{"role":"model","parts":[
        {"text":"Generated a circle."}, {"inlineData":{"mimeType":"application/unknown","data":"eA=="}},
        {"inlineData":{"mimeType":"image/png","data":STANDARD.encode(image())},"thoughtSignature":"c2ln"}
    ]}}]});
    let DecodedResponse::Images(images) = decoder
        .decode_buffered(Bytes::from(native.to_string()))
        .unwrap()
    else {
        panic!("native images were not decoded");
    };
    assert_eq!(images.images.len(), 1);
    assert_eq!(images.images[0].index, 1);
    assert_eq!(images.images[0].object.bytes, image());
    assert_eq!(
        images.images[0].extra_content.as_ref().unwrap()["google"]["thought_signature"],
        "c2ln"
    );
    assert_eq!(images.text, "Generated a circle.");
    assert_eq!(images.failures[0].image_index, 0);
    assert!(decoder.metadata().partial);
    assert_eq!(decoder.metadata().usage.output, Some(103));
    assert_eq!(
        decoder.metadata().response_id.as_deref(),
        Some("google-image-response")
    );
    let mut decoder = GoogleImageAdapter::generation().response_decoder(&req, 65536);
    assert!(decoder.decode_buffered(Bytes::from(json!({"usageMetadata":{"totalTokenCount":5},"promptFeedback":{"blockReason":"SAFETY"}}).to_string())).is_err());
    assert_eq!(decoder.metadata().usage.total, Some(5));
}

#[test]
fn unsupported_options_are_rejected_before_inference_and_base64_does_not_require_storage() {
    for field in [
        json!({"size":"0x1536"}),
        json!({"quality":"high"}),
        json!({"stream":true,"partial_images":1}),
        json!({"n":2}),
        json!({"size":"2048x2048","google":{"image_config":{"aspectRatio":"16:9"}}}),
    ] {
        let mut value = json!({"model":"image-alias","prompt":"Draw"});
        value
            .as_object_mut()
            .unwrap()
            .extend(field.as_object().unwrap().clone());
        assert!(prepare(&request(value)).is_err());
    }
    let mut req =
        request(json!({"model":"image-alias","prompt":"Draw","response_format":"b64_json"}));
    assert!(!GoogleImageAdapter::generation().requires_media_storage(&req));
    req.uploads = muxwing_core::protocol::uploads::RequestUploads::Images(ImageUploads {
        images: vec![image()],
        mask: Some(image()),
    });
    assert!(prepare(&req).is_err());
    assert!(
        GoogleImageAdapter::generation()
            .requires_media_storage(&request(json!({"model":"image-alias","prompt":"Draw"})))
    );
}

fn stream_request() -> OpenAiRequest {
    request(json!({"model":"image-alias","prompt":"Draw","stream":true,"partial_images":0}))
}

fn native_image() -> Value {
    json!({"inlineData":{"mimeType":"image/png","data":STANDARD.encode(image())},"thoughtSignature":"c2ln"})
}

fn native_usage() -> Value {
    json!({"promptTokenCount":5,"candidatesTokenCount":103,"thoughtsTokenCount":2,"totalTokenCount":110,
        "promptTokensDetails":[{"modality":"TEXT","tokenCount":3},{"modality":"IMAGE","tokenCount":2}],
        "candidatesTokensDetails":[{"modality":"IMAGE","tokenCount":100},{"modality":"TEXT","tokenCount":3}]})
}

fn finished_native() -> Value {
    json!({"responseId":"native-image-id","modelVersion":"native-image-model","createTime":"2026-01-01T00:00:00Z",
        "candidates":[{"index":0,"finishReason":"STOP","content":{"role":"model","parts":[native_image()]}}],
        "usageMetadata":native_usage()})
}

fn sse(value: &Value) -> Bytes {
    format!("data: {value}\n\n").into()
}

#[test]
fn explicit_native_image_policy_rejections_preserve_usage_in_json_and_sse() {
    use muxwing_core::providers::AdapterError;
    let mut refusals = Vec::new();
    for reason in [
        "SAFETY",
        "BLOCKLIST",
        "PROHIBITED_CONTENT",
        "MODEL_ARMOR",
        "JAILBREAK",
    ] {
        refusals.push(json!({"promptFeedback":{"blockReason":reason}}));
    }
    for reason in [
        "SAFETY",
        "RECITATION",
        "BLOCKLIST",
        "PROHIBITED_CONTENT",
        "SPII",
        "MODEL_ARMOR",
        "IMAGE_SAFETY",
        "IMAGE_PROHIBITED_CONTENT",
    ] {
        refusals.push(json!({"candidates":[{"finishReason":reason}]}));
    }
    for mut native in refusals {
        native["usageMetadata"] = native_usage();
        for adapter in [GoogleImageAdapter::generation(), GoogleImageAdapter::edit()] {
            for stream in [false, true] {
                let req = request(json!({"model":"image-alias","prompt":"Draw","stream":stream}));
                let mut decoder = adapter.response_decoder(&req, 65536);
                let rejected = if stream {
                    matches!(
                        decoder.stream(sse(&native)),
                        Err(AdapterError::ImageGenerationRejected)
                    )
                } else {
                    matches!(
                        decoder.decode_buffered(Bytes::from(native.to_string())),
                        Err(AdapterError::ImageGenerationRejected)
                    )
                };
                assert!(rejected, "stream={stream} native={native}");
                assert!(decoder.metadata().failed);
                assert_eq!(decoder.metadata().usage.total, Some(110));
            }
        }
    }
}

#[test]
fn unknown_or_missing_native_images_are_not_assumed_to_be_policy_rejections() {
    use muxwing_core::providers::AdapterError;
    for mut native in [
        json!({}),
        json!({"promptFeedback":{"blockReason":"OTHER"}}),
        json!({"promptFeedback":{"blockReason":"FUTURE_UNKNOWN_REASON"}}),
        json!({"candidates":[{"finishReason":"STOP"}]}),
        json!({"candidates":[{"finishReason":"NO_IMAGE"}]}),
        json!({"candidates":[{"finishReason":"OTHER"}]}),
        json!({"candidates":[{"finishReason":"MAX_TOKENS"}]}),
        json!({"candidates":[{"finishReason":"IMAGE_OTHER"}]}),
    ] {
        native["usageMetadata"] = native_usage();
        let req = request(json!({"model":"image-alias","prompt":"Draw"}));
        let mut decoder = GoogleImageAdapter::generation().response_decoder(&req, 65536);
        assert!(
            matches!(
                decoder.decode_buffered(Bytes::from(native.to_string())),
                Err(AdapterError::InvalidResponse)
            ),
            "{native}"
        );
    }
}

fn output_events(bytes: &[u8]) -> Vec<Value> {
    use muxwing_core::protocol::sse::StreamDecoder;
    let mut framing = muxwing_providers::sse::SseDecoder::new(65536);
    let events = framing.feed(bytes).unwrap();
    framing.finish().unwrap();
    events
        .into_iter()
        .map(|event| {
            let value: Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(event.event.as_deref(), value["type"].as_str());
            value
        })
        .collect()
}

#[test]
fn native_stream_request_requires_neither_storage_nor_preview_support() {
    let req = stream_request();
    assert!(!GoogleImageAdapter::generation().requires_media_storage(&req));
    assert_eq!(
        prepare(&req).unwrap()["generationConfig"]["responseModalities"],
        serde_json::to_value([
            google_cloud_aiplatform_v1::model::generation_config::Modality::Text,
            google_cloud_aiplatform_v1::model::generation_config::Modality::Image,
        ])
        .unwrap()
    );
    for fields in [
        json!({"response_format":"url"}),
        json!({"partial_images":1}),
        json!({"n":2}),
    ] {
        let mut value = serde_json::to_value(&req).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert!(prepare(&request(value)).is_err());
    }
}

#[test]
fn fragmented_generation_and_edit_streams_emit_complete_images_with_real_usage() {
    for (adapter, kind) in [
        (
            GoogleImageAdapter::generation(),
            "image_generation.completed",
        ),
        (GoogleImageAdapter::edit(), "image_edit.completed"),
    ] {
        let mut decoder = adapter.response_decoder(&stream_request(), 65536);
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            "text/event-stream; charset=utf-8".parse().unwrap(),
        );
        assert!(matches!(
            decoder.mode(&headers).unwrap(),
            muxwing_core::providers::ResponseMode::Sse
        ));
        headers.insert(
            http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        assert!(decoder.mode(&headers).is_err());
        let first = decoder.stream(sse(&json!({"responseId":"native-image-id","candidates":[{"content":{"parts":[{"text":"Here is your image."}]}}],"usageMetadata":{"trafficType":"ON_DEMAND"}}))).unwrap();
        assert!(!first.has_output && !first.terminal && first.bytes.is_empty());
        let source = sse(&finished_native());
        let mut output = Vec::new();
        for bytes in source.chunks(1) {
            output.extend_from_slice(&decoder.stream(Bytes::copy_from_slice(bytes)).unwrap().bytes);
        }
        assert!(decoder.finish_stream().unwrap().is_empty());
        let events = output_events(&output);
        assert_eq!(events.len(), 1);
        let value = &events[0];
        assert_eq!(value["type"], kind);
        assert_eq!(value["model"], "native-image-model");
        assert_eq!(value["id"], "native-image-id");
        assert_eq!(value["size"], "2x2");
        assert_eq!(value["output_format"], "png");
        assert_eq!(value["created_at"], 1767225600_u64);
        assert_eq!(
            STANDARD
                .decode(value["b64_json"].as_str().unwrap())
                .unwrap(),
            image()
        );
        assert_eq!(
            value["extra_content"]["google"]["thought_signature"],
            "c2ln"
        );
        assert_eq!(value["muxwing"]["text"], "Here is your image.");
        assert_eq!(
            value["usage"],
            json!({"input_tokens":5,"output_tokens":105,"total_tokens":110,"input_tokens_details":{"text_tokens":3,"image_tokens":2}})
        );
        assert_eq!(decoder.metadata().usage.raw, Some(native_usage()));
        assert_eq!(
            decoder.metadata().response_id.as_deref(),
            Some("native-image-id")
        );
        assert!(!decoder.metadata().partial);
        assert!(decoder.stream(source).is_err());
    }
}

#[test]
fn final_usage_may_follow_the_image_but_stale_or_missing_counts_cannot_complete_it() {
    let mut native = finished_native();
    native.as_object_mut().unwrap().remove("usageMetadata");
    let mut decoder = GoogleImageAdapter::generation().response_decoder(&stream_request(), 65536);
    decoder
        .stream(sse(&json!({"usageMetadata":native_usage()})))
        .unwrap();
    let chunk = decoder.stream(sse(&native)).unwrap();
    assert!(!chunk.has_output && !chunk.terminal);
    assert!(decoder.finish_stream().is_err());
    let chunk = decoder
        .stream(sse(&json!({"usageMetadata":native_usage()})))
        .unwrap();
    assert!(chunk.has_output && chunk.terminal);
    assert!(decoder.finish_stream().is_ok());
    for malformed in [
        json!({"totalTokenCount":110}),
        json!({"promptTokenCount":5,"candidatesTokenCount":105,"totalTokenCount":110}),
        json!({"promptTokenCount":5,"candidatesTokenCount":105,"totalTokenCount":110,"promptTokensDetails":[{"modality":"TEXT","tokenCount":4}]}),
        json!({"promptTokenCount":5,"candidatesTokenCount":105,"totalTokenCount":110,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":5}]}),
    ] {
        let mut decoder =
            GoogleImageAdapter::generation().response_decoder(&stream_request(), 65536);
        let mut native = finished_native();
        native["usageMetadata"] = malformed.clone();
        assert!(decoder.stream(sse(&native)).is_err());
        assert_eq!(decoder.metadata().usage.raw, Some(malformed));
    }
}

#[test]
fn invalid_image_parts_do_not_discard_successful_images_or_duplicate_accounting() {
    let mut decoder = GoogleImageAdapter::generation().response_decoder(&stream_request(), 65536);
    let mut native = finished_native();
    native["candidates"][0]["content"]["parts"] = json!([
        {"inlineData":{"mimeType":"image/png","data":STANDARD.encode(b"\x89PNG\r\n\x1a\ninvalid")}},
        native_image(),
        {"inlineData":{"mimeType":"application/unknown","data":"eA=="}},
        native_image()
    ]);
    let chunk = decoder.stream(sse(&native)).unwrap();
    let events = output_events(&chunk.bytes);
    assert_eq!(events.len(), 2);
    for (event, index) in events.iter().zip([1, 3]) {
        assert_eq!(event["muxwing"]["image_index"], index);
        assert_eq!(event["muxwing"]["status"], "partial_success");
        assert_eq!(
            event["muxwing"]["image_errors"].as_array().unwrap().len(),
            2
        );
        assert_eq!(event["muxwing"]["usage_scope"], "upstream_request");
        assert_eq!(event["usage"]["total_tokens"], 110);
    }
    assert!(decoder.metadata().partial);
    assert_eq!(decoder.metadata().usage.total, Some(110));
    assert!(decoder.finish_stream().is_ok());
}

#[test]
fn streams_reject_truncation_excess_size_changed_identity_and_upstream_errors() {
    let native = finished_native();
    let bytes = sse(&native);
    let mut decoder = GoogleImageAdapter::generation().response_decoder(&stream_request(), 65536);
    decoder.stream(bytes.slice(..bytes.len() - 1)).unwrap();
    assert!(decoder.finish_stream().is_err());
    let mut decoder = GoogleImageAdapter::generation().response_decoder(&stream_request(), 128);
    assert!(decoder.stream(bytes).is_err());
    for bad in [
        json!({"responseId":"other-id","usageMetadata":native_usage()}),
        json!({"error":{"code":500},"usageMetadata":native_usage()}),
        json!({"candidates":[{"index":1,"finishReason":"STOP"}],"usageMetadata":native_usage()}),
    ] {
        let mut decoder =
            GoogleImageAdapter::generation().response_decoder(&stream_request(), 65536);
        decoder
            .stream(sse(&json!({"responseId":"native-image-id"})))
            .unwrap();
        assert!(decoder.stream(sse(&bad)).is_err());
        assert_eq!(decoder.metadata().usage.total, Some(110));
    }
}
