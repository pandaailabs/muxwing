use bytes::Bytes;
use futures_util::TryStreamExt;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::{images::ImageUploads, uploads::RequestUploads},
    providers::{
        AdapterContext, AdapterError, OpenAiRequest, ProviderAdapter, ResponseDecoder,
        ResponseMode, UpstreamBody,
    },
};
use muxwing_providers::images::CompatibleImageAdapter;
use serde_json::{Value, json};

fn request(n: u32) -> OpenAiRequest {
    serde_json::from_value(
        json!({"model":"image","prompt":"draw","stream":true,"partial_images":2,"n":n}),
    )
    .unwrap()
}
fn decoder(edit: bool, n: u32) -> Box<dyn ResponseDecoder> {
    let adapter = if edit {
        CompatibleImageAdapter::edit()
    } else {
        CompatibleImageAdapter::generation()
    };
    adapter.response_decoder(&request(n), 4096)
}
fn event(edit: bool, partial: Option<u32>) -> Value {
    let operation = if edit {
        "image_edit"
    } else {
        "image_generation"
    };
    let mut v = json!({"type":format!("{operation}.{}",if partial.is_some(){"partial_image"}else{"completed"}),
        "b64_json":"aW1hZ2U=","created_at":1,"size":"1024x1024","quality":"high","background":"opaque","output_format":"png",
        "opaque":{"text":"中文","signature":"preserve"}});
    if let Some(index) = partial {
        v["partial_image_index"] = json!(index);
    } else {
        v["usage"] = json!({"input_tokens":2,"output_tokens":3,"total_tokens":5,"input_tokens_details":{"image_tokens":1,"text_tokens":1}});
    }
    v
}
fn frame(event: &Value) -> Bytes {
    format!(
        "event: {}\r\ndata: {event}\r\n\r\n",
        event["type"].as_str().unwrap()
    )
    .into()
}

#[test]
fn generation_and_edit_streams_preserve_all_bytes_across_every_network_split() {
    for edit in [false, true] {
        let wire = [frame(&event(edit, Some(0))), frame(&event(edit, None))].concat();
        for split in 0..=wire.len() {
            let mut d = decoder(edit, 1);
            let a = d.stream(Bytes::copy_from_slice(&wire[..split])).unwrap();
            let b = d.stream(Bytes::copy_from_slice(&wire[split..])).unwrap();
            assert_eq!([a.bytes.as_ref(), b.bytes.as_ref()].concat(), wire);
            assert!(b.terminal);
            d.finish_stream().unwrap();
            assert_eq!(d.metadata().usage.total, Some(5));
        }
    }
}

#[test]
fn missing_usage_unknown_types_wrong_order_and_truncation_cannot_look_complete() {
    let mut done = event(false, None);
    done.as_object_mut().unwrap().remove("usage");
    assert!(decoder(false, 1).stream(frame(&done)).is_err());
    for key in [
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "input_tokens_details",
    ] {
        let mut done = event(false, None);
        done["usage"].as_object_mut().unwrap().remove(key);
        assert!(decoder(false, 1).stream(frame(&done)).is_err());
    }
    for key in [
        "created_at",
        "b64_json",
        "size",
        "quality",
        "background",
        "output_format",
    ] {
        let mut done = event(false, None);
        done.as_object_mut().unwrap().remove(key);
        assert!(decoder(false, 1).stream(frame(&done)).is_err());
    }
    assert!(decoder(false, 1).stream(frame(&event(true, None))).is_err());
    assert!(
        decoder(false, 1)
            .stream(frame(&event(false, Some(1))))
            .is_err()
    );
    let mut d = decoder(false, 1);
    d.stream(frame(&event(false, Some(0)))).unwrap();
    assert!(matches!(
        d.finish_stream(),
        Err(AdapterError::MissingTerminal)
    ));
    assert!(d.stream(frame(&event(false, Some(0)))).is_err());
    let mut d = decoder(false, 1);
    d.stream(frame(&event(false, None))).unwrap();
    assert!(matches!(
        d.stream(frame(&event(false, None))),
        Err(AdapterError::AfterTerminal)
    ));
    assert!(
        decoder(false, 1)
            .stream(Bytes::from_static(b"data: [DONE]\n\n"))
            .is_err()
    );
    let mut d = decoder(false, 1);
    let valid = frame(&event(false, None));
    d.stream(valid.slice(..valid.len() - 2)).unwrap();
    assert!(d.finish_stream().is_err());
}

#[test]
fn only_the_requested_media_type_is_accepted_and_n_completions_are_required() {
    let mut headers = http::HeaderMap::new();
    headers.insert("content-type", "application/json".parse().unwrap());
    assert!(decoder(false, 1).mode(&headers).is_err());
    headers.insert(
        "content-type",
        "text/event-stream; charset=utf-8".parse().unwrap(),
    );
    assert!(matches!(
        decoder(false, 1).mode(&headers),
        Ok(ResponseMode::Sse)
    ));
    let mut d = decoder(false, 2);
    assert!(!d.stream(frame(&event(false, None))).unwrap().terminal);
    assert!(d.finish_stream().is_err());
    assert!(d.stream(frame(&event(false, None))).unwrap().terminal);
    d.finish_stream().unwrap();
    assert_eq!(
        d.metadata().usage.total,
        Some(5),
        "native usage snapshots are not multiplied"
    );
    let mut d = CompatibleImageAdapter::generation().response_decoder(&request(1), 32);
    assert!(d.stream(frame(&event(false, None))).is_err());
}

#[test]
fn buffered_images_preserve_standard_usage_and_extensions_without_fabricating_counts() {
    let value = json!({"created":1,"data":[{"url":"https://cdn.example/a.png"}],"vendor":"keep"});
    let bytes = Bytes::from(value.to_string());
    let mut d = decoder(false, 1);
    assert_eq!(
        d.decode_buffered(bytes.clone())
            .unwrap()
            .into_json()
            .unwrap(),
        bytes
    );
    assert!(d.metadata().usage.total.is_none());
    let mut bad = value;
    bad["usage"] = json!({"output_tokens":99});
    assert!(d.decode_buffered(Bytes::from(bad.to_string())).is_err());
    assert_eq!(
        d.metadata().usage.output,
        Some(99),
        "failed validation still retains billable usage"
    );
}

#[tokio::test]
async fn edit_multipart_preserves_images_mask_options_model_and_credentials() {
    let png = Bytes::from_static(b"\x89PNG\r\n\x1a\nfixture");
    let mut r = request(1);
    r.uploads = RequestUploads::Images(ImageUploads {
        images: vec![png.clone(), png.clone()],
        mask: Some(png),
    });
    let origin = "https://example.com/v1".parse().unwrap();
    let credential = Secret::parse("key", &SecretRef::Inline("key".into())).unwrap();
    let prepared = CompatibleImageAdapter::edit()
        .prepare(
            AdapterContext {
                base_url: &origin,
                credential: &credential,
                upstream_model: "native-model",
                account_options: &Default::default(),
            },
            &r,
        )
        .unwrap();
    assert_eq!(prepared.path, "/v1/images/edits");
    assert_eq!(prepared.headers["authorization"], "Bearer key");
    assert!(prepared.headers["authorization"].is_sensitive());
    let UpstreamBody::Stream(body) = prepared.body else {
        panic!("multipart must stream")
    };
    let body = body.try_collect::<Vec<_>>().await.unwrap().concat();
    let body = String::from_utf8_lossy(&body);
    assert_eq!(body.matches("name=\"image[]\"").count(), 2);
    for expected in [
        "name=\"mask\"",
        "native-model",
        "name=\"partial_images\"",
        "name=\"stream\"",
        "true",
    ] {
        assert!(body.contains(expected));
    }
}

#[test]
fn json_edits_use_official_images_references_and_reject_ambiguous_sources() {
    let origin = "https://example.com/v1".parse().unwrap();
    let credential = Secret::parse("key", &SecretRef::Inline("key".into())).unwrap();
    let prepare = |value: Value| {
        CompatibleImageAdapter::edit().prepare(
            AdapterContext {
                base_url: &origin,
                credential: &credential,
                upstream_model: "native-model",
                account_options: &Default::default(),
            },
            &serde_json::from_value(value).unwrap(),
        )
    };
    for reference in [
        json!({"image_url":"https://cdn.example/a.png"}),
        json!({"image_url":"data:image/png;base64,aW1hZ2U="}),
        json!({"file_id":"file-input"}),
    ] {
        let value = json!({"model":"alias","prompt":"edit","images":[reference],"mask":{"file_id":"file-mask"},"stream":true,"vendor":{"keep":true}});
        let output = prepare(value.clone()).unwrap();
        assert_eq!(output.headers["content-type"], "application/json");
        let body: Value = serde_json::from_slice(output.body.as_bytes().unwrap()).unwrap();
        assert_eq!(body["model"], "native-model");
        for name in ["images", "mask", "vendor", "stream"] {
            assert_eq!(body[name], value[name]);
        }
    }
    for reference in [
        json!({}),
        json!({"image_url":"bad url"}),
        json!({"file_id":""}),
        json!({"file_id":"a","image_url":"https://example.com/a"}),
    ] {
        assert!(prepare(json!({"model":"alias","prompt":"edit","images":[reference]})).is_err());
    }
    assert!(prepare(json!({"model":"alias","prompt":"edit","images":[]})).is_err());
    assert!(
        prepare(
            json!({"model":"alias","prompt":"edit","image":[{"image_url":"https://example.com/a"}]})
        )
        .is_err()
    );
}
