use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::{images::ImageUploads, uploads::RequestUploads},
    providers::{
        AdapterContext, AdapterError, AttemptPreparation, DecodedResponse, OpenAiRequest,
        PreparationContext, PreparedAttempt, ProviderAdapter, UpstreamRequest,
    },
};
use muxwing_providers::images::CompatibleImageAdapter;
use serde_json::{Value, json};
use std::{
    io::Cursor,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn request(extra: Value) -> OpenAiRequest {
    let mut value = json!({"model":"business-image","prompt":"A blue bird on a branch","n":1,"response_format":"b64_json"});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}
fn image(format: image::ImageFormat) -> Bytes {
    let mut output = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 3)
        .write_to(&mut output, format)
        .unwrap();
    output.into_inner().into()
}
fn compatibility_options(extra: Value) -> Value {
    let mut options = json!({"reference_mode":"multipart_png","max_references":1,"max_images":1,"allow_mask":false,"sizes":["1024x1024"],"default_size":"1024x1024","drop_fields":["watermark","optimize_prompt_options"]});
    options
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    json!({"images":options})
}

fn secret() -> Secret {
    Secret::parse("pai-secret", &SecretRef::Inline("pai-secret".into())).unwrap()
}
fn prepare(req: &OpenAiRequest, options: Value) -> Result<UpstreamRequest, AdapterError> {
    let options = compatibility_options(options);
    CompatibleImageAdapter::generation().prepare(
        AdapterContext {
            base_url: &"https://eas.example/api/predict/image/v1".parse().unwrap(),
            credential: &secret(),
            upstream_model: "configured-native-model",
            account_options: options.as_object().unwrap(),
        },
        req,
    )
}
async fn deferred(req: &OpenAiRequest, options: Value) -> Result<PreparedAttempt, AdapterError> {
    let adapter = CompatibleImageAdapter::generation();
    let options = compatibility_options(options);
    let credential = secret();
    let base_url = "https://eas.example/api/predict/image/v1".parse().unwrap();
    let prepared = adapter.prepare_attempt(
        PreparationContext {
            adapter: AdapterContext {
                base_url: &base_url,
                credential: &credential,
                upstream_model: "configured-native-model",
                account_options: options.as_object().unwrap(),
            },
            caller: "test",
            continuation_keys: None,
            target_binding: "test",
            credential: Arc::new(credential.clone()),
            deadline: Instant::now() + Duration::from_secs(3),
            max_event_bytes: 1024,
            max_response_bytes: 16 * 1024 * 1024,
        },
        req,
    );
    match prepared {
        AttemptPreparation::Ready(r) => r,
        AttemptPreparation::Deferred(f) => f.await,
    }
}
async fn body(request: UpstreamRequest) -> Vec<u8> {
    match request.body {
        muxwing_core::providers::UpstreamBody::Bytes(b) => b.to_vec(),
        muxwing_core::providers::UpstreamBody::Stream(mut s) => {
            let mut b = Vec::new();
            while let Some(chunk) = s.next().await {
                b.extend_from_slice(&chunk.unwrap())
            }
            b
        }
    }
}

#[test]
fn text_submission_uses_configured_model_and_filters_seedream_hints() {
    let r = prepare(
        &request(json!({"watermark":false,"optimize_prompt_options":{"mode":"standard"},"seed":7})),
        json!({}),
    )
    .unwrap();
    assert_eq!(r.path, "/api/predict/image/v1/images/generations");
    assert_eq!(r.headers["authorization"], "Bearer pai-secret");
    assert!(r.headers["authorization"].is_sensitive());
    let b: Value = serde_json::from_slice(r.body.as_bytes().unwrap()).unwrap();
    assert_eq!(
        b,
        json!({"model":"configured-native-model","prompt":"A blue bird on a branch","n":1,"size":"1024x1024","seed":7,"response_format":"b64_json"})
    );
}

#[test]
fn compatibility_preserves_multiline_prompts_and_uses_configured_capabilities() {
    let prompt = "Draw a new scene:\nPreserve the character's identity.\nA \"quiet\" garden.";
    let req = request(json!({"prompt":prompt,"size":"1536x1024","n":3,"quality":"high"}));
    let native = prepare(
        &req,
        json!({"sizes":["1536x1024"],"default_size":"1536x1024","max_images":3}),
    )
    .unwrap();
    let value: Value = serde_json::from_slice(native.body.as_bytes().unwrap()).unwrap();
    assert_eq!(value["prompt"], prompt);
    assert_eq!(value["size"], "1536x1024");
    assert_eq!(value["n"], 3);
    assert_eq!(value["quality"], "high");
}

#[test]
fn random_seed_is_opt_in_fresh_and_preserves_explicit_values() {
    let encode = |extra, options| {
        let r = prepare(&request(extra), options).unwrap();
        serde_json::from_slice::<Value>(r.body.as_bytes().unwrap()).unwrap()
    };
    for options in [json!({}), json!({"random_seed":false})] {
        assert!(encode(json!({}), options).get("seed").is_none());
    }
    for seed in [json!(0), json!(42), json!(u64::MAX)] {
        assert_eq!(
            encode(json!({"seed":seed}), json!({"random_seed":true}))["seed"],
            seed
        );
    }
    let mut seeds = std::collections::HashSet::new();
    for extra in [json!({}), json!({"seed":null})] {
        for _ in 0..4 {
            let value = encode(extra.clone(), json!({"random_seed":true}));
            let seed = value["seed"].as_u64().unwrap();
            assert!(seed <= i32::MAX as u64);
            seeds.insert(seed);
        }
    }
    assert!(
        seeds.len() > 1,
        "missing seeds must not use a fixed default"
    );
    assert!(
        prepare(
            &request(json!({"seed":42})),
            json!({"random_seed":true,"drop_fields":["seed"]})
        )
        .is_err()
    );
}

#[tokio::test]
async fn reference_edits_send_random_or_explicit_seed_as_a_multipart_field() {
    for extra in [
        json!({}),
        json!({"seed":null}),
        json!({"seed":0}),
        json!({"seed":42}),
    ] {
        let mut req = request(extra.clone());
        req.uploads = RequestUploads::Images(ImageUploads {
            images: vec![image(image::ImageFormat::Png)],
            mask: None,
        });
        let native = deferred(&req, json!({"random_seed":true}))
            .await
            .unwrap()
            .request;
        assert_eq!(native.path, "/api/predict/image/v1/images/edits");
        let bytes = body(native).await;
        let text = String::from_utf8_lossy(&bytes);
        assert_eq!(text.matches("name=\"seed\"").count(), 1);
        let seed = text
            .split("name=\"seed\"\r\n\r\n")
            .nth(1)
            .unwrap()
            .split("\r\n")
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        if let Some(explicit) = extra["seed"].as_u64() {
            assert_eq!(seed, explicit);
        } else {
            assert!(seed <= i32::MAX as u64);
        }
    }
}

#[test]
fn invalid_parameters_and_untrusted_origins_fail_before_submission() {
    for extra in [
        json!({"n":0}),
        json!({"n":2}),
        json!({"prompt":" "}),
        json!({"size":"1872x1248"}),
        json!({"stream":true}),
        json!({"mask":"test"}),
        json!({"image":["https://untrusted.example/image.png"]}),
        json!({"image":["https://trusted.example/a.png","https://trusted.example/b.png"]}),
        json!({"image":"https://user@trusted.example/a.png"}),
        json!({"image":"file:///tmp/a.png"}),
    ] {
        assert!(
            prepare(
                &request(extra.clone()),
                json!({"reference_origins":["https://trusted.example"]})
            )
            .is_err(),
            "accepted {extra}"
        );
    }
    for options in [
        json!({"max_images":0}),
        json!({"sizes":[""]}),
        json!({"reference_origins":["https://trusted.example/path"]}),
        json!({"max_reference_bytes":0}),
        json!({"max_reference_pixels":0}),
        json!({"download_timeout_ms":0}),
        json!({"unknown":true}),
    ] {
        assert!(
            prepare(&request(json!({})), options.clone()).is_err(),
            "accepted {options}"
        );
    }
}

#[tokio::test]
async fn jpeg_reference_is_downloaded_without_credentials_and_submitted_as_rgba_png() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = origin.local_addr().unwrap();
    let reference = image(image::ImageFormat::Jpeg);
    let server = tokio::spawn(async move {
        let (mut socket, _) = origin.accept().await.unwrap();
        let mut bytes = Vec::new();
        let mut buf = [0; 1024];
        while !bytes.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0);
            bytes.extend_from_slice(&buf[..n]);
        }
        let header = String::from_utf8(bytes).unwrap();
        assert!(header.starts_with("GET /reference.jpg?signature=preserved HTTP/1.1"));
        assert!(!header.to_lowercase().contains("authorization"));
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    reference.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(&reference).await.unwrap();
    });
    let r = deferred(
        &request(json!({"image":[format!("http://{address}/reference.jpg?signature=preserved")]})),
        json!({"reference_origins":[format!("http://{address}")],"random_seed":true}),
    )
    .await
    .unwrap()
    .request;
    assert_eq!(r.path, "/api/predict/image/v1/images/edits");
    assert!(
        r.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("multipart/form-data; boundary=")
    );
    let bytes = body(r).await;
    assert!(String::from_utf8_lossy(&bytes).contains("name=\"seed\""));
    assert!(String::from_utf8_lossy(&bytes).contains("filename=\"image-0.png\""));
    let png = bytes
        .windows(8)
        .position(|w| w == b"\x89PNG\r\n\x1a\n")
        .unwrap();
    let image = image::load_from_memory(&bytes[png..]).unwrap();
    assert_eq!((image.width(), image.height()), (2, 3));
    assert_eq!(image.color(), image::ColorType::Rgba8);
    server.await.unwrap();
}

#[tokio::test]
async fn uploads_are_normalized_and_reference_limits_are_enforced() {
    let mut req = request(json!({}));
    req.uploads = RequestUploads::Images(ImageUploads {
        images: vec![image(image::ImageFormat::Png)],
        mask: None,
    });
    assert!(deferred(&req, json!({})).await.is_ok());
    assert!(
        deferred(&req, json!({"max_reference_pixels":5}))
            .await
            .is_err()
    );
    assert!(
        deferred(&req, json!({"max_reference_bytes":8}))
            .await
            .is_err()
    );
    req.uploads = RequestUploads::Images(ImageUploads {
        images: vec![image(image::ImageFormat::Png); 2],
        mask: None,
    });
    assert!(deferred(&req, json!({})).await.is_err());
    req.uploads = RequestUploads::Images(ImageUploads {
        images: vec![image(image::ImageFormat::Png)],
        mask: Some(image(image::ImageFormat::Png)),
    });
    assert!(deferred(&req, json!({})).await.is_err());
}

#[tokio::test]
async fn reference_redirects_oversized_bodies_and_stalls_never_reach_inference() {
    for kind in ["redirect", "oversized", "stall"] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = origin.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = origin.accept().await.unwrap();
            let mut buf = [0; 2048];
            assert!(socket.read(&mut buf).await.unwrap() > 0);
            match kind {
                "redirect"=>socket.write_all(b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/private\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap(),
                "oversized"=>socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16777217\r\nConnection: close\r\n\r\n").await.unwrap(),
                _=>tokio::time::sleep(Duration::from_millis(150)).await,
            }
        });
        let started = Instant::now();
        assert!(
            deferred(
                &request(json!({"image":format!("http://{address}/image")})),
                json!({"reference_origins":[format!("http://{address}")],"download_timeout_ms":50})
            )
            .await
            .is_err()
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        server.await.unwrap();
    }
}

#[test]
fn standard_responses_and_unknown_options_remain_lossless() {
    let adapter = CompatibleImageAdapter::generation();
    let req = request(
        json!({"quality":"high","background":"transparent","n":2,"vendor_extension":{"enabled":true}}),
    );
    let options = json!({});
    let upstream = adapter
        .prepare(
            AdapterContext {
                base_url: &"https://example.test/v1".parse().unwrap(),
                credential: &secret(),
                upstream_model: "native-model",
                account_options: options.as_object().unwrap(),
            },
            &req,
        )
        .unwrap();
    let value: Value = serde_json::from_slice(upstream.body.as_bytes().unwrap()).unwrap();
    assert_eq!(value["quality"], "high");
    assert_eq!(value["n"], 2);
    assert_eq!(value["vendor_extension"], json!({"enabled":true}));
    assert!(value.get("seed").is_none());
    for format in ["url", "b64_json"] {
        let req = request(json!({"response_format":format}));
        let png = image(image::ImageFormat::Png);
        let output = if format == "url" {
            json!({"created":123,"model":"native-model","data":[{"url":"https://cdn.example/image.png"}]})
        } else {
            json!({"created":123,"model":"native-model","data":[{"b64_json":STANDARD.encode(png)}]})
        };
        let mut decoder = adapter.response_decoder(&req, 1024);
        let DecodedResponse::Json(bytes) =
            decoder.decode_buffered(output.to_string().into()).unwrap()
        else {
            panic!("not standard JSON")
        };
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), output);
        assert_eq!(
            decoder.metadata().actual_model.as_deref(),
            Some("native-model")
        );
        assert!(decoder.metadata().usage.total.is_none());
    }
    for output in [
        json!({"created":1,"data":[]}),
        json!({"created":1,"data":[{}]}),
    ] {
        assert!(
            adapter
                .response_decoder(&request(json!({})), 1024)
                .decode_buffered(output.to_string().into())
                .is_err()
        );
    }
}
