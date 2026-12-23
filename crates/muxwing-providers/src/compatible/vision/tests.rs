use super::*;
use serde_json::json;

fn gif() -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut encoder = image::codecs::gif::GifEncoder::new(&mut bytes);
        for color in [[255, 0, 0, 255], [0, 0, 255, 255]] {
            encoder
                .encode_frame(image::Frame::new(image::RgbaImage::from_pixel(
                    2,
                    3,
                    image::Rgba(color),
                )))
                .unwrap();
        }
    }
    bytes
}
fn messages(url: String) -> Value {
    json!([{"role":"user","content":[{"type":"text","text":"Describe"},{"type":"image_url","image_url":{"url":url,"detail":"high"}}]}])
}
async fn permit() -> Arc<OwnedSemaphorePermit> {
    Arc::new(Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap())
}
#[tokio::test]
async fn inline_format_is_detected_from_bytes_and_preserves_dimensions_and_detail() {
    let mut input = messages(format!("data:image/jpeg;base64,{}", STANDARD.encode(gif())));
    let source = input.clone();
    assert!(
        normalize(
            &mut input,
            &reqwest::Client::new(),
            &Options::default(),
            permit().await,
            Instant::now() + Duration::from_secs(3)
        )
        .await
        .unwrap()
    );
    let url = input
        .pointer("/0/content/1/image_url/url")
        .unwrap()
        .as_str()
        .unwrap();
    assert!(url.starts_with("data:image/png;base64,"));
    let png = STANDARD.decode(url.split_once(',').unwrap().1).unwrap();
    let decoded = image::load_from_memory(&png).unwrap().into_rgba8();
    assert_eq!(decoded.dimensions(), (2, 3));
    assert_eq!(decoded.get_pixel(0, 0).0, [255, 0, 0, 255]);
    assert_eq!(
        input.pointer("/0/content/1/image_url/detail"),
        source.pointer("/0/content/1/image_url/detail")
    );
}
#[test]
fn rejects_pixel_bombs_and_output_overruns() {
    assert!(matches!(
        convert(&gif(), 5, 1024),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert!(matches!(
        convert(&gif(), 6, 1),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert!(convert(b"invalid", 100, 1024).is_err());
}
#[tokio::test]
async fn valid_png_data_url_is_unchanged_and_wrong_mime_is_corrected() {
    let png = convert(&gif(), 6, 1024).unwrap();
    for mime in ["image/png", "image/jpeg"] {
        let mut input = messages(format!("data:{mime};base64,{}", STANDARD.encode(&png)));
        let changed = normalize(
            &mut input,
            &reqwest::Client::new(),
            &Options::default(),
            permit().await,
            Instant::now() + Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(changed, mime != "image/png");
        assert_eq!(
            input
                .pointer("/0/content/1/image_url/url")
                .unwrap()
                .as_str()
                .unwrap(),
            format!("data:image/png;base64,{}", STANDARD.encode(&png))
        );
    }
}
#[tokio::test]
async fn bodies_retain_capacity_until_the_last_transport_clone_drops() {
    let slots = Arc::new(Semaphore::new(1));
    let bytes = Bytes::from_owner(Body {
        bytes: Bytes::from_static(b"body"),
        _permit: Arc::new(slots.clone().acquire_owned().await.unwrap()),
    });
    let clone = bytes.clone();
    drop(bytes);
    assert_eq!(slots.available_permits(), 0);
    drop(clone);
    assert_eq!(slots.available_permits(), 1);
}
#[test]
fn account_options_are_opt_in_and_bounded() {
    assert!(!Options::parse(&ProviderOptions::new()).unwrap().normalize);
    assert!(
        Options::parse(
            json!({"image_inputs":{"normalize":true}})
                .as_object()
                .unwrap()
        )
        .unwrap()
        .normalize
    );
    assert!(
        Options::parse(
            json!({"image_inputs":{"max_pixels":0}})
                .as_object()
                .unwrap()
        )
        .is_err()
    );
    assert!(Options::parse(json!({"image_inputs":{"typo":true}}).as_object().unwrap()).is_err());
}
async fn origin(
    body: Vec<u8>,
    calls: usize,
) -> (reqwest::Client, String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..calls {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut headers = vec![0; 8192];
            let n = stream.read(&mut headers).await.unwrap();
            let text = String::from_utf8_lossy(&headers[..n]).to_ascii_lowercase();
            assert!(text.contains("?x-amz-signature=unchanged"));
            assert!(!text.contains("authorization:"));
            // Deliberately misleading extension and MIME: bytes determine conversion.
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
            let _ = stream.write_all(&body).await;
        }
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .resolve("media.example.test", address)
        .build()
        .unwrap();
    (
        client,
        format!(
            "http://media.example.test:{}/wrong.jpg?X-Amz-Signature=unchanged",
            address.port()
        ),
        server,
    )
}
#[tokio::test]
async fn signed_url_keeps_native_images_and_converts_only_unsupported_bytes_with_deduplication() {
    for (bytes, converted, calls) in [
        (convert(&gif(), 6, 1024).unwrap(), false, 1),
        (gif(), true, 2),
    ] {
        let (client, url, server) = origin(bytes, calls).await;
        let mut input = messages(url.clone());
        let part = input[0]["content"][1].clone();
        input[0]["content"].as_array_mut().unwrap().push(part);
        let changed = normalize(
            &mut input,
            &client,
            &Options::default(),
            permit().await,
            Instant::now() + Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(changed, converted);
        let output = input[0]["content"][1]["image_url"]["url"].as_str().unwrap();
        if converted {
            assert!(output.starts_with("data:image/png;base64,"));
        } else {
            assert_eq!(output, url);
        }
        assert_eq!(input[0]["content"][1], input[0]["content"][2]);
        server.await.unwrap();
    }
}
#[tokio::test]
async fn mapped_attempt_keeps_reasoning_tokens_and_original_request_for_fallback() {
    use muxwing_core::{
        credentials::{Secret, SecretRef},
        providers::{AdapterContext, AttemptPreparation, Operation},
    };
    let raw = format!("data:image/jpeg;base64,{}", STANDARD.encode(gif()));
    let request: OpenAiRequest = serde_json::from_value(json!({"model":"logical","messages":messages(raw.clone()),"max_completion_tokens":8192,"reasoning_effort":"none"})).unwrap();
    let original = serde_json::to_value(&request).unwrap();
    let options = json!({"image_inputs":{"normalize":true}});
    let credential = Secret::parse("test", &SecretRef::Inline("test".into())).unwrap();
    let mapping: ChatParameterMapping =
        serde_json::from_value(json!({"token_limit":"max_tokens"})).unwrap();
    let adapter = CompatibleAdapter::new(Operation::Chat);
    let base_url = "https://upstream.example/v1".parse().unwrap();
    let context = PreparationContext {
        adapter: AdapterContext {
            base_url: &base_url,
            credential: &credential,
            upstream_model: "real",
            account_options: options.as_object().unwrap(),
        },
        caller: "test",
        continuation_keys: None,
        target_binding: "test",
        credential: Arc::new(credential.clone()),
        deadline: Instant::now() + Duration::from_secs(3),
        max_event_bytes: 1024,
        max_response_bytes: 1024,
    };
    let attempt = adapter.prepare_mapped_attempt(context, &request, &mapping);
    let prepared = match attempt {
        AttemptPreparation::Deferred(f) => f.await.unwrap(),
        _ => panic!("expected asynchronous preparation"),
    };
    let output: Value = serde_json::from_slice(prepared.request.body.as_bytes().unwrap()).unwrap();
    assert_eq!(output["max_tokens"], 8192);
    assert_eq!(output["reasoning_effort"], "none");
    assert!(
        output["messages"][0]["content"][1]["image_url"]["url"]
            .as_str()
            .unwrap()
            .starts_with("data:image/png;base64,")
    );
    assert_eq!(serde_json::to_value(&request).unwrap(), original);
    let untouched = adapter
        .prepare(
            AdapterContext {
                base_url: &base_url,
                credential: &credential,
                upstream_model: "fallback",
                account_options: &ProviderOptions::new(),
            },
            &request,
        )
        .unwrap();
    let fallback: Value = serde_json::from_slice(untouched.body.as_bytes().unwrap()).unwrap();
    assert_eq!(
        fallback["messages"][0]["content"][1]["image_url"]["url"],
        raw
    );
}
#[tokio::test]
async fn cancelled_decoder_still_owns_its_admission_until_work_finishes() {
    let slots = Arc::new(Semaphore::new(1));
    let permit = slots.clone().acquire_owned().await.unwrap();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let job = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        started_tx.send(()).unwrap();
        finish_rx.recv().unwrap();
    });
    started_rx.await.unwrap();
    job.abort();
    assert_eq!(slots.available_permits(), 0);
    finish_tx.send(()).unwrap();
    job.await.unwrap();
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn duplicate_images_are_counted_in_expanded_body_before_cloning() {
    let mut input = messages(format!("data:image/gif;base64,{}", STANDARD.encode(gif())));
    let part = input[0]["content"][1].clone();
    for _ in 0..9 {
        input[0]["content"]
            .as_array_mut()
            .unwrap()
            .push(part.clone());
    }
    let options = Options {
        max_bytes: 256,
        ..Options::default()
    };
    let error = normalize(
        &mut input,
        &reqwest::Client::new(),
        &options,
        permit().await,
        Instant::now() + Duration::from_secs(3),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, AdapterError::UnsupportedParameter(_)));
}
