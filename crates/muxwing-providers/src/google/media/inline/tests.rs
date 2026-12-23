use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use muxwing_core::{protocol::chat::ChatParameters, providers::OpenAiRequest};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn fixture(bodies: Vec<Vec<u8>>) -> (reqwest::Client, String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for body in bodies {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
            }
            let text = String::from_utf8(request).unwrap().to_ascii_lowercase();
            assert!(text.contains("?x-amz-signature=unchanged"));
            assert!(!text.contains("authorization:"));
            assert!(!text.contains("range:"));
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: binary/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
            // A byte-limit rejection intentionally closes the source before the whole body arrives.
            let _ = stream.write_all(&body).await;
        }
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .resolve("images.example.test", address)
        .build()
        .unwrap();
    (
        client,
        format!("http://images.example.test:{}", address.port()),
        server,
    )
}

#[tokio::test]
async fn signed_images_are_downloaded_once_and_google_receives_original_bytes() {
    let bytes = b"\x89PNG\r\n\x1a\nfixture".to_vec();
    let (client, base, server) = fixture(vec![bytes.clone()]).await;
    let url = format!("{base}/opaque?X-Amz-Signature=unchanged");
    let request: OpenAiRequest = serde_json::from_value(
        json!({"model":"logical-model","messages":[{"role":"user","content":[
            {"type":"image_url","image_url":{"url":url,"detail":"low"}},
            {"type":"image_url","image_url":{"url":url,"detail":"high"}}
        ]}]}),
    )
    .unwrap();
    let original = serde_json::to_value(&request).unwrap();
    let parameters = ChatParameters::parse(&request).unwrap();
    let images = resolve(
        &client,
        &[url.clone(), url.clone()],
        Instant::now() + Duration::from_secs(3),
        &Options::default(),
    )
    .await
    .unwrap();
    assert_eq!(images.images.len(), 1);
    let native: Value = serde_json::from_slice(
        &crate::google::request::convert_parameters(
            &request,
            parameters,
            &images.images,
            "gemini-3-5-flash",
        )
        .unwrap(),
    )
    .unwrap();
    for part in native["contents"][0]["parts"].as_array().unwrap() {
        assert!(part.get("fileData").is_none());
        assert_eq!(part["inlineData"]["mimeType"], "image/png");
        assert_eq!(
            STANDARD
                .decode(part["inlineData"]["data"].as_str().unwrap())
                .unwrap(),
            bytes
        );
    }
    assert_eq!(
        serde_json::to_value(&request).unwrap(),
        original,
        "fallback input was mutated"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn accumulated_input_above_the_old_agent_eight_mib_limit_is_supported() {
    let mut first = vec![0u8; 6_066_300];
    first[..4].copy_from_slice(b"\xff\xd8\xff\xe0");
    let mut second = vec![0u8; 2_825_703];
    second[..4].copy_from_slice(b"\xff\xd8\xff\xe0");
    let (client, base, server) = fixture(vec![first, second.clone(), second]).await;
    let urls: Vec<_> = (1..=3)
        .map(|n| format!("{base}/{n}?X-Amz-Signature=unchanged"))
        .collect();
    let images = resolve(
        &client,
        &urls,
        Instant::now() + Duration::from_secs(5),
        &Options::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        images
            .images
            .values()
            .map(|image| image.bytes.as_ref().unwrap().len())
            .sum::<usize>(),
        11_717_706
    );
    server.await.unwrap();
}

#[tokio::test]
async fn size_budget_is_an_incompatible_target_without_changing_the_original_url() {
    let (client, base, server) = fixture(vec![vec![0u8; 2048]]).await;
    let url = format!("{base}/large?X-Amz-Signature=unchanged");
    let options = Options {
        max_bytes: 1024,
        ..Options::default()
    };
    assert!(matches!(
        resolve(
            &client,
            &[url],
            Instant::now() + Duration::from_secs(2),
            &options
        )
        .await,
        Err(AdapterError::UnsupportedParameter(_))
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn buffer_permit_survives_clones_and_is_released_with_the_last_body() {
    let slots = Arc::new(Semaphore::new(1));
    let images = ResolvedImages {
        images: ImageMimeTypes::new(),
        permit: Some(Arc::new(slots.clone().acquire_owned().await.unwrap())),
    };
    let body = images.body(b"{}".to_vec()).unwrap();
    let sibling = body.clone();
    drop(images);
    drop(body);
    assert_eq!(slots.available_permits(), 0);
    drop(sibling);
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn cancelled_download_closes_socket_and_does_not_retain_a_permit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .resolve("images.example.test", address)
        .build()
        .unwrap();
    let url = format!(
        "http://images.example.test:{}/a?X-Amz-Signature=unchanged",
        address.port()
    );
    let operation = tokio::spawn(async move {
        resolve(
            &client,
            &[url],
            Instant::now() + Duration::from_secs(10),
            &Options::default(),
        )
        .await
    });
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.unwrap());
    }
    operation.abort();
    assert!(operation.await.err().unwrap().is_cancelled());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), socket.read(&mut [0u8; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[test]
fn automatic_transport_covers_signed_and_proxy_urls_and_can_be_overridden() {
    let signed = url::Url::parse("https://example.org/image?X-Amz-Signature=secret").unwrap();
    let proxy = url::Url::parse("https://example.org/image?u=wrapped").unwrap();
    let public = url::Url::parse("https://example.org/image.png").unwrap();
    let options = Options::default();
    assert!(options.inline(&signed));
    assert!(options.inline(&proxy));
    assert!(!options.inline(&public));
    assert!(
        !Options {
            http: Transport::Url,
            ..options.clone()
        }
        .inline(&signed)
    );
    assert!(
        Options {
            http: Transport::Inline,
            ..options
        }
        .inline(&public)
    );
}
