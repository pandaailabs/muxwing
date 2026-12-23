//! Multipart production cases through the real gateway and two native adapters.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use muxwing_config::{ConfigCompiler, Retry, Strategy};
use muxwing_core::domain::{Capability, ProviderId};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

async fn receive(listener: &TcpListener) -> (Session, Value) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut s = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(s.as_downstream_mut().read_request().await.unwrap());
    let mut body = Vec::new();
    while let Some(b) = s.read_request_body().await.unwrap() {
        body.extend_from_slice(&b);
    }
    (s, serde_json::from_slice(&body).unwrap())
}
async fn respond(s: &mut Session, status: u16, value: Value) {
    let body = value.to_string();
    let mut h = pingora::http::ResponseHeader::build(status, None).unwrap();
    h.insert_header("content-type", "application/json").unwrap();
    h.insert_header("content-length", body.len().to_string())
        .unwrap();
    s.write_response_header(Box::new(h), false).await.unwrap();
    s.write_response_body(Some(body.into()), true)
        .await
        .unwrap();
}
async fn exercise(bytes: Vec<u8>, expected: (u32, u32)) {
    exercise_rejection(bytes, expected, 429).await;
}

async fn exercise_rejection(bytes: Vec<u8>, expected: (u32, u32), status: u16) {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", primary.local_addr().unwrap()),
        Arc::new(providers),
        |s| {
            let c = &mut s.config;
            for d in c.deployments.values_mut() {
                d.capabilities = [Capability::Images, Capability::ImageEdits].into();
            }
            let mut p = c.providers.values().next().unwrap().clone();
            p.kind = ProviderKind::Byteplus;
            p.base_url = format!("http://{}/api/v3", backup.local_addr().unwrap())
                .parse()
                .unwrap();
            let provider = ProviderId("byteplus".into());
            c.providers.insert(provider.clone(), p);
            let mut a = c.accounts.values().next().unwrap().clone();
            a.provider = provider;
            a.options.clear();
            c.accounts.insert(AccountId("byteplus".into()), a);
            let mut d = c.deployments.values().next().unwrap().clone();
            d.account = AccountId("byteplus".into());
            d.model = "seedream-backup".into();
            d.priority = 10;
            c.deployments
                .insert(DeploymentId("seedream-backup".into()), d);
            let g = c.models.get_mut("agent-default").unwrap();
            g.deployments.push(DeploymentId("seedream-backup".into()));
            g.strategy = Strategy::Priority;
            g.retry = Retry {
                max_attempts: 2,
                backoff_ms: 0,
                total_timeout_ms: 20_000,
                ..Default::default()
            };
            *s = Snapshot::compile(c.clone(), &ConfigCompiler::default()).unwrap();
            s.config
                .accounts
                .get_mut(&AccountId("mock-account".into()))
                .unwrap()
                .options =
                serde_json::from_value(json!({"project":"fixture-project","location":"global"}))
                    .unwrap();
        },
    );
    let origin = async {
        let (mut google, value) = receive(&primary).await;
        let inline = &value["contents"][0]["parts"][1]["inlineData"];
        assert_eq!(inline["mimeType"], "image/png");
        let reference = STANDARD.decode(inline["data"].as_str().unwrap()).unwrap();
        let image = image::load_from_memory(&reference).unwrap();
        assert_eq!((image.width(), image.height()), expected);
        respond(
            &mut google,
            status,
            if status == 429 {
                json!({"error":{"code":429,"message":"quota exhausted","status":"RESOURCE_EXHAUSTED"}})
            } else {
                json!({"error":{"code":status,"message":"The service is currently unavailable.","status":"UNAVAILABLE"}})
            },
        )
        .await;
        let (mut seedream, value) = receive(&backup).await;
        assert_eq!(
            seedream.req_header().uri.path(),
            "/api/v3/images/generations"
        );
        let encoded = value["image"][0]
            .as_str()
            .unwrap()
            .strip_prefix("data:image/png;base64,")
            .unwrap();
        assert_eq!(
            STANDARD.decode(encoded).unwrap(),
            reference,
            "fallback must reuse the same normalized bytes"
        );
        assert_eq!(value["watermark"], false);
        respond(
            &mut seedream,
            200,
            json!({"created":1,"data":[{"b64_json":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII="}]}),
        )
        .await;
    };
    let client = async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = async {
            let (socket, _) = listener.accept().await.unwrap();
            let mut s = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(s.as_downstream_mut().read_request().await.unwrap());
            gateway
                .request_filter(&mut s, &mut gateway.new_ctx())
                .await
                .unwrap();
        };
        let send = async {
            let form = reqwest::multipart::Form::new()
                .text("model", "agent-default")
                .text("prompt", "Edit the reference image")
                .text("n", "1")
                .text("size", "1024x1024")
                .text("response_format", "b64_json")
                .part(
                    "image",
                    reqwest::multipart::Part::bytes(bytes)
                        .file_name("photo.jpg")
                        .mime_str("application/octet-stream")
                        .unwrap(),
                );
            let response = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .post(format!("http://{addr}/v1/images/edits"))
                .bearer_auth("test-key")
                .multipart(form)
                .send()
                .await
                .unwrap();
            let status = response.status();
            let body = response.text().await.unwrap();
            assert_eq!(status, 200, "{body}");
        };
        tokio::join!(server, send);
    };
    timeout(Duration::from_secs(60), async {
        tokio::join!(origin, client);
    })
    .await
    .unwrap();
    let rows = usage.events.lock().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[1].upstream_status, Some(status));
    assert_eq!(
        rows[3].status,
        muxwing_core::usage::AttemptStatus::Succeeded
    );
}

#[tokio::test]
async fn uploaded_gif_is_normalized_once_for_google_to_seedream_fallback() {
    let mut gif = Vec::new();
    image::codecs::gif::GifEncoder::new(&mut gif)
        .encode_frame(image::Frame::new(image::RgbaImage::from_pixel(
            3,
            2,
            image::Rgba([0, 128, 255, 255]),
        )))
        .unwrap();
    exercise(gif, (3, 2)).await;
}

#[tokio::test]
async fn image_edits_fail_over_on_google_server_errors_without_ambiguous_replay() {
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::ImageRgba8(image::RgbaImage::from_pixel(
        3,
        2,
        image::Rgba([0, 128, 255, 255]),
    ))
    .write_to(&mut png, image::ImageFormat::Png)
    .unwrap();
    for status in [500, 503, 504] {
        exercise_rejection(png.get_ref().clone(), (3, 2), status).await;
    }
}
