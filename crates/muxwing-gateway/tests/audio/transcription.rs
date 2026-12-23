//! Real multipart clients, provider registry and Pingora sockets; no paid inference.
use super::*;
use bytes::Bytes;
use futures_util::stream;
use reqwest::multipart::{Form, Part};

const FILE_BYTES: &[u8] = b"RIFF\0\xfftest-audio\r\n";

fn gateway(address: std::net::SocketAddr) -> (Gateway, Arc<Usage>) {
    gateway_configured(address, 65536, 5000, ProviderKind::OpenAi, |config| {
        config.limits.max_event_bytes = 8192;
        for deployment in config.deployments.values_mut() {
            deployment.capabilities.insert(Capability::Transcription);
            deployment.model = "whisper-1".into();
        }
    })
}

async fn request(address: std::net::SocketAddr, format: &str, streamed: bool) -> reqwest::Response {
    let mut form = Form::new()
        .text("model", "agent-default")
        .text("response_format", format.to_owned())
        .text("language", "en")
        .text("temperature", "0.2")
        .text("stream", streamed.to_string())
        .text("prompt", "123")
        .part(
            "file",
            Part::bytes(FILE_BYTES)
                .file_name("input.wav")
                .mime_str("audio/wav")
                .unwrap(),
        );
    if format == "verbose_json" {
        form = form.text("timestamp_granularities[]", "word");
    }
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("http://{address}/v1/audio/transcriptions"))
        .bearer_auth("test-key")
        .multipart(form)
        .send()
        .await
        .unwrap()
}

async fn upstream(origin: &TcpListener, expected_format: &str) -> Session {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    assert_eq!(session.req_header().uri.path(), "/v1/audio/transcriptions");
    assert_eq!(
        session.req_header().headers["authorization"],
        "Bearer test-key"
    );
    assert_eq!(session.req_header().headers["transfer-encoding"], "chunked");
    let boundary = multer::parse_boundary(
        session.req_header().headers["content-type"]
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let mut bytes = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    let mut multipart = multer::Multipart::new(
        stream::once(async move { Ok::<_, std::convert::Infallible>(Bytes::from(bytes)) }),
        boundary,
    );
    let mut fields = std::collections::BTreeMap::new();
    while let Some(field) = multipart.next_field().await.unwrap() {
        let name = field.name().unwrap().to_owned();
        if name == "file" {
            assert_eq!(field.file_name(), Some("input.wav"));
            assert_eq!(field.content_type().unwrap().as_ref(), "audio/wav");
            assert_eq!(field.bytes().await.unwrap(), FILE_BYTES);
        } else {
            assert!(fields.insert(name, field.text().await.unwrap()).is_none());
        }
    }
    assert_eq!(fields["model"], "whisper-1");
    assert_eq!(fields["response_format"], expected_format);
    assert_eq!(fields["language"], "en");
    assert_eq!(fields["prompt"], "123");
    assert_eq!(fields["temperature"], "0.2");
    if expected_format == "verbose_json" {
        assert_eq!(fields["timestamp_granularities[]"], "word");
    }
    session
}

async fn respond(session: &mut Session, mime: &str, body: Bytes) {
    let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
    header.insert_header("content-type", mime).unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session.write_response_body(Some(body), true).await.unwrap();
}

#[tokio::test]
async fn all_six_formats_cross_the_registered_route_and_record_audio_usage() {
    for (format, mime, body) in [
        (
            "json",
            "application/json",
            r#"{"text":"hello","usage":{"type":"duration","seconds":1.25}}"#,
        ),
        (
            "verbose_json",
            "application/json",
            r#"{"language":"english","duration":1.25,"text":"hello","words":[{"word":"hello","start":0,"end":1}]}"#,
        ),
        (
            "diarized_json",
            "application/json",
            r#"{"task":"transcribe","duration":1.25,"text":"hello","segments":[{"type":"transcript.text.segment","id":"seg_1","text":"hello","speaker":"A","start":0,"end":1}]}"#,
        ),
        ("text", "text/plain", "hello"),
        (
            "srt",
            "application/x-subrip",
            "1\n00:00:00,000 --> 00:00:01,000\nhello\n",
        ),
        (
            "vtt",
            "text/vtt",
            "WEBVTT\n\n00:00.000 --> 00:01.000\nhello\n",
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(origin.local_addr().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        timeout(Duration::from_secs(5), async {
            tokio::join!(
                serve(gateway, listener),
                async {
                    let mut session = upstream(&origin, format).await;
                    respond(&mut session, mime, Bytes::from_static(body.as_bytes())).await;
                },
                async {
                    let response = request(address, format, false).await;
                    assert_eq!(response.status(), 200);
                    assert!(
                        response.headers()["content-type"]
                            .to_str()
                            .unwrap()
                            .starts_with(mime)
                    );
                    assert_eq!(response.bytes().await.unwrap(), body.as_bytes());
                }
            );
        })
        .await
        .unwrap();
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        let event = &events[1];
        assert_eq!(event.status, AttemptStatus::Succeeded);
        assert_eq!(event.endpoint, "audio/transcriptions");
        assert_eq!(
            event.audio.as_ref().unwrap().input_bytes,
            Some(FILE_BYTES.len() as u64)
        );
        assert_eq!(
            event.audio.as_ref().unwrap().input_duration_seconds,
            if mime == "application/json" {
                Some(1.25)
            } else {
                None
            }
        );
        assert!(event.usage.total.is_none());
    }
}

#[tokio::test]
async fn transcription_sse_delivers_a_delta_before_completion_and_records_tokens() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(origin.local_addr().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (acknowledged, delivered) = oneshot::channel();
    let first = "event: transcript.text.delta\ndata: {\"type\":\"transcript.text.delta\",\"delta\":\"你好\"}\n\n";
    let last = "event: transcript.text.done\ndata: {\"type\":\"transcript.text.done\",\"text\":\"你好\",\"usage\":{\"type\":\"tokens\",\"input_tokens\":3,\"output_tokens\":1,\"total_tokens\":4}}\n\n";
    timeout(Duration::from_secs(5), async {
        tokio::join!(
            serve(gateway, listener),
            async {
                let mut session = upstream(&origin, "json").await;
                let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
                header
                    .insert_header("content-type", "text/event-stream")
                    .unwrap();
                header
                    .insert_header("transfer-encoding", "chunked")
                    .unwrap();
                session
                    .write_response_header(Box::new(header), false)
                    .await
                    .unwrap();
                for byte in first.bytes() {
                    session
                        .write_response_body(Some(Bytes::from(vec![byte])), false)
                        .await
                        .unwrap();
                }
                delivered.await.unwrap();
                session
                    .write_response_body(Some(Bytes::from_static(last.as_bytes())), true)
                    .await
                    .unwrap();
            },
            async {
                let mut response = request(address, "json", true).await;
                assert_eq!(response.status(), 200);
                assert_eq!(response.headers()["content-type"], "text/event-stream");
                let mut bytes = Vec::new();
                while bytes.len() < first.len() {
                    bytes.extend_from_slice(&response.chunk().await.unwrap().unwrap());
                }
                assert_eq!(bytes, first.as_bytes());
                acknowledged.send(()).unwrap();
                while let Some(chunk) = response.chunk().await.unwrap() {
                    bytes.extend_from_slice(&chunk);
                }
                assert_eq!(bytes, format!("{first}{last}").as_bytes());
            }
        );
    })
    .await
    .unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
    assert_eq!(events[1].usage.total, Some(4));
}
