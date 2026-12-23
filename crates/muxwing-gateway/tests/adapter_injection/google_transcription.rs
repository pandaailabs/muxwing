//! Real native adapter and Pingora submission; local GCS/LRO endpoints avoid paid calls.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use muxwing_core::{domain::Capability, usage::AttemptStatus};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use reqwest::multipart::{Form, Part};

const OPERATION: &str = "projects/fixture-project/locations/us/operations/batch-1";

fn wav() -> Vec<u8> {
    let length = 64000_u32; // Two seconds of 16 kHz mono PCM16, including silence.
    let mut bytes = b"RIFF".to_vec();
    bytes.extend_from_slice(&(36 + length).to_le_bytes());
    bytes.extend_from_slice(b"WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00");
    bytes.extend_from_slice(&16000_u32.to_le_bytes());
    bytes.extend_from_slice(&32000_u32.to_le_bytes());
    bytes.extend_from_slice(b"\x02\x00\x10\x00data");
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.resize(bytes.len() + length as usize, 0);
    bytes
}

fn gateway(origin: &TcpListener, timeout_ms: u64) -> (Gateway, Arc<Usage>) {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let address = origin.local_addr().unwrap();
    gateway_with_adapters(
        &format!("http://{address}/v2"),
        Arc::new(providers),
        |snapshot| {
            for account in snapshot.config.accounts.values_mut() {
                account.options = serde_json::from_value(json!({"project":"fixture-project","transcription":{
                "location":"us", "staging_bucket":"fixture-bucket", "storage_endpoint":format!("http://{address}"),
                "poll_interval_ms":100, "cleanup_timeout_ms":1000, "language_aliases":{"en":"en-US"}
            }})).unwrap();
            }
            for deployment in snapshot.config.deployments.values_mut() {
                deployment.capabilities.insert(Capability::Transcription);
                deployment.model = "chirp_3".into();
            }
            let mut fallback = snapshot.config.deployments.values().next().unwrap().clone();
            let account = snapshot.config.accounts[&fallback.account].clone();
            let credential = snapshot.credentials[&fallback.account].clone();
            fallback.account = AccountId("fallback-account".into());
            fallback.priority = 1;
            snapshot
                .config
                .accounts
                .insert(fallback.account.clone(), account);
            snapshot
                .credentials
                .insert(fallback.account.clone(), credential);
            snapshot
                .config
                .deployments
                .insert(DeploymentId("fallback".into()), fallback);
            for group in snapshot.config.models.values_mut() {
                group.strategy = muxwing_config::Strategy::Priority;
                group.deployments.push(DeploymentId("fallback".into()));
                group.retry.total_timeout_ms = timeout_ms;
                group.retry.max_attempts = 2;
            }
        },
    )
}

async fn accept(origin: &TcpListener) -> (Session, Bytes) {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    // Reading HTTP/1.1 headers resets Pingora's keepalive policy. This fixture
    // accepts one request per socket, so disable reuse after reading headers.
    session.set_keepalive(None);
    assert_eq!(
        session.req_header().headers["authorization"],
        "Bearer test-key"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    (session, bytes.into())
}

async fn reply(session: &mut Session, status: u16, body: Value) {
    let body = Bytes::from(body.to_string());
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header
        .insert_header("content-type", "application/json")
        .unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    header.insert_header("connection", "close").unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    assert_eq!(
        session.response_written().unwrap().headers["connection"],
        "close"
    );
    session.write_response_body(Some(body), true).await.unwrap();
}

async fn upload(origin: &TcpListener, corrupt: bool) -> String {
    let (mut session, body) = accept(origin).await;
    assert_eq!(session.req_header().method, Method::POST);
    assert_eq!(
        session.req_header().uri.path(),
        "/upload/storage/v1/b/fixture-bucket/o"
    );
    assert_eq!(session.req_header().headers["content-type"], "audio/wav");
    assert_eq!(body.as_ref(), wav());
    let url: url::Url = format!("http://fixture{}", session.req_header().uri)
        .parse()
        .unwrap();
    let query: std::collections::BTreeMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(query["uploadType"], "media");
    assert_eq!(query["ifGenerationMatch"], "0");
    assert!(query["name"].starts_with("muxwing/asr/"));
    reply(&mut session, 200, json!({"bucket":"fixture-bucket","name":query["name"],"generation":"7",
        "size":body.len().to_string(),"md5Hash":if corrupt { "wrong".into() } else { STANDARD.encode(Md5::digest(&body)) }
    })).await;
    format!("gs://fixture-bucket/{}", query["name"])
}

async fn submit(origin: &TcpListener, uri: &str, format: &str) {
    let (mut session, body) = accept(origin).await;
    assert_eq!(session.req_header().method, Method::POST);
    assert_eq!(
        session.req_header().uri.path(),
        "/v2/projects/fixture-project/locations/us/recognizers/_:batchRecognize"
    );
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert!(body.get("recognizer").is_none());
    assert_eq!(body["files"], json!([{"uri":uri}]));
    assert_eq!(body["config"]["model"], "chirp_3");
    assert_eq!(body["config"]["languageCodes"], json!(["en-US"]));
    assert_eq!(body["config"]["autoDecodingConfig"], json!({}));
    assert_eq!(body["config"]["features"]["enableWordTimeOffsets"], true);
    assert_eq!(
        body["config"]["features"]
            .get("diarizationConfig")
            .is_some(),
        format == "diarized_json"
    );
    let mask = body["configMask"].as_str().unwrap();
    assert!(!mask.contains('*'));
    assert!(mask.contains("features.diarizationConfig"));
    assert_eq!(
        body["recognitionOutputConfig"]["inlineResponseConfig"],
        json!({})
    );
    assert_eq!(
        body["recognitionOutputConfig"]["outputFormatConfig"]["native"],
        json!({})
    );
    if matches!(format, "srt" | "vtt") {
        assert_eq!(
            body["recognitionOutputConfig"]["outputFormatConfig"][format],
            json!({})
        );
    }
    reply(&mut session, 200, json!({"name":OPERATION})).await;
}

fn completed(uri: &str) -> Value {
    json!({"name":OPERATION,"done":true,"response":{
        "@type":"type.googleapis.com/google.cloud.speech.v2.BatchRecognizeResponse", "totalBilledDuration":"3s",
        "results":{uri:{"inlineResult":{"transcript":{"results":[{"languageCode":"en-US","alternatives":[{
            "transcript":"Hello world!", "words":[
                {"word":"Hello","startOffset":"0.1s","endOffset":"0.5s","speakerLabel":"1"},
                {"word":"world!","startOffset":"0.6s","endOffset":"1.2s","speakerLabel":"2"}
            ]
        }]}]},"srtCaptions":"1\n00:00:00,100 --> 00:00:01,200\nHello world!\n",
        "vttCaptions":"WEBVTT\n\n00:00.100 --> 00:01.200\nHello world!\n"}}}
    }})
}

async fn poll(origin: &TcpListener, status: u16, body: Value) {
    let (mut session, bytes) = accept(origin).await;
    assert!(bytes.is_empty());
    assert_eq!(session.req_header().method, Method::GET);
    assert_eq!(session.req_header().uri.path(), format!("/v2/{OPERATION}"));
    reply(&mut session, status, body).await;
}

async fn deleted(origin: &TcpListener, uri: &str) {
    let (mut session, _) = accept(origin).await;
    assert_eq!(session.req_header().method, Method::DELETE);
    let name = uri.strip_prefix("gs://fixture-bucket/").unwrap();
    assert_eq!(
        session.req_header().uri.path(),
        format!(
            "/storage/v1/b/fixture-bucket/o/{}",
            name.replace('/', "%2F")
        )
    );
    assert_eq!(
        session.req_header().uri.query(),
        Some("ifGenerationMatch=7")
    );
    reply(&mut session, 200, json!({})).await;
}

async fn client(gateway: Gateway, format: &str) -> (u16, String, Bytes) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let serve = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    let request = async {
        let mut form = Form::new()
            .text("model", "agent-default")
            .text("language", "en")
            .text("response_format", format.to_owned())
            .part(
                "file",
                Part::bytes(wav())
                    .file_name("input.wav")
                    .mime_str("audio/wav")
                    .unwrap(),
            );
        if format == "verbose_json" {
            form = form.text("timestamp_granularities[]", "word");
        }
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("http://{address}/v1/audio/transcriptions"))
            .bearer_auth("test-key")
            .multipart(form)
            .send()
            .await
            .unwrap();
        (
            response.status().as_u16(),
            response.headers()["content-type"]
                .to_str()
                .unwrap()
                .to_owned(),
            response.bytes().await.unwrap(),
        )
    };
    tokio::join!(serve, request).1
}

#[tokio::test]
async fn six_formats_use_one_pingora_attempt_with_exact_staging_and_billing() {
    for format in [
        "json",
        "text",
        "srt",
        "vtt",
        "verbose_json",
        "diarized_json",
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(&origin, 5000);
        let upstream = async {
            let uri = upload(&origin, false).await;
            submit(&origin, &uri, format).await;
            poll(&origin, 503, json!({"error":"temporarily unavailable"})).await;
            poll(&origin, 200, json!({"name":OPERATION})).await;
            poll(&origin, 200, completed(&uri)).await;
            deleted(&origin, &uri).await;
        };
        let (_, (status, mime, body)) = timeout(Duration::from_secs(6), async {
            tokio::join!(upstream, client(gateway, format))
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        match format {
            "text" => {
                assert!(mime.starts_with("text/plain"));
                assert_eq!(body, "Hello world!");
            }
            "srt" => {
                assert!(mime.starts_with("application/x-subrip"));
                assert!(body.starts_with(b"1\n"));
            }
            "vtt" => {
                assert!(mime.starts_with("text/vtt"));
                assert!(body.starts_with(b"WEBVTT"));
            }
            _ => {
                let value: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(value["text"], "Hello world!");
                assert_eq!(value["usage"], json!({"type":"duration","seconds":2.0}));
                if format == "verbose_json" {
                    assert_eq!(value["words"].as_array().unwrap().len(), 2);
                }
                if format == "diarized_json" {
                    assert_eq!(value["segments"][0]["text"], "Hello ");
                    assert_eq!(value["segments"][1]["speaker"], "2");
                }
            }
        }
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].attempt_id, events[1].attempt_id);
        let last = &events[1];
        assert_eq!(last.status, AttemptStatus::Succeeded);
        assert_eq!(last.upstream_response_id.as_deref(), Some(OPERATION));
        assert_eq!(
            last.audio.as_ref().unwrap().input_bytes,
            Some(wav().len() as u64)
        );
        assert_eq!(
            last.audio.as_ref().unwrap().input_duration_seconds,
            Some(2.0)
        );
        assert_eq!(last.usage.raw, Some(json!({"totalBilledDuration":"3s"})));
        assert!(last.usage.total.is_none());
    }
}

#[tokio::test]
async fn corrupted_upload_never_submits_inference_or_records_model_usage() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 5000);
    let (_, (status, _, _)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upload(&origin, true), client(gateway, "json"))
    })
    .await
    .unwrap();
    assert_eq!(status, 502);
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(100), origin.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn unavailable_staging_uses_fallback_before_one_billable_inference() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 5000);
    let upstream = async {
        let (mut failed, _) = accept(&origin).await;
        assert_eq!(failed.req_header().method, Method::POST);
        assert_eq!(
            failed.req_header().uri.path(),
            "/upload/storage/v1/b/fixture-bucket/o"
        );
        reply(&mut failed, 503, json!({"error":"storage unavailable"})).await;
        let uri = upload(&origin, false).await;
        submit(&origin, &uri, "json").await;
        poll(&origin, 200, completed(&uri)).await;
        deleted(&origin, &uri).await;
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(6), async {
        tokio::join!(upstream, client(gateway, "json"))
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2, "storage failure is not a model attempt");
    assert_eq!(events[0].attempt_id, events[1].attempt_id);
    assert_eq!(events[1].attempt_number, 1);
    assert_eq!(events[1].account, "fallback-account");
    assert_eq!(events[1].retry_reason.as_deref(), Some("upstream_error"));
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
}

#[tokio::test]
async fn deadline_cancels_without_deleting_input_until_matching_operation_is_terminal() {
    for wrong_operation in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(&origin, 250);
        let upstream = async {
            let uri = upload(&origin, false).await;
            submit(&origin, &uri, "json").await;
            loop {
                let (mut session, _) = accept(&origin).await;
                if session.req_header().method == Method::POST {
                    assert_eq!(
                        session.req_header().uri.path(),
                        format!("/v2/{OPERATION}:cancel")
                    );
                    reply(&mut session, 200, json!({})).await;
                    break;
                }
                assert_eq!(session.req_header().method, Method::GET);
                reply(&mut session, 200, json!({"name":OPERATION})).await;
            }
            // Accepted cancellation is insufficient; this must still be GET.
            poll(&origin, 200, json!({"name":OPERATION})).await;
            let name = if wrong_operation {
                "projects/fixture-project/locations/us/operations/other"
            } else {
                OPERATION
            };
            poll(
                &origin,
                200,
                json!({"name":name,"done":true,"error":{"code":1,"message":"cancelled"}}),
            )
            .await;
            if wrong_operation {
                assert!(
                    timeout(Duration::from_millis(250), origin.accept())
                        .await
                        .is_err()
                );
            } else {
                deleted(&origin, &uri).await;
            }
        };
        let (_, (status, _, _)) = timeout(Duration::from_secs(4), async {
            tokio::join!(upstream, client(gateway, "json"))
        })
        .await
        .unwrap();
        assert_eq!(status, 504);
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].attempt_id, events[1].attempt_id);
        assert_eq!(events[1].upstream_response_id.as_deref(), Some(OPERATION));
        assert_ne!(events[1].status, AttemptStatus::Succeeded);
    }
}
