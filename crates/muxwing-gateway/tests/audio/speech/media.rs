//! Storage delivery crosses the actual HTTP gateway without changing provider codecs.
use super::*;
use bytes::Bytes;
use muxwing_core::{
    credentials::CredentialResolver,
    media::{
        MediaConfig, MediaError, MediaObject, MediaStore, MediaStoreFactory, MediaType,
        MediaUploadOptions, StorageKind, StoredMedia, UploadContext,
    },
};
use serde_json::Value;
use std::time::Instant;
use tokio::sync::Notify;

const SHA256: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct Upload {
    bytes: Bytes,
    content_type: MediaType,
    options: MediaUploadOptions,
    request_id: String,
    attempt_id: String,
}

#[derive(Default)]
struct Storage {
    uploads: Mutex<Vec<Upload>>,
    busy: bool,
    blocked: bool,
    entered: Notify,
    release: Notify,
}

#[async_trait::async_trait]
impl MediaStore for Storage {
    async fn upload(
        &self,
        context: UploadContext<'_>,
        object: MediaObject,
        _: Instant,
    ) -> Result<StoredMedia, MediaError> {
        let key = format!(
            "muxwing/test/{}/{}/{}/0.{}",
            context
                .options
                .directory_prefix
                .as_deref()
                .unwrap_or("default"),
            context.request_id,
            context.attempt_id,
            object.content_type.extension()
        );
        let stored = StoredMedia {
            target: context
                .options
                .storage_target
                .clone()
                .unwrap_or("mock".into()),
            backend: StorageKind::R2,
            bucket: "fixture".into(),
            url: format!("https://media.example/{key}").parse().unwrap(),
            key,
            content_type: object.content_type,
            size_bytes: object.bytes.len() as u64,
            sha256: SHA256.into(),
            expires_at: None,
        };
        self.uploads.lock().unwrap().push(Upload {
            bytes: object.bytes,
            content_type: object.content_type,
            options: context.options.clone(),
            request_id: context.request_id.into(),
            attempt_id: context.attempt_id.into(),
        });
        self.entered.notify_one();
        if self.busy {
            return Err(MediaError::Busy);
        }
        if self.blocked {
            self.release.notified().await;
        }
        Ok(stored)
    }
}

struct Factory(Arc<Storage>);
impl MediaStoreFactory for Factory {
    fn prepare(
        &self,
        _: &MediaConfig,
        _: &dyn CredentialResolver,
    ) -> Result<Arc<dyn MediaStore>, MediaError> {
        Ok(self.0.clone())
    }
}

fn storage_config() -> MediaConfig {
    serde_json::from_value(json!({
        "targets":{"mock":{"kind":"r2","endpoint":"https://storage.example/",
            "region":"auto","bucket":"fixture",
            "access_key_id":{"source":"inline","value":"fixture"},
            "secret_access_key":{"source":"inline","value":"fixture"},
            "delivery":{"kind":"public","base_url":"https://media.example/"}}},
        "upload_order":["mock"],"prefix":"muxwing/test"
    }))
    .unwrap()
}

fn with_storage(address: std::net::SocketAddr, storage: Arc<Storage>) -> (Gateway, Arc<Usage>) {
    gateway_configured_with_media(
        address,
        1024,
        5_000,
        ProviderKind::OpenAi,
        |config| config.media = Some(storage_config()),
        Some(Arc::new(Factory(storage))),
    )
}

fn managed_request() -> Value {
    json!({"model":"agent-default","input":"test","voice":"alloy","response_format":"pcm",
        "muxwing":{"media":{"upload_to_storage":true,"storage_target":"mock","directory_prefix":"sample/audio"}}})
}

async fn request_body(address: std::net::SocketAddr, body: &Value) -> reqwest::Response {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("http://{address}/v1/audio/speech"))
        .bearer_auth("test-key")
        .json(body)
        .send()
        .await
        .unwrap()
}

fn wav_fixture() -> Vec<u8> {
    let mut wav = b"RIFF".to_vec();
    wav.extend_from_slice(&84_u32.to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16_u32.to_le_bytes());
    wav.extend_from_slice(&[1, 0, 1, 0]);
    wav.extend_from_slice(&24_000_u32.to_le_bytes());
    wav.extend_from_slice(&48_000_u32.to_le_bytes());
    wav.extend_from_slice(&[2, 0, 16, 0]);
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&48_u32.to_le_bytes());
    wav.resize(92, 0);
    wav
}

#[tokio::test]
async fn managed_speech_collects_the_entire_stream_and_returns_storage_metadata() {
    for chunked in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = Arc::new(Storage::default());
        let (gateway, usage) = with_storage(origin.local_addr().unwrap(), storage.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = async {
            let (mut socket, headers, body) = read_upstream_request(&origin).await;
            assert!(headers.starts_with("post /v1/audio/speech "));
            assert!(body.get("muxwing").is_none());
            assert_eq!(body["response_format"], "pcm");
            let framing = if chunked {
                "Transfer-Encoding: chunked"
            } else {
                "Content-Length: 6"
            };
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\n{framing}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            socket
                .write_all(if chunked { b"1\r\n\x00\r\n" } else { b"\x00" })
                .await
                .unwrap();
            tokio::task::yield_now().await;
            socket
                .write_all(if chunked {
                    b"5\r\n\x01\x02\x03\x04\x05\r\n0\r\n\r\n"
                } else {
                    b"\x01\x02\x03\x04\x05"
                })
                .await
                .unwrap();
        };
        let client = async {
            let response = request_body(address, &managed_request()).await;
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers()["content-type"], "application/json");
            let value: Value = response.json().await.unwrap();
            assert_eq!(value["url"], value["muxwing"]["url"]);
            assert_eq!(value["muxwing"]["target"], "mock");
            assert_eq!(value["muxwing"]["bucket"], "fixture");
            assert_eq!(value["muxwing"]["content_type"], "application/octet-stream");
            assert_eq!(value["muxwing"]["size_bytes"], 6);
            assert_eq!(value["muxwing"]["sha256"], SHA256);
            assert!(
                value["muxwing"]["key"]
                    .as_str()
                    .unwrap()
                    .starts_with("muxwing/test/sample/audio/")
            );
            assert!(value["muxwing"].get("duration_ms").is_none());
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(serve(gateway, listener), upstream, client);
        })
        .await
        .unwrap();
        let uploads = storage.uploads.lock().unwrap();
        assert_eq!(uploads.len(), 1);
        assert_eq!(uploads[0].bytes.as_ref(), [0, 1, 2, 3, 4, 5]);
        assert_eq!(uploads[0].content_type, MediaType::Pcm);
        assert!(uploads[0].options.upload_to_storage);
        assert_eq!(uploads[0].options.storage_target.as_deref(), Some("mock"));
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].status, AttemptStatus::Succeeded);
        assert_eq!(events[1].request_id, uploads[0].request_id);
        assert_eq!(events[1].attempt_id, uploads[0].attempt_id);
        assert_eq!(events[1].audio.as_ref().unwrap().output_bytes, 6);
    }
}

#[tokio::test]
async fn truncated_managed_speech_never_uploads_or_replays() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = Arc::new(Storage::default());
    let (gateway, usage) = with_storage(origin.local_addr().unwrap(), storage.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = async {
        let (mut socket, _, body) = read_upstream_request(&origin).await;
        assert!(body.get("muxwing").is_none());
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\nContent-Length: 6\r\nConnection: close\r\n\r\n\x00\x01").await.unwrap();
    };
    let client = async {
        let response = request_body(address, &managed_request()).await;
        assert_eq!(response.status(), 502);
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "upstream_error"
        );
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve(gateway, listener), upstream, client);
    })
    .await
    .unwrap();
    assert!(storage.uploads.lock().unwrap().is_empty());
    {
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].status, AttemptStatus::Failed);
        assert_eq!(events[1].attempt_number, 1);
    }
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn managed_wav_preserves_its_encoding_and_returns_duration() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = Arc::new(Storage::default());
    let (gateway, _) = with_storage(origin.local_addr().unwrap(), storage.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let wav = wav_fixture();
    let upstream = async {
        let (mut socket, _, body) = read_upstream_request(&origin).await;
        assert_eq!(body["response_format"], "wav");
        assert!(body.get("muxwing").is_none());
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: audio/wav\r\nContent-Length: 92\r\nConnection: close\r\n\r\n").await.unwrap();
        socket.write_all(&wav).await.unwrap();
    };
    let client = async {
        let mut body = managed_request();
        body["response_format"] = json!("wav");
        let response = request_body(address, &body).await;
        assert_eq!(response.status(), 200);
        let value: Value = response.json().await.unwrap();
        assert_eq!(value["muxwing"]["duration_ms"], 1);
        assert_eq!(value["muxwing"]["content_type"], "audio/wav");
        assert!(value["url"].as_str().unwrap().ends_with(".wav"));
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve(gateway, listener), upstream, client);
    })
    .await
    .unwrap();
    let uploads = storage.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].bytes.as_ref(), wav);
    assert_eq!(uploads[0].content_type, MediaType::Wav);
}

#[tokio::test]
#[cfg(feature = "google")]
async fn google_buffered_speech_uploads_decoded_wav_and_keeps_native_parameters() {
    use base64::{Engine, engine::general_purpose::STANDARD};

    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = Arc::new(Storage::default());
    let (gateway, usage) = gateway_configured_with_media(
        origin.local_addr().unwrap(),
        1024,
        5_000,
        ProviderKind::Google,
        |config| {
            config.media = Some(storage_config());
            for deployment in config.deployments.values_mut() {
                deployment.model = "cloud-tts".into();
            }
        },
        Some(Arc::new(Factory(storage.clone()))),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let wav = wav_fixture();
    let upstream = async {
        let (mut socket, headers, body) = read_upstream_request(&origin).await;
        assert!(headers.starts_with("post /v1/text:synthesize "));
        assert_eq!(body["input"]["text"], "test");
        assert_eq!(body["voice"]["name"], "en-US-Neural2-A");
        // The pinned Google model serializes LINEAR16 as its numeric enum value.
        assert_eq!(body["audioConfig"]["audioEncoding"], 1);
        assert!(body.get("muxwing").is_none());
        let response = serde_json::to_vec(&json!({"audioContent":STANDARD.encode(&wav)})).unwrap();
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).as_bytes()).await.unwrap();
        socket.write_all(&response).await.unwrap();
    };
    let client = async {
        let mut body = managed_request();
        body["voice"] = json!("en-US-Neural2-A");
        body["response_format"] = json!("wav");
        let response = request_body(address, &body).await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "application/json");
        let value: Value = response.json().await.unwrap();
        assert_eq!(value["muxwing"]["duration_ms"], 1);
        assert_eq!(value["muxwing"]["size_bytes"], wav.len());
        assert_eq!(value["muxwing"]["content_type"], "audio/wav");
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve(gateway, listener), upstream, client);
    })
    .await
    .unwrap();
    let uploads = storage.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].bytes.as_ref(), wav);
    assert_eq!(uploads[0].content_type, MediaType::Wav);
    assert_eq!(
        usage.events.lock().unwrap().last().unwrap().status,
        AttemptStatus::Succeeded
    );
}

#[tokio::test]
async fn managed_wav_does_not_validate_audio_contents() {
    for wav in [b"invalid wav".to_vec(), wav_fixture()[..91].to_vec()] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = Arc::new(Storage::default());
        let (gateway, usage) = with_storage(origin.local_addr().unwrap(), storage.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = async {
            let mut socket = upstream(&origin).await;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: audio/wav\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", wav.len()).as_bytes()).await.unwrap();
            socket.write_all(&wav).await.unwrap();
        };
        let client = async {
            let mut body = managed_request();
            body["response_format"] = json!("wav");
            let response = request_body(address, &body).await;
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers()["content-type"], "application/json");
            let value: Value = response.json().await.unwrap();
            assert!(value["muxwing"].get("duration_ms").is_none());
            assert_eq!(value["muxwing"]["size_bytes"], wav.len());
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(serve(gateway, listener), upstream, client);
        })
        .await
        .unwrap();
        {
            let uploads = storage.uploads.lock().unwrap();
            assert_eq!(uploads.len(), 1);
            assert_eq!(uploads[0].bytes.as_ref(), wav);
        }
        assert_eq!(
            usage.events.lock().unwrap().last().unwrap().attempt_number,
            1
        );
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn storage_failure_returns_json_without_committing_audio_headers() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = Arc::new(Storage {
        busy: true,
        ..Default::default()
    });
    let (gateway, usage) = with_storage(origin.local_addr().unwrap(), storage.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = async {
        let mut socket = upstream(&origin).await;
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\nContent-Length: 2\r\nConnection: close\r\n\r\n\x00\x01").await.unwrap();
    };
    let client = async {
        let response = request_body(address, &managed_request()).await;
        assert_eq!(response.status(), 503);
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "media_storage_busy"
        );
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve(gateway, listener), upstream, client);
    })
    .await
    .unwrap();
    assert_eq!(storage.uploads.lock().unwrap().len(), 1);
    assert_eq!(
        usage.events.lock().unwrap().last().unwrap().status,
        AttemptStatus::Failed
    );
}

#[tokio::test]
async fn invalid_storage_overrides_fail_before_inference() {
    for options in [
        json!({"upload_to_storage":true,"storage_target":"missing"}),
        json!({"upload_to_storage":true,"directory_prefix":"../escape"}),
        json!({"upload_to_storage":true,"use_public_url":true}),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = Arc::new(Storage::default());
        let (gateway, _) = with_storage(origin.local_addr().unwrap(), storage.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut body = managed_request();
        body["muxwing"]["media"] = options;
        timeout(Duration::from_secs(5), async {
            tokio::join!(serve(gateway, listener), async {
                let response = request_body(address, &body).await;
                assert_eq!(response.status(), 400);
            });
        })
        .await
        .unwrap();
        assert!(storage.uploads.lock().unwrap().is_empty());
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn waiting_for_storage_does_not_hold_up_an_independent_speech_request() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = Arc::new(Storage {
        blocked: true,
        ..Default::default()
    });
    let (gateway, _) = with_storage(origin.local_addr().unwrap(), storage.clone());
    let gateway = Arc::new(gateway);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let serve_two = async {
        let mut requests = Vec::new();
        for _ in 0..2 {
            let (socket, _) = listener.accept().await.unwrap();
            let gateway = gateway.clone();
            requests.push(tokio::spawn(async move {
                let mut session = Session::new_h1(Box::new(Stream::from(socket)));
                assert!(session.as_downstream_mut().read_request().await.unwrap());
                gateway
                    .request_filter(&mut session, &mut gateway.new_ctx())
                    .await
                    .unwrap();
            }));
        }
        for request in requests {
            request.await.unwrap();
        }
    };
    let upstream = async {
        for _ in 0..2 {
            let mut socket = upstream(&origin).await;
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\nContent-Length: 2\r\nConnection: close\r\n\r\n\x00\x01").await.unwrap();
        }
    };
    let client = async {
        let managed = tokio::spawn(async move { request_body(address, &managed_request()).await });
        storage.entered.notified().await;
        let response = request(address).await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.bytes().await.unwrap().as_ref(), [0, 1]);
        assert!(!managed.is_finished());
        storage.release.notify_one();
        assert_eq!(managed.await.unwrap().status(), 200);
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve_two, upstream, client);
    })
    .await
    .unwrap();
    assert_eq!(storage.uploads.lock().unwrap().len(), 1);
}
