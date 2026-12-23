use super::*;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    providers::AdapterContext,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(feature = "redis")]
#[path = "redis_tests.rs"]
mod redis;

#[tokio::test]
async fn background_cache_never_waits_and_recovery_preserves_complete_input() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = url::Url::parse(&format!("http://{}/v1", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move {
        let (mut count, path, body) = receive(&listener).await;
        assert!(path.ends_with(":countTokens"));
        assert_eq!(
            body["contents"],
            json!([{"role":"user","parts":[{"text":""}]}])
        );
        assert!(body.to_string().find("private user message").is_none());
        respond(&mut count, 200, json!({"totalTokens":5000})).await;
        let (mut socket, path, body) = receive(&listener).await;
        assert!(path.ends_with("/cachedContents"));
        assert_eq!(
            body["systemInstruction"]["parts"][0]["text"],
            "static prompt"
        );
        assert!(
            body.get("contents").is_none(),
            "user data must never enter prefix storage"
        );
        assert!(body.get("tools").is_some());
        tokio::time::sleep(Duration::from_millis(250)).await;
        let expiry: time::OffsetDateTime = (SystemTime::now() + Duration::from_secs(3600)).into();
        respond(
            &mut socket,
            200,
            json!({"name":"projects/123456/locations/global/cachedContents/cache-1",
            "expireTime":expiry.format(&time::format_description::well_known::Rfc3339).unwrap(),"usageMetadata":{"totalTokenCount":5000}}),
        )
        .await;
    });
    let credential = Secret::parse("test", &SecretRef::Env("test".into())).unwrap();
    let options = json!({"project":"test-project","context_cache":{
        "model_aliases":["chat-model"],"min_prefix_chars":1}})
    .as_object()
    .unwrap()
    .clone();
    let context = PreparationContext {
        adapter: AdapterContext {
            base_url: &url,
            credential: &credential,
            upstream_model: "gemini-3.5-flash-lite",
            account_options: &options,
        },
        caller: "test-caller",
        target_binding: "test-account",
        continuation_keys: None,
        credential: Arc::new(credential.clone()),
        deadline: Instant::now() + Duration::from_secs(20),
        max_event_bytes: 65536,
        max_response_bytes: 65536,
    };
    let body = json!({"systemInstruction":{"parts":[{"text":"static prompt"}]},
        "tools":[{"functionDeclarations":[{"name":"search"}]}],"toolConfig":{"functionCallingConfig":{"mode":"AUTO"}},
        "contents":[{"role":"user","parts":[{"text":"private user message"}]}],
        "generationConfig":{"temperature":0.1}});
    let full = Bytes::from(serde_json::to_vec(&body).unwrap());
    let start = Instant::now();
    for _ in 0..20 {
        let (request, recovery) =
            prepare(&context, "chat-model", full.clone(), true, true).unwrap();
        assert!(recovery.is_none());
        assert_eq!(request.body.as_bytes().unwrap(), full.as_ref());
    }
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "cache setup must not wait for its HTTP request"
    );
    server.await.unwrap();
    let (cached, mut recovery) = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let result = prepare(&context, "chat-model", full.clone(), true, true).unwrap();
            if result.1.is_some() {
                break result;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let (disabled, recovery_disabled) =
        prepare(&context, "chat-model", full.clone(), true, false).unwrap();
    assert!(recovery_disabled.is_none());
    assert_eq!(
        disabled.body.as_bytes().unwrap(),
        full.as_ref(),
        "off must bypass an already warm cache"
    );
    let cached: Value = serde_json::from_slice(cached.body.as_bytes().unwrap()).unwrap();
    assert_eq!(cached["contents"], body["contents"]);
    assert_eq!(cached["generationConfig"], body["generationConfig"]);
    assert!(cached.get("systemInstruction").is_none());
    assert!(cached.get("tools").is_none());
    assert!(cached.get("toolConfig").is_none());
    assert!(
        prepare(&context, "other-model", full.clone(), true, true)
            .unwrap()
            .1
            .is_none()
    );
    let policy = GoogleAccountOptions::parse(&options)
        .unwrap()
        .context_cache
        .unwrap();
    let prefix = prefix(&body, &policy).unwrap();
    let original_key = key(&context, &policy, &prefix);
    let mut other = context;
    other.caller = "another-caller";
    assert_ne!(original_key, key(&other, &policy, &prefix));
    other.caller = "test-caller";
    other.target_binding = "another-account";
    assert_ne!(original_key, key(&other, &policy, &prefix));
    other.target_binding = "test-account";
    other.adapter.upstream_model = "other-upstream-model";
    assert_ne!(original_key, key(&other, &policy, &prefix));
    let recovery = recovery.as_mut().unwrap();
    assert!(
        recovery
            .reject(400, br#"{"error":{"message":"invalid parameter"}}"#)
            .is_none()
    );
    let missing = br#"{"error":{"message":"CachedContent not found"}}"#;
    assert!(recovery.reject(403, missing).is_none());
    let restored = recovery.reject(404, missing).unwrap();
    assert_eq!(restored.body.as_bytes().unwrap(), full.as_ref());
    assert!(
        recovery.reject(404, missing).is_none(),
        "only one recovery is permitted"
    );
    assert!(recovery.state.lock().unwrap().resource.is_none());
}

#[test]
fn deleted_google_cache_recovers_only_the_referenced_resource_once() {
    let url = url::Url::parse("http://localhost/v1").unwrap();
    let credential = Secret::parse("test", &SecretRef::Env("test".into())).unwrap();
    let options = json!({"project":"test-project"})
        .as_object()
        .unwrap()
        .clone();
    let full = Bytes::from_static(
        br#"{"contents":[{"role":"user","parts":[{"text":"complete input"}]}]}"#,
    );
    let request = super::super::wire::prepare(
        AdapterContext {
            base_url: &url,
            credential: &credential,
            upstream_model: "gemini-3.5-flash-lite",
            account_options: &options,
        },
        full.clone(),
        true,
    )
    .unwrap();
    let resource = "projects/123/locations/global/cachedContents/543411550191353856";
    let mut recovery = Recovery {
        full: Some(request),
        state: Arc::new(Mutex::new(State {
            resource: Some(Resource {
                name: resource.into(),
                expires: Instant::now() + Duration::from_secs(60),
                shared_value: None,
            }),
            ..State::default()
        })),
        resource: resource.into(),
        shared: None,
    };
    let error = json!({"error":{"code":400,"status":"INVALID_ARGUMENT",
        "message":"Invalid resource state for cache content 543411550191353856."}});
    let bytes = serde_json::to_vec(&error).unwrap();
    for status in [401, 403, 404, 429, 500] {
        assert!(recovery.reject(status, &bytes).is_none());
    }
    for message in [
        "Invalid resource state for cache content 5434115501913538560.",
        "Invalid resource state for cache content 123.",
        "Invalid resource state for model 543411550191353856.",
        "Invalid cached content parameter",
    ] {
        let mut unrelated = error.clone();
        unrelated["error"]["message"] = message.into();
        assert!(
            recovery
                .reject(400, &serde_json::to_vec(&unrelated).unwrap())
                .is_none()
        );
    }
    assert!(recovery.state.lock().unwrap().resource.is_some());
    let restored = recovery.reject(400, &bytes).unwrap();
    assert_eq!(restored.body.as_bytes().unwrap(), full.as_ref());
    assert!(recovery.state.lock().unwrap().resource.is_none());
    assert!(recovery.reject(400, &bytes).is_none());
}

#[test]
fn prefix_changes_and_hot_config_cannot_reuse_old_entry() {
    let options = Options {
        model_aliases: vec!["chat-model".into()],
        ttl_seconds: 60,
        refresh_before_seconds: 10,
        min_prefix_chars: 4,
        min_prefix_tokens: 4096,
    };
    assert!(options.validate().is_ok());
    assert!(
        prefix(
            &json!({"systemInstruction":{"parts":[{"text":"abc"}]}}),
            &options
        )
        .is_none()
    );
    assert!(
        prefix(
            &json!({"contents":[{"role":"user","parts":[{"text":"long user content"}]}]}),
            &options
        )
        .is_none()
    );
    let mut invalid = options.clone();
    invalid.refresh_before_seconds = 60;
    assert!(invalid.validate().is_err());
}

async fn receive(listener: &tokio::net::TcpListener) -> (tokio::net::TcpStream, String, Value) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let n = socket.read(&mut buffer).await.unwrap();
        assert_ne!(n, 0);
        bytes.extend_from_slice(&buffer[..n]);
        if let Some(end) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..end]);
            let length: usize = headers
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length: ")
                        .map(str::to_owned)
                })
                .unwrap()
                .parse()
                .unwrap();
            if bytes.len() >= end + 4 + length {
                let path = headers
                    .lines()
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .to_owned();
                let body = serde_json::from_slice(&bytes[end + 4..end + 4 + length]).unwrap();
                return (socket, path, body);
            }
        }
    }
}

async fn respond(socket: &mut tokio::net::TcpStream, status: u16, body: Value) {
    let body = body.to_string();
    socket.write_all(format!("HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
}

#[tokio::test]
async fn short_prefix_is_counted_once_without_creating_a_cache() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = url::Url::parse(&format!("http://{}/v1", listener.local_addr().unwrap())).unwrap();
    let credential = Secret::parse("test", &SecretRef::Env("test".into())).unwrap();
    let options = json!({"project":"short-prefix","context_cache":{
        "model_aliases":["chat-model"],"min_prefix_chars":1}})
    .as_object()
    .unwrap()
    .clone();
    let context = PreparationContext {
        adapter: AdapterContext {
            base_url: &url,
            credential: &credential,
            upstream_model: "gemini-3.5-flash-lite",
            account_options: &options,
        },
        caller: "test-short-prefix",
        target_binding: "test-account",
        continuation_keys: None,
        credential: Arc::new(credential.clone()),
        deadline: Instant::now() + Duration::from_secs(20),
        max_event_bytes: 65536,
        max_response_bytes: 65536,
    };
    let body = json!({"systemInstruction":{"parts":[{"text":"short system prompt"}]},
        "contents":[{"role":"user","parts":[{"text":"private input"}]}]});
    let full = Bytes::from(serde_json::to_vec(&body).unwrap());
    for _ in 0..3 {
        prepare(&context, "chat-model", full.clone(), false, false).unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
    for _ in 0..2 {
        prepare(&context, "chat-model", full.clone(), false, true).unwrap();
    }
    let (mut socket, path, counted) = receive(&listener).await;
    assert!(path.ends_with(":countTokens"));
    assert!(!counted.to_string().contains("private input"));
    respond(&mut socket, 200, json!({"totalTokens":1331})).await;
    let policy = GoogleAccountOptions::parse(&options)
        .unwrap()
        .context_cache
        .unwrap();
    let key = key(&context, &policy, &prefix(&body, &policy).unwrap());
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if manager()
                .unwrap()
                .entries
                .get(&key)
                .unwrap()
                .lock()
                .unwrap()
                .too_small
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    for _ in 0..10 {
        let (request, recovery) =
            prepare(&context, "chat-model", full.clone(), false, true).unwrap();
        assert!(recovery.is_none());
        assert_eq!(request.body.as_bytes().unwrap(), full.as_ref());
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}
