use super::*;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

#[tokio::test]
async fn missing_google_cache_recovers_full_input_in_transport_once() {
    assert_google_cache_recovery(
        404,
        json!({"error":{"code":404,"message":"CachedContent not found"}}),
    )
    .await;
}

#[tokio::test]
async fn deleted_google_cache_recovers_full_input_in_transport_once() {
    assert_google_cache_recovery(
        400,
        json!({"error":{"code":400,"status":"INVALID_ARGUMENT",
        "message":"Invalid resource state for cache content demo."}}),
    )
    .await;
}

async fn assert_google_cache_recovery(cache_status: u16, cache_error: Value) {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for account in snapshot.config.accounts.values_mut() {
                account.options =
                    serde_json::from_value(json!({"project":"cache-fixture","context_cache":{
                    "model_aliases":["agent-default"],"min_prefix_chars":1}}))
                    .unwrap();
            }
            snapshot
                .config
                .models
                .get_mut("agent-default")
                .unwrap()
                .retry
                .max_attempts = 1;
        },
    );
    let (ready, mut cache_ready) = tokio::sync::mpsc::channel(1);
    let server = tokio::spawn(async move {
        let mut cached_calls = 0;
        let mut complete_calls = 0;
        for _ in 0..6 {
            let (socket, _) = origin.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            let path = session.req_header().uri.path().to_owned();
            let mut bytes = Vec::new();
            while let Some(chunk) = session.read_request_body().await.unwrap() {
                bytes.extend_from_slice(&chunk);
            }
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let control = path.ends_with("/cachedContents");
            let (status, response) = if path.ends_with(":countTokens") {
                assert_eq!(body["contents"][0]["parts"][0]["text"], "");
                (200, json!({"totalTokens":5000}))
            } else if control {
                assert!(body.get("contents").is_none());
                (
                    200,
                    json!({"name":"projects/cache-fixture/locations/global/cachedContents/demo",
                    "expireTime":"2099-01-01T00:00:00Z","usageMetadata":{"totalTokenCount":5000}}),
                )
            } else if body.get("cachedContent").is_some() {
                cached_calls += 1;
                assert!(body.get("systemInstruction").is_none());
                (cache_status, cache_error.clone())
            } else {
                complete_calls += 1;
                assert_eq!(
                    body["systemInstruction"]["parts"][0]["text"],
                    "fixed instruction"
                );
                assert_eq!(body["contents"][0]["parts"][0]["text"], "user request");
                (
                    200,
                    json!({"responseId":"native-id","modelVersion":"fixture-model",
                    "candidates":[{"index":0,"finishReason":"STOP","content":{"role":"model","parts":[{"text":"answer"}]}}],
                    "usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":1,"totalTokenCount":6}}),
                )
            };
            let response = response.to_string();
            let mut head = pingora::http::ResponseHeader::build(status, None).unwrap();
            head.insert_header("content-type", "application/json")
                .unwrap();
            head.insert_header("content-length", response.len().to_string())
                .unwrap();
            head.insert_header("connection", "close").unwrap();
            session
                .write_response_header(Box::new(head), false)
                .await
                .unwrap();
            session
                .write_response_body(Some(Bytes::from(response)), true)
                .await
                .unwrap();
            if control {
                ready.send(()).await.unwrap();
            }
        }
        assert_eq!(cached_calls, 1);
        assert_eq!(complete_calls, 3);
    });
    let client = async {
        let body = json!({"model":"agent-default","muxwing":{"prefix_cache":true},"messages":[{"role":"system","content":"fixed instruction"},{"role":"user","content":"user request"}]});
        for i in 0..3 {
            if i == 2 {
                cache_ready.recv().await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let (status, _, response) =
                request_body_ref(&gateway, "/v1/chat/completions", body.clone()).await;
            assert_eq!(status, 200, "{response}");
            assert_eq!(
                serde_json::from_str::<Value>(&response).unwrap()["choices"][0]["message"]["content"],
                "answer"
            );
        }
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(client, server).1.unwrap();
    })
    .await
    .unwrap();
    let records = usage.events.lock().unwrap();
    let finished: Vec<_> = records
        .iter()
        .filter(|r| r.status.as_str() == "succeeded")
        .collect();
    assert_eq!(finished.len(), 3);
    assert_eq!(
        finished.iter().filter_map(|r| r.usage.total).sum::<u64>(),
        18
    );
}
