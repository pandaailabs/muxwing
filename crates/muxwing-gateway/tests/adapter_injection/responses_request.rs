use super::*;
use muxwing_core::providers::RequestAffinity;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

#[derive(Default)]
struct ObservedResolver {
    affinity_calls: AtomicUsize,
    adapter_calls: AtomicUsize,
}

impl AdapterResolver for ObservedResolver {
    fn request_affinity(
        &self,
        _: Operation,
        _: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        self.affinity_calls.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }

    fn resolve(&self, _: ProviderKind, _: Operation) -> Option<&dyn ProviderAdapter> {
        self.adapter_calls.fetch_add(1, Ordering::Relaxed);
        None
    }
}

#[tokio::test]
async fn responses_background_rejection_precedes_account_selection_and_upstream_attempts() {
    for stream in [false, true] {
        for background in [json!(true), json!("true"), json!(1), json!({}), json!([])] {
            let resolver = Arc::new(ObservedResolver::default());
            let (gateway, usage) =
                gateway_with_adapters("http://127.0.0.1:1/v1", resolver.clone(), |snapshot| {
                    // If planning reached routing, no account could serve this request.
                    for account in snapshot.config.accounts.values_mut() {
                        account.enabled = false;
                    }
                });
            let (status, media_type, body) = request_body(
                gateway,
                "/v1/responses",
                json!({"model":"agent-default","input":"hello","background":background,"stream":stream}),
            )
            .await;
            assert_eq!(status, 400);
            assert_eq!(media_type, "application/json");
            let error: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(error["error"]["type"], "invalid_request_error");
            assert_eq!(
                error["error"]["code"],
                if background == true {
                    "unsupported_parameter"
                } else {
                    "invalid_request"
                }
            );
            assert_eq!(resolver.affinity_calls.load(Ordering::Relaxed), 0);
            assert_eq!(resolver.adapter_calls.load(Ordering::Relaxed), 0);
            assert!(usage.events.lock().unwrap().is_empty());
            assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
        }
    }
}

#[tokio::test]
async fn responses_foreground_options_reach_upstream_unchanged_and_account_normally() {
    for background in [None, Some(json!(false)), Some(Value::Null)] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                for provider in snapshot.config.providers.values_mut() {
                    provider.kind = ProviderKind::OpenRouter;
                }
            },
        );
        let mut request = json!({"model":"agent-default","input":[
            {"type":"reasoning","encrypted_content":"opaque"},
            {"type":"custom_tool_call_output","call_id":"call_1","output":"done"}
        ],"previous_response_id":"resp_parent","extension":{"native":"preserve"}});
        if let Some(value) = &background {
            request["background"] = value.clone();
        }
        let response = json!({"object":"response","id":"resp_foreground","model":"upstream-model",
            "status":"completed","access_programs":null,"output":[],
            "usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10}});
        let upstream = async {
            let (socket, _) = origin.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            assert_eq!(session.req_header().uri.path(), "/v1/responses");
            let mut body = Vec::new();
            while let Some(chunk) = session.read_request_body().await.unwrap() {
                body.extend_from_slice(&chunk);
            }
            let forwarded: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(forwarded["provider"]["allow_fallbacks"], false);
            assert_eq!(forwarded.get("background"), background.as_ref());
            for field in ["input", "previous_response_id"] {
                assert_eq!(forwarded[field], request[field]);
            }
            assert!(forwarded.get("extension").is_none());
            let body = Bytes::from(serde_json::to_vec(&response).unwrap());
            let mut head = pingora::http::ResponseHeader::build(200, None).unwrap();
            head.insert_header("content-type", "application/json")
                .unwrap();
            head.insert_header("content-length", body.len().to_string())
                .unwrap();
            session
                .write_response_header(Box::new(head), false)
                .await
                .unwrap();
            session.write_response_body(Some(body), true).await.unwrap();
        };
        let (_, (status, media_type, body)) = tokio::join!(
            upstream,
            request_body(gateway, "/v1/responses", request.clone())
        );
        assert_eq!(status, 200);
        assert_eq!(media_type, "application/json");
        let mut normalized = response.clone();
        normalized["usage"] = Value::Null;
        normalized["muxwing"] = json!({"provider_usage": response["usage"]});
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), normalized);
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[1].status,
            muxwing_core::usage::AttemptStatus::Succeeded
        );
        assert_eq!(records[1].usage.total, Some(10));
        assert_eq!(records[1].usage.input, Some(7));
        assert_eq!(records[1].usage.output, Some(3));
        assert_eq!(records[1].usage.raw.as_ref(), Some(&response["usage"]));
    }
}
