#![cfg(feature = "google")]
use bytes::Bytes;
use muxwing_config::credentials::LocalCredentials;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::ProviderKind,
    protocol::sse::StreamDecoder,
    providers::{
        AdapterContext, AdapterError, AdapterResolver, AttemptPreparation, ContinuationKeys,
        OpenAiRequest, Operation, PreparationContext, PreparedAttempt, ProviderAdapter,
    },
};
use muxwing_providers::{
    google::GoogleResponsesAdapter,
    registry::{ProviderRegistry, register_builtin},
    sse::SseDecoder,
};
use serde_json::{Value, json};
use std::sync::Arc;

fn keys(active: &str, keep_old: bool) -> Arc<ContinuationKeys> {
    let mut keys =
        std::collections::BTreeMap::from([("new".into(), [7; 32]), ("alias".into(), [3; 32])]);
    if keep_old {
        keys.insert("old".into(), [3; 32]);
    }
    Arc::new(ContinuationKeys::new(active.into(), keys).unwrap())
}

fn prepared(
    value: Value,
    keys: Option<Arc<ContinuationKeys>>,
    caller: &str,
    target: &str,
) -> Result<PreparedAttempt, AdapterError> {
    let request = request(value);
    let credential =
        Arc::new(Secret::parse("test-token", &SecretRef::Inline("test".into())).unwrap());
    let base = "https://aiplatform.googleapis.com/v1".parse().unwrap();
    let options = json!({"project":"test-project"});
    let result = GoogleResponsesAdapter.prepare_attempt(
        PreparationContext {
            adapter: AdapterContext {
                base_url: &base,
                credential: &credential,
                upstream_model: "gemini-3.1-flash",
                account_options: options.as_object().unwrap(),
            },
            caller,
            continuation_keys: keys,
            target_binding: target,
            credential: credential.clone(),
            deadline: std::time::Instant::now() + std::time::Duration::from_secs(1),
            max_event_bytes: 65536,
            max_response_bytes: 65536,
        },
        &request,
    );
    match result {
        AttemptPreparation::Ready(result) => result,
        AttemptPreparation::Deferred(_) => {
            panic!("continuation must be checked before media download")
        }
    }
}

#[test]
fn standard_encrypted_parts_roundtrip_rotate_keys_and_authenticate_all_bindings() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let parts = json!([
        {"text":"public summary","thought":true,"thoughtSignature":"c2lnMQ=="},
        {"text":"Calling tools","thoughtSignature":"c2lnMg=="},
        {"functionCall":{"name":"add","args":{"a":19,"b":23}},"thoughtSignature":"c2lnMw=="},
        {"functionCall":{"name":"other","args":{}}},
        {"text":"","thoughtSignature":"c2lnNA=="}
    ]);
    let mut attempt = prepared(json!({"input":"Add", "reasoning":{"summary":"auto"}, "include":["reasoning.encrypted_content"]}), Some(keys("old", true)), "caller", "target").unwrap();
    let body: Value = serde_json::from_slice(attempt.request.body.as_bytes().unwrap()).unwrap();
    assert_eq!(
        body["generationConfig"]["thinkingConfig"]["includeThoughts"],
        true
    );
    let output: Value = serde_json::from_slice(
        &attempt
            .decoder
            .decode_buffered(Bytes::from(
                serde_json::to_vec(&native(parts.clone(), "STOP")).unwrap(),
            ))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        output["output"][0]["summary"],
        json!([{"type":"summary_text","text":"public summary"}])
    );
    assert!(
        output["output"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item.get("extra_content").is_none())
    );
    assert!(
        output["output"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "reasoning")
            .all(|item| item.get("content").is_none() && item["encrypted_content"].is_string())
    );
    let mut input = vec![json!({"role":"user","content":"Add"})];
    input.extend(output["output"].as_array().unwrap().iter().cloned());
    for item in output["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "function_call")
    {
        input.push(json!({"type":"function_call_output","call_id":item["call_id"],"output":"42"}));
    }
    let history = json!({"input":input});
    assert_eq!(
        GoogleResponsesAdapter
            .request_affinity(&request(history.clone()))
            .unwrap()
            .unwrap()
            .binding
            .as_deref(),
        Some("target")
    );
    let replay = prepared(history.clone(), Some(keys("new", true)), "caller", "target").unwrap();
    let body: Value = serde_json::from_slice(replay.request.body.as_bytes().unwrap()).unwrap();
    assert_eq!(body["contents"][1]["parts"], parts);
    assert_eq!(body["contents"][2]["parts"].as_array().unwrap().len(), 2);
    for (keyring, caller, target) in [
        (None, "caller", "target"),
        (Some(keys("new", false)), "caller", "target"),
        (Some(keys("old", true)), "other-caller", "target"),
        (Some(keys("old", true)), "caller", "other-target"),
    ] {
        assert!(prepared(history.clone(), keyring, caller, target).is_err());
    }
    let token = output["output"][0]["encrypted_content"].as_str().unwrap();
    let envelope: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(token.strip_prefix("igc1.").unwrap())
            .unwrap(),
    )
    .unwrap();
    for path in ["kid", "target_binding", "provider", "version"] {
        let mut changed = history.clone();
        let mut tampered = envelope.clone();
        tampered["header"][path] = if path == "version" {
            json!(2)
        } else if path == "kid" {
            json!("alias")
        } else {
            json!("tampered")
        };
        changed["input"][1]["encrypted_content"] = json!(format!(
            "igc1.{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&tampered).unwrap())
        ));
        if path == "target_binding" {
            assert!(
                GoogleResponsesAdapter
                    .request_affinity(&request(changed.clone()))
                    .is_err()
            );
        }
        // Even a media URL may not start work before authentication fails.
        changed["input"].as_array_mut().unwrap().push(json!({"role":"user","content":[{"type":"input_image","image_url":"http://127.0.0.1:1/image.png"}]}));
        assert!(prepared(changed, Some(keys("old", true)), "caller", "target").is_err());
    }
    let mut corrupted = history.clone();
    let mut ciphertext = envelope.clone();
    let mut bytes = URL_SAFE_NO_PAD
        .decode(ciphertext["ciphertext"].as_str().unwrap())
        .unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    ciphertext["ciphertext"] = json!(URL_SAFE_NO_PAD.encode(bytes));
    corrupted["input"][1]["encrypted_content"] = json!(format!(
        "igc1.{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&ciphertext).unwrap())
    ));
    assert!(prepared(corrupted, Some(keys("old", true)), "caller", "target").is_err());
    let mut duplicate = history.clone();
    duplicate["input"]
        .as_array_mut()
        .unwrap()
        .insert(2, output["output"][0].clone());
    assert!(prepared(duplicate, Some(keys("old", true)), "caller", "target").is_err());
    let mut changed_text = history.clone();
    changed_text["input"][3]["content"][0]["text"] = json!("Changed");
    assert!(prepared(changed_text, Some(keys("old", true)), "caller", "target").is_err());
    let mut changed_call = history;
    changed_call["input"][5]["call_id"] = json!("another-call");
    assert!(prepared(changed_call, Some(keys("old", true)), "caller", "target").is_err());
}

#[test]
fn encrypted_sse_done_items_are_complete_and_unrequested_thoughts_remain_hidden() {
    let mut attempt = prepared(json!({"input":"Hello", "stream":true, "reasoning":{}, "prompt_cache_key":"", "client_metadata":{"x-codex-turn-metadata":"{}"}, "include":["reasoning.encrypted_content"]}), Some(keys("old", true)), "caller", "target").unwrap();
    let source = native(
        json!([{"text":"hidden-native-text", "thought":true, "thoughtSignature":"AQID"}, {"text":"Visible","thoughtSignature":"BAUG"}]),
        "STOP",
    );
    let mut wire = attempt
        .decoder
        .stream(Bytes::from(format!("data: {}\n\n", source)))
        .unwrap()
        .bytes
        .to_vec();
    wire.extend_from_slice(&attempt.decoder.finish_stream().unwrap());
    let text = String::from_utf8(wire.clone()).unwrap();
    assert!(!text.contains("hidden-native-text"));
    assert!(!text.contains("extra_content"));
    let mut parser = SseDecoder::new(65536);
    let events: Vec<Value> = parser
        .feed(&wire)
        .unwrap()
        .iter()
        .map(|event| serde_json::from_str(&event.data).unwrap())
        .collect();
    for event in &events {
        if event["item"]["type"] == "reasoning" {
            if event["type"] == "response.output_item.added" {
                assert!(event["item"].get("encrypted_content").is_none());
            }
            if event["type"] == "response.output_item.done" {
                assert!(event["item"]["encrypted_content"].is_string());
            }
        }
    }
    let completed = &events.last().unwrap()["response"];
    let replay = prepared(
        json!({"input":completed["output"]}),
        Some(keys("old", true)),
        "caller",
        "target",
    )
    .unwrap();
    let body: Value = serde_json::from_slice(replay.request.body.as_bytes().unwrap()).unwrap();
    assert_eq!(
        body["contents"][0]["parts"],
        source["candidates"][0]["content"]["parts"]
    );
    assert!(
        prepare(json!({"input":"Hello", "reasoning":{"summary":null}, "prompt_cache_key":null}))
            .is_ok()
    );
    assert!(prepare(json!({"input":"Hello", "prompt_cache_key":"x".repeat(65)})).is_err());
    assert!(prepare(json!({"input":"Hello", "client_metadata":{"thread_id":17}})).is_err());
    let req = request(json!({"input":"Hello", "reasoning":{"summary":"auto"}}));
    let mut legacy = GoogleResponsesAdapter.response_decoder(&req, 65536);
    let response: Value = serde_json::from_slice(
        &legacy
            .decode_buffered(Bytes::from(serde_json::to_vec(&source).unwrap()))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(response["output"][0]["summary"][0]["type"], "summary_text");
    assert!(response["output"][0].get("content").is_none());
    assert!(prepare(json!({"input":response["output"]})).is_ok());
}

fn request(mut value: Value) -> OpenAiRequest {
    value["model"] = json!("google-alias");
    serde_json::from_value(value).unwrap()
}

fn prepare(value: Value) -> Result<Value, AdapterError> {
    prepare_model(value, "gemini-2.5-flash")
}

fn prepare_model(value: Value, model: &str) -> Result<Value, AdapterError> {
    let request = request(value);
    let credential = Secret::parse("test-token", &SecretRef::Env("test".into())).unwrap();
    let prepared = GoogleResponsesAdapter.prepare(
        AdapterContext {
            base_url: &url::Url::parse("https://aiplatform.googleapis.com/v1").unwrap(),
            credential: &credential,
            upstream_model: model,
            account_options: json!({"project":"test-project"}).as_object().unwrap(),
        },
        &request,
    )?;
    assert!(prepared.headers["authorization"].is_sensitive());
    assert_eq!(
        prepared.path,
        format!(
            "/v1/projects/test-project/locations/global/publishers/google/models/{model}:{}",
            if request.stream == Some(true) {
                "streamGenerateContent?alt=sse"
            } else {
                "generateContent"
            }
        )
    );
    Ok(serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap())
}

#[test]
fn reasoning_effort_and_summary_share_chat_semantics_without_losing_limits_or_schema() {
    let schema = json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"],"additionalProperties":false});
    for (model, effort, expected) in [
        ("gemini-2.5-flash", "none", json!({"thinkingBudget":0})),
        ("gemini-2.5-flash", "low", json!({"thinkingBudget":1024})),
        (
            "gemini-3.5-flash-lite",
            "minimal",
            json!({"thinkingLevel":4}),
        ),
        ("gemini-3.8-flash", "minimal", json!({"thinkingLevel":1})),
        ("gemini-3.8-flash", "high", json!({"thinkingLevel":3})),
    ] {
        for summary in [false, true] {
            let mut value = json!({"input":"Return 42", "reasoning":{"effort":effort}, "max_output_tokens":4096,
                "text":{"format":{"type":"json_schema","name":"answer","schema":schema,"strict":true}}});
            if summary {
                value["reasoning"]["summary"] = json!("auto");
            }
            let output = prepare_model(value.clone(), model).unwrap();
            let mut expected = expected.clone();
            if summary {
                expected["includeThoughts"] = json!(true);
            }
            assert_eq!(
                output["generationConfig"]["thinkingConfig"], expected,
                "{model} {effort}"
            );
            assert_eq!(output["generationConfig"]["maxOutputTokens"], 4096);
            assert_eq!(output["generationConfig"]["responseJsonSchema"], schema);
            GoogleResponsesAdapter
                .validate_request(model, &request(value))
                .unwrap();
        }
    }
    for reasoning in [Value::Null, json!({}), json!({"effort":null})] {
        let output = prepare_model(
            json!({"input":"Hello", "reasoning":reasoning}),
            "gemini-3.8-flash",
        )
        .unwrap();
        assert!(output["generationConfig"].get("thinkingConfig").is_none());
    }
}

#[test]
fn reasoning_target_preflight_rejects_before_media_and_keeps_request_errors_terminal() {
    for (model, effort) in [
        ("gemini-3.8-flash", "none"),
        ("gemini-2.5-pro", "none"),
        ("gemini-3.8-flash", "xhigh"),
    ] {
        let req = request(
            json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":"https://invalid.example/test.png"}]}],
            "reasoning":{"effort":effort}}),
        );
        assert!(matches!(
            GoogleResponsesAdapter.validate_request(model, &req),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    for fields in [
        json!({"reasoning":3}),
        json!({"reasoning":{"effort":"ultra"}}),
        json!({"max_output_tokens":0}),
        json!({"temperature":3}),
    ] {
        let mut value = json!({"input":"Hello"});
        value
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert!(matches!(
            GoogleResponsesAdapter.validate_request("gemini-3.8-flash", &request(value)),
            Err(AdapterError::InvalidRequest)
        ));
    }
}

fn native(parts: Value, finish: &str) -> Value {
    json!({"responseId":"google-response-1","modelVersion":"gemini-2.5-flash","createTime":"2026-09-28T00:00:00Z",
        "candidates":[{"index":0,"content":{"role":"model","parts":parts},"finishReason":finish}],
        "usageMetadata":{"promptTokenCount":3,"toolUsePromptTokenCount":2,"candidatesTokenCount":4,"thoughtsTokenCount":5,"totalTokenCount":14,"cachedContentTokenCount":1}})
}

fn decode(source: Value) -> (Value, muxwing_core::providers::ResponseMetadata) {
    let request = request(json!({"input":"Hello"}));
    let mut decoder = GoogleResponsesAdapter.response_decoder(&request, 65536);
    let response: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(Bytes::from(serde_json::to_vec(&source).unwrap()))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    (response, decoder.metadata().clone())
}

#[test]
fn native_request_reuses_typed_contents_function_tools_and_structured_output() {
    let response = prepare(json!({"input":[{"role":"user","content":[
        {"type":"input_text","text":"Add"},{"type":"input_image","image_url":"data:image/png;base64,AQID","detail":"auto"}
    ]}],"instructions":"Be concise","max_output_tokens":256,"temperature":0.2,"top_p":0.9,
        "tools":[{"type":"function","name":"add","parameters":{"type":"object","properties":{"a":{"type":"number"}}},"strict":false}],
        "tool_choice":{"type":"function","name":"add"},"background":false,"truncation":"disabled",
        "text":{"format":{"type":"json_schema","name":"answer","schema":{"type":"object","properties":{"answer":{"type":"integer"}}}}}})).unwrap();
    assert_eq!(
        response["contents"][0]["parts"][1]["inlineData"]["data"],
        "AQID"
    );
    assert_eq!(
        response["systemInstruction"]["parts"][0]["text"],
        "Be concise"
    );
    assert_eq!(response["generationConfig"]["maxOutputTokens"], 256);
    assert_eq!(
        response["generationConfig"]["responseJsonSchema"]["type"],
        "object"
    );
    assert_eq!(
        response["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"],
        json!(["add"])
    );
    assert_eq!(
        response["tools"][0]["functionDeclarations"][0]["name"],
        "add"
    );
    assert_eq!(
        prepare(json!({"input":"Hello","background":null,"truncation":null})).unwrap(),
        prepare(json!({"input":"Hello"})).unwrap()
    );
}

#[test]
fn returned_text_formats_do_not_emit_invalid_null_fields() {
    for (text, expected) in [
        (json!({}), json!({"format":{"type":"text"}})),
        (
            json!({"format":{"type":"json_schema","name":"answer","schema":{"type":"object"}}}),
            json!({"format":{"type":"json_schema","name":"answer","schema":{"type":"object"},"strict":null}}),
        ),
    ] {
        let request = request(json!({"input":"Hello","text":text}));
        let mut decoder = GoogleResponsesAdapter.response_decoder(&request, 65536);
        let response: Value = serde_json::from_slice(
            &decoder
                .decode_buffered(Bytes::from(
                    serde_json::to_vec(&native(json!([{"text":"Hello"}]), "STOP")).unwrap(),
                ))
                .unwrap()
                .into_json()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(response["text"], expected);
        assert_eq!(response["output"][0]["content"][0]["logprobs"], json!([]));
    }
}

#[test]
fn signed_parts_parallel_functions_and_signature_only_tail_replay_without_merging() {
    let parts = json!([
        {"text":"thinking","thought":true,"thoughtSignature":"c2lnMQ=="},
        {"text":"Calling tools","thoughtSignature":"c2lnMg=="},
        {"functionCall":{"name":"add","args":{"a":19,"b":23}},"thoughtSignature":"c2lnMw=="},
        {"functionCall":{"name":"other","args":{}}},
        {"text":"","thoughtSignature":"c2lnNA=="}
    ]);
    let (response, _) = decode(native(parts.clone(), "STOP"));
    assert_eq!(response["output"].as_array().unwrap().len(), 5);
    assert_eq!(response["output"][0]["type"], "reasoning");
    assert_eq!(
        response["output"][3]["extra_content"]["google"]["parts"][0]["functionCall"]["args"],
        json!({})
    );
    assert!(response["output"][0].get("encrypted_content").is_none());
    let mut input = vec![json!({"role":"user","content":"Add"})];
    input.extend(response["output"].as_array().unwrap().iter().cloned());
    for item in response["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "function_call")
    {
        input.push(json!({"type":"function_call_output","call_id":item["call_id"],"output":"42"}));
    }
    let history = json!({"input":input,"tool_choice":"none","store":false});
    let prepared = prepare(history.clone()).unwrap();
    assert_eq!(prepared["contents"][1]["parts"], parts);
    assert_eq!(
        prepared["contents"][2]["parts"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        prepared["contents"][2]["parts"][0]["functionResponse"]["response"]["output"],
        42
    );
    let mut changed_text = history.clone();
    changed_text["input"][2]["content"][0]["text"] = json!("Changed");
    assert!(matches!(
        prepare(changed_text),
        Err(AdapterError::InvalidRequest)
    ));
    let mut changed_thought = history;
    changed_thought["input"][1]["content"][0]["text"] = json!("Changed");
    assert!(matches!(
        prepare(changed_thought),
        Err(AdapterError::InvalidRequest)
    ));
    let (empty_call, _) = decode(native(
        json!([{"functionCall":{"name":"empty"},"thoughtSignature":"c2ln"}]),
        "STOP",
    ));
    let item = empty_call["output"][0].clone();
    assert_eq!(item["arguments"], "{}");
    let empty_history = prepare(json!({"input":[{"role":"user","content":"Run"}, item,
        {"type":"function_call_output","call_id":empty_call["output"][0]["call_id"],"output":"done"}]})).unwrap();
    assert_eq!(
        empty_history["contents"][1]["parts"][0]["functionCall"],
        json!({"name":"empty"})
    );
    assert!(matches!(
        prepare(json!({"input":[{"role":"user","content":"Run"},
        {"type":"reasoning","id":"rs_invalid","summary":[],"extra_content":{"google":{"parts":[
            {"thought":true,"functionCall":{"name":"hidden","args":{}},"thoughtSignature":"c2ln"}
        ]}}}]})),
        Err(AdapterError::InvalidRequest)
    ));
}

#[test]
fn missing_cache_write_usage_stays_unknown_while_native_accounting_and_ids_are_preserved() {
    let source = native(json!([{"text":"READY"}]), "STOP");
    let (response, metadata) = decode(source.clone());
    assert_eq!(response["object"], "response");
    assert_eq!(response["status"], "completed");
    assert_eq!(response["store"], false);
    assert!(response["usage"].is_null());
    assert_eq!(
        response["muxwing"]["provider_usage"],
        source["usageMetadata"]
    );
    assert_eq!(metadata.usage.raw, Some(source["usageMetadata"].clone()));
    assert_eq!(metadata.usage.input, Some(5));
    assert_eq!(metadata.usage.output, Some(9));
    assert_eq!(metadata.usage.total, Some(14));
    assert_eq!(metadata.response_id.as_deref(), response["id"].as_str());
    assert_eq!(metadata.actual_model.as_deref(), response["model"].as_str());
    let (without_usage, metadata) = decode(
        json!({"candidates":[{"content":{"parts":[{"text":"done"}]},"finishReason":"STOP"}]}),
    );
    assert!(without_usage.get("muxwing").is_none());
    assert_eq!(metadata.usage.input, None);
    assert_eq!(metadata.usage.output, None);
}

#[test]
fn unsupported_request_semantics_fail_before_upstream_submission() {
    for fields in [
        json!({"store":true}),
        json!({"previous_response_id":"resp_previous"}),
        json!({"parallel_tool_calls":false}),
        json!({"reasoning":{"effort":"xhigh"}}),
        json!({"include":["reasoning.encrypted_content"]}),
        json!({"future_semantics":true}),
        json!({"text":{"format":{"type":"grammar","grammar":"x"}}}),
        json!({"tools":[{"type":"web_search"}]}),
        json!({"tools":[{"type":"function","name":"run","parameters":{},"strict":true}]}),
        json!({"tools":[{"type":"function","name":"run","parameters":{},"async":true}]}),
        json!({"input":[{"type":"item_reference","id":"item_previous"}]}),
        json!({"input":[{"role":"user","content":[{"type":"input_file","file_id":"file_previous"}]}]}),
    ] {
        let mut value = json!({"input":"Hello"});
        value
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert!(
            matches!(
                prepare(value.clone()),
                Err(AdapterError::UnsupportedParameter(_))
            ),
            "{value}"
        );
    }
}

#[test]
fn incomplete_and_bad_native_outputs_cannot_be_reported_as_success() {
    let (response, metadata) = decode(native(json!([{"text":"partial"}]), "MAX_TOKENS"));
    assert_eq!(response["status"], "incomplete");
    assert_eq!(
        response["incomplete_details"]["reason"],
        "max_output_tokens"
    );
    assert!(metadata.partial);
    for parts in [
        json!([{"inlineData":{"mimeType":"image/png","data":"AQID"}}]),
        json!([{"functionCall":{"name":"run","partialArgs":[{"jsonPath":"$.a","numberValue":1}],"willContinue":true}}]),
    ] {
        let req = request(json!({"input":"Hello"}));
        let mut decoder = GoogleResponsesAdapter.response_decoder(&req, 65536);
        assert!(
            decoder
                .decode_buffered(Bytes::from(
                    serde_json::to_vec(&native(parts, "STOP")).unwrap()
                ))
                .is_err()
        );
        assert_eq!(decoder.metadata().usage.total, Some(14));
    }
    let req = request(json!({"input":"Hello"}));
    let mut decoder = GoogleResponsesAdapter.response_decoder(&req, 65536);
    assert!(matches!(
        decoder.decode_buffered(Bytes::from(
            serde_json::to_vec(&native(
                json!([{"text":"partial"}]),
                "FINISH_REASON_UNSPECIFIED"
            ))
            .unwrap()
        )),
        Err(AdapterError::MissingTerminal)
    ));
}

#[test]
fn registry_exposes_native_responses_and_google_history_affinity() {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    assert!(
        registry
            .resolve(ProviderKind::Google, Operation::Responses)
            .is_some()
    );
    let req = request(
        json!({"input":[{"role":"assistant","content":"x","extra_content":{"google":{"parts":[{"text":"x","thoughtSignature":"AQID"}]}}}]}),
    );
    assert_eq!(
        registry
            .request_affinity(Operation::Responses, &req)
            .unwrap()
            .unwrap()
            .provider,
        ProviderKind::Google
    );
    let req = request(json!({"input":"plain","future_vendor_field":true}));
    assert!(
        registry
            .request_affinity(Operation::Responses, &req)
            .unwrap()
            .is_none()
    );
}

fn event(value: &Value) -> Vec<u8> {
    format!("data: {value}\n\n").into_bytes()
}

fn events(bytes: &[u8]) -> Vec<Value> {
    let mut decoder = SseDecoder::new(65536);
    let events = decoder.feed(bytes).unwrap();
    decoder.finish().unwrap();
    events
        .into_iter()
        .map(|event| {
            let value: Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(event.event.as_deref(), value["type"].as_str());
            value
        })
        .collect()
}

fn verify_stream(events: &[Value]) -> &Value {
    assert_eq!(events.first().unwrap()["type"], "response.created");
    assert_eq!(events.last().unwrap()["type"], "response.completed");
    let completed = &events.last().unwrap()["response"];
    let mut item_done = 0;
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event["sequence_number"], index);
        if let Some(response) = event.get("response") {
            for field in ["id", "model", "object", "created_at"] {
                assert_eq!(response[field], completed[field]);
            }
        }
        if event["type"] == "response.output_item.done" {
            let output_index = event["output_index"].as_u64().unwrap() as usize;
            assert_eq!(event["item"], completed["output"][output_index]);
            item_done += 1;
        }
    }
    assert_eq!(item_done, completed["output"].as_array().unwrap().len());
    completed
}

#[test]
fn native_sse_streams_before_finish_and_handles_every_split_and_late_usage() {
    let req = request(json!({"input":"Hello","stream":true,"store":false}));
    let first = event(&native(
        json!([{"text":"你好"}]),
        "FINISH_REASON_UNSPECIFIED",
    ));
    let last = event(&native(
        json!([{"text":"世界"},{"text":"","thoughtSignature":"c2ln"}]),
        "STOP",
    ));
    let late_usage = json!({"promptTokenCount":3,"toolUsePromptTokenCount":2,"candidatesTokenCount":7,"thoughtsTokenCount":5,"totalTokenCount":17,"cachedContentTokenCount":1});
    let source = [
        first.clone(),
        last,
        event(&json!({"usageMetadata":late_usage})),
    ]
    .concat();
    let mut incremental = GoogleResponsesAdapter.response_decoder(&req, 65536);
    let before_finish = incremental.stream(first.into()).unwrap();
    assert!(before_finish.has_output && !before_finish.terminal);
    let first_events = events(&before_finish.bytes);
    assert!(
        first_events
            .iter()
            .any(|value| value["type"] == "response.output_text.delta" && value["delta"] == "你好")
    );
    assert!(
        !first_events
            .iter()
            .any(|value| value["type"] == "response.completed")
    );
    for split in 0..=source.len() {
        let mut decoder = GoogleResponsesAdapter.response_decoder(&req, 65536);
        let a = decoder
            .stream(Bytes::copy_from_slice(&source[..split]))
            .unwrap();
        let b = decoder
            .stream(Bytes::copy_from_slice(&source[split..]))
            .unwrap();
        assert!(!a.terminal && !b.terminal);
        let footer = decoder.finish_stream().unwrap();
        let wire = [a.bytes.as_ref(), b.bytes.as_ref(), footer.as_ref()].concat();
        assert!(
            !wire
                .windows(b"[DONE]".len())
                .any(|value| value == b"[DONE]")
        );
        let decoded = events(&wire);
        let completed = verify_stream(&decoded);
        let text: String = completed["output"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "message")
            .map(|item| item["content"][0]["text"].as_str().unwrap())
            .collect();
        assert_eq!(text, "你好世界");
        assert_eq!(completed["muxwing"]["provider_usage"], late_usage);
        assert!(completed["usage"].is_null());
        assert_eq!(
            completed["output"][2]["extra_content"]["google"]["parts"][0]["thoughtSignature"],
            "c2ln"
        );
        assert_eq!(decoder.metadata().usage.total, Some(17));
        assert!(decoder.finish_stream().is_err());
    }
}

#[test]
fn streamed_reasoning_and_parallel_tools_preserve_native_parts_for_followup() {
    let req = request(json!({"input":"Add","stream":true}));
    let parts = json!([
        {"text":"thinking","thought":true,"thoughtSignature":"c2lnMQ=="},
        {"functionCall":{"name":"add","args":{"a":19,"b":23}},"thoughtSignature":"c2lnMg=="},
        {"functionCall":{"name":"other","args":{}}}
    ]);
    let mut decoder = GoogleResponsesAdapter.response_decoder(&req, 65536);
    let mut wire = Vec::new();
    for (index, part) in parts.as_array().unwrap().iter().enumerate() {
        let chunk = decoder
            .stream(
                event(&native(
                    json!([part]),
                    if index == 2 {
                        "STOP"
                    } else {
                        "FINISH_REASON_UNSPECIFIED"
                    },
                ))
                .into(),
            )
            .unwrap();
        let decoded = events(&chunk.bytes);
        if index == 1 {
            assert!(
                decoded
                    .iter()
                    .any(|event| event["type"] == "response.function_call_arguments.delta")
            );
            assert!(
                !decoded
                    .iter()
                    .any(|event| event["type"] == "response.completed")
            );
        }
        wire.extend_from_slice(&chunk.bytes);
    }
    wire.extend_from_slice(&decoder.finish_stream().unwrap());
    let decoded = events(&wire);
    let completed = verify_stream(&decoded);
    assert!(decoded.iter().any(
        |event| event["type"] == "response.reasoning_text.done" && event["text"] == "thinking"
    ));
    let mut input = vec![json!({"role":"user","content":"Add"})];
    input.extend(completed["output"].as_array().unwrap().iter().cloned());
    for item in completed["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "function_call")
    {
        input.push(json!({"type":"function_call_output","call_id":item["call_id"],"output":"42"}));
    }
    assert_eq!(
        prepare(json!({"input":input,"tool_choice":"none"})).unwrap()["contents"][1]["parts"],
        parts
    );
}

#[test]
fn sse_rejects_truncation_identity_changes_output_after_finish_and_unbounded_snapshots() {
    let req = request(json!({"input":"Hello","stream":true}));
    let mut incomplete = GoogleResponsesAdapter.response_decoder(&req, 65536);
    incomplete
        .stream(
            event(&native(
                json!([{"text":"partial"}]),
                "FINISH_REASON_UNSPECIFIED",
            ))
            .into(),
        )
        .unwrap();
    assert!(matches!(
        incomplete.finish_stream(),
        Err(AdapterError::MissingTerminal)
    ));
    let mut truncated = GoogleResponsesAdapter.response_decoder(&req, 65536);
    truncated
        .stream(Bytes::from_static(b"data: {\"usageMetadata\":{}}"))
        .unwrap();
    assert!(matches!(
        truncated.finish_stream(),
        Err(AdapterError::Framing(_))
    ));
    for mutation in [
        json!({"responseId":"changed"}),
        json!({"modelVersion":"changed"}),
        json!({"createTime":"2026-09-29T00:00:00Z"}),
    ] {
        let mut decoder = GoogleResponsesAdapter.response_decoder(&req, 65536);
        decoder
            .stream(
                event(&native(
                    json!([{"text":"first"}]),
                    "FINISH_REASON_UNSPECIFIED",
                ))
                .into(),
            )
            .unwrap();
        let mut changed = native(json!([{"text":"second"}]), "STOP");
        changed
            .as_object_mut()
            .unwrap()
            .extend(mutation.as_object().unwrap().clone());
        assert!(matches!(
            decoder.stream(event(&changed).into()),
            Err(AdapterError::InvalidResponse)
        ));
        assert_eq!(decoder.metadata().usage.total, Some(14));
    }
    let mut late = GoogleResponsesAdapter.response_decoder(&req, 65536);
    late.stream(event(&native(json!([{"text":"done"}]), "STOP")).into())
        .unwrap();
    assert!(matches!(
        late.stream(event(&native(json!([{"text":"late"}]), "STOP")).into()),
        Err(AdapterError::AfterTerminal)
    ));
    let mut bounded = GoogleResponsesAdapter.response_decoder(&req, 4096);
    let chunk = native(
        json!([{"text":"x".repeat(1000)}]),
        "FINISH_REASON_UNSPECIFIED",
    );
    assert!(bounded.stream(event(&chunk).into()).unwrap().has_output);
    assert!(matches!(
        bounded.stream(event(&chunk).into()),
        Err(AdapterError::Framing(
            muxwing_core::protocol::sse::DecodeError::TooLarge
        ))
    ));
}
