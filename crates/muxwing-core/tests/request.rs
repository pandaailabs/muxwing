use muxwing_core::providers::OpenAiRequest;
use serde_json::json;

#[test]
fn prefix_cache_is_explicit_and_never_leaks_to_the_provider() {
    for flag in [None, Some(false), Some(true)] {
        let mut body = json!({"model":"alias","messages":[{"role":"user","content":"hi"}]});
        if let Some(enabled) = flag {
            body["muxwing"] = json!({"prefix_cache":enabled});
        }
        let request: OpenAiRequest = serde_json::from_value(body).unwrap();
        assert_eq!(request.muxwing.prefix_cache, flag == Some(true));
        assert!(!request.fields.contains_key("muxwing"));
        assert!(
            serde_json::to_value(request)
                .unwrap()
                .get("muxwing")
                .is_none()
        );
    }
    for invalid in [
        json!({"prefix_cache":"true"}),
        json!({"prefix_cahce":true}),
        json!(null),
    ] {
        assert!(
            serde_json::from_value::<OpenAiRequest>(json!({"model":"alias","muxwing":invalid}))
                .is_err()
        );
    }
}

#[test]
fn media_options_coexist_with_prefix_cache_without_reaching_providers() {
    for media in [json!({"upload_to_storage":true}), json!(null)] {
        let request: OpenAiRequest = serde_json::from_value(json!({
            "model":"alias", "muxwing":{"prefix_cache":true,"media":media}
        }))
        .unwrap();
        assert!(request.muxwing.prefix_cache);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                request.muxwing.media.as_ref().unwrap().get()
            )
            .unwrap(),
            media
        );
        assert!(!request.fields.contains_key("muxwing"));
        assert!(
            serde_json::to_value(request)
                .unwrap()
                .get("muxwing")
                .is_none()
        );
    }
}

#[test]
fn nullable_stream_uses_default_without_changing_opaque_continuation_items() {
    let history = json!([{"type":"reasoning","encrypted_content":"opaque-state"},
        {"type":"custom_tool_call_output","call_id":"tool-1","output":"result"}]);
    for stream in [
        None,
        Some(json!(null)),
        Some(json!(false)),
        Some(json!(true)),
    ] {
        let mut body = json!({"model":"alias","input":history});
        if let Some(value) = &stream {
            body["stream"] = value.clone();
        }
        let request: OpenAiRequest = serde_json::from_value(body).unwrap();
        assert_eq!(request.stream, stream.and_then(|value| value.as_bool()));
        assert_eq!(serde_json::to_value(request).unwrap()["input"], history);
    }
    for invalid in [json!("true"), json!(1), json!({}), json!([])] {
        assert!(
            serde_json::from_value::<OpenAiRequest>(json!({"model":"alias","stream":invalid}))
                .is_err()
        );
    }
}
