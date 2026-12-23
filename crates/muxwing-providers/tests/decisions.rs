use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    providers::{AdapterContext, OpenAiRequest, Operation, ProviderAdapter},
};
use muxwing_providers::{compatible::CompatibleAdapter, openrouter::OpenRouterDecisionsAdapter};
use serde_json::{Value, json};

fn body() -> Value {
    json!({"model":"decision-model","input":"The customer was charged twice.","questions":[
        {"type":"predicate","instructions":"Is there a billing issue?"},
        {"type":"choice","name":"same","instructions":"Pick a category","choices":[{"value":true},{"value":"true"}]},
        {"type":"score","name":"same","instructions":"Rate severity","levels":[{"label":"low"},{"label":"high"}]}]})
}
fn request(body: Value) -> OpenAiRequest {
    serde_json::from_value(body).unwrap()
}
fn source() -> Value {
    json!({"id":"decision-1","model":"typesafe/jev-1.14-20261014","provider":"TypeSafe","answers":{
        "q002":{"type":"score","score":0.75,"confidence":0.5,"probabilities":{"0":0.25,"1":0.75}},
        "q000":{"type":"noul","noul":0.99},
        "q001":{"type":"choice","choice":"c001","confidence":0.9,"probabilities":{"c000":0.02,"c001":0.98}}},
        "usage":{"input_tokens":200,"output_tokens":30,"input_tokens_details":{"cached_tokens":10},"cost":0.001}})
}

#[test]
fn request_maps_endpoint_and_opaque_keys_without_changing_original() {
    let mut input = body();
    input["safety_identifier"] = json!("opaque-end-user");
    let request = request(input.clone());
    for (base, expected) in [
        ("https://openrouter.ai/api/v1", "/api/alpha/decisions"),
        (
            "https://example.com/custom/alpha",
            "/custom/alpha/decisions",
        ),
    ] {
        let url = base.parse().unwrap();
        let credential = Secret::parse("test-key", &SecretRef::Env("TEST".into())).unwrap();
        let prepared = OpenRouterDecisionsAdapter
            .prepare(
                AdapterContext {
                    base_url: &url,
                    credential: &credential,
                    upstream_model: "typesafe/jev-1.14",
                    account_options: &Default::default(),
                },
                &request,
            )
            .unwrap();
        assert_eq!(prepared.path, expected);
        assert_eq!(prepared.headers["authorization"], "Bearer test-key");
        assert!(prepared.headers["authorization"].is_sensitive());
        let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
        assert_eq!(body["model"], "typesafe/jev-1.14");
        assert_eq!(body["user"], "opaque-end-user");
        assert_eq!(body["state"], input["input"]);
        assert_eq!(body["questions"]["q000"]["type"], "noul");
        assert_eq!(body["questions"]["q001"]["criteria"]["c000"]["value"], true);
        assert_eq!(
            body["questions"]["q001"]["criteria"]["c001"]["value"],
            "true"
        );
        assert!(body.get("input").is_none());
        assert!(body.get("muxwing").is_none());
    }
    assert_eq!(serde_json::to_value(request).unwrap(), input);
}

#[test]
fn response_restores_order_types_names_probability_arrays_and_usage() {
    let request = request(body());
    let mut decoder = OpenRouterDecisionsAdapter.response_decoder(&request, 8192);
    let response = decoder
        .decode_buffered(Bytes::from(source().to_string()))
        .unwrap()
        .into_json()
        .unwrap();
    let value: Value = serde_json::from_slice(&response).unwrap();
    assert_eq!(
        value["answers"][0],
        json!({"type":"predicate","name":null,"probability":0.99})
    );
    assert_eq!(value["answers"][1]["choice"], "true");
    assert_eq!(value["answers"][1]["name"], "same");
    assert_eq!(value["answers"][1]["probabilities"][0]["value"], true);
    assert_eq!(value["answers"][2]["probabilities"][1]["label"], "high");
    assert_eq!(value["usage"]["total_tokens"], 230);
    assert_eq!(value["usage"]["input_tokens_details"]["cached_tokens"], 10);
    assert_eq!(value["muxwing"]["provider_usage"], source()["usage"]);
    assert_eq!(
        decoder.metadata().actual_model.as_deref(),
        Some("typesafe/jev-1.14-20261014")
    );
    assert_eq!(decoder.metadata().usage.input, Some(200));
    assert!(
        OpenRouterDecisionsAdapter
            .attempt_policy(&request)
            .allow_ambiguous_replay
    );
}

#[test]
fn malformed_answers_cannot_be_interpreted_as_a_decision_and_retain_billed_usage() {
    for mutate in [
        |value: &mut Value| {
            value["answers"].as_object_mut().unwrap().remove("q000");
        },
        |value: &mut Value| {
            value["answers"]["q000"]["noul"] = json!(1.5);
        },
        |value: &mut Value| {
            value["answers"]["q001"]["choice"] = json!("invented");
        },
        |value: &mut Value| {
            value["answers"]["q001"]["probabilities"] = json!({"wrong":0.5,"c001":0.5});
        },
        |value: &mut Value| {
            value["answers"]["q002"]["score"] = json!(10);
        },
        |value: &mut Value| {
            value["answers"]["q001"]["probabilities"]["c000"] = json!(0.9);
        },
    ] {
        let mut source = source();
        mutate(&mut source);
        let mut decoder = OpenRouterDecisionsAdapter.response_decoder(&request(body()), 8192);
        assert!(
            decoder
                .decode_buffered(Bytes::from(source.to_string()))
                .is_err()
        );
        assert_eq!(decoder.metadata().usage.input, Some(200));
    }
}

#[test]
fn refusals_are_preserved_per_question() {
    let mut source = source();
    source["answers"]["q001"] = json!({"type":"refusal"});
    let mut decoder = OpenRouterDecisionsAdapter.response_decoder(&request(body()), 8192);
    let value: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(Bytes::from(source.to_string()))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(value["answers"][1], json!({"type":"refusal","name":"same"}));
    assert_eq!(value["answers"].as_array().unwrap().len(), 3);
}

#[test]
fn openai_native_requests_preserve_optional_fields_and_use_v1_decisions() {
    let mut value = body();
    value["prompt_cache_options"] = json!({"mode":"implicit","ttl":"30m"});
    let request = request(value.clone());
    let url = "https://api.openai.com/v1".parse().unwrap();
    let credential = Secret::parse("test-key", &SecretRef::Env("TEST".into())).unwrap();
    let options = Default::default();
    let context = || AdapterContext {
        base_url: &url,
        credential: &credential,
        upstream_model: "gpt-6-luna",
        account_options: &options,
    };
    let prepared = CompatibleAdapter::new(Operation::Decisions)
        .prepare(context(), &request)
        .unwrap();
    assert_eq!(prepared.path, "/v1/decisions");
    value["model"] = json!("gpt-6-luna");
    assert_eq!(
        serde_json::from_slice::<Value>(prepared.body.as_bytes().unwrap()).unwrap(),
        value
    );
    assert!(
        OpenRouterDecisionsAdapter
            .prepare(context(), &request)
            .is_err()
    );
}

#[test]
fn multimodal_conversation_keeps_roles_calls_json_and_top_level_images() {
    let mut value = body();
    value["input"] = json!([
        {"role":"developer","content":"Evaluate the evidence only"},
        {"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{}"},
        {"type":"function_call_output","call_id":"call_1","output":[{"type":"input_image","image_url":"https://example.com/product.png","detail":"high"}]},
        {"role":"user","content":[{"type":"input_json","data":{"issue":"damaged"}}]}]);
    let request = request(value);
    let url = "https://openrouter.ai/api/v1".parse().unwrap();
    let credential = Secret::parse("test-key", &SecretRef::Env("TEST".into())).unwrap();
    let prepared = OpenRouterDecisionsAdapter
        .prepare(
            AdapterContext {
                base_url: &url,
                credential: &credential,
                upstream_model: "typesafe/jev-1.14",
                account_options: &Default::default(),
            },
            &request,
        )
        .unwrap();
    let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(body["state"][0]["role"], "developer");
    assert_eq!(body["state"][2]["call_id"], "call_1");
    assert_eq!(
        body["state"][4]["image_url"]["url"],
        "https://example.com/product.png"
    );
    assert_eq!(
        serde_json::from_str::<Value>(body["state"][6].as_str().unwrap()).unwrap()["issue"],
        "damaged"
    );
}
