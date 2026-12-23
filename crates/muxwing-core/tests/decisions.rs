use muxwing_core::{
    domain::Capability,
    protocol::decisions::DecisionParameters,
    providers::{OpenAiRequest, Operation},
};
use serde_json::{Value, json};

fn request(value: Value) -> OpenAiRequest {
    serde_json::from_value(value).unwrap()
}
fn basic() -> Value {
    json!({"model":"decision-model","input":"The screen is broken.","questions":[{"type":"predicate","instructions":"Is the item damaged?"}]})
}

#[test]
fn choices_keep_boolean_and_text_distinct_and_reject_duplicate_values() {
    let mut body = basic();
    body["questions"] = json!([{"type":"choice","instructions":"Select a value","choices":[{"value":true},{"value":"true"}]}]);
    assert!(DecisionParameters::parse(&request(body.clone())).is_ok());
    body["questions"][0]["choices"][1]["value"] = json!(true);
    assert!(DecisionParameters::parse(&request(body)).is_err());
}

#[test]
fn invalid_question_counts_fields_and_streaming_fail_before_inference() {
    for update in [
        json!({"questions":[]}),
        json!({"stream":true}),
        json!({"stream":false}),
        json!({"state":"wrong protocol"}),
        json!({"questions":[{"type":"score","instructions":"Rate it","levels":[{"label":"one"}]}]}),
        json!({"questions":[{"type":"box","instructions":"Find it"}]}),
        json!({"input":{"unwrapped":"JSON"}}),
    ] {
        let mut body = basic();
        for (key, value) in update.as_object().unwrap() {
            body[key] = value.clone();
        }
        assert!(
            DecisionParameters::parse(&request(body.clone())).is_err(),
            "{body}"
        );
    }
    let mut body = basic();
    body["questions"] = Value::Array(vec![body["questions"][0].clone(); 401]);
    assert!(DecisionParameters::parse(&request(body)).is_err());
}

#[test]
fn image_routing_includes_question_images_but_ignores_image_shaped_json_data() {
    let mut body = basic();
    body["input"] = json!([{"role":"user","content":[{"type":"input_json","data":{"type":"input_image","image_url":"https://example.com/data"}}]}]);
    assert!(
        !request(body.clone())
            .requirements(Operation::Decisions)
            .capabilities
            .contains(&Capability::Vision)
    );
    body["questions"][0]["instructions"] = json!([{"type":"input_text","text":"Is it a match?"},{"type":"input_image","image_url":"https://example.com/reference.png"}]);
    let request = request(body);
    assert!(DecisionParameters::parse(&request).unwrap().has_images());
    assert!(
        request
            .requirements(Operation::Decisions)
            .capabilities
            .contains(&Capability::Vision)
    );
    assert!(!Operation::Decisions.is_media());
}

#[test]
fn conversation_tool_evidence_requires_a_matching_preceding_call() {
    let mut body = basic();
    body["input"] = json!([
        {"role":"developer","content":"Classify only observed results."},
        {"type":"custom_tool_call","call_id":"call_1","name":"lookup","input":"invoice"},
        {"type":"custom_tool_call_output","call_id":"call_1","output":[{"type":"input_text","text":"Paid twice"}]}]);
    assert!(DecisionParameters::parse(&request(body.clone())).is_ok());
    body["input"][2]["call_id"] = json!("missing");
    assert!(DecisionParameters::parse(&request(body.clone())).is_err());
    body["input"][2]["call_id"] = json!("call_1");
    body["input"][2]["type"] = json!("function_call_output");
    assert!(DecisionParameters::parse(&request(body)).is_err());
}
