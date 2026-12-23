use muxwing_core::{
    domain::Capability,
    providers::{OpenAiRequest, Operation},
};
use serde_json::json;

#[test]
fn absent_empty_or_null_tools_do_not_require_tool_capable_deployments() {
    for operation in [Operation::Chat, Operation::Responses] {
        for tools in [
            json!(null),
            json!([]),
            json!([{"type":"function","name":"lookup"}]),
        ] {
            let request: OpenAiRequest =
                serde_json::from_value(json!({"model":"alias","tools":tools})).unwrap();
            assert_eq!(
                request
                    .requirements(operation)
                    .capabilities
                    .contains(&Capability::Tools),
                tools.as_array().is_some_and(|tools| !tools.is_empty())
            );
        }
    }
    for functions in [json!(null), json!([]), json!([{"name":"lookup"}])] {
        let request: OpenAiRequest =
            serde_json::from_value(json!({"model":"alias","functions":functions})).unwrap();
        assert_eq!(
            request
                .requirements(Operation::Chat)
                .capabilities
                .contains(&Capability::Tools),
            functions
                .as_array()
                .is_some_and(|functions| !functions.is_empty())
        );
    }
}

#[test]
fn structured_output_uses_decoded_format_type_at_the_endpoint_specific_path() {
    for (operation, field) in [
        (Operation::Chat, "response_format"),
        (Operation::Responses, "text"),
    ] {
        for (format, expected) in [
            (json!({"type":"text","description":"json_schema"}), false),
            (
                json!({"type":"json_object","extension":{"json_schema":{}}}),
                false,
            ),
            (
                json!({"type":"json_schema","name":"answer","schema":{"type":"object"}}),
                true,
            ),
        ] {
            let mut body = json!({"model":"alias"});
            body[field] = if operation == Operation::Responses {
                json!({"format":format})
            } else {
                format
            };
            let request: OpenAiRequest = serde_json::from_value(body).unwrap();
            assert_eq!(
                request
                    .requirements(operation)
                    .capabilities
                    .contains(&Capability::StructuredOutput),
                expected
            );
        }
    }
    // JSON escaping must not change routing, and routing must not rewrite opaque fields.
    let source = r#"{"model":"alias","opaque":{"number":123456789012345678901234567890},"text":{"format":{"type":"json_\u0073chema","schema":{"type":"object"}}}}"#;
    let request: OpenAiRequest = serde_json::from_str(source).unwrap();
    assert!(
        request
            .requirements(Operation::Responses)
            .capabilities
            .contains(&Capability::StructuredOutput)
    );
    assert_eq!(serde_json::to_string(&request).unwrap(), source);
}

#[test]
fn extension_fields_from_other_operations_do_not_change_route_requirements() {
    let request: OpenAiRequest = serde_json::from_value(json!({"model":"alias",
        "tools":[{"type":"function","name":"lookup"}], "functions":[{"name":"lookup"}],
        "response_format":{"type":"json_schema"}, "text":{"format":{"type":"json_schema"}},
        "messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,opaque"}}]}],
        "input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"https://example.test/image"}]}]
    }))
    .unwrap();
    for operation in [
        Operation::Embeddings,
        Operation::ImageGenerations,
        Operation::ImageEdits,
        Operation::Speech,
        Operation::Transcription,
        Operation::Realtime,
    ] {
        assert_eq!(
            request.requirements(operation).capabilities,
            [operation.capability()].into()
        );
    }
}

#[test]
fn image_inputs_require_vision_including_history_and_tool_outputs_without_rewriting_it() {
    for (operation, source) in [
        (
            Operation::Chat,
            r#"{"model":"alias","messages":[{"role":"user","content":[{"type":"image_\u0075rl","image_url":{"url":"data:image/png;base64,opaque+/=="}}]},{"role":"assistant","content":"A picture"},{"role":"user","content":"Continue"}]}"#,
        ),
        (
            Operation::Responses,
            r#"{"model":"alias","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"https://example.test/no-extension"}]},{"role":"user","content":"Continue"}]}"#,
        ),
        (
            Operation::Responses,
            r#"{"model":"alias","input":[{"role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,opaque+/=="}]}]}"#,
        ),
        (
            Operation::Responses,
            r#"{"model":"alias","input":[{"type":"function_call_output","call_id":"call_1","output":[{"type":"input_image","image_url":"https://example.test/image"}]}]}"#,
        ),
        (
            Operation::Responses,
            r#"{"model":"alias","input":[{"type":"custom_tool_call_output","call_id":"call_1","output":[{"type":"input_image","image_url":"data:image/png;base64,opaque+/=="}]}]}"#,
        ),
    ] {
        let request: OpenAiRequest = serde_json::from_str(source).unwrap();
        assert!(
            request
                .requirements(operation)
                .capabilities
                .contains(&Capability::Vision)
        );
        assert_eq!(serde_json::to_string(&request).unwrap(), source);
    }
}

#[test]
fn image_like_tool_schemas_call_arguments_and_text_do_not_require_vision() {
    let request: OpenAiRequest = serde_json::from_value(json!({
        "model":"alias",
        "tools":[{"type":"function","parameters":{"properties":{
            "image":{"type":"input_image"},"picture":{"type":"image_url"}
        }}}],
        "messages":[{"role":"user","content":"image_url input_image"}],
        "input":[
            {"type":"function_call_output","call_id":"call_1","output":"[{\"type\":\"input_image\",\"image_url\":\"https://example.test/image\"}]"},
            {"type":"custom_tool_call_output","call_id":"call_2","output":[{"type":"input_text","text":"input_image"}]},
            {"type":"function_call","content":[{"type":"input_image","image_url":"https://example.test/image"}]},
            {"role":"user","content":[{"type":"input_text","text":"input_image"}]}
        ]
    })).unwrap();
    for operation in [Operation::Chat, Operation::Responses] {
        assert!(
            !request
                .requirements(operation)
                .capabilities
                .contains(&Capability::Vision)
        );
    }
}
