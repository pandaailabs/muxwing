use super::*;
use crate::buffering::BufferBudget;
use muxwing_config::{Config, ConfigCompiler, ConfigStore};
use muxwing_core::{
    credentials::SecretRef, protocol::images::ImageUploads, providers::OpenAiRequest,
};
use serde_json::json;
use std::sync::Arc;

const OSS: &str = "https://bucket.oss-us-east-1.aliyuncs.com/reference.png";
const OTHER: &str = "https://other.example/image.png?sig=x%2fy";

fn environment() -> (Arc<ConfigStore>, Arc<BufferBudget>) {
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("test".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("test".into());
    }
    let store = Arc::new(ConfigStore::new(
        Snapshot::compile(config, &ConfigCompiler::default()).unwrap(),
    ));
    (store.clone(), BufferBudget::new(store))
}

fn run(mut input: Value, operation: Operation) -> OpenAiRequest {
    input["model"] = json!("agent-default");
    let mut request: OpenAiRequest = serde_json::from_value(input).unwrap();
    let (store, buffers) = environment();
    configure(
        &mut request,
        operation,
        &store.snapshot(),
        &buffers.reserve(operation.is_media()),
    )
    .unwrap();
    assert!(request.muxwing.image_processing.is_none());
    assert!(
        serde_json::to_value(&request)
            .unwrap()
            .get("muxwing")
            .is_none()
    );
    request
}

fn control() -> Value {
    json!({"image_processing":{"max_long_edge":1024,"quality":85,"format":"auto"}})
}

fn value(request: &OpenAiRequest, key: &str) -> Value {
    serde_json::from_str(request.fields[key].get()).unwrap()
}

#[test]
fn image_generation_and_edit_url_forms_share_one_policy_and_preserve_unknown_urls() {
    for operation in [Operation::ImageGenerations, Operation::ImageEdits] {
        let request = run(
            json!({"image":[OSS,OTHER],"images":[{"image_url":OSS},{"image_url":OTHER},{"file_id":"file-1"}],"prompt":OSS,"muxwing":control()}),
            operation,
        );
        assert!(
            value(&request, "image")[0]
                .as_str()
                .unwrap()
                .contains("x-oss-process=")
        );
        assert_eq!(value(&request, "image")[1], OTHER);
        assert!(
            value(&request, "images")[0]["image_url"]
                .as_str()
                .unwrap()
                .contains("x-oss-process=")
        );
        assert_eq!(value(&request, "images")[1]["image_url"], OTHER);
        assert_eq!(value(&request, "images")[2]["file_id"], "file-1");
        assert_eq!(value(&request, "prompt"), OSS);
    }
}

#[test]
fn chat_and_responses_only_rewrite_image_content_not_text_or_tool_arguments() {
    let request = run(
        json!({"messages":[{"role":"user","content":[{"type":"text","text":OSS},{"type":"image_url","image_url":{"url":OSS,"detail":"high"}},{"type":"image_url","image_url":{"url":OTHER}}]}],"muxwing":control()}),
        Operation::Chat,
    );
    let parts = value(&request, "messages")[0]["content"].clone();
    assert_eq!(parts[0]["text"], OSS);
    assert_eq!(parts[1]["image_url"]["detail"], "high");
    assert!(
        parts[1]["image_url"]["url"]
            .as_str()
            .unwrap()
            .contains("x-oss-process=")
    );
    assert_eq!(parts[2]["image_url"]["url"], OTHER);
    let request = run(
        json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":OSS}]},{"type":"function_call","arguments":OSS}],"muxwing":control()}),
        Operation::Responses,
    );
    assert!(
        value(&request, "input")[0]["content"][0]["image_url"]
            .as_str()
            .unwrap()
            .contains("x-oss-process=")
    );
    assert_eq!(value(&request, "input")[1]["arguments"], OSS);
}

#[test]
fn video_reference_images_are_processed_but_motion_videos_are_untouched() {
    let mut extension = control();
    extension["video"] = json!({"references":[{"type":"image","url":OSS,"role":"first_frame"},{"type":"video","url":OSS,"role":"reference"}],"watermark":false});
    let request = run(
        json!({"input_reference":{"image_url":OSS},"muxwing":extension}),
        Operation::VideoGenerations,
    );
    assert!(
        value(&request, "input_reference")["image_url"]
            .as_str()
            .unwrap()
            .contains("x-oss-process=")
    );
    let video: Value = serde_json::from_str(request.muxwing.video.as_ref().unwrap().get()).unwrap();
    assert!(
        video["references"][0]["url"]
            .as_str()
            .unwrap()
            .contains("x-oss-process=")
    );
    assert_eq!(video["references"][0]["role"], "first_frame");
    assert_eq!(video["references"][1]["url"], OSS);
}

#[test]
fn absent_options_masks_and_multipart_uploads_preserve_original_images() {
    let request = run(json!({"image":OSS}), Operation::ImageGenerations);
    assert_eq!(value(&request, "image"), OSS);
    let request = run(
        json!({"images":[{"image_url":OSS}],"mask":{"image_url":OSS},"muxwing":control()}),
        Operation::ImageEdits,
    );
    assert_eq!(value(&request, "images")[0]["image_url"], OSS);
    assert_eq!(value(&request, "mask")["image_url"], OSS);
    let (store, buffers) = environment();
    let mut request: OpenAiRequest =
        serde_json::from_value(json!({"model":"agent-default","muxwing":control()})).unwrap();
    request.uploads = muxwing_core::protocol::uploads::RequestUploads::Images(ImageUploads {
        images: vec![bytes::Bytes::from_static(b"original")],
        mask: None,
    });
    configure(
        &mut request,
        Operation::ImageEdits,
        &store.snapshot(),
        &buffers.reserve(true),
    )
    .unwrap();
    assert_eq!(
        request.uploads.images().unwrap().images[0].as_ref(),
        b"original"
    );
}

#[test]
fn invalid_request_options_fail_before_any_inference() {
    let (store, buffers) = environment();
    for option in [
        Value::Null,
        json!({}),
        json!({"quality":0}),
        json!({"max_long_edge":9999}),
        json!({"format":"bogus"}),
        json!({"quality":85,"url":"https://bad"}),
    ] {
        let mut request: OpenAiRequest = serde_json::from_value(
            json!({"model":"agent-default","image":OTHER,"muxwing":{"image_processing":option}}),
        )
        .unwrap();
        let err = configure(
            &mut request,
            Operation::ImageGenerations,
            &store.snapshot(),
            &buffers.reserve(true),
        )
        .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, "invalid_image_processing");
    }
}

#[tokio::test]
async fn multipart_sdk_extension_accepts_processing_alongside_other_gateway_options() {
    let extension = json!({"image_processing":{"max_long_edge":1024},"prefix_cache":false});
    let body = format!(
        "--boundary\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nagent-default\r\n--boundary\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nEdit\r\n--boundary\r\nContent-Disposition: form-data; name=\"muxwing\"\r\n\r\n{extension}\r\n--boundary\r\nContent-Disposition: form-data; name=\"image\"; filename=\"image.png\"\r\nContent-Type: image/png\r\n\r\noriginal\r\n--boundary--\r\n"
    );
    let mut request = crate::request::multipart::decode(body.into(), "boundary", 4096)
        .await
        .unwrap();
    assert!(request.muxwing.image_processing.is_some());
    let (store, buffers) = environment();
    configure(
        &mut request,
        Operation::ImageEdits,
        &store.snapshot(),
        &buffers.reserve(true),
    )
    .unwrap();
    assert!(request.muxwing.image_processing.is_none());
    assert_eq!(
        request.uploads.images().unwrap().images[0].as_ref(),
        b"original"
    );
    assert!(
        serde_json::to_value(&request)
            .unwrap()
            .get("muxwing")
            .is_none()
    );
}
