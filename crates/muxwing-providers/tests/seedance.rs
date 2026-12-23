use bytes::Bytes;
use http::HeaderMap;
use muxwing_core::{
    credentials::Secret,
    domain::{DeploymentId, ProviderKind},
    protocol::videos::{VideoStatus, VideoTaskBinding},
    providers::{AdapterContext, DecodedResponse, OpenAiRequest, Operation, ProviderAdapter},
};
use muxwing_providers::seedance::{SeedanceAdapter, create_body};
use serde_json::{Value, json};

fn request(extra: Value) -> OpenAiRequest {
    let mut value = json!({"model":"video-model","prompt":"A cup on a table"});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}
#[test]
fn standard_fields_and_joint_references_map_to_native_content() {
    let value=create_body("ep-fixture",&request(json!({"muxwing":{"video":{"references":[{"type":"image","url":"https://media.example/image.png"},{"type":"video","url":"https://media.example/video.mp4"}]}}}))).unwrap();
    assert_eq!(value["model"], "ep-fixture");
    assert_eq!(value["duration"], 4);
    assert_eq!(value["resolution"], "720p");
    assert_eq!(value["ratio"], "9:16");
    assert_eq!(value["watermark"], false);
    assert_eq!(
        value["content"][1],
        json!({"type":"image_url","image_url":{"url":"https://media.example/image.png"},"role":"reference_image"})
    );
    assert_eq!(
        value["content"][2],
        json!({"type":"video_url","video_url":{"url":"https://media.example/video.mp4"},"role":"reference_video"})
    );
    assert!(value.get("muxwing").is_none());
    let first=create_body("ep-fixture",&request(json!({"input_reference":{"image_url":"https://media.example/first.png"},"seconds":"8","size":"1280x720"}))).unwrap();
    assert_eq!(first["content"][1]["role"], "first_frame");
    assert_eq!(first["ratio"], "16:9");
    assert_eq!(first["duration"], 8);
}
#[test]
fn invalid_inputs_are_rejected_before_billable_submission() {
    for extra in [
        json!({"seconds":"3"}),
        json!({"seconds":"16"}),
        json!({"size":"1024x1792"}),
        json!({"stream":true}),
        json!({"seconds":null}),
        json!({"input_reference":{"file_id":"file-123"}}),
        json!({"muxwing":{"video":null}}),
        json!({"muxwing":{"video":{"reference":[1]}}}),
        json!({"muxwing":{"video":{"references":[{"type":"video","url":"file:///private/file.mp4"}]}}}),
        json!({"input_reference":{"image_url":"https://media.example/first.png"},"muxwing":{"video":{"references":[{"type":"video","url":"https://media.example/video.mp4"}]}}}),
    ] {
        assert!(
            create_body("ep-fixture", &request(extra.clone())).is_err(),
            "{extra}"
        );
    }
}
fn bound() -> OpenAiRequest {
    let mut r: OpenAiRequest = serde_json::from_value(json!({"model":"video-model"})).unwrap();
    r.video_task = Some(VideoTaskBinding {
        native_id: "cgt-job-123".into(),
        deployment: DeploymentId("seedance".into()),
        provider: ProviderKind::Byteplus,
        target_binding: "binding".into(),
        seconds: "4".into(),
        size: "720x1280".into(),
        created_at: 1,
    });
    r
}
#[test]
fn task_operations_are_bound_and_query_usage_is_not_counted_again() {
    let r = bound();
    let adapter = SeedanceAdapter(Operation::VideoRetrieve);
    let base = "https://ark.example/api/v3".parse().unwrap();

    let credential = Secret::parse(
        "test",
        &muxwing_core::credentials::SecretRef::Env("test".into()),
    )
    .unwrap();
    let options = Default::default();
    let upstream = adapter
        .prepare(
            AdapterContext {
                base_url: &base,
                upstream_model: "ep-fixture",
                credential: &credential,
                account_options: &options,
            },
            &r,
        )
        .unwrap();
    assert_eq!(upstream.method, http::Method::GET);
    assert_eq!(
        upstream.path,
        "/api/v3/contents/generations/tasks/cgt-job-123"
    );
    assert!(upstream.body.as_bytes().unwrap().is_empty());
    for (native, status) in [
        ("queued", VideoStatus::Queued),
        ("running", VideoStatus::InProgress),
        ("succeeded", VideoStatus::Completed),
        ("failed", VideoStatus::Failed),
        ("cancelled", VideoStatus::Failed),
        ("expired", VideoStatus::Failed),
    ] {
        let mut decoder = adapter.response_decoder(&r, 1024);
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        decoder.mode(&headers).unwrap();
        let body = json!({"id":"cgt-job-123","status":native,"content":{"video_url":"https://media.example/result.mp4"},"duration":4,"usage":{"completion_tokens":123,"total_tokens":123}});
        let DecodedResponse::Video(task) = decoder
            .decode_buffered(Bytes::from(body.to_string()))
            .unwrap()
        else {
            panic!("video expected")
        };
        assert_eq!(task.video.status, status);
        assert_eq!(task.video.model, "video-model");
        assert_eq!(
            task.video.progress,
            if status == VideoStatus::Completed {
                100
            } else {
                0
            }
        );
        assert!(decoder.metadata().usage.total.is_none());
    }
    let mut decoder = adapter.response_decoder(&r, 1024);
    assert!(
        decoder
            .decode_buffered(Bytes::from_static(
                br#"{"id":"different-job","status":"running"}"#
            ))
            .is_err()
    );
    assert!(
        decoder
            .decode_buffered(Bytes::from_static(
                br#"{"id":"cgt-job-123","status":"succeeded"}"#
            ))
            .is_err()
    );
}
