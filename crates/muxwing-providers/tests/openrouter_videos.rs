use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::{DeploymentId, ProviderKind},
    protocol::videos::*,
    providers::{AdapterContext, DecodedResponse, OpenAiRequest, Operation, ProviderAdapter},
};
use muxwing_providers::openrouter::videos::{OpenRouterVideoAdapter, create_body};
use serde_json::{Value, json};
fn request(extra: Value) -> OpenAiRequest {
    let mut r = json!({"model":"video-model","prompt":"A blue cup"});
    r.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(r).unwrap()
}
#[test]
fn unified_text_and_first_frame_requests_match_openrouter_video_api() {
    let r = request(
        json!({"input_reference":{"image_url":"https://media.example/cup.png"},"seconds":"4","size":"1280x720"}),
    );
    let v = create_body("x-ai/grok-imagine-video-1.5-lite", &r).unwrap();
    assert_eq!(v["duration"], 4);
    assert_eq!(v["resolution"], "720p");
    assert_eq!(v["aspect_ratio"], "16:9");
    assert_eq!(v["generate_audio"], true);
    assert_eq!(v["frame_images"][0]["frame_type"], "first_frame");
    assert!(v.get("seconds").is_none());
    assert!(v.get("muxwing").is_none());
    let r = request(
        json!({"muxwing":{"video":{"references":[{"type":"image","role":"first_frame","url":"https://media.example/cup.png"}]}}}),
    );
    assert!(create_body("x-ai/grok-imagine-video-1.5-lite", &r).is_ok());
    for extra in [
        json!({"seconds":"16"}),
        json!({"muxwing":{"video":{"references":[{"type":"video","url":"https://media.example/ref.mp4"}]}}}),
        json!({"muxwing":{"video":{"references":[{"type":"image","url":"https://media.example/ref.png"}]}}}),
        json!({"muxwing":{"video":{"watermark":true}}}),
    ] {
        assert!(create_body("x-ai/grok-imagine-video-1.5-lite", &request(extra)).is_err());
    }
}
#[test]
fn audio_generation_preference_is_forwarded_to_openrouter() {
    for generate_audio in [false, true] {
        let r = request(json!({"muxwing":{"video":{"generate_audio":generate_audio}}}));
        let v = create_body("x-ai/grok-imagine-video-1.5-lite", &r).unwrap();
        assert_eq!(v["generate_audio"], generate_audio);
        assert!(v.get("muxwing").is_none());
    }
}

#[test]
fn grok_1_5_preserves_character_then_pose_as_ordinary_references() {
    let r = request(json!({
        "seconds":"4", "size":"1280x720",
        "muxwing":{"video":{"generate_audio":false,"references":[
            {"type":"image","url":"https://media.example/character.png"},
            {"type":"image","url":"https://media.example/pose.png","role":"reference"}
        ]}}
    }));
    let body = create_body("x-ai/grok-imagine-video-1.5", &r).unwrap();
    assert_eq!(body["resolution"], "720p");
    assert_eq!(body["aspect_ratio"], "16:9");
    assert_eq!(
        body["input_references"],
        json!([
            {"type":"image_url","image_url":{"url":"https://media.example/character.png"}},
            {"type":"image_url","image_url":{"url":"https://media.example/pose.png"}}
        ])
    );
    assert!(body.get("frame_images").is_none());
    assert!(create_body("x-ai/grok-imagine-video-1.5-lite", &r).is_err());
}

#[test]
fn grok_1_5_rejects_reference_combinations_openrouter_cannot_honor() {
    let config =
        json!({"video":{"references":[{"type":"image","url":"https://media.example/pose.png"}]}});
    for extra in [
        json!({"muxwing":config,"input_reference":{"image_url":"https://media.example/first.png"}}),
        json!({"muxwing":config,"size":"1920x1080"}),
        json!({"muxwing":{"video":{"references":[{"type":"video","url":"https://media.example/motion.mp4"}]}}}),
        json!({"muxwing":{"video":{"references":[{"type":"image","role":"last_frame","url":"https://media.example/last.png"}]}}}),
    ] {
        assert!(create_body("x-ai/grok-imagine-video-1.5", &request(extra)).is_err());
    }
}

#[test]
fn native_job_metadata_never_leaks_provider_download_urls_or_recounts_usage() {
    let mut r = request(json!({}));
    r.fields.clear();
    r.video_task = Some(VideoTaskBinding {
        native_id: "gen-vid-job-1".into(),
        deployment: DeploymentId("grok".into()),
        provider: ProviderKind::OpenRouter,
        target_binding: "bound".into(),
        seconds: "4".into(),
        size: "720x1280".into(),
        created_at: 100,
    });
    let a = OpenRouterVideoAdapter(Operation::VideoRetrieve);
    let url = "https://openrouter.example/api/v1".parse().unwrap();
    let secret = Secret::parse("test", &SecretRef::Env("test".into())).unwrap();
    let p = a
        .prepare(
            AdapterContext {
                base_url: &url,
                credential: &secret,
                upstream_model: "x-ai/grok-imagine-video-1.5-lite",
                account_options: &Default::default(),
            },
            &r,
        )
        .unwrap();
    assert_eq!(p.path, "/api/v1/videos/gen-vid-job-1");
    assert_eq!(p.method, http::Method::GET);
    assert_eq!(
        a.request_affinity(&r).unwrap().unwrap().provider,
        ProviderKind::OpenRouter
    );
    use muxwing_core::providers::AdapterResolver;
    let mut registry = muxwing_providers::registry::ProviderRegistry::new(std::sync::Arc::new(
        muxwing_config::credentials::LocalCredentials,
    ));
    muxwing_providers::registry::register_builtin(&mut registry).unwrap();
    assert_eq!(
        registry
            .request_affinity(Operation::VideoRetrieve, &r)
            .unwrap()
            .unwrap()
            .provider,
        ProviderKind::OpenRouter
    );
    r.video_task.as_mut().unwrap().provider = ProviderKind::Byteplus;
    assert_eq!(
        registry
            .request_affinity(Operation::VideoRetrieve, &r)
            .unwrap()
            .unwrap()
            .provider,
        ProviderKind::Byteplus
    );
    r.video_task.as_mut().unwrap().provider = ProviderKind::OpenRouter;
    for (native, status) in [
        ("pending", VideoStatus::Queued),
        ("in_progress", VideoStatus::InProgress),
        ("completed", VideoStatus::Completed),
        ("failed", VideoStatus::Failed),
    ] {
        let mut d = a.response_decoder(&r, 1024);
        let body = json!({"id":"gen-vid-job-1","status":native,"unsigned_urls":["https://provider.example/unsigned"],"usage":{"cost":0.12},"expires_at":200});
        let DecodedResponse::Video(task) =
            d.decode_buffered(Bytes::from(body.to_string())).unwrap()
        else {
            panic!("video")
        };
        assert_eq!(task.video.status, status);
        assert!(task.download_url.is_none());
        assert_eq!(
            task.download_path.is_some(),
            status == VideoStatus::Completed
        );
        assert!(
            !serde_json::to_string(&task.video)
                .unwrap()
                .contains("provider.example")
        );
        assert!(d.metadata().usage.raw.is_none());
    }
    assert_eq!(
        a.video_deletion_policy(),
        VideoDeletionPolicy::LocalAfterCompletion
    );
    let mut d = a.response_decoder(&r, 1024);
    assert!(
        d.decode_buffered(Bytes::from_static(
            br#"{"id":"gen-vid-job-1","status":"completed","unsigned_urls":[]}"#
        ))
        .is_err()
    );
}
