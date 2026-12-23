use super::*;
use muxwing_config::{Config, ConfigCompiler, Snapshot};
use muxwing_core::credentials::SecretRef;
use serde_json::json;

fn snapshot() -> Snapshot {
    let mut cfg: Config =
        serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
    cfg.callers[0].token = SecretRef::Inline("test".into());
    for account in cfg.accounts.values_mut() {
        account.credential = SecretRef::Inline("test".into());
    }
    for deployment in cfg.deployments.values_mut() {
        deployment.labels = [("family".into(), "one".into())].into();
    }
    cfg.routing = serde_json::from_value(json!({"labels":{"kind":{"values":["a"]}}})).unwrap();
    cfg.models.get_mut("agent-default").unwrap().routing=Some(serde_json::from_value(json!({"unmatched":"reject","rules":[{"id":"one","when":{"kind":{"eq":"a"}},"select":{"family":{"eq":"one"}}}]})).unwrap());
    Snapshot::compile(cfg, &ConfigCompiler::default()).unwrap()
}

#[tokio::test]
async fn image_audio_and_video_decoding_preserve_route_validation_and_media_options() {
    let snapshot = snapshot();
    for (options, valid) in [
        (
            r#"{"routing":{"labels":{"kind":"a"}},"video":{"watermark":false},"media":{"upload_to_storage":true}}"#,
            true,
        ),
        (r#"{"routing":{"labels":{"kind":"a","kind":"a"}}}"#, false),
        (
            r#"{"routing":{"labels":{"kind":"a"},"labels":{"kind":"a"}}}"#,
            false,
        ),
        (r#"{"routing":null}"#, false),
        (r#"{"routing":{"labels":{"kind":"unknown"}}}"#, false),
    ] {
        let parts = [
            ("model", None, b"agent-default".as_slice()),
            ("muxwing", None, options.as_bytes()),
        ];
        let mut image_parts = parts.to_vec();
        image_parts.push(("image", Some("a.png"), b"image"));
        let mut audio_parts = parts.to_vec();
        audio_parts.push(("file", Some("a.wav"), b"audio"));
        let image = decode(form(&image_parts), "fixture", 8192).await.unwrap();
        let audio = muxwing_gateway::request::multipart::transcription::decode(
            form(&audio_parts),
            "fixture",
            8192,
        )
        .await
        .unwrap();
        let video = muxwing_gateway::request::videos::decode_json(
            format!(r#"{{"model":"agent-default","prompt":"clip","muxwing":{options}}}"#)
                .as_bytes(),
        )
        .unwrap();
        for mut request in [image, audio, video] {
            assert_eq!(
                snapshot.apply_route(&mut request).is_ok(),
                valid,
                "{options}"
            );
            if valid {
                assert_eq!(
                    request.route_plan.as_ref().unwrap().rule_id.as_deref(),
                    Some("one")
                );
                assert!(request.muxwing.video.is_some());
                assert!(request.muxwing.media.is_some());
                assert!(
                    serde_json::to_value(&request)
                        .unwrap()
                        .get("muxwing")
                        .is_none()
                );
            }
        }
    }
}
