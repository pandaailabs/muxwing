#![cfg(feature = "redis")]
use muxwing_core::{
    domain::{AccountId, DeploymentId, ProviderKind},
    protocol::videos::{Video, VideoStatus, VideoTaskResponse},
};
use muxwing_state::{
    Config, Store, now_ms,
    videos::{Job, Repository},
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires an explicit isolated Redis via MUXWING_TEST_REDIS_URL"]
async fn jobs_survive_replica_changes_and_isolate_callers_and_expired_workers() {
    let url = std::env::var("MUXWING_TEST_REDIS_URL").unwrap();
    let config = Config {
        namespace: format!("video-test-{}", uuid::Uuid::new_v4()),
        timeout_ms: 500,
        ..Default::default()
    };
    let store = Store::new(&url, &config).unwrap();
    let a = Repository::new(store.clone(), "caller-a");
    let b = Repository::new(Store::new(&url, &config).unwrap(), "caller-a");
    let other = Repository::new(Store::new(&url, &config).unwrap(), "caller-b");
    let mut job = Job {
        fallback: None,
        task: VideoTaskResponse {
            native_failed: false,
            video: Video {
                url: None,
                id: "video_01234567890123456789012345678901".into(),
                object: "video".into(),
                created_at: 1,
                status: VideoStatus::Queued,
                model: "video-model".into(),
                progress: 0,
                seconds: "4".into(),
                size: "720x1280".into(),
                completed_at: None,
                expires_at: None,
                error: None,
                muxwing: None,
            },
            native_id: "cgt-native".into(),
            download_url: None,
            download_path: None,
        },
        deployment: DeploymentId("seedance".into()),
        account: AccountId("byteplus".into()),
        provider: ProviderKind::Byteplus,
        target_binding: "binding".into(),
        expires_ms: now_ms() + 60000,
        polled_ms: 0,
        media_options: Default::default(),
        business: Some("image_center".into()),
    };
    a.ready().await.unwrap();
    a.insert(&job).await.unwrap();
    assert_eq!(
        b.get(job.id()).await.unwrap().unwrap().business.as_deref(),
        Some("image_center")
    );
    assert!(a.insert(&job).await.is_err());
    assert_eq!(
        b.get(job.id()).await.unwrap().unwrap().task.native_id,
        "cgt-native"
    );
    assert!(other.get(job.id()).await.unwrap().is_none());
    assert!(other.list(None, 20, false).await.unwrap().0.is_empty());
    let old = a
        .lock(job.id(), Duration::from_millis(100))
        .await
        .unwrap()
        .unwrap();
    assert!(
        b.lock(job.id(), Duration::from_secs(1))
            .await
            .unwrap()
            .is_none()
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let current = b
        .lock(job.id(), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert!(!old.publish(&job).await.unwrap());
    job.task.video.status = VideoStatus::InProgress;
    assert!(current.publish(&job).await.unwrap());
    assert_eq!(
        a.get(job.id()).await.unwrap().unwrap().task.video.status,
        VideoStatus::InProgress
    );
    let original = job.id().to_owned();
    job.task.video.id = "video_11234567890123456789012345678901".into();
    a.insert(&job).await.unwrap();
    let (page, more) = b.list(None, 1, false).await.unwrap();
    assert!(more);
    assert_eq!(page.len(), 1);
    let (next, more) = b.list(Some(page[0].id()), 1, false).await.unwrap();
    assert!(!more);
    assert_eq!(next.len(), 1);
    assert_ne!(next[0].id(), page[0].id());
    a.remove(&original).await.unwrap();
    assert!(b.get(&original).await.unwrap().is_none());
    // Deleting an armed job must also remove its saved input and exact listing member.
    let mut armed = job.clone();
    armed.task.video.id = original.clone();
    a.insert_with_input(&armed, Some("backup input"))
        .await
        .unwrap();
    let prefix = store.key("videos", b"caller-a");
    let input_key = format!("{prefix}:{original}:input");
    assert_eq!(
        store.get(&input_key).await.unwrap().as_deref(),
        Some("backup input")
    );
    a.remove(&original).await.unwrap();
    assert!(store.get(&input_key).await.unwrap().is_none());
    assert!(b.get(&original).await.unwrap().is_none());
    let mut conn = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let members: Vec<String> = redis::cmd("ZRANGE")
        .arg(format!("{prefix}:index"))
        .arg(0)
        .arg(-1)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(members, [job.id()]);
    job.expires_ms = now_ms() + 50;
    let lease = a
        .lock(job.id(), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    lease.publish(&job).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(b.get(job.id()).await.unwrap().is_none());
    assert!(b.list(None, 20, false).await.unwrap().0.is_empty());
}
