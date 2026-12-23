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
async fn jobs_survive_replica_changes_and_isolate_callers_and_expired_workers() {
    let dir = tempfile::tempdir().unwrap();
    let make = || Store::local(dir.path().join("state.sqlite"), &Config::default()).unwrap();
    let a = Repository::new(make(), "a");
    let b = Repository::new(make(), "a");
    let other = Repository::new(make(), "b");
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
    let lease = a
        .lock(&original, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        lease.claim_input(&armed).await.unwrap().as_deref(),
        Some("backup input")
    );
    lease.release().await.unwrap();
    drop(a);
    drop(b);
    drop(other);
    let fresh = Repository::new(make(), "a");
    let lease = fresh
        .lock(&original, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert!(lease.claim_input(&armed).await.unwrap().is_none());
    assert!(lease.remove(&fresh, &original).await.unwrap());
    assert!(fresh.get(&original).await.unwrap().is_none());
}

#[tokio::test]
async fn local_capacity_is_shared_by_identity_and_released_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::local(dir.path().join("unused.sqlite"), &Config::default()).unwrap();
    let ttl = Duration::from_secs(10);
    let first = store.capacity_pool(b"gpu", 1, ttl).await.unwrap().unwrap();
    assert!(store.capacity_pool(b"gpu", 1, ttl).await.unwrap().is_none());
    assert!(store.capacity(b"gpu", 1, ttl).await.unwrap().is_some());
    drop(first);
    assert!(store.capacity_pool(b"gpu", 1, ttl).await.unwrap().is_some());
    assert!(dir.path().read_dir().unwrap().next().is_none());
}
