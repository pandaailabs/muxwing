//! Accepted operations may still read their input after the downstream disconnects.
use super::{http::Auxiliary, storage::StagedObject};
use muxwing_core::providers::AdapterError;
use reqwest::Method;
use std::{
    sync::OnceLock,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use url::Url;

const CLEANUP_QUEUE_CAPACITY: usize = 128;

/// The best-effort cleanup queue is bounded independently of inference traffic.
/// The staging bucket lifecycle remains responsible for crashes, unknown
/// submissions and queue overflow; objects must use a dedicated lifecycle prefix.
#[derive(Default)]
pub(super) struct CleanupQueue(OnceLock<mpsc::Sender<Cleanup>>);

impl CleanupQueue {
    pub fn sender(&self) -> mpsc::Sender<Cleanup> {
        self.0
            .get_or_init(|| {
                let (sender, mut receiver) = mpsc::channel::<Cleanup>(CLEANUP_QUEUE_CAPACITY);
                tokio::spawn(async move {
                    while let Some(mut job) = receiver.recv().await {
                        job.http.deadline = Instant::now() + job.timeout;
                        if !matches!(
                            tokio::time::timeout(job.timeout, job.run()).await,
                            Ok(Ok(()))
                        ) {
                            tracing::warn!("Google staging cleanup deferred to bucket lifecycle");
                        }
                    }
                });
                sender
            })
            .clone()
    }
}

pub(super) struct Lease {
    pub object: StagedObject,
    pub operation: Option<OperationRef>,
    pub terminal: bool,
    pub http: Auxiliary,
    pub timeout: Duration,
    pub poll_interval: Duration,
    pub cleanup: mpsc::Sender<Cleanup>,
}

#[derive(Clone)]
pub(super) struct OperationRef {
    pub name: String,
    pub url: Url,
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.terminal && self.operation.is_none() {
            // There may have been a successful submission whose HTTP response
            // never arrived. Deleting this input could corrupt an active task.
            tracing::warn!(
                "Google staging object has unconfirmed submission; retained for lifecycle cleanup"
            );
            return;
        }
        let job = Cleanup {
            http: self.http.clone(),
            delete_url: self.object.delete_url.clone(),
            operation: (!self.terminal).then(|| self.operation.clone()).flatten(),
            poll_interval: self.poll_interval,
            timeout: self.timeout,
        };
        if self.cleanup.try_send(job).is_err() {
            tracing::warn!(
                "Google staging cleanup queue unavailable; retained for lifecycle cleanup"
            );
        }
    }
}

pub(super) struct Cleanup {
    http: Auxiliary,
    delete_url: Url,
    operation: Option<OperationRef>,
    poll_interval: Duration,
    timeout: Duration,
}

impl Cleanup {
    async fn run(&self) -> Result<(), AdapterError> {
        if let Some(operation) = &self.operation {
            let mut cancel = operation.url.clone();
            cancel.set_path(&format!("{}:cancel", cancel.path()));
            // Cancellation is best effort, including UNIMPLEMENTED. Its HTTP
            // success does not prove that the task stopped reading the object.
            let _ = self.http.request(Method::POST, cancel, None).await;
            loop {
                let state = self
                    .http
                    .get_json::<google_cloud_longrunning::model::Operation>(
                        operation.url.clone(),
                        self.poll_interval,
                        None,
                    )
                    .await?;
                if state.name != operation.name {
                    return Err(AdapterError::InvalidResponse);
                }
                if state.done {
                    break;
                }
                tokio::time::sleep(self.poll_interval).await;
            }
        }
        let reply = self
            .http
            .request(Method::DELETE, self.delete_url.clone(), None)
            .await?;
        if reply.status.is_success() || reply.status == reqwest::StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(AdapterError::UpstreamUnavailable)
        }
    }
}
