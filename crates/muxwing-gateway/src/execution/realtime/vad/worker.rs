//! Blocking audio inference owns its stream until its result is delivered.
use bytes::Bytes;
use muxwing_core::providers::{
    AdapterError,
    realtime::vad::{ScoredPcm, VadAudioSession},
};
use std::sync::Arc;
use tokio::sync::Semaphore;

pub(super) struct VadWorker {
    stream: Option<Box<dyn VadAudioSession>>,
    permits: Arc<Semaphore>,
}

impl VadWorker {
    pub fn new(stream: Box<dyn VadAudioSession>, permits: Arc<Semaphore>) -> Self {
        Self {
            stream: Some(stream),
            permits,
        }
    }

    pub async fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError> {
        self.run(move |stream| stream.push(pcm)).await
    }

    pub(super) fn is_live(&self) -> bool {
        self.stream.is_some()
    }

    pub async fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError> {
        self.run(|stream| stream.finish()).await
    }

    pub async fn reset(&mut self) -> Result<(), AdapterError> {
        self.run(|stream| stream.reset()).await
    }

    async fn run<T, F>(&mut self, action: F) -> Result<T, AdapterError>
    where
        T: Send + 'static,
        F: FnOnce(&mut dyn VadAudioSession) -> Result<T, AdapterError> + Send + 'static,
    {
        if self.stream.is_none() {
            return Err(AdapterError::UpstreamUnavailable);
        }
        // Cancellation while waiting for capacity leaves the audio stream in place.
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        let mut stream = self
            .stream
            .take()
            .ok_or(AdapterError::UpstreamUnavailable)?;
        // Once a task owns audio state, cancellation cannot establish how much
        // audio it consumed. Keep this worker invalid unless its result is received.
        let (stream, result) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let result = action(stream.as_mut());
            (stream, result)
        })
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
        self.stream = Some(stream);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::Duration,
    };
    use tokio::{
        sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
        time::timeout,
    };

    const DEADLINE: Duration = Duration::from_secs(2);

    #[derive(Default)]
    struct Activity {
        active: AtomicUsize,
        maximum: AtomicUsize,
        dropped: AtomicUsize,
    }

    struct ActiveCall(Arc<Activity>);

    impl Drop for ActiveCall {
        fn drop(&mut self) {
            self.0.active.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct Gate {
        entered: UnboundedSender<usize>,
        release: mpsc::Receiver<()>,
    }

    struct FakeStream {
        id: usize,
        calls: u8,
        gate: Option<Gate>,
        activity: Arc<Activity>,
    }

    impl FakeStream {
        fn new(id: usize, activity: Arc<Activity>) -> Self {
            Self {
                id,
                calls: 0,
                gate: None,
                activity,
            }
        }
    }

    impl Drop for FakeStream {
        fn drop(&mut self) {
            self.activity.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl VadAudioSession for FakeStream {
        fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError> {
            let active = self.activity.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.activity.maximum.fetch_max(active, Ordering::SeqCst);
            let _active = ActiveCall(self.activity.clone());
            if let Some(gate) = self.gate.take() {
                gate.entered.send(self.id).unwrap();
                // Only a failing test reaches this timeout; no scheduler sleeps are needed.
                gate.release.recv_timeout(DEADLINE).unwrap();
            }
            self.calls += 1;
            match pcm.as_ref() {
                b"error" => Err(AdapterError::InvalidRequest),
                b"panic" => panic!("fake inference panic"),
                _ => Ok(vec![ScoredPcm {
                    pcm,
                    probability: f32::from(self.calls) / 10.0,
                }]),
            }
        }

        fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError> {
            Ok(vec![ScoredPcm {
                pcm: Bytes::from(vec![self.calls]),
                probability: 0.0,
            }])
        }

        fn reset(&mut self) -> Result<(), AdapterError> {
            self.calls = 0;
            Ok(())
        }
    }

    fn gated(
        id: usize,
        activity: Arc<Activity>,
        entered: UnboundedSender<usize>,
    ) -> (Box<dyn VadAudioSession>, mpsc::Sender<()>) {
        let (release, receive) = mpsc::channel();
        let mut stream = FakeStream::new(id, activity);
        stream.gate = Some(Gate {
            entered,
            release: receive,
        });
        (Box::new(stream), release)
    }

    async fn entered(receiver: &mut UnboundedReceiver<usize>) -> usize {
        timeout(DEADLINE, receiver.recv()).await.unwrap().unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocked_inference_does_not_stop_runtime_timers() {
        let (send, mut receive) = unbounded_channel();
        let (stream, release) = gated(1, Arc::default(), send);
        let mut worker = VadWorker::new(stream, Arc::new(Semaphore::new(1)));
        let mut operation = Box::pin(worker.push(Bytes::from_static(b"audio")));
        assert!(poll!(&mut operation).is_pending());
        assert_eq!(entered(&mut receive).await, 1);
        let mut ticker = tokio::time::interval(Duration::from_millis(1));
        ticker.tick().await;
        timeout(DEADLINE, ticker.tick()).await.unwrap();
        release.send(()).unwrap();
        assert!(timeout(DEADLINE, operation).await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn shared_permits_bound_running_inference_across_sessions() {
        let permits = Arc::new(Semaphore::new(2));
        let activity = Arc::new(Activity::default());
        let (send, mut receive) = unbounded_channel();
        let mut releases = Vec::new();
        let mut tasks = Vec::new();
        for id in 0..3 {
            let (stream, release) = gated(id, activity.clone(), send.clone());
            releases.push(release);
            let mut worker = VadWorker::new(stream, permits.clone());
            tasks.push(tokio::spawn(async move {
                worker.push(Bytes::from_static(b"audio")).await
            }));
        }
        let first = entered(&mut receive).await;
        let second = entered(&mut receive).await;
        assert_ne!(first, second);
        assert_eq!(activity.active.load(Ordering::SeqCst), 2);
        assert_eq!(permits.available_permits(), 0);
        assert!(receive.try_recv().is_err());
        releases[first].send(()).unwrap();
        let third = entered(&mut receive).await;
        assert_ne!(third, first);
        assert_ne!(third, second);
        releases[second].send(()).unwrap();
        releases[third].send(()).unwrap();
        for task in tasks {
            assert!(timeout(DEADLINE, task).await.unwrap().unwrap().is_ok());
        }
        assert_eq!(activity.maximum.load(Ordering::SeqCst), 2);
        assert_eq!(activity.active.load(Ordering::SeqCst), 0);
        assert_eq!(permits.available_permits(), 2);
    }

    #[tokio::test]
    async fn sessions_and_resets_keep_inference_state_isolated() {
        let permits = Arc::new(Semaphore::new(2));
        let activity = Arc::new(Activity::default());
        let mut first = VadWorker::new(
            Box::new(FakeStream::new(1, activity.clone())),
            permits.clone(),
        );
        let mut second = VadWorker::new(Box::new(FakeStream::new(2, activity)), permits);
        assert_eq!(first.push(Bytes::new()).await.unwrap()[0].probability, 0.1);
        assert_eq!(second.push(Bytes::new()).await.unwrap()[0].probability, 0.1);
        assert_eq!(first.push(Bytes::new()).await.unwrap()[0].probability, 0.2);
        first.reset().await.unwrap();
        assert_eq!(first.push(Bytes::new()).await.unwrap()[0].probability, 0.1);
        assert_eq!(second.push(Bytes::new()).await.unwrap()[0].probability, 0.2);
        assert_eq!(first.finish().await.unwrap()[0].pcm.as_ref(), &[1]);
        assert_eq!(second.finish().await.unwrap()[0].pcm.as_ref(), &[2]);
    }

    #[tokio::test]
    async fn adapter_errors_return_the_same_stream_to_the_worker() {
        let mut worker = VadWorker::new(
            Box::new(FakeStream::new(1, Arc::default())),
            Arc::new(Semaphore::new(1)),
        );
        assert!(matches!(
            worker.push(Bytes::from_static(b"error")).await,
            Err(AdapterError::InvalidRequest)
        ));
        assert_eq!(
            worker.push(Bytes::from_static(b"audio")).await.unwrap()[0].probability,
            0.2
        );
        assert_eq!(worker.finish().await.unwrap()[0].pcm.as_ref(), &[2]);
    }

    #[tokio::test]
    async fn cancelling_a_permit_wait_does_not_consume_stream_state() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.clone().acquire_owned().await.unwrap();
        let mut worker = VadWorker::new(Box::new(FakeStream::new(1, Arc::default())), permits);
        let mut operation = Box::pin(worker.push(Bytes::from_static(b"cancelled")));
        assert!(poll!(&mut operation).is_pending());
        drop(operation);
        drop(held);
        assert_eq!(
            worker.push(Bytes::from_static(b"audio")).await.unwrap()[0].probability,
            0.1
        );
    }

    #[tokio::test]
    async fn cancelled_running_inference_invalidates_worker_until_the_task_releases_its_permit() {
        let permits = Arc::new(Semaphore::new(1));
        let activity = Arc::new(Activity::default());
        let (send, mut receive) = unbounded_channel();
        let (stream, release) = gated(1, activity.clone(), send);
        let mut worker = VadWorker::new(stream, permits.clone());
        let mut operation = Box::pin(worker.push(Bytes::from_static(b"cancelled")));
        assert!(poll!(&mut operation).is_pending());
        assert_eq!(entered(&mut receive).await, 1);
        drop(operation);
        assert!(matches!(
            worker.push(Bytes::new()).await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert!(matches!(
            worker.finish().await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert!(matches!(
            worker.reset().await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert_eq!(permits.available_permits(), 0);
        assert_eq!(activity.dropped.load(Ordering::SeqCst), 0);
        release.send(()).unwrap();
        let held = timeout(DEADLINE, permits.acquire()).await.unwrap().unwrap();
        assert_eq!(activity.active.load(Ordering::SeqCst), 0);
        drop(held);
        assert_eq!(permits.available_permits(), 1);
        // The cancelled task can never re-install audio state, even once it finishes.
        assert!(matches!(
            worker.push(Bytes::new()).await,
            Err(AdapterError::UpstreamUnavailable)
        ));
    }

    #[tokio::test]
    async fn inference_panics_invalidate_worker_and_release_capacity() {
        let permits = Arc::new(Semaphore::new(1));
        let activity = Arc::new(Activity::default());
        let mut worker = VadWorker::new(
            Box::new(FakeStream::new(1, activity.clone())),
            permits.clone(),
        );
        assert!(matches!(
            worker.push(Bytes::from_static(b"panic")).await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert_eq!(permits.available_permits(), 1);
        assert_eq!(activity.dropped.load(Ordering::SeqCst), 1);
        assert!(matches!(
            worker.push(Bytes::new()).await,
            Err(AdapterError::UpstreamUnavailable)
        ));
    }
}
