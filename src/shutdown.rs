use muxwing_core::control::ControlStatus;
use pingora::server::{ShutdownSignal, ShutdownSignalWatch, UnixShutdownSignalWatch};
use std::{sync::Arc, time::Duration};

pub struct Shutdown {
    pub control: Arc<ControlStatus>,
    pub timeout: Duration,
}
#[async_trait::async_trait]
impl ShutdownSignalWatch for Shutdown {
    async fn recv(&self) -> ShutdownSignal {
        let signal = UnixShutdownSignalWatch.recv().await;
        if matches!(signal, ShutdownSignal::GracefulTerminate) {
            self.control.begin_draining();
            if tokio::time::timeout(self.timeout, async {
                while self.control.active_requests() != 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .is_err()
            {
                tracing::warn!(
                    active = self.control.active_requests(),
                    "request drain timed out"
                );
            }
        }
        signal
    }
}
