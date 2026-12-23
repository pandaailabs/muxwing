use async_trait::async_trait;
use muxwing_core::{
    control::ControlStatus,
    runtime::{Registration, RuntimeProbe, RuntimeRole},
};
#[cfg(unix)]
use pingora::server::ListenFds;
use pingora::{
    server::{RuntimeOpts, ShutdownWatch},
    services::{ServiceReadyNotifier, ServiceWithDependents},
};
use std::{sync::Arc, time::Duration};
use tokio::runtime::Handle;

struct TokioProbe {
    id: String,
    handle: Handle,
}
impl RuntimeProbe for TokioProbe {
    fn runtime_id(&self) -> &str {
        &self.id
    }
    fn num_alive_tasks(&self) -> usize {
        self.handle.metrics().num_alive_tasks()
    }
}

pub(crate) fn register(control: &ControlStatus, role: RuntimeRole, handle: Handle) {
    let probe = Arc::new(TokioProbe {
        id: handle.id().to_string(),
        handle,
    });
    match control.runtimes.register(role, probe) {
        Registration::Registered | Registration::AlreadyRegistered => {}
        Registration::RoleConflict | Registration::InvalidRuntimeId => {
            tracing::warn!(?role, "application runtime coverage incomplete");
        }
    }
}

/// Captures the service's actual runtime and forwards Pingora's full contract.
/// Implementing Service instead would use its blanket readiness notification.
pub(crate) struct ObservedService<S> {
    inner: S,
    role: RuntimeRole,
    control: Arc<ControlStatus>,
}
impl<S> ObservedService<S> {
    pub(crate) fn new(inner: S, role: RuntimeRole, control: Arc<ControlStatus>) -> Self {
        Self {
            inner,
            role,
            control,
        }
    }
}
#[async_trait]
impl<S: ServiceWithDependents> ServiceWithDependents for ObservedService<S> {
    async fn start_service(
        &mut self,
        #[cfg(unix)] fds: Option<ListenFds>,
        shutdown: ShutdownWatch,
        listeners_per_fd: usize,
        ready_notifier: ServiceReadyNotifier,
    ) {
        register(&self.control, self.role, Handle::current());
        self.inner
            .start_service(
                #[cfg(unix)]
                fds,
                shutdown,
                listeners_per_fd,
                ready_notifier,
            )
            .await;
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn threads(&self) -> Option<usize> {
        self.inner.threads()
    }
    fn runtime_opts_override(&self, global: &RuntimeOpts) -> Option<RuntimeOpts> {
        self.inner.runtime_opts_override(global)
    }
    fn on_startup_delay(&self, time_waited: Duration) {
        self.inner.on_startup_delay(time_waited);
    }
    fn listen_addresses(&self) -> Option<Vec<String>> {
        self.inner.listen_addresses()
    }
}
