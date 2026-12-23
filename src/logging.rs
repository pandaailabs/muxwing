//! One bounded tracing-appender worker, retained until graceful process shutdown.
use anyhow::Result;
use muxwing_config::LoggingConfig;
use muxwing_core::logging::LoggingMetrics;
use std::{
    io::{self, Write},
    sync::{Arc, atomic::Ordering},
};
use tracing_appender::non_blocking::{NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::{EnvFilter, fmt::MakeWriter, prelude::*};

#[derive(Clone)]
struct Output {
    writer: NonBlocking,
    max_line_bytes: usize,
    metrics: Arc<LoggingMetrics>,
}
impl<'a> MakeWriter<'a> for Output {
    type Writer = Self;
    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}
impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // fmt writes a complete formatted record. Never cut a JSON line for a downstream parser.
        if bytes.len() > self.max_line_bytes {
            self.metrics.oversized.fetch_add(1, Ordering::Relaxed);
            return Ok(bytes.len());
        }
        self.writer.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

pub struct Logging {
    _guard: WorkerGuard,
    pub metrics: Arc<LoggingMetrics>,
}
impl Logging {
    pub fn init(policy: &LoggingConfig) -> Result<Self> {
        policy.validate()?;
        let filter = filter(policy)?;
        let (writer, guard) = NonBlockingBuilder::default()
            .buffered_lines_limit(policy.queue_capacity)
            .lossy(true)
            .thread_name("log-stdout")
            .finish(io::stdout());
        let counter = writer.error_counter();
        let metrics = Arc::new(LoggingMetrics::new(policy.queue_capacity, move || {
            counter.dropped_lines() as u64
        }));
        let output = Output {
            writer,
            max_line_bytes: policy.max_line_bytes,
            metrics: metrics.clone(),
        };
        tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .flatten_event(true)
                    .with_writer(output),
            )
            .try_init()?;
        tracing::info!(log_level = %policy.level, queue_capacity = policy.queue_capacity,
            max_line_bytes = policy.max_line_bytes,
            request_logging = policy.upstream_requests.enabled,
            request_sample_rate = policy.upstream_requests.sample_rate,
            request_max_body_bytes = policy.upstream_requests.max_body_bytes,
            "logging initialized; changes require restart");
        Ok(Self {
            _guard: guard,
            metrics,
        })
    }
}

pub fn filter(policy: &LoggingConfig) -> Result<EnvFilter> {
    // Native tracing directives support module-specific levels, like RUST_LOG.
    let filter = EnvFilter::try_new(&policy.level)?;
    let level = if policy.upstream_requests.enabled {
        "debug"
    } else {
        "off"
    };
    Ok(filter.add_directive(format!("muxwing_gateway::upstream_request={level}").parse()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Condvar, Mutex, mpsc},
        thread,
        time::Duration,
    };

    #[derive(Clone)]
    struct StalledWriter(Arc<(Mutex<bool>, Condvar)>);
    impl Write for StalledWriter {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            let (lock, wake) = &*self.0;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = wake.wait(released).unwrap();
            }
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn full_queue_drops_without_waiting_for_stdout_and_oversized_json_is_not_cut() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let (writer, guard) = NonBlockingBuilder::default()
            .buffered_lines_limit(2)
            .lossy(true)
            .finish(StalledWriter(gate.clone()));
        let counter = writer.error_counter();
        let metrics = Arc::new(LoggingMetrics::default());
        let output = Output {
            writer,
            max_line_bytes: 1024,
            metrics: metrics.clone(),
        };
        let (done, completion) = mpsc::channel();
        let producer = thread::spawn(move || {
            output.make_writer().write_all(&vec![b'x'; 1025]).unwrap();
            for _ in 0..1000 {
                output
                    .make_writer()
                    .write_all(b"{\"message\":\"test\"}\n")
                    .unwrap();
            }
            done.send(()).unwrap();
        });
        let completed = completion.recv_timeout(Duration::from_secs(2));
        // Release before assertions to ensure a failed test can still shut down.
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        producer.join().unwrap();
        drop(guard);
        assert!(completed.is_ok(), "producer waited for stdout");
        assert!(counter.dropped_lines() > 0);
        assert_eq!(metrics.oversized.load(Ordering::Relaxed), 1);
    }
}
