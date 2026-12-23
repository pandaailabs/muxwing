use super::*;

fn policy() -> CircuitBreakerPolicy {
    CircuitBreakerPolicy {
        enabled: true,
        failure_threshold: 2,
        open_timeout_ms: 100,
        half_open_max_probes: 2,
    }
}

fn circuit() -> Arc<Circuit> {
    Arc::new(Circuit::new(Arc::default(), CircuitTarget::default()))
}

fn fail(permit: &mut CircuitPermit) {
    permit.finish(CircuitOutcome::Failure { retry_after: None });
}

#[tokio::test(start_paused = true)]
async fn consecutive_failure_opens_and_requires_all_half_open_probes_to_heal() {
    let state = circuit();
    fail(&mut state.acquire(policy()).unwrap());
    let mut success = state.acquire(policy()).unwrap();
    success.finish(CircuitOutcome::Success);
    fail(&mut state.acquire(policy()).unwrap());
    assert!(state.available(policy()));
    fail(&mut state.acquire(policy()).unwrap());
    assert!(!state.available(policy()));
    assert!(state.acquire(policy()).is_none());
    tokio::time::advance(Duration::from_millis(100)).await;
    let mut first = state.acquire(policy()).unwrap();
    let mut second = state.acquire(policy()).unwrap();
    assert!(state.acquire(policy()).is_none());
    first.finish(CircuitOutcome::Success);
    // A completed probe is not a new free slot in this bounded probe wave.
    assert!(state.acquire(policy()).is_none());
    second.finish(CircuitOutcome::Success);
    assert!(matches!(
        state.state.lock().unwrap().phase,
        Phase::Closed { failures: 0 }
    ));
}

#[tokio::test(start_paused = true)]
async fn late_success_and_failure_cannot_change_newer_open_or_probe_generation() {
    let state = circuit();
    let mut old_success = state.acquire(policy()).unwrap();
    let mut old_failure = state.acquire(policy()).unwrap();
    fail(&mut state.acquire(policy()).unwrap());
    fail(&mut state.acquire(policy()).unwrap());
    old_success.finish(CircuitOutcome::Success);
    assert!(!state.available(policy()));
    tokio::time::advance(Duration::from_millis(100)).await;
    let mut probe = state.acquire(policy()).unwrap();
    fail(&mut old_failure);
    assert!(matches!(
        state.state.lock().unwrap().phase,
        Phase::HalfOpen { active: 1, .. }
    ));
    fail(&mut probe);
    assert!(!state.available(policy()));
}

#[tokio::test(start_paused = true)]
async fn probe_cancellation_is_neutral_releases_capacity_and_cannot_heal() {
    let state = circuit();
    fail(&mut state.acquire(policy()).unwrap());
    fail(&mut state.acquire(policy()).unwrap());
    tokio::time::advance(Duration::from_millis(100)).await;
    let first = state.acquire(policy()).unwrap();
    let second = state.acquire(policy()).unwrap();
    assert!(state.acquire(policy()).is_none());
    drop(first);
    let replacement = state.acquire(policy()).unwrap();
    assert!(state.acquire(policy()).is_none());
    drop(second);
    drop(replacement);
    assert!(matches!(
        state.state.lock().unwrap().phase,
        Phase::HalfOpen {
            active: 0,
            succeeded: 0,
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn disabling_policy_bypasses_without_erasing_open_health() {
    let state = circuit();
    fail(&mut state.acquire(policy()).unwrap());
    fail(&mut state.acquire(policy()).unwrap());
    let disabled = CircuitBreakerPolicy {
        enabled: false,
        ..policy()
    };
    let mut bypass = state.acquire(disabled).unwrap();
    bypass.finish(CircuitOutcome::Success);
    assert!(state.acquire(policy()).is_none());
}

#[tokio::test(start_paused = true)]
async fn retry_after_can_extend_cooldown_without_early_probe() {
    let state = circuit();
    fail(&mut state.acquire(policy()).unwrap());
    state
        .acquire(policy())
        .unwrap()
        .finish(CircuitOutcome::Failure {
            retry_after: Some(Duration::from_millis(300)),
        });
    tokio::time::advance(Duration::from_millis(200)).await;
    assert!(state.acquire(policy()).is_none());
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(state.acquire(policy()).is_some());
}

#[tokio::test(start_paused = true)]
async fn native_handshake_settles_probe_once_and_later_failure_counts_without_replaying_it() {
    let state = circuit();
    fail(&mut state.acquire(policy()).unwrap());
    fail(&mut state.acquire(policy()).unwrap());
    tokio::time::advance(Duration::from_millis(100)).await;
    let mut first = state.acquire(policy()).unwrap();
    let mut second = state.acquire(policy()).unwrap();
    first.established();
    assert!(matches!(
        state.state.lock().unwrap().phase,
        Phase::HalfOpen {
            active: 1,
            succeeded: 1,
            ..
        }
    ));
    // Observing another event in the same session cannot count as another probe.
    first.established();
    assert!(state.acquire(policy()).is_none());
    second.established();
    assert!(matches!(
        state.state.lock().unwrap().phase,
        Phase::Closed { failures: 0 }
    ));
    // The first observation belongs to the older half-open generation.
    fail(&mut first);
    assert!(state.available(policy()));
    fail(&mut second);
    fail(&mut state.acquire(policy()).unwrap());
    assert!(!state.available(policy()));
}

#[tokio::test(start_paused = true)]
async fn native_probe_cancellation_after_confirmed_handshake_cannot_heal_a_later_open() {
    let state = circuit();
    let policy = CircuitBreakerPolicy {
        failure_threshold: 1,
        half_open_max_probes: 1,
        ..policy()
    };
    fail(&mut state.acquire(policy).unwrap());
    tokio::time::advance(Duration::from_millis(100)).await;
    let mut connected = state.acquire(policy).unwrap();
    connected.established();
    assert!(state.acquire(policy).is_some());
    fail(&mut state.acquire(policy).unwrap());
    drop(connected);
    assert!(state.acquire(policy).is_none());
}

#[test]
fn concurrent_expired_circuit_admits_only_configured_probe_count() {
    use std::sync::Barrier;
    let state = circuit();
    let policy = CircuitBreakerPolicy {
        failure_threshold: 1,
        ..policy()
    };
    fail(&mut state.acquire(policy).unwrap());
    state.state.lock().unwrap().phase = Phase::Open {
        until: Instant::now(),
    };
    let start = Arc::new(Barrier::new(32));
    let acquired = Arc::new(Barrier::new(32));
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let state = state.clone();
            let start = start.clone();
            let acquired = acquired.clone();
            std::thread::spawn(move || {
                start.wait();
                let permit = state.acquire(policy);
                acquired.wait();
                permit.is_some()
            })
        })
        .collect();
    assert_eq!(
        tasks
            .into_iter()
            .map(|task| usize::from(task.join().unwrap()))
            .sum::<usize>(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn only_transitions_are_logged_and_a_failed_probe_reopens_at_error() {
    use tracing::instrument::WithSubscriber;
    // Keep callsites enabled while sibling tests exercise the same circuit
    // transitions without a per-task subscriber.
    tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
    let logs = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .without_time()
        .with_writer(std::sync::Mutex::new(logs.reopen().unwrap()))
        .finish();
    async {
        let state = circuit();
        fail(&mut state.acquire(policy()).unwrap());
        fail(&mut state.acquire(policy()).unwrap());
        assert!(state.acquire(policy()).is_none());
        tokio::time::advance(Duration::from_millis(100)).await;
        fail(&mut state.acquire(policy()).unwrap());
        tokio::time::advance(Duration::from_millis(100)).await;
        let mut first = state.acquire(policy()).unwrap();
        let mut second = state.acquire(policy()).unwrap();
        first.finish(CircuitOutcome::Success);
        second.finish(CircuitOutcome::Success);
    }
    .with_subscriber(subscriber)
    .await;
    let lines = std::fs::read_to_string(logs.path()).unwrap();
    let transitions: Vec<_> = lines
        .lines()
        .map(|line| {
            let e: serde_json::Value = serde_json::from_str(line).unwrap();
            format!(
                "{} {}",
                e["level"].as_str().unwrap(),
                e["transition"].as_str().unwrap()
            )
        })
        .collect();
    assert_eq!(
        transitions,
        [
            "ERROR open",
            "INFO half_open",
            "ERROR open",
            "INFO half_open",
            "INFO closed"
        ]
    );
}
