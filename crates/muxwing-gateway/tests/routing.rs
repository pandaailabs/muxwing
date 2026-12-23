use muxwing_config::Strategy;
use muxwing_core::{
    domain::{AccountId, DeploymentId},
    routing::{Candidate, RoutingPolicy},
};
use muxwing_gateway::routing::{Concurrency, ConfiguredRouting};
use std::sync::{Arc, Barrier};

fn candidates() -> Vec<Candidate> {
    vec![
        Candidate {
            deployment: DeploymentId("a".into()),
            account: AccountId("account-a".into()),
            weight: 1,
            priority: 1,
            active: 2,
            limit: 10,
        },
        Candidate {
            deployment: DeploymentId("b".into()),
            account: AccountId("account-b".into()),
            weight: 3,
            priority: 0,
            active: 10,
            limit: 100,
        },
    ]
}

#[test]
fn weighted_rotation_and_capacity_normalization() {
    let mut counts = [0, 0];
    for ticket in 0..400 {
        let mut options = candidates();
        ConfiguredRouting(Strategy::Weighted).order(&mut options, ticket);
        counts[usize::from(options[0].deployment.0 == "b")] += 1;
    }
    assert_eq!(counts, [100, 300]);
    let mut options = candidates();
    ConfiguredRouting(Strategy::LeastInflight).order(&mut options, 0);
    assert_eq!(options[0].deployment.0, "b");
    ConfiguredRouting(Strategy::Priority).order(&mut options, 0);
    assert_eq!(options[0].deployment.0, "b");
}

#[test]
fn priority_weighted_keeps_backup_out_of_normal_traffic_and_deduplicates_accounts() {
    let mut counts = [0, 0];
    for ticket in 0..1000 {
        let mut options = vec![
            Candidate {
                deployment: DeploymentId("backup".into()),
                account: AccountId("backup-account".into()),
                weight: 1000,
                priority: 10,
                active: 0,
                limit: 100,
            },
            Candidate {
                deployment: DeploymentId("a".into()),
                account: AccountId("account-a".into()),
                weight: 7,
                priority: 0,
                active: 0,
                limit: 100,
            },
            Candidate {
                deployment: DeploymentId("a-other-model".into()),
                account: AccountId("account-a".into()),
                weight: 7,
                priority: 0,
                active: 0,
                limit: 100,
            },
            Candidate {
                deployment: DeploymentId("b".into()),
                account: AccountId("account-b".into()),
                weight: 3,
                priority: 0,
                active: 0,
                limit: 100,
            },
        ];
        ConfiguredRouting(Strategy::PriorityWeighted).order(&mut options, ticket);
        assert_eq!(options[0].priority, 0);
        assert_eq!(options[3].deployment.0, "backup");
        counts[usize::from(options[0].account.0 == "account-b")] += 1;
    }
    assert_eq!(counts, [700, 300]);
}

#[test]
fn concurrent_admission_never_exceeds_capacity_and_drop_releases_it() {
    let counter = Arc::new(Concurrency::default());
    let enter = Arc::new(Barrier::new(32));
    let admitted = Arc::new(Barrier::new(32));
    let mut handles = Vec::new();
    for _ in 0..32 {
        let counter = counter.clone();
        let enter = enter.clone();
        let admitted = admitted.clone();
        handles.push(std::thread::spawn(move || {
            enter.wait();
            let permit = counter.try_acquire(5);
            admitted.wait();
            assert!(counter.active() <= 5);
            permit.is_some()
        }));
    }
    let accepted = handles
        .into_iter()
        .map(|h| usize::from(h.join().unwrap()))
        .sum::<usize>();
    assert_eq!(accepted, 5);
    assert_eq!(counter.active(), 0);
    assert!(counter.try_acquire(1).is_some());
}
