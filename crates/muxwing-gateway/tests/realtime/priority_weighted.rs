use super::*;
use muxwing_config::Strategy;
use muxwing_core::domain::{AccountId, DeploymentId, ProviderId};

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn rejected_handshake_advances_after_tier_budget_without_trying_every_primary() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup_url = format!("http://{}/v1", backup.local_addr().unwrap());
    let (gateway, usage, _) = gateway(primary.local_addr().unwrap(), |config| {
        let account = config.accounts.values().next().unwrap().clone();
        let deployment = config.deployments.values().next().unwrap().clone();
        config
            .accounts
            .insert(AccountId("second-primary".into()), account.clone());
        let mut peer = deployment.clone();
        peer.account = AccountId("second-primary".into());
        config
            .deployments
            .insert(DeploymentId("second-primary".into()), peer);
        let mut provider = config.providers.values().next().unwrap().clone();
        provider.base_url = backup_url.parse().unwrap();
        config
            .providers
            .insert(ProviderId("backup-provider".into()), provider);
        let mut backup_account = account;
        backup_account.provider = ProviderId("backup-provider".into());
        config
            .accounts
            .insert(AccountId("backup-account".into()), backup_account);
        let mut backup_deployment = deployment;
        backup_deployment.account = AccountId("backup-account".into());
        backup_deployment.priority = 10;
        config
            .deployments
            .insert(DeploymentId("backup".into()), backup_deployment);
        let group = config.models.get_mut("agent-default").unwrap();
        group.deployments.extend([
            DeploymentId("second-primary".into()),
            DeploymentId("backup".into()),
        ]);
        group.strategy = Strategy::PriorityWeighted;
        group.retry.priority_max_attempts = [(0, 1), (10, 1)].into();
    });
    let rejected = async {
        let (tcp, _) = primary.accept().await.unwrap();
        let result = tokio_tungstenite::accept_hdr_async(
            tcp,
            |_: &tungstenite::handshake::server::Request,
             _: tungstenite::handshake::server::Response| {
                Err(http::Response::builder()
                    .status(429)
                    .header("retry-after", "0")
                    .body(Some("fixture rejected".into()))
                    .unwrap())
            },
        )
        .await;
        assert!(result.is_err());
    };
    let accepted = async {
        let mut ws = accept_native(backup).await;
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway_address = listener.local_addr().unwrap();
    let calls = async {
        let mut ws = client_address(gateway_address).await;
        assert_eq!(next(&mut ws).await["type"], "session.created");
        send(&mut ws, update()).await;
        assert_eq!(next(&mut ws).await["type"], "session.updated");
        ws.close(None).await.unwrap();
    };
    timeout(Duration::from_secs(4), async {
        tokio::join!(rejected, accepted, serve(gateway, listener), calls)
    })
    .await
    .unwrap();
    let events = usage.events.lock().unwrap();
    let terminal: Vec<_> = events
        .iter()
        .filter(|event| event.status.is_terminal())
        .collect();
    assert_eq!(terminal.len(), 2);
    assert_eq!(terminal[0].account, "mock-account");
    assert_eq!(terminal[1].account, "backup-account");
    assert_eq!(terminal[1].attempt_number, 2);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}
