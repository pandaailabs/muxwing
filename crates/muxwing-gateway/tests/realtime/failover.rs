use super::*;
use muxwing_config::{HttpFailureRule, HttpFallbackPolicy, Retry, Strategy};
use muxwing_core::{
    domain::{AccountId, DeploymentId, ProviderId},
    providers::HttpFailureKind,
};

async fn handshake_case(
    rejected_statuses: &[u16],
    configure: impl FnOnce(&mut Retry),
    expected_attempts: usize,
    succeeds: bool,
) {
    let mut listeners = Vec::new();
    for _ in 0..=rejected_statuses.len() {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addresses: Vec<_> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let (gateway, usage, _) = gateway(addresses[0], |config| {
        let provider = config.providers.values().next().unwrap().clone();
        let account = config.accounts.values().next().unwrap().clone();
        let deployment = config.deployments.values().next().unwrap().clone();
        let mut ids = Vec::new();
        for (i, address) in addresses.iter().enumerate() {
            let id = format!("candidate-{i}");
            let mut provider = provider.clone();
            provider.base_url = format!("http://{address}/v1").parse().unwrap();
            config.providers.insert(ProviderId(id.clone()), provider);
            let mut account = account.clone();
            account.provider = ProviderId(id.clone());
            config.accounts.insert(AccountId(id.clone()), account);
            let mut deployment = deployment.clone();
            deployment.account = AccountId(id.clone());
            deployment.priority = i as u32;
            config
                .deployments
                .insert(DeploymentId(id.clone()), deployment);
            ids.push(DeploymentId(id));
        }
        let group = config.models.get_mut("agent-default").unwrap();
        group.deployments = ids;
        group.strategy = Strategy::PriorityWeighted;
        group.retry.max_attempts = addresses.len() as u32;
        group.retry.priority_max_attempts = (0..addresses.len() as u32).map(|i| (i, 1)).collect();
        configure(&mut group.retry);
    });
    let mut servers = Vec::new();
    let mut unused = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        if i >= expected_attempts {
            unused.push(listener);
            continue;
        }
        let status = rejected_statuses.get(i).copied();
        servers.push(tokio::spawn(async move {
            if let Some(status) = status {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut byte = [0; 1];
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    tcp.read_exact(&mut byte).await.unwrap();
                    request.push(byte[0]);
                    assert!(request.len() < 8192);
                }
                let body = r#"{"error":{"code":"fixture_machine_code"}}"#;
                let response = format!(
                    "HTTP/1.1 {status} fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 60\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                tcp.write_all(response.as_bytes()).await.unwrap();
            } else {
                let mut ws = accept_native(listener).await;
                assert!(matches!(ws.next().await.unwrap().unwrap(), Message::Close(_)));
            }
        }));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    timeout(Duration::from_secs(4), async {
        tokio::join!(serve(gateway, listener), async {
            let mut ws = client_address(address).await;
            assert_eq!(next(&mut ws).await["type"], "session.created");
            send(&mut ws, update()).await;
            assert_eq!(
                next(&mut ws).await["type"],
                if succeeds { "session.updated" } else { "error" }
            );
            if succeeds {
                ws.close(None).await.unwrap();
            }
        });
        for server in servers {
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
    for listener in unused {
        assert!(
            timeout(Duration::from_millis(10), listener.accept())
                .await
                .is_err()
        );
    }
    let events = usage.events.lock().unwrap();
    let terminal: Vec<_> = events.iter().filter(|e| e.status.is_terminal()).collect();
    assert_eq!(terminal.len(), expected_attempts);
    assert_eq!(
        terminal.last().unwrap().status == AttemptStatus::Succeeded,
        succeeds
    );
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn automatic_handshake_failover_uses_shared_unknown_budget_and_no_target_delay() {
    for status in [401, 402, 403, 404, 429, 529, 200] {
        handshake_case(&[status], |_| {}, 2, true).await;
    }
    handshake_case(
        &[403],
        |r| r.http_failure.unknown_max_fallbacks = 0,
        1,
        false,
    )
    .await;
    handshake_case(&[403, 404], |_| {}, 2, false).await;
    handshake_case(
        &[403, 404],
        |r| r.http_failure.unknown_max_fallbacks = 2,
        3,
        true,
    )
    .await;
}

#[tokio::test]
async fn handshake_request_rejections_and_legacy_mode_do_not_blindly_retry() {
    handshake_case(
        &[400],
        |r| {
            r.status_codes.insert(400);
        },
        1,
        false,
    )
    .await;
    handshake_case(
        &[403],
        |r| r.http_failure.mode = HttpFallbackPolicy::StatusCodes,
        1,
        false,
    )
    .await;
    handshake_case(
        &[403],
        |r| {
            r.http_failure.rules.push(HttpFailureRule {
                status: Some(403),
                code: Some("fixture_machine_code".into()),
                kind: None,
                provider_status: None,
                classify_as: HttpFailureKind::Request,
            });
        },
        1,
        false,
    )
    .await;
    handshake_case(
        &[404],
        |r| {
            r.http_failure.unknown_max_fallbacks = 0;
            r.http_failure.rules.push(HttpFailureRule {
                status: Some(404),
                code: Some("fixture_machine_code".into()),
                kind: None,
                provider_status: None,
                classify_as: HttpFailureKind::Availability,
            });
        },
        2,
        true,
    )
    .await;
}
