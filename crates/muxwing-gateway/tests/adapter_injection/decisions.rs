use super::*;
use muxwing_core::domain::Capability;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn fixture(url: &str) -> (Gateway, Arc<Usage>) {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_with_adapters(url, Arc::new(providers), |snapshot| {
        for provider in snapshot.config.providers.values_mut() {
            provider.kind = ProviderKind::OpenRouter;
        }
        for deployment in snapshot.config.deployments.values_mut() {
            deployment.capabilities.insert(Capability::Decisions);
        }
    })
}

#[tokio::test]
async fn decisions_route_uses_shared_auth_transport_and_usage_accounting() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = fixture(&format!("http://{}/api/v1", origin.local_addr().unwrap()));
    let upstream = async {
        let (socket, _) = origin.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        assert_eq!(session.req_header().uri.path(), "/api/alpha/decisions");
        assert_eq!(
            session.req_header().headers["authorization"],
            "Bearer test-key"
        );
        let mut body = Vec::new();
        while let Some(chunk) = session.read_request_body().await.unwrap() {
            body.extend_from_slice(&chunk);
        }
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["model"], "fixture-model");
        assert_eq!(body["questions"]["q000"]["type"], "noul");
        let body = json!({"model":"typesafe/jev-1.14","answers":{"q000":{"type":"noul","noul":0.97}},"usage":{"input_tokens":20,"output_tokens":5}}).to_string();
        let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
        header
            .insert_header("content-type", "application/json")
            .unwrap();
        header
            .insert_header("content-length", body.len().to_string())
            .unwrap();
        session
            .write_response_header(Box::new(header), false)
            .await
            .unwrap();
        session
            .write_response_body(Some(body.into()), true)
            .await
            .unwrap();
    };
    let client = request_body(
        gateway,
        "/v1/decisions",
        json!({"model":"agent-default","input":"Broken screen","questions":[{"type":"predicate","name":"damaged","instructions":"Is the item damaged?"}]}),
    );
    let (_, (status, _, body)) = tokio::join!(upstream, client);
    assert_eq!(status, 200, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        body["answers"][0],
        json!({"type":"predicate","name":"damaged","probability":0.97})
    );
    let records = usage.events.lock().unwrap();
    let completed: Vec<_> = records
        .iter()
        .filter(|record| record.status == muxwing_core::usage::AttemptStatus::Succeeded)
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].endpoint, "decisions");
    assert_eq!(completed[0].usage.input, Some(20));
}

#[tokio::test]
async fn invalid_decision_requests_and_hidden_models_never_call_upstream() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = fixture(&format!("http://{}/api/v1", origin.local_addr().unwrap()));
    for (body, expected) in [
        (
            json!({"model":"agent-default","input":"x","questions":[]}),
            400,
        ),
        (
            json!({"model":"agent-default","stream":true,"input":"x","questions":[{"type":"predicate","instructions":"valid?"}]}),
            400,
        ),
        (
            json!({"model":"hidden","input":"x","questions":[{"type":"predicate","instructions":"valid?"}]}),
            404,
        ),
    ] {
        let (status, _, response) = request_body_ref(&gateway, "/v1/decisions", body).await;
        assert_eq!(status, expected, "{response}");
    }
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
}
