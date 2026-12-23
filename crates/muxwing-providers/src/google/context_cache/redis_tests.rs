use super::*;
use muxwing_state::{Config, Store};

fn manager(store: Arc<Store>) -> Manager {
    Manager {
        entries: Cache::builder().max_capacity(10).build(),
        slots: Arc::new(tokio::sync::Semaphore::new(4)),
        client: reqwest::Client::new(),
        shared: Some(store),
    }
}
fn work(url: url::Url) -> Work {
    let credential = Secret::parse("test", &SecretRef::Inline("test".into())).unwrap();
    Work {
        key: [23; 32],
        allow_create: true,
        base: url,
        project: "project".into(),
        location: "global".into(),
        model: "model".into(),
        caller: "test".into(),
        credential: Arc::new(credential),
        prefix: json!({"systemInstruction":{"parts":[{"text":"same static prefix"}]}}),
        options: Options {
            model_aliases: vec!["chat".into()],
            ttl_seconds: 60,
            refresh_before_seconds: 10,
            min_prefix_chars: 1,
            min_prefix_tokens: 4096,
        },
        resource: None,
        state: Arc::new(Mutex::new(State::default())),
    }
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn independent_pods_share_creation_negative_results_and_failure_cooldown() {
    for mode in ["ready", "small", "failure"] {
        let redis_url = std::env::var("MUXWING_TEST_REDIS_URL").unwrap();
        let config = Config {
            namespace: format!("muxwing-cache-test-{}", uuid::Uuid::new_v4()),
            timeout_ms: 200,
            ..Config::default()
        };
        let a = Store::new(&redis_url, &config).unwrap();
        let b = Store::new(&redis_url, &config).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url =
            url::Url::parse(&format!("http://{}/v1", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, path, _) = receive(&listener).await;
            assert!(path.ends_with(":countTokens"));
            tokio::time::sleep(Duration::from_millis(50)).await;
            if mode == "failure" {
                respond(&mut socket,400,json!({"error":{"status":"INVALID_ARGUMENT","message":"test cache control rejection"}})).await;
            } else {
                respond(
                    &mut socket,
                    200,
                    json!({"totalTokens":if mode=="small" {3} else {5000}}),
                )
                .await;
                if mode == "ready" {
                    let (mut socket, path, body) = receive(&listener).await;
                    assert!(path.ends_with("cachedContents"));
                    assert!(body.get("contents").is_none());
                    let expires: time::OffsetDateTime =
                        (SystemTime::now() + Duration::from_secs(60)).into();
                    respond(&mut socket,200,json!({"name":"projects/1/locations/global/cachedContents/cache-1","expireTime":expires.format(&time::format_description::well_known::Rfc3339).unwrap()})).await;
                }
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err(),
                "another instance duplicated a Google cache request"
            );
        });
        let ma = manager(a.clone());
        let mb = manager(b.clone());
        let mut wa = work(url.clone());
        let mut wb = work(url.clone());
        let mut pa = control::Progress::default();
        let mut pb = control::Progress::default();
        let (ra, rb) = tokio::join!(
            shared::update(&mut wa, &ma, &mut pa, &a),
            shared::update(&mut wb, &mb, &mut pb, &b)
        );
        if mode == "failure" {
            assert!(ra.is_err() || rb.is_err());
        } else {
            assert!(ra.is_ok() && rb.is_ok());
        }
        // A fresh manager and connection emulate a restarted third Pod, with no L1 state.
        let c = Store::new(&redis_url, &config).unwrap();
        let mc = manager(c.clone());
        let mut wc = work(url);
        let result = shared::update(&mut wc, &mc, &mut control::Progress::default(), &c)
            .await
            .unwrap();
        match mode {
            "ready" => assert_eq!(
                result.resource.unwrap().name,
                "projects/1/locations/global/cachedContents/cache-1"
            ),
            "small" => assert!(result.too_small),
            "failure" => assert!(result.retry.unwrap() > Duration::from_secs(290)),
            _ => unreachable!(),
        }
        server.await.unwrap();
    }
}
