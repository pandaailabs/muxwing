use super::*;
use muxwing_config::{HttpFailurePolicy, HttpFallbackPolicy, Retry, RetryError};
use muxwing_core::domain::Capability;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

pub(super) async fn receive(origin: &TcpListener) -> (Session, Value) {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}

pub(super) async fn reply(session: &mut Session, status: u16, value: Value) {
    reply_with_headers(session, status, value, &[]).await;
}

async fn reply_with_headers(
    session: &mut Session,
    status: u16,
    value: Value,
    headers: &[(&str, &str)],
) {
    let body = value.to_string();
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header
        .insert_header("content-type", "application/json")
        .unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    for (name, value) in headers {
        header.insert_header((*name).to_owned(), *value).unwrap();
    }
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session
        .write_response_body(Some(body.into()), true)
        .await
        .unwrap();
}

async fn exercise(image: bool, upstream_status: Option<u16>, policy: Retry, fallback: bool) {
    exercise_with_headers(image, upstream_status, policy, fallback, &[]).await;
}

async fn exercise_with_headers(
    image: bool,
    upstream_status: Option<u16>,
    policy: Retry,
    fallback: bool,
    headers: &[(&str, &str)],
) {
    exercise_with_error_body(
        image,
        upstream_status,
        policy,
        fallback,
        headers,
        json!({"error":{"code":"fixture_error"}}),
    )
    .await;
}

async fn exercise_with_error_body(
    image: bool,
    upstream_status: Option<u16>,
    policy: Retry,
    fallback: bool,
    headers: &[(&str, &str)],
    error_body: Value,
) {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for provider in snapshot.config.providers.values_mut() {
                provider.kind = ProviderKind::OpenAi;
            }
            for deployment in snapshot.config.deployments.values_mut() {
                deployment.capabilities.insert(Capability::Images);
            }
            let mut backup = snapshot.config.deployments.values().next().unwrap().clone();
            let backup_account = AccountId("backup-account".into());
            snapshot.config.accounts.insert(
                backup_account.clone(),
                snapshot.config.accounts[&backup.account].clone(),
            );
            backup.account = backup_account;
            backup.model = "backup-model".into();
            backup.priority = 1;
            backup.image_options = muxwing_config::ImageOptions {
                profile: None,
                min_pixels: Some(3_686_400),
                optimize_prompt_mode: Some("fast".into()),
            };
            let backup_id = DeploymentId("backup".into());
            snapshot
                .config
                .deployments
                .insert(backup_id.clone(), backup);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(backup_id);
            group.retry = policy;
            *snapshot = Snapshot::compile(
                snapshot.config.clone(),
                &muxwing_config::ConfigCompiler::default(),
            )
            .unwrap();
        },
    );
    let upstream = async {
        let (mut first, request) = receive(&origin).await;
        assert_ne!(request["model"], "backup-model");
        if image {
            assert_eq!(request["size"], "1872x1248");
            assert_eq!(request["optimize_prompt_options"]["mode"], "standard");
        }
        if let Some(status) = upstream_status {
            reply_with_headers(&mut first, status, error_body, headers).await;
        }
        first.shutdown().await;
        if fallback {
            let (mut second, request) = receive(&origin).await;
            assert_eq!(request["model"], "backup-model");
            if image {
                assert_eq!(request["size"], "2352x1568");
                assert_eq!(request["optimize_prompt_options"]["mode"], "fast");
                assert_eq!(request["prompt"], "A red umbrella");
            } else {
                assert!(request.get("optimize_prompt_options").is_none());
            }
            let response = if image {
                json!({"created":1,"data":[{"url":"https://example.test/fallback.png"}]})
            } else {
                json!({"id":"fallback","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]})
            };
            reply(&mut second, 200, response).await;
        }
    };
    let (path, request) = if image {
        (
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"A red umbrella","size":"1872x1248",
                "optimize_prompt_options":{"mode":"standard"}}),
        )
    } else {
        (
            "/v1/chat/completions",
            json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]}),
        )
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, request_body(gateway, path, request))
    })
    .await
    .unwrap_or_else(|error| panic!("image={image}, upstream={upstream_status:?}: {error}"));
    assert_eq!(status == 200, fallback, "{body}");
    let records = usage.events.lock().unwrap();
    assert_eq!(records.len(), if fallback { 4 } else { 2 });
    assert_eq!(records[1].upstream_status, upstream_status);
    if fallback {
        assert_eq!(records[3].requested_model, "backup-model");
        assert_eq!(records[3].attempt_number, 2);
        assert_eq!(
            records[3].status,
            muxwing_core::usage::AttemptStatus::Succeeded
        );
    }
}

fn policy() -> Retry {
    Retry {
        backoff_ms: 0,
        total_timeout_ms: 2000,
        replay_ambiguous_text: true,
        ..Retry::default()
    }
}

#[tokio::test]
async fn automatic_http_failover_does_not_require_enumerating_upstream_statuses() {
    for status in [403, 404, 409, 418, 499, 501, 507, 529, 599] {
        exercise(false, Some(status), policy(), true).await;
    }
}

#[tokio::test]
async fn unknown_rejections_are_bounded_and_explicit_request_rejections_never_replay() {
    for (body, unknown_limit, attempts, expected_status) in [
        (
            br#"{"error":{"code":"new_vendor_code"}}"#.as_slice(),
            0,
            1,
            502,
        ),
        (
            br#"{"error":{"code":"new_vendor_code"}}"#.as_slice(),
            1,
            2,
            502,
        ),
        (b"<html>changed error format</html>".as_slice(), 3, 4, 502),
        (b"<html>changed error format</html>".as_slice(), 9, 5, 502),
        (
            br#"{"error":{"code":"content_policy_violation"}}"#.as_slice(),
            3,
            1,
            400,
        ),
        (
            br#"{"error":{"type":"invalid_request_error"}}"#.as_slice(),
            3,
            4,
            502,
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                for provider in snapshot.config.providers.values_mut() {
                    provider.kind = ProviderKind::OpenAi;
                }
                let original = snapshot.config.deployments.values().next().unwrap().clone();
                let group = snapshot.config.models.get_mut("agent-default").unwrap();
                group.strategy = muxwing_config::Strategy::Priority;
                group.retry = Retry {
                    max_attempts: 5,
                    ..policy()
                };
                group.retry.http_failure.unknown_max_fallbacks = unknown_limit;
                for index in 1..5 {
                    let id = DeploymentId(format!("backup-{index}"));
                    let mut deployment = original.clone();
                    deployment.priority = index;
                    deployment.model = format!("backup-model-{index}");
                    snapshot.config.deployments.insert(id.clone(), deployment);
                    group.deployments.push(id);
                }
            },
        );
        let upstream = async {
            for _ in 0..attempts {
                let (mut session, _) = receive(&origin).await;
                super::errors::reply(&mut session, 403, body).await;
            }
        };
        let (_, (status, _, _)) = timeout(Duration::from_secs(5), async {
            tokio::join!(upstream, request(gateway, false))
        })
        .await
        .unwrap();
        assert_eq!(status, expected_status);
        assert!(
            timeout(Duration::from_millis(30), origin.accept())
                .await
                .is_err()
        );
        assert_eq!(usage.events.lock().unwrap().len(), attempts * 2);
        assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn configured_statuses_use_original_upstream_status_and_empty_disables_http_fallback() {
    for (upstream_status, statuses, expected) in [
        (409, vec![409], true),
        (409, vec![502], false), // Muxwing's mapped 502 must not match.
        (503, vec![], false),
        (429, vec![], false),
        (403, vec![429, 500, 502, 503, 504], false),
    ] {
        exercise(
            false,
            Some(upstream_status),
            Retry {
                http_failure: HttpFailurePolicy {
                    mode: HttpFallbackPolicy::StatusCodes,
                    ..HttpFailurePolicy::default()
                },
                status_codes: statuses.into_iter().collect(),
                ..policy()
            },
            expected,
        )
        .await;
    }
}

#[tokio::test]
async fn ambiguous_image_submissions_require_opt_in_and_an_allowed_cause() {
    exercise(true, None, policy(), false).await;
    exercise(
        true,
        None,
        Retry {
            replay_ambiguous_images: true,
            ..policy()
        },
        true,
    )
    .await;
    exercise(
        true,
        Some(503),
        Retry {
            replay_ambiguous_images: true,
            http_failure: HttpFailurePolicy {
                mode: HttpFallbackPolicy::StatusCodes,
                ..HttpFailurePolicy::default()
            },
            status_codes: [].into(),
            ..policy()
        },
        false,
    )
    .await;
    exercise(
        true,
        None,
        Retry {
            replay_ambiguous_images: true,
            errors: [].into(),
            ..policy()
        },
        false,
    )
    .await;
    exercise(true, Some(429), policy(), true).await; // Known rejection is safe without opt-in.
    exercise(true, Some(402), policy(), true).await; // Explicit rejection cannot incur duplicate generation.
    exercise(true, Some(403), policy(), true).await;
}

#[tokio::test]
async fn received_http_failures_follow_policy_without_ambiguous_replay_opt_in() {
    for image in [false, true] {
        for status in [
            401, 402, 403, 404, 409, 418, 429, 500, 502, 503, 504, 529, 599,
        ] {
            exercise(
                image,
                Some(status),
                Retry {
                    replay_ambiguous_text: false,
                    replay_ambiguous_images: false,
                    ..policy()
                },
                true,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn received_image_failures_still_obey_hot_reloadable_http_policy() {
    for (mode, statuses, expected) in [
        (HttpFallbackPolicy::Automatic, vec![], true),
        (HttpFallbackPolicy::StatusCodes, vec![503], true),
        (HttpFallbackPolicy::StatusCodes, vec![], false),
        (HttpFallbackPolicy::StatusCodes, vec![429], false),
    ] {
        exercise(
            true,
            Some(503),
            Retry {
                http_failure: HttpFailurePolicy {
                    mode,
                    ..HttpFailurePolicy::default()
                },
                status_codes: statuses.into_iter().collect(),
                replay_ambiguous_text: false,
                replay_ambiguous_images: false,
                ..policy()
            },
            expected,
        )
        .await;
    }
}

#[tokio::test]
async fn image_http_failures_preserve_request_rejections_and_unknown_budgets() {
    for (status, body, unknown_limit, expected) in [
        (
            503,
            json!({"error":{"code":503,"message":"The service is currently unavailable.","status":"UNAVAILABLE"}}),
            0,
            true,
        ),
        (
            503,
            json!({"error":{"type":"invalid_request_error"}}),
            1,
            true,
        ),
        (
            500,
            json!({"error":{"code":"content_policy_violation"}}),
            1,
            false,
        ),
        (
            504,
            json!({"error":{"type":"invalid_request_error"}}),
            1,
            true,
        ),
        (403, json!({"error":{"code":"new_vendor_error"}}), 0, false),
        (403, json!({"error":{"code":"new_vendor_error"}}), 1, true),
    ] {
        let mut retry = Retry {
            replay_ambiguous_text: false,
            replay_ambiguous_images: false,
            ..policy()
        };
        retry.http_failure.unknown_max_fallbacks = unknown_limit;
        exercise_with_error_body(true, Some(status), retry, expected, &[], body).await;
    }
}

#[tokio::test]
async fn generic_request_labels_can_be_corrected_by_policy_without_replaying_guardrails() {
    for (code, expected) in [
        ("fixture_quota", true),
        ("content_policy_violation", false),
        ("context_length_exceeded", false),
    ] {
        let retry = Retry {
            http_failure: serde_json::from_value(json!({"unknown_max_fallbacks":0,"rules":[
                {"status":403,"kind":"invalid_request_error","classify_as":"availability"}
            ]}))
            .unwrap(),
            replay_ambiguous_text: false,
            replay_ambiguous_images: false,
            ..policy()
        };
        exercise_with_error_body(
            true,
            Some(403),
            retry,
            expected,
            &[],
            json!({"error":{"type":"invalid_request_error","code":code}}),
        )
        .await;
    }
}

#[tokio::test]
async fn payment_required_defaults_to_safe_fallback_but_explicit_policy_can_disable_it() {
    exercise(
        false,
        Some(402),
        Retry {
            replay_ambiguous_text: false,
            ..policy()
        },
        true,
    )
    .await;
    exercise(
        false,
        Some(402),
        Retry {
            http_failure: HttpFailurePolicy {
                mode: HttpFallbackPolicy::StatusCodes,
                ..HttpFailurePolicy::default()
            },
            status_codes: [].into(),
            ..policy()
        },
        false,
    )
    .await;
}

#[tokio::test]
async fn independent_fallback_does_not_wait_for_failed_targets_retry_after_or_backoff() {
    for headers in [
        vec![],
        vec![("retry-after", "60")],
        vec![("retry-after", "Wed, 21 Oct 2037 07:28:00 GMT")],
    ] {
        exercise_with_headers(
            false,
            Some(429),
            Retry {
                backoff_ms: 60_000,
                ..policy()
            },
            true,
            &headers,
        )
        .await;
    }
}

#[tokio::test]
async fn http_date_retry_after_keeps_only_the_failed_target_open_after_base_cooldown() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage, _, _, concurrency) = gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for provider in snapshot.config.providers.values_mut() {
                provider.kind = ProviderKind::OpenAi;
            }
            for account in snapshot.config.accounts.values_mut() {
                account.circuit_breaker.failure_threshold = 1;
                account.circuit_breaker.open_timeout_ms = 1;
            }
            let mut backup = snapshot.config.deployments.values().next().unwrap().clone();
            backup.model = "backup-model".into();
            backup.priority = 1;
            let backup_id = DeploymentId("backup".into());
            snapshot
                .config
                .deployments
                .insert(backup_id.clone(), backup);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(backup_id);
            group.retry = policy();
        },
    );
    let upstream = async {
        let (mut first, request) = receive(&origin).await;
        assert_ne!(request["model"], "backup-model");
        reply_with_headers(
            &mut first,
            429,
            json!({"error":"opaque rejection"}),
            &[("retry-after", "Wed, 21 Oct 2037 07:28:00 GMT")],
        )
        .await;
        first.shutdown().await;
        for _ in 0..2 {
            let (mut session, request) = receive(&origin).await;
            assert_eq!(request["model"], "backup-model");
            reply(&mut session, 200, json!({"id":"ok","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]})).await;
            session.shutdown().await;
        }
    };
    let requests = async {
        for _ in 0..2 {
            let (status, _, body) = request_body_ref(
                &gateway,
                "/v1/chat/completions",
                json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]}),
            )
            .await;
            assert_eq!(status, 200, "{body}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, requests)
    })
    .await
    .unwrap();
    assert_eq!(usage.events.lock().unwrap().len(), 6);
    assert_eq!(concurrency.active(), 0);
}

#[tokio::test]
async fn request_statuses_remain_terminal_even_if_listed_in_retry_policy() {
    for image in [false, true] {
        for status in [400, 406, 413, 414, 415, 422, 451] {
            exercise(
                image,
                Some(status),
                Retry {
                    status_codes: [status].into(),
                    ..policy()
                },
                false,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn configured_network_errors_can_disable_text_fallback() {
    exercise(
        false,
        None,
        Retry {
            errors: [RetryError::ConnectError].into(),
            ..policy()
        },
        false,
    )
    .await;
    exercise(false, None, policy(), true).await;
}
