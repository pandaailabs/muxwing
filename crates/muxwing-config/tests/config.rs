use muxwing_config::{Config, ConfigStore, Snapshot, credentials::LocalCredentials};
use muxwing_config::{ProviderEndpoint, discovery::ServiceRef};
use muxwing_core::providers::Operation;
use muxwing_core::{
    credentials::{CredentialResolver, SecretRef},
    domain::{AccountId, ProviderId},
};
use std::io::Write;

#[path = "config/capacity.rs"]
mod capacity;
#[path = "config/chat_parameters.rs"]
mod chat_parameters;
#[path = "config/parameter_support.rs"]
mod parameter_support;
#[path = "config/routing.rs"]
mod routing;
#[path = "config/structured_output.rs"]
mod structured_output;

#[test]
fn image_processing_domains_hot_reload_without_changing_inflight_requests() {
    use muxwing_core::image_processing::{ImageProcessingConfig, ImageProcessingOptions};
    let (config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let pinned = store.snapshot();
    let options: ImageProcessingOptions =
        serde_json::from_str(r#"{"max_long_edge":1024}"#).unwrap();
    let url = "https://assets.example.com/photo.png";
    assert!(
        pinned
            .config
            .image_processing
            .rewrite(url, &options)
            .is_none()
    );
    let mut next = config;
    next.image_processing =
        serde_json::from_str(r#"{"origins":{"assets.example.com":{"kind":"oss"}}}"#).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
        .unwrap();
    assert!(
        store
            .snapshot()
            .config
            .image_processing
            .rewrite(url, &options)
            .is_some()
    );
    assert!(
        pinned
            .config
            .image_processing
            .rewrite(url, &options)
            .is_none()
    );
    let accepted = store.snapshot();
    next.image_processing =
        serde_json::from_str(r#"{"origins":{"*.example.com":{"kind":"oss"}}}"#).unwrap();
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
            .is_err()
    );
    assert!(std::sync::Arc::ptr_eq(&accepted, &store.snapshot()));
    next.image_processing = ImageProcessingConfig::default();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
        .unwrap();
    assert!(
        store
            .snapshot()
            .config
            .image_processing
            .rewrite(url, &options)
            .is_none()
    );
}

fn fixture() -> (Config, tempfile::NamedTempFile) {
    let mut token = tempfile::NamedTempFile::new().unwrap();
    writeln!(token, "unit-fixture-token").unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::File(token.path().to_owned());
    config
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .credential = SecretRef::File(token.path().to_owned());
    (config, token)
}

#[test]
fn cloudflare_access_is_scoped_to_the_account_and_https_origin() {
    use muxwing_config::{ConfigCompiler, credentials::CloudflareAccess};

    let (mut config, _upstream_key) = fixture();
    let id = AccountId("mock-account".into());
    let other = AccountId("ordinary".into());
    config
        .accounts
        .insert(other.clone(), config.accounts[&id].clone());
    let origin: url::Url = "https://inference.example/v1".parse().unwrap();
    config
        .providers
        .get_mut(&ProviderId("mock".into()))
        .unwrap()
        .base_url = origin.clone();
    let mut secret = tempfile::NamedTempFile::new().unwrap();
    writeln!(secret, "test-access-secret").unwrap();
    config.accounts.get_mut(&id).unwrap().cloudflare_access = Some(CloudflareAccess {
        client_id: SecretRef::Inline("test-client-id".into()),
        client_secret: SecretRef::File(secret.path().into()),
    });
    let compiler = ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let snapshot = store.snapshot();
    let auth = &snapshot.credentials[&id];
    let headers = auth
        .headers_for(&origin.join("/v1/images/generations").unwrap())
        .unwrap();
    assert_eq!(headers["cf-access-client-id"], "test-client-id");
    assert_eq!(headers["cf-access-client-secret"], "test-access-secret");
    assert!(headers.values().all(http::HeaderValue::is_sensitive));
    assert!(!format!("{headers:?}").contains("test-access-secret"));
    assert!(snapshot.credentials[&other].headers_for(&origin).is_none());
    for url in [
        "http://inference.example/v1",
        "https://inference.example:444/v1",
        "https://cdn.example/file",
    ] {
        assert!(auth.headers_for(&url.parse().unwrap()).is_none());
    }

    let yaml = serde_yaml_ng::to_string(&config).unwrap();
    std::fs::write(secret.path(), "replacement-secret").unwrap();
    store.replace_yaml(&yaml, &compiler).unwrap();
    let rotated = store.snapshot();
    assert_eq!(
        rotated.credentials[&id].headers_for(&origin).unwrap()["cf-access-client-secret"],
        "replacement-secret"
    );
    assert_eq!(headers["cf-access-client-secret"], "test-access-secret");
    std::fs::write(secret.path(), "invalid\nheader").unwrap();
    assert!(store.replace_yaml(&yaml, &compiler).is_err());
    assert!(std::sync::Arc::ptr_eq(&rotated, &store.snapshot()));
}

#[test]
fn cloudflare_access_accepts_a_complete_inline_pair_over_https() {
    use muxwing_config::{ConfigCompiler, credentials::CloudflareAccess};
    let (mut config, _key) = fixture();
    let id = AccountId("mock-account".into());
    let partial = "client_id: {source: inline, value: test-id}";
    assert!(serde_yaml_ng::from_str::<CloudflareAccess>(partial).is_err());
    let access = format!("{partial}\nclient_secret: {{source: inline, value: test-secret}}");
    config.accounts.get_mut(&id).unwrap().cloudflare_access =
        Some(serde_yaml_ng::from_str(&access).unwrap());
    let compiler = ConfigCompiler::default();
    let error = Snapshot::compile(config.clone(), &compiler).err().unwrap();
    assert!(format!("{error:#}").contains("HTTPS provider base_url"));
    let url: url::Url = "https://inference.example/v1".parse().unwrap();
    config
        .providers
        .get_mut(&ProviderId("mock".into()))
        .unwrap()
        .base_url = url.clone();
    let snapshot = Snapshot::compile(config, &compiler).unwrap();
    let headers = snapshot.credentials[&id].headers_for(&url).unwrap();
    assert_eq!(headers["cf-access-client-id"], "test-id");
    assert_eq!(headers["cf-access-client-secret"], "test-secret");
}

#[test]
fn startup_resources_stay_fixed_while_business_policy_updates() {
    let (config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let mut startup = muxwing_config::StartupConfig {
        runtime: config.runtime.clone(),
        logging: config.logging.clone(),
    };
    startup.runtime.threads = 4;
    startup.logging.queue_capacity = 1024;
    startup.logging.upstream_requests.enabled = true;
    store.configure_startup(startup.clone()).unwrap();
    let mut next = config;
    next.runtime.threads = 8;
    next.logging.queue_capacity = 8192;
    next.logging.upstream_requests.enabled = false;
    next.limits.max_inflight += 1;
    store
        .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
        .unwrap();
    assert_eq!(store.startup(), &startup);
    assert_eq!(
        store.snapshot().config.limits.max_inflight,
        next.limits.max_inflight
    );
    assert!(store.configure_startup(startup).is_err());
}

#[test]
fn continuation_key_rotation_pins_inflight_keys_and_rejects_invalid_updates() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use muxwing_config::ContinuationConfig;
    use std::collections::BTreeMap;

    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    assert!(
        Snapshot::compile(config.clone(), &compiler)
            .unwrap()
            .continuation_keys
            .is_none()
    );
    config.continuation = Some(ContinuationConfig {
        active_key_id: "first".into(),
        keys: BTreeMap::from([("first".into(), SecretRef::Inline(STANDARD.encode([1; 32])))]),
    });
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let pinned = store.snapshot();
    let keys = config.continuation.as_mut().unwrap();
    keys.active_key_id = "second".into();
    keys.keys
        .insert("second".into(), SecretRef::Inline(STANDARD.encode([2; 32])));
    config.revision = "continuation-rotated".into();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert_eq!(
        pinned.continuation_keys.as_ref().unwrap().active_key_id(),
        "first"
    );
    let rotated = store.snapshot();
    let keys = rotated.continuation_keys.as_ref().unwrap();
    assert_eq!(keys.active_key_id(), "second");
    assert_eq!(keys.key("first"), Some(&[1; 32]));
    assert_eq!(keys.key("second"), Some(&[2; 32]));
    config.revision = "continuation-invalid".into();
    config
        .continuation
        .as_mut()
        .unwrap()
        .keys
        .insert("second".into(), SecretRef::Inline(STANDARD.encode([3; 31])));
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "continuation-rotated");
    config.continuation.as_mut().unwrap().keys.remove("second");
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "continuation-rotated");
}

#[test]
fn model_defaults_preserve_explicit_values_null_and_chat_token_aliases() {
    use muxwing_core::providers::OpenAiRequest;
    use serde_json::{Value, json};
    for configured in ["max_completion_tokens", "max_tokens"] {
        let defaults: muxwing_config::RequestDefaults =
            serde_json::from_value(json!({"chat":{configured:512}})).unwrap();
        for provided in ["max_completion_tokens", "max_tokens"] {
            for value in [json!(64), Value::Null] {
                let mut request: OpenAiRequest = serde_json::from_value(json!({
                    "model":"agent-default","messages":[],provided:value,
                    "extension":{"native":"unchanged"}
                }))
                .unwrap();
                let before = serde_json::to_vec(&request).unwrap();
                defaults.apply(Operation::Chat, &mut request);
                assert_eq!(serde_json::to_vec(&request).unwrap(), before);
            }
        }
        let mut request: OpenAiRequest =
            serde_json::from_str(r#"{"model":"agent-default","messages":[]}"#).unwrap();
        defaults.apply(Operation::Chat, &mut request);
        assert_eq!(request.fields[configured].get(), "512");
    }
    let defaults: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"responses":{"max_output_tokens":1024}})).unwrap();
    for provided in [None, Some(json!(64)), Some(Value::Null)] {
        let mut value = json!({"model":"agent-default","input":"hello"});
        if let Some(provided) = &provided {
            value["max_output_tokens"] = provided.clone();
        }
        let mut request: OpenAiRequest = serde_json::from_value(value).unwrap();
        defaults.apply(Operation::Responses, &mut request);
        assert_eq!(
            serde_json::from_str::<Value>(request.fields["max_output_tokens"].get()).unwrap(),
            provided.unwrap_or(json!(1024))
        );
        let mut other: OpenAiRequest =
            serde_json::from_str(r#"{"model":"agent-default","input":"hello"}"#).unwrap();
        defaults.apply(Operation::Embeddings, &mut other);
        assert!(!other.fields.contains_key("max_output_tokens"));
    }
}

#[test]
fn model_defaults_reject_invalid_limits_and_unknown_parameters() {
    use serde_json::json;
    let (config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    for invalid in [
        json!({"responses":{"max_output_tokens":0}}),
        json!({"responses":{"max_output_tokens":-1}}),
        json!({"responses":{"max_output_tokens":15}}),
        json!({"chat":{"max_tokens":0}}),
        json!({"chat":{"max_completion_tokens":-1}}),
        json!({"chat":{"max_tokens":64,"max_completion_tokens":128}}),
        json!({"responses":{"max_output_tokens":2147483648_u64}}),
        json!({"responses":{"max_output_tokens":1.5}}),
        json!({"responses":{"max_output_tokens":"128"}}),
        json!({"responses":{"max_output_tokens":true}}),
        json!({"responses":{"tools":[]}}),
        json!({"chat":{"reasoning_effort":"unbounded"}}),
        json!({"responses":{"reasoning":{"effort":"unbounded"}}}),
        json!({"responses":{"reasoning":{"unexpected":true}}}),
        json!({"model":"different"}),
        json!({"embeddings":{"max_output_tokens":128}}),
    ] {
        let mut value = serde_json::to_value(&config).unwrap();
        value["models"]["agent-default"]["defaults"] = invalid;
        if let Ok(candidate) = serde_json::from_value::<Config>(value) {
            assert!(Snapshot::compile(candidate, &compiler).is_err());
        }
    }
    let mut valid = config;
    valid.models.get_mut("agent-default").unwrap().defaults =
        serde_json::from_value(json!({"responses":{"max_output_tokens":16}})).unwrap();
    assert!(Snapshot::compile(valid, &compiler).is_ok());
}

#[test]
fn reasoning_defaults_preserve_caller_then_model_then_deployment_precedence() {
    use muxwing_core::providers::OpenAiRequest;
    use serde_json::{Value, json};
    let model: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"chat":{"reasoning_effort":"low"}})).unwrap();
    let deployment: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"chat":{"reasoning_effort":"none"}})).unwrap();
    assert!(!deployment.is_empty());
    for provided in [None, Some(json!("high")), Some(Value::Null)] {
        let mut value = json!({"model":"agent-default","messages":[]});
        if let Some(provided) = &provided {
            value["reasoning_effort"] = provided.clone();
        }
        let mut request: OpenAiRequest = serde_json::from_value(value).unwrap();
        model.apply(Operation::Chat, &mut request);
        deployment.apply(Operation::Chat, &mut request);
        assert_eq!(
            serde_json::from_str::<Value>(request.fields["reasoning_effort"].get()).unwrap(),
            provided.unwrap_or(json!("low"))
        );
    }
    let request: OpenAiRequest =
        serde_json::from_value(json!({"model":"agent-default","messages":[]})).unwrap();
    let mut first_attempt = request.clone();
    deployment.apply(Operation::Chat, &mut first_attempt);
    assert_eq!(first_attempt.fields["reasoning_effort"].get(), "\"none\"");
    assert!(!request.fields.contains_key("reasoning_effort"));
    let mut non_chat = request;
    deployment.apply(Operation::Responses, &mut non_chat);
    assert!(!non_chat.fields.contains_key("reasoning_effort"));
}

#[test]
fn image_quality_defaults_preserve_explicit_values_and_hot_update_atomically() {
    use muxwing_core::providers::OpenAiRequest;
    use serde_json::{Value, json};
    let model: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"images":{"quality":"medium"}})).unwrap();
    let deployment: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"images":{"quality":"low"}})).unwrap();
    assert!(!deployment.is_empty());
    for operation in [Operation::ImageGenerations, Operation::ImageEdits] {
        for supplied in [None, Some(json!("high")), Some(Value::Null)] {
            let mut value = json!({"model":"images","prompt":"cup"});
            if let Some(supplied) = &supplied {
                value["quality"] = supplied.clone();
            }
            let mut request: OpenAiRequest = serde_json::from_value(value).unwrap();
            model.apply(operation, &mut request);
            deployment.apply(operation, &mut request);
            assert_eq!(
                serde_json::to_value(request).unwrap()["quality"],
                supplied.unwrap_or(json!("medium"))
            );
        }
    }
    let mut chat: OpenAiRequest =
        serde_json::from_value(json!({"model":"chat","messages":[]})).unwrap();
    deployment.apply(Operation::Chat, &mut chat);
    assert!(!chat.fields.contains_key("quality"));
    let (config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let mut next = config.clone();
    next.models.get_mut("agent-default").unwrap().defaults = deployment;
    store
        .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
        .unwrap();
    let accepted = store.snapshot();
    next.models.get_mut("agent-default").unwrap().defaults =
        serde_json::from_value(json!({"images":{"quality":"unknown"}})).unwrap();
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
            .is_err()
    );
    assert!(std::sync::Arc::ptr_eq(&accepted, &store.snapshot()));
}

#[test]
fn responses_reasoning_defaults_preserve_summary_null_and_precedence() {
    use muxwing_core::providers::OpenAiRequest;
    use serde_json::{Value, json};
    let model: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"responses":{"reasoning":{"effort":"low"}}})).unwrap();
    let deployment: muxwing_config::RequestDefaults =
        serde_json::from_value(json!({"responses":{"reasoning":{"effort":"high"}}})).unwrap();
    assert!(!model.is_empty());
    let mut opaque: OpenAiRequest = serde_json::from_str(r#"{"model":"agent-default","input":"Hello","reasoning":{"summary":"auto","extension":{"opaque_number":123456789012345678901234567890}}}"#).unwrap();
    model.apply(Operation::Responses, &mut opaque);
    assert!(
        opaque.fields["reasoning"]
            .get()
            .contains("123456789012345678901234567890")
    );
    for (provided, expected) in [
        (None, json!({"effort":"low"})),
        (Some(Value::Null), Value::Null),
        (
            Some(json!({"summary":"auto"})),
            json!({"summary":"auto","effort":"low"}),
        ),
        (
            Some(json!({"effort":null,"summary":"auto"})),
            json!({"effort":null,"summary":"auto"}),
        ),
        (
            Some(json!({"effort":"none","extension":{"opaque":true}})),
            json!({"effort":"none","extension":{"opaque":true}}),
        ),
    ] {
        let mut value = json!({"model":"agent-default","input":"Hello"});
        if let Some(provided) = provided {
            value["reasoning"] = provided;
        }
        let mut request: OpenAiRequest = serde_json::from_value(value.clone()).unwrap();
        model.apply(Operation::Responses, &mut request);
        deployment.apply(Operation::Responses, &mut request);
        assert_eq!(
            serde_json::from_str::<Value>(request.fields["reasoning"].get()).unwrap(),
            expected
        );
        let mut other: OpenAiRequest = serde_json::from_value(value.clone()).unwrap();
        model.apply(Operation::Chat, &mut other);
        assert_eq!(serde_json::to_value(other).unwrap(), value);
    }
}

#[test]
fn first_response_budget_is_optional_bounded_and_validated_before_publication() {
    let (config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let total = config.models["agent-default"].retry.total_timeout_ms;
    for value in [0, total + 1] {
        let mut candidate = config.clone();
        candidate
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .first_response_timeout_ms = Some(value);
        assert!(Snapshot::compile(candidate, &compiler).is_err());
    }
    let mut candidate = config;
    candidate
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .first_response_timeout_ms = Some(total / 2);
    let snapshot = Snapshot::compile(candidate, &compiler).unwrap();
    assert_eq!(
        snapshot.config.models["agent-default"]
            .retry
            .first_response_timeout_ms,
        Some(total / 2)
    );
    assert!(
        serde_json::to_value(muxwing_config::Retry::default())
            .unwrap()
            .get("first_response_timeout_ms")
            .is_none()
    );
}

#[test]
fn model_defaults_hot_update_preserves_pinned_request_and_last_valid_policy() {
    use muxwing_core::providers::OpenAiRequest;
    use serde_json::json;
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    assert!(
        !serde_json::to_value(&config).unwrap()["models"]["agent-default"]
            .as_object()
            .unwrap()
            .contains_key("defaults")
    );
    config.models.get_mut("agent-default").unwrap().defaults =
        serde_json::from_value(json!({"responses":{"max_output_tokens":512}})).unwrap();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let pinned = store.snapshot();
    config.revision = "default-policy-2".into();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .defaults
        .responses
        .as_mut()
        .unwrap()
        .max_output_tokens = Some(1024);
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    for (snapshot, expected) in [(pinned, "512"), (store.snapshot(), "1024")] {
        let mut request: OpenAiRequest =
            serde_json::from_str(r#"{"model":"agent-default","input":"hello"}"#).unwrap();
        snapshot.config.models["agent-default"]
            .defaults
            .apply(Operation::Responses, &mut request);
        assert_eq!(request.fields["max_output_tokens"].get(), expected);
    }
    config.revision = "invalid-default-policy-3".into();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .defaults
        .responses
        .as_mut()
        .unwrap()
        .max_output_tokens = Some(0);
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "default-policy-2");
}

#[test]
fn media_capacity_defaults_preserve_text_slots_and_accept_existing_configuration() {
    let (mut config, _token) = fixture();
    assert_eq!(config.limits.max_media_inflight, None);
    let compiler = muxwing_config::ConfigCompiler::default();
    for total in [1, 2, 4, 32, 512] {
        config.limits.max_inflight = total;
        let snapshot = Snapshot::compile(config.clone(), &compiler).unwrap();
        let media = snapshot.config.limits.media_inflight_limit();
        assert!(media > 0 && media <= total);
        if total > 1 {
            assert!(media < total);
        }
    }
}

#[test]
fn media_capacity_hot_update_is_atomic_and_rejects_loss_of_text_reservation() {
    let (mut config, _token) = fixture();
    config.limits.max_inflight = 8;
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let active = store.snapshot();
    config.revision = "media-policy-2".into();
    config.limits.max_media_inflight = Some(3);
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert_eq!(store.snapshot().config.limits.media_inflight_limit(), 3);
    assert_eq!(active.config.limits.media_inflight_limit(), 2);
    for invalid in [0, 8, 9] {
        config.limits.max_media_inflight = Some(invalid);
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
                .is_err()
        );
        assert_eq!(store.snapshot().config.limits.media_inflight_limit(), 3);
    }
}

#[test]
fn realtime_limits_hot_update_preserves_active_snapshot_and_rejects_invalid_limits() {
    let (config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let active = store.snapshot();
    let mut next = config.clone();
    next.revision = "realtime-policy-2".into();
    next.limits.realtime.max_inflight = 4;
    next.limits.realtime.max_session_ms = 60_000;
    store
        .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
        .unwrap();
    assert_eq!(store.snapshot().config.limits.realtime.max_inflight, 4);
    assert_eq!(active.config.limits.realtime.max_inflight, 32);
    for bad in [0, 65_537] {
        next.limits.realtime.max_session_items = bad;
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &compiler)
                .is_err()
        );
        assert_eq!(store.snapshot().config.revision, "realtime-policy-2");
    }
    next = config;
    next.limits.realtime.initialization_timeout_ms = next.limits.realtime.max_session_ms + 1;
    assert!(Snapshot::compile(next, &compiler).is_err());
}

#[test]
fn failed_update_retains_snapshot_and_inflight_request() {
    let (config, _token) = fixture();
    let store = ConfigStore::new(
        Snapshot::compile(config.clone(), &muxwing_config::ConfigCompiler::default()).unwrap(),
    );
    let pinned = store.snapshot();
    let mut bad = config.clone();
    bad.revision = "bad-2".into();
    bad.accounts.clear();
    assert!(
        store
            .replace_yaml(
                &serde_yaml_ng::to_string(&bad).unwrap(),
                &muxwing_config::ConfigCompiler::default()
            )
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "local-1");
    let mut next = config;
    next.revision = "valid-2".into();
    next.limits.max_images_per_request = 2;
    store
        .replace_yaml(
            &serde_yaml_ng::to_string(&next).unwrap(),
            &muxwing_config::ConfigCompiler::default(),
        )
        .unwrap();
    assert_eq!(store.snapshot().config.revision, "valid-2");
    assert_eq!(pinned.config.revision, "local-1");
    assert_eq!(store.snapshot().config.limits.max_images_per_request, 2);
    assert_eq!(pinned.config.limits.max_images_per_request, 10);
    // Editing content without bumping the label must still hot-reload.
    next.limits.max_images_per_request = 3;
    store
        .replace_yaml(
            &serde_yaml_ng::to_string(&next).unwrap(),
            &muxwing_config::ConfigCompiler::default(),
        )
        .unwrap();
    assert_eq!(store.snapshot().config.revision, "valid-2");
    assert_eq!(store.snapshot().config.limits.max_images_per_request, 3);
    assert_eq!(pinned.config.limits.max_images_per_request, 10);
    for count in [0, 11] {
        next.revision = format!("bad-limit-{count}");
        next.limits.max_images_per_request = count;
        assert!(
            store
                .replace_yaml(
                    &serde_yaml_ng::to_string(&next).unwrap(),
                    &muxwing_config::ConfigCompiler::default()
                )
                .is_err()
        );
        assert_eq!(store.snapshot().config.limits.max_images_per_request, 3);
    }
}

#[test]
fn priority_weighted_validates_every_tier_and_pins_hot_update_budgets() {
    use muxwing_config::Strategy;
    use muxwing_core::domain::DeploymentId;
    let (mut config, _token) = fixture();
    let mut backup = config.deployments.values().next().unwrap().clone();
    backup.priority = 10;
    let backup_id = DeploymentId("backup".into());
    config.deployments.insert(backup_id.clone(), backup);
    let group = config.models.get_mut("agent-default").unwrap();
    group.deployments.push(backup_id);
    group.strategy = Strategy::PriorityWeighted;
    group.retry.max_attempts = 3;
    group.retry.priority_max_attempts = [(0, 2), (10, 1)].into();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let pinned = store.snapshot();
    config.revision = "priority-budget-2".into();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .priority_max_attempts = [(0, 1), (10, 2)].into();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert_eq!(
        pinned.config.models["agent-default"]
            .retry
            .priority_max_attempts[&0],
        2
    );
    assert_eq!(
        store.snapshot().config.models["agent-default"]
            .retry
            .priority_max_attempts[&0],
        1
    );

    for budgets in [
        vec![],
        vec![(0, 2)],
        vec![(0, 2), (10, 1), (20, 1)],
        vec![(0, 0), (10, 1)],
        vec![(0, 4), (10, 1)],
    ] {
        let mut invalid = config.clone();
        invalid.revision = "invalid-priority-budget".into();
        invalid
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .priority_max_attempts = budgets.into_iter().collect();
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&invalid).unwrap(), &compiler)
                .is_err()
        );
        assert_eq!(store.snapshot().config.revision, "priority-budget-2");
    }
    for strategy in [
        Strategy::Priority,
        Strategy::Weighted,
        Strategy::LeastInflight,
    ] {
        config.models.get_mut("agent-default").unwrap().strategy = strategy;
        assert!(Snapshot::compile(config.clone(), &compiler).is_err());
    }
}

#[test]
fn credential_failure_does_not_publish_a_partial_update() {
    let (mut config, _token) = fixture();
    let store = ConfigStore::new(
        Snapshot::compile(config.clone(), &muxwing_config::ConfigCompiler::default()).unwrap(),
    );
    config.revision = "missing-key-2".into();
    config.callers[0].token = SecretRef::File("/missing/muxwing/test/secret".into());
    assert!(
        store
            .replace_yaml(
                &serde_yaml_ng::to_string(&config).unwrap(),
                &muxwing_config::ConfigCompiler::default()
            )
            .is_err()
    );
    assert!(
        store
            .snapshot()
            .authenticate("unit-fixture-token")
            .is_some()
    );
}

#[test]
fn auth_and_model_visibility_are_explicit() {
    let (mut config, _token) = fixture();
    config.callers[0].models = ["agent-default".into()].into();
    let snapshot = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let caller = snapshot.authenticate("unit-fixture-token").unwrap();
    assert!(snapshot.model_allowed(caller, "agent-default"));
    assert!(!snapshot.model_allowed(caller, "unknown"));
    assert!(snapshot.authenticate("incorrect-token").is_none());
}

#[test]
fn malformed_policy_and_credentials_are_rejected_without_logging_values() {
    let (mut config, _token) = fixture();
    config
        .providers
        .get_mut(&ProviderId("mock".into()))
        .unwrap()
        .base_url = "https://user:do-not-print@example.com/v1".parse().unwrap();
    let error = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default())
        .err()
        .unwrap()
        .to_string();
    assert!(!error.contains("do-not-print"));
    assert!(error.contains("base_url"));
    assert!(serde_yaml_ng::from_str::<Config>("revision: test\nunknown_key: true").is_err());
}

#[test]
fn debug_redacts_secret_contents() {
    let (config, _token) = fixture();
    let secret = LocalCredentials.resolve(&config.callers[0].token).unwrap();
    assert_eq!(format!("{secret:?}"), "Secret([REDACTED])");
}

#[test]
fn duplicate_tokens_and_invalid_retry_budget_are_rejected() {
    let (mut config, _token) = fixture();
    let mut caller = config.callers[0].clone();
    caller.id.0 = "another-caller".into();
    config.callers.push(caller);
    assert!(Snapshot::compile(config.clone(), &muxwing_config::ConfigCompiler::default()).is_err());
    config.callers.pop();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .max_attempts = 0;
    assert!(Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).is_err());
}

#[test]
fn fallback_conditions_hot_reload_and_invalid_updates_keep_the_previous_policy() {
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let pinned = store.snapshot();
    assert_eq!(
        pinned.config.models["agent-default"]
            .retry
            .http_failure
            .mode,
        muxwing_config::HttpFallbackPolicy::Automatic
    );
    assert!(
        pinned.config.models["agent-default"]
            .retry
            .allows_http_failure(529, false)
    );
    assert!(
        pinned.config.models["agent-default"]
            .retry
            .status_codes
            .contains(&503)
    );
    assert!(
        !pinned.config.models["agent-default"]
            .retry
            .replay_ambiguous_images
    );
    let retry = &mut config.models.get_mut("agent-default").unwrap().retry;
    retry.status_codes = [409].into();
    retry.http_failure.mode = muxwing_config::HttpFallbackPolicy::StatusCodes;
    retry.errors.clear();
    retry.replay_ambiguous_images = true;
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let updated = store.snapshot();
    assert!(
        !updated.config.models["agent-default"]
            .retry
            .allows_http_failure(529, false)
    );
    assert_eq!(
        updated.config.models["agent-default"].retry.status_codes,
        [409].into()
    );
    assert!(
        updated.config.models["agent-default"]
            .retry
            .errors
            .is_empty()
    );
    assert!(
        updated.config.models["agent-default"]
            .retry
            .replay_ambiguous_images
    );
    assert!(
        !pinned.config.models["agent-default"]
            .retry
            .replay_ambiguous_images
    );
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .status_codes = [200].into();
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(
        store.snapshot().config.models["agent-default"]
            .retry
            .status_codes,
        [409].into()
    );
    assert!(serde_yaml_ng::from_str::<muxwing_config::Retry>("errors: [typo]").is_err());
}

#[test]
fn inline_credentials_rotate_without_local_files_and_debug_is_redacted() {
    let (mut config, _file) = fixture();
    config.callers[0].token = SecretRef::Inline("inline-caller-secret".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("inline-upstream-secret".into());
    }
    config.usage.mysql_url = Some(SecretRef::Inline(
        "mysql://test-user:test-password@localhost/usage".into(),
    ));
    let yaml = serde_yaml_ng::to_string(&config).unwrap();
    assert!(yaml.contains("source: inline"));
    assert!(yaml.contains("value: inline-caller-secret"));
    let config: Config = serde_yaml_ng::from_str(&yaml).unwrap();
    let debug = format!("{config:?}");
    assert!(!debug.contains("inline-caller-secret"));
    assert!(!debug.contains("inline-upstream-secret"));
    assert!(!debug.contains("test-password"));
    let store = ConfigStore::new(
        Snapshot::compile(config.clone(), &muxwing_config::ConfigCompiler::default()).unwrap(),
    );
    let previous = store.snapshot();
    let mut changed = config;
    changed.revision = "inline-credentials-2".into();
    changed.callers[0].token = SecretRef::Inline("new-inline-caller-secret".into());
    store
        .replace_yaml(
            &serde_yaml_ng::to_string(&changed).unwrap(),
            &muxwing_config::ConfigCompiler::default(),
        )
        .unwrap();
    assert!(previous.authenticate("inline-caller-secret").is_some());
    assert!(
        store
            .snapshot()
            .authenticate("inline-caller-secret")
            .is_none()
    );
    assert!(
        store
            .snapshot()
            .authenticate("new-inline-caller-secret")
            .is_some()
    );
    let invalid = SecretRef::Inline("invalid\nprivate-content".into());
    let error = LocalCredentials.resolve(&invalid).unwrap_err().to_string();
    assert!(!error.contains("private-content"));
}

#[test]
fn operation_endpoints_pin_url_and_discovery_in_the_same_snapshot() {
    let (mut config, _token) = fixture();
    let id = ProviderId("mock".into());
    let service = ServiceRef {
        service: "native-chat".into(),
        group: "TEST".into(),
        clusters: vec![],
    };
    let provider = config.providers.get_mut(&id).unwrap();
    provider.discovery = Some(ServiceRef {
        service: "default-upstream".into(),
        ..service.clone()
    });
    provider.endpoints.insert(
        Operation::Chat,
        ProviderEndpoint {
            base_url: "https://chat.example/v2".parse().unwrap(),
            discovery: Some(service.clone()),
        },
    );
    provider.endpoints.insert(
        Operation::Embeddings,
        ProviderEndpoint {
            base_url: "https://embeddings.example/v1".parse().unwrap(),
            discovery: None,
        },
    );
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let previous = store.snapshot();
    assert_eq!(previous.discovery.len(), 2);
    assert!(
        previous.config.providers[&id]
            .endpoint(Operation::Embeddings)
            .discovery
            .is_none()
    );
    assert_eq!(
        previous.config.providers[&id]
            .endpoint(Operation::Responses)
            .base_url,
        &config.providers[&id].base_url
    );
    config.revision = "endpoint-2".into();
    config
        .providers
        .get_mut(&id)
        .unwrap()
        .endpoints
        .get_mut(&Operation::Chat)
        .unwrap()
        .base_url = "https://new-chat.example/v3".parse().unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let current = store.snapshot();
    assert_eq!(
        previous.config.providers[&id]
            .endpoint(Operation::Chat)
            .base_url
            .as_str(),
        "https://chat.example/v2"
    );
    assert_eq!(
        current.config.providers[&id]
            .endpoint(Operation::Chat)
            .base_url
            .as_str(),
        "https://new-chat.example/v3"
    );
    assert!(std::sync::Arc::ptr_eq(
        &previous.discovery[&service],
        &current.discovery[&service]
    ));
    assert_eq!(previous.credentials.len(), current.credentials.len());

    config.revision = "invalid-endpoint-3".into();
    config
        .providers
        .get_mut(&id)
        .unwrap()
        .endpoints
        .get_mut(&Operation::Chat)
        .unwrap()
        .base_url = "https://user:hidden@example.com".parse().unwrap();
    let error = store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap_err()
        .to_string();
    assert!(!error.contains("hidden"));
    assert_eq!(store.snapshot().config.revision, "endpoint-2");
}

#[test]
fn weekly_table_routing_cannot_hot_reload_into_a_different_writer() {
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    config.usage.weekly_tables = Some(muxwing_core::usage::WeeklyUsagePolicy {
        cutover_at_ms: 1_795_000_000_000,
        ..Default::default()
    });
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    config.revision = "same-weekly-policy".into();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    config.usage.weekly_tables.as_mut().unwrap().cutover_at_ms += 1;
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    config.usage.weekly_tables = None;
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "same-weekly-policy");
}

#[test]
fn log_rules_reload_atomically_and_require_all_configured_fields() {
    use muxwing_config::{RequestLogFacts, RequestLogLevel::*};
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let mut facts = RequestLogFacts {
        status: 400,
        code: "vendor_rejected",
        transport_error: false,
        provider: Some("east"),
        upstream_status: Some(400),
        upstream_code: Some("inspection.blocked"),
        upstream_message: Some("Rejected by policy. Detail"),
    };
    let level = |event: &RequestLogFacts<'_>| store.snapshot().config.request_log_level(event);
    assert_eq!(level(&facts), Error);
    config.request_log_rules = serde_yaml_ng::from_str(
        r#"
- level: WARN
  statuses: [400]
  codes: [vendor_rejected]
  transport_error: false
  providers: [east]
  upstream_status: 400
  upstream_codes: ["inspection.*"]
  upstream_message_prefixes: ["Rejected by policy."]
- level: INFO
  statuses: [499]
  codes: [cancelled]
"#,
    )
    .unwrap();
    let reload =
        |next: &Config| store.replace_yaml(&serde_yaml_ng::to_string(next).unwrap(), &compiler);
    reload(&config).unwrap();
    assert_eq!(level(&facts), Warn);
    facts.upstream_message = Some("Internal inspection failure");
    assert_eq!(level(&facts), Error);
    facts.upstream_message = Some("Rejected by policy.");
    facts.provider = Some("west");
    assert_eq!(level(&facts), Error);
    facts.provider = Some("east");
    facts.transport_error = true;
    assert_eq!(level(&facts), Error);
    facts.transport_error = false;
    facts.status = 502;
    assert_eq!(level(&facts), Error);
    facts.status = 499;
    facts.code = "cancelled";
    assert_eq!(level(&facts), Info);
    config.request_log_rules[1].level = Warn;
    reload(&config).unwrap();
    assert_eq!(level(&facts), Warn);
    config.request_log_rules[0].upstream_message_prefixes = vec![String::new()];
    assert!(reload(&config).is_err());
    assert_eq!(level(&facts), Warn);
    config.request_log_rules.clear();
    reload(&config).unwrap();
    assert_eq!(level(&facts), Error);
}
