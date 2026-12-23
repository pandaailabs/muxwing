#![cfg(feature = "google")]
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use muxwing_config::{Config, ConfigStore, Snapshot, credentials::LocalCredentials};
use muxwing_core::{
    credentials::{CredentialResolver, SecretRef},
    domain::ProviderKind,
};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use rsa::{
    PrivateKey,
    pkcs8::{EncodePrivateKey, LineEnding},
};
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};

fn registry() -> ProviderRegistry {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    registry
}

fn google_options() -> muxwing_core::providers::ProviderOptions {
    json!({"project":"credential-test"})
        .as_object()
        .unwrap()
        .clone()
}

fn service_account(email: &str) -> Value {
    static PEM: OnceLock<String> = OnceLock::new();
    let pem = PEM.get_or_init(|| {
        PrivateKey::new(&mut rand::rng(), 2048)
            .unwrap()
            .to_pkcs8_pem(LineEnding::LF)
            .unwrap()
            .to_string()
    });
    json!({
        "type": "service_account",
        "project_id": "credential-test",
        "private_key_id": "test-key-id",
        "private_key": pem,
        "client_email": email,
        "token_uri": "https://oauth2.googleapis.com/token"
    })
}

fn claims(token: &str) -> Value {
    let encoded = token.split('.').nth(1).unwrap();
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded).unwrap()).unwrap()
}

#[tokio::test]
async fn bearer_credentials_are_resolved_when_preparing_the_snapshot() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), "first-key\n").unwrap();
    let reference = SecretRef::File(file.path().into());
    let resolver = registry();
    let original = resolver
        .prepare(ProviderKind::OpenAi, &reference, &Default::default())
        .unwrap();
    std::fs::write(file.path(), "second-key\n").unwrap();
    let next = resolver
        .prepare(ProviderKind::OpenAi, &reference, &Default::default())
        .unwrap();
    assert_eq!(original.token().await.unwrap().expose(), "first-key");
    assert_eq!(next.token().await.unwrap().expose(), "second-key");
    assert!(
        resolver
            .prepare(ProviderKind::Google, &reference, &google_options())
            .is_err()
    );
    assert!(
        resolver
            .prepare(ProviderKind::VolcanoVision, &reference, &Default::default())
            .is_err()
    );
}

#[tokio::test]
async fn google_rotation_reuses_unchanged_credentials_and_keeps_old_snapshots_usable() {
    let directory = tempfile::tempdir().unwrap();
    let caller_path = directory.path().join("caller");
    let account_path = directory.path().join("account.json");
    std::fs::write(&caller_path, "caller-key").unwrap();
    let initial_key = service_account("first@credential-test.iam.gserviceaccount.com");
    std::fs::write(&account_path, initial_key.to_string()).unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::File(caller_path);
    for provider in config.providers.values_mut() {
        provider.kind = ProviderKind::Google;
    }
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::File(account_path.clone());
        account.options = google_options();
    }
    let resolver = registry();
    let compiler = muxwing_config::ConfigCompiler::new(Arc::new(resolver));
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let initial = store.snapshot();
    let old_credential = initial.credentials.values().next().unwrap();
    let old_token = old_credential.token().await.unwrap();
    let old_claims = claims(old_token.expose());
    assert_eq!(old_claims["iss"], initial_key["client_email"]);
    assert_eq!(
        old_claims["scope"],
        "https://www.googleapis.com/auth/cloud-platform"
    );
    assert!(old_claims["exp"].as_u64().unwrap() > old_claims["iat"].as_u64().unwrap());

    std::fs::write(
        &account_path,
        serde_json::to_string_pretty(&initial_key).unwrap(),
    )
    .unwrap();
    config.revision = "unrelated-change".into();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let unchanged = store.snapshot();
    let unchanged_credential = unchanged.credentials.values().next().unwrap();
    assert!(Arc::ptr_eq(old_credential, unchanged_credential));
    assert_eq!(
        old_token.expose(),
        unchanged_credential.token().await.unwrap().expose()
    );

    let next_key = service_account("second@credential-test.iam.gserviceaccount.com");
    std::fs::write(&account_path, next_key.to_string()).unwrap();
    config.revision = "rotated".into();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let rotated = store.snapshot();
    let new_credential = rotated.credentials.values().next().unwrap();
    assert!(!Arc::ptr_eq(old_credential, new_credential));
    assert_eq!(
        claims(new_credential.token().await.unwrap().expose())["iss"],
        next_key["client_email"]
    );
    assert_eq!(
        old_token.expose(),
        old_credential.token().await.unwrap().expose()
    );

    for options in [
        json!({"project":"credential-test", "location":"../global"}),
        json!({"project":""}),
        json!({"project":"credential-test", "unknown":true}),
    ] {
        for account in config.accounts.values_mut() {
            account.options = options.as_object().unwrap().clone();
        }
        config.revision = "invalid-options".into();
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
                .is_err()
        );
        assert!(Arc::ptr_eq(&rotated, &store.snapshot()));
    }
    for account in config.accounts.values_mut() {
        account.options = google_options();
    }

    let mut invalid_key = next_key;
    invalid_key["private_key"] = json!("invalid-key");
    std::fs::write(&account_path, invalid_key.to_string()).unwrap();
    config.revision = "invalid-rotation".into();
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert!(Arc::ptr_eq(&rotated, &store.snapshot()));
    assert!(new_credential.token().await.is_ok());
}

#[test]
fn google_credentials_reject_wrong_type_missing_fields_and_oversized_files() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let reference = SecretRef::File(file.path().into());
    let resolver = registry();
    let mut wrong_type = service_account("test@credential-test.iam.gserviceaccount.com");
    wrong_type["type"] = json!("authorized_user");
    let mut missing_email = service_account("test@credential-test.iam.gserviceaccount.com");
    missing_email
        .as_object_mut()
        .unwrap()
        .remove("client_email");
    for bytes in [
        wrong_type.to_string().into_bytes(),
        missing_email.to_string().into_bytes(),
        b"not-json".to_vec(),
        vec![b' '; 65 * 1024],
    ] {
        std::fs::write(file.path(), bytes).unwrap();
        assert!(
            resolver
                .prepare(ProviderKind::Google, &reference, &google_options())
                .is_err()
        );
    }
}

#[tokio::test]
async fn google_inline_service_account_shares_the_official_credential_cache() {
    let key = service_account("inline@credential-test.iam.gserviceaccount.com");
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), key.to_string()).unwrap();
    let resolver = registry();
    let from_file = resolver
        .prepare(
            ProviderKind::Google,
            &SecretRef::File(file.path().into()),
            &google_options(),
        )
        .unwrap();
    let from_inline = resolver
        .prepare(
            ProviderKind::Google,
            &SecretRef::Inline(serde_json::to_string_pretty(&key).unwrap()),
            &google_options(),
        )
        .unwrap();
    assert!(Arc::ptr_eq(&from_file, &from_inline));
    assert_eq!(
        claims(from_inline.token().await.unwrap().expose())["iss"],
        key["client_email"]
    );
}

#[tokio::test]
async fn encrypted_google_json_rotates_without_retaining_json_in_the_policy() {
    use muxwing_config::encryption::{Binding, Field, Keyring, Scope, generate};
    let (private, public) = generate();
    let ring = Keyring::parse(Scope::default(), &json!({"unit": &*private}).to_string()).unwrap();
    let compiler = muxwing_config::ConfigCompiler::new(Arc::new(registry())).with_keyring(ring);
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("caller".into());
    config.credential_encryption.require_encrypted = true;
    let (id, account) = config.accounts.iter_mut().next().unwrap();
    let id = id.clone();
    account.options = google_options();
    let target = config.providers.get_mut(&account.provider).unwrap();
    target.kind = ProviderKind::Google;
    let provider = account.provider.clone();
    let target = target.clone();
    let seal = |version, json: &[u8]| {
        Binding {
            scope: &Scope::default(),
            account: &id,
            provider: &provider,
            target: &target,
            field: Field::Credential,
        }
        .seal(&public, "unit", version, json)
        .unwrap()
    };
    let first = service_account("test-a@credential-test.iam.gserviceaccount.com");
    account.credential = seal(1, &serde_json::to_vec_pretty(&first).unwrap());
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let old = store.snapshot();
    assert!(
        !serde_yaml_ng::to_string(&old.config)
            .unwrap()
            .contains("private_key")
    );
    config.accounts.get_mut(&id).unwrap().credential = seal(2, b"{invalid-json");
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert!(Arc::ptr_eq(&old, &store.snapshot()));
    let second = service_account("test-b@credential-test.iam.gserviceaccount.com");
    config.accounts.get_mut(&id).unwrap().credential =
        seal(2, &serde_json::to_vec(&second).unwrap());
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert_eq!(
        claims(old.credentials[&id].token().await.unwrap().expose())["iss"],
        first["client_email"]
    );
    assert_eq!(
        claims(
            store.snapshot().credentials[&id]
                .token()
                .await
                .unwrap()
                .expose()
        )["iss"],
        second["client_email"]
    );
}
