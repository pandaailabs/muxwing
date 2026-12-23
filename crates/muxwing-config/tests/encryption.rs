use muxwing_config::{
    Config, ConfigCompiler, ConfigStore, Snapshot,
    credentials::CloudflareAccess,
    encryption::{Binding, Field, Keyring, Scope, generate},
};
use muxwing_core::{
    credentials::SecretRef,
    domain::{AccountId, DeploymentId},
    providers::Operation,
};
use std::sync::Arc;

fn fixture() -> (Config, ConfigCompiler, String) {
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("test-caller".into());
    config.accounts.values_mut().next().unwrap().credential = SecretRef::Inline("before".into());
    config.providers.values_mut().next().unwrap().base_url =
        "https://example.org/v1".parse().unwrap();
    let (private, public) = generate();
    let keys = serde_json::json!({"one": &*private}).to_string();
    let compiler =
        ConfigCompiler::default().with_keyring(Keyring::parse(Scope::default(), &keys).unwrap());
    (config, compiler, public)
}
fn seal(config: &Config, public: &str, field: Field, value: &str, version: u64) -> SecretRef {
    let (id, account) = config.accounts.first_key_value().unwrap();
    Binding {
        scope: &Scope::default(),
        account: id,
        provider: &account.provider,
        target: &config.providers[&account.provider],
        field,
    }
    .seal(public, "one", version, value.as_bytes())
    .unwrap()
}
fn update(store: &ConfigStore, config: &Config, compiler: &ConfigCompiler) -> anyhow::Result<()> {
    store.replace_yaml(&serde_yaml_ng::to_string(config)?, compiler)
}

#[test]
fn switching_to_strict_rejects_the_whole_plaintext_revision_even_if_disabled() {
    let (mut config, compiler, public) = fixture();
    assert!(!config.credential_encryption.require_encrypted);
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let original = store.snapshot();
    config.credential_encryption.require_encrypted = true;
    assert!(update(&store, &config, &compiler).is_err());
    let mut disabled = config.accounts.values().next().unwrap().clone();
    disabled.enabled = false;
    let cipher = seal(&config, &public, Field::Credential, "test-key", 1);
    config.accounts.values_mut().next().unwrap().credential = cipher;
    config
        .accounts
        .insert(AccountId("disabled".into()), disabled);
    assert!(update(&store, &config, &compiler).is_err());
    assert!(Arc::ptr_eq(&original, &store.snapshot()));
    config.accounts.remove(&AccountId("disabled".into()));
    update(&store, &config, &compiler).unwrap();
    assert!(
        store
            .snapshot()
            .config
            .credential_encryption
            .require_encrypted
    );
    config.credential_encryption.require_encrypted = false;
    update(&store, &config, &compiler).unwrap();
    assert!(
        !store
            .snapshot()
            .config
            .credential_encryption
            .require_encrypted
    );
}

#[test]
fn credentials_are_bound_to_key_version_field_endpoint_and_account_in_both_modes() {
    let (mut config, compiler, public) = fixture();
    let cipher = seal(
        &config,
        &public,
        Field::Credential,
        "never-log-test-credential",
        1,
    );
    config.accounts.values_mut().next().unwrap().credential = cipher;
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let original = store.snapshot();
    let serialized = serde_yaml_ng::to_string(&original.config).unwrap();
    assert!(serialized.contains("hpke1."));
    assert!(!serialized.contains("never-log-test-credential"));
    assert!(!format!("{:?}", original.config).contains("hpke1."));
    let (_, wrong_ring, _) = fixture();
    assert!(update(&store, &config, &wrong_ring).is_err());
    assert!(update(&store, &config, &ConfigCompiler::default()).is_err());
    for strict in [false, true] {
        config.credential_encryption.require_encrypted = strict;
        for case in 0..7 {
            let mut bad = config.clone();
            let account = bad.accounts.values_mut().next().unwrap();
            let SecretRef::Encrypted(s) = &mut account.credential else {
                unreachable!()
            };
            match case {
                0 => s.value.push('A'),
                1 => s.kid = "missing".into(),
                2 => s.credential_version += 1,
                3 => {
                    bad.providers.values_mut().next().unwrap().base_url =
                        "https://changed.example/v1".parse().unwrap()
                }
                4 => {
                    account.credential = seal(
                        &config,
                        &public,
                        Field::ClientSecret,
                        "never-log-test-credential",
                        1,
                    )
                }
                5 => {
                    let mut other = account.clone();
                    other.enabled = false;
                    bad.accounts.insert(AccountId("other".into()), other);
                }
                _ => {
                    let mut endpoint = bad.providers.values_mut().next().unwrap().clone();
                    endpoint.endpoints.insert(
                        Operation::Chat,
                        muxwing_config::ProviderEndpoint {
                            base_url: "https://changed.example/v1".parse().unwrap(),
                            discovery: None,
                        },
                    );
                    *bad.providers.values_mut().next().unwrap() = endpoint;
                }
            }
            let error = update(&store, &bad, &compiler).unwrap_err();
            let diagnostic = format!("{error:?}");
            assert!(
                !diagnostic.contains("hpke1.") && !diagnostic.contains("never-log-test-credential")
            );
            assert!(Arc::ptr_eq(&original, &store.snapshot()));
        }
    }
}

#[test]
fn cloudflare_pair_is_checked_and_scoped() {
    let (mut config, compiler, public) = fixture();
    config.credential_encryption.require_encrypted = true;
    let cred = seal(&config, &public, Field::Credential, "provider", 1);
    let cf = CloudflareAccess {
        client_id: seal(&config, &public, Field::ClientId, "cf-id", 1),
        client_secret: seal(&config, &public, Field::ClientSecret, "cf-secret", 1),
    };
    let account = config.accounts.values_mut().next().unwrap();
    account.credential = cred;
    account.cloudflare_access = Some(cf);
    let snapshot = Snapshot::compile(config.clone(), &compiler).unwrap();
    let prepared = snapshot.credentials.values().next().unwrap();
    let headers = prepared
        .headers_for(&"https://example.org/v1".parse().unwrap())
        .unwrap();
    assert_eq!(headers["cf-access-client-id"], "cf-id");
    assert_eq!(headers["cf-access-client-secret"], "cf-secret");
    assert!(headers["cf-access-client-secret"].is_sensitive());
    assert!(
        prepared
            .headers_for(&"https://other.example/v1".parse().unwrap())
            .is_none()
    );
    let cf = config
        .accounts
        .values_mut()
        .next()
        .unwrap()
        .cloudflare_access
        .as_mut()
        .unwrap();
    cf.client_id = SecretRef::Inline("cf-id".into());
    assert!(Snapshot::compile(config, &compiler).is_err());
}

#[test]
fn rewrap_preserves_health_and_target_bindings_and_rotation_only_changes_health() {
    let (mut config, _, public) = fixture();
    let id = DeploymentId("mock-chat".into());
    let mut bindings = |version, value| {
        let cipher = seal(&config, &public, Field::Credential, value, version);
        config.accounts.values_mut().next().unwrap().credential = cipher;
        (
            config.circuit_binding(&id, Operation::Chat).unwrap(),
            config.target_binding(&id, Operation::Chat).unwrap(),
        )
    };
    let first = bindings(1, "provider");
    assert_eq!(first, bindings(1, "provider"));
    let second = bindings(2, "new-provider");
    assert_ne!(first.0, second.0);
    assert_eq!(first.1, second.1);
}

#[test]
fn invalid_policy_and_keyring_are_rejected_without_private_material_in_errors() {
    for bad in ["{}", "invalid", r#"{"one":"fixture-invalid-key"}"#] {
        let error = Keyring::parse(Scope::default(), bad).err().unwrap();
        assert!(!format!("{error:?}").contains("fixture-invalid-key"));
    }
    for bad in [
        "require_encrypted: wrong",
        "require_encryped: true",
        "{}",
        "require_encrypted: null",
    ] {
        assert!(
            serde_yaml_ng::from_str::<muxwing_config::encryption::CredentialEncryption>(bad)
                .is_err()
        );
    }
    let (mut config, compiler, _) = fixture();
    config.accounts.values_mut().next().unwrap().credential =
        SecretRef::Env(muxwing_config::encryption::KEYRING_ENV.into());
    assert!(Snapshot::compile(config, &compiler).is_err());
}

#[test]
fn public_keys_are_checked_on_startup_reload_and_offline_sealing() {
    let (mut config, _, _) = fixture();
    let id = AccountId("mock-account".into());
    let (private, public) = generate();
    let ring = Keyring::parse(
        Scope::default(),
        &serde_json::json!({"one": &*private}).to_string(),
    )
    .unwrap();
    let fingerprint = ring.public_key_fingerprints().unwrap()["one"].clone();
    let encrypted = ring
        .migrate_field(&config, &id, Field::Credential, "one")
        .unwrap();
    config.accounts.get_mut(&id).unwrap().credential = encrypted;
    let policy = &mut config.credential_encryption;
    policy.require_encrypted = true;
    assert!(policy.sealing_key("one", Some(&public), None).is_ok());
    policy.public_keys.insert("one".into(), public.clone());
    assert_eq!(
        policy.sealing_key("one", None, Some(&fingerprint)).unwrap(),
        public
    );
    assert!(policy.sealing_key("one", None, None).is_err());
    assert!(policy.sealing_key("other", Some(&public), None).is_err());
    assert!(policy.sealing_key("one", None, Some("wrong")).is_err());
    let (_, unrelated) = generate();
    assert!(policy.sealing_key("one", Some(&unrelated), None).is_err());
    let mut mismatch = config.clone();
    mismatch
        .credential_encryption
        .public_keys
        .insert("one".into(), unrelated);
    assert!(
        ring.migrate_field(&mismatch, &id, Field::Credential, "one")
            .is_err()
    );
    let compiler = ConfigCompiler::default().with_keyring(ring);
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let last_good = store.snapshot();
    assert!(update(&store, &mismatch, &compiler).is_err());
    assert!(Arc::ptr_eq(&last_good, &store.snapshot()));
    config
        .credential_encryption
        .public_keys
        .insert("missing".into(), public);
    assert!(Snapshot::compile(config, &compiler).is_err());
}

#[test]
fn migrate_and_rewrap_enforce_namespace_and_dual_key_window() {
    let (mut config, _, _) = fixture();
    let id = AccountId("mock-account".into());
    let (first, _) = generate();
    let (next, _) = generate();
    let keys = serde_json::json!({"old": &*first,"new": &*next}).to_string();
    let ring = Keyring::parse(Scope::default(), &keys).unwrap();
    let old = ring
        .migrate_field(&config, &id, Field::Credential, "old")
        .unwrap();
    config.accounts.get_mut(&id).unwrap().credential = old;
    config.credential_encryption.require_encrypted = true;
    let old_revision = config.clone();
    let replacement = ring
        .migrate_field(&config, &id, Field::Credential, "new")
        .unwrap();
    config.accounts.get_mut(&id).unwrap().credential = replacement;
    let compiler = ConfigCompiler::default().with_keyring(ring);
    let previous = Snapshot::compile(old_revision.clone(), &compiler).unwrap();
    let new = Snapshot::compile(config.clone(), &compiler).unwrap();
    assert_eq!(previous.circuit_bindings, new.circuit_bindings);
    let next_only = Keyring::parse(
        Scope::default(),
        &serde_json::json!({"new":&*next}).to_string(),
    )
    .unwrap();
    let compiler = ConfigCompiler::default().with_keyring(next_only);
    assert!(Snapshot::compile(old_revision, &compiler).is_err());
    assert!(Snapshot::compile(config.clone(), &compiler).is_ok());
    for scope in [
        Scope::new("other", "DEFAULT_GROUP", "muxwing.yaml"),
        Scope::new("local", "other", "muxwing.yaml"),
        Scope::new("local", "DEFAULT_GROUP", "other.yaml"),
    ] {
        let compiler =
            ConfigCompiler::default().with_keyring(Keyring::parse(scope, &keys).unwrap());
        assert!(Snapshot::compile(config.clone(), &compiler).is_err());
    }
}
