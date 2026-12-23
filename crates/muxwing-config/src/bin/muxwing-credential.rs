//! Offline key provisioning and credential encryption. No plaintext output.
use anyhow::{Result, anyhow, ensure};
use clap::{Args, Parser, Subcommand};
use muxwing_config::{
    Config,
    encryption::{Binding, Field, Keyring, MAX_SECRET_BYTES, Scope, generate, validate_kid},
};
use muxwing_core::domain::AccountId;
use serde_json::json;
use std::{
    fs::OpenOptions,
    io::{IsTerminal, Read, Write},
    path::PathBuf,
};
use zeroize::Zeroizing;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create a private keyring in a NEW file. Only the public key is printed.
    Keygen {
        #[arg(long)]
        kid: String,
        #[arg(long)]
        out: PathBuf,
    },
    /// Read one new credential from redirected stdin. Print an encrypted SecretRef.
    Seal {
        #[command(flatten)]
        target: Target,
        /// Pinned public key, also supported for policies without public_keys.
        #[arg(long, required_unless_present = "public_key_sha256")]
        public_key: Option<String>,
        /// Verify the public key in the policy against the gateway startup fingerprint.
        #[arg(long, required_unless_present = "public_key")]
        public_key_sha256: Option<String>,
        #[arg(long)]
        version: u64,
    },
    /// Migrate one inline field or rewrap it under an installed key. Retains the business version.
    Migrate {
        #[command(flatten)]
        target: Target,
    },
}

#[derive(Args)]
struct Target {
    /// Routing YAML. Use --cache for a validated policy.json instead.
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    cache: bool,
    #[arg(long, env = "MUXWING_CONFIG_NAMESPACE")]
    namespace: String,
    #[arg(long, env = "MUXWING_CONFIG_GROUP", default_value = "DEFAULT_GROUP")]
    group: String,
    #[arg(long, env = "MUXWING_CONFIG_DATA_ID", default_value = "muxwing.yaml")]
    data_id: String,
    #[arg(long)]
    account: String,
    #[arg(long)]
    kid: String,
    #[arg(long, value_enum, default_value = "credential")]
    field: Field,
}

impl Target {
    fn load(&self) -> Result<Config> {
        let raw = Zeroizing::new(std::fs::read_to_string(&self.config)?);
        let invalid = || anyhow!("cannot parse credential target configuration");
        let yaml = if self.cache {
            #[derive(serde::Deserialize)]
            struct Cached {
                yaml: String,
                sha256: String,
            }
            let value: Cached = serde_json::from_str(&raw).map_err(|_| invalid())?;
            use sha2::{Digest, Sha256};
            ensure!(
                format!("{:x}", Sha256::digest(value.yaml.as_bytes())) == value.sha256,
                "invalid cache digest"
            );
            Zeroizing::new(value.yaml)
        } else {
            raw
        };
        serde_yaml_ng::from_str(&yaml).map_err(|_| invalid())
    }
}

fn main() -> Result<()> {
    let result = match Cli::parse().command {
        Command::Keygen { kid, out } => {
            validate_kid(&kid)?;
            let (private, public) = generate();
            let mut opts = OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut file = opts.open(out)?;
            // kid and key are restricted to the URL-safe base64 alphabet.
            writeln!(file, "{{\"{kid}\":\"{}\"}}", private.as_str())?;
            file.sync_all()?;
            println!("{public}");
            return Ok(());
        }
        Command::Seal {
            target,
            public_key,
            public_key_sha256,
            version,
        } => {
            let config = target.load()?;
            let recipient = config.credential_encryption.sealing_key(
                &target.kid,
                public_key.as_deref(),
                public_key_sha256.as_deref(),
            )?;
            let id = AccountId(target.account);
            let account = config
                .accounts
                .get(&id)
                .ok_or_else(|| anyhow!("unknown account"))?;
            let provider = config
                .providers
                .get(&account.provider)
                .ok_or_else(|| anyhow!("unknown provider"))?;
            let binding = Binding {
                scope: &Scope::new(&target.namespace, &target.group, &target.data_id),
                account: &id,
                provider: &account.provider,
                target: provider,
                field: target.field,
            };
            ensure!(
                !std::io::stdin().is_terminal(),
                "provide the credential via redirected stdin"
            );
            let mut input = Zeroizing::new(String::new());
            std::io::stdin()
                .take(MAX_SECRET_BYTES as u64 + 1)
                .read_to_string(&mut input)?;
            ensure!(
                input.len() <= MAX_SECRET_BYTES && !input.trim().is_empty(),
                "invalid credential size"
            );
            binding.seal(recipient, &target.kid, version, input.trim().as_bytes())?
        }
        Command::Migrate { target } => {
            let config = target.load()?;
            let ring = Keyring::from_environment(Some((
                &target.namespace,
                &target.group,
                &target.data_id,
            )))?;
            ring.migrate_field(
                &config,
                &AccountId(target.account),
                target.field,
                &target.kid,
            )?
        }
    };
    ensure!(
        matches!(result, muxwing_core::credentials::SecretRef::Encrypted(_)),
        "expected ciphertext"
    );
    println!("{}", json!(result));
    Ok(())
}
