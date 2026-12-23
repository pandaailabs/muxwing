//! Reopen by path to handle both in-place edits and directory entry replacement.
use anyhow::{Result, anyhow, ensure};
use muxwing_config::{Config, ConfigCompiler, ConfigStore, Snapshot};
use muxwing_core::control::ControlStatus;
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

const MAX_CONFIG: u64 = 8 * 1024 * 1024;
pub fn read(path: &Path) -> Result<String> {
    let mut text = String::new();
    let file = std::fs::File::open(path).map_err(|_| anyhow!("configuration file unavailable"))?;
    ensure!(
        file.metadata()?.is_file(),
        "configuration must be a regular file"
    );
    file.take(MAX_CONFIG + 1)
        .read_to_string(&mut text)
        .map_err(|_| anyhow!("configuration read failed"))?;
    ensure!(
        (text.len() as u64) <= MAX_CONFIG,
        "configuration exceeds 8 MiB"
    );
    Ok(text)
}

// Parser and adapter errors can include values supplied by the operator.
// Report coordinates and a known field, never a snippet or arbitrary key.
pub fn parse(text: &str) -> Result<Config> {
    serde_yaml_ng::from_str(text).map_err(|e| match e.location() {
        Some(loc) => anyhow!(
            "invalid YAML field at line {}, column {}",
            loc.line(),
            loc.column()
        ),
        None => anyhow!("invalid YAML document"),
    })
}

fn validation(e: anyhow::Error) -> anyhow::Error {
    let message = e.to_string();
    for section in [
        "revision",
        "max_attempts",
        "total_timeout_ms",
        "priority",
        "max_concurrency",
        "capacity",
        "weight",
        "credential",
        "token",
        "caller",
        "provider",
        "account",
        "deployment",
        "model",
        "routing",
        "logging",
        "limits",
        "timeout",
        "runtime",
        "videos",
        "media",
        "usage",
        "retry",
    ] {
        if message.contains(section) {
            return anyhow!("invalid configuration field ({section})");
        }
    }
    anyhow!("configuration failed validation")
}

pub fn initial(cfg: Config, compiler: &ConfigCompiler) -> Result<Snapshot> {
    let snapshot = Snapshot::compile(cfg, compiler).map_err(validation)?;
    supported(&snapshot)?;
    Ok(snapshot)
}

fn supported(snapshot: &Snapshot) -> Result<()> {
    let cfg = &snapshot.config;
    cfg.runtime.validate().map_err(validation)?;
    cfg.logging.validate().map_err(validation)?;
    crate::logging::filter(&cfg.logging).map_err(|_| anyhow!("invalid logging.level"))?;
    ensure!(
        cfg.runtime.listen.parse::<std::net::SocketAddr>().is_ok(),
        "invalid runtime.listen"
    );
    ensure!(
        snapshot.discovery.is_empty(),
        "provider.discovery is unavailable"
    );
    ensure!(
        !cfg.logging.upstream_requests.enabled,
        "logging.upstream_requests is unavailable"
    );
    ensure!(
        cfg.usage.mysql_url.is_none() && cfg.usage.weekly_tables.is_none(),
        "usage database storage is unavailable"
    );
    #[cfg(not(feature = "redis"))]
    ensure!(
        cfg.shared_state.redis_url.is_none(),
        "shared_state.redis_url requires the redis feature"
    );
    Ok(())
}

fn reload(text: &str, store: &ConfigStore, compiler: &ConfigCompiler) -> Result<()> {
    let cfg = parse(text)?;
    let current = store.snapshot();
    ensure!(
        cfg.runtime == current.config.runtime,
        "runtime changes require restart"
    );
    ensure!(
        cfg.logging == current.config.logging,
        "logging changes require restart"
    );
    ensure!(
        serde_yaml_ng::to_string(&cfg.shared_state)?
            == serde_yaml_ng::to_string(&current.config.shared_state)?,
        "shared_state changes require restart"
    );
    let next = store.prepare_yaml(text, compiler).map_err(validation)?;
    supported(&next)?;
    store.publish(next);
    Ok(())
}

pub fn watch(
    path: PathBuf,
    initial: &str,
    store: Arc<ConfigStore>,
    compiler: Arc<ConfigCompiler>,
    control: Arc<ControlStatus>,
) {
    control.configured.store(true, Ordering::Release);
    let mut seen = Sha256::digest(initial);
    // A blocking control task keeps file I/O and credential compilation off proxy threads.
    tokio::spawn(async move {
        let mut pending = None;
        let mut unreadable = false;
        loop {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let file = path.clone();
            let Ok(Ok(text)) = tokio::task::spawn_blocking(move || read(&file)).await else {
                if !unreadable {
                    tracing::warn!("configuration unreadable, keeping active snapshot");
                    control.errors.fetch_add(1, Ordering::Relaxed);
                    unreadable = true;
                }
                pending = None;
                continue;
            };
            unreadable = false;
            let digest = Sha256::digest(&text);
            if digest == seen {
                pending = None;
                continue;
            }
            // Debounce a truncate/write sequence before compiling a candidate.
            if pending.replace(digest) != Some(digest) {
                continue;
            }
            pending = None;
            seen = digest;
            let config = store.clone();
            let compiler = compiler.clone();
            let result = tokio::task::spawn_blocking(move || reload(&text, &config, &compiler))
                .await
                .unwrap_or_else(|_| Err(anyhow!("configuration worker failed")));
            match result {
                Ok(()) => {
                    control.applied_updates.fetch_add(1, Ordering::Relaxed);
                    control
                        .last_success_ms
                        .store(muxwing_state::now_ms(), Ordering::Relaxed);
                    tracing::info!(revision=%store.snapshot().config.revision,"configuration applied");
                }
                Err(error) => {
                    control.rejected_updates.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(reason=%error,active_revision=%store.snapshot().config.revision,"configuration rejected");
                }
            }
        }
    });
}
