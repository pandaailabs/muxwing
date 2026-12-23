use anyhow::{Result, anyhow};
use clap::Parser;
use muxwing_config::{ConfigCompiler, ConfigStore, credentials::LocalCredentials};
use muxwing_core::{control::ControlStatus, runtime::RuntimeRole};
use muxwing_gateway::{
    execution::ExecutionEngine,
    gateway::Gateway,
    handlers,
    metrics::{Metrics, ObservedUsageSink},
    routes::RouteBuilder,
    routing::{AccountPool, PolicyRegistry, register_builtin_policies},
};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use pingora::{
    prelude::*,
    server::{RunArgs, configuration::ServerConf},
};
use std::{path::PathBuf, sync::Arc, time::Duration};

mod config;
mod logging;
mod runtime;
mod shutdown;
mod usage;

#[derive(Parser)]
#[command(version, about = "Muxwing standalone model gateway")]
struct Args {
    #[arg(short, long, default_value = "muxwing.yaml")]
    config: PathBuf,
    /// Validate configuration and credentials without opening any listeners.
    #[arg(long)]
    check: bool,
    /// Override the YAML listen address for this process.
    #[arg(long)]
    listen: Option<std::net::SocketAddr>,
    /// Directory for caller-owned video state. Created on first video operation.
    #[arg(long, default_value = ".muxwing")]
    state_dir: PathBuf,
    /// Caller ID allowed to read internal metrics and diagnostics. Disabled by default.
    #[arg(long)]
    operator: Option<String>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let text = config::read(&args.config)?;
    let cfg = config::parse(&text)?;
    cfg.runtime.validate()?;
    let background = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.runtime.control_threads)
        .enable_all()
        .build()?;
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry)?;
    let providers = Arc::new(registry);
    let keys = muxwing_config::encryption::Keyring::from_environment(None)
        .map_err(|_| anyhow!("invalid credential keyring"))?;
    let compiler = Arc::new(
        ConfigCompiler::new(providers.clone())
            .with_keyring(keys)
            .with_adapters(providers.clone()),
    );
    let snapshot = {
        let _scope = background.enter();
        config::initial(cfg, &compiler)?
    };
    let shared = &snapshot.config.shared_state;
    #[cfg(feature = "redis")]
    let state = if let Some(reference) = &shared.redis_url {
        use muxwing_core::credentials::CredentialResolver;
        let secret = LocalCredentials
            .resolve(reference)
            .map_err(|_| anyhow!("shared state credential unavailable"))?;
        muxwing_state::Store::new(secret.expose(), shared)?
    } else {
        muxwing_state::Store::local(args.state_dir.join("videos.sqlite"), shared)?
    };
    #[cfg(not(feature = "redis"))]
    let state = muxwing_state::Store::local(args.state_dir.join("videos.sqlite"), shared)?;
    if args.check {
        println!("configuration valid");
        return Ok(());
    }
    muxwing_state::install(state)?;
    let config = Arc::new(ConfigStore::new(snapshot));
    let startup = config.startup();
    let listen = args
        .listen
        .map(|addr| addr.to_string())
        .unwrap_or_else(|| startup.runtime.listen.clone());
    let logs = logging::Logging::init(&startup.logging)?;
    let control = Arc::new(ControlStatus::default());
    control
        .runtimes
        .declare_expected_roles(&[RuntimeRole::Control, RuntimeRole::Proxy]);
    runtime::register(&control, RuntimeRole::Control, background.handle().clone());
    let mut server = Server::new(None)?;
    server.configuration = Arc::new(ServerConf {
        threads: startup.runtime.threads,
        grace_period_seconds: Some(1),
        graceful_shutdown_timeout_seconds: Some(5),
        ..Default::default()
    });
    server.bootstrap();
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies)?;
    let accounts = AccountPool::new(Arc::new(policies));
    let usage = Arc::new(usage::LocalUsage::default());
    let metrics = Metrics::with_logging(
        config.clone(),
        control.clone(),
        usage.clone(),
        logs.metrics.clone(),
    );
    let observed = Arc::new(ObservedUsageSink::new(usage.clone(), metrics.clone()));
    let engine = Arc::new(ExecutionEngine::new(
        config.clone(),
        observed,
        providers,
        accounts,
    ));
    let mut routes = RouteBuilder::default();
    handlers::health::register(&mut routes, control.clone());
    if args.operator.is_some() {
        handlers::internal::register(&mut routes, usage, control.clone());
        handlers::internal::register_metrics(&mut routes, metrics.clone());
    }
    handlers::models::register(&mut routes);
    handlers::realtime::register(&mut routes, engine.clone());
    handlers::videos::register(&mut routes, engine.clone());
    handlers::inference::register(&mut routes, engine);
    let gateway = Gateway::new(config.clone(), control.clone(), routes.build()?)
        .with_metrics(metrics)
        .with_operator(args.operator);
    let mut service = http_proxy_service(&server.configuration, gateway);
    service.add_tcp(&listen);
    server.add_service(runtime::ObservedService::new(
        service,
        RuntimeRole::Proxy,
        control.clone(),
    ));
    {
        let _scope = background.enter();
        config::watch(
            args.config,
            &text,
            config.clone(),
            compiler,
            control.clone(),
        );
    }
    tracing::info!(%listen,"starting Muxwing");
    let shutdown = shutdown::Shutdown {
        control,
        timeout: Duration::from_millis(startup.runtime.shutdown_drain_timeout_ms),
    };
    server.run(RunArgs {
        shutdown_signal: Box::new(shutdown),
    });
    Ok(())
}
