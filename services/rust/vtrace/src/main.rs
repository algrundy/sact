use std::{path::PathBuf, sync::Arc};

use clap::{Parser, Subcommand};
use sact_runtime::{
    BootstrapOptions, CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR, ClickhouseConnection,
    ResourceKind, RuntimePaths, ServiceRuntime, ServiceSettings, SolanaRpcConnection,
};
use vtrace::{
    DirectClickhouseSink, FixedRegistry, MountedTokenAuthenticator, PlanAuthorizer, RpcDataSource,
    RpcSettings, SinkTarget, SourceSelector, TraceApplication, TracerSettings,
    TracingAuditRecorder,
    config::{TracerConfig, plan},
};

#[derive(Debug, Parser)]
#[command(
    name = "vtrace",
    version,
    about = "Solana transaction extraction for Valle"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Args)]
struct Paths {
    /// Service configuration. Valled mounts this inside the container; locally
    /// it is ./runners/vtrace/config.json.
    #[arg(long, default_value = CONTAINER_CONFIG_PATH)]
    config: PathBuf,
    /// Directory of mounted resource files. Never a file, and never referenced
    /// from a request.
    #[arg(long, default_value = CONTAINER_RESOURCE_DIR)]
    resources: PathBuf,
    /// Permit resource files that this configuration does not use. Off by
    /// default: an unused credential is usually a deployment mistake.
    #[arg(long)]
    allow_unused_resources: bool,
}

impl Paths {
    fn runtime_paths(&self) -> RuntimePaths {
        RuntimePaths::new(self.config.clone(), self.resources.clone())
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Validate the configuration and resolve every resource, then exit.
    CheckConfig {
        #[command(flatten)]
        paths: Paths,
    },
    /// Run the service until SIGTERM or Ctrl-C, then drain.
    Serve {
        #[command(flatten)]
        paths: Paths,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match Cli::parse().command {
        Command::CheckConfig { paths } => check_config(&paths).await,
        Command::Serve { paths } => serve(&paths).await,
    }
}

async fn check_config(paths: &Paths) -> anyhow::Result<()> {
    let (config, resources) =
        sact_runtime::load::<TracerSettings>(&paths.runtime_paths(), !paths.allow_unused_resources)
            .await?;
    verify_resources(&config, &resources)?;
    plan(&config).validate()?;

    // The report restates the configuration and names the resources that
    // resolved. It never contains a resource body.
    println!(
        "{}",
        serde_json::to_string_pretty(&sact_runtime::report(&config, &resources))?
    );
    Ok(())
}

async fn serve(paths: &Paths) -> anyhow::Result<()> {
    let bootstrap = sact_runtime::bootstrap::<TracerSettings>(
        &paths.runtime_paths(),
        BootstrapOptions {
            strict_resources: !paths.allow_unused_resources,
            ..BootstrapOptions::default()
        },
    )
    .await?;

    verify_resources(&bootstrap.config, &bootstrap.resources)?;
    let trace_plan = Arc::new(plan(&bootstrap.config));
    trace_plan.validate()?;

    // One source and one sink, resolved from the single binding this build
    // supports. A deployment with several distinct sources wants a registry
    // keyed by selector; until there is a second source kind, a registry that
    // could hold one would be scaffolding rather than structure.
    let binding = trace_plan
        .bindings
        .values()
        .next()
        .ok_or_else(|| anyhow::anyhow!("the trace plan has no binding"))?;
    anyhow::ensure!(
        trace_plan.bindings.len() == 1,
        "this build serves exactly one binding; {} are configured",
        trace_plan.bindings.len()
    );

    let source = {
        let SourceSelector::Rpc {
            commitment,
            page_size,
            concurrency,
            max_supported_transaction_version,
            ..
        } = &binding.source;
        let resource = bootstrap.resources.resolve(&binding.source.connection())?;
        let connection: SolanaRpcConnection = resource.parse()?;
        Arc::new(RpcDataSource::new(
            &connection,
            commitment,
            RpcSettings {
                page_size: *page_size,
                concurrency: *concurrency,
                max_supported_transaction_version: *max_supported_transaction_version,
                ..RpcSettings::default()
            },
        )?)
    };

    let sink = {
        let SinkTarget::Clickhouse {
            database, table, ..
        } = &binding.sink;
        let resource = bootstrap.resources.resolve(&binding.sink.connection())?;
        let connection: ClickhouseConnection = resource.parse()?;
        Arc::new(DirectClickhouseSink::<vtrace::Fact>::new(&connection, database, table)?)
    };

    let runtime: Arc<ServiceRuntime> = bootstrap.runtime.clone();
    let application = Arc::new(
        TraceApplication::new(
            runtime.clone(),
            trace_plan.clone(),
            Arc::new(authenticator(&bootstrap.config).await?),
            Arc::new(PlanAuthorizer::new(trace_plan)),
            Arc::new(TracingAuditRecorder),
        )
        .with_adapters(
            Arc::new(FixedRegistry::new(source)),
            Arc::new(FixedRegistry::new(sink)),
        ),
    );

    let probe = application.readiness_probe();
    sact_runtime::serve(runtime, vtrace::http::router(application), probe).await?;
    Ok(())
}

/// Loads the bearer token Valled mounted beside this service.
///
/// A service that cannot read its token refuses to start. `check-config` never
/// calls this: validating a revision must not require the runtime secret that
/// only the running pod has.
async fn authenticator(config: &TracerConfig) -> anyhow::Result<MountedTokenAuthenticator> {
    Ok(MountedTokenAuthenticator::load_from_environment(config.deployment_id).await?)
}

/// Parses and checks every mounted resource this configuration refers to.
///
/// Doing it at startup — not on first use — is what turns a mistyped endpoint
/// or a missing key into a failed revision rather than a failed trace.
fn verify_resources(
    config: &TracerConfig,
    resources: &sact_runtime::ResourceSet,
) -> anyhow::Result<()> {
    for requirement in config.service.required_connections() {
        let resource = resources.resolve(&requirement)?;
        match requirement.kind {
            ResourceKind::SolanaRpc => {
                let connection: SolanaRpcConnection = resource.parse()?;
                connection.validate(&requirement.connection_id)?;
            }
            ResourceKind::Clickhouse => {
                let connection: ClickhouseConnection = resource.parse()?;
                connection.validate(&requirement.connection_id)?;
            }
            _ => {}
        }
    }
    Ok(())
}
