use std::{path::PathBuf, sync::Arc};

use clap::{Parser, Subcommand};
use sact_runtime::{
    BootstrapOptions, CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR, MinioConnection, RuntimePaths,
    ServiceRuntime, ServiceSettings,
};
use vwriter::{
    MinioUploadBackend, MountedTokenAuthenticator, PlanAuthorizer, TracingAuditRecorder,
    WriterApplication, WriterSettings,
    config::{WriterConfig, plan},
};

#[derive(Debug, Parser)]
#[command(
    name = "vwriter",
    version,
    about = "Policy-gated object and batch writer for Valle"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Args)]
struct Paths {
    /// Service configuration. Valled mounts this inside the container; locally
    /// it is ./runners/vwriter/config.json.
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
        sact_runtime::load::<WriterSettings>(&paths.runtime_paths(), !paths.allow_unused_resources)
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
    let bootstrap = sact_runtime::bootstrap::<WriterSettings>(
        &paths.runtime_paths(),
        BootstrapOptions {
            strict_resources: !paths.allow_unused_resources,
            ..BootstrapOptions::default()
        },
    )
    .await?;

    verify_resources(&bootstrap.config, &bootstrap.resources)?;
    let writer_plan = Arc::new(plan(&bootstrap.config));
    writer_plan.validate()?;

    let runtime: Arc<ServiceRuntime> = bootstrap.runtime.clone();
    let mut application = WriterApplication::new(
        runtime.clone(),
        writer_plan.clone(),
        Arc::new(authenticator(&bootstrap.config).await?),
        Arc::new(PlanAuthorizer::new(writer_plan.clone())),
        Arc::new(TracingAuditRecorder),
    );
    if let Some(upload) = &writer_plan.upload {
        let requirement = upload.connection();
        let resource = bootstrap.resources.resolve(&requirement)?;
        let connection: MinioConnection = resource.parse()?;
        application = application.with_upload_backend(Arc::new(MinioUploadBackend::new(
            &connection,
            upload.clone(),
            writer_plan.deployment_id,
        )?));
    }
    let application = Arc::new(application);

    let probe = application.readiness_probe();
    sact_runtime::serve(runtime, vwriter::http::router(application), probe).await?;
    Ok(())
}

/// Loads the bearer token Valled mounted beside this service.
///
/// A service that cannot read its token refuses to start. `check-config` never
/// calls this: validating a revision must not require the runtime Secret that
/// only the running pod has.
async fn authenticator(config: &WriterConfig) -> anyhow::Result<MountedTokenAuthenticator> {
    Ok(MountedTokenAuthenticator::load_from_environment(config.deployment_id).await?)
}

/// Parses and checks every mounted resource this configuration refers to.
///
/// Doing it at startup — not on first use — is what turns a mistyped endpoint
/// or a missing key into a failed revision rather than a failed upload.
fn verify_resources(
    config: &WriterConfig,
    resources: &sact_runtime::ResourceSet,
) -> anyhow::Result<()> {
    for requirement in config.service.required_connections() {
        let resource = resources.resolve(&requirement)?;
        if requirement.kind == sact_runtime::ResourceKind::Minio {
            let connection: MinioConnection = resource.parse()?;
            connection.validate(&requirement.connection_id)?;
        }
    }
    Ok(())
}
