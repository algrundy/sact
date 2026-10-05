use anyhow::Context;
use clap::{Parser, Subcommand};
use sact_runtime::{
    BootstrapOptions, CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR, ConnectionRequirement,
    MountedToken, PostgresConnection, ResourceKind, RuntimePaths,
};
use std::{path::PathBuf, sync::Arc};
use vtransform::{
    app::TransformApplication,
    auth::MountedAuthenticator,
    config::TransformSettings,
    definition::PinnedDefinition,
    registry::{PgCatalog, PollOutcome, TransformRegistry},
};

#[derive(Parser)]
#[command(name = "vtransform", about = "Versioned transform service scaffold")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct Paths {
    #[arg(long, default_value = CONTAINER_CONFIG_PATH)]
    config: PathBuf,
    #[arg(long, default_value = CONTAINER_RESOURCE_DIR)]
    resources: PathBuf,
}

#[derive(Subcommand)]
enum Command {
    /// Validate and print a JSON definition's BLAKE3 digest.
    CheckDefinition { file: PathBuf },
    /// Validate service config and resource identities. Does not connect.
    CheckConfig {
        #[command(flatten)]
        paths: Paths,
    },
    /// Run health/info/invocation HTTP endpoints. Execution currently returns 501.
    Serve {
        #[command(flatten)]
        paths: Paths,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match Cli::parse().command {
        Command::CheckDefinition { file } => {
            let bytes = tokio::fs::read(file).await?;
            let verified = PinnedDefinition::parse(&bytes)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "id": verified.definition.id, "revision": verified.definition.revision,
                    "digest": verified.digest.hex()
                }))?
            );
        }
        Command::CheckConfig { paths } => {
            let (config, resources) = sact_runtime::load::<TransformSettings>(
                &RuntimePaths::new(paths.config, paths.resources),
                true,
            )
            .await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "configuration": sact_runtime::report(&config, &resources),
                    "catalog_namespaces": config.service.namespaces(),
                }))?
            );
        }
        Command::Serve { paths } => {
            let bootstrap = sact_runtime::bootstrap::<TransformSettings>(
                &RuntimePaths::new(paths.config, paths.resources),
                BootstrapOptions::default(),
            )
            .await?;
            let settings = bootstrap.config.service.clone();
            let catalog_id = &settings.catalog.postgres_connection_id;
            let connection: PostgresConnection = bootstrap
                .resources
                .resolve(&ConnectionRequirement::new(
                    catalog_id,
                    ResourceKind::Postgres,
                ))?
                .parse()?;
            let catalog = Arc::new(PgCatalog::connect_lazy(&connection, catalog_id)?);
            let registry = Arc::new(TransformRegistry::new(&settings, catalog));
            // An unreachable catalog at boot leaves the service unready rather
            // than crash-looping; the poller keeps trying.
            match registry.poll().await {
                Ok(PollOutcome::Loaded { definitions }) => {
                    tracing::info!(definitions, "transform catalog snapshot loaded")
                }
                Ok(PollOutcome::Unchanged) => {}
                Err(error) => tracing::warn!(%error, "initial transform catalog load failed"),
            }
            let poller = registry.spawn_polling(settings.catalog.poll_interval());
            let auth = Arc::new(MountedAuthenticator::new(
                MountedToken::load_from_environment().await?,
                bootstrap.config.deployment_id,
            ));
            let app = Arc::new(TransformApplication::new(
                bootstrap.runtime.clone(),
                settings,
                auth,
                registry,
            ));
            let served = sact_runtime::serve(
                bootstrap.runtime,
                vtransform::http::router(app.clone()),
                app,
            )
            .await;
            poller.abort();
            served.context("vtransform service failed")?;
        }
    }
    Ok(())
}
