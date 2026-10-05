use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use sact_runtime::{
    BootstrapOptions, CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR, MinioConnection, MountedToken,
    RuntimePaths,
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use vner::{
    app::NerApplication,
    assets::{DEFAULT_MODELS_DIR, model_digest, verify_model},
    config::{NerConfig, NerSettings},
    engine::ExtractionEngine,
    http,
    model::onnx::{OnnxNerBackend, OnnxNerConfig},
    store::MinioArtifactStore,
    types::ExtractionInput,
};

#[derive(Parser)]
#[command(
    name = "vner",
    about = "Source-backed ONNX named-entity recognition service"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(clap::Args)]
struct Paths {
    #[arg(long, default_value=CONTAINER_CONFIG_PATH)]
    config: PathBuf,
    #[arg(long, default_value=CONTAINER_RESOURCE_DIR)]
    resources: PathBuf,
    #[arg(long, default_value=DEFAULT_MODELS_DIR)]
    models: PathBuf,
}
#[derive(Subcommand)]
enum Command {
    CheckConfig {
        #[command(flatten)]
        paths: Paths,
    },
    Serve {
        #[command(flatten)]
        paths: Paths,
    },
    InspectModel {
        #[arg(long)]
        dir: PathBuf,
    },
    Extract {
        file: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        binding: String,
        #[arg(long, default_value=DEFAULT_MODELS_DIR)]
        models: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match Cli::parse().command {
        Command::CheckConfig { paths } => check_config(&paths).await,
        Command::Serve { paths } => serve(&paths).await,
        Command::InspectModel { dir } => {
            println!("{}", model_digest(&dir)?);
            Ok(())
        }
        Command::Extract {
            file,
            config,
            binding,
            models,
            output,
        } => extract(&file, &config, &binding, &models, &output).await,
    }
}
async fn check_config(paths: &Paths) -> Result<()> {
    let (config, resources) = sact_runtime::load::<NerSettings>(
        &RuntimePaths::new(&paths.config, &paths.resources),
        true,
    )
    .await?;
    for binding in config.service.bindings.values() {
        verify_model(&paths.models, &binding.model)?;
        for scope in [&binding.input, &binding.output] {
            let connection: MinioConnection = resources
                .resolve(&sact_runtime::ConnectionRequirement::new(
                    &scope.connection_id,
                    sact_runtime::ResourceKind::Minio,
                ))?
                .parse()?;
            connection.validate(&scope.connection_id)?;
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&sact_runtime::report(&config, &resources))?
    );
    Ok(())
}
async fn serve(paths: &Paths) -> Result<()> {
    let bootstrap = sact_runtime::bootstrap::<NerSettings>(
        &RuntimePaths::new(&paths.config, &paths.resources),
        BootstrapOptions::default(),
    )
    .await?;
    let token = MountedToken::load_from_environment().await?;
    let mut application = NerApplication::new(
        bootstrap.runtime.clone(),
        bootstrap.config.service.clone(),
        token,
    );
    for (id, binding) in &bootstrap.config.service.bindings {
        let model_dir = verify_model(&paths.models, &binding.model)?;
        let backend = Arc::new(OnnxNerBackend::new(OnnxNerConfig {
            model_dir,
            max_length: binding.model.max_tokens,
            score_threshold: binding.model.score_threshold,
        })?);
        let revision = format!(
            "{}:{}:{}",
            binding.model.id, binding.model.revision, binding.model.digest_blake3
        );
        let engine = Arc::new(ExtractionEngine::new(
            backend,
            revision,
            binding.limits.clone(),
        ));
        let input: MinioConnection = bootstrap
            .resources
            .resolve(&sact_runtime::ConnectionRequirement::new(
                &binding.input.connection_id,
                sact_runtime::ResourceKind::Minio,
            ))?
            .parse()?;
        let output: MinioConnection = bootstrap
            .resources
            .resolve(&sact_runtime::ConnectionRequirement::new(
                &binding.output.connection_id,
                sact_runtime::ResourceKind::Minio,
            ))?
            .parse()?;
        let store = Arc::new(MinioArtifactStore::new(binding, &input, &output)?);
        application = application.with_binding(id, engine, store)?;
    }
    let application = Arc::new(application);
    sact_runtime::serve(
        bootstrap.runtime,
        http::router(application.clone()),
        application,
    )
    .await?;
    Ok(())
}
async fn extract(
    file: &Path,
    config_path: &Path,
    binding_id: &str,
    models: &Path,
    output: &Path,
) -> Result<()> {
    let config = NerConfig::load(config_path).await?;
    let binding = config
        .service
        .bindings
        .get(binding_id)
        .context("unknown NER binding")?;
    let model_dir = verify_model(models, &binding.model)?;
    let backend = Arc::new(OnnxNerBackend::new(OnnxNerConfig {
        model_dir,
        max_length: binding.model.max_tokens,
        score_threshold: binding.model.score_threshold,
    })?);
    let revision = format!(
        "{}:{}:{}",
        binding.model.id, binding.model.revision, binding.model.digest_blake3
    );
    let engine = ExtractionEngine::new(backend, revision, binding.limits.clone());
    let metadata = tokio::fs::metadata(file).await?;
    ensure!(
        metadata.is_file() && metadata.len() <= binding.limits.maximum_input_bytes,
        "input exceeds binding byte limit"
    );
    let bytes = tokio::fs::read(file).await?;
    let input: ExtractionInput = serde_json::from_slice(&bytes)?;
    let rows = engine.extract(input).await?;
    let encoded = serde_json::to_vec_pretty(&rows)?;
    ensure!(
        encoded.len() as u64 <= binding.limits.maximum_output_bytes,
        "output exceeds binding byte limit"
    );
    let mut writer = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output)
        .await?;
    use tokio::io::AsyncWriteExt;
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}
