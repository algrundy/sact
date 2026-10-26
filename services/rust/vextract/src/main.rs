use anyhow::{Context, ensure};
use clap::{Parser, Subcommand};
use sact_runtime::{
    BootstrapOptions, CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR, ConnectionRequirement,
    MinioConnection, MountedToken, ReadinessProbe, ResourceKind, RuntimePaths,
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use valle_core::objects::{ContentDigest, ObjectRef};
use vextract::{
    app::{Adapters, ExtractionApplication, TextAdapters},
    auth::MountedAuthenticator,
    config::{ExtractConfig, ExtractSettings},
    minio::MinioArtifactStore,
    pdf::PdfTextReader,
    rules::RulesExecutor,
    xberg::XbergReader,
};

#[derive(Parser)]
#[command(
    name = "vextract",
    about = "Recipe-driven document extraction with Xberg"
)]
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
    /// Validate recipe semantics and compatibility with the installed reader/executor.
    CheckRecipe { file: PathBuf },
    /// Validate configuration, supported recipes and typed connection resources.
    CheckConfig {
        #[command(flatten)]
        paths: Paths,
    },
    /// Extract a local file using one configured binding; no server or object store required.
    Extract {
        file: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        binding: String,
        #[arg(long)]
        output: PathBuf,
        /// Override extension-based detection with a supported MIME type.
        #[arg(long)]
        media_type: Option<String>,
    },
    /// Extract page-addressed `document-text-v1` from a local PDF using one
    /// configured document-text binding; no server or object store required.
    ExtractText {
        file: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        binding: String,
        #[arg(long)]
        output: PathBuf,
    },
    /// Serve native extraction invocations with Xberg, rules and immutable MinIO storage.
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
        Command::CheckRecipe { file } => {
            let recipe = serde_json::from_slice(&tokio::fs::read(file).await?)?;
            RulesExecutor::validate_recipe(&recipe)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "recipe": recipe.id, "revision": recipe.revision, "digest": recipe.digest()?,
                    "adapter_supported": true, "adapter_execution_verified": false
                }))?
            );
        }
        Command::CheckConfig { paths } => {
            let (config, resources) = sact_runtime::load::<ExtractSettings>(
                &RuntimePaths::new(paths.config, paths.resources),
                true,
            )
            .await?;
            for binding in config.service.bindings.values() {
                RulesExecutor::validate_recipe(&binding.recipe)?;
                for scope in [&binding.input, &binding.output] {
                    let connection: MinioConnection = resources
                        .resolve(&ConnectionRequirement::new(
                            &scope.connection_id,
                            ResourceKind::Minio,
                        ))?
                        .parse()?;
                    connection.validate(&scope.connection_id)?;
                }
            }
            for binding in config.service.document_text.values() {
                for scope in [&binding.input, &binding.output] {
                    let connection: MinioConnection = resources
                        .resolve(&ConnectionRequirement::new(
                            &scope.connection_id,
                            ResourceKind::Minio,
                        ))?
                        .parse()?;
                    connection.validate(&scope.connection_id)?;
                }
            }
            if !config.service.document_text.is_empty() {
                PdfTextReader::discover().await?;
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&sact_runtime::report(&config, &resources))?
            );
        }
        Command::Extract {
            file,
            config,
            binding,
            output,
            media_type,
        } => {
            let config: ExtractConfig = serde_json::from_slice(&tokio::fs::read(config).await?)?;
            config.validate()?;
            let binding = config
                .service
                .bindings
                .get(&binding)
                .context("unknown extraction binding")?;
            RulesExecutor::validate_recipe(&binding.recipe)?;
            let mime = match media_type {
                Some(mime) => mime,
                None => match file
                    .extension()
                    .and_then(|e| e.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .as_str()
                {
                    "csv" => "text/csv",
                    "tsv" => "text/tab-separated-values",
                    "txt" => "text/plain",
                    "md" | "markdown" => "text/markdown",
                    "html" | "htm" => "text/html",
                    "xhtml" => "application/xhtml+xml",
                    _ => anyhow::bail!("unknown extension; supply a supported --media-type"),
                }
                .into(),
            };
            let input = tokio::fs::File::open(&file).await?;
            let metadata = input.metadata().await?;
            ensure!(
                metadata.is_file() && metadata.len() <= binding.limits.maximum_input_bytes,
                "input is not a regular file within the configured size limit"
            );
            let mut bytes = Vec::new();
            input
                .take(binding.limits.maximum_input_bytes.saturating_add(1))
                .read_to_end(&mut bytes)
                .await?;
            ensure!(
                bytes.len() as u64 <= binding.limits.maximum_input_bytes,
                "input exceeds the configured size limit"
            );
            let digest = ContentDigest::blake3(blake3::hash(&bytes).to_hex().to_string())?;
            // A local content reference, not a claim that the file was uploaded to MinIO.
            let source = ObjectRef::immutable(
                "local",
                "input",
                digest.hex().to_owned(),
                digest,
                bytes.len() as u64,
                mime,
            )?;
            let (manifest, encoded) = tokio::time::timeout(
                Duration::from_secs(config.runtime.request_timeout_seconds),
                vextract::pipeline::extract_manifest(
                    binding,
                    &source,
                    &bytes,
                    &XbergReader,
                    &RulesExecutor,
                ),
            )
            .await
            .context("local extraction timed out")??;
            // Publish a fully written file atomically, without replacing an existing output.
            let staging = output.with_file_name(format!(".vextract-{}.tmp", uuid::Uuid::new_v4()));
            let mut writer = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staging)
                .await?;
            let publish = async {
                writer.write_all(&encoded).await?;
                writer.sync_all().await?;
                tokio::fs::hard_link(&staging, &output).await
            }
            .await;
            drop(writer);
            let _ = tokio::fs::remove_file(&staging).await;
            publish.context("could not publish output (existing files are never overwritten)")?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "manifest": output, "accepted_records": manifest.output.records.len(),
                    "rejected_records": manifest.output.rejected_records, "diagnostic_codes": manifest.output.diagnostic_codes,
                    "source_digest": manifest.source.digest()
                }))?
            );
        }
        Command::ExtractText {
            file,
            config,
            binding,
            output,
        } => {
            let config: ExtractConfig = serde_json::from_slice(&tokio::fs::read(config).await?)?;
            config.validate()?;
            let binding = config
                .service
                .document_text
                .get(&binding)
                .context("unknown document-text binding")?;
            let bytes = tokio::fs::read(&file).await?;
            ensure!(
                !bytes.is_empty() && bytes.len() as u64 <= binding.limits.maximum_input_bytes,
                "input is empty or exceeds the configured size limit"
            );
            let digest = ContentDigest::blake3(blake3::hash(&bytes).to_hex().to_string())?;
            // A local content reference, not a claim that the file was uploaded.
            let source = ObjectRef::immutable(
                "local",
                "input",
                digest.hex().to_owned(),
                digest,
                bytes.len() as u64,
                "application/pdf",
            )?;
            let reader = PdfTextReader::discover().await?;
            let pages = reader
                .pages(&bytes, &binding.limits)
                .await
                .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
            let sha256 = {
                use sha2::Digest as _;
                sha2::Sha256::digest(&bytes)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            };
            let document =
                vextract::pdf::document_text(binding, &source, &sha256, pages, reader.version())
                    .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
            let mut writer = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&output)
                .await
                .context("could not create output (existing files are never overwritten)")?;
            writer.write_all(&serde_json::to_vec(&document)?).await?;
            writer.sync_all().await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "output": output, "pages": document.pages.len(),
                    "characters": document.pages.last().map(|p| p.end),
                    "source_sha256": sha256, "reader_version": reader.version()
                }))?
            );
        }
        Command::Serve { paths } => {
            let bootstrap = sact_runtime::bootstrap::<ExtractSettings>(
                &RuntimePaths::new(paths.config, paths.resources),
                BootstrapOptions::default(),
            )
            .await?;
            let auth = Arc::new(MountedAuthenticator::new(
                MountedToken::load_from_environment().await?,
                bootstrap.config.deployment_id,
            ));
            let mut app = ExtractionApplication::new(
                bootstrap.runtime.clone(),
                bootstrap.config.service.clone(),
                auth,
            )?;
            for (id, binding) in &bootstrap.config.service.bindings {
                RulesExecutor::validate_recipe(&binding.recipe)?;
                let input: MinioConnection = bootstrap
                    .resources
                    .resolve(&ConnectionRequirement::new(
                        &binding.input.connection_id,
                        ResourceKind::Minio,
                    ))?
                    .parse()?;
                let output: MinioConnection = bootstrap
                    .resources
                    .resolve(&ConnectionRequirement::new(
                        &binding.output.connection_id,
                        ResourceKind::Minio,
                    ))?
                    .parse()?;
                app = app.with_adapters(
                    id,
                    Adapters {
                        reader: Arc::new(XbergReader),
                        executor: Arc::new(RulesExecutor),
                        store: Arc::new(MinioArtifactStore::new(binding, &input, &output)?),
                    },
                )?;
            }
            if !bootstrap.config.service.document_text.is_empty() {
                let reader = Arc::new(PdfTextReader::discover().await?);
                for (id, binding) in &bootstrap.config.service.document_text {
                    let input: MinioConnection = bootstrap
                        .resources
                        .resolve(&ConnectionRequirement::new(
                            &binding.input.connection_id,
                            ResourceKind::Minio,
                        ))?
                        .parse()?;
                    let output: MinioConnection = bootstrap
                        .resources
                        .resolve(&ConnectionRequirement::new(
                            &binding.output.connection_id,
                            ResourceKind::Minio,
                        ))?
                        .parse()?;
                    app = app.with_text_adapters(
                        id,
                        TextAdapters {
                            reader: reader.clone(),
                            store: Arc::new(MinioArtifactStore::for_document_text(
                                binding, &input, &output,
                            )?),
                        },
                    )?;
                }
            }
            let app = Arc::new(app);
            tokio::time::timeout(Duration::from_secs(30), app.check())
                .await
                .context("extraction readiness timed out")??;
            sact_runtime::serve(bootstrap.runtime, vextract::http::router(app.clone()), app)
                .await?;
        }
    }
    Ok(())
}
