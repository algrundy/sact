//! Credential-free loopback greeting service for the deployment acceptance gate.
use axum::{
    Json, Router,
    routing::{get, post},
};
use clap::{Parser, Subcommand};
use sact_runtime::{
    AlwaysReady, BootstrapOptions, ConfigError, ConnectionRequirement, RuntimePaths,
    ServiceSettings,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc};
use valle_core::{
    components::{ComponentId, ComponentVersion, ContractId},
    local_service::LocalServiceArtifact,
    objects::ContentDigest,
    services::ServiceHttpEndpoint,
};
#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Describe these exact executable bytes as a local development artifact.
    Artifact {
        #[arg(long, default_value_t = 18080)]
        port: u16,
    },
    Serve {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        resources: PathBuf,
    },
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    message: String,
}
impl ServiceSettings for Settings {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.message.is_empty() || self.message.len() > 120 {
            return Err(ConfigError::invalid("message must contain 1 to 120 bytes"));
        }
        Ok(())
    }
    fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
        BTreeSet::new()
    }
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Artifact { port } => {
            let executable = std::env::current_exe()?.canonicalize()?;
            let artifact = LocalServiceArtifact {
                schema_version: 1,
                service_id: ComponentId::declared("valle:hello")?,
                version: ComponentVersion::declared("1.0.0")?,
                digest: ContentDigest::blake3(
                    blake3::hash(&std::fs::read(&executable)?)
                        .to_hex()
                        .to_string(),
                )?,
                executable,
                arguments: vec!["serve".into()],
                http: ServiceHttpEndpoint {
                    port,
                    liveness_path: "/health/live".into(),
                    readiness_path: "/health/ready".into(),
                },
                accepts: BTreeSet::from([ContractId::declared("hello-request")?]),
                emits: BTreeSet::new(),
            };
            artifact.validate()?;
            println!("{}", serde_json::to_string_pretty(&artifact)?);
            Ok(())
        }
        Command::Serve { config, resources } => {
            let bootstrap = sact_runtime::bootstrap::<Settings>(
                &RuntimePaths { config, resources },
                BootstrapOptions::default(),
            )
            .await?;
            anyhow::ensure!(
                bootstrap.config.runtime.listen_address.ip().is_loopback(),
                "hello is a loopback-only development service"
            );
            let message = bootstrap.config.service.message.clone();
            let deployment_id = bootstrap.runtime.identity.deployment_id;
            let binding_id = bootstrap.runtime.identity.service_id.clone();
            let routes = Router::new().route("/", get(move || {
                let message = message.clone();
                async move { Json(serde_json::json!({"message": message, "deployment_id": deployment_id})) }
            })).route("/v1/invoke", post(move |Json(invocation): Json<sact_runtime::NativeServiceInvocation>| {
                let binding_id = binding_id.clone();
                async move {
                    invocation.validate().map_err(|_| sact_runtime::ServiceError::invalid_request("invalid hello request"))?;
                    if invocation.binding_id != binding_id || invocation.inputs.iter().any(|input| input.contract.as_str() != "hello-request") {
                        return Err(sact_runtime::ServiceError::invalid_request("invalid hello request"));
                    }
                    // A no-op consumer: acknowledge references without fetching bytes
                    // or writing data. This endpoint is development-only and loopback.
                    Ok::<_, sact_runtime::ServiceError>(Json(sact_runtime::NativeServiceResult { schema_version: 1, outputs: vec![] }))
                }
            }));
            sact_runtime::serve(bootstrap.runtime, routes, Arc::new(AlwaysReady)).await?;
            Ok(())
        }
    }
}
