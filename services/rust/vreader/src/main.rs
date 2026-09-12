use std::path::PathBuf;

use clap::{Parser, Subcommand};
use vreader::ReaderPlan;

#[derive(Debug, Parser)]
#[command(
    name = "vreader",
    version,
    about = "Policy-gated object and query reader for Valle"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Validate a deployment-pinned reader plan before starting an adapter.
    CheckPlan {
        #[arg(long)]
        plan: PathBuf,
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
        Command::CheckPlan { plan } => {
            let bytes = tokio::fs::read(&plan).await?;
            let plan: ReaderPlan = serde_json::from_slice(&bytes)?;
            plan.validate()?;
            println!("{}", serde_json::to_string_pretty(&plan.summary())?);
            Ok(())
        }
    }
}
