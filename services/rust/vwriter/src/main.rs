use std::path::PathBuf;

use clap::{Parser, Subcommand};
use vwriter::WriterPlan;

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

#[derive(Debug, Subcommand)]
enum Command {
    /// Validate a deployment-pinned writer plan before an adapter is started.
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
            let plan: WriterPlan = serde_json::from_slice(&bytes)?;
            plan.validate()?;
            println!("{}", serde_json::to_string_pretty(&plan.summary())?);
            Ok(())
        }
    }
}
