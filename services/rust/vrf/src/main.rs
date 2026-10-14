use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use sact_runtime::{
    BootstrapOptions, ConnectionRequirement, MinioConnection, MountedToken, ResourceKind,
    RuntimePaths,
};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::PathBuf,
    sync::Arc,
};
use vrf::{
    app::RfApplication,
    config::{RfConfig, RfSettings},
    device::{Backend, WorkerRequest, process::process_receiver},
    storage::{CaptureStore, minio::MinioStore},
};
#[derive(Parser)]
#[command(name = "vrf", about = "Bounded receive-only RF acquisition")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(clap::Args)]
struct Paths {
    #[arg(long,default_value=sact_runtime::CONTAINER_CONFIG_PATH)]
    config: PathBuf,
    #[arg(long,default_value=sact_runtime::CONTAINER_RESOURCE_DIR)]
    resources: PathBuf,
    #[arg(long, default_value = "/tmp/vrf")]
    state_dir: PathBuf,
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
    /// Internal acquisition process. stdin is a validated WorkerRequest.
    #[command(hide = true)]
    CaptureWorker {
        #[arg(long)]
        output: PathBuf,
    },
    Probe {
        #[arg(long)]
        backend: String,
        #[arg(long)]
        serial: String,
    },
    /// Enumerate devices and their gain stages without acquiring samples.
    Discover {
        #[arg(long, default_value = "hackrf")]
        backend: String,
        #[arg(long, default_value = "/tmp/vrf")]
        state_dir: PathBuf,
    },
    /// Make one bounded local capture using a configured binding.
    Capture {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        binding: String,
        #[arg(long)]
        request: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "/tmp/vrf")]
        state_dir: PathBuf,
    },
    /// Run capture, analysis, comparison, and a bounded follow-up without hardware.
    FixtureDemo {
        #[arg(long)]
        output: PathBuf,
    },
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse().command {
        Command::CheckConfig { paths } => {
            let paths = RuntimePaths::new(paths.config, paths.resources);
            let (config, resources) = sact_runtime::load::<RfSettings>(&paths, true).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&sact_runtime::report(&config, &resources))?
            );
        }
        Command::Serve { paths } => {
            let runtime_paths = RuntimePaths::new(paths.config, paths.resources);
            let boot =
                sact_runtime::bootstrap::<RfSettings>(&runtime_paths, BootstrapOptions::default())
                    .await?;
            ensure!(
                boot.runtime.identity.service_id == "vrf",
                "service_id must be vrf"
            );
            let mut stores: BTreeMap<String, Arc<dyn CaptureStore>> = BTreeMap::new();
            for (id, b) in &boot.config.service.bindings {
                let input: MinioConnection = boot
                    .resources
                    .resolve(&ConnectionRequirement::new(
                        &b.input.connection_id,
                        ResourceKind::Minio,
                    ))?
                    .parse()?;
                let output: MinioConnection = boot
                    .resources
                    .resolve(&ConnectionRequirement::new(
                        &b.output.connection_id,
                        ResourceKind::Minio,
                    ))?
                    .parse()?;
                stores.insert(
                    id.clone(),
                    Arc::new(MinioStore::new(
                        b.input.clone(),
                        b.output.clone(),
                        &input,
                        &output,
                    )?),
                );
            }
            let app = Arc::new(RfApplication::new(
                boot.runtime.clone(),
                boot.config.service,
                MountedToken::load_from_environment().await?,
                process_receiver(paths.state_dir)?,
                stores,
            ));
            sact_runtime::serve(boot.runtime, vrf::http::router(app.clone()), app).await?;
        }
        Command::CaptureWorker { output } => {
            let mut bytes = Vec::new();
            std::io::stdin().take(65537).read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= 65536, "worker input too large");
            let job: WorkerRequest = serde_json::from_slice(&bytes)?;
            let captured = vrf::device::run_worker(&job)?;
            for (i, s) in captured.segments.iter().enumerate() {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(output.join(format!("iq-{i}.bin")))?;
                file.write_all(&s.bytes)?;
            }
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(output.join("result.json"))?;
            file.write_all(&serde_json::to_vec(&captured)?)?;
        }
        Command::Probe { backend, serial } => {
            probe(&backend, &serial)?;
        }
        Command::Discover { backend, state_dir } => {
            discover(&backend, &state_dir)?;
        }
        Command::Capture {
            config,
            binding,
            request,
            output,
            state_dir,
        } => {
            capture_local(config, binding, request, output, state_dir).await?;
        }
        Command::FixtureDemo { output } => {
            demo(output).await?;
        }
    }
    Ok(())
}
fn driver(value: &str) -> Result<Backend> {
    match value {
        "hackrf" => Ok(Backend::Hackrf),
        "rtlsdr" => Ok(Backend::Rtlsdr),
        _ => anyhow::bail!("backend must be hackrf or rtlsdr"),
    }
}
fn probe(backend: &str, serial: &str) -> Result<()> {
    let b = driver(backend)?;
    ensure!(
        !serial.is_empty()
            && serial
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || v == b'-' || v == b'_'),
        "invalid serial"
    );
    #[cfg(feature = "sdr")]
    {
        let devices =
            soapysdr::enumerate(format!("driver={},serial={}", b.driver(), serial).as_str())?;
        ensure!(devices.len() == 1, "configured receiver not found");
        Ok(())
    }
    #[cfg(not(feature = "sdr"))]
    {
        let _ = b;
        anyhow::bail!("sdr feature disabled")
    }
}
fn discover(backend: &str, state_dir: &std::path::Path) -> Result<()> {
    let b = driver(backend)?;
    #[cfg(feature = "sdr")]
    {
        for args in soapysdr::enumerate(format!("driver={}", b.driver()).as_str())? {
            let serial = args
                .get("serial")
                .context("device has no stable serial")?
                .to_string();
            // The same OS lock convention prevents discovery from opening an active
            // vrf receiver when using the default local state directory.
            let _lock = vrf::device::lock::DeviceLock::acquire(
                &state_dir.join("locks"),
                &format!("{}:{serial}", b.driver()),
            )
            .map_err(|e| anyhow::anyhow!(e.code))?;
            let dev = soapysdr::Device::new(args)?;
            println!(
                "{}",
                serde_json::to_string(
                    &serde_json::json!({"backend":b.driver(),"serial":serial,"model":dev.hardware_key()?,"gain_stages":dev.list_gains(soapysdr::Direction::Rx,0)?,"sample_rate_ranges":format!("{:?}",dev.get_sample_rate_range(soapysdr::Direction::Rx,0)?)})
                )?
            );
        }
        Ok(())
    }
    #[cfg(not(feature = "sdr"))]
    {
        let _ = (b, state_dir);
        anyhow::bail!("sdr feature disabled")
    }
}
async fn demo(output: PathBuf) -> Result<()> {
    use vact_rf::{AnalysisConfig, analyze, compare};
    use vrf::{device::WorkerRequest, manifest::CaptureManifest, storage::memory::MemoryStore};
    let config: RfConfig = RfConfig::load(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../runners/vrf/config.json"),
    )
    .await?;
    let mut binding = config.service.bindings["fixture"].clone();
    binding.maximum_scan_points = 1;
    let request = vrf::modes::CaptureRequest {
        schema_version: 1,
        centers_hz: vec![100_000_000.0],
        sample_rate_hz: 2_048_000.0,
        samples_per_center: 8192,
    };
    request.validate(&binding)?;
    let store = MemoryStore::new(binding.output.clone());
    let receiver = process_receiver(output.join("state"))?;
    let mut analyses = Vec::new();
    for i in 0..3 {
        let captured = receiver
            .capture(
                WorkerRequest {
                    binding: binding.clone(),
                    request: request.clone(),
                },
                std::time::Duration::from_secs(5),
            )
            .await
            .map_err(|e| anyhow::anyhow!(e.code))?;
        let segment = captured.segments.into_iter().next().unwrap();
        let iq = store
            .put(&segment.bytes, "application/octet-stream")
            .await
            .map_err(|e| anyhow::anyhow!(e.code))?;
        let manifest = CaptureManifest {
            schema_version: 1,
            job_id: format!("fixture-{i}"),
            execution_id: format!("execution-{i}"),
            trace_id: "fixture-demo".into(),
            metadata: segment.metadata,
            iq,
        };
        std::fs::create_dir_all(&output)?;
        std::fs::write(
            output.join(format!("capture-{i}.json")),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        std::fs::write(output.join(format!("iq-{i}.bin")), &segment.bytes)?;
        let generic = serde_json::from_value(serde_json::to_value(manifest)?)?;
        let analysis = analyze(generic, &segment.bytes, AnalysisConfig::default())
            .map_err(anyhow::Error::msg)?;
        std::fs::write(
            output.join(format!("analysis-{i}.json")),
            serde_json::to_vec_pretty(&analysis)?,
        )?;
        analyses.push(analysis);
    }
    let result = compare(&analyses[1], &analyses[0]).map_err(anyhow::Error::msg)?;
    std::fs::write(
        output.join("comparison.json"),
        serde_json::to_vec_pretty(&result)?,
    )?;
    println!(
        "Fixture capture → analysis → comparison → bounded follow-up passed: {}",
        output.display()
    );
    Ok(())
}

async fn capture_local(
    config: PathBuf,
    binding_id: String,
    request_path: PathBuf,
    output: PathBuf,
    state_dir: PathBuf,
) -> Result<()> {
    use vrf::{manifest::CaptureManifest, storage::memory::MemoryStore};
    let config = RfConfig::load(config).await?;
    let binding = config
        .service
        .bindings
        .get(&binding_id)
        .context("unknown binding")?
        .clone();
    ensure!(
        std::fs::metadata(&request_path)?.len() <= 65536,
        "request too large"
    );
    let request: vrf::modes::CaptureRequest =
        serde_json::from_slice(&std::fs::read(request_path)?)?;
    request.validate(&binding)?;
    // Requiring a new directory prevents accidental evidence replacement.
    std::fs::create_dir(&output)?;
    let captured = process_receiver(state_dir)?
        .capture(
            WorkerRequest {
                binding: binding.clone(),
                request,
            },
            std::time::Duration::from_millis(binding.maximum_duration_ms),
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.code))?;
    let mut scope = binding.output.clone();
    scope.store_id = "local-cli".into();
    let store = MemoryStore::new(scope);
    for (i, segment) in captured.segments.into_iter().enumerate() {
        let iq = store
            .put(&segment.bytes, "application/octet-stream")
            .await
            .map_err(|e| anyhow::anyhow!(e.code))?;
        let file = output.join(iq.bucket()).join(iq.object_key());
        std::fs::create_dir_all(file.parent().unwrap())?;
        std::fs::write(&file, &segment.bytes)?;
        let id = uuid::Uuid::now_v7().to_string();
        let manifest = CaptureManifest {
            schema_version: 1,
            job_id: format!("local-{id}"),
            execution_id: id.clone(),
            trace_id: id,
            metadata: segment.metadata,
            iq,
        };
        std::fs::write(
            output.join(format!("capture-{i}.json")),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
    }
    println!(
        "Bounded local capture committed to {} (local-cli evidence store)",
        output.display()
    );
    Ok(())
}
