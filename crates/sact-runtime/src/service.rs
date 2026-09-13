//! The runtime object a Sact service carries, and the startup sequence that
//! produces it.

use std::{path::Path, sync::Arc};

use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use crate::{
    config::{ConfigError, RuntimePaths, RuntimeSettings, ServiceConfig, ServiceSettings},
    error::ServiceError,
    lifecycle::Lifecycle,
    progress::{NoopProgressSink, ProgressReporter, ProgressSink},
    resource::{ResourceError, ResourceSet},
};

/// Identifies one deployed service revision. Both values are safe to log, put
/// on a metric, and attach to a progress event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServiceIdentity {
    pub deployment_id: Uuid,
    pub service_id: String,
}

#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Resource(#[from] ResourceError),
    #[error("the readiness probe failed during startup: {0}")]
    Readiness(#[source] ServiceError),
    #[error("could not bind {address}")]
    Bind {
        address: std::net::SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("the http server stopped unexpectedly")]
    Server(#[source] std::io::Error),
}

/// Shared state every request handler and background task needs.
///
/// It holds identity, the validated runtime limits, the lifecycle, the progress
/// reporter, and the admission semaphore. It deliberately does not hold
/// resources: a service keeps its own typed clients built from the resource set
/// at startup.
#[derive(Debug)]
pub struct ServiceRuntime {
    pub identity: ServiceIdentity,
    pub settings: RuntimeSettings,
    pub lifecycle: Lifecycle,
    pub progress: ProgressReporter,
    permits: Arc<Semaphore>,
}

impl ServiceRuntime {
    pub fn new(
        identity: ServiceIdentity,
        settings: RuntimeSettings,
        progress: ProgressReporter,
    ) -> Self {
        let permits = Arc::new(Semaphore::new(settings.maximum_in_flight as usize));
        Self {
            identity,
            settings,
            lifecycle: Lifecycle::new(),
            progress,
            permits,
        }
    }

    /// Requests take a permit for the whole of their execution.
    ///
    /// A request that arrives at the in-flight ceiling waits, because a brief
    /// queue is better for a caller than an immediate rejection. A request
    /// still waiting when a drain begins is rejected cleanly instead of being
    /// admitted into a service that is shutting down.
    pub async fn acquire(&self) -> Result<OwnedSemaphorePermit, ServiceError> {
        if self.lifecycle.is_draining() {
            return Err(ServiceError::service_unavailable()
                .with_private_detail("rejected: the service is draining"));
        }
        tokio::select! {
            biased;
            permit = self.permits.clone().acquire_owned() => permit.map_err(|_| {
                ServiceError::service_unavailable()
                    .with_private_detail("rejected: the admission semaphore is closed")
            }),
            () = self.lifecycle.draining() => Err(ServiceError::service_unavailable()
                .with_private_detail(
                    "rejected: a drain began while the request waited for capacity",
                )),
        }
    }

    pub fn in_flight(&self) -> usize {
        self.settings.maximum_in_flight as usize - self.permits.available_permits()
    }

    pub fn available_capacity(&self) -> usize {
        self.permits.available_permits()
    }

    /// Stops handing out permits. Called once the drain deadline has passed.
    pub(crate) fn close_admissions(&self) {
        self.permits.close();
    }
}

/// How a service wants its runtime built.
pub struct BootstrapOptions {
    /// Refuse to start when a resource is mounted that the configuration does
    /// not use. On by default: an unused credential in a service's mount is
    /// usually a deployment mistake, and it is always extra blast radius.
    pub strict_resources: bool,
    /// Where progress events go. The default drops them.
    pub progress_sink: Arc<dyn ProgressSink>,
}

impl std::fmt::Debug for BootstrapOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BootstrapOptions")
            .field("strict_resources", &self.strict_resources)
            .finish_non_exhaustive()
    }
}

impl Default for BootstrapOptions {
    fn default() -> Self {
        Self {
            strict_resources: true,
            progress_sink: Arc::new(NoopProgressSink),
        }
    }
}

/// Everything startup produced.
#[derive(Debug)]
pub struct Bootstrap<S> {
    pub config: ServiceConfig<S>,
    pub resources: ResourceSet,
    pub runtime: Arc<ServiceRuntime>,
}

/// Loads and validates configuration and resources without starting anything.
///
/// This is what `check-config` runs, and it is the first half of `serve`. Every
/// limit is checked and every `connection_id` is resolved here, before a
/// listener exists, so an invalid revision can never advertise itself as a
/// viable one.
pub async fn load<S: ServiceSettings>(
    paths: &RuntimePaths,
    strict_resources: bool,
) -> Result<(ServiceConfig<S>, ResourceSet), StartupError> {
    let config = ServiceConfig::<S>::load(&paths.config).await?;
    let resources = load_resources(&paths.resources).await?;
    resources.verify(&config.service.required_connections(), strict_resources)?;
    Ok((config, resources))
}

async fn load_resources(directory: &Path) -> Result<ResourceSet, ResourceError> {
    ResourceSet::load(directory).await
}

/// Loads configuration and resources, then builds the runtime in `starting`.
///
/// The caller is responsible for the backend probe that moves it to `ready`;
/// [`crate::serve`](crate::server::serve) does that while the health endpoints
/// are already answering.
pub async fn bootstrap<S: ServiceSettings>(
    paths: &RuntimePaths,
    options: BootstrapOptions,
) -> Result<Bootstrap<S>, StartupError> {
    let (config, resources) = load::<S>(paths, options.strict_resources).await?;

    let identity = config.identity();
    let progress = ProgressReporter::new(
        identity.clone(),
        config.progress.maximum_detail,
        options.progress_sink,
    );
    let runtime = Arc::new(ServiceRuntime::new(
        identity,
        config.runtime.clone(),
        progress,
    ));

    Ok(Bootstrap {
        config,
        resources,
        runtime,
    })
}

/// The machine-readable answer `check-config` prints.
///
/// It restates the configuration and names the resources that resolved. It
/// never includes a resource body, so the output is safe to paste into a ticket.
#[derive(Debug, Clone, Serialize)]
pub struct ConfigReport {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub service_id: String,
    pub runtime: RuntimeSettings,
    pub progress: crate::progress::ProgressSettings,
    pub resolved_resources: Vec<ResolvedResource>,
    pub service: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResolvedResource {
    pub connection_id: String,
    pub kind: crate::resource::ResourceKind,
}

/// Builds the `check-config` report for an already validated configuration.
pub fn report<S: ServiceSettings>(
    config: &ServiceConfig<S>,
    resources: &ResourceSet,
) -> ConfigReport {
    let resolved_resources = config
        .service
        .required_connections()
        .into_iter()
        .map(|requirement| ResolvedResource {
            connection_id: requirement.connection_id,
            kind: requirement.kind,
        })
        .collect();
    let _ = resources;

    ConfigReport {
        schema_version: config.schema_version,
        deployment_id: config.deployment_id,
        service_id: config.service_id.clone(),
        runtime: config.runtime.clone(),
        progress: config.progress,
        resolved_resources,
        service: config.service.summary(),
    }
}
