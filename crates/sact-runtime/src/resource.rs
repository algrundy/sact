//! Resource files: the only place credentials live.
//!
//! The authority boundary a Sact service enforces:
//!
//! ```text
//! request selects a binding
//!     ↓
//! configuration selects connection_id, bucket, and prefix
//!     ↓
//! resource file resolves connection_id to credentials
//! ```
//!
//! Nothing flows the other way. A request can never name an endpoint, a
//! credential, a bucket, a prefix, or a resource-file path, so a caller cannot
//! widen its own authority by crafting a request.
//!
//! In production Valled decrypts resources onto an in-memory volume at
//! [`CONTAINER_RESOURCE_DIR`](crate::config::CONTAINER_RESOURCE_DIR). Locally
//! they are `./runners/<service>/resources/*.json`, which are gitignored; the
//! checked-in `*.example.json` files document the shape and are skipped by the
//! loader.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use valle_core::services::ServiceResourceKind;

use crate::{config::validate_identifier, secret::Secret};

/// The connection families a Sact service knows how to consume.
///
/// This is deliberately a superset of [`ServiceResourceKind`], the closed enum
/// in Valle Core that Valled seals and mounts against. Every kind Valled can
/// seal appears here and converts back through [`ResourceKind::deployable`];
/// a kind that does not convert is one Sact can run locally but that a
/// deployment cannot yet provide, and saying so in the type is better than
/// discovering it when the mount is missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Minio,
    Postgres,
    Clickhouse,
    /// A sealed HTTP origin (Valle Core `http_target`), consumed by Vhttp.
    HttpTarget,
    /// A Solana JSON-RPC endpoint. Not yet a `ServiceResourceKind`: the URL
    /// commonly carries the API key, so it is a credential and belongs in a
    /// resource file, but Valle Core does not name this family yet.
    SolanaRpc,
}

impl ResourceKind {
    /// The Valle Core kind a deployment would seal this resource as, when one
    /// exists.
    pub fn deployable(self) -> Option<ServiceResourceKind> {
        match self {
            Self::Minio => Some(ServiceResourceKind::Minio),
            Self::Postgres => Some(ServiceResourceKind::Postgres),
            Self::Clickhouse => Some(ServiceResourceKind::Clickhouse),
            Self::HttpTarget => Some(ServiceResourceKind::HttpTarget),
            Self::SolanaRpc => None,
        }
    }
}

impl From<ServiceResourceKind> for ResourceKind {
    fn from(kind: ServiceResourceKind) -> Self {
        match kind {
            ServiceResourceKind::Minio => Self::Minio,
            ServiceResourceKind::Postgres => Self::Postgres,
            ServiceResourceKind::Clickhouse => Self::Clickhouse,
            ServiceResourceKind::HttpTarget => Self::HttpTarget,
        }
    }
}

impl std::fmt::Display for ResourceKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Minio => "minio",
            Self::Postgres => "postgres",
            Self::Clickhouse => "clickhouse",
            Self::HttpTarget => "http_target",
            Self::SolanaRpc => "solana_rpc",
        };
        formatter.write_str(name)
    }
}

pub const RESOURCE_SCHEMA_VERSION: u32 = 1;
const MAX_RESOURCE_ID_LENGTH: usize = 128;
/// Suffix marking a checked-in template rather than a real mounted resource.
const EXAMPLE_SUFFIX: &str = ".example.json";

#[derive(Debug, thiserror::Error)]
pub enum ResourceError {
    #[error("resource directory {path} could not be read")]
    DirectoryUnreadable {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("resource path {path} is not a directory")]
    NotADirectory { path: PathBuf },
    #[error("resource path {path} is not a regular file")]
    NotAFile { path: PathBuf },
    #[error("resource file {path} could not be read")]
    Unreadable {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("resource file {path} is not valid JSON for this schema: {source}")]
    Malformed {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("resource schema version {found} is unsupported; this build requires {expected}")]
    UnsupportedSchemaVersion { found: u32, expected: u32 },
    #[error("resource file {path} declares resource_id {declared}, expected {expected}")]
    IdentityMismatch {
        path: PathBuf,
        declared: String,
        expected: String,
    },
    #[error("resource id {resource_id} is declared by more than one file")]
    Duplicate { resource_id: String },
    #[error("configuration refers to resource {resource_id}, which is not mounted")]
    Missing { resource_id: String },
    #[error(
        "resource {resource_id} is a {found} resource but the configuration uses it as {expected}"
    )]
    KindMismatch {
        resource_id: String,
        found: ResourceKind,
        expected: ResourceKind,
    },
    #[error("resource {resource_id} is mounted but unused by this configuration")]
    Unused { resource_id: String },
    #[error("invalid resource {resource_id}: {message}")]
    Invalid {
        resource_id: String,
        message: String,
    },
}

/// A `connection_id` a configuration needs, and the kind of backend it expects
/// to find there. Resolving all of these at startup turns a mis-mounted secret
/// into a failed revision instead of a 03:00 page.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConnectionRequirement {
    pub connection_id: String,
    pub kind: ResourceKind,
}

impl ConnectionRequirement {
    pub fn new(connection_id: impl Into<String>, kind: ResourceKind) -> Self {
        Self {
            connection_id: connection_id.into(),
            kind,
        }
    }
}

/// One parsed resource file.
///
/// The body is kept as raw JSON and never rendered: `Debug` shows the id and
/// kind only, so a stray `tracing::info!(?resource)` cannot print a password.
#[derive(Clone)]
pub struct MountedResource {
    pub resource_id: String,
    pub kind: ResourceKind,
    body: serde_json::Value,
}

impl std::fmt::Debug for MountedResource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MountedResource")
            .field("resource_id", &self.resource_id)
            .field("kind", &self.kind)
            .field("body", &crate::secret::REDACTED)
            .finish()
    }
}

impl MountedResource {
    /// Interprets the resource as a concrete connection descriptor.
    ///
    /// The target type is responsible for wrapping its own secrets in
    /// [`Secret`]; see [`MinioConnection`].
    pub fn parse<T: DeserializeOwned>(&self) -> Result<T, ResourceError> {
        serde_json::from_value(self.body.clone()).map_err(|source| ResourceError::Invalid {
            resource_id: self.resource_id.clone(),
            message: source.to_string(),
        })
    }
}

/// Wire envelope shared by every resource file. Kind-specific keys are
/// collected into `body` so each descriptor can keep `deny_unknown_fields`.
#[derive(Deserialize)]
struct ResourceEnvelope {
    schema_version: u32,
    resource_id: String,
    kind: ResourceKind,
    #[serde(flatten)]
    body: serde_json::Map<String, serde_json::Value>,
}

/// Every resource mounted for one service.
#[derive(Debug, Clone, Default)]
pub struct ResourceSet {
    resources: BTreeMap<String, MountedResource>,
}

impl ResourceSet {
    /// Loads every `*.json` file in `directory`, skipping `*.example.json`.
    ///
    /// Each entry must be a regular file — following symlinks, because that is
    /// how Kubernetes and Valled project secret volumes — so a directory or a
    /// device node named `something.json` is refused rather than read.
    pub async fn load(directory: impl AsRef<Path>) -> Result<Self, ResourceError> {
        let directory = directory.as_ref();
        let metadata = tokio::fs::metadata(directory).await.map_err(|source| {
            ResourceError::DirectoryUnreadable {
                path: directory.to_owned(),
                source,
            }
        })?;
        if !metadata.is_dir() {
            return Err(ResourceError::NotADirectory {
                path: directory.to_owned(),
            });
        }

        let mut entries = tokio::fs::read_dir(directory).await.map_err(|source| {
            ResourceError::DirectoryUnreadable {
                path: directory.to_owned(),
                source,
            }
        })?;
        let mut resources = BTreeMap::new();

        while let Some(entry) =
            entries
                .next_entry()
                .await
                .map_err(|source| ResourceError::DirectoryUnreadable {
                    path: directory.to_owned(),
                    source,
                })?
        {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            // Kubernetes secret volumes contain a `..data` symlink and
            // `..<timestamp>` directories; neither is a resource file.
            if name.starts_with('.') || !name.ends_with(".json") || name.ends_with(EXAMPLE_SUFFIX) {
                continue;
            }

            let resource = Self::load_file(&path, name).await?;
            if resources.contains_key(&resource.resource_id) {
                return Err(ResourceError::Duplicate {
                    resource_id: resource.resource_id,
                });
            }
            resources.insert(resource.resource_id.clone(), resource);
        }

        Ok(Self { resources })
    }

    async fn load_file(path: &Path, name: &str) -> Result<MountedResource, ResourceError> {
        let metadata =
            tokio::fs::metadata(path)
                .await
                .map_err(|source| ResourceError::Unreadable {
                    path: path.to_owned(),
                    source,
                })?;
        if !metadata.is_file() {
            return Err(ResourceError::NotAFile {
                path: path.to_owned(),
            });
        }

        let bytes = tokio::fs::read(path)
            .await
            .map_err(|source| ResourceError::Unreadable {
                path: path.to_owned(),
                source,
            })?;
        let envelope: ResourceEnvelope =
            serde_json::from_slice(&bytes).map_err(|source| ResourceError::Malformed {
                path: path.to_owned(),
                source,
            })?;

        if envelope.schema_version != RESOURCE_SCHEMA_VERSION {
            return Err(ResourceError::UnsupportedSchemaVersion {
                found: envelope.schema_version,
                expected: RESOURCE_SCHEMA_VERSION,
            });
        }
        validate_identifier("resource_id", &envelope.resource_id, MAX_RESOURCE_ID_LENGTH).map_err(
            |error| ResourceError::Invalid {
                resource_id: envelope.resource_id.clone(),
                message: error.to_string(),
            },
        )?;

        // A file must declare the id its filename claims. Otherwise a mount
        // that lands in the wrong place could silently answer for a connection
        // it was never meant to serve.
        let expected = name.trim_end_matches(".json");
        if envelope.resource_id != expected {
            return Err(ResourceError::IdentityMismatch {
                path: path.to_owned(),
                declared: envelope.resource_id,
                expected: expected.to_owned(),
            });
        }

        Ok(MountedResource {
            resource_id: envelope.resource_id,
            kind: envelope.kind,
            body: serde_json::Value::Object(envelope.body),
        })
    }

    pub fn len(&self) -> usize {
        self.resources.len()
    }

    pub fn is_empty(&self) -> bool {
        self.resources.is_empty()
    }

    pub fn ids(&self) -> impl Iterator<Item = &str> {
        self.resources.keys().map(String::as_str)
    }

    /// Resolves a requirement, checking that the mounted resource is the kind
    /// the configuration expects.
    pub fn resolve(
        &self,
        requirement: &ConnectionRequirement,
    ) -> Result<&MountedResource, ResourceError> {
        let resource = self
            .resources
            .get(&requirement.connection_id)
            .ok_or_else(|| ResourceError::Missing {
                resource_id: requirement.connection_id.clone(),
            })?;
        if resource.kind != requirement.kind {
            return Err(ResourceError::KindMismatch {
                resource_id: requirement.connection_id.clone(),
                found: resource.kind,
                expected: requirement.kind,
            });
        }
        Ok(resource)
    }

    /// Resolves every requirement and, when `strict`, refuses a deployment that
    /// mounts a credential nothing uses.
    pub fn verify(
        &self,
        requirements: &BTreeSet<ConnectionRequirement>,
        strict: bool,
    ) -> Result<(), ResourceError> {
        for requirement in requirements {
            self.resolve(requirement)?;
        }
        if strict {
            let used: BTreeSet<&str> = requirements
                .iter()
                .map(|requirement| requirement.connection_id.as_str())
                .collect();
            if let Some(unused) = self.ids().find(|id| !used.contains(id)) {
                return Err(ResourceError::Unused {
                    resource_id: unused.to_owned(),
                });
            }
        }
        Ok(())
    }
}

/// A MinIO or S3-compatible connection identity.
///
/// This is a connection *descriptor*, not a client: the runtime holds it so
/// every service parses credentials the same way, and Vwriter or Vreader builds
/// the actual SDK client from it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MinioConnection {
    /// Protected because an internal endpoint is itself information a caller
    /// must not receive in an error.
    pub endpoint: Secret<String>,
    pub region: String,
    pub access_key_id: Secret<String>,
    pub secret_access_key: Secret<String>,
    #[serde(default)]
    pub session_token: Option<Secret<String>>,
    /// Plaintext HTTP must be opted into explicitly, so a development resource
    /// cannot be promoted unnoticed.
    #[serde(default)]
    pub allow_http: bool,
}

impl MinioConnection {
    pub fn validate(&self, resource_id: &str) -> Result<(), ResourceError> {
        let invalid = |message: &str| ResourceError::Invalid {
            resource_id: resource_id.to_owned(),
            message: message.to_owned(),
        };

        let endpoint = self.endpoint.expose();
        let scheme = match endpoint.split_once("://") {
            Some((scheme, rest)) if !rest.is_empty() => scheme,
            _ => return Err(invalid("endpoint must be an absolute http or https URL")),
        };
        match scheme {
            "https" => {}
            "http" if self.allow_http => {}
            "http" => return Err(invalid("endpoint uses http but allow_http is false")),
            _ => return Err(invalid("endpoint scheme must be http or https")),
        }
        if self.region.trim().is_empty() {
            return Err(invalid("region must not be empty"));
        }
        if self.access_key_id.expose().is_empty() || self.secret_access_key.expose().is_empty() {
            return Err(invalid("access_key_id and secret_access_key are required"));
        }
        Ok(())
    }
}

/// A ClickHouse HTTP interface identity.
///
/// The endpoint is protected for the same reason MinIO's is: an internal host
/// name is information a caller must not receive in an error.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickhouseConnection {
    pub endpoint: Secret<String>,
    pub username: Secret<String>,
    #[serde(default)]
    pub password: Option<Secret<String>>,
    /// Plaintext HTTP must be opted into explicitly, so a development resource
    /// cannot be promoted unnoticed.
    #[serde(default)]
    pub allow_http: bool,
}

impl ClickhouseConnection {
    pub fn validate(&self, resource_id: &str) -> Result<(), ResourceError> {
        validate_endpoint(
            resource_id,
            self.endpoint.expose(),
            self.allow_http,
            &["http", "https"],
        )?;
        if self.username.expose().is_empty() {
            return Err(ResourceError::Invalid {
                resource_id: resource_id.to_owned(),
                message: "username must not be empty".to_owned(),
            });
        }
        Ok(())
    }
}

/// A PostgreSQL connection URL supplied only by a mounted resource. The URL may
/// contain a password; validation errors deliberately never render it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresConnection {
    pub url: Secret<String>,
}

impl PostgresConnection {
    pub fn validate(&self, resource_id: &str) -> Result<(), ResourceError> {
        if !(self.url.expose().starts_with("postgres://")
            || self.url.expose().starts_with("postgresql://"))
        {
            return Err(ResourceError::Invalid {
                resource_id: resource_id.to_owned(),
                message: "url must be a PostgreSQL connection URL".to_owned(),
            });
        }
        Ok(())
    }
}

/// A Solana JSON-RPC endpoint identity.
///
/// Providers split on how the key travels: Helius and QuickNode embed it in
/// the URL path, Triton and others want a bearer header. Both are credentials,
/// so both live here and neither is ever rendered — which is also why the
/// endpoint is a [`Secret`] even though a public mainnet URL would not need to
/// be.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SolanaRpcConnection {
    pub endpoint: Secret<String>,
    /// Sent as `Authorization: Bearer …` when present.
    #[serde(default)]
    pub bearer_token: Option<Secret<String>>,
    #[serde(default)]
    pub allow_http: bool,
}

impl SolanaRpcConnection {
    pub fn validate(&self, resource_id: &str) -> Result<(), ResourceError> {
        validate_endpoint(
            resource_id,
            self.endpoint.expose(),
            self.allow_http,
            &["http", "https"],
        )?;
        if self
            .bearer_token
            .as_ref()
            .is_some_and(|token| token.expose().is_empty())
        {
            return Err(ResourceError::Invalid {
                resource_id: resource_id.to_owned(),
                message: "bearer_token must not be empty when supplied".to_owned(),
            });
        }
        Ok(())
    }
}

/// Shared endpoint check: absolute URL, and plaintext only when opted into.
fn validate_endpoint(
    resource_id: &str,
    endpoint: &str,
    allow_http: bool,
    permitted: &[&str],
) -> Result<(), ResourceError> {
    let invalid = |message: &str| ResourceError::Invalid {
        resource_id: resource_id.to_owned(),
        message: message.to_owned(),
    };

    let scheme = match endpoint.split_once("://") {
        Some((scheme, rest)) if !rest.is_empty() => scheme,
        _ => return Err(invalid("endpoint must be an absolute URL")),
    };
    if !permitted.contains(&scheme) {
        return Err(invalid("endpoint scheme is not permitted for this kind"));
    }
    if scheme == "http" && !allow_http {
        return Err(invalid("endpoint uses http but allow_http is false"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn directory(files: &[(&str, &str)]) -> (tempdir::TempDir, PathBuf) {
        let directory = tempdir::TempDir::new();
        for (name, contents) in files {
            tokio::fs::write(directory.path().join(name), contents)
                .await
                .unwrap();
        }
        let path = directory.path().to_owned();
        (directory, path)
    }

    fn minio(resource_id: &str) -> String {
        format!(
            r#"{{
              "schema_version": 1,
              "resource_id": "{resource_id}",
              "kind": "minio",
              "endpoint": "http://minio:9000",
              "region": "us-east-1",
              "access_key_id": "minioadmin",
              "secret_access_key": "minioadmin",
              "allow_http": true
            }}"#
        )
    }

    #[tokio::test]
    async fn example_files_are_documentation_and_are_never_loaded() {
        let (_guard, path) = directory(&[
            ("minio-primary.json", &minio("minio-primary")),
            ("minio-primary.example.json", &minio("minio-primary")),
        ])
        .await;

        let resources = ResourceSet::load(&path).await.unwrap();
        assert_eq!(resources.len(), 1);
        assert_eq!(resources.ids().collect::<Vec<_>>(), ["minio-primary"]);
    }

    #[tokio::test]
    async fn a_file_cannot_answer_for_an_id_it_is_not_named_for() {
        let (_guard, path) = directory(&[("minio-primary.json", &minio("minio-replica"))]).await;
        assert!(matches!(
            ResourceSet::load(&path).await,
            Err(ResourceError::IdentityMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn a_directory_named_like_a_resource_is_refused() {
        let (_guard, path) = directory(&[]).await;
        tokio::fs::create_dir(path.join("minio-primary.json"))
            .await
            .unwrap();
        assert!(matches!(
            ResourceSet::load(&path).await,
            Err(ResourceError::NotAFile { .. })
        ));
    }

    #[tokio::test]
    async fn an_unsupported_resource_schema_is_refused() {
        let contents =
            minio("minio-primary").replace(r#""schema_version": 1"#, r#""schema_version": 9"#);
        let (_guard, path) = directory(&[("minio-primary.json", &contents)]).await;
        assert!(matches!(
            ResourceSet::load(&path).await,
            Err(ResourceError::UnsupportedSchemaVersion { found: 9, .. })
        ));
    }

    #[tokio::test]
    async fn an_unresolvable_connection_id_fails_startup() {
        let (_guard, path) = directory(&[("minio-primary.json", &minio("minio-primary"))]).await;
        let resources = ResourceSet::load(&path).await.unwrap();

        let requirements = BTreeSet::from([ConnectionRequirement::new(
            "minio-replica",
            ResourceKind::Minio,
        )]);
        assert!(matches!(
            resources.verify(&requirements, false),
            Err(ResourceError::Missing { .. })
        ));
    }

    #[tokio::test]
    async fn using_a_resource_as_the_wrong_kind_fails_startup() {
        let (_guard, path) = directory(&[("minio-primary.json", &minio("minio-primary"))]).await;
        let resources = ResourceSet::load(&path).await.unwrap();

        let requirements = BTreeSet::from([ConnectionRequirement::new(
            "minio-primary",
            ResourceKind::Postgres,
        )]);
        assert!(matches!(
            resources.verify(&requirements, false),
            Err(ResourceError::KindMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn strict_deployments_refuse_a_credential_nothing_uses() {
        let (_guard, path) = directory(&[
            ("minio-primary.json", &minio("minio-primary")),
            ("minio-spare.json", &minio("minio-spare")),
        ])
        .await;
        let resources = ResourceSet::load(&path).await.unwrap();
        let requirements = BTreeSet::from([ConnectionRequirement::new(
            "minio-primary",
            ResourceKind::Minio,
        )]);

        assert!(matches!(
            resources.verify(&requirements, true),
            Err(ResourceError::Unused { .. })
        ));
        resources.verify(&requirements, false).unwrap();
    }

    #[tokio::test]
    async fn a_loaded_resource_never_renders_its_credentials() {
        let (_guard, path) = directory(&[("minio-primary.json", &minio("minio-primary"))]).await;
        let resources = ResourceSet::load(&path).await.unwrap();
        let requirement = ConnectionRequirement::new("minio-primary", ResourceKind::Minio);
        let resource = resources.resolve(&requirement).unwrap();

        let connection: MinioConnection = resource.parse().unwrap();
        connection.validate("minio-primary").unwrap();
        assert_eq!(connection.access_key_id.expose(), "minioadmin");

        for rendering in [format!("{resource:?}"), format!("{connection:?}")] {
            assert!(!rendering.contains("minioadmin"), "leaked: {rendering}");
            assert!(!rendering.contains("minio:9000"), "leaked: {rendering}");
        }
    }

    #[tokio::test]
    async fn plaintext_http_must_be_opted_into() {
        let contents =
            minio("minio-primary").replace(r#""allow_http": true"#, r#""allow_http": false"#);
        let (_guard, path) = directory(&[("minio-primary.json", &contents)]).await;
        let resources = ResourceSet::load(&path).await.unwrap();
        let requirement = ConnectionRequirement::new("minio-primary", ResourceKind::Minio);
        let connection: MinioConnection = resources.resolve(&requirement).unwrap().parse().unwrap();

        assert!(connection.validate("minio-primary").is_err());
    }

    #[tokio::test]
    async fn an_unknown_resource_key_is_rejected_rather_than_ignored() {
        let contents = minio("minio-primary").replace(
            r#""allow_http": true"#,
            r#""allow_http": true, "secret_acces_key": "typo""#,
        );
        let (_guard, path) = directory(&[("minio-primary.json", &contents)]).await;
        let resources = ResourceSet::load(&path).await.unwrap();
        let requirement = ConnectionRequirement::new("minio-primary", ResourceKind::Minio);

        let parsed = resources
            .resolve(&requirement)
            .unwrap()
            .parse::<MinioConnection>();
        assert!(parsed.is_err());
    }

    /// Minimal scratch directory helper so the runtime keeps no test-only
    /// dependency on an external crate.
    mod tempdir {
        use std::path::{Path, PathBuf};

        pub struct TempDir(PathBuf);

        impl TempDir {
            #[allow(clippy::new_without_default)]
            pub fn new() -> Self {
                static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                let unique = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let path = std::env::temp_dir()
                    .join(format!("sact-runtime-{}-{unique}", std::process::id()));
                std::fs::create_dir_all(&path).unwrap();
                Self(path)
            }

            pub fn path(&self) -> &Path {
                &self.0
            }
        }

        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }
}
