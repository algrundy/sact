use crate::{
    config::{ExtractionLimits, ObjectScope},
    model::{ExtractionOutput, ParsedDocument},
    recipe::Recipe,
};
use async_trait::async_trait;
use sact_runtime::ServiceError;
use valle_core::objects::ObjectRef;

/// Adapters must enforce limits *during* parsing, not only after allocating.
/// Native parsers/model runtimes that cannot cancel need process isolation.
#[async_trait]
pub trait DocumentReader: Send + Sync {
    fn version(&self) -> &str;
    fn supports(&self, recipe: &Recipe) -> bool;
    async fn check(&self) -> Result<(), ServiceError>;
    async fn read(
        &self,
        bytes: &[u8],
        media_type: &str,
        limits: &ExtractionLimits,
    ) -> Result<ParsedDocument, ServiceError>;
}
/// Page-addressed text from a paginated original (the PDF text layer).
/// Implementations return one NFC-normalized string per page, in order, or
/// fail; they never return a page map with holes.
#[async_trait]
pub trait PageTextReader: Send + Sync {
    fn version(&self) -> &str;
    async fn check(&self) -> Result<(), ServiceError>;
    async fn pages(
        &self,
        bytes: &[u8],
        limits: &crate::config::DocumentTextLimits,
    ) -> Result<Vec<String>, ServiceError>;
}
#[async_trait]
pub trait RecipeExecutor: Send + Sync {
    fn version(&self) -> &str;
    /// Includes reader/selector/schema compatibility, model profile or extension availability.
    fn supports(&self, recipe: &Recipe) -> bool;
    async fn check(&self) -> Result<(), ServiceError>;
    async fn extract(
        &self,
        document: &ParsedDocument,
        recipe: &Recipe,
        limits: &ExtractionLimits,
    ) -> Result<ExtractionOutput, ServiceError>;
}
#[derive(Debug, Clone)]
pub struct CommitIdentity {
    /// Scoped by deployment, authenticated space, binding and invocation idempotency key.
    pub key: String,
    /// Changes if source, recipe, or adapter versions change. Reusing a key with
    /// a different fingerprint must return idempotency_conflict, never overwrite.
    pub fingerprint: String,
}
#[derive(Debug, Clone)]
pub struct StoredExtraction {
    pub object: ObjectRef,
    pub records: u64,
}
#[async_trait]
pub trait ArtifactStore: Send + Sync {
    /// Confirms this store serves exactly these scopes and can reach them.
    async fn check(&self, input: &ObjectScope, output: &ObjectScope) -> Result<(), ServiceError>;
    async fn read(
        &self,
        scope: &ObjectScope,
        source: &ObjectRef,
        maximum_bytes: u64,
    ) -> Result<Vec<u8>, ServiceError>;
    /// Reconcile any earlier ambiguous commit before running expensive extraction again.
    async fn lookup(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
    ) -> Result<Option<StoredExtraction>, ServiceError>;
    /// Commit immutable bytes and the identity mapping durably before returning.
    /// Concurrent duplicate commits must converge; conflicting fingerprints fail.
    /// A transport failure with unknown commit status uses ServiceError::commit_unknown.
    async fn commit(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
        bytes: &[u8],
        records: u64,
    ) -> Result<ObjectRef, ServiceError>;
}
