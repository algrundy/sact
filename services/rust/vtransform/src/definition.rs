use anyhow::{Result, ensure};
use valle_core::{
    components::ContractId,
    objects::ContentDigest,
    services::{TransformNamespace, TransformRef, VerifiedTransformDefinition},
};

pub use valle_core::services::TransformDefinition;

/// One catalog row exactly as PostgreSQL returned it. Nothing in it is
/// trusted until [`PinnedDefinition::verify`] has re-derived it from the bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRow {
    pub namespace: TransformNamespace,
    pub transform_id: String,
    pub revision: i32,
    pub digest: String,
    pub input_contract: String,
    pub output_contract: String,
    pub definition: Vec<u8>,
}

/// A definition whose bytes were re-hashed and re-parsed after loading, and
/// whose identity and contracts agree with the row that carried it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedDefinition {
    pub namespace: TransformNamespace,
    pub digest: ContentDigest,
    pub definition: TransformDefinition,
}

impl PinnedDefinition {
    /// Validates a definition file and digests its exact bytes.
    pub fn parse(bytes: &[u8]) -> Result<VerifiedTransformDefinition> {
        VerifiedTransformDefinition::parse(bytes)
    }

    pub fn verify(row: &CatalogRow) -> Result<Self> {
        row.namespace.validate()?;
        let digest = ContentDigest::blake3(row.digest.as_str())?;
        let definition = VerifiedTransformDefinition::verify(&row.definition, &digest)?.definition;
        ensure!(
            definition.id == row.transform_id
                && i64::from(definition.revision) == i64::from(row.revision),
            "catalog row identity does not match its definition"
        );
        ensure!(
            definition.input_contract == ContractId::declared(row.input_contract.as_str())?
                && definition.output_contract
                    == ContractId::declared(row.output_contract.as_str())?,
            "catalog row contracts do not match its definition"
        );
        Ok(Self {
            namespace: row.namespace.clone(),
            digest,
            definition,
        })
    }

    pub fn reference(&self) -> TransformRef {
        TransformRef {
            id: self.definition.id.clone(),
            revision: self.definition.revision,
            digest: self.digest.clone(),
        }
    }

    pub fn matches(&self, reference: &TransformRef) -> bool {
        self.reference() == *reference
    }
}
