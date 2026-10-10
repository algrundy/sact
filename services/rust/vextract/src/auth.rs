use async_trait::async_trait;
use sact_runtime::{MountedToken, Secret, ServiceError};
use uuid::Uuid;

#[derive(Debug, Default)]
pub struct PresentedCredential {
    pub authorization: Option<Secret<String>>,
    pub principal_id: Option<String>,
    pub space_id: Option<String>,
    pub deployment_id: Option<String>,
}
#[derive(Debug)]
pub struct AuthenticatedContext {
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Uuid,
}
#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(
        &self,
        credential: &PresentedCredential,
    ) -> Result<AuthenticatedContext, ServiceError>;
}
pub struct DenyAll;
#[async_trait]
impl Authenticator for DenyAll {
    async fn authenticate(
        &self,
        _: &PresentedCredential,
    ) -> Result<AuthenticatedContext, ServiceError> {
        Err(ServiceError::unauthenticated())
    }
}
pub struct MountedAuthenticator {
    token: MountedToken,
    deployment_id: Uuid,
}
impl MountedAuthenticator {
    pub fn new(token: MountedToken, deployment_id: Uuid) -> Self {
        Self {
            token,
            deployment_id,
        }
    }
}
#[async_trait]
impl Authenticator for MountedAuthenticator {
    async fn authenticate(
        &self,
        credential: &PresentedCredential,
    ) -> Result<AuthenticatedContext, ServiceError> {
        self.token
            .verify_bearer(
                credential
                    .authorization
                    .as_ref()
                    .map(|s| s.expose().as_str()),
            )
            .map_err(|_| ServiceError::unauthenticated())?;
        let principal_id = credential
            .principal_id
            .as_ref()
            .ok_or_else(ServiceError::unauthenticated)?;
        let space_id = credential
            .space_id
            .as_ref()
            .ok_or_else(ServiceError::unauthenticated)?;
        let deployment_id = credential
            .deployment_id
            .as_ref()
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or_else(ServiceError::unauthenticated)?;
        for (name, value) in [("principal", principal_id), ("space", space_id)] {
            validate_caller_token(name, value).map_err(|_| ServiceError::unauthenticated())?;
        }
        if deployment_id != self.deployment_id {
            return Err(ServiceError::forbidden());
        }
        Ok(AuthenticatedContext {
            principal_id: principal_id.clone(),
            space_id: space_id.clone(),
            deployment_id,
        })
    }
}

/// Principal and space ids use Valle's token grammar, which also permits ':'.
/// Vworker presents public jobs as `valle:vworker` in space `valle:public`;
/// Sact's narrower configuration-identifier grammar would refuse every one.
pub fn validate_caller_token(label: &str, value: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !value.is_empty() && value.len() <= 128,
        "{label} must contain between 1 and 128 characters"
    );
    anyhow::ensure!(
        value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':')),
        "{label} may contain only ASCII letters, digits, '.', '_', '-', and ':'"
    );
    Ok(())
}
