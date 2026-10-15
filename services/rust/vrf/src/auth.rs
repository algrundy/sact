use axum::http::HeaderMap;
use sact_runtime::{
    MountedToken, ServiceError, ServiceRuntime, VALLE_DEPLOYMENT_HEADER, VALLE_PRINCIPAL_HEADER,
    VALLE_SPACE_HEADER,
};
pub fn authenticate(
    headers: &HeaderMap,
    token: &MountedToken,
    runtime: &ServiceRuntime,
) -> Result<(String, String), ServiceError> {
    let value = |key: &str| headers.get(key).and_then(|v| v.to_str().ok());
    token
        .verify_bearer(value("authorization"))
        .map_err(|_| ServiceError::unauthenticated())?;
    let principal = value(VALLE_PRINCIPAL_HEADER).ok_or_else(ServiceError::unauthenticated)?;
    let space = value(VALLE_SPACE_HEADER).ok_or_else(ServiceError::unauthenticated)?;
    for id in [principal, space] {
        if !valid_identity(id) {
            return Err(ServiceError::unauthenticated());
        }
    }
    if value(VALLE_DEPLOYMENT_HEADER) != Some(runtime.identity.deployment_id.to_string().as_str()) {
        return Err(ServiceError::forbidden());
    }
    Ok((principal.into(), space.into()))
}

pub(crate) fn valid_identity(value: &str) -> bool {
    sact_runtime::validate_caller_token("identity", value).is_ok()
}
