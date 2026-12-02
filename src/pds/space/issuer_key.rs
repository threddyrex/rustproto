use std::sync::Arc;

use crate::{
    pds::{auth::extract_atproto_public_key, server::PdsState},
    ws::DEFAULT_APP_VIEW_HOST_NAME,
};

pub(super) async fn resolve_issuer_public_key(
    state: &Arc<PdsState>,
    issuer: &str,
) -> Result<String, String> {
    if let Ok(user_did) = state.db.get_config_property("UserDid") {
        if !user_did.is_empty() && issuer == user_did {
            return state
                .db
                .get_config_property("UserPublicKeyMultibase")
                .map_err(|_| "Signing key not configured".to_string());
        }
    }

    let app_view_host_name = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    let did_doc = state
        .lfs
        .resolve_actor_info(issuer, None, &app_view_host_name)
        .await
        .ok()
        .and_then(|info| info.did_doc)
        .ok_or_else(|| format!("Failed to resolve DID document for issuer '{}'", issuer))?;

    extract_atproto_public_key(&did_doc).ok_or_else(|| {
        format!(
            "No atproto signing key in DID document for issuer '{}'",
            issuer
        )
    })
}
