//! Managed space policy decisions from the configured managing service.

use super::safe_fetch::{client_for, json_response};
use crate::{
    pds::{auth::sign_service_auth_token, server::PdsState},
    uri::SpaceUri,
    ws::DEFAULT_APP_VIEW_HOST_NAME,
};
use std::sync::Arc;

pub async fn can_read(
    state: &Arc<PdsState>,
    space: &SpaceUri,
    service: &str,
    repo: Option<&str>,
    client_id: Option<&str>,
) -> Result<bool, String> {
    check_access(state, space, service, repo, client_id, false).await
}

pub async fn can_write(
    state: &Arc<PdsState>,
    space: &SpaceUri,
    service: &str,
    repo: &str,
) -> Result<bool, String> {
    check_access(state, space, service, Some(repo), None, true).await
}

async fn check_access(
    state: &Arc<PdsState>,
    space: &SpaceUri,
    service: &str,
    repo: Option<&str>,
    client_id: Option<&str>,
    write: bool,
) -> Result<bool, String> {
    let (did, fragment) = service.split_once('#').ok_or("Invalid managing service")?;
    let app_view = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    let doc = state
        .lfs
        .resolve_actor_info(did, None, &app_view)
        .await
        .map_err(|e| format!("Managing service DID resolution failed: {e}"))?
        .did_doc
        .ok_or("Managing service has no DID document")?;
    let doc: serde_json::Value =
        serde_json::from_str(&doc).map_err(|_| "Invalid managing service DID document")?;
    let endpoint = doc["service"]
        .as_array()
        .and_then(|services| {
            services.iter().find(|entry| {
                entry["id"]
                    .as_str()
                    .is_some_and(|id| id == service || id == format!("#{fragment}"))
            })
        })
        .and_then(|entry| entry["serviceEndpoint"].as_str())
        .ok_or("Managing service endpoint not found")?;
    let private = state
        .db
        .get_config_property("UserPrivateKeyMultibase")
        .map_err(|_| "Signing key not configured")?;
    let method = "com.atproto.managedspace.checkAccess";
    let auth = sign_service_auth_token(&private, &space.authority, service, Some(method), 60)
        .map_err(|e| format!("Failed to sign managing service request: {e}"))?;
    let (client, mut url) = client_for(&endpoint).await?;
    url.set_path(&format!("/xrpc/{method}"));
    url.set_query(None);
    {
        let mut query = url.query_pairs_mut();
        query.append_pair("space", &space.to_string());
        if let Some(repo) = repo {
            query.append_pair("repo", repo);
        }
        if let Some(client_id) = client_id {
            query.append_pair("clientId", client_id);
        }
    }
    let response = client
        .get(url)
        .bearer_auth(auth)
        .send()
        .await
        .map_err(|_| "Managing service request failed")?;
    let body = json_response(response).await?;
    let read = body["read"]
        .as_bool()
        .ok_or("Managing service response missing read")?;
    let writable = body["write"]
        .as_bool()
        .ok_or("Managing service response missing write")?;
    Ok(if write { writable } else { read })
}
