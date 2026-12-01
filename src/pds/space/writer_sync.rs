//! Space authority writer sequencing and discovery.

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Json,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE_NO_PAD},
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    get_space_credential::resolve_issuer_public_key,
    repo_common::{count_request, db_error_response, parse_limit, xrpc_error},
    space_lifecycle::{authenticate, authorize},
    sync_read_auth::verify_credential,
};
use crate::{
    pds::{
        auth::{extract_bearer_token, verify_service_auth_token},
        db::{PdsDbError, space_rev_timestamp_micros},
        oauth::space_permission::SpaceOperation,
        server::PdsState,
    },
    space::space_credential_from_authorization,
    uri::{SpaceUri, is_valid_did},
};

const NOTIFY: &str = "com.atproto.space.notifyRepoUpdate";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoUpdate {
    space: String,
    repo: String,
    repo_rev: String,
    data: Value,
}

#[derive(Deserialize)]
pub struct ListWriters {
    space: String,
    limit: Option<u32>,
    cursor: Option<String>,
}

#[derive(Deserialize)]
pub struct RemoveWriter {
    space: String,
    repo: String,
}

#[derive(Deserialize)]
pub struct DeleteSpace {
    space: String,
}

async fn verify_service(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    issuer: &str,
    audience: &str,
) -> Result<(), Response> {
    let invalid = || {
        xrpc_error(
            StatusCode::UNAUTHORIZED,
            "InvalidToken",
            "Invalid service authentication",
        )
    };
    let token = extract_bearer_token(headers).ok_or_else(invalid)?;
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(invalid());
    }
    let parse = |s| {
        URL_SAFE_NO_PAD
            .decode(s)
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
    };
    let (Some(header), Some(payload)) = (parse(parts[0]), parse(parts[1])) else {
        return Err(invalid());
    };
    let aud = payload["aud"].as_str();
    if payload["iss"].as_str() != Some(issuer)
        || !(aud == Some(audience) || aud == Some(format!("{audience}#atproto_pds").as_str()))
        || payload
            .get("lxm")
            .is_some_and(|v| v.as_str() != Some(NOTIFY))
        || payload["exp"]
            .as_i64()
            .is_none_or(|v| v <= chrono::Utc::now().timestamp())
        || header.get("crit").is_some()
    {
        return Err(invalid());
    }
    let key = resolve_issuer_public_key(state, issuer)
        .await
        .map_err(|e| {
            state
                .log
                .error(&format!("[SPACE] Writer key resolution failed: {e}"));
            invalid()
        })?;
    let bytes = key
        .strip_prefix('z')
        .and_then(|v| bs58::decode(v).into_vec().ok())
        .ok_or_else(invalid)?;
    let alg = if bytes.starts_with(&[0x80, 0x24]) {
        "ES256"
    } else if bytes.starts_with(&[0xe7, 0x01]) {
        "ES256K"
    } else {
        return Err(invalid());
    };
    if header["alg"].as_str() != Some(alg)
        || !matches!(verify_service_auth_token(&token, &key), Ok(true))
    {
        return Err(invalid());
    }
    Ok(())
}

/// Apply a writer notice through the same policy and sequence path for local and remote writers.
pub(super) async fn process_update(
    state: &Arc<PdsState>,
    space: &SpaceUri,
    repo: &str,
    repo_rev: &str,
    data: &[u8],
) -> Result<(), Response> {
    let local = state
        .db
        .get_config_property("UserDid")
        .map_err(|e| db_error_response(state, NOTIFY, e))?;
    if space.authority != local {
        return Err(xrpc_error(
            StatusCode::BAD_REQUEST,
            "SpaceNotFound",
            "Space not found",
        ));
    }
    let timestamp = space_rev_timestamp_micros(repo_rev).ok_or_else(|| {
        xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Invalid repo revision",
        )
    })?;
    if timestamp > (chrono::Utc::now().timestamp_micros() as u64).saturating_add(300_000_000) {
        return Err(xrpc_error(
            StatusCode::BAD_REQUEST,
            "FutureRev",
            "Repo revision is in the future",
        ));
    }
    if data.len() != 32 || !is_valid_did(repo) {
        return Err(xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Invalid repo update",
        ));
    }
    let stored = state
        .db
        .get_space(&space.to_string())
        .map_err(|e| db_error_response(state, NOTIFY, e))?;
    let policy: Value = serde_json::from_str(&stored.policy_json).map_err(|e| {
        state.log.error(&format!("[SPACE] Corrupt policy: {e}"));
        xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Stored policy is corrupt",
        )
    })?;
    if repo != space.authority {
        match policy["$type"].as_str() {
            Some("com.atproto.memberspace.policy") => {}
            Some("com.atproto.managedspace.policy") => {
                let service = policy["managingApp"].as_str().ok_or_else(|| {
                    xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Stored policy is corrupt",
                    )
                })?;
                let allowed = super::managed_policy::can_write(state, space, service, repo)
                    .await
                    .map_err(|e| {
                        state.log.error(&format!(
                            "[SPACE] Managing service access check failed: {e}"
                        ));
                        xrpc_error(
                            StatusCode::BAD_GATEWAY,
                            "UpstreamFailure",
                            "Managing service did not answer",
                        )
                    })?;
                if !allowed {
                    return Err(xrpc_error(
                        StatusCode::FORBIDDEN,
                        "NotAuthorized",
                        "Repo is not authorized to write",
                    ));
                }
            }
            _ => {
                return Err(xrpc_error(
                    StatusCode::FORBIDDEN,
                    "NotAuthorized",
                    "Repo is not authorized to write",
                ));
            }
        }
    }
    match state.db.record_space_writer(
        &space.to_string(),
        repo,
        repo_rev,
        data,
        &stored.policy_json,
    ) {
        Ok(_) => Ok(()),
        Err(PdsDbError::InvalidInput(message)) if message == "Repo is not authorized to write" => {
            Err(xrpc_error(StatusCode::FORBIDDEN, "NotAuthorized", &message))
        }
        Err(PdsDbError::InvalidInput(message)) if message == "Space policy changed; retry" => Err(
            xrpc_error(StatusCode::SERVICE_UNAVAILABLE, "UpstreamFailure", &message),
        ),
        Err(e) => Err(db_error_response(state, NOTIFY, e)),
    }
}

pub async fn notify_repo_update(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<RepoUpdate>,
) -> Response {
    count_request(&state, &headers, addr, NOTIFY);
    if !super::is_spaces_enabled(&state) {
        return super::spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&body.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    if !is_valid_did(&body.repo) {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid repo");
    }
    if let Err(response) = verify_service(&state, &headers, &body.repo, &space.authority).await {
        return response;
    }
    let Some(encoded) = body.data["$bytes"].as_str() else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid data");
    };
    let Ok(data) = STANDARD_NO_PAD
        .decode(encoded)
        .or_else(|_| STANDARD.decode(encoded))
    else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid data");
    };
    match process_update(&state, &space, &body.repo, &body.repo_rev, &data).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(response) => response,
    }
}

pub async fn list_writers(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<ListWriters>,
) -> Response {
    const METHOD: &str = "com.atproto.space.listWriters";
    count_request(&state, &headers, addr, METHOD);
    if !super::is_spaces_enabled(&state) {
        return super::spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&query.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(space_credential_from_authorization);
    let Some(token) = token else {
        return xrpc_error(
            StatusCode::UNAUTHORIZED,
            "InvalidCredential",
            "Space credential required",
        );
    };
    if let Err(response) =
        verify_credential(&state, &headers, token, &space, &space.authority).await
    {
        return response;
    }
    let local = match state.db.get_config_property("UserDid") {
        Ok(v) => v,
        Err(e) => return db_error_response(&state, METHOD, e),
    };
    if local != space.authority {
        return xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found");
    }
    if let Err(e) = state.db.get_space(&query.space) {
        return db_error_response(&state, METHOD, e);
    }
    match state.db.get_config_property_bool("UserIsActive") {
        Ok(false) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "RepoDeactivated",
                "Account is deactivated",
            );
        }
        Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
        Err(e) => return db_error_response(&state, METHOD, e),
    }
    let limit = match parse_limit(query.limit, 100, 1000) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let writers = match state.db.list_space_writers(
        &query.space,
        query.cursor.as_deref().unwrap_or(""),
        limit,
    ) {
        Ok(v) => v,
        Err(e) => return db_error_response(&state, METHOD, e),
    };
    let cursor = writers.last().map(|w| w.space_rev.clone());
    let mut repos = Vec::new();
    for writer in writers {
        match (writer.repo_rev, writer.data) {
            (Some(rev), Some(data)) => repos.push(json!({"$type":"com.atproto.space.defs#repoWrite","repo":writer.repo,"repoRev":rev,"data":{"$bytes":STANDARD_NO_PAD.encode(data)},"spaceRev":writer.space_rev})),
            (None, None) => repos.push(json!({"$type":"com.atproto.space.defs#repoRemoved","repo":writer.repo,"spaceRev":writer.space_rev})),
            _ => return xrpc_error(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", "Stored writer state is corrupt"),
        }
    }
    let mut result = json!({"repos":repos});
    if let Some(cursor) = cursor {
        result["cursor"] = json!(cursor);
    }
    Json(result).into_response()
}

pub async fn remove_writer(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<RemoveWriter>,
) -> Response {
    const METHOD: &str = "com.atproto.space.removeWriter";
    count_request(&state, &headers, addr, METHOD);
    if !super::is_spaces_enabled(&state) {
        return super::spaces_disabled_response();
    }

    let Some(space) = SpaceUri::from_string(&body.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    if !is_valid_did(&body.repo) {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid repo");
    }
    let auth = match authenticate(&state, &headers, "POST", METHOD) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if let Err(r) = authorize(&auth, &space, SpaceOperation::ManageUpdate) {
        return r;
    }
    match state.db.get_config_property_bool("UserIsActive") {
        Ok(false) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "RepoDeactivated",
                "Account is deactivated",
            );
        }
        Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
        Err(e) => return db_error_response(&state, METHOD, e),
    }
    match state.db.remove_space_writer(&body.space, &body.repo) {
        Ok(_) => StatusCode::OK.into_response(),
        Err(e) => db_error_response(&state, METHOD, e),
    }
}

pub async fn delete_current_space(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<DeleteSpace>,
) -> Response {
    const METHOD: &str = "com.atproto.space.deleteSpace";
    count_request(&state, &headers, addr, METHOD);
    if !super::is_spaces_enabled(&state) {
        return super::spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&body.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    let auth = match authenticate(&state, &headers, "POST", METHOD) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if let Err(r) = authorize(&auth, &space, SpaceOperation::ManageDelete) {
        return r;
    }
    match state.db.get_config_property_bool("UserIsActive") {
        Ok(false) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "RepoDeactivated",
                "Account is deactivated",
            );
        }
        Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
        Err(e) => return db_error_response(&state, METHOD, e),
    }
    match state.db.delete_current_space(&body.space, &space.authority) {
        Ok(()) => StatusCode::OK.into_response(),
        Err(e) => db_error_response(&state, METHOD, e),
    }
}
