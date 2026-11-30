//! Shared plumbing for the `com.atproto.space.*` record repo endpoints:
//! auth and parameter checks, error mapping, and JSON shapes.
//!
//! For now, reads are own-account only: the caller must be this PDS's account
//! reading its own repo. Space credential reads (and their response MACs)
//! arrive in a later step.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::Engine;
use serde::Serialize;
use serde_json::{Value, json};

use crate::pds::auth::{AuthType, auth_failure_response, check_user_auth};
use crate::pds::db::{PdsDbError, StatisticKey};
use crate::pds::server::PdsState;
use crate::pds::space::{is_spaces_enabled, spaces_disabled_response};
use crate::pds::user_repo::parse_json_to_dag_cbor;
use crate::pds::xrpc::get_caller_info;
use crate::repo::{DagCborObject, DagCborValue};
use crate::space::SpaceCommit;
use crate::uri::{SpaceUri, is_valid_did};

/// Collections that survive `clearRecords` in the space authority's own repo
/// (system-published space configuration). None are defined yet.
pub const PUBLISHED_COLLECTIONS: &[&str] = &[];

#[derive(Serialize)]
struct XrpcError {
    error: String,
    message: String,
}

pub fn xrpc_error(status: StatusCode, error: &str, message: &str) -> Response {
    (
        status,
        Json(XrpcError {
            error: error.to_string(),
            message: message.to_string(),
        }),
    )
        .into_response()
}

pub fn bad_request(message: &str) -> Response {
    xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", message)
}

/// Map a storage error to its XRPC error response.
pub fn db_error_response(state: &PdsState, endpoint: &str, e: PdsDbError) -> Response {
    match e {
        PdsDbError::SpaceNotFound(_) => xrpc_error(
            StatusCode::BAD_REQUEST,
            "SpaceNotFound",
            "The requested space does not exist",
        ),
        PdsDbError::SpaceRecordNotFound(uri) => xrpc_error(
            StatusCode::BAD_REQUEST,
            "RecordNotFound",
            &format!("Record not found: {}", uri),
        ),
        PdsDbError::SpaceRecordAlreadyExists(uri) => xrpc_error(
            StatusCode::BAD_REQUEST,
            "RecordAlreadyExists",
            &format!("Record already exists: {}", uri),
        ),
        PdsDbError::InvalidCursor(message) => {
            xrpc_error(StatusCode::BAD_REQUEST, "InvalidCursor", &message)
        }
        PdsDbError::InvalidInput(message) => bad_request(&message),
        other => {
            state
                .log
                .error(&format!("[SPACE] [{}] storage error: {}", endpoint, other));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Internal server error",
            )
        }
    }
}

pub fn repo_not_found() -> Response {
    xrpc_error(
        StatusCode::BAD_REQUEST,
        "RepoNotFound",
        "Could not find repo for space",
    )
}

pub fn count_request(state: &PdsState, headers: &HeaderMap, addr: SocketAddr, endpoint: &str) {
    let (ip_address, user_agent) = get_caller_info(headers, Some(addr));
    let _ = state.db.increment_statistic_for_endpoint(&StatisticKey {
        name: format!("xrpc/{}", endpoint),
        ip_address,
        user_agent,
    });
}

/// Return a required, non-empty string parameter.
pub fn required<'a>(value: &'a Option<String>, name: &str) -> Result<&'a str, Response> {
    match value.as_deref() {
        Some(v) if !v.is_empty() => Ok(v),
        _ => Err(bad_request(&format!(
            "Missing required parameter: {}",
            name
        ))),
    }
}

pub fn parse_space(space: &Option<String>) -> Result<SpaceUri, Response> {
    let space = required(space, "space")?;
    SpaceUri::from_string(space)
        .ok_or_else(|| bad_request(&format!("Invalid space uri: {}", space)))
}

/// Return the requested page size, defaulting and enforcing `1..=max`.
pub fn parse_limit(limit: Option<u32>, default: u32, max: u32) -> Result<u32, Response> {
    match limit {
        None => Ok(default),
        Some(l) if (1..=max).contains(&l) => Ok(l),
        Some(_) => Err(bad_request(&format!("limit must be between 1 and {}", max))),
    }
}

fn this_account_did(state: &PdsState) -> Result<String, Response> {
    state.db.get_config_property("UserDid").map_err(|_| {
        xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "User DID not configured",
        )
    })
}

/// Authorize a write to a space repo. The caller must be this account
/// (OAuth) writing to its own repo. Returns the parsed space and repo DID.
pub fn authorize_writer(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
) -> Result<(SpaceUri, String), Response> {
    if !is_spaces_enabled(state) {
        return Err(spaces_disabled_response());
    }
    let auth = check_user_auth(
        state,
        headers,
        Some(&[AuthType::Oauth]),
        "POST",
        &format!("/xrpc/{}", endpoint),
    );
    if !auth.is_authenticated {
        return Err(auth_failure_response(&auth));
    }
    let space = parse_space(space)?;
    let repo = required(repo, "repo")?;
    let did = this_account_did(state)?;
    if repo != did {
        return Err(xrpc_error(
            StatusCode::FORBIDDEN,
            "Forbidden",
            "repo does not match the authenticated user",
        ));
    }
    Ok((space, did))
}

/// Authorize an own-account read of a space repo. Any repo other than this
/// account's reads as not found.
pub fn authorize_reader(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
) -> Result<(SpaceUri, String), Response> {
    if !is_spaces_enabled(state) {
        return Err(spaces_disabled_response());
    }
    let auth = check_user_auth(state, headers, None, "GET", &format!("/xrpc/{}", endpoint));
    if !auth.is_authenticated {
        return Err(auth_failure_response(&auth));
    }
    let space = parse_space(space)?;
    let repo = required(repo, "repo")?;
    if !is_valid_did(repo) {
        return Err(bad_request(&format!("Invalid repo DID: {}", repo)));
    }
    let did = this_account_did(state)?;
    if repo != did {
        return Err(repo_not_found());
    }
    Ok((space, did))
}

/// Convert a JSON record to DAG-CBOR, stamping `$type` with the collection as
/// repo records do.
pub fn record_from_json(collection: &str, record: &Value) -> Result<DagCborObject, Response> {
    let mut record = parse_json_to_dag_cbor(record)
        .map_err(|e| bad_request(&format!("Failed to parse record: {}", e)))?;
    match record.value {
        DagCborValue::Map(ref mut map) => {
            map.insert(
                "$type".to_string(),
                DagCborObject::new_text(collection.to_string()),
            );
        }
        _ => return Err(bad_request("Record must be an object")),
    }
    Ok(record)
}

/// `validationStatus` for a write: lexicons are not validated here.
pub fn validation_status(validate: Option<bool>) -> &'static str {
    if validate == Some(false) {
        "unknown"
    } else {
        "valid"
    }
}

/// `com.atproto.space.defs#commit` as JSON.
pub fn commit_json(commit: &SpaceCommit) -> Value {
    json!({
        "ver": commit.ver,
        "repo": commit.repo,
        "space": commit.space,
        "rev": commit.rev,
        "data": { "$bytes": base64::engine::general_purpose::STANDARD_NO_PAD.encode(commit.data) },
    })
}

/// Stored record bytes as JSON.
pub fn record_value_json(bytes: &[u8]) -> Result<Value, String> {
    DagCborObject::from_bytes(bytes)
        .map(|v| v.to_json_value())
        .map_err(|e| e.to_string())
}
