//! Shared plumbing for the `com.atproto.space.*` record repo endpoints:
//! auth and parameter checks, error mapping, and JSON shapes.
//!
//! Account-authenticated reads are limited to the caller's own repo.
//! Space credential reads and their response MACs use `sync_read_auth`.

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

use crate::pds::db::{PdsDbError, StatisticKey};
use crate::pds::server::PdsState;
use crate::pds::space::{is_spaces_enabled, spaces_disabled_response};
use crate::pds::oauth::space_permission::{SpaceOperation, SpacePermission};
use crate::pds::user_repo::parse_json_to_dag_cbor;
use crate::pds::xrpc::get_caller_info;
use crate::repo::{DagCborObject, DagCborValue};
use crate::space::SpaceCommit;
use crate::uri::{SpaceUri, is_valid_did};
use crate::ws::DEFAULT_APP_VIEW_HOST_NAME;

/// Collections that survive `clearRecords` in the space authority's own repo
/// (system-published space configuration).
pub const PUBLISHED_COLLECTIONS: &[&str] =
    &["com.atproto.space.policy", "com.atproto.memberspace.member"];

pub fn reject_published_collection(collection: &str) -> Result<(), Response> {
    if PUBLISHED_COLLECTIONS.contains(&collection) {
        return Err(bad_request(
            "Space configuration records cannot be written directly",
        ));
    }
    Ok(())
}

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

async fn live_default_collections(
    state: &Arc<PdsState>,
    space: &SpaceUri,
) -> Option<Vec<String>> {
    let app_view = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    let schema = match state
        .lfs
        .resolve_lexicon_schema(&space.space_type, None, &app_view)
        .await
    {
        Ok(schema) => schema,
        Err(error) => {
            state.log.warning(&format!(
                "[SPACE] failed to resolve space type declaration {}: {error}",
                space.space_type
            ));
            return None;
        }
    };
    let main = schema
        .get("value")
        .and_then(|value| value.get("defs"))
        .or_else(|| schema.get("defs"))
        .and_then(|defs| defs.get("main"))?;
    let collections = main.get("collections")?.as_array()?;
    let mut resolved = Vec::new();
    for collection in collections
        .iter()
        .filter_map(Value::as_str)
        .filter(|collection| SpaceUri::is_valid_nsid(collection))
    {
        let schema = match state
            .lfs
            .resolve_lexicon_schema(collection, None, &app_view)
            .await
        {
            Ok(schema) => schema,
            Err(error) => {
                state.log.warning(&format!(
                    "[SPACE] failed to resolve declared record lexicon {collection}: {error}"
                ));
                continue;
            }
        };
        let record_type = schema
            .get("value")
            .and_then(|value| value.get("defs"))
            .or_else(|| schema.get("defs"))
            .and_then(|defs| defs.get("main"))
            .and_then(|main| main.get("type"))
            .and_then(Value::as_str);
        if record_type == Some("record") {
            resolved.push(collection.to_string());
        }
    }
    Some(resolved)
}

pub(super) async fn authorize_oauth_scope(
    state: &Arc<PdsState>,
    auth: &super::space_lifecycle::AccountAuth,
    space: &SpaceUri,
    operation: SpaceOperation<'_>,
) -> Result<(), Response> {
    let Some(scope) = &auth.oauth_scope else {
        return Ok(());
    };
    let grants: Vec<_> = scope
        .split_whitespace()
        .filter_map(SpacePermission::parse)
        .collect();
    if grants
        .iter()
        .any(|grant| grant.allows(space, &auth.did, operation, None))
    {
        return Ok(());
    }
    let defaults = match operation {
        SpaceOperation::Create(_)
        | SpaceOperation::Update(_)
        | SpaceOperation::Delete(_)
        | SpaceOperation::ReadSelfCollection(_)
            if grants
                .iter()
                .any(SpacePermission::uses_default_collections) =>
        {
            live_default_collections(state, space).await
        }
        _ => None,
    };
    if grants
        .iter()
        .any(|grant| grant.allows(space, &auth.did, operation, defaults.as_deref()))
    {
        return Ok(());
    }
    Err(xrpc_error(
        StatusCode::FORBIDDEN,
        "InsufficientScope",
        "OAuth token does not grant the requested space operation",
    ))
}

const PERSONAL_POLICY: &str = "com.atproto.personalspace.policy";
const MEMBER_POLICY: &str = "com.atproto.memberspace.policy";
const MANAGED_POLICY: &str = "com.atproto.managedspace.policy";

/// Enforce the baseline read/write decisions for current-alpha spaces.
///
/// The authority's account always has read/write access. Personal spaces admit
/// no other account. Member spaces expose independent `publicRead` and
/// `publicWrite` flags. Managed spaces defer each decision to their configured
/// managing app.
pub(super) async fn authorize_current_space_action(
    state: &Arc<PdsState>,
    space: &SpaceUri,
    caller_did: &str,
    write: bool,
) -> Result<(), Response> {
    let stored = match state.db.get_space(&space.to_string()) {
        Ok(space) => space,
        Err(PdsDbError::SpaceNotFound(_)) => return Ok(()),
        Err(error) => return Err(db_error_response(state, "LEGACY_SPACE_AUTH", error)),
    };
    let policy: Value = serde_json::from_str(&stored.policy_json).map_err(|error| {
        state.log.error(&format!("[SPACE] corrupt policy: {error}"));
        xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Stored policy is corrupt",
        )
    })?;
    let owner_did = state.db.get_config_property("UserDid").ok();
    if owner_did
        .as_deref()
        .is_some_and(|owner| caller_did == owner)
        && caller_did == space.authority
    {
        return Ok(());
    }
    match policy.get("$type").and_then(Value::as_str) {
        Some(PERSONAL_POLICY) => Err(xrpc_error(
            StatusCode::FORBIDDEN,
            "NotAuthorized",
            "This personal space is only writable by and readable by its authority",
        )),
        Some(MEMBER_POLICY) => {
            let member_access = state
                .db
                .space_member_access(&space.to_string(), caller_did)
                .map_err(|error| db_error_response(state, "SPACE_POLICY", error))?;
            let allowed = if let Some((can_read, can_write)) = member_access {
                if write { can_write } else { can_read }
            } else {
                policy
                    .get(if write { "publicWrite" } else { "publicRead" })
                    .and_then(Value::as_bool)
                    == Some(true)
            };
            if allowed {
                Ok(())
            } else {
                Err(xrpc_error(
                    StatusCode::FORBIDDEN,
                    "NotAuthorized",
                    if write {
                        "The space policy does not allow public writes"
                    } else {
                        "The space policy does not allow public reads"
                    },
                ))
            }
        }
        Some(MANAGED_POLICY) => {
            let Some(service) = policy.get("managingApp").and_then(Value::as_str) else {
                return Err(xrpc_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "Stored managed policy has no managing app",
                ));
            };
            let decision = if write {
                super::managed_policy::can_write(
                    state,
                    space,
                    service,
                    caller_did,
                )
                .await
            } else {
                super::managed_policy::can_read(
                    state,
                    space,
                    service,
                    Some(caller_did),
                    None,
                )
                .await
            };
            match decision {
                Ok(true) => Ok(()),
                Ok(false) => Err(xrpc_error(
                    StatusCode::FORBIDDEN,
                    "NotAuthorized",
                    "The managing app denied access",
                )),
                Err(error) => {
                    state
                        .log
                        .error(&format!("[SPACE] managing app check failed: {error}"));
                    Err(xrpc_error(
                        StatusCode::BAD_GATEWAY,
                        "UpstreamFailure",
                        "Failed to consult the space's managing app",
                    ))
                }
            }
        }
        Some(_) => Ok(()),
        None => Err(xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Stored policy is corrupt",
        )),
    }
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

/// Authorize a write to this account's repo in a space.
pub async fn authorize_writer(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
    operations: &[SpaceOperation<'_>],
) -> Result<(SpaceUri, String), Response> {
    if !is_spaces_enabled(state) {
        return Err(spaces_disabled_response());
    }
    let auth = super::space_lifecycle::authenticate(state, headers, "POST", endpoint)?;
    let space = parse_space(space)?;
    let caller_did = auth.did.as_str();
    let repo = required(repo, "repo")?;
    let did = this_account_did(state)?;
    if repo != did {
        return Err(xrpc_error(
            StatusCode::FORBIDDEN,
            "Forbidden",
            "repo does not match the authenticated user",
        ));
    }
    if operations.is_empty() {
        return Err(bad_request("At least one space operation is required"));
    }
    for operation in operations {
        authorize_oauth_scope(state, &auth, &space, *operation).await?;
    }
    authorize_current_space_action(state, &space, caller_did, true).await?;
    Ok((space, did))
}

/// Authorize an own-account read of a space repo. Any repo other than this
/// account's reads as not found.
pub async fn authorize_reader(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
    operation: SpaceOperation<'_>,
) -> Result<(SpaceUri, String), Response> {
    if !is_spaces_enabled(state) {
        return Err(spaces_disabled_response());
    }
    let auth = super::space_lifecycle::authenticate(state, headers, "GET", endpoint)?;
    let space = parse_space(space)?;
    let caller_did = auth.did.as_str();
    let repo = required(repo, "repo")?;
    if !is_valid_did(repo) {
        return Err(bad_request(&format!("Invalid repo DID: {}", repo)));
    }
    let did = this_account_did(state)?;
    if repo != did {
        return Err(repo_not_found());
    }
    authorize_oauth_scope(state, &auth, &space, operation).await?;
    authorize_current_space_action(state, &space, caller_did, false).await?;
    Ok((space, did))
}

/// Convert a JSON record to DAG-CBOR, stamping `$type` with the collection as
/// repo records do.
pub fn record_from_json(collection: &str, record: &Value) -> Result<DagCborObject, Response> {
    reject_published_collection(collection)?;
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
