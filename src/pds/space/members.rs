//! Member list mutation for member-governed spaces.

use super::{
    repo_common::{count_request, xrpc_error},
    space_lifecycle::{authenticate, authorize},
};
use crate::{
    pds::{db::PdsDbError, oauth::space_permission::SpaceOperation, server::PdsState},
    uri::{SpaceUri, is_valid_did},
};
use axum::{
    Json,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc};

#[derive(Deserialize)]
pub struct Member {
    did: String,
    read: bool,
    write: bool,
}
#[derive(Deserialize)]
pub struct PutMembers {
    space: String,
    members: Vec<Member>,
}
#[derive(Deserialize)]
pub struct RemoveMembers {
    space: String,
    dids: Vec<String>,
}

#[derive(Deserialize)]
pub struct ListMembers {
    space: String,
}

#[derive(Serialize)]
struct ListedMember {
    did: String,
    read: bool,
    write: bool,
}

fn change(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &str,
    members: Vec<(String, Option<(bool, bool)>)>,
) -> Response {
    if !super::is_spaces_enabled(state) {
        return super::spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    if members.len() > 100 || members.iter().any(|(did, _)| !is_valid_did(did)) {
        return xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Invalid member list",
        );
    }
    let auth = match authenticate(state, headers, "POST", endpoint) {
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
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to check account status: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to check account status",
            );
        }
    }
    let members: Vec<_> = members
        .into_iter()
        .collect::<BTreeMap<_, _>>()
        .into_iter()
        .collect();
    match state.db.change_space_members(&space, &members) {
        Ok(()) => StatusCode::OK.into_response(),
        Err(PdsDbError::SpaceNotFound(_)) => {
            xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found")
        }
        Err(PdsDbError::SpacePolicyMismatch) => xrpc_error(
            StatusCode::BAD_REQUEST,
            "PolicyMismatch",
            "Space does not have a member policy",
        ),
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to update members: {e}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to update members",
            )
        }
    }
}

pub async fn put_members(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<PutMembers>,
) -> Response {
    const METHOD: &str = "com.atproto.memberspace.putMembers";
    count_request(&state, &headers, addr, METHOD);
    change(
        &state,
        &headers,
        METHOD,
        &body.space,
        body.members
            .into_iter()
            .map(|m| (m.did, Some((m.read, m.write))))
            .collect(),
    )
}

pub async fn remove_members(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<RemoveMembers>,
) -> Response {
    const METHOD: &str = "com.atproto.memberspace.removeMembers";
    count_request(&state, &headers, addr, METHOD);
    change(
        &state,
        &headers,
        METHOD,
        &body.space,
        body.dids.into_iter().map(|did| (did, None)).collect(),
    )
}

pub async fn list_members(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<ListMembers>,
) -> Response {
    const METHOD: &str = "com.atproto.memberspace.listMembers";
    count_request(&state, &headers, addr, METHOD);
    if !super::is_spaces_enabled(&state) {
        return super::spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&query.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    let auth = match authenticate(&state, &headers, "GET", METHOD) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if let Err(r) = authorize(&auth, &space, SpaceOperation::ReadSelf) {
        return r;
    }
    match state.db.list_space_members(&query.space) {
        Ok(members) => Json(serde_json::json!({
            "members": members.into_iter().map(|(did, read, write)| ListedMember { did, read, write }).collect::<Vec<_>>()
        })).into_response(),
        Err(PdsDbError::SpaceNotFound(_)) => {
            xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found")
        }
        Err(PdsDbError::SpacePolicyMismatch) => xrpc_error(
            StatusCode::BAD_REQUEST,
            "PolicyMismatch",
            "Space does not have a member policy",
        ),
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to list members: {e}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to list members",
            )
        }
    }
}
