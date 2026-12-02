//! com.atproto.space.clearRecords endpoint.
//!
//! Deletes every record in this account's repo within a space. In the space
//! authority's own repo, system-published configuration collections are kept.
//! The space itself is never deleted, and the revision keeps advancing.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    extract::{ConnectInfo, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use serde::Deserialize;

use super::repo_common::*;
use crate::pds::oauth::space_permission::SpaceOperation;
use crate::pds::server::PdsState;

const ENDPOINT: &str = "com.atproto.space.clearRecords";

#[derive(Deserialize)]
pub struct ClearRecordsRequest {
    repo: Option<String>,
    space: Option<String>,
}

/// POST /xrpc/com.atproto.space.clearRecords - Delete all records in a space repo.
///
/// Requires OAuth, and `repo` must be the authenticated account. Returns `{}`.
pub async fn clear_records(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<ClearRecordsRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let (space, repo) = match authorize_writer(
        &state,
        &headers,
        ENDPOINT,
        &body.space,
        &body.repo,
        &[SpaceOperation::Delete("*")],
    )
    .await
    {
        Ok(v) => v,
        Err(response) => return response,
    };
    let keep: &[&str] = if space.authority == repo {
        PUBLISHED_COLLECTIONS
    } else {
        &[]
    };
    match state.db.clear_space_records(&space, &repo, keep) {
        Ok(commit) => {
            if let Some(commit) = commit {
                state.log.info(&format!(
                    "[SPACE] [CLEAR_RECORDS] {} {} rev {}",
                    commit.space, commit.repo, commit.rev
                ));
            }
            Json(serde_json::json!({})).into_response()
        }
        Err(e) => db_error_response(&state, ENDPOINT, e),
    }
}
