//! com.atproto.space.deleteRecord endpoint.
//!
//! Deletes a record from this account's repo within a permissioned space.
//! Idempotent: deleting an absent record succeeds without creating a commit.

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
use crate::pds::db::SpaceWrite;
use crate::pds::oauth::space_permission::SpaceOperation;
use crate::pds::server::PdsState;

const ENDPOINT: &str = "com.atproto.space.deleteRecord";

#[derive(Deserialize)]
pub struct DeleteSpaceRecordRequest {
    repo: Option<String>,
    space: Option<String>,
    collection: Option<String>,
    rkey: Option<String>,
}

/// POST /xrpc/com.atproto.space.deleteRecord - Delete a record in a space.
///
/// Requires OAuth, and `repo` must be the authenticated account. Returns `{}`.
pub async fn delete_space_record(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<DeleteSpaceRecordRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let (collection, rkey) = match (
        required(&body.collection, "collection"),
        required(&body.rkey, "rkey"),
    ) {
        (Ok(c), Ok(r)) => (c.to_string(), r.to_string()),
        (Err(response), _) | (_, Err(response)) => return response,
    };
    if let Err(response) = reject_published_collection(&collection) {
        return response;
    }
    let (space, repo) = match authorize_writer(
        &state,
        &headers,
        ENDPOINT,
        &body.space,
        &body.repo,
        &[SpaceOperation::Delete(&collection)],
    )
    .await
    {
        Ok(v) => v,
        Err(response) => return response,
    };

    match state.db.apply_space_writes(
        &space,
        &repo,
        vec![SpaceWrite::DeleteIfExists { collection, rkey }],
    ) {
        Ok(outcome) => {
            if let Some(commit) = outcome.commit {
                state.log.info(&format!(
                    "[SPACE] [DELETE_RECORD] {} {} rev {}",
                    commit.space, commit.repo, commit.rev
                ));
            }
            Json(serde_json::json!({})).into_response()
        }
        Err(e) => db_error_response(&state, ENDPOINT, e),
    }
}
