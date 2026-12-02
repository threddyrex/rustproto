//! com.atproto.space.getLatestCommit endpoint.
//!
//! Returns a space repo's current commit (revision and set hash digest).
//! Supports own-account and authenticated space credential reads.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    extract::{ConnectInfo, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;

use super::repo_common::*;
use super::sync_read_auth::authorize_sync_read;
use crate::pds::server::PdsState;
use crate::space::MacProfile;

const ENDPOINT: &str = "com.atproto.space.getLatestCommit";

#[derive(Deserialize)]
pub struct GetLatestCommitQuery {
    space: Option<String>,
    repo: Option<String>,
}

/// GET /xrpc/com.atproto.space.getLatestCommit - Get a space repo's commit.
///
/// Returns `{commit}`, or `RepoNotFound` if the repo has never been written.
pub async fn get_latest_commit(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<GetLatestCommitQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let read =
        match authorize_sync_read(&state, &headers, ENDPOINT, &query.space, &query.repo, None, MacProfile::Commit).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    match state.db.get_space_repo_commit(&read.space.to_string(), &read.repo) {
        Ok(Some(commit)) => read.commit_response(Json(json!({ "commit": commit_json(&commit) })).into_response(), &commit).unwrap_or_else(|response| response),
        Ok(None) => repo_not_found(),
        Err(e) => db_error_response(&state, ENDPOINT, e),
    }
}
