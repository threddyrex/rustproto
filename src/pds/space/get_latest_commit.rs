//! com.atproto.space.getLatestCommit endpoint.
//!
//! Returns a space repo's current commit (revision and set hash digest).
//! Own-account reads only for now.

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
use crate::pds::server::PdsState;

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
    let (space, repo) =
        match authorize_reader(&state, &headers, ENDPOINT, &query.space, &query.repo) {
            Ok(v) => v,
            Err(response) => return response,
        };
    match state.db.get_space_repo_commit(&space.to_string(), &repo) {
        Ok(Some(commit)) => Json(json!({ "commit": commit_json(&commit) })).into_response(),
        Ok(None) => repo_not_found(),
        Err(e) => db_error_response(&state, ENDPOINT, e),
    }
}
