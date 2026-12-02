//! com.atproto.space.getRepo endpoint.
//!
//! Exports a space repo as a STAR archive (`application/vnd.dasl.star`): the
//! commit followed by every record in path order.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    body::Body,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;

use super::repo_common::*;
use super::sync_read_auth::authorize_sync_read;
use crate::pds::server::PdsState;
use crate::space::{write_repo_star, MacProfile};

const ENDPOINT: &str = "com.atproto.space.getRepo";

#[derive(Deserialize)]
pub struct GetSpaceRepoQuery {
    space: Option<String>,
    repo: Option<String>,
}

/// GET /xrpc/com.atproto.space.getRepo - Export a space repo.
///
/// Returns `RepoNotFound` if the repo has never been written.
pub async fn get_space_repo(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<GetSpaceRepoQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let read =
        match authorize_sync_read(&state, &headers, ENDPOINT, &query.space, &query.repo, None, MacProfile::Commit).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    let (commit, records) = match state.db.get_space_repo_export(&read.space.to_string(), &read.repo) {
        Ok(Some(export)) => export,
        Ok(None) => return repo_not_found(),
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };

    let bytes = match write_repo_star(Vec::new(), &commit, &records) {
        Ok(bytes) => bytes,
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] [GET_REPO] STAR export failed: {}", e));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to export repo",
            );
        }
    };
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.dasl.star")
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    read.commit_response(response, &commit).unwrap_or_else(|response| response)
}
