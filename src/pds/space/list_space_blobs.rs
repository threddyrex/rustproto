//! com.atproto.space.listBlobs endpoint.
//!
//! Lists the CIDs of blobs referenced by a space repo's current records, in
//! ascending order. The cursor is the previous page's last CID.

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
use super::sync_read_auth::authorize_repo_read;
use crate::pds::server::PdsState;

const ENDPOINT: &str = "com.atproto.space.listBlobs";

#[derive(Deserialize)]
pub struct ListSpaceBlobsQuery {
    space: Option<String>,
    repo: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// GET /xrpc/com.atproto.space.listBlobs - List blobs referenced in a space repo.
pub async fn list_space_blobs(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<ListSpaceBlobsQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let (space, repo) =
        match authorize_repo_read(&state, &headers, ENDPOINT, &query.space, &query.repo, None).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    let limit = match parse_limit(query.limit, 500, 1000) {
        Ok(l) => l,
        Err(response) => return response,
    };
    let cursor = query.cursor.as_deref().filter(|c| !c.is_empty());
    let cids = match state
        .db
        .list_space_blobs(&space.to_string(), &repo, cursor, limit)
    {
        Ok(cids) => cids,
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };
    let mut body = json!({ "cids": cids });
    if cids.len() == limit as usize {
        body["cursor"] = json!(cids.last());
    }
    Json(body).into_response()
}
