//! com.atproto.space.getBlob endpoint.
//!
//! Serves a blob only when a record in the given space repo references it.
//! Responses are forced to download and sandboxed.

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
use super::sync_read_auth::authorize_repo_read;
use crate::pds::blob_db::{BlobDb, BlobDbError, create_blob_db};
use crate::pds::server::PdsState;

const ENDPOINT: &str = "com.atproto.space.getBlob";

#[derive(Deserialize)]
pub struct GetSpaceBlobQuery {
    space: Option<String>,
    repo: Option<String>,
    cid: Option<String>,
}

fn blob_not_found() -> Response {
    xrpc_error(StatusCode::BAD_REQUEST, "BlobNotFound", "Blob not found")
}

/// GET /xrpc/com.atproto.space.getBlob - Download a blob referenced in a space.
pub async fn get_space_blob(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<GetSpaceBlobQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let (space, repo) =
        match authorize_repo_read(&state, &headers, ENDPOINT, &query.space, &query.repo, None).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    let cid = match required(&query.cid, "cid") {
        Ok(c) => c,
        Err(response) => return response,
    };

    match state.db.is_blob_in_space(&space.to_string(), &repo, cid) {
        Ok(true) => {}
        Ok(false) => return blob_not_found(),
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    }
    let blob = match state.db.get_blob_by_cid(cid) {
        Ok(Some(blob)) => blob,
        Ok(None) => return blob_not_found(),
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };
    let blob_db = match create_blob_db(&state.lfs, state.log, &state.db) {
        Ok(db) => db,
        Err(e) => {
            state.log.error(&format!("[SPACE] [GET_BLOB] storage initialization failed: {}", e));
            return xrpc_error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "Blob storage unavailable");
        }
    };
    let bytes = match blob_db.get_blob_bytes(cid).await {
        Ok(bytes) => bytes,
        Err(BlobDbError::NotFound(_)) => return blob_not_found(),
        Err(e) => {
            state.log.error(&format!(
                "[SPACE] [GET_BLOB] failed to read bytes for {}: {}",
                cid, e
            ));
            return xrpc_error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "Blob storage unavailable");
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, blob.content_type)
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{}\"", cid),
        )
        .header(
            header::CONTENT_SECURITY_POLICY,
            "default-src 'none'; sandbox",
        )
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
