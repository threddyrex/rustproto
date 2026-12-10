//! com.atproto.sync.getBlob endpoint.
//!
//! Downloads a blob by CID.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    body::Body,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};

use crate::pds::blob_db::{BlobDb, create_blob_db};
use crate::pds::db::StatisticKey;
use crate::pds::server::PdsState;
use super::{get_caller_info};

/// Query parameters for getBlob.
#[derive(Deserialize)]
pub struct GetBlobQuery {
    /// Repository DID (optional, defaults to local user).
    #[allow(dead_code)]
    did: Option<String>,
    /// CID of the blob to download.
    cid: Option<String>,
}

/// Error response for getBlob.
#[derive(Serialize)]
pub struct GetBlobError {
    error: String,
    message: String,
}

/// GET /xrpc/com.atproto.sync.getBlob - Download a blob.
///
/// Returns the raw bytes of a blob by its CID.
///
/// # Query Parameters
///
/// * `did` - Optional repository DID (defaults to local user)
/// * `cid` - CID of the blob to download (required)
///
/// # Returns
///
/// * `200 OK` with blob bytes and appropriate Content-Type
/// * `400 Bad Request` if CID is missing
/// * `404 Not Found` if blob does not exist
pub async fn get_blob(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<GetBlobQuery>,
) -> Response {
    // Get caller info for statistics
    let (ip_address, user_agent) = get_caller_info(&headers, Some(addr));

    // Increment statistics
    let stat_key = StatisticKey {
        name: "xrpc/com.atproto.sync.getBlob".to_string(),
        ip_address,
        user_agent,
    };
    let _ = state.db.increment_statistic_for_endpoint(&stat_key);

    // Validate CID parameter
    let cid = match &query.cid {
        Some(c) if !c.is_empty() => c,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(GetBlobError {
                    error: "InvalidRequest".to_string(),
                    message: "Missing cid".to_string(),
                }),
            )
                .into_response();
        }
    };

    // Check if blob exists in database
    let blob_exists = match state.db.blob_exists(cid) {
        Ok(exists) => exists,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(GetBlobError {
                    error: "InternalError".to_string(),
                    message: format!("Failed to check blob existence: {}", e),
                }),
            )
                .into_response();
        }
    };

    if !blob_exists {
        return (
            StatusCode::NOT_FOUND,
            Json(GetBlobError {
                error: "NotFound".to_string(),
                message: "Blob not found".to_string(),
            }),
        )
            .into_response();
    }

    // Blobs referenced only by permissioned space records are served solely
    // through com.atproto.space.getBlob.
    match state.db.is_private_space_blob(cid) {
        Ok(false) => {}
        Ok(true) => {
            return (
                StatusCode::NOT_FOUND,
                Json(GetBlobError {
                    error: "NotFound".to_string(),
                    message: "Blob not found".to_string(),
                }),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(GetBlobError {
                    error: "InternalError".to_string(),
                    message: format!("Failed to check blob existence: {}", e),
                }),
            )
                .into_response();
        }
    }

    // Check if blob bytes exist in the configured storage.
    let blob_db = match create_blob_db(&state.lfs, state.log, &state.db) {
        Ok(db) => db,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(GetBlobError {
                    error: "InternalError".to_string(),
                    message: format!("Failed to initialize blob storage: {}", e),
                }),
            ).into_response();
        }
    };
    match blob_db.has_blob_bytes(cid).await {
        Ok(true) => {}
        Ok(false) => {
            return (
                StatusCode::NOT_FOUND,
                Json(GetBlobError {
                    error: "NotFound".to_string(),
                    message: "Blob not found".to_string(),
                }),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(GetBlobError {
                    error: "InternalError".to_string(),
                    message: format!("Failed to check blob existence: {}", e),
                }),
            )
                .into_response();
        }
    }

    // Get blob metadata
    let blob = match state.db.get_blob_by_cid(cid) {
        Ok(Some(b)) => b,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(GetBlobError {
                    error: "NotFound".to_string(),
                    message: "Blob not found".to_string(),
                }),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(GetBlobError {
                    error: "InternalError".to_string(),
                    message: format!("Failed to get blob metadata: {}", e),
                }),
            )
                .into_response();
        }
    };

    // Get blob bytes
    let blob_bytes = match blob_db.get_blob_bytes(cid).await {
        Ok(bytes) => bytes,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(GetBlobError {
                    error: "InternalError".to_string(),
                    message: format!("Failed to read blob bytes: {}", e),
                }),
            )
                .into_response();
        }
    };

    // Build response with content type and length headers
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, blob.content_type)
        .header(header::CONTENT_LENGTH, blob.content_length.to_string())
        .body(Body::from(blob_bytes))
        .unwrap_or_else(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to build response",
            )
                .into_response()
        })
}
