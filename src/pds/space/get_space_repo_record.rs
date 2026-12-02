//! com.atproto.space.getRecord endpoint.
//!
//! Reads one record from a space repo.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;

use super::repo_common::*;
use super::sync_read_auth::authorize_sync_read;
use crate::pds::server::PdsState;
use crate::space::MacProfile;
use crate::uri::SpaceRecordUri;

const ENDPOINT: &str = "com.atproto.space.getRecord";

#[derive(Deserialize)]
pub struct GetSpaceRecordQuery {
    space: Option<String>,
    repo: Option<String>,
    collection: Option<String>,
    rkey: Option<String>,
}

/// GET /xrpc/com.atproto.space.getRecord - Get a record from a space repo.
///
/// Returns `{uri, cid, value}`, or `RecordNotFound`.
pub async fn get_space_repo_record(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<GetSpaceRecordQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let read =
        match authorize_sync_read(&state, &headers, ENDPOINT, &query.space, &query.repo, query.collection.as_deref(), MacProfile::Record).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    let (collection, rkey) = match (
        required(&query.collection, "collection"),
        required(&query.rkey, "rkey"),
    ) {
        (Ok(c), Ok(r)) => (c, r),
        (Err(response), _) | (_, Err(response)) => return response,
    };
    let record = match state
        .db
        .get_space_record(&read.space.to_string(), &read.repo, collection, rkey)
    {
        Ok(Some(record)) => record,
        Ok(None) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "RecordNotFound",
                &format!("Could not locate record: {}/{}", collection, rkey),
            );
        }
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };
    let value = match record_value_json(&record.value) {
        Ok(v) => v,
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] [GET_RECORD] corrupt record bytes: {}", e));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to decode record",
            );
        }
    };
    let uri = SpaceRecordUri::from_space_uri(&read.space, &read.repo, collection, rkey).to_string();
    let response = Json(json!({
        "uri": uri,
        "cid": record.cid,
        "value": value,
    }))
    .into_response();
    read.record_response(response, &uri, &record.cid).unwrap_or_else(|response| response)
}
