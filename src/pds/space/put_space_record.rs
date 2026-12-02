//! com.atproto.space.putRecord endpoint.
//!
//! Creates or replaces a record in this account's repo within a permissioned
//! space, as one commit. Whether the record existed is decided inside the
//! write transaction.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    extract::{ConnectInfo, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};

use super::repo_common::*;
use crate::pds::db::{PdsDbError, SpaceWrite, SpaceWriteResult};
use crate::pds::oauth::space_permission::SpaceOperation;
use crate::pds::server::PdsState;

const ENDPOINT: &str = "com.atproto.space.putRecord";

#[derive(Deserialize)]
pub struct PutSpaceRecordRequest {
    repo: Option<String>,
    space: Option<String>,
    collection: Option<String>,
    rkey: Option<String>,
    record: Option<serde_json::Value>,
    /// Lexicons are not validated; only affects `validationStatus`.
    validate: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PutSpaceRecordResponse {
    uri: String,
    cid: String,
    validation_status: String,
}

/// POST /xrpc/com.atproto.space.putRecord - Create or update a record in a space.
///
/// Requires OAuth, and `repo` must be the authenticated account.
pub async fn put_space_record(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<PutSpaceRecordRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let (collection, rkey) = match (
        required(&body.collection, "collection"),
        required(&body.rkey, "rkey"),
    ) {
        (Ok(c), Ok(r)) => (c.to_string(), r.to_string()),
        (Err(response), _) | (_, Err(response)) => return response,
    };
    let Some(record_json) = &body.record else {
        return bad_request("Missing required parameter: record");
    };
    let record = match record_from_json(&collection, record_json) {
        Ok(r) => r,
        Err(response) => return response,
    };
    let (space, repo) = match authorize_writer(
        &state,
        &headers,
        ENDPOINT,
        &body.space,
        &body.repo,
        &[SpaceOperation::Update(&collection)],
    )
    .await
    {
        Ok(v) => v,
        Err(response) => return response,
    };

    let outcome = match state.db.apply_space_writes(
        &space,
        &repo,
        vec![SpaceWrite::Put {
            collection,
            rkey,
            record,
        }],
    ) {
        Ok(outcome) => outcome,
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };
    let (uri, cid, action) = match outcome.results.into_iter().next() {
        Some(SpaceWriteResult::Create { uri, cid }) => (uri, cid, "Created"),
        Some(SpaceWriteResult::Update { uri, cid }) => (uri, cid, "Updated"),
        _ => {
            return db_error_response(
                &state,
                ENDPOINT,
                PdsDbError::InvalidInput("unexpected write result".into()),
            );
        }
    };
    state.log.info(&format!(
        "[SPACE] [PUT_RECORD] {} {} ({})",
        action, uri, cid
    ));

    Json(PutSpaceRecordResponse {
        uri,
        cid,
        validation_status: validation_status(body.validate).to_string(),
    })
    .into_response()
}
