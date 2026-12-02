//! com.atproto.space.createRecord endpoint.
//!
//! Creates a record in this account's repo within a permissioned space. The
//! write is one commit: it advances the repo revision, updates the LtHash repo
//! state, appends to the oplog, and queues a repo update notice.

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
use crate::pds::oauth::space_permission::SpaceOperation;
use crate::pds::db::{SpaceWrite, SpaceWriteResult};
use crate::pds::server::PdsState;
use crate::pds::user_repo::UserRepo;

const ENDPOINT: &str = "com.atproto.space.createRecord";

#[derive(Deserialize)]
pub struct CreateSpaceRecordRequest {
    repo: Option<String>,
    space: Option<String>,
    collection: Option<String>,
    /// Record key; a TID is generated when absent.
    rkey: Option<String>,
    record: Option<serde_json::Value>,
    /// Lexicons are not validated; only affects `validationStatus`.
    validate: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateSpaceRecordResponse {
    uri: String,
    cid: String,
    validation_status: String,
}

/// POST /xrpc/com.atproto.space.createRecord - Create a record in a space.
///
/// Requires OAuth, and `repo` must be the authenticated account. Fails with
/// `SpaceNotFound` when this account is the space authority but the space does
/// not exist, and `RecordAlreadyExists` when the key is taken.
pub async fn create_space_record(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<CreateSpaceRecordRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let collection = match required(&body.collection, "collection") {
        Ok(c) => c.to_string(),
        Err(response) => return response,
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
        &[SpaceOperation::Create(&collection)],
    )
    .await
    {
        Ok(v) => v,
        Err(response) => return response,
    };
    let rkey = match body.rkey.as_deref() {
        Some(rkey) if !rkey.is_empty() => rkey.to_string(),
        _ => UserRepo::generate_tid(),
    };

    let outcome = match state.db.apply_space_writes(
        &space,
        &repo,
        vec![SpaceWrite::Create {
            collection,
            rkey,
            record,
        }],
    ) {
        Ok(outcome) => outcome,
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };
    let Some(SpaceWriteResult::Create { uri, cid }) = outcome.results.into_iter().next() else {
        return db_error_response(
            &state,
            ENDPOINT,
            crate::pds::db::PdsDbError::InvalidInput("unexpected write result".into()),
        );
    };
    state
        .log
        .info(&format!("[SPACE] [CREATE_RECORD] {} ({})", uri, cid));

    Json(CreateSpaceRecordResponse {
        uri,
        cid,
        validation_status: validation_status(body.validate).to_string(),
    })
    .into_response()
}
