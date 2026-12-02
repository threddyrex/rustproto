//! com.atproto.space.applyWrites endpoint.
//!
//! Applies a batch of creates, updates, and deletes to this account's repo
//! within a permissioned space as a single commit: one new revision, ops logged
//! in request order, and all-or-nothing on failure.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    extract::{ConnectInfo, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::repo_common::*;
use crate::pds::db::{MAX_SPACE_WRITES, SpaceWrite, SpaceWriteResult};
use crate::pds::oauth::space_permission::SpaceOperation;
use crate::pds::server::PdsState;
use crate::pds::user_repo::UserRepo;

const ENDPOINT: &str = "com.atproto.space.applyWrites";
const CREATE: &str = "com.atproto.space.applyWrites#create";
const UPDATE: &str = "com.atproto.space.applyWrites#update";
const DELETE: &str = "com.atproto.space.applyWrites#delete";

#[derive(Deserialize)]
pub struct ApplyWritesRequest {
    repo: Option<String>,
    space: Option<String>,
    /// Lexicons are not validated; only affects `validationStatus`.
    validate: Option<bool>,
    writes: Option<Vec<Value>>,
}

fn field<'a>(op: &'a Value, name: &str, i: usize) -> Result<&'a str, Response> {
    match op.get(name).and_then(Value::as_str) {
        Some(v) if !v.is_empty() => Ok(v),
        _ => Err(bad_request(&format!("writes[{}]: missing {}", i, name))),
    }
}

/// Convert the JSON write union into storage writes. Creates without an rkey
/// get a fresh TID, distinct within the batch.
fn parse_writes(writes: &[Value]) -> Result<Vec<SpaceWrite>, Response> {
    let mut generated = HashSet::new();
    let mut out = Vec::with_capacity(writes.len());
    for (i, op) in writes.iter().enumerate() {
        let op_type = op.get("$type").and_then(Value::as_str).unwrap_or("");
        let collection = field(op, "collection", i)?.to_string();
        reject_published_collection(&collection)?;
        let value = || {
            op.get("value")
                .ok_or_else(|| bad_request(&format!("writes[{}]: missing value", i)))
                .and_then(|v| record_from_json(&collection, v))
        };
        let write = match op_type {
            CREATE => {
                let rkey = match op.get("rkey").and_then(Value::as_str) {
                    Some(rkey) if !rkey.is_empty() => rkey.to_string(),
                    _ => loop {
                        let tid = UserRepo::generate_tid();
                        if generated.insert(tid.clone()) {
                            break tid;
                        }
                    },
                };
                SpaceWrite::Create {
                    record: value()?,
                    collection: collection.clone(),
                    rkey,
                }
            }
            UPDATE => SpaceWrite::Update {
                rkey: field(op, "rkey", i)?.to_string(),
                record: value()?,
                collection: collection.clone(),
            },
            DELETE => SpaceWrite::Delete {
                rkey: field(op, "rkey", i)?.to_string(),
                collection: collection.clone(),
            },
            other => {
                return Err(bad_request(&format!(
                    "writes[{}]: unknown write type: {}",
                    i, other
                )));
            }
        };
        out.push(write);
    }
    Ok(out)
}

/// POST /xrpc/com.atproto.space.applyWrites - Apply a batch of writes.
///
/// Requires OAuth, and `repo` must be the authenticated account. Fails with
/// `RecordAlreadyExists` for a create on an existing key and `RecordNotFound`
/// for an update or delete of an absent record; either rolls back the batch.
pub async fn apply_writes(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<ApplyWritesRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let Some(writes) = &body.writes else {
        return bad_request("Missing required parameter: writes");
    };
    if writes.len() > MAX_SPACE_WRITES {
        return bad_request(&format!("Too many writes. Max: {}", MAX_SPACE_WRITES));
    }
    if writes.is_empty() {
        return bad_request("At least one write is required");
    }
    let mut operations = Vec::with_capacity(writes.len());
    for (index, operation) in writes.iter().enumerate() {
        let collection = match field(operation, "collection", index) {
            Ok(collection) => collection,
            Err(response) => return response,
        };
        let scoped = match operation.get("$type").and_then(Value::as_str) {
            Some(CREATE) => SpaceOperation::Create(collection),
            Some(UPDATE) => SpaceOperation::Update(collection),
            Some(DELETE) => SpaceOperation::Delete(collection),
            _ => {
                return bad_request(&format!(
                    "writes[{}]: unknown write type",
                    index
                ));
            }
        };
        operations.push(scoped);
    }
    let writes = match parse_writes(writes) {
        Ok(w) => w,
        Err(response) => return response,
    };
    let (space, repo) = match authorize_writer(
        &state,
        &headers,
        ENDPOINT,
        &body.space,
        &body.repo,
        &operations,
    )
    .await
    {
        Ok(v) => v,
        Err(response) => return response,
    };

    let outcome = match state.db.apply_space_writes(&space, &repo, writes) {
        Ok(outcome) => outcome,
        Err(e) => return db_error_response(&state, ENDPOINT, e),
    };
    if let Some(commit) = &outcome.commit {
        state.log.info(&format!(
            "[SPACE] [APPLY_WRITES] {} {} rev {} ({} writes)",
            commit.space,
            commit.repo,
            commit.rev,
            outcome.results.len()
        ));
    }

    let status = validation_status(body.validate);
    let results: Vec<Value> = outcome
        .results
        .into_iter()
        .map(|result| match result {
            SpaceWriteResult::Create { uri, cid } => json!({
                "$type": "com.atproto.space.applyWrites#createResult",
                "uri": uri, "cid": cid, "validationStatus": status,
            }),
            SpaceWriteResult::Update { uri, cid } => json!({
                "$type": "com.atproto.space.applyWrites#updateResult",
                "uri": uri, "cid": cid, "validationStatus": status,
            }),
            SpaceWriteResult::Delete => json!({
                "$type": "com.atproto.space.applyWrites#deleteResult",
            }),
        })
        .collect();
    Json(json!({ "results": results })).into_response()
}
