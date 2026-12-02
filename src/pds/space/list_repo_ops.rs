//! com.atproto.space.listRepoOps endpoint.
//!
//! Pages through a space repo's operation log in `(rev, idx)` order, with the
//! repo's current commit. The cursor is `{rev}/{idx}` of the previous page's
//! last op.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::repo_common::*;
use super::sync_read_auth::authorize_sync_read;
use crate::pds::server::PdsState;
use crate::space::MacProfile;

const ENDPOINT: &str = "com.atproto.space.listRepoOps";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListRepoOpsQuery {
    space: Option<String>,
    repo: Option<String>,
    since: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
    exclude_values: Option<bool>,
}

fn parse_cursor(cursor: &str) -> Option<(&str, i64)> {
    let (rev, idx) = cursor.split_once('/')?;
    let idx: i64 = idx.parse().ok()?;
    (rev.len() == 13 && idx >= 0).then_some((rev, idx))
}

/// GET /xrpc/com.atproto.space.listRepoOps - List a space repo's operations.
///
/// Returns `RepoNotFound` if the repo has never been written. Values are
/// omitted for deletes, when `excludeValues` is set, or when the record has
/// since changed.
pub async fn list_repo_ops(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<ListRepoOpsQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let read =
        match authorize_sync_read(&state, &headers, ENDPOINT, &query.space, &query.repo, None, MacProfile::Commit).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    let limit = match parse_limit(query.limit, 100, 1000) {
        Ok(l) => l,
        Err(response) => return response,
    };
    let cursor = match query.cursor.as_deref().filter(|c| !c.is_empty()) {
        None => None,
        Some(c) => match parse_cursor(c) {
            Some(cursor) => Some(cursor),
            None => {
                return xrpc_error(StatusCode::BAD_REQUEST, "InvalidCursor", "Malformed cursor");
            }
        },
    };
    let since = query.since.as_deref().filter(|s| !s.is_empty());

    let (commit, ops) =
        match state
            .db
            .list_space_repo_ops(&read.space.to_string(), &read.repo, since, cursor, limit)
        {
            Ok(Some(page)) => page,
            Ok(None) => return repo_not_found(),
            Err(e) => return db_error_response(&state, ENDPOINT, e),
        };

    let exclude_values = query.exclude_values.unwrap_or(false);
    let mut entries = Vec::with_capacity(ops.len());
    for op in &ops {
        let mut entry = Map::new();
        entry.insert("rev".into(), json!(op.rev));
        entry.insert("collection".into(), json!(op.collection));
        entry.insert("rkey".into(), json!(op.rkey));
        entry.insert("cid".into(), json!(op.cid));
        entry.insert("prev".into(), json!(op.prev));
        if !exclude_values {
            if let Some(bytes) = &op.value {
                match record_value_json(bytes) {
                    Ok(v) => {
                        entry.insert("value".into(), v);
                    }
                    Err(e) => state.log.error(&format!(
                        "[SPACE] [LIST_REPO_OPS] corrupt record bytes: {}",
                        e
                    )),
                }
            }
        }
        entries.push(Value::Object(entry));
    }

    let mut body = json!({ "ops": entries, "commit": commit_json(&commit) });
    if ops.len() == limit as usize {
        if let Some(last) = ops.last() {
            body["cursor"] = json!(format!("{}/{}", last.rev, last.idx));
        }
    }
    read.commit_response(Json(body).into_response(), &commit).unwrap_or_else(|response| response)
}
