//! com.atproto.space.listRecords endpoint.
//!
//! Lists records in a space repo in descending URI order. The cursor is the
//! URI of the previous page's last record.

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
use super::sync_read_auth::authorize_repo_read;
use crate::pds::server::PdsState;
use crate::uri::{SpaceRecordUri, SpaceUri};

const ENDPOINT: &str = "com.atproto.space.listRecords";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListSpaceRecordsQuery {
    space: Option<String>,
    repo: Option<String>,
    collection: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
    exclude_values: Option<bool>,
}

/// GET /xrpc/com.atproto.space.listRecords - List records in a space repo.
pub async fn list_space_records(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<ListSpaceRecordsQuery>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    let (space, repo) =
        match authorize_repo_read(&state, &headers, ENDPOINT, &query.space, &query.repo, query.collection.as_deref()).await {
            Ok(v) => v,
            Err(response) => return response,
        };
    let limit = match parse_limit(query.limit, 50, 1000) {
        Ok(l) => l,
        Err(response) => return response,
    };
    let collection = query.collection.as_deref().filter(|c| !c.is_empty());
    if let Some(collection) = collection {
        if !SpaceUri::is_valid_nsid(collection) {
            return bad_request(&format!("Invalid collection: {}", collection));
        }
    }
    // The cursor is a record URI in this repo; records sort by its path.
    let before = match query.cursor.as_deref().filter(|c| !c.is_empty()) {
        None => None,
        Some(cursor) => match SpaceRecordUri::from_string(cursor) {
            Some(uri) if uri.space_uri() == space && uri.repo_did == repo => {
                Some(format!("{}/{}", uri.collection, uri.rkey))
            }
            _ => return xrpc_error(StatusCode::BAD_REQUEST, "InvalidCursor", "Malformed cursor"),
        },
    };

    let space_str = space.to_string();
    let records =
        match state
            .db
            .list_space_records(&space_str, &repo, collection, before.as_deref(), limit)
        {
            Ok(records) => records,
            Err(e) => return db_error_response(&state, ENDPOINT, e),
        };

    let exclude_values = query.exclude_values.unwrap_or(false);
    let mut out = Vec::with_capacity(records.len());
    for record in &records {
        let mut entry = Map::new();
        entry.insert("collection".into(), json!(record.collection));
        entry.insert("rkey".into(), json!(record.rkey));
        entry.insert("cid".into(), json!(record.cid));
        if !exclude_values {
            match record_value_json(&record.value) {
                Ok(v) => {
                    entry.insert("value".into(), v);
                }
                Err(e) => {
                    state.log.error(&format!(
                        "[SPACE] [LIST_RECORDS] corrupt record bytes: {}",
                        e
                    ));
                }
            }
        }
        out.push(Value::Object(entry));
    }

    let mut body = json!({ "records": out });
    if records.len() == limit as usize {
        if let Some(last) = records.last() {
            body["cursor"] = json!(
                SpaceRecordUri::from_space_uri(&space, &repo, &last.collection, &last.rkey)
                    .to_string()
            );
        }
    }
    Json(body).into_response()
}
