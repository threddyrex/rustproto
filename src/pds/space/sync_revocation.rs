//! Service-authenticated credential revocations.

use super::{
    get_space_credential::resolve_issuer_public_key,
    repo_common::{count_request, xrpc_error},
};
use crate::pds::{
    auth::{extract_bearer_token, verify_service_auth_token},
    db::{PdsDb, PdsDbError},
    server::PdsState,
};
use crate::uri::SpaceUri;
use axum::{
    Json,
    extract::{ConnectInfo, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::Value;
use std::{net::SocketAddr, sync::Arc, time::Duration};

const ENDPOINT: &str = "com.atproto.space.notifyCredentialsRevoked";

#[derive(Deserialize)]
pub struct RevocationRequest {
    space: String,
    credentials: Vec<String>,
}

fn table(conn: &rusqlite::Connection) -> Result<(), PdsDbError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS SpaceCredentialRevocation (
        Space TEXT NOT NULL, Jti TEXT NOT NULL, Expires INTEGER NOT NULL,
        PRIMARY KEY (Space, Jti)
    );",
    )?;
    Ok(())
}

pub fn is_revoked(db: &PdsDb, space: &str, jti: &str) -> Result<bool, PdsDbError> {
    use rusqlite::OptionalExtension;
    let conn = db.get_connection()?;
    conn.busy_timeout(Duration::from_secs(10))?;
    table(&conn)?;
    Ok(conn.query_row(
        "SELECT 1 FROM SpaceCredentialRevocation WHERE Space = ?1 AND Jti = ?2 AND Expires > ?3",
        rusqlite::params![space, jti, chrono::Utc::now().timestamp()],
        |_| Ok(()),
    ).optional()?.is_some())
}

pub(super) fn revoke(db: &PdsDb, space: &str, credentials: &[String]) -> Result<(), PdsDbError> {
    let mut conn = db.get_connection()?;
    conn.busy_timeout(Duration::from_secs(10))?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    table(&tx)?;
    let now = chrono::Utc::now().timestamp();
    tx.execute(
        "DELETE FROM SpaceCredentialRevocation WHERE Expires <= ?1",
        [now],
    )?;
    for jti in credentials {
        tx.execute(
            "INSERT INTO SpaceCredentialRevocation (Space, Jti, Expires) VALUES (?1, ?2, ?3)
            ON CONFLICT(Space, Jti) DO UPDATE SET Expires = MAX(Expires, excluded.Expires)",
            rusqlite::params![space, jti, now + 3610],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub async fn notify_credentials_revoked(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<RevocationRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    if !super::is_spaces_enabled(&state) {
        return super::spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&body.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    if body.credentials.is_empty()
        || body.credentials.len() > 100
        || body.credentials.iter().any(|v| v.is_empty())
    {
        return xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Invalid credential identifiers",
        );
    }
    let fail = || {
        xrpc_error(
            StatusCode::UNAUTHORIZED,
            "InvalidToken",
            "Invalid service authentication",
        )
    };
    let Some(token) = extract_bearer_token(&headers) else {
        return fail();
    };
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 {
        return fail();
    }
    let decode = |part| {
        URL_SAFE_NO_PAD
            .decode(part)
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
    };
    let Some(header) = decode(parts[0]) else {
        return fail();
    };
    let Some(payload) = decode(parts[1]) else {
        return fail();
    };
    let local = match state.db.get_config_property("UserDid") {
        Ok(did) => did,
        Err(e) => {
            state.log.error(&format!("[SPACE] Missing repo DID: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Server configuration error",
            );
        }
    };
    if payload["iss"].as_str() != Some(space.authority.as_str())
        || payload["aud"].as_str() != Some(local.as_str())
        || payload
            .get("lxm")
            .is_some_and(|v| v.as_str() != Some(ENDPOINT))
        || payload["exp"]
            .as_i64()
            .is_none_or(|exp| exp <= chrono::Utc::now().timestamp())
    {
        return fail();
    }
    let public = match resolve_issuer_public_key(&state, &space.authority).await {
        Ok(key) => key,
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to resolve revocation issuer: {e}"));
            return fail();
        }
    };
    let key = public
        .strip_prefix('z')
        .and_then(|v| bs58::decode(v).into_vec().ok());
    let alg = match key.as_deref() {
        Some(v) if v.starts_with(&[0x80, 0x24]) => "ES256",
        Some(v) if v.starts_with(&[0xe7, 0x01]) => "ES256K",
        _ => return fail(),
    };
    if header.get("crit").is_some()
        || header["alg"].as_str() != Some(alg)
        || !matches!(verify_service_auth_token(&token, &public), Ok(true))
    {
        return fail();
    }
    if let Err(e) = revoke(&state.db, &body.space, &body.credentials) {
        state
            .log
            .error(&format!("[SPACE] Failed to persist revocations: {e}"));
        return xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Failed to persist revocations",
        );
    }
    StatusCode::OK.into_response()
}
