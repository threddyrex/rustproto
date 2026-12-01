//! OAuth Token Revocation endpoint.
//!
//! POST /oauth/revoke
//!
//! Handles token revocation as specified in RFC 7009.

use std::sync::Arc;

use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};

use crate::pds::db::StatisticKey;
use crate::pds::server::PdsState;

use super::helpers::{get_caller_info, get_form_value, is_oauth_enabled, token_fp};

/// POST /oauth/revoke
///
/// Revokes an OAuth token (typically a refresh token).
pub async fn oauth_revoke(
    State(state): State<Arc<PdsState>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    // Check if OAuth is enabled
    if !is_oauth_enabled(&state.db) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({}))).into_response();
    }

    // Increment statistics
    let (ip_address, user_agent) = get_caller_info(&headers, None);
    let stat_key = StatisticKey {
        name: "oauth/revoke".to_string(),
        ip_address,
        user_agent,
    };
    let _ = state.db.increment_statistic_for_endpoint(&stat_key);

    // Parse body
    let body_str = match String::from_utf8(body.to_vec()) {
        Ok(s) => s,
        Err(_) => {
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    // Get the token parameter
    let token = match get_form_value(&body_str, "token") {
        Some(t) if !t.is_empty() => t,
        _ => {
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    // Per RFC 7009, an unknown token still produces a successful response.
    match state.db.delete_oauth_session_by_refresh_token_with_count(&token) {
        Ok(count) => state.log.info(&format!(
            "[AUTH] [OAUTH] revoke: token_fp={} matched_session={}",
            token_fp(&token),
            count > 0
        )),
        Err(e) => {
            state.log.error(&format!(
                "[AUTH] [OAUTH] revoke: database error token_fp={} error={}",
                token_fp(&token), e
            ));
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({}))).into_response();
        }
    }

    // Return success with empty keys array (matching dnproto behavior)
    Json(serde_json::json!({
        "keys": []
    })).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use crate::fs::LocalFileSystem;
    use crate::log::{LogDestination, LogLevel, Logger};
    use crate::pds::db::{OauthSession, PdsDb};
    use crate::pds::installer::Installer;

    #[derive(Default)]
    struct Capture(Mutex<Vec<String>>);

    impl LogDestination for Capture {
        fn write(&self, _level: LogLevel, message: &str) {
            self.0.lock().unwrap().push(message.to_string());
        }
    }

    #[tokio::test]
    async fn revoke_logs_match_without_exposing_tokens() {
        let capture = Arc::new(Capture::default());
        let log = Box::leak(Box::new(Logger::default_logger()));
        log.add_destination(capture.clone());
        let dir = tempfile::tempdir().unwrap();
        let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
        Installer::install_db(&lfs, log, false).unwrap();
        let db = PdsDb::connect(&lfs).unwrap();
        db.set_config_property_bool("FeatureEnabled_Oauth", true).unwrap();
        let state = Arc::new(PdsState { log, lfs, db });
        let token = "refresh-token-secret";
        state.db.insert_oauth_session(&OauthSession {
            session_id: "session".to_string(),
            client_id: "client".to_string(),
            scope: "atproto".to_string(),
            requested_scope: "atproto".to_string(),
            dpop_jwk_thumbprint: "thumbprint".to_string(),
            refresh_token: token.to_string(),
            refresh_token_expires_date: "2000-01-01T00:00:00Z".to_string(),
            created_date: "2000-01-01T00:00:00Z".to_string(),
            ip_address: "unknown".to_string(),
            auth_type: "Passkey".to_string(),
            last_used_date: "2000-01-01T00:00:00Z".to_string(),
        }).unwrap();

        for matched in [true, false] {
            let response = oauth_revoke(
                State(state.clone()),
                HeaderMap::new(),
                Bytes::from(format!("token={}", token)),
            ).await.into_response();
            assert_eq!(response.status(), StatusCode::OK);
            let messages = capture.0.lock().unwrap();
            assert!(messages.iter().any(|message| message.contains(&format!(
                "revoke: token_fp={} matched_session={}", token_fp(token), matched
            ))));
            assert!(!messages.iter().any(|message| message.contains(token)));
        }
        assert!(state.db.get_oauth_session_by_session_id("session").is_err());

        state.db.get_connection().unwrap().execute("DROP TABLE OauthSession", []).unwrap();
        let response = oauth_revoke(
            State(state),
            HeaderMap::new(),
            Bytes::from(format!("token={}", token)),
        ).await.into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let messages = capture.0.lock().unwrap();
        assert!(messages.iter().any(|message| message.contains(&format!(
            "revoke: database error token_fp={}", token_fp(token)
        ))));
        assert!(!messages.iter().any(|message| message.contains(token)));
    }
}
