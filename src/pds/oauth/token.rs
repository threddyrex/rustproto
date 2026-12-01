//! OAuth Token endpoint.
//!
//! POST /oauth/token
//!
//! Handles token exchange for authorization_code and refresh_token grants.

use std::sync::Arc;

use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;
use sha2::{Sha256, Digest};
use uuid::Uuid;

use crate::pds::db::{OauthSession, StatisticKey};
use crate::pds::server::PdsState;
use crate::ws::DEFAULT_APP_VIEW_HOST_NAME;

use super::dpop::validate_dpop;
use super::helpers::{get_caller_info, get_form_value, get_hostname, is_oauth_enabled, token_fp};
use super::scope_resolution::resolve_scopes;

/// Lock for OAuth refresh operations to prevent race conditions. This is a
/// `tokio` mutex so the guard can be held across the `.await` in scope
/// re-resolution during refresh.
static OAUTH_REFRESH_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Token success response.
#[derive(Serialize)]
struct TokenResponse {
    /// The access token.
    access_token: String,
    /// Token type (always "DPoP" for OAuth 2.0 DPoP).
    token_type: String,
    /// Token lifetime in seconds.
    expires_in: i32,
    /// Refresh token for obtaining new access tokens.
    refresh_token: String,
    /// Granted scopes.
    scope: String,
    /// The authenticated user's DID.
    sub: String,
}

/// POST /oauth/token
///
/// Handles token exchange requests.
pub async fn oauth_token(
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
        name: "oauth/token".to_string(),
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

    if body_str.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
    }

    // Get grant_type
    let grant_type = get_form_value(&body_str, "grant_type").unwrap_or_default();

    match grant_type.as_str() {
        "authorization_code" => {
            handle_authorization_code(&state, &headers, &body_str).await.into_response()
        }
        "refresh_token" => {
            handle_refresh_token(&state, &headers, &body_str).await.into_response()
        }
        _ => {
            state.log.warning(&format!(
                "[AUTH] [OAUTH] token: Unsupported grant type. grant_type={}",
                grant_type
            ));
            (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response()
        }
    }
}

/// Handle authorization_code grant.
async fn handle_authorization_code(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    body_str: &str,
) -> impl IntoResponse {
    // Extract required parameters
    let code = get_form_value(body_str, "code");
    let code_verifier = get_form_value(body_str, "code_verifier");
    let redirect_uri = get_form_value(body_str, "redirect_uri");
    let client_id = get_form_value(body_str, "client_id");

    let code = match code {
        Some(c) if !c.is_empty() => c,
        _ => {
            state.log.warning("[AUTH] [OAUTH] authorization_code: Missing code");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    let code_verifier = match code_verifier {
        Some(v) if !v.is_empty() => v,
        _ => {
            state.log.warning("[AUTH] [OAUTH] authorization_code: Missing code_verifier");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    let redirect_uri = match redirect_uri {
        Some(r) if !r.is_empty() => r,
        _ => {
            state.log.warning("[AUTH] [OAUTH] authorization_code: Missing redirect_uri");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    let client_id = match client_id {
        Some(c) if !c.is_empty() => c,
        _ => {
            state.log.warning("[AUTH] [OAUTH] authorization_code: Missing client_id");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    // Validate DPoP
    let dpop_header = headers.get("DPoP").and_then(|v| v.to_str().ok());
    if dpop_header.is_none() {
        state.log.warning("[AUTH] [OAUTH] authorization_code: DPoP header missing");
        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
    }

    let hostname = get_hostname(state);
    let dpop_result = validate_dpop(
        dpop_header,
        "POST",
        &format!("https://{}/oauth/token", hostname),
        300,
    );

    if !dpop_result.is_valid || dpop_result.jwk_thumbprint.is_none() {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] authorization_code: DPoP validation failed. error={:?}",
            dpop_result.error
        ));
        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
    }

    let jwk_thumbprint = dpop_result.jwk_thumbprint.unwrap();

    // Look up OAuth request by authorization code
    let oauth_request = match state.db.get_oauth_request_by_authorization_code(&code) {
        Ok(req) => req,
        Err(e) => {
            state.log.warning(&format!(
                "[AUTH] [OAUTH] authorization_code: Code not found or expired. code={} error={}",
                code, e
            ));
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    // Verify code_verifier (PKCE S256)
    let stored_code_challenge = get_form_value(&oauth_request.body, "code_challenge").unwrap_or_default();
    let computed_challenge = compute_s256_code_challenge(&code_verifier);

    if stored_code_challenge != computed_challenge {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] authorization_code: code_verifier mismatch. code={}",
            code
        ));
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
    }

    // Verify redirect_uri
    let stored_redirect_uri = get_form_value(&oauth_request.body, "redirect_uri").unwrap_or_default();
    if stored_redirect_uri != redirect_uri {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] authorization_code: redirect_uri mismatch. code={}",
            code
        ));
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
    }

    // Verify client_id
    let stored_client_id = get_form_value(&oauth_request.body, "client_id").unwrap_or_default();
    if stored_client_id != client_id {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] authorization_code: client_id mismatch. code={}",
            code
        ));
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
    }

    // Get scope and auth type from original request. `include:<nsid>` permission
    // sets are resolved and expanded into concrete granular scopes here, at
    // session creation time. The access token uses the expanded scope, while
    // the response reports the original granted scope.
    let requested_scope = get_form_value(&oauth_request.body, "scope").unwrap_or_default();
    let app_view_host_name = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    let scope = resolve_scopes(&requested_scope, &state.lfs, &app_view_host_name, state.log).await;
    let auth_type = oauth_request.auth_type.clone().unwrap_or_else(|| "Unknown".to_string());

    // Get caller info for session
    let (ip_address, _) = get_caller_info(headers, None);

    // Create new OAuth session
    let session_id = format!("sessionid-{}", Uuid::new_v4());
    let refresh_token = format!("refresh-{}", Uuid::new_v4());
    let now = chrono::Utc::now();
    let refresh_expires = now + chrono::Duration::days(90);

    let right_now = crate::pds::db::get_current_datetime_for_db();

    let oauth_session = OauthSession {
        session_id: session_id.clone(),
        client_id: client_id.clone(),
        scope: scope.clone(),
        requested_scope: requested_scope.clone(),
        dpop_jwk_thumbprint: jwk_thumbprint.clone(),
        refresh_token: refresh_token.clone(),
        refresh_token_expires_date: refresh_expires.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        created_date: right_now.clone(),
        ip_address,
        auth_type,
        last_used_date: right_now.clone(),
    };

    state.log.info(&format!(
        "[AUTH] [OAUTH] authorization_code: requested_scope: '{}' -> actual_scope: '{}'",
        requested_scope, scope
    ));

    if let Err(e) = state.db.insert_oauth_session(&oauth_session) {
        state.log.error(&format!(
            "[AUTH] [OAUTH] authorization_code: Failed to insert session: {}",
            e
        ));
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({})),
        )
            .into_response();
    }

    state.log.info(&format!(
        "[AUTH] [OAUTH] authorization_code: Created new OAuth session. session_id={}",
        session_id
    ));

    state.log.info(&format!(
        "[AUTH] [OAUTH] oauth/token: grant=authorization_code ip={} session_id={} old_fp=none -> new_fp={}",
        oauth_session.ip_address,
        session_id,
        token_fp(&refresh_token)
    ));

    // Delete the OAuth request (authorization code is single-use)
    if let Err(e) = state.db.delete_oauth_request_by_authorization_code(&code) {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] authorization_code: Failed to delete request: {}",
            e
        ));
    }

    // Generate access token
    let user_did = state.db.get_config_property("UserDid").unwrap_or_default();
    let jwt_secret = state.db.get_config_property("JwtSecret").unwrap_or_default();
    let issuer = format!("https://{}", hostname);
    let expires_in_seconds = 3600; // 1 hour

    let access_token = match generate_oauth_access_token(
        &user_did,
        &issuer,
        &scope,
        &jwk_thumbprint,
        &jwt_secret,
        &client_id,
        expires_in_seconds,
    ) {
        Some(token) => token,
        None => {
            state.log.error("[AUTH] [OAUTH] authorization_code: Failed to generate access token");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({})),
            )
                .into_response();
        }
    };

    state.log.info(&format!(
        "[AUTH] [OAUTH] authorization_code: Token issued. session_id={} at_fp={} requested_scope={}",
        session_id, token_fp(&access_token), requested_scope
    ));

    Json(TokenResponse {
        access_token,
        token_type: "DPoP".to_string(),
        expires_in: expires_in_seconds,
        refresh_token,
        scope: requested_scope,
        sub: user_did,
    })
    .into_response()
}

/// Handle refresh_token grant.
async fn handle_refresh_token(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    body_str: &str,
) -> impl IntoResponse {
    // Acquire lock to prevent concurrent refresh races.
    let _guard = OAUTH_REFRESH_LOCK.lock().await;

    let (ip_address, _) = get_caller_info(headers, None);

    // Get refresh_token
    let refresh_token = match get_form_value(body_str, "refresh_token") {
        Some(t) if !t.is_empty() => t,
        _ => {
            state.log.warning("[AUTH] [OAUTH] refresh_token: Missing refresh_token");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    // Validate DPoP
    let dpop_header = headers.get("DPoP").and_then(|v| v.to_str().ok());
    if dpop_header.is_none() {
        state.log.warning("[AUTH] [OAUTH] refresh_token: DPoP header missing");
        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
    }

    let hostname = get_hostname(state);
    let dpop_result = validate_dpop(
        dpop_header,
        "POST",
        &format!("https://{}/oauth/token", hostname),
        300,
    );

    if !dpop_result.is_valid || dpop_result.jwk_thumbprint.is_none() {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] refresh_token: DPoP validation failed. error={:?}",
            dpop_result.error
        ));
        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
    }

    let jwk_thumbprint = dpop_result.jwk_thumbprint.unwrap();

    state.log.info(&format!(
        "[AUTH] [OAUTH] oauth/token: grant=refresh_token BEGIN ip={} old_fp={} thumb_fp={}",
        ip_address,
        token_fp(&refresh_token),
        token_fp(&jwk_thumbprint)
    ));

    // Look up OAuth session by refresh token
    let mut oauth_session = match state.db.get_oauth_session_by_refresh_token(&refresh_token) {
        Ok(session) => session,
        Err(e) => {
            state.log.warning(&format!(
                "[AUTH] [OAUTH] oauth/token: grant=refresh_token REJECTED (session not found). ip={} old_fp={} error={}",
                ip_address,
                token_fp(&refresh_token),
                e
            ));
            return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
        }
    };

    // Verify thumbprint matches
    if !oauth_session.dpop_jwk_thumbprint.eq_ignore_ascii_case(&jwk_thumbprint) {
        state.log.warning(&format!(
            "[AUTH] [OAUTH] oauth/token: grant=refresh_token REJECTED (thumbprint mismatch). ip={} session_id={} old_fp={}",
            ip_address,
            oauth_session.session_id,
            token_fp(&refresh_token)
        ));
        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
    }

    // Generate new refresh token
    let new_refresh_token = format!("refresh-{}", Uuid::new_v4());
    let refresh_expires = chrono::Utc::now() + chrono::Duration::days(30);

    oauth_session.refresh_token = new_refresh_token.clone();
    oauth_session.refresh_token_expires_date = refresh_expires.format("%Y-%m-%dT%H:%M:%SZ").to_string();

    // Re-resolve the originally-requested scopes so that any `include:`
    // permission sets pick up upstream changes on refresh. The requested scope
    // remains the immutable grant boundary; only the derived effective scope is
    // recomputed and persisted.
    let app_view_host_name = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    oauth_session.scope =
        resolve_scopes(&oauth_session.requested_scope, &state.lfs, &app_view_host_name, state.log).await;

    if let Err(e) = state.db.update_oauth_session(&oauth_session) {
        state.log.error(&format!(
            "[AUTH] [OAUTH] refresh_token: Failed to update session: {}",
            e
        ));
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({})),
        )
            .into_response();
    }

    // Generate access token
    let user_did = state.db.get_config_property("UserDid").unwrap_or_default();
    let jwt_secret = state.db.get_config_property("JwtSecret").unwrap_or_default();
    let issuer = format!("https://{}", hostname);
    let expires_in_seconds = 3600; // 1 hour

    let access_token = match generate_oauth_access_token(
        &user_did,
        &issuer,
        &oauth_session.scope,
        &oauth_session.dpop_jwk_thumbprint,
        &jwt_secret,
        &oauth_session.client_id,
        expires_in_seconds,
    ) {
        Some(token) => token,
        None => {
            state.log.error("[AUTH] [OAUTH] refresh_token: Failed to generate access token");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({})),
            )
                .into_response();
        }
    };

    state.log.info(&format!(
        "[AUTH] [OAUTH] refresh_token: Token refreshed. session_id={} ip={} at_fp={} old_fp={} -> new_fp={} scope={}",
        oauth_session.session_id,
        ip_address,
        token_fp(&access_token),
        token_fp(&refresh_token),
        token_fp(&new_refresh_token),
        oauth_session.scope
    ));

    Json(TokenResponse {
        access_token,
        token_type: "DPoP".to_string(),
        expires_in: expires_in_seconds,
        refresh_token: new_refresh_token,
        scope: oauth_session.requested_scope,
        sub: user_did,
    })
    .into_response()
}

/// Compute S256 code challenge from code verifier (PKCE).
fn compute_s256_code_challenge(code_verifier: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(code_verifier.as_bytes());
    let hash = hasher.finalize();
    URL_SAFE_NO_PAD.encode(hash)
}

/// Generate an OAuth access token (DPoP-bound).
fn generate_oauth_access_token(
    user_did: &str,
    issuer: &str,
    scope: &str,
    dpop_jwk_thumbprint: &str,
    jwt_secret: &str,
    client_id: &str,
    expires_in_seconds: i32,
) -> Option<String> {
    if user_did.is_empty() || dpop_jwk_thumbprint.is_empty() || jwt_secret.is_empty() {
        return None;
    }

    use jsonwebtoken::{encode, Header, Algorithm, EncodingKey};
    use serde_json::json;

    let now = chrono::Utc::now().timestamp();
    let exp = now + expires_in_seconds as i64;
    let jti = Uuid::new_v4().to_string();

    // Build claims
    let claims = json!({
        "iss": issuer,
        "sub": user_did,
        "aud": issuer,
        "iat": now,
        "exp": exp,
        "jti": jti,
        "scope": scope,
        "client_id": client_id,
        "cnf": {
            "jkt": dpop_jwk_thumbprint
        }
    });

    // Create header with typ: "at+jwt"
    let mut header = Header::new(Algorithm::HS256);
    header.typ = Some("at+jwt".to_string());

    let key = EncodingKey::from_secret(jwt_secret.as_bytes());

    encode(&header, &claims, &key).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    use p256::ecdsa::{Signature, SigningKey, signature::Signer};
    use serde_json::{Value, json};

    use crate::fs::LocalFileSystem;
    use crate::log::Logger;
    use crate::pds::db::{OauthRequest, PdsDb};
    use crate::pds::installer::Installer;

    #[test]
    fn test_compute_s256_code_challenge() {
        // Test vector from RFC 7636
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(compute_s256_code_challenge(verifier), expected);
    }

    #[tokio::test]
    async fn token_responses_report_requested_scope_while_tokens_use_resolved_scope() {
        static LOG: LazyLock<Logger> = LazyLock::new(Logger::default_logger);
        let dir = tempfile::tempdir().unwrap();
        let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
        Installer::install_db(&lfs, &LOG, false).unwrap();
        let db = PdsDb::connect(&lfs).unwrap();
        db.set_config_property_bool("FeatureEnabled_Oauth", true)
            .unwrap();
        db.set_config_property("PdsHostname", "pds.example.com")
            .unwrap();
        db.set_config_property("UserDid", "did:example:alice").unwrap();
        db.set_config_property("JwtSecret", "test-secret").unwrap();
        let state = Arc::new(PdsState { log: &LOG, lfs, db });

        let save_permissions = |collection: &str| {
            state.lfs.save_lexicon_schema(
                "space.example.permissions",
                &json!({
                    "defs": {"main": {"permissions": [{
                        "type": "permission", "resource": "repo", "collection": [collection]
                    }]}}
                }),
            ).unwrap();
        };
        save_permissions("space.example.post");

        let signing_key = SigningKey::from_bytes((&[1u8; 32]).into()).unwrap();
        let point = signing_key.verifying_key().to_sec1_point(false);
        let header = json!({
            "typ": "dpop+jwt", "alg": "ES256",
            "jwk": {
                "kty": "EC", "crv": "P-256",
                "x": URL_SAFE_NO_PAD.encode(point.x().unwrap()),
                "y": URL_SAFE_NO_PAD.encode(point.y().unwrap())
            }
        });
        let payload = json!({
            "jti": "test-proof", "htm": "POST",
            "htu": "https://pds.example.com/oauth/token",
            "iat": chrono::Utc::now().timestamp()
        });
        let signed = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(payload.to_string())
        );
        let signature: Signature = signing_key.sign(signed.as_bytes());
        let mut headers = HeaderMap::new();
        headers.insert(
            "DPoP",
            format!("{}.{}", signed, URL_SAFE_NO_PAD.encode(signature.to_bytes()))
                .parse()
                .unwrap(),
        );

        let requested_scope = "atproto include:space.example.permissions blob:image/*";
        let verifier = "test-verifier";
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("scope", requested_scope)
            .append_pair("code_challenge", &compute_s256_code_challenge(verifier))
            .append_pair("redirect_uri", "https://client.example.com/callback")
            .append_pair("client_id", "https://client.example.com/metadata")
            .finish();
        state.db.insert_oauth_request(&OauthRequest {
            request_uri: "test-request".to_string(),
            expires_date: "9999-12-31T23:59:59Z".to_string(),
            dpop: String::new(),
            body,
            authorization_code: Some("test-code".to_string()),
            auth_type: Some("Passkey".to_string()),
        }).unwrap();

        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "authorization_code")
            .append_pair("code", "test-code")
            .append_pair("code_verifier", verifier)
            .append_pair("redirect_uri", "https://client.example.com/callback")
            .append_pair("client_id", "https://client.example.com/metadata")
            .finish();
        let response = oauth_token(State(state.clone()), headers.clone(), Bytes::from(body))
            .await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let result: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap(),
        ).unwrap();
        assert_eq!(result["scope"], requested_scope);
        let claims: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD.decode(result["access_token"].as_str().unwrap().split('.').nth(1).unwrap()).unwrap(),
        ).unwrap();
        assert_eq!(claims["scope"], "atproto repo:space.example.post blob:image/*");

        save_permissions("space.example.like");
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "refresh_token")
            .append_pair("refresh_token", result["refresh_token"].as_str().unwrap())
            .finish();
        let response = oauth_token(State(state.clone()), headers, Bytes::from(body))
            .await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let result: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap(),
        ).unwrap();
        assert_eq!(result["scope"], requested_scope);
        let claims: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD.decode(result["access_token"].as_str().unwrap().split('.').nth(1).unwrap()).unwrap(),
        ).unwrap();
        assert_eq!(claims["scope"], "atproto repo:space.example.like blob:image/*");
    }
}
