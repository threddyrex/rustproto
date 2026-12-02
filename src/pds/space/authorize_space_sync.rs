//! Current space sync credential issuance and notification registration.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Json,
    extract::{ConnectInfo, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    issuer_key::resolve_issuer_public_key,
    is_spaces_enabled,
    repo_common::{count_request, xrpc_error},
    spaces_disabled_response,
};
use crate::{
    pds::{
        auth::{DELEGATION_TOKEN_TYP, sign_sync_credential, verify_service_auth_token},
        db::PdsDbError,
        server::PdsState,
    },
    space::is_p256_did_key,
    uri::{SpaceUri, is_valid_did},
};

const ENDPOINT: &str = "com.atproto.space.authorizeSpaceSync";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizeRequest {
    space: String,
    credential_key: String,
    delegation_token: Option<String>,
    client_attestation: Option<String>,
    notify: Option<Value>,
}

#[derive(Deserialize)]
struct Notify {
    endpoint: String,
    token: String,
}

fn deny_access(
    state: &PdsState,
    space: &str,
    notify: Option<&Notify>,
    code: &str,
    message: &str,
) -> Response {
    if let Some(notify) = notify {
        if let Err(e) = state
            .db
            .remove_sync_registration(space, &notify.endpoint, &notify.token)
        {
            state.log.error(&format!(
                "[SPACE] Failed to withdraw notification registration: {e}"
            ));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to withdraw registration",
            );
        }
    }
    xrpc_error(StatusCode::BAD_REQUEST, code, message)
}

async fn confirm_registration(space: &str, notify: &Notify) -> Result<(), String> {
    let (client, url) = super::safe_fetch::client_for(&notify.endpoint).await?;
    confirm_with_client(&client, url, space, notify).await
}

async fn confirm_with_client(
    client: &reqwest::Client,
    mut url: reqwest::Url,
    space: &str,
    notify: &Notify,
) -> Result<(), String> {
    let challenge = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>());
    url.set_path("/xrpc/com.atproto.space.confirmRegistration");
    url.set_query(None);
    let response = client
        .post(url)
        .json(&json!({
            "space":space, "token":notify.token, "challenge":challenge
        }))
        .send()
        .await
        .map_err(|_| "Registration confirmation request failed")?;
    let body = super::safe_fetch::json_response(response).await?;
    if body["challenge"].as_str() != Some(challenge.as_str()) {
        return Err("Registration challenge did not match".into());
    }
    Ok(())
}

fn invalid_token(message: &str) -> Response {
    xrpc_error(StatusCode::BAD_REQUEST, "InvalidDelegationToken", message)
}

struct Delegation {
    issuer: String,
    jti: String,
    exp: i64,
}

async fn verify_delegation(
    state: &Arc<PdsState>,
    token: &str,
    space: &SpaceUri,
) -> Result<Delegation, String> {
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 {
        return Err("Malformed delegation token".into());
    }
    let decode = |part| -> Result<Value, String> {
        let bytes = URL_SAFE_NO_PAD
            .decode(part)
            .map_err(|_| "Malformed delegation token")?;
        serde_json::from_slice(&bytes).map_err(|_| "Malformed delegation token".into())
    };
    let header = decode(parts[0])?;
    let payload = decode(parts[1])?;
    if header["typ"].as_str() != Some(DELEGATION_TOKEN_TYP)
        || header["kid"].as_str() != Some("#atproto")
        || header.get("crit").is_some()
    {
        return Err("Invalid delegation token header".into());
    }
    let issuer = payload["iss"]
        .as_str()
        .filter(|v| is_valid_did(v))
        .ok_or("Invalid delegation token issuer")?;
    let jti = payload["jti"]
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 512)
        .ok_or("Invalid delegation token identifier")?;
    if payload["sub"].as_str() != Some(space.to_string().as_str())
        || payload["aud"].as_str() != Some(format!("{}#atproto_pds", space.authority).as_str())
    {
        return Err("Delegation token subject or audience does not match".into());
    }
    let now = chrono::Utc::now().timestamp();
    let exp = payload["exp"]
        .as_i64()
        .ok_or("Invalid delegation token expiry")?;
    if exp <= now - 5 {
        return Err("Delegation token has expired".into());
    }
    let public_key = resolve_issuer_public_key(state, issuer).await?;
    let alg = header["alg"].as_str().unwrap_or_default();
    let bytes = public_key
        .strip_prefix('z')
        .and_then(|v| bs58::decode(v).into_vec().ok())
        .ok_or("Invalid issuer key")?;
    let expected_alg = if bytes.starts_with(&[0x80, 0x24]) {
        "ES256"
    } else if bytes.starts_with(&[0xe7, 0x01]) {
        "ES256K"
    } else {
        return Err("Unsupported issuer key".into());
    };
    if alg != expected_alg
        || !verify_service_auth_token(token, &public_key).map_err(|e| e.to_string())?
    {
        return Err("Invalid delegation token signature".into());
    }
    Ok(Delegation {
        issuer: issuer.into(),
        jti: jti.into(),
        exp,
    })
}

/// Atomically consume a token across concurrent requests and server restarts.
pub(super) fn consume_single_use(
    state: &PdsState,
    issuer: &str,
    jti: &str,
    exp: i64,
) -> Result<bool, PdsDbError> {
    let mut conn = state.db.get_connection()?;
    conn.busy_timeout(Duration::from_secs(10))?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute(
        "DELETE FROM SpaceDelegationReplay WHERE Expires <= ?1",
        [chrono::Utc::now().timestamp() - 5],
    )?;
    let inserted = tx.execute(
        "INSERT INTO SpaceDelegationReplay (Issuer, Jti, Expires) VALUES (?1, ?2, ?3)
         ON CONFLICT(Issuer, Jti) DO NOTHING",
        rusqlite::params![issuer, jti, exp],
    )?;
    tx.commit()?;
    Ok(inserted == 1)
}

pub async fn authorize_space_sync(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<AuthorizeRequest>,
) -> Response {
    count_request(&state, &headers, addr, ENDPOINT);
    if !is_spaces_enabled(&state) {
        return spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&body.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    if !is_p256_did_key(&body.credential_key) {
        return xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "credentialKey must be a P-256 did:key",
        );
    }
    let authority = match state.db.get_config_property("UserDid") {
        Ok(did) => did,
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Missing authority DID: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Server configuration error",
            );
        }
    };
    if space.authority != authority {
        return xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found");
    }
    match state.db.get_config_property_bool("UserIsActive") {
        Ok(false) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "RepoDeactivated",
                "Account is deactivated",
            );
        }
        Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to check account status: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to check account status",
            );
        }
    }

    match state.db.is_space_deleted(&body.space) {
        Ok(true) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "SpaceDeleted",
                "Space has been deleted",
            );
        }
        Ok(false) => {}
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to check deletion state: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to check space",
            );
        }
    }
    let stored = match state.db.get_space(&body.space) {
        Ok(space) => space,
        Err(PdsDbError::SpaceNotFound(_)) => {
            return xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found");
        }
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to load space: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to load space",
            );
        }
    };
    let notify = match body
        .notify
        .as_ref()
        .map(|value| serde_json::from_value::<Notify>(value.clone()))
        .transpose()
    {
        Ok(Some(notify))
            if !notify.endpoint.is_empty()
                && !notify.token.is_empty()
                && notify.token.len() <= 512 =>
        {
            Some(notify)
        }
        Ok(None) => None,
        _ => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Invalid notification registration",
            );
        }
    };
    let delegation = match body.delegation_token.as_deref() {
        Some(token) => match verify_delegation(&state, token, &space).await {
            Ok(token) => {
                match consume_single_use(&state, &token.issuer, &token.jti, token.exp) {
                    Ok(true) => {}
                    Ok(false) => return invalid_token("Delegation token has already been used"),
                    Err(e) => {
                        state
                            .log
                            .error(&format!("[SPACE] Failed to record delegation token: {e}"));
                        return xrpc_error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "InternalServerError",
                            "Failed to check delegation token",
                        );
                    }
                }
                Some(token)
            }
            Err(message) => return invalid_token(&message),
        },
        None => None,
    };
    let client_id = match body.client_attestation.as_deref() {
        Some(token) => match super::client_attestation::verify(
            &state,
            token,
            &format!("{authority}#atproto_pds"),
        )
        .await
        {
            Ok(client) => Some(client),
            Err(message) => {
                return xrpc_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidClientAttestation",
                    &message,
                );
            }
        },
        None => None,
    };
    let policy: Value = match serde_json::from_str(&stored.policy_json) {
        Ok(policy) => policy,
        Err(e) => {
            state.log.error(&format!("[SPACE] Corrupt policy: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Stored policy is corrupt",
            );
        }
    };
    let owner = delegation.as_ref().is_some_and(|d| d.issuer == authority);
    match policy["$type"].as_str() {
        Some("com.atproto.personalspace.policy") if owner => {}
        Some("com.atproto.memberspace.policy") => {
            if !owner {
                let member_access = if let Some(delegation) = &delegation {
                    match state
                        .db
                        .space_member_access(&body.space, &delegation.issuer)
                    {
                        Ok(access) => access,
                        Err(e) => {
                            state
                                .log
                                .error(&format!("[SPACE] Failed to read member access: {e}"));
                            return xrpc_error(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "InternalServerError",
                                "Failed to check membership",
                            );
                        }
                    }
                } else {
                    None
                };
                let can_read = member_access
                    .map(|(can_read, _)| can_read)
                    .unwrap_or_else(|| policy["publicRead"].as_bool() == Some(true));
                if !can_read {
                    return deny_access(
                        &state,
                        &body.space,
                        notify.as_ref(),
                        "SpaceNotFound",
                        "Space not found",
                    );
                }
            }
            if let Some(apps) = policy.get("allowedApps") {
                let Some(apps) = apps.as_array() else {
                    return xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Stored policy is corrupt",
                    );
                };
                if !client_id
                    .as_ref()
                    .is_some_and(|id| apps.iter().any(|app| app.as_str() == Some(id)))
                {
                    return deny_access(
                        &state,
                        &body.space,
                        notify.as_ref(),
                        "AppNotAuthorized",
                        "App is not authorized",
                    );
                }
            }
        }
        Some("com.atproto.personalspace.policy") => {
            return deny_access(
                &state,
                &body.space,
                notify.as_ref(),
                "SpaceNotFound",
                "Space not found",
            );
        }
        Some("com.atproto.managedspace.policy") => {
            if !owner {
                let Some(service) = policy["managingApp"].as_str() else {
                    return xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Stored policy is corrupt",
                    );
                };
                match super::managed_policy::can_read(
                    &state,
                    &space,
                    service,
                    delegation.as_ref().map(|d| d.issuer.as_str()),
                    client_id.as_deref(),
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        return deny_access(
                            &state,
                            &body.space,
                            notify.as_ref(),
                            "SpaceNotFound",
                            "Space not found",
                        );
                    }
                    Err(e) => {
                        state.log.error(&format!(
                            "[SPACE] Managing service access check failed: {e}"
                        ));
                        return xrpc_error(
                            StatusCode::BAD_GATEWAY,
                            "UpstreamFailure",
                            "Managing service did not answer",
                        );
                    }
                }
            }
        }
        _ => {
            return xrpc_error(
                StatusCode::NOT_IMPLEMENTED,
                "MethodNotImplemented",
                "Space policy authorization is not implemented",
            );
        }
    }
    let private_key = match state.db.get_config_property("UserPrivateKeyMultibase") {
        Ok(key) => key,
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Missing signing key: {e}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Signing key not configured",
            );
        }
    };
    if let Some(notify) = &notify {
        let registered =
            match state
                .db
                .has_sync_registration(&body.space, &notify.endpoint, &notify.token)
            {
                Ok(value) => value,
                Err(e) => {
                    state
                        .log
                        .error(&format!("[SPACE] Failed to load registration: {e}"));
                    return xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Failed to load registration",
                    );
                }
            };
        if !registered {
            if let Err(e) = confirm_registration(&body.space, notify).await {
                state
                    .log
                    .info(&format!("[SPACE] Registration not confirmed: {e}"));
                return xrpc_error(
                    StatusCode::BAD_REQUEST,
                    "RegistrationNotConfirmed",
                    "Notify endpoint did not confirm registration",
                );
            }
        }
    }
    match sign_sync_credential(&private_key, &authority, &body.space, &body.credential_key) {
        Ok(credential) => {
            let revision = if let Some(notify) = &notify {
                let expires = credential
                    .split('.')
                    .nth(1)
                    .and_then(|v| URL_SAFE_NO_PAD.decode(v).ok())
                    .and_then(|v| serde_json::from_slice::<Value>(&v).ok())
                    .and_then(|v| v["exp"].as_i64());
                let Some(expires) = expires else {
                    return xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Invalid signed credential",
                    );
                };
                state.db.renew_sync_registration(
                    &body.space,
                    &notify.endpoint,
                    &notify.token,
                    expires,
                )
            } else {
                state.db.current_space_rev(&body.space)
            };
            match revision {
                Ok(rev) => {
                    let mut response = json!({"credential":credential});
                    if let Some(rev) = rev {
                        response["spaceRev"] = json!(rev);
                    }
                    Json(response).into_response()
                }
                Err(e) => {
                    state
                        .log
                        .error(&format!("[SPACE] Failed to persist registration: {e}"));
                    xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Failed to finish authorization",
                    )
                }
            }
        }
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to sign sync credential: {e}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to sign space credential",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fs::LocalFileSystem,
        log::Logger,
        pds::{
            auth::sign_delegation_token,
            db::{DbSpace, PdsDb},
            installer::Installer,
        },
        space::p256_did_key,
    };
    use p256::ecdsa::{signature::hazmat::PrehashSigner, Signature, SigningKey};
    use sha2::{Digest, Sha256};

    static LOG: std::sync::LazyLock<Logger> = std::sync::LazyLock::new(Logger::default_logger);
    const DID: &str = "did:example:alice";
    const SPACE: &str = "at:space/did:example:alice/space.priiv.posts/followers";

    fn with_audience(token: &str, private_key: &str, audience: &str) -> String {
        let parts: Vec<_> = token.split('.').collect();
        let mut claims: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD.decode(parts[1]).unwrap(),
        )
        .unwrap();
        claims["aud"] = json!(audience);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
        let signing_input = format!("{}.{}", parts[0], payload);
        let digest = Sha256::digest(signing_input.as_bytes());
        let private_bytes = bs58::decode(private_key.strip_prefix('z').unwrap())
            .into_vec()
            .unwrap();
        let signing_key = SigningKey::from_slice(&private_bytes[2..]).unwrap();
        let signature: Signature = signing_key.sign_prehash(&digest).unwrap();
        format!(
            "{}.{}",
            signing_input,
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )
    }

    fn setup(policy: Value) -> (tempfile::TempDir, Arc<PdsState>, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
        Installer::install_db(&lfs, &LOG, false).unwrap();
        let db = PdsDb::connect(&lfs).unwrap();
        let key = SigningKey::from_bytes((&[1u8; 32]).into()).unwrap();
        let mut private = vec![0x86, 0x26];
        private.extend_from_slice(&key.to_bytes());
        let private = format!("z{}", bs58::encode(private).into_string());
        let mut public = vec![0x80, 0x24];
        public.extend_from_slice(key.verifying_key().to_sec1_point(true).as_bytes());
        db.set_config_property("UserDid", DID).unwrap();
        db.set_config_property("UserPrivateKeyMultibase", &private)
            .unwrap();
        db.set_config_property(
            "UserPublicKeyMultibase",
            &format!("z{}", bs58::encode(public).into_string()),
        )
        .unwrap();
        db.set_config_property_bool("FeatureEnabled_Spaces", true)
            .unwrap();
        db.insert_space(&DbSpace {
            uri: SPACE.into(),
            owner_did: DID.into(),
            space_type: "space.priiv.posts".into(),
            skey: "followers".into(),
            policy_json: policy.to_string(),
            app_access_json: "{}".into(),
            created_date: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();
        let key_id = p256_did_key(key.verifying_key());
        (
            dir,
            Arc::new(PdsState { log: &LOG, lfs, db }),
            private,
            key_id,
        )
    }

    async fn request(
        state: &Arc<PdsState>,
        key: &str,
        delegation: Option<String>,
        attestation: Option<String>,
        notify: Option<Value>,
    ) -> (StatusCode, Value) {
        let response = authorize_space_sync(
            State(state.clone()),
            ConnectInfo("127.0.0.1:1234".parse().unwrap()),
            HeaderMap::new(),
            Json(AuthorizeRequest {
                space: SPACE.into(),
                credential_key: key.into(),
                delegation_token: delegation,
                client_attestation: attestation,
                notify,
            }),
        )
        .await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn public_credential_is_bound_to_requested_key() {
        let (_dir, state, _, key) =
            setup(json!({"$type": "com.atproto.memberspace.policy", "publicRead": true}));
        let (status, body) = request(&state, &key, None, None, None).await;
        assert_eq!(status, StatusCode::OK);
        let jwt = body["credential"].as_str().unwrap();
        let payload = URL_SAFE_NO_PAD
            .decode(jwt.split('.').nth(1).unwrap())
            .unwrap();
        let payload: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(payload["sub"], SPACE);
        assert_eq!(payload["cnf"]["kid"], key);
        assert_eq!(
            payload["exp"].as_i64().unwrap() - payload["iat"].as_i64().unwrap(),
            600
        );
    }

    #[tokio::test]
    async fn personal_requires_valid_single_use_delegation() {
        let (_dir, state, private, key) =
            setup(json!({"$type": "com.atproto.personalspace.policy"}));
        assert_eq!(
            request(&state, &key, None, None, None).await.1["error"],
            "SpaceNotFound"
        );
        let token = sign_delegation_token(&private, DID, SPACE, DID, 60).unwrap();
        assert_eq!(
            request(&state, &key, Some(token.clone()), None, None)
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            request(&state, &key, Some(token), None, None).await.1["error"],
            "InvalidDelegationToken"
        );
        assert_eq!(
            request(&state, &key, Some("bad".into()), None, None)
                .await
                .1["error"],
            "InvalidDelegationToken"
        );
        let expired = sign_delegation_token(&private, DID, SPACE, DID, -10).unwrap();
        assert_eq!(
            request(&state, &key, Some(expired), None, None).await.1["error"],
            "InvalidDelegationToken"
        );
        let valid_audience = sign_delegation_token(&private, DID, SPACE, DID, 60).unwrap();
        let wrong_audience = with_audience(
            &valid_audience,
            &private,
            "did:example:other#atproto_pds",
        );
        assert_eq!(
            request(&state, &key, Some(wrong_audience), None, None)
                .await
                .1["error"],
            "InvalidDelegationToken"
        );
        let other_key = SigningKey::from_bytes((&[2u8; 32]).into()).unwrap();
        let mut private_bytes = vec![0x86, 0x26];
        private_bytes.extend_from_slice(&other_key.to_bytes());
        let other_private = format!("z{}", bs58::encode(private_bytes).into_string());
        let forged = sign_delegation_token(&other_private, DID, SPACE, DID, 60).unwrap();
        assert_eq!(
            request(&state, &key, Some(forged), None, None).await.1["error"],
            "InvalidDelegationToken"
        );
    }

    #[tokio::test]
    async fn invalid_options_and_bad_keys_are_rejected() {
        let (_dir, state, _, key) =
            setup(json!({"$type": "com.atproto.memberspace.policy", "publicRead": true}));
        assert_eq!(
            request(&state, "did:key:zbad", None, None, None).await.1["error"],
            "InvalidRequest"
        );
        assert_eq!(
            request(&state, &key, None, Some("invalid".into()), None)
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            request(
                &state,
                &key,
                None,
                None,
                Some(json!({"endpoint":"http://127.0.0.1", "token":"x"}))
            )
            .await
            .1["error"],
            "RegistrationNotConfirmed"
        );
    }

    #[tokio::test]
    async fn challenge_must_be_echoed_and_existing_registration_renews() {
        async fn echo(Json(body): Json<Value>) -> Json<Value> {
            Json(json!({"challenge":body["challenge"]}))
        }
        async fn wrong(Json(_): Json<Value>) -> Json<Value> {
            Json(json!({"challenge":"wrong"}))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/xrpc/com.atproto.space.confirmRegistration",
            axum::routing::post(echo),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let notify = Notify {
            endpoint: format!("http://{addr}"),
            token: "secret".into(),
        };
        assert!(
            confirm_with_client(
                &reqwest::Client::new(),
                notify.endpoint.parse().unwrap(),
                SPACE,
                &notify
            )
            .await
            .is_ok()
        );
        server.abort();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/xrpc/com.atproto.space.confirmRegistration",
            axum::routing::post(wrong),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        assert!(
            confirm_with_client(
                &reqwest::Client::new(),
                format!("http://{addr}").parse().unwrap(),
                SPACE,
                &notify
            )
            .await
            .is_err()
        );
        server.abort();

        let (_dir, state, _, key) =
            setup(json!({"$type":"com.atproto.memberspace.policy","publicRead":true}));
        let now = chrono::Utc::now().timestamp();
        state
            .db
            .renew_sync_registration(SPACE, "https://sync.example", "secret", now - 1)
            .unwrap();
        let (status, body) = request(
            &state,
            &key,
            None,
            None,
            Some(json!({"endpoint":"https://sync.example","token":"secret"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["credential"].is_string());
        assert!(
            state
                .db
                .has_sync_registration(SPACE, "https://sync.example", "secret")
                .unwrap()
        );
        let (_dir, state, _, key) = setup(json!({"$type":"com.atproto.personalspace.policy"}));
        state
            .db
            .renew_sync_registration(SPACE, "https://sync.example", "secret", now + 600)
            .unwrap();
        let (_, body) = request(
            &state,
            &key,
            None,
            None,
            Some(json!({"endpoint":"https://sync.example","token":"secret"})),
        )
        .await;
        assert_eq!(body["error"], "SpaceNotFound");
        assert!(
            !state
                .db
                .has_sync_registration(SPACE, "https://sync.example", "secret")
                .unwrap()
        );
        state.db.delete_current_space(SPACE, DID).unwrap();
        assert_eq!(
            request(&state, &key, None, None, None).await.1["error"],
            "SpaceDeleted"
        );
    }

    #[test]
    fn replay_protection_is_atomic_and_persistent() {
        let (_dir, state, _, _) =
            setup(json!({"$type": "com.atproto.memberspace.policy", "publicRead": true}));
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let state = state.clone();
                std::thread::spawn(move || {
                    consume_single_use(
                        &state,
                        DID,
                        "same-token",
                        chrono::Utc::now().timestamp() + 60,
                    )
                    .unwrap()
                })
            })
            .collect();
        assert_eq!(
            workers
                .into_iter()
                .map(|w| w.join().unwrap())
                .filter(|used| *used)
                .count(),
            1
        );
        assert!(
            !consume_single_use(
                &state,
                DID,
                "same-token",
                chrono::Utc::now().timestamp() + 60
            )
            .unwrap()
        );
    }
}
