//! Authentication and response MACs for current space credential reads.

use std::sync::Arc;

use axum::{
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value;

use super::{
    issuer_key::resolve_issuer_public_key,
    repo_common::{
        authorize_current_space_action, authorize_oauth_scope, authorize_reader, bad_request,
        parse_space, repo_not_found, required, xrpc_error,
    },
    space_lifecycle::authenticate,
};
use crate::{
    pds::{
        auth::{SPACE_CREDENTIAL_TYP, is_oauth_token_request, verify_service_auth_token},
        db::PdsDbError,
        kem_key::get_kem_key,
        oauth::space_permission::SpaceOperation,
        server::PdsState,
    },
    space::{
        MacProfile, MacRequest, MacSecret, SpaceCommit, create_commit_mac_headers,
        create_record_mac_headers, decapsulate, mac_request_from_headers,
        space_credential_from_authorization, verify_credential_sig_for_audience,
    },
    uri::{SpaceUri, is_valid_did},
};

pub struct SyncRead {
    pub space: SpaceUri,
    pub repo: String,
    mac: Option<(MacRequest, MacSecret)>,
}

fn invalid(message: &str) -> Response {
    xrpc_error(StatusCode::UNAUTHORIZED, "InvalidCredential", message)
}

pub async fn authorize_sync_read(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
    collection: Option<&str>,
    profile: MacProfile,
) -> Result<SyncRead, Response> {
    let (space, repo, credential) =
        authorize_sync_access(state, headers, endpoint, space, repo, collection).await?;
    let request = mac_request_from_headers(headers, profile)
        .map_err(|e| xrpc_error(StatusCode::BAD_REQUEST, "InvalidSpaceMac", &e.to_string()))?;
    let mac = match request {
        Some(request) => {
            let key = get_kem_key(&state.db)
                .map_err(|e| {
                    state
                        .log
                        .error(&format!("[SPACE] Failed to load KEM key: {e}"));
                    xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Failed to load KEM key",
                    )
                })?
                .ok_or_else(|| {
                    xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "KEM key not configured",
                    )
                })?;
            let secret = decapsulate(&key, &request.key_share).map_err(|e| {
                xrpc_error(StatusCode::BAD_REQUEST, "InvalidSpaceMac", &e.to_string())
            })?;
            Some((request, secret))
        }
        None if credential => {
            return Err(xrpc_error(
                StatusCode::BAD_REQUEST,
                "InvalidSpaceMac",
                "A response MAC is required",
            ));
        }
        None => None,
    };
    Ok(SyncRead { space, repo, mac })
}

pub async fn authorize_repo_read(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
    collection: Option<&str>,
) -> Result<(SpaceUri, String), Response> {
    let (space, repo, _) =
        authorize_sync_access(state, headers, endpoint, space, repo, collection).await?;
    Ok((space, repo))
}

async fn authorize_sync_access(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    endpoint: &str,
    space: &Option<String>,
    repo: &Option<String>,
    collection: Option<&str>,
) -> Result<(SpaceUri, String, bool), Response> {
    let operation = collection
        .map(SpaceOperation::ReadSelfCollection)
        .unwrap_or(SpaceOperation::ReadSelf);
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let token = authorization.and_then(space_credential_from_authorization);
    let (space, repo, credential) = if let Some(token) = token {
        if !super::is_spaces_enabled(state) {
            return Err(super::spaces_disabled_response());
        }
        let space = parse_space(space)?;
        let repo = required(repo, "repo")?;
        if !is_valid_did(repo) {
            return Err(bad_request("Invalid repo DID"));
        }
        let local = state.db.get_config_property("UserDid").map_err(|e| {
            state.log.error(&format!("[SPACE] Missing repo DID: {e}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Server configuration error",
            )
        })?;
        if repo != local {
            return Err(repo_not_found());
        }
        verify_credential(state, headers, token, &space, repo).await?;
        match state.db.get_config_property_bool("UserIsActive") {
            Ok(false) => {
                return Err(xrpc_error(
                    StatusCode::BAD_REQUEST,
                    "RepoDeactivated",
                    "Account is deactivated",
                ));
            }
            Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
            Err(e) => {
                state
                    .log
                    .error(&format!("[SPACE] Failed to check repo availability: {e}"));
                return Err(xrpc_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "Failed to check repo availability",
                ));
            }
        }
        (space, repo.to_string(), true)
    } else if is_oauth_token_request(headers) {
        if !super::is_spaces_enabled(state) {
            return Err(super::spaces_disabled_response());
        }
        let auth = authenticate(state, headers, "GET", endpoint)?;
        let space = parse_space(space)?;
        let repo = required(repo, "repo")?;
        if !is_valid_did(repo) {
            return Err(bad_request("Invalid repo DID"));
        }
        let local = state.db.get_config_property("UserDid").map_err(|e| {
            state.log.error(&format!("[SPACE] Missing repo DID: {e}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Server configuration error",
            )
        })?;
        if repo != local || auth.did != local {
            return Err(repo_not_found());
        }
        authorize_current_space_action(state, &space, &auth.did, false).await?;
        authorize_oauth_scope(state, &auth, &space, operation).await?;
        (space, repo.to_string(), false)
    } else {
        let (space, repo) =
            authorize_reader(state, headers, endpoint, space, repo, operation)
                .await?;
        (space, repo, false)
    };
    Ok((space, repo, credential))
}

pub(super) async fn verify_credential(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    token: &str,
    space: &SpaceUri,
    repo: &str,
) -> Result<(), Response> {
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(invalid("Malformed credential"));
    }
    let decode = |part| -> Result<Value, Response> {
        let bytes = URL_SAFE_NO_PAD
            .decode(part)
            .map_err(|_| invalid("Malformed credential"))?;
        serde_json::from_slice(&bytes).map_err(|_| invalid("Malformed credential"))
    };
    let header = decode(parts[0])?;
    let claims = decode(parts[1])?;
    if header["typ"].as_str() != Some(SPACE_CREDENTIAL_TYP)
        || header["kid"].as_str() != Some("#atproto")
        || header.get("crit").is_some()
        || claims["iss"].as_str() != Some(space.authority.as_str())
        || claims["sub"].as_str() != Some(space.to_string().as_str())
        || claims.get("aud").is_some()
    {
        return Err(invalid("Invalid credential claims"));
    }
    let now = chrono::Utc::now().timestamp();
    let iat = claims["iat"]
        .as_i64()
        .ok_or_else(|| invalid("Invalid credential issued time"))?;
    let exp = claims["exp"]
        .as_i64()
        .ok_or_else(|| invalid("Invalid credential expiry"))?;
    let jti = claims["jti"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("Missing credential identifier"))?;
    if iat > now + 5 || exp <= now - 5 || exp <= iat || exp.saturating_sub(iat) > 3600 {
        return Err(invalid("Invalid credential lifetime"));
    }
    if claims["cnf"].get("jkt").is_some() {
        return Err(invalid("Credential must use cnf.kid"));
    }
    let key_id = claims["cnf"]["kid"]
        .as_str()
        .ok_or_else(|| invalid("Missing credential key"))?;
    verify_credential_sig_for_audience(headers, key_id, repo)
        .map_err(|_| invalid("Invalid credential request signature"))?;
    let public = resolve_issuer_public_key(state, &space.authority)
        .await
        .map_err(|e| {
            state
                .log
                .error(&format!("[SPACE] Failed to resolve credential issuer: {e}"));
            invalid("Could not verify credential issuer")
        })?;
    let key = public
        .strip_prefix('z')
        .and_then(|v| bs58::decode(v).into_vec().ok())
        .ok_or_else(|| invalid("Invalid credential signing key"))?;
    let alg = if key.starts_with(&[0x80, 0x24]) {
        "ES256"
    } else if key.starts_with(&[0xe7, 0x01]) {
        "ES256K"
    } else {
        return Err(invalid("Unsupported credential signing key"));
    };
    if header["alg"].as_str() != Some(alg)
        || !verify_service_auth_token(token, &public)
            .map_err(|_| invalid("Invalid credential signature"))?
    {
        return Err(invalid("Invalid credential signature"));
    }
    if super::sync_revocation::is_revoked(&state.db, &space.to_string(), jti).map_err(|e| {
        state
            .log
            .error(&format!("[SPACE] Revocation lookup failed: {e}"));
        xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Failed to check credential revocation",
        )
    })? {
        return Err(invalid("Credential has been revoked"));
    }
    Ok(())
}

impl SyncRead {
    pub fn commit_response(
        &self,
        mut response: Response,
        commit: &SpaceCommit,
    ) -> Result<Response, Response> {
        if let Some((request, secret)) = &self.mac {
            let mac =
                create_commit_mac_headers(commit, request, secret.as_bytes()).map_err(|_| {
                    xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Failed to sign response",
                    )
                })?;
            mac.apply(response.headers_mut()).map_err(|_| {
                xrpc_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "Failed to sign response",
                )
            })?;
        }

        response.headers_mut().append(
            header::VARY,
            header::HeaderValue::from_static("Accept-Signature"),
        );
        Ok(response)
    }

    pub fn record_response(
        &self,
        mut response: Response,
        uri: &str,
        cid: &str,
    ) -> Result<Response, Response> {
        if let Some((request, secret)) = &self.mac {
            let mac =
                create_record_mac_headers(uri, cid, request, secret.as_bytes()).map_err(|_| {
                    xrpc_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalServerError",
                        "Failed to sign response",
                    )
                })?;
            mac.apply(response.headers_mut()).map_err(|_| {
                xrpc_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "Failed to sign response",
                )
            })?;
        }
        response.headers_mut().append(
            header::VARY,
            header::HeaderValue::from_static("Accept-Signature"),
        );
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fs::LocalFileSystem,
        log::Logger,
        pds::{
            auth::{sign_service_auth_token, sign_sync_credential},
            blob_db::{BlobDb, create_blob_db},
            db::{Blob, DbSpace, PdsDb, SpaceWrite},
            installer::Installer,
            kem_key::ensure_kem_key,
            user_repo::parse_json_to_dag_cbor,
        },
        repo::CidV1,
        space::{
            ResponseMac, create_space_sig_headers, encapsulate, format_mac_request, p256_did_key,
            read_verified_repo_star, verify_commit_mac, verify_record_mac,
        },
    };
    use p256::ecdsa::SigningKey;
    use serde_json::json;

    static LOG: std::sync::LazyLock<Logger> = std::sync::LazyLock::new(Logger::default_logger);
    const DID: &str = "did:example:alice";
    const SPACE: &str = "at:space/did:example:alice/space.priiv.posts/followers";

    #[tokio::test]
    async fn credential_reads_are_bound_authenticated_and_revocable() {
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
        db.set_config_property(
            "UserPublicKeyMultibase",
            &format!("z{}", bs58::encode(public).into_string()),
        )
        .unwrap();
        db.set_config_property_bool("FeatureEnabled_Spaces", true)
            .unwrap();
        let kem = ensure_kem_key(&db).unwrap();
        let state = Arc::new(PdsState { log: &LOG, lfs, db });
        let space = SpaceUri::from_string(SPACE).unwrap();
        state
            .db
            .insert_space(&DbSpace {
                uri: SPACE.into(),
                owner_did: DID.into(),
                space_type: "space.priiv.posts".into(),
                skey: "followers".into(),
                policy_json: "{}".into(),
                app_access_json: "{}".into(),
                created_date: "2026-01-01T00:00:00Z".into(),
            })
            .unwrap();
        let blob_bytes = b"private test blob";
        let blob_cid = CidV1::compute_cid_for_blob_bytes(blob_bytes)
            .unwrap()
            .get_base32()
            .to_string();
        state
            .db
            .insert_blob(&Blob {
                cid: blob_cid.clone(),
                content_type: "text/plain".into(),
                content_length: blob_bytes.len() as i32,
            })
            .unwrap();
        create_blob_db(&state.lfs, state.log, &state.db)
            .unwrap()
            .insert_blob_bytes(&blob_cid, blob_bytes)
            .await
            .unwrap();
        let commit = state
            .db
            .apply_space_writes(
                &space,
                DID,
                vec![SpaceWrite::Create {
                    collection: "space.priiv.post".into(),
                    rkey: "x".into(),
                    record: parse_json_to_dag_cbor(
                        &json!({"$type":"space.priiv.post", "text":"test",
                            "embed":{"$type":"blob","ref":{"$link":blob_cid},"mimeType":"text/plain","size":blob_bytes.len()}}),
                    )
                    .unwrap(),
                }],
            )
            .unwrap()
            .commit
            .unwrap();
        let credential_key = SigningKey::from_bytes((&[2u8; 32]).into()).unwrap();
        let token = sign_sync_credential(
            &private,
            DID,
            SPACE,
            &p256_did_key(credential_key.verifying_key()),
        )
        .unwrap();
        let authorization = format!("Atproto-Space-Credential {token}");
        let mut headers = HeaderMap::new();
        create_space_sig_headers(&authorization, DID, &credential_key)
            .unwrap()
            .apply(&mut headers)
            .unwrap();
        let account_auth = crate::pds::auth::check_user_auth(
            &state,
            &headers,
            Some(&[crate::pds::auth::AuthType::SpaceCredential]),
            "GET",
            "/xrpc/com.atproto.space.getSpace",
        );
        assert!(account_auth.is_authenticated);
        let encapsulation = encapsulate(&kem).unwrap();
        let accept = format_mac_request(MacProfile::Commit, &encapsulation.key_share).unwrap();
        headers.insert("accept-signature", accept.parse().unwrap());
        let params = (Some(SPACE.to_string()), Some(DID.to_string()));
        let read = authorize_sync_read(
            &state,
            &headers,
            "com.atproto.space.getLatestCommit",
            &params.0,
            &params.1,
            None,
            MacProfile::Commit,
        )
        .await
        .unwrap();
        let response = read
            .commit_response(Response::new(axum::body::Body::empty()), &commit)
            .unwrap();
        verify_commit_mac(
            &ResponseMac {
                headers: response.headers(),
                key_share: &encapsulation.key_share,
                secret: encapsulation.secret.as_bytes(),
            },
            &commit,
        )
        .unwrap();
        let addr = || axum::extract::ConnectInfo("127.0.0.1:1234".parse().unwrap());
        let commit_query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::get_latest_commit::get_latest_commit(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(commit_query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        verify_commit_mac(
            &ResponseMac {
                headers: response.headers(),
                key_share: &encapsulation.key_share,
                secret: encapsulation.secret.as_bytes(),
            },
            &commit,
        )
        .unwrap();
        let ops_query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::list_repo_ops::list_repo_ops(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(ops_query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        verify_commit_mac(
            &ResponseMac {
                headers: response.headers(),
                key_share: &encapsulation.key_share,
                secret: encapsulation.secret.as_bytes(),
            },
            &commit,
        )
        .unwrap();
        let repo_query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::get_space_repo::get_space_repo(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(repo_query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let (parts, body) = response.into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        let (_, records) = read_verified_repo_star(
            &bytes[..],
            DID,
            SPACE,
            &ResponseMac {
                headers: &parts.headers,
                key_share: &encapsulation.key_share,
                secret: encapsulation.secret.as_bytes(),
            },
        )
        .unwrap();
        assert_eq!(records.len(), 1);
        let mut record_headers = headers.clone();
        record_headers.insert(
            "accept-signature",
            format_mac_request(MacProfile::Record, &encapsulation.key_share)
                .unwrap()
                .parse()
                .unwrap(),
        );
        let record_query = serde_json::from_value(
            json!({"space":SPACE,"repo":DID,"collection":"space.priiv.post","rkey":"x"}),
        )
        .unwrap();
        let response = super::super::get_space_repo_record::get_space_repo_record(
            axum::extract::State(state.clone()),
            addr(),
            record_headers,
            axum::extract::Query(record_query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let (parts, body) = response.into_parts();
        let body: Value =
            serde_json::from_slice(&axum::body::to_bytes(body, usize::MAX).await.unwrap()).unwrap();
        verify_record_mac(
            &ResponseMac {
                headers: &parts.headers,
                key_share: &encapsulation.key_share,
                secret: encapsulation.secret.as_bytes(),
            },
            body["uri"].as_str().unwrap(),
            body["cid"].as_str().unwrap(),
        )
        .unwrap();
        let query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::list_space_records::list_space_records(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["records"].as_array().unwrap().len(), 1);
        let query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::list_space_blobs::list_space_blobs(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["cids"], json!([blob_cid]));
        let query =
            serde_json::from_value(json!({"space":SPACE,"repo":DID,"cid":blob_cid})).unwrap();
        let response = super::super::get_space_blob::get_space_blob(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()[..],
            blob_bytes
        );
        let query =
            serde_json::from_value(json!({"space":SPACE,"repo":DID,"cid":"missing"})).unwrap();
        let response = super::super::get_space_blob::get_space_blob(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["error"], "BlobNotFound");
        state
            .db
            .set_config_property_bool("UserIsActive", false)
            .unwrap();
        let query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::list_space_records::list_space_records(
            axum::extract::State(state.clone()),
            addr(),
            headers.clone(),
            axum::extract::Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        state
            .db
            .set_config_property_bool("UserIsActive", true)
            .unwrap();
        let mut no_mac = headers.clone();
        no_mac.remove("accept-signature");
        assert_eq!(
            authorize_sync_read(
                &state,
                &no_mac,
                "com.atproto.space.getLatestCommit",
                &params.0,
                &params.1,
                None,
                MacProfile::Commit
            )
            .await
            .err()
            .unwrap()
            .status(),
            StatusCode::BAD_REQUEST
        );
        let mut altered = headers.clone();
        altered.insert(
            "atproto-space-audience",
            "did:example:other".parse().unwrap(),
        );
        assert_eq!(
            authorize_sync_read(
                &state,
                &altered,
                "com.atproto.space.getLatestCommit",
                &params.0,
                &params.1,
                None,
                MacProfile::Commit
            )
            .await
            .err()
            .unwrap()
            .status(),
            StatusCode::UNAUTHORIZED
        );
        let payload: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.split('.').nth(1).unwrap())
                .unwrap(),
        )
        .unwrap();
        let service = sign_service_auth_token(
            &private,
            DID,
            DID,
            Some("com.atproto.space.notifyCredentialsRevoked"),
            60,
        )
        .unwrap();
        let mut service_headers = HeaderMap::new();
        service_headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {service}").parse().unwrap(),
        );
        let body =
            serde_json::from_value(json!({"space":SPACE,"credentials":[payload["jti"]]})).unwrap();
        let response = super::super::sync_revocation::notify_credentials_revoked(
            axum::extract::State(state.clone()),
            axum::extract::ConnectInfo("127.0.0.1:1234".parse().unwrap()),
            service_headers,
            axum::Json(body),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !crate::pds::auth::check_user_auth(
                &state,
                &headers,
                Some(&[crate::pds::auth::AuthType::SpaceCredential]),
                "GET",
                "/xrpc/com.atproto.space.getSpace",
            )
            .is_authenticated
        );
        assert_eq!(
            authorize_sync_read(
                &state,
                &headers,
                "com.atproto.space.getLatestCommit",
                &params.0,
                &params.1,
                None,
                MacProfile::Commit
            )
            .await
            .err()
            .unwrap()
            .status(),
            StatusCode::UNAUTHORIZED
        );
    }
}
