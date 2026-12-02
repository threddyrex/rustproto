//! Current-alpha space creation and authority-only policy lookup.
//! Missing OAuth grants return 403 `ScopeMissingError` with the required scope.

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Json,
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    is_spaces_enabled,
    repo_common::{count_request, xrpc_error},
    spaces_disabled_response,
};
use crate::{
    pds::{
        auth::{
            AuthType, auth_failure_response, check_user_auth, is_oauth_token_request,
            validate_oauth_access_token,
        },
        db::PdsDbError,
        oauth::{
            is_oauth_enabled,
            space_permission::{SpaceOperation, SpacePermission},
        },
        server::PdsState,
        user_repo::{UserRepo, parse_json_to_dag_cbor},
    },
    uri::{SpaceUri, is_valid_did},
};

const CREATE: &str = "com.atproto.space.createSpace";
const GET: &str = "com.atproto.space.getSpace";
const UPDATE: &str = "com.atproto.space.updateSpace";
const PERSONAL: &str = "com.atproto.personalspace.policy";
const MEMBER: &str = "com.atproto.memberspace.policy";
const MANAGED: &str = "com.atproto.managedspace.policy";

#[derive(Deserialize)]
pub struct CreateRequest {
    #[serde(rename = "spaceType")]
    space_type: String,
    skey: Option<String>,
    policy: Value,
}

#[derive(Deserialize)]
pub struct UpdateRequest {
    space: String,
    policy: Value,
}

#[derive(Deserialize)]
pub struct GetParams {
    #[serde(default)]
    space: String,
}

pub(super) struct AccountAuth {
    pub(super) did: String,
    pub(super) oauth_scope: Option<String>,
}

fn space_scope_diagnostics(scope: &str) -> String {
    let mut grants = Vec::new();
    let mut invalid = 0;
    for token in scope.split_whitespace().filter(|token| {
        *token == "space" || token.starts_with("space:") || token.starts_with("space?")
    }) {
        match SpacePermission::parse(token) {
            Some(grant) => grants.push(grant),
            None => invalid += 1,
        }
    }
    format!("space_grants={grants:?} invalid_space_grants={invalid}")
}

pub(super) fn authenticate(
    state: &Arc<PdsState>,
    headers: &HeaderMap,
    method: &str,
    endpoint: &str,
) -> Result<AccountAuth, Response> {
    let path = format!("/xrpc/{endpoint}");
    if is_oauth_token_request(headers) {
        if !is_oauth_enabled(&state.db) {
            return Err(xrpc_error(
                StatusCode::UNAUTHORIZED,
                "InvalidToken",
                "OAuth is not enabled",
            ));
        }
        let auth = validate_oauth_access_token(state, headers, method, &path);
        if !auth.is_valid {
            return Err(xrpc_error(
                StatusCode::UNAUTHORIZED,
                if auth.is_expired {
                    "ExpiredToken"
                } else {
                    "InvalidToken"
                },
                auth.error.as_deref().unwrap_or("Invalid OAuth token"),
            ));
        }
        let did = auth.subject.ok_or_else(|| {
            xrpc_error(
                StatusCode::UNAUTHORIZED,
                "InvalidToken",
                "Token has no subject",
            )
        })?;
        let scope = auth.scope.ok_or_else(|| {
            xrpc_error(
                StatusCode::UNAUTHORIZED,
                "InvalidToken",
                "Token has no scope",
            )
        })?;
        Ok(AccountAuth {
            did,
            oauth_scope: Some(scope),
        })
    } else {
        let auth = check_user_auth(state, headers, Some(&[AuthType::Legacy]), method, &path);
        if !auth.is_authenticated {
            if auth.error.as_deref() == Some("Invalid scope") {
                return Err(xrpc_error(
                    StatusCode::UNAUTHORIZED,
                    "InvalidToken",
                    "Bad token scope",
                ));
            }
            return Err(auth_failure_response(&auth));
        }
        let did = auth.user_did.ok_or_else(|| {
            xrpc_error(
                StatusCode::UNAUTHORIZED,
                "InvalidToken",
                "Token has no subject",
            )
        })?;
        Ok(AccountAuth {
            did,
            oauth_scope: None,
        })
    }
}

pub(super) fn authorize(
    auth: &AccountAuth,
    space: &SpaceUri,
    operation: SpaceOperation<'_>,
) -> Result<(), Response> {
    if let Some(scope) = &auth.oauth_scope {
        if !scope
            .split_whitespace()
            .filter_map(SpacePermission::parse)
            .any(|p| p.allows(space, &auth.did, operation, None))
        {
            let mut params = url::form_urlencoded::Serializer::new(String::new());
            params
                .append_pair("authority", &space.authority)
                .append_pair("skey", &space.skey);
            match operation {
                SpaceOperation::Read => {
                    params.append_pair("action", "read");
                }
                SpaceOperation::ReadSelf | SpaceOperation::ReadSelfCollection(_) => {
                    params.append_pair("action", "read_self");
                }
                SpaceOperation::Create(collection)
                | SpaceOperation::Update(collection)
                | SpaceOperation::Delete(collection) => {
                    let action = match operation {
                        SpaceOperation::Create(_) => "create",
                        SpaceOperation::Update(_) => "update",
                        _ => "delete",
                    };
                    params
                        .append_pair("collection", collection)
                        .append_pair("action", action);
                }
                SpaceOperation::ManageCreate
                | SpaceOperation::ManageUpdate
                | SpaceOperation::ManageDelete => {
                    let manage = match operation {
                        SpaceOperation::ManageCreate => "create",
                        SpaceOperation::ManageUpdate => "update",
                        _ => "delete",
                    };
                    params
                        .append_pair("action", "read_self")
                        .append_pair("manage", manage);
                }
            }
            let required_scope = format!("space:{}?{}", space.space_type, params.finish());
            return Err(xrpc_error(
                StatusCode::FORBIDDEN,
                "ScopeMissingError",
                &format!("Missing required scope \"{required_scope}\""),
            ));
        }
    }
    if space.authority != auth.did {
        return Err(xrpc_error(
            StatusCode::BAD_REQUEST,
            "NotAuthorized",
            "Not the space authority",
        ));
    }
    Ok(())
}

fn valid_service_ref(value: &str) -> bool {
    let Some((did, fragment)) = value.split_once('#') else {
        return false;
    };
    if !is_valid_did(did) || fragment.is_empty() {
        return false;
    }
    let bytes = fragment.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(&b) {
            i += 1;
        } else if b == b'%'
            && i + 2 < bytes.len()
            && bytes[i + 1].is_ascii_hexdigit()
            && bytes[i + 2].is_ascii_hexdigit()
        {
            i += 3;
        } else {
            return false;
        }
    }
    true
}

fn normalize_policy(policy: &Value) -> Result<Value, &'static str> {
    let obj = policy.as_object().ok_or("Policy must be an object")?;
    let ty = obj
        .get("$type")
        .and_then(Value::as_str)
        .ok_or("Policy is missing $type")?;
    let bool_field = |name: &str| -> Result<bool, &'static str> {
        match obj.get(name) {
            None => Ok(false),
            Some(Value::Bool(v)) => Ok(*v),
            _ => Err("Invalid policy boolean"),
        }
    };
    match ty {
        PERSONAL => Ok(json!({ "$type": PERSONAL })),
        MEMBER => {
            let mut result = json!({
                "$type": MEMBER,
                "publicRead": bool_field("publicRead")?,
                "publicWrite": bool_field("publicWrite")?,
                "publishPolicy": bool_field("publishPolicy")?,
                "publishMembers": bool_field("publishMembers")?,
            });
            if let Some(apps) = obj.get("allowedApps") {
                let apps = apps.as_array().ok_or("allowedApps must be an array")?;
                if !apps
                    .iter()
                    .all(|v| v.as_str().is_some_and(|s| url::Url::parse(s).is_ok()))
                {
                    return Err("allowedApps must contain valid URIs");
                }
                result["allowedApps"] = Value::Array(apps.clone());
            }
            Ok(result)
        }
        MANAGED => {
            let app = obj
                .get("managingApp")
                .and_then(Value::as_str)
                .filter(|s| valid_service_ref(s))
                .ok_or("managingApp must be a DID service reference")?;
            Ok(
                json!({ "$type": MANAGED, "managingApp": app, "publishPolicy": bool_field("publishPolicy")? }),
            )
        }
        _ => Err("Unsupported policy"),
    }
}

pub async fn create_current_space(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<CreateRequest>,
) -> Response {
    count_request(&state, &headers, addr, CREATE);
    if !is_spaces_enabled(&state) {
        return spaces_disabled_response();
    }
    let auth = match authenticate(&state, &headers, "POST", CREATE) {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    match state.db.get_config_property_bool("UserIsActive") {
        Ok(false) => {
            return xrpc_error(
                StatusCode::BAD_REQUEST,
                "RepoDeactivated",
                "Account is deactivated",
            );
        }
        Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
        Err(error) => {
            state
                .log
                .error(&format!("[SPACE] failed to read account status: {error}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to check account status",
            );
        }
    }
    if !SpaceUri::is_valid_nsid(&body.space_type) {
        return xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Invalid spaceType",
        );
    }
    let skey = body.skey.unwrap_or_else(UserRepo::generate_tid);
    if !SpaceUri::is_valid_skey(&skey) {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid skey");
    }
    let space = SpaceUri {
        authority: auth.did.clone(),
        space_type: body.space_type,
        skey,
    };
    if let Err(response) = authorize(&auth, &space, SpaceOperation::ManageCreate) {
        return response;
    }
    let policy = match normalize_policy(&body.policy) {
        Ok(policy) => policy,
        Err(message) => return xrpc_error(StatusCode::BAD_REQUEST, "UnsupportedPolicy", message),
    };
    let record = if policy.get("publishPolicy").and_then(Value::as_bool) == Some(true) {
        match parse_json_to_dag_cbor(
            &json!({ "$type": "com.atproto.space.policy", "policy": policy }),
        ) {
            Ok(record) => Some(record),
            Err(error) => {
                state
                    .log
                    .error(&format!("[SPACE] policy serialization failed: {error}"));
                return xrpc_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "Failed to serialize policy",
                );
            }
        }
    } else {
        None
    };
    match state
        .db
        .create_space_with_policy_record(&space, &policy.to_string(), record)
    {
        Ok(()) => Json(json!({ "space": space.to_string() })).into_response(),
        Err(PdsDbError::SpaceAlreadyExists(_)) => xrpc_error(
            StatusCode::BAD_REQUEST,
            "SpaceAlreadyExists",
            "Space already exists",
        ),
        Err(error) => {
            state.log.error(&format!("[SPACE] create failed: {error}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to create space",
            )
        }
    }
}

pub async fn get_current_space(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(params): Query<GetParams>,
) -> Response {
    if params.space.is_empty() {
        state
            .log
            .info("[SPACE] [GET] denied reason=missing_space_parameter");
        return xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Missing required parameter: space",
        );
    }
    count_request(&state, &headers, addr, GET);
    if !is_spaces_enabled(&state) {
        state.log.info("[SPACE] [GET] denied reason=spaces_disabled");
        return spaces_disabled_response();
    }
    let auth = match authenticate(&state, &headers, "GET", GET) {
        Ok(auth) => auth,
        Err(response) => {
            state.log.info(&format!(
                "[SPACE] [GET] denied reason=authentication_failed status={}",
                response.status().as_u16()
            ));
            return response;
        }
    };
    let Some(space) = SpaceUri::from_string(&params.space) else {
        state.log.info(&format!(
            "[SPACE] [GET] denied reason=invalid_space_uri space={:?}",
            params.space
        ));
        return xrpc_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Invalid space URI",
        );
    };
    if let Err(response) = authorize(&auth, &space, SpaceOperation::ReadSelf) {
        let scope_diagnostics = auth
            .oauth_scope
            .as_deref()
            .map(space_scope_diagnostics)
            .unwrap_or_else(|| "auth=legacy".to_string());
        state.log.info(&format!(
            "[SPACE] [GET] denied reason={} status={} space={} authority_matches_caller={} {}",
            if response.status() == StatusCode::FORBIDDEN {
                "scope_missing"
            } else {
                "not_authority"
            },
            response.status().as_u16(),
            space,
            space.authority == auth.did,
            scope_diagnostics
        ));
        return response;
    }
    let stored = match state.db.get_space(&space.to_string()) {
        Ok(space) => space,
        Err(PdsDbError::SpaceNotFound(_)) => {
            state.log.info(&format!("[SPACE] [GET] not_found space={space}"));
            return xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found");
        }
        Err(error) => {
            state.log.error(&format!("[SPACE] get failed: {error}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to load space",
            );
        }
    };
    let policy: Value = match serde_json::from_str(&stored.policy_json) {
        Ok(policy) => policy,
        Err(error) => {
            state.log.error(&format!("[SPACE] corrupt policy: {error}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Stored policy is corrupt",
            );
        }
    };
    if let Err(error) = normalize_policy(&policy) {
        state
            .log
            .error(&format!("[SPACE] invalid stored policy: {error}"));
        return xrpc_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Stored policy is not a current space policy",
        );
    }
    Json(json!({ "space": space.to_string(), "policy": policy })).into_response()
}

pub async fn update_current_space(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<UpdateRequest>,
) -> Response {
    count_request(&state, &headers, addr, UPDATE);
    if !is_spaces_enabled(&state) {
        return spaces_disabled_response();
    }
    let Some(space) = SpaceUri::from_string(&body.space) else {
        return xrpc_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid space");
    };
    let auth = match authenticate(&state, &headers, "POST", UPDATE) {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    if let Err(response) = authorize(&auth, &space, SpaceOperation::ManageUpdate) {
        return response;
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
        Err(error) => {
            state
                .log
                .error(&format!("[SPACE] failed to read account status: {error}"));
            return xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to check account status",
            );
        }
    }
    let policy = match normalize_policy(&body.policy) {
        Ok(policy) => policy,
        Err(message) => return xrpc_error(StatusCode::BAD_REQUEST, "UnsupportedPolicy", message),
    };
    let record = if policy["publishPolicy"].as_bool() == Some(true) {
        match parse_json_to_dag_cbor(
            &json!({ "$type": "com.atproto.space.policy", "policy": policy }),
        ) {
            Ok(record) => Some(record),
            Err(error) => {
                state
                    .log
                    .error(&format!("[SPACE] policy serialization failed: {error}"));
                return xrpc_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "Failed to serialize policy",
                );
            }
        }
    } else {
        None
    };
    match state
        .db
        .update_space_policy(&space, &policy.to_string(), record)
    {
        Ok(()) => Json(json!({})).into_response(),
        Err(PdsDbError::SpaceNotFound(_)) => {
            xrpc_error(StatusCode::BAD_REQUEST, "SpaceNotFound", "Space not found")
        }
        Err(error) => {
            state.log.error(&format!("[SPACE] update failed: {error}"));
            xrpc_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Failed to update space",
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
            auth::generate_access_jwt,
            db::{LegacySession, OauthSession, PdsDb, get_current_datetime_for_db},
            installer::Installer,
        },
    };

    static LOG: std::sync::LazyLock<Logger> = std::sync::LazyLock::new(Logger::default_logger);

    fn setup() -> (tempfile::TempDir, Arc<PdsState>, HeaderMap) {
        let dir = tempfile::tempdir().unwrap();
        let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
        Installer::install_db(&lfs, &LOG, false).unwrap();
        let db = PdsDb::connect(&lfs).unwrap();
        db.set_config_property("UserDid", "did:example:alice")
            .unwrap();
        db.set_config_property("JwtSecret", "test-secret").unwrap();
        db.set_config_property_bool("FeatureEnabled_Spaces", true)
            .unwrap();
        let token =
            generate_access_jwt("did:example:alice", "did:example:pds", "test-secret").unwrap();
        let now = get_current_datetime_for_db();
        db.create_legacy_session(&LegacySession {
            access_jwt: token.clone(),
            refresh_jwt: "refresh".into(),
            created_date: now.clone(),
            last_used_date: now,
            ip_address: "127.0.0.1".into(),
            user_agent: "test".into(),
        })
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("Authorization", format!("Bearer {token}").parse().unwrap());
        (dir, Arc::new(PdsState { log: &LOG, lfs, db }), headers)
    }

    fn addr() -> ConnectInfo<SocketAddr> {
        ConnectInfo("127.0.0.1:1234".parse().unwrap())
    }

    async fn body(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn oauth_headers(
        state: &Arc<PdsState>,
        method: &str,
        endpoint: &str,
        scope: &str,
    ) -> HeaderMap {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        use p256::ecdsa::{Signature, SigningKey, signature::Signer};
        use sha2::{Digest, Sha256};

        state
            .db
            .set_config_property_bool("FeatureEnabled_Oauth", true)
            .unwrap();
        state
            .db
            .set_config_property("PdsHostname", "pds.example.com")
            .unwrap();
        let signing_key = SigningKey::from_bytes((&[1u8; 32]).into()).unwrap();
        let point = signing_key.verifying_key().to_sec1_point(false);
        let x = URL_SAFE_NO_PAD.encode(point.x().unwrap());
        let y = URL_SAFE_NO_PAD.encode(point.y().unwrap());
        let thumbprint = URL_SAFE_NO_PAD.encode(Sha256::digest(format!(
            r#"{{"crv":"P-256","kty":"EC","x":"{x}","y":"{y}"}}"#
        )));
        let now = get_current_datetime_for_db();
        state
            .db
            .insert_oauth_session(&OauthSession {
                session_id: format!("session-{scope}"),
                client_id: "https://app.example/client.json".into(),
                scope: scope.into(),
                requested_scope: scope.into(),
                dpop_jwk_thumbprint: thumbprint.clone(),
                refresh_token: format!("refresh-{scope}"),
                refresh_token_expires_date: "9999-12-31T23:59:59Z".into(),
                created_date: now.clone(),
                last_used_date: now,
                ip_address: "127.0.0.1".into(),
                auth_type: "Passkey".into(),
            })
            .unwrap();
        let claims = json!({
            "sub": "did:example:alice", "iss": "https://pds.example.com",
            "aud": "https://pds.example.com", "scope": scope,
            "client_id": "https://app.example/client.json",
            "exp": chrono::Utc::now().timestamp() + 3600,
            "cnf": {"jkt": thumbprint},
        });
        let mut jwt_header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256);
        jwt_header.typ = Some("at+jwt".into());
        let token = jsonwebtoken::encode(
            &jwt_header,
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(b"test-secret"),
        )
        .unwrap();
        let header =
            json!({"typ":"dpop+jwt", "alg":"ES256", "jwk":{"kty":"EC","crv":"P-256","x":x,"y":y}});
        let payload = json!({"jti": uuid::Uuid::new_v4().to_string(), "htm":method, "htu":format!("https://pds.example.com/xrpc/{endpoint}"), "iat":chrono::Utc::now().timestamp()});
        let signed = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(payload.to_string())
        );
        let signature: Signature = signing_key.sign(signed.as_bytes());
        let mut headers = HeaderMap::new();
        headers.insert("Authorization", format!("DPoP {token}").parse().unwrap());
        headers.insert(
            "DPoP",
            format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
                .parse()
                .unwrap(),
        );
        headers
    }

    #[tokio::test]
    async fn create_get_and_duplicate_with_published_policy() {
        let (_dir, state, headers) = setup();
        let request = || CreateRequest {
            space_type: "space.priiv.posts".into(),
            skey: Some("followers".into()),
            policy: json!({"$type": MEMBER, "publicRead": true, "publishPolicy": true}),
        };
        let response = create_current_space(
            State(state.clone()),
            addr(),
            headers.clone(),
            Json(request()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let uri = body(response).await["space"].as_str().unwrap().to_string();
        let response = get_current_space(
            State(state.clone()),
            addr(),
            headers.clone(),
            Query(GetParams { space: uri.clone() }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body(response).await,
            json!({
                "space": uri, "policy": {"$type": MEMBER, "publicRead": true, "publicWrite": false, "publishPolicy": true, "publishMembers": false}
            })
        );
        let record = state
            .db
            .get_space_record(
                &uri,
                "did:example:alice",
                "com.atproto.space.policy",
                "self",
            )
            .unwrap()
            .unwrap();
        let record = crate::repo::DagCborObject::from_bytes(&record.value)
            .unwrap()
            .to_json_value();
        assert_eq!(record["policy"]["$type"], MEMBER);
        let response = create_current_space(State(state), addr(), headers, Json(request())).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body(response).await["error"], "SpaceAlreadyExists");
    }

    #[tokio::test]
    async fn failed_publication_rolls_back_creation() {
        let (_dir, state, headers) = setup();
        state
            .db
            .get_connection()
            .unwrap()
            .execute("DROP TABLE SpaceRecordOp", [])
            .unwrap();
        let response = create_current_space(
            State(state.clone()),
            addr(),
            headers,
            Json(CreateRequest {
                space_type: "space.priiv.posts".into(),
                skey: Some("followers".into()),
                policy: json!({"$type": MEMBER, "publishPolicy": true}),
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            !state
                .db
                .space_exists("at:space/did:example:alice/space.priiv.posts/followers")
                .unwrap()
        );
    }

    #[tokio::test]
    async fn missing_space_and_disabled_feature_are_reported() {
        let (_dir, state, headers) = setup();
        let response = get_current_space(
            State(state.clone()),
            addr(),
            headers.clone(),
            Query(GetParams {
                space: String::new(),
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            body(response).await["message"],
            "Missing required parameter: space"
        );

        let query = || {
            Query(GetParams {
                space: "at:space/did:example:alice/space.priiv.posts/followers".into(),
            })
        };
        let response =
            get_current_space(State(state.clone()), addr(), headers.clone(), query()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body(response).await["error"], "SpaceNotFound");
        state
            .db
            .set_config_property_bool("FeatureEnabled_Spaces", false)
            .unwrap();
        let response = get_current_space(State(state), addr(), headers, query()).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(body(response).await["error"], "SpacesDisabled");
    }

    #[tokio::test]
    async fn current_personal_policy_allows_the_authority_repo() {
        let (_dir, state, headers) = setup();
        let response = create_current_space(
            State(state.clone()),
            addr(),
            headers.clone(),
            Json(CreateRequest {
                space_type: "space.priiv.posts".into(),
                skey: Some("followers".into()),
                policy: json!({"$type": PERSONAL}),
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let space = Some("at:space/did:example:alice/space.priiv.posts/followers".into());
        let repo = Some("did:example:alice".into());
        let oauth = oauth_headers(
            &state,
            "GET",
            "com.atproto.space.getRecord",
            "space:space.priiv.posts?action=read_self",
        );
        let result = super::super::repo_common::authorize_reader(
            &state,
            &oauth,
            "com.atproto.space.getRecord",
            &space,
            &repo,
            crate::pds::oauth::space_permission::SpaceOperation::ReadSelf,
        )
        .await;
        assert!(result.is_ok());
    }

    #[test]
    fn requires_distinct_scopes_for_create_and_get() {
        let space = SpaceUri::from_string("at:space/did:example:alice/space.priiv.posts/followers")
            .unwrap();
        let mut auth = AccountAuth {
            did: "did:example:alice".into(),
            oauth_scope: Some("space:space.priiv.posts?action=read_self".into()),
        };
        assert!(authorize(&auth, &space, SpaceOperation::ReadSelf).is_ok());
        assert!(authorize(&auth, &space, SpaceOperation::ManageCreate).is_err());
        auth.oauth_scope = Some("space:space.priiv.posts?manage=create&action=create".into());
        assert!(authorize(&auth, &space, SpaceOperation::ManageCreate).is_ok());
        assert!(authorize(&auth, &space, SpaceOperation::ReadSelf).is_err());
        auth.did = "did:example:bob".into();
        assert!(authorize(&auth, &space, SpaceOperation::ManageCreate).is_err());
    }

    #[test]
    fn scope_diagnostics_only_include_valid_space_grants() {
        let diagnostics = space_scope_diagnostics(
            "atproto repo:* include:example.permissions space:space.priiv.posts?action=read_self space:private-secret?unknown=value",
        );
        assert!(diagnostics.contains("space.priiv.posts"));
        assert!(diagnostics.contains("read_self"));
        assert!(diagnostics.contains("invalid_space_grants=1"));
        assert!(!diagnostics.contains("private-secret"));
        assert!(!diagnostics.contains("example.permissions"));
    }

    #[tokio::test]
    async fn oauth_endpoint_checks_scope_from_validated_token() {
        let (_dir, state, _) = setup();
        let request = || CreateRequest {
            space_type: "space.priiv.posts".into(),
            skey: Some("followers".into()),
            policy: json!({"$type": PERSONAL}),
        };
        let headers = oauth_headers(&state, "POST", CREATE, "atproto repo:*");
        let response =
            create_current_space(State(state.clone()), addr(), headers, Json(request())).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            body(response).await,
            json!({
                "error": "ScopeMissingError",
                "message": "Missing required scope \"space:space.priiv.posts?authority=did%3Aexample%3Aalice&skey=followers&action=read_self&manage=create\""
            })
        );
        let headers = oauth_headers(
            &state,
            "POST",
            CREATE,
            "space:space.priiv.posts?manage=create",
        );
        let response =
            create_current_space(State(state.clone()), addr(), headers, Json(request())).await;
        assert_eq!(response.status(), StatusCode::OK);
        let headers = oauth_headers(
            &state,
            "GET",
            GET,
            "space:space.priiv.posts?action=create&manage=create",
        );
        let response = get_current_space(
            State(state.clone()),
            addr(),
            headers,
            Query(GetParams {
                space: "at:space/did:example:alice/space.priiv.posts/followers".into(),
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            body(response).await,
            json!({
                "error": "ScopeMissingError",
                "message": "Missing required scope \"space:space.priiv.posts?authority=did%3Aexample%3Aalice&skey=followers&action=read_self\""
            })
        );
        let headers = oauth_headers(
            &state,
            "GET",
            GET,
            "space:space.priiv.posts?action=read_self",
        );
        let response = get_current_space(
            State(state),
            addr(),
            headers,
            Query(GetParams {
                space: "at:space/did:example:alice/space.priiv.posts/followers".into(),
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn oauth_scope_errors_precede_lookup_and_authority_checks() {
        for (authority, scope, status, error) in [
            ("alice", "atproto repo:*", StatusCode::FORBIDDEN, "ScopeMissingError"),
            ("bob", "atproto repo:*", StatusCode::FORBIDDEN, "ScopeMissingError"),
            (
                "bob",
                "space:space.priiv.posts?authority=*&action=read_self",
                StatusCode::BAD_REQUEST,
                "NotAuthorized",
            ),
        ] {
            let (_dir, state, _) = setup();
            let headers = oauth_headers(&state, "GET", GET, scope);
            let response = get_current_space(
                State(state),
                addr(),
                headers,
                Query(GetParams {
                    space: format!(
                        "at:space/did:example:{authority}/space.priiv.posts/followers"
                    ),
                }),
            )
            .await;
            assert_eq!(response.status(), status);
            assert_eq!(body(response).await["error"], error);
        }
    }

    #[tokio::test]
    async fn oauth_repo_reads_enforce_read_self_scope() {
        let method = "com.atproto.space.listRecords";
        let space = Some("at:space/did:example:alice/space.priiv.posts/followers".to_string());
        let repo = Some("did:example:alice".to_string());
        let (_dir, state, _) = setup();
        let headers = oauth_headers(&state, "GET", method, "space:space.priiv.posts?action=read_self");
        assert!(super::super::sync_read_auth::authorize_repo_read(&state, &headers, method, &space, &repo, None).await.is_ok());
        let (_dir, state, _) = setup();
        let headers = oauth_headers(&state, "GET", method, "space:space.priiv.posts?action=create");
        assert_eq!(super::super::sync_read_auth::authorize_repo_read(&state, &headers, method, &space, &repo, None).await.err().unwrap().status(), StatusCode::FORBIDDEN);
        let (_dir, state, _) = setup();
        let headers = oauth_headers(&state, "GET", method, "space:space.priiv.posts?action=read_self&collection=com.example.posts");
        assert!(super::super::sync_read_auth::authorize_repo_read(&state, &headers, method, &space, &repo, Some("com.example.posts")).await.is_ok());
        assert_eq!(super::super::sync_read_auth::authorize_repo_read(&state, &headers, method, &space, &repo, Some("com.example.comments")).await.err().unwrap().status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn validates_and_normalizes_policies() {
        assert_eq!(
            normalize_policy(&json!({"$type": PERSONAL, "ignored": true})).unwrap(),
            json!({"$type": PERSONAL})
        );
        assert!(normalize_policy(&json!({"$type": MEMBER, "publicRead": "true"})).is_err());
        assert!(normalize_policy(&json!({"$type": MEMBER, "allowedApps": ["not a uri"]})).is_err());
        assert!(
            normalize_policy(&json!({"$type": MANAGED, "managingApp": "did:web:example.com#app"}))
                .is_ok()
        );
        assert!(
            normalize_policy(&json!({"$type": MANAGED, "managingApp": "did:web:example.com#"}))
                .is_err()
        );
        assert!(normalize_policy(&json!({"$type": "unknown"})).is_err());
    }
}
