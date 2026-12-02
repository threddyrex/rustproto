//! Durable delivery of repo notices and syncer lifecycle notifications.

use std::{sync::Arc, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use serde_json::{Value, json};

use super::{safe_fetch::client_for, writer_sync::process_update};
use crate::{
    pds::{
        auth::sign_service_auth_token,
        db::{DbSpaceRepoNotice, PdsDbError, SyncDelivery},
        server::PdsState,
    },
    uri::SpaceUri,
    ws::DEFAULT_APP_VIEW_HOST_NAME,
};

enum DeliveryError {
    Retry(String),
    Permanent(String),
}

fn status_error(status: reqwest::StatusCode) -> DeliveryError {
    let message = format!("endpoint returned {status}");
    if status.is_server_error() || status.as_u16() == 408 || status.as_u16() == 429 {
        DeliveryError::Retry(message)
    } else {
        DeliveryError::Permanent(message)
    }
}

pub async fn run_sync_notifications(state: Arc<PdsState>) {
    let owner = format!("{:032x}", rand::random::<u128>());
    let mut timer = tokio::time::interval(Duration::from_secs(10));
    loop {
        timer.tick().await;
        if !super::is_spaces_enabled(&state) {
            continue;
        }
        if let Err(e) = run_batch(&state, &owner).await {
            state
                .log
                .error(&format!("[SPACE] Notification worker failed: {e}"));
        }
    }
}

async fn run_batch(state: &Arc<PdsState>, owner: &str) -> Result<(), String> {
    match state.db.get_config_property_bool("UserIsActive") {
        Ok(false) => return Ok(()),
        Ok(true) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {}
        Err(e) => return Err(e.to_string()),
    }
    let now = chrono::Utc::now().timestamp();
    if !state
        .db
        .acquire_sync_lease(owner, now)
        .map_err(|e| e.to_string())?
    {
        return Ok(());
    }
    for notice in state.db.due_repo_notices(now).map_err(|e| e.to_string())? {
        match deliver_repo_notice(state, &notice).await {
            Ok(()) => state
                .db
                .delete_space_repo_notice(&notice.space, &notice.repo, &notice.repo_rev)
                .map_err(|e| e.to_string())?,
            Err(DeliveryError::Permanent(message)) => {
                state
                    .log
                    .info(&format!("[SPACE] Repo notification rejected: {message}"));
                state
                    .db
                    .delete_space_repo_notice(&notice.space, &notice.repo, &notice.repo_rev)
                    .map_err(|e| e.to_string())?;
            }
            Err(DeliveryError::Retry(message)) => {
                state
                    .log
                    .info(&format!("[SPACE] Repo notification will retry: {message}"));
                let delay = 60i64
                    .saturating_mul(1i64 << notice.attempts.min(6))
                    .min(3600);
                state
                    .db
                    .retry_repo_notice(&notice, chrono::Utc::now().timestamp() + delay)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    for delivery in state
        .db
        .due_sync_deliveries(chrono::Utc::now().timestamp())
        .map_err(|e| e.to_string())?
    {
        let now = chrono::Utc::now().timestamp();
        if state
            .db
            .expire_delayed_sync_update(&delivery, now)
            .map_err(|e| e.to_string())?
        {
            continue;
        }
        if !state
            .db
            .sync_delivery_owed(&delivery, now)
            .map_err(|e| e.to_string())?
        {
            state
                .db
                .finish_sync_delivery(&delivery, false)
                .map_err(|e| e.to_string())?;
            continue;
        }
        match deliver_syncer(&delivery).await {
            Ok(()) => state
                .db
                .finish_sync_delivery(&delivery, false)
                .map_err(|e| e.to_string())?,
            Err(error) => {
                let (retryable, message) = match error {
                    DeliveryError::Retry(m) => (true, m),
                    DeliveryError::Permanent(m) => (false, m),
                };
                state
                    .log
                    .info(&format!("[SPACE] Sync notification failed: {message}"));
                if delivery.kind == "update" || !retryable || now >= delivery.deadline {
                    let retire_registration =
                        !retryable || (delivery.kind != "update" && now >= delivery.deadline);
                    state
                        .db
                        .finish_sync_delivery(&delivery, retire_registration)
                        .map_err(|e| e.to_string())?;
                } else {
                    let delays = [60, 600, 3600, 21600, 43200];
                    let delay = delays[(delivery.attempts as usize).min(delays.len() - 1)];
                    state
                        .db
                        .retry_sync_delivery(&delivery, now + delay)
                        .map_err(|e| e.to_string())?;
                }
            }
        }
    }
    Ok(())
}

async fn deliver_repo_notice(
    state: &Arc<PdsState>,
    notice: &DbSpaceRepoNotice,
) -> Result<(), DeliveryError> {
    let space = SpaceUri::from_string(&notice.space)
        .ok_or_else(|| DeliveryError::Permanent("stored space URI is invalid".into()))?;
    let local = state
        .db
        .get_config_property("UserDid")
        .map_err(|e| DeliveryError::Retry(e.to_string()))?;
    if local != notice.repo {
        return Err(DeliveryError::Permanent(
            "stored writer does not match local account".into(),
        ));
    }
    if space.authority == local {
        return process_update(state, &space, &notice.repo, &notice.repo_rev, &notice.data)
            .await
            .map_err(|response| {
                if response.status().is_server_error() {
                    DeliveryError::Retry(format!("local authority returned {}", response.status()))
                } else {
                    DeliveryError::Permanent(format!(
                        "local authority returned {}",
                        response.status()
                    ))
                }
            });
    }
    let app_view = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    let doc = state
        .lfs
        .resolve_actor_info(&space.authority, None, &app_view)
        .await
        .map_err(|_| DeliveryError::Retry("authority DID resolution failed".into()))?
        .did_doc
        .ok_or_else(|| DeliveryError::Retry("authority DID document missing".into()))?;
    let doc: Value = serde_json::from_str(&doc)
        .map_err(|_| DeliveryError::Retry("authority DID document is invalid".into()))?;
    let service = format!("{}#atproto_pds", space.authority);
    let endpoint = doc["service"]
        .as_array()
        .and_then(|entries| {
            entries.iter().find(|entry| {
                entry["id"]
                    .as_str()
                    .is_some_and(|id| id == service || id == "#atproto_pds")
            })
        })
        .and_then(|entry| entry["serviceEndpoint"].as_str())
        .ok_or_else(|| DeliveryError::Retry("authority PDS endpoint missing".into()))?;
    let private = state
        .db
        .get_config_property("UserPrivateKeyMultibase")
        .map_err(|e| DeliveryError::Retry(e.to_string()))?;
    let method = "com.atproto.space.notifyRepoUpdate";
    let auth = sign_service_auth_token(&private, &notice.repo, &service, Some(method), 60)
        .map_err(|e| DeliveryError::Retry(format!("failed to sign notification: {e}")))?;
    let (client, mut url) = client_for(endpoint).await.map_err(DeliveryError::Retry)?;
    url.set_path(&format!("/xrpc/{method}"));
    url.set_query(None);
    let response = client
        .post(url)
        .bearer_auth(auth)
        .json(&json!({
            "space":notice.space,"repo":notice.repo,"repoRev":notice.repo_rev,
            "data":{"$bytes":STANDARD_NO_PAD.encode(&notice.data)}
        }))
        .send()
        .await
        .map_err(|_| DeliveryError::Retry("authority request failed".into()))?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(status_error(response.status()))
    }
}

async fn deliver_syncer(delivery: &SyncDelivery) -> Result<(), DeliveryError> {
    let (client, url) = client_for(&delivery.endpoint)
        .await
        .map_err(DeliveryError::Retry)?;
    deliver_syncer_with_client(&client, url, delivery).await
}

async fn deliver_syncer_with_client(
    client: &reqwest::Client,
    mut url: reqwest::Url,
    delivery: &SyncDelivery,
) -> Result<(), DeliveryError> {
    let update: Value = serde_json::from_str(&delivery.update)
        .map_err(|_| DeliveryError::Permanent("stored sync update is invalid".into()))?;
    url.set_path("/xrpc/com.atproto.space.notifySpaceUpdate");
    url.set_query(None);
    let response = client
        .post(url)
        .json(&json!({
            "space":delivery.space, "token":delivery.token, "update":update
        }))
        .send()
        .await
        .map_err(|_| DeliveryError::Retry("syncer request failed".into()))?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(status_error(response.status()))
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
            db::{PdsDb, SpaceWrite},
            installer::Installer,
            user_repo::parse_json_to_dag_cbor,
        },
        space::{
            MacProfile, ResponseMac, create_space_sig_headers, encapsulate, format_mac_request,
            p256_did_key, read_verified_repo_star, verify_commit_mac,
        },
    };
    use axum::{
        Json,
        extract::{ConnectInfo, Query, State},
        http::{HeaderMap, StatusCode},
    };
    use p256::ecdsa::SigningKey;

    static LOG: std::sync::LazyLock<Logger> = std::sync::LazyLock::new(Logger::default_logger);
    const DID: &str = "did:example:alice";
    const SPACE: &str = "at:space/did:example:alice/space.priiv.posts/followers";

    async fn pull_snapshot(
        state: &Arc<PdsState>,
        credential: &str,
        credential_key: &SigningKey,
        mirror: &mut rusqlite::Connection,
        previous_cursor: &str,
        next_cursor: &str,
    ) {
        let kem_key = crate::pds::kem_key::ensure_kem_key(&state.db).unwrap();
        let encapsulation = encapsulate(&kem_key).unwrap();
        let mut headers = HeaderMap::new();
        create_space_sig_headers(
            &format!("Atproto-Space-Credential {credential}"),
            DID,
            credential_key,
        )
        .unwrap()
        .apply(&mut headers)
        .unwrap();
        headers.insert(
            "accept-signature",
            format_mac_request(MacProfile::Commit, &encapsulation.key_share)
                .unwrap()
                .parse()
                .unwrap(),
        );
        let query = serde_json::from_value(json!({"space":SPACE,"repo":DID})).unwrap();
        let response = super::super::get_space_repo::get_space_repo(
            State(state.clone()),
            ConnectInfo("127.0.0.1:1234".parse().unwrap()),
            headers,
            Query(query),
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

        let tx = mirror
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute(
            "DELETE FROM SyncerRecord WHERE Space=?1 AND Repo=?2",
            rusqlite::params![SPACE, DID],
        )
        .unwrap();
        for record in records {
            tx.execute(
                "INSERT INTO SyncerRecord (Space,Repo,Path,Value) VALUES (?1,?2,?3,?4)",
                rusqlite::params![
                    SPACE,
                    DID,
                    format!("{}/{}", record.collection, record.rkey),
                    record.bytes
                ],
            )
            .unwrap();
        }
        let changed = tx
            .execute(
                "INSERT INTO SyncerCheckpoint (Space,Cursor) VALUES (?1,?3)
                 ON CONFLICT(Space) DO UPDATE SET Cursor=excluded.Cursor
                 WHERE SyncerCheckpoint.Cursor=?2",
                rusqlite::params![SPACE, previous_cursor, next_cursor],
            )
            .unwrap();
        assert_eq!(changed, 1, "checkpoint must advance from the observed cursor");
        tx.commit().unwrap();
    }

    fn headers_for_credential(
        credential: &str,
        audience: &str,
        credential_key: &SigningKey,
    ) -> HeaderMap {
        let mut headers = HeaderMap::new();
        create_space_sig_headers(
            &format!("Atproto-Space-Credential {credential}"),
            audience,
            credential_key,
        )
        .unwrap()
        .apply(&mut headers)
        .unwrap();
        headers
    }

    async fn apply_oplog_pages(
        state: &Arc<PdsState>,
        credential: &str,
        credential_key: &SigningKey,
        mirror: &mut rusqlite::Connection,
        since: &str,
        previous_space_cursor: &str,
        next_space_cursor: &str,
        expected_commit: &crate::space::SpaceCommit,
    ) -> usize {
        let kem_key = crate::pds::kem_key::ensure_kem_key(&state.db).unwrap();
        let mut cursor: Option<String> = None;
        let mut operations = Vec::new();
        let mut pages = 0;
        loop {
            let encapsulation = encapsulate(&kem_key).unwrap();
            let mut headers = headers_for_credential(credential, DID, credential_key);
            headers.insert(
                "accept-signature",
                format_mac_request(MacProfile::Commit, &encapsulation.key_share)
                    .unwrap()
                    .parse()
                    .unwrap(),
            );
            let mut query = json!({
                "space":SPACE,
                "repo":DID,
                "since":since,
                "limit":1
            });
            if let Some(cursor) = &cursor {
                query["cursor"] = json!(cursor);
            }
            let response = super::super::list_repo_ops::list_repo_ops(
                State(state.clone()),
                ConnectInfo("127.0.0.1:1234".parse().unwrap()),
                headers,
                Query(serde_json::from_value(query).unwrap()),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let (parts, body) = response.into_parts();
            let body: Value = serde_json::from_slice(
                &axum::body::to_bytes(body, usize::MAX).await.unwrap(),
            )
            .unwrap();
            assert_eq!(body["commit"]["rev"], expected_commit.rev);
            verify_commit_mac(
                &ResponseMac {
                    headers: &parts.headers,
                    key_share: &encapsulation.key_share,
                    secret: encapsulation.secret.as_bytes(),
                },
                expected_commit,
            )
            .unwrap();
            operations.extend(body["ops"].as_array().unwrap().iter().cloned());
            pages += 1;
            match body["cursor"].as_str() {
                Some(next) => cursor = Some(next.to_string()),
                None => break,
            }
        }

        let tx = mirror
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        for operation in operations {
            let path = format!(
                "{}/{}",
                operation["collection"].as_str().unwrap(),
                operation["rkey"].as_str().unwrap()
            );
            match operation["cid"].as_str() {
                Some(_) => {
                    let value = crate::pds::user_repo::parse_json_to_dag_cbor(
                        &operation["value"],
                    )
                    .unwrap()
                    .to_bytes()
                    .unwrap();
                    tx.execute(
                        "INSERT INTO SyncerRecord (Space,Repo,Path,Value) VALUES (?1,?2,?3,?4)
                         ON CONFLICT(Space,Repo,Path) DO UPDATE SET Value=excluded.Value",
                        rusqlite::params![SPACE, DID, path, value],
                    )
                    .unwrap();
                }
                None => {
                    tx.execute(
                        "DELETE FROM SyncerRecord WHERE Space=?1 AND Repo=?2 AND Path=?3",
                        rusqlite::params![SPACE, DID, path],
                    )
                    .unwrap();
                }
            }
        }
        assert_eq!(
            tx.execute(
                "INSERT INTO SyncerCheckpoint (Space,Cursor) VALUES (?1,?3)
                 ON CONFLICT(Space) DO UPDATE SET Cursor=excluded.Cursor
                 WHERE SyncerCheckpoint.Cursor=?2",
                rusqlite::params![SPACE, previous_space_cursor, next_space_cursor],
            )
            .unwrap(),
            1,
            "checkpoint advances only after the terminal oplog page"
        );
        tx.commit().unwrap();
        pages
    }

    #[tokio::test]
    async fn local_commit_reaches_authenticated_writer_listing() {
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
        let state = Arc::new(PdsState { log: &LOG, lfs, db });
        let space = SpaceUri::from_string(SPACE).unwrap();
        state
            .db
            .create_space_with_policy_record(
                &space,
                &json!({"$type":"com.atproto.personalspace.policy"}).to_string(),
                None,
            )
            .unwrap();
        let commit = state
            .db
            .apply_space_writes(
                &space,
                DID,
                vec![SpaceWrite::Create {
                    collection: "space.priiv.post".into(),
                    rkey: "one".into(),
                    record: parse_json_to_dag_cbor(
                        &json!({"$type":"space.priiv.post","text":"hello"}),
                    )
                    .unwrap(),
                }],
            )
            .unwrap()
            .commit
            .unwrap();
        assert_eq!(state.db.get_space_repo_notices().unwrap().len(), 1);
        run_batch(&state, "worker-one").await.unwrap();
        assert!(state.db.get_space_repo_notices().unwrap().is_empty());

        let credential_key = SigningKey::from_bytes((&[2u8; 32]).into()).unwrap();
        let credential = sign_sync_credential(
            &private,
            DID,
            SPACE,
            &p256_did_key(credential_key.verifying_key()),
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        create_space_sig_headers(
            &format!("Atproto-Space-Credential {credential}"),
            DID,
            &credential_key,
        )
        .unwrap()
        .apply(&mut headers)
        .unwrap();
        let addr = || ConnectInfo("127.0.0.1:1234".parse().unwrap());
        let query = serde_json::from_value(json!({"space":SPACE})).unwrap();
        let response = super::super::writer_sync::list_writers(
            State(state.clone()),
            addr(),
            headers.clone(),
            Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["repos"][0]["repoRev"], commit.rev);
        assert_eq!(
            body["repos"][0]["data"]["$bytes"],
            STANDARD_NO_PAD.encode(commit.data)
        );
        assert_eq!(
            body["repos"][0]["$type"],
            "com.atproto.space.defs#repoWrite"
        );
        let first_cursor = body["cursor"].as_str().unwrap().to_string();
        let mirror_path = dir.path().join("syncer.db");
        let mut mirror = rusqlite::Connection::open(&mirror_path).unwrap();
        mirror
            .execute_batch(
                "CREATE TABLE SyncerRecord (
                    Space TEXT NOT NULL, Repo TEXT NOT NULL, Path TEXT NOT NULL, Value BLOB NOT NULL,
                    PRIMARY KEY (Space, Repo, Path)
                );
                CREATE TABLE SyncerCheckpoint (Space TEXT PRIMARY KEY, Cursor TEXT NOT NULL);",
            )
            .unwrap();
        pull_snapshot(
            &state,
            &credential,
            &credential_key,
            &mut mirror,
            "",
            &first_cursor,
        )
        .await;
        assert_eq!(
            mirror
                .query_row("SELECT COUNT(*) FROM SyncerRecord", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
        drop(mirror);
        let mut mirror = rusqlite::Connection::open(&mirror_path).unwrap();
        assert_eq!(
            mirror
                .query_row(
                    "SELECT Cursor FROM SyncerCheckpoint WHERE Space=?1",
                    [SPACE],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            first_cursor
        );
        let query = serde_json::from_value(json!({"space":SPACE,"cursor":body["cursor"]})).unwrap();
        let response = super::super::writer_sync::list_writers(
            State(state.clone()),
            addr(),
            headers,
            Query(query),
        )
        .await;
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["repos"], json!([]));
        let mut wrong_audience = HeaderMap::new();
        create_space_sig_headers(
            &format!("Atproto-Space-Credential {credential}"),
            "did:example:other",
            &credential_key,
        )
        .unwrap()
        .apply(&mut wrong_audience)
        .unwrap();
        let query = serde_json::from_value(json!({"space":SPACE})).unwrap();
        let response = super::super::writer_sync::list_writers(
            State(state.clone()),
            addr(),
            wrong_audience,
            Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let second_commit = state
            .db
            .apply_space_writes(
                &space,
                DID,
                vec![SpaceWrite::Create {
                    collection: "space.priiv.post".into(),
                    rkey: "two".into(),
                    record: parse_json_to_dag_cbor(
                        &json!({"$type":"space.priiv.post","text":"second"}),
                    )
                    .unwrap(),
                }],
            )
            .unwrap()
            .commit
            .unwrap();
        let token = sign_service_auth_token(
            &private,
            DID,
            "did:example:other",
            Some("com.atproto.space.notifyRepoUpdate"),
            60,
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        let update = serde_json::from_value(json!({"space":SPACE,"repo":DID,"repoRev":commit.rev,"data":{"$bytes":STANDARD_NO_PAD.encode(commit.data)}})).unwrap();
        let response = super::super::writer_sync::notify_repo_update(
            State(state.clone()),
            addr(),
            headers,
            Json(update),
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let invalid_tokens = [
            sign_service_auth_token(
                &private,
                DID,
                DID,
                Some("com.atproto.space.notifyRepoUpdate"),
                60,
            )
            .unwrap(),
            sign_service_auth_token(
                &private,
                DID,
                &format!("{DID}#atproto_pds"),
                None,
                60,
            )
            .unwrap(),
        ];
        for token in invalid_tokens {
            let mut headers = HeaderMap::new();
            headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
            let update = serde_json::from_value(json!({
                "space":SPACE,
                "repo":DID,
                "repoRev":crate::pds::db::next_space_rev(Some(&commit.rev)),
                "data":{"$bytes":STANDARD_NO_PAD.encode([7u8;32])}
            }))
            .unwrap();
            let response = super::super::writer_sync::notify_repo_update(
                State(state.clone()),
                addr(),
                headers,
                Json(update),
            )
            .await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        let token = sign_service_auth_token(
            &private,
            DID,
            &format!("{DID}#atproto_pds"),
            Some("com.atproto.space.notifyRepoUpdate"),
            60,
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        let body = json!({
            "space":SPACE,
            "repo":DID,
            "repoRev":second_commit.rev,
            "data":{"$bytes":STANDARD_NO_PAD.encode(second_commit.data)}
        });
        let response = super::super::writer_sync::notify_repo_update(
            State(state.clone()),
            addr(),
            headers,
            Json(serde_json::from_value(body).unwrap()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            state.db.list_space_writers(SPACE, "", 100).unwrap()[0]
                .repo_rev
                .as_deref(),
            Some(second_commit.rev.as_str())
        );
        let query = serde_json::from_value(json!({"space":SPACE,"cursor":first_cursor})).unwrap();
        let response = super::super::writer_sync::list_writers(
            State(state.clone()),
            addr(),
            headers_for_credential(&credential, DID, &credential_key),
            Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["repos"][0]["repoRev"], second_commit.rev);
        let second_cursor = body["cursor"].as_str().unwrap().to_string();
        let page_count = apply_oplog_pages(
            &state,
            &credential,
            &credential_key,
            &mut mirror,
            &commit.rev,
            &first_cursor,
            &second_cursor,
            &second_commit,
        )
        .await;
        assert_eq!(page_count, 2, "the harness must read through the empty page");
        assert_eq!(
            mirror
                .query_row("SELECT COUNT(*) FROM SyncerRecord", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            2
        );
        mirror
            .execute(
                "DELETE FROM SyncerRecord WHERE Space=?1 AND Repo=?2",
                rusqlite::params![SPACE, DID],
            )
            .unwrap();
        pull_snapshot(
            &state,
            &credential,
            &credential_key,
            &mut mirror,
            &second_cursor,
            &second_cursor,
        )
        .await;
        assert_eq!(
            mirror
                .query_row("SELECT COUNT(*) FROM SyncerRecord", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            2,
            "a verified STAR snapshot replaces missing local records"
        );

        assert!(state.db.remove_space_writer(SPACE, DID).unwrap());
        let query = serde_json::from_value(json!({"space":SPACE,"cursor":second_cursor})).unwrap();
        let response = super::super::writer_sync::list_writers(
            State(state.clone()),
            addr(),
            headers_for_credential(&credential, DID, &credential_key),
            Query(query),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            body["repos"][0]["$type"],
            "com.atproto.space.defs#repoRemoved"
        );
        let removal_cursor = body["cursor"].as_str().unwrap();
        let tx = mirror
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute(
            "DELETE FROM SyncerRecord WHERE Space=?1 AND Repo=?2",
            rusqlite::params![SPACE, DID],
        )
        .unwrap();
        assert_eq!(
            tx.execute(
                "INSERT INTO SyncerCheckpoint (Space,Cursor) VALUES (?1,?3)
                 ON CONFLICT(Space) DO UPDATE SET Cursor=excluded.Cursor
                 WHERE SyncerCheckpoint.Cursor=?2",
                rusqlite::params![SPACE, second_cursor, removal_cursor],
            )
            .unwrap(),
            1
        );
        tx.commit().unwrap();
        assert_eq!(
            mirror
                .query_row("SELECT COUNT(*) FROM SyncerRecord", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert!(
            state
                .db
                .get_space_repo_export(SPACE, DID)
                .unwrap()
                .is_some(),
            "removing a writer must not delete its source repo"
        );

        state
            .db
            .apply_space_writes(
                &space,
                DID,
                vec![SpaceWrite::Create {
                    collection: "space.priiv.post".into(),
                    rkey: "three".into(),
                    record: parse_json_to_dag_cbor(
                        &json!({"$type":"space.priiv.post","text":"retry"}),
                    )
                    .unwrap(),
                }],
            )
            .unwrap();
        let old_date = (chrono::Utc::now() - chrono::Duration::hours(25)).to_rfc3339();
        let conn = state.db.get_connection().unwrap();
        conn.execute("UPDATE Space SET PolicyJson='{' WHERE Uri=?1", [SPACE])
            .unwrap();
        conn.execute(
            "UPDATE SpaceRepoNotice SET CreatedDate=?2 WHERE Space=?1",
            rusqlite::params![SPACE, old_date],
        )
        .unwrap();
        drop(conn);
        run_batch(&state, "worker-one").await.unwrap();
        assert_eq!(
            state
                .db
                .due_repo_notices(chrono::Utc::now().timestamp() + 61)
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn syncer_receives_exact_token_and_update() {
        async fn receive(Json(body): Json<Value>) -> StatusCode {
            if body
                == json!({
                    "space":SPACE,"token":"secret",
                    "update":{"$type":"com.atproto.space.defs#repoRemoved","repo":DID,"spaceRev":"234567abcdefg"}
                })
            {
                StatusCode::OK
            } else {
                StatusCode::BAD_REQUEST
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/xrpc/com.atproto.space.notifySpaceUpdate",
            axum::routing::post(receive),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let delivery = SyncDelivery {
            id:1, space:SPACE.into(), endpoint:format!("http://{addr}"), token:"secret".into(),
            kind:"update".into(), update:json!({"$type":"com.atproto.space.defs#repoRemoved","repo":DID,"spaceRev":"234567abcdefg"}).to_string(),
            attempts:0, deadline:0,
        };
        assert!(
            deliver_syncer_with_client(
                &reqwest::Client::new(),
                delivery.endpoint.parse().unwrap(),
                &delivery
            )
            .await
            .is_ok()
        );
        server.abort();
    }

    #[test]
    fn permanent_delivery_rejection_retires_the_registration() {
        let dir = tempfile::tempdir().unwrap();
        let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
        Installer::install_db(&lfs, &LOG, false).unwrap();
        let db = PdsDb::connect(&lfs).unwrap();
        let space = SpaceUri::from_string(SPACE).unwrap();
        let policy = json!({"$type":"com.atproto.personalspace.policy"}).to_string();
        db.create_space_with_policy_record(&space, &policy, None)
            .unwrap();
        let expires = chrono::Utc::now().timestamp() + 3600;
        db.renew_sync_registration(SPACE, "https://sync.example", "token", expires)
            .unwrap();
        db.record_space_writer(SPACE, DID, "234567abcdefg", &[1; 32], &policy)
            .unwrap();
        let delivery = db
            .due_sync_deliveries(chrono::Utc::now().timestamp())
            .unwrap()
            .pop()
            .unwrap();

        db.finish_sync_delivery(&delivery, true).unwrap();

        assert!(
            !db.has_sync_registration(SPACE, "https://sync.example", "token")
                .unwrap()
        );
        assert!(db.due_sync_deliveries(i64::MAX).unwrap().is_empty());
    }
}
