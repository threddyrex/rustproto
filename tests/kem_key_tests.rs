use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::to_bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use rustproto::fs::LocalFileSystem;
use rustproto::log::logger;
use rustproto::pds::db::PdsDb;
use rustproto::pds::installer::Installer;
use rustproto::pds::kem_key::{ensure_kem_key, get_kem_key};
use rustproto::pds::server::PdsState;
use rustproto::pds::xrpc::well_known_did;
use rustproto::space::{decapsulate, encapsulate, kem_did_key, parse_kem_did_key};

fn setup() -> (tempfile::TempDir, LocalFileSystem, PdsDb) {
    let dir = tempfile::tempdir().unwrap();
    let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
    Installer::install_db(&lfs, logger(), false).unwrap();
    let db = PdsDb::connect(&lfs).unwrap();
    (dir, lfs, db)
}

fn setup_without_kem_key() -> (tempfile::TempDir, LocalFileSystem, PdsDb) {
    let (dir, lfs, db) = setup();
    db.get_connection()
        .unwrap()
        .execute(
            "DELETE FROM ConfigProperty WHERE Key = ?1",
            ["UserKemPrivateKeyMultibase"],
        )
        .unwrap();
    assert!(get_kem_key(&db).unwrap().is_none());
    (dir, lfs, db)
}

#[test]
fn install_and_backfill_preserve_usable_key() {
    let (_dir, lfs, db) = setup();
    let key = get_kem_key(&db).unwrap().unwrap();
    let public = kem_did_key(&key.public_key());
    Installer::install_db(&lfs, logger(), false).unwrap();
    assert_eq!(ensure_kem_key(&db).unwrap(), public);
    Installer::install_config(&lfs, logger(), "https", "localhost", 443).unwrap();
    assert_eq!(
        db.get_config_property("AtprotoProxyAllowedEndpointPrefixes")
            .unwrap(),
        "/xrpc/app.bsky.,/xrpc/chat.bsky."
    );
    assert_eq!(ensure_kem_key(&db).unwrap(), public);
    parse_kem_did_key(&public).unwrap();
    let key = get_kem_key(&db).unwrap().unwrap();
    let exchange = encapsulate(&public).unwrap();
    assert_eq!(
        decapsulate(&key, &exchange.key_share).unwrap().as_bytes(),
        exchange.secret.as_bytes()
    );
    Installer::install_config(&lfs, logger(), "https", "localhost", 443).unwrap();
    assert_eq!(ensure_kem_key(&db).unwrap(), public);
}

#[test]
fn backfill_is_idempotent_and_rejects_invalid_existing_key() {
    let (_dir, _lfs, db) = setup_without_kem_key();
    let public = ensure_kem_key(&db).unwrap();
    assert_eq!(ensure_kem_key(&db).unwrap(), public);
    db.set_config_property("UserKemPrivateKeyMultibase", "invalid")
        .unwrap();
    assert!(ensure_kem_key(&db).is_err());
    assert_eq!(
        db.get_config_property("UserKemPrivateKeyMultibase")
            .unwrap(),
        "invalid"
    );
}

#[test]
fn cli_backfill_prints_only_public_key() {
    let (dir, _lfs, db) = setup_without_kem_key();
    let run = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rustproto"))
            .args(["/command", "EnsureKemKey", "/dataDir"])
            .arg(dir.path())
            .output()
            .unwrap()
    };
    let first = run();
    assert!(first.status.success());
    let output = String::from_utf8(first.stdout).unwrap();
    let public = output.trim().strip_prefix("atproto_kem: ").unwrap();
    parse_kem_did_key(public).unwrap();
    assert!(
        !output.contains(
            &db.get_config_property("UserKemPrivateKeyMultibase")
                .unwrap()
        )
    );
    assert_eq!(String::from_utf8(run().stdout).unwrap(), output);
    db.set_config_property("UserKemPrivateKeyMultibase", "invalid")
        .unwrap();
    assert!(!run().status.success());
}

#[tokio::test]
async fn did_document_publishes_only_public_key_and_handles_old_installations() {
    let (_dir, lfs, db) = setup_without_kem_key();
    db.set_config_property("UserDid", "did:web:example.com")
        .unwrap();
    db.set_config_property("UserHandle", "example.com").unwrap();
    db.set_config_property("UserPublicKeyMultibase", "zSigningKey")
        .unwrap();
    db.set_config_property("PdsHostname", "example.com")
        .unwrap();
    let state = Arc::new(PdsState {
        log: logger(),
        lfs,
        db,
    });
    let addr: SocketAddr = "127.0.0.1:1234".parse().unwrap();

    let response = well_known_did(State(state.clone()), ConnectInfo(addr), HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let doc: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(doc["verificationMethod"].as_array().unwrap().len(), 1);

    let public = ensure_kem_key(&state.db).unwrap();
    let private = state
        .db
        .get_config_property("UserKemPrivateKeyMultibase")
        .unwrap();
    let response = well_known_did(State(state.clone()), ConnectInfo(addr), HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(!String::from_utf8_lossy(&body).contains(&private));
    let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let methods = doc["verificationMethod"].as_array().unwrap();
    assert_eq!(methods.len(), 2);
    assert_eq!(methods[0]["id"], "did:web:example.com#atproto");
    assert_eq!(methods[1]["id"], "did:web:example.com#atproto_kem");
    assert_eq!(methods[1]["type"], "Multikey");
    assert_eq!(methods[1]["controller"], "did:web:example.com");
    assert_eq!(
        methods[1]["publicKeyMultibase"],
        public.strip_prefix("did:key:").unwrap()
    );
    assert_eq!(
        kem_did_key(&get_kem_key(&state.db).unwrap().unwrap().public_key()),
        public
    );

    state
        .db
        .set_config_property("UserKemPrivateKeyMultibase", "")
        .unwrap();
    let response = well_known_did(State(state), ConnectInfo(addr), HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}
