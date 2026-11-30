//! Integration tests for space repo storage (`SpaceRepo`, `SpaceRecord`,
//! `SpaceRecordOp`, `SpaceRecordBlob`, `SpaceRepoNotice`).

use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::Connection;
use rustproto::fs::LocalFileSystem;
use rustproto::log::Logger;
use rustproto::pds::db::{
    DbSpace, PdsDb, PdsDbError, SpaceWrite, SpaceWriteResult, get_current_datetime_for_db,
};
use rustproto::pds::installer::Installer;
use rustproto::pds::user_repo::parse_json_to_dag_cbor;
use rustproto::repo::{CidV1, DagCborObject};
use rustproto::uri::SpaceUri;
use serde_json::json;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

const OWNER: &str = "did:plc:owner";
const OTHER: &str = "did:plc:other";
const POST: &str = "my.bulletin.post";
const LIKE: &str = "my.bulletin.like";

fn setup() -> (PdsDb, LocalFileSystem) {
    let counter = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "rustproto-space-repo-db-tests-{}-{}",
        std::process::id(),
        counter
    ));
    if dir.exists() {
        fs::remove_dir_all(&dir).ok();
    }
    fs::create_dir_all(&dir).unwrap();
    let lfs = LocalFileSystem::initialize_with_create(&dir).unwrap();
    Installer::install_db(&lfs, &Logger::default_logger(), false).unwrap();
    let db = PdsDb::connect(&lfs).unwrap();
    (db, lfs)
}

fn space() -> SpaceUri {
    SpaceUri::from_string(&format!("at:space/{}/my.bulletin.board/self", OWNER)).unwrap()
}

fn create_space_row(db: &PdsDb, space: &SpaceUri) {
    db.insert_space(&DbSpace {
        uri: space.to_string(),
        owner_did: space.authority.clone(),
        space_type: space.space_type.clone(),
        skey: space.skey.clone(),
        policy_json: "{}".into(),
        app_access_json: "{}".into(),
        created_date: get_current_datetime_for_db(),
    })
    .unwrap();
}

fn record(text: &str) -> DagCborObject {
    parse_json_to_dag_cbor(&json!({ "$type": POST, "text": text })).unwrap()
}

fn blob_cid(seed: &str) -> String {
    CidV1::compute_cid_for_blob_bytes(seed.as_bytes())
        .unwrap()
        .get_base32()
        .to_string()
}

fn record_with_blob(cid: &str) -> DagCborObject {
    parse_json_to_dag_cbor(&json!({
        "$type": POST,
        "embed": {
            "$type": "blob",
            "ref": { "$link": cid },
            "mimeType": "image/png",
            "size": 4
        }
    }))
    .unwrap()
}

fn create(collection: &str, rkey: &str, text: &str) -> SpaceWrite {
    SpaceWrite::Create {
        collection: collection.into(),
        rkey: rkey.into(),
        record: record(text),
    }
}

fn assert_hash_consistent(db: &PdsDb, space: &SpaceUri, repo: &str) {
    let commit = db
        .get_space_repo_commit(&space.to_string(), repo)
        .unwrap()
        .unwrap();
    let recomputed = db
        .recompute_space_repo_hash(&space.to_string(), repo)
        .unwrap();
    assert_eq!(commit.data, recomputed.digest());
}

#[test]
fn writes_maintain_hash_rev_oplog_and_notice() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);
    let s = space.to_string();

    let first = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![create(POST, "a", "one"), create(POST, "b", "two")],
        )
        .unwrap();
    let c1 = first.commit.unwrap();
    assert_eq!(first.results.len(), 2);
    assert!(
        matches!(&first.results[0], SpaceWriteResult::Create { uri, .. }
        if uri.starts_with(&s) && uri.ends_with(&format!("/{}/{}/a", OWNER, POST)))
    );
    assert_hash_consistent(&db, &space, OWNER);

    let second = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![
                SpaceWrite::Put {
                    collection: POST.into(),
                    rkey: "a".into(),
                    record: record("one-updated"),
                },
                SpaceWrite::Delete {
                    collection: POST.into(),
                    rkey: "b".into(),
                },
            ],
        )
        .unwrap();
    let c2 = second.commit.unwrap();
    assert!(c2.rev > c1.rev);
    assert!(matches!(second.results[0], SpaceWriteResult::Update { .. }));
    assert_eq!(second.results[1], SpaceWriteResult::Delete);
    assert_hash_consistent(&db, &space, OWNER);

    let a = db.get_space_record(&s, OWNER, POST, "a").unwrap().unwrap();
    assert_eq!(a.repo_rev, c2.rev);
    assert!(db.get_space_record(&s, OWNER, POST, "b").unwrap().is_none());

    let (commit, ops) = db
        .list_space_repo_ops(&s, OWNER, None, None, 100)
        .unwrap()
        .unwrap();
    assert_eq!(commit.rev, c2.rev);
    assert_eq!(ops.len(), 4);
    // Values are only returned while the op's CID is still current.
    let first_a = ops
        .iter()
        .find(|o| o.rev == c1.rev && o.rkey == "a")
        .unwrap();
    assert!(first_a.value.is_none());
    let second_a = ops
        .iter()
        .find(|o| o.rev == c2.rev && o.rkey == "a")
        .unwrap();
    assert!(second_a.value.is_some());
    assert_eq!(second_a.prev.as_deref(), first_a.cid.as_deref());
    let delete_b = ops
        .iter()
        .find(|o| o.rev == c2.rev && o.rkey == "b")
        .unwrap();
    assert!(delete_b.cid.is_none());

    let notices = db.get_space_repo_notices().unwrap();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].repo_rev, c2.rev);
    db.delete_space_repo_notice(&s, OWNER, &c2.rev).unwrap();
    assert!(db.get_space_repo_notices().unwrap().is_empty());
}

#[test]
fn failed_batch_rolls_back_everything() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);
    let s = space.to_string();

    let c1 = db
        .apply_space_writes(&space, OWNER, vec![create(POST, "a", "one")])
        .unwrap()
        .commit
        .unwrap();

    let err = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![create(POST, "b", "two"), create(POST, "a", "dup")],
        )
        .unwrap_err();
    assert!(matches!(err, PdsDbError::SpaceRecordAlreadyExists(_)));

    let err = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![SpaceWrite::Update {
                collection: POST.into(),
                rkey: "missing".into(),
                record: record("x"),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, PdsDbError::SpaceRecordNotFound(_)));

    assert!(db.get_space_record(&s, OWNER, POST, "b").unwrap().is_none());
    assert_eq!(
        db.get_space_repo_commit(&s, OWNER).unwrap().unwrap().rev,
        c1.rev
    );
    let (_, ops) = db
        .list_space_repo_ops(&s, OWNER, None, None, 100)
        .unwrap()
        .unwrap();
    assert_eq!(ops.len(), 1);
    assert_eq!(db.get_space_repo_notices().unwrap()[0].repo_rev, c1.rev);
    assert_hash_consistent(&db, &space, OWNER);
}

#[test]
fn no_op_batch_creates_no_revision() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);

    let outcome = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![SpaceWrite::DeleteIfExists {
                collection: POST.into(),
                rkey: "missing".into(),
            }],
        )
        .unwrap();
    assert!(outcome.commit.is_none());
    assert_eq!(outcome.results, vec![SpaceWriteResult::Delete]);
    assert!(
        db.get_space_repo_commit(&space.to_string(), OWNER)
            .unwrap()
            .is_none()
    );
    assert!(db.get_space_repo_notices().unwrap().is_empty());
}

#[test]
fn local_space_must_exist_but_remote_authority_is_allowed() {
    let (db, _) = setup();
    let space = space();

    let err = db
        .apply_space_writes(&space, OWNER, vec![create(POST, "a", "one")])
        .unwrap_err();
    assert!(matches!(err, PdsDbError::SpaceNotFound(_)));

    // A member's repo in a space hosted elsewhere has no local Space row.
    db.apply_space_writes(&space, OTHER, vec![create(POST, "a", "one")])
        .unwrap()
        .commit
        .unwrap();
}

#[test]
fn invalid_writes_are_rejected() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);

    assert!(matches!(
        db.apply_space_writes(&space, OWNER, vec![create("not-an-nsid", "a", "x")]),
        Err(PdsDbError::InvalidInput(_))
    ));
    assert!(matches!(
        db.apply_space_writes(&space, OWNER, vec![create(POST, "bad/rkey", "x")]),
        Err(PdsDbError::InvalidInput(_))
    ));
    assert!(matches!(
        db.apply_space_writes(&space, "not-a-did", vec![create(POST, "a", "x")]),
        Err(PdsDbError::InvalidInput(_))
    ));
    let not_a_map = SpaceWrite::Create {
        collection: POST.into(),
        rkey: "a".into(),
        record: DagCborObject::new_text("x".into()),
    };
    assert!(matches!(
        db.apply_space_writes(&space, OWNER, vec![not_a_map]),
        Err(PdsDbError::InvalidInput(_))
    ));
}

#[test]
fn concurrent_writers_do_not_lose_updates() {
    let (_, lfs) = setup();
    let space = space();
    {
        let db = PdsDb::connect(&lfs).unwrap();
        create_space_row(&db, &space);
    }

    std::thread::scope(|scope| {
        for t in 0..4 {
            let lfs = &lfs;
            let space = &space;
            scope.spawn(move || {
                let db = PdsDb::connect(lfs).unwrap();
                for i in 0..10 {
                    db.apply_space_writes(
                        space,
                        OWNER,
                        vec![create(POST, &format!("t{}-{}", t, i), "x")],
                    )
                    .unwrap();
                }
            });
        }
    });

    let db = PdsDb::connect(&lfs).unwrap();
    let s = space.to_string();
    assert_eq!(
        db.list_space_records(&s, OWNER, None, None, 100)
            .unwrap()
            .len(),
        40
    );
    let (_, ops) = db
        .list_space_repo_ops(&s, OWNER, None, None, 100)
        .unwrap()
        .unwrap();
    let mut revs: Vec<_> = ops.iter().map(|o| o.rev.clone()).collect();
    revs.dedup();
    assert_eq!(revs.len(), 40);
    assert_hash_consistent(&db, &space, OWNER);
}

#[test]
fn state_persists_across_connections() {
    let (db, lfs) = setup();
    let space = space();
    create_space_row(&db, &space);
    let c1 = db
        .apply_space_writes(&space, OWNER, vec![create(POST, "a", "one")])
        .unwrap()
        .commit
        .unwrap();
    drop(db);

    let db = PdsDb::connect(&lfs).unwrap();
    let c2 = db
        .apply_space_writes(&space, OWNER, vec![create(POST, "b", "two")])
        .unwrap()
        .commit
        .unwrap();
    assert!(c2.rev > c1.rev);
    assert_hash_consistent(&db, &space, OWNER);
}

#[test]
fn clear_keeps_collections_and_advances_rev() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);
    let s = space.to_string();
    let cid = blob_cid("cleared");
    let c1 = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![
                create(POST, "a", "one"),
                create(LIKE, "b", "two"),
                SpaceWrite::Create {
                    collection: POST.into(),
                    rkey: "c".into(),
                    record: record_with_blob(&cid),
                },
            ],
        )
        .unwrap()
        .commit
        .unwrap();

    let c2 = db
        .clear_space_records(&space, OWNER, &[LIKE])
        .unwrap()
        .unwrap();
    assert!(c2.rev > c1.rev);
    let remaining = db.list_space_records(&s, OWNER, None, None, 100).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].collection, LIKE);
    assert!(!db.is_blob_in_space(&s, OWNER, &cid).unwrap());
    let (_, ops) = db
        .list_space_repo_ops(&s, OWNER, None, None, 100)
        .unwrap()
        .unwrap();
    assert!(ops.is_empty());
    assert_hash_consistent(&db, &space, OWNER);

    // Nothing left to clear.
    assert!(
        db.clear_space_records(&space, OWNER, &[LIKE])
            .unwrap()
            .is_none()
    );
    assert!(
        db.clear_space_records(&space, OTHER, &[])
            .unwrap()
            .is_none()
    );
}

#[test]
fn oplog_paging_and_since() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);
    let s = space.to_string();

    let c1 = db
        .apply_space_writes(
            &space,
            OWNER,
            vec![create(POST, "a", "1"), create(POST, "b", "2")],
        )
        .unwrap()
        .commit
        .unwrap();
    db.apply_space_writes(&space, OWNER, vec![create(POST, "c", "3")])
        .unwrap();

    let (_, page1) = db
        .list_space_repo_ops(&s, OWNER, None, None, 2)
        .unwrap()
        .unwrap();
    assert_eq!(page1.len(), 2);
    let last = page1.last().unwrap();
    let (_, page2) = db
        .list_space_repo_ops(&s, OWNER, None, Some((&last.rev, last.idx)), 2)
        .unwrap()
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].rkey, "c");

    let (_, since) = db
        .list_space_repo_ops(&s, OWNER, Some(&c1.rev), None, 100)
        .unwrap()
        .unwrap();
    assert_eq!(since.len(), 1);
    assert_eq!(since[0].rkey, "c");

    assert!(
        db.list_space_repo_ops(&s, OTHER, None, None, 100)
            .unwrap()
            .is_none()
    );
}

#[test]
fn list_records_order_and_cursor() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);
    let s = space.to_string();

    db.apply_space_writes(
        &space,
        OWNER,
        vec![
            create(POST, "a", "1"),
            create(POST, "b", "2"),
            create(POST, "c", "3"),
            create(LIKE, "z", "4"),
        ],
    )
    .unwrap();

    let posts = db
        .list_space_records(&s, OWNER, Some(POST), None, 2)
        .unwrap();
    assert_eq!(
        posts.iter().map(|r| r.rkey.as_str()).collect::<Vec<_>>(),
        ["c", "b"]
    );
    let before = format!("{}/{}", POST, "b");
    let rest = db
        .list_space_records(&s, OWNER, Some(POST), Some(&before), 2)
        .unwrap();
    assert_eq!(
        rest.iter().map(|r| r.rkey.as_str()).collect::<Vec<_>>(),
        ["a"]
    );

    assert_eq!(
        db.list_space_records(&s, OWNER, None, None, 100)
            .unwrap()
            .len(),
        4
    );
    assert!(
        db.list_space_records(&s, OTHER, None, None, 100)
            .unwrap()
            .is_empty()
    );

    let (commit, exported) = db.get_space_repo_export(&s, OWNER).unwrap().unwrap();
    assert_eq!(exported.len(), 4);
    assert_eq!(
        commit.rev,
        db.get_space_repo_commit(&s, OWNER).unwrap().unwrap().rev
    );
}

#[test]
fn blobs_are_scoped_and_private() {
    let (db, _) = setup();
    let space = space();
    create_space_row(&db, &space);
    let s = space.to_string();
    let private_cid = blob_cid("private");
    let shared_cid = blob_cid("shared");

    db.apply_space_writes(
        &space,
        OWNER,
        vec![
            SpaceWrite::Create {
                collection: POST.into(),
                rkey: "a".into(),
                record: record_with_blob(&private_cid),
            },
            SpaceWrite::Create {
                collection: POST.into(),
                rkey: "b".into(),
                record: record_with_blob(&shared_cid),
            },
        ],
    )
    .unwrap();

    // The shared blob is also referenced by a public repo record.
    let public = record_with_blob(&shared_cid);
    let public_bytes = public.to_bytes().unwrap();
    let public_cid = CidV1::compute_cid_for_dag_cbor(&public).unwrap();
    db.insert_repo_record(POST, "pub", public_cid.get_base32(), &public_bytes)
        .unwrap();

    assert!(db.is_blob_in_space(&s, OWNER, &private_cid).unwrap());
    assert!(!db.is_blob_in_space(&s, OTHER, &private_cid).unwrap());
    let mut blobs = db.list_space_blobs(&s, OWNER, None, 100).unwrap();
    blobs.sort();
    let mut expected = vec![private_cid.clone(), shared_cid.clone()];
    expected.sort();
    assert_eq!(blobs, expected);

    assert!(db.is_private_space_blob(&private_cid).unwrap());
    assert!(!db.is_private_space_blob(&shared_cid).unwrap());
    assert!(!db.is_private_space_blob(&blob_cid("unrelated")).unwrap());
    let private = db
        .filter_private_space_blobs(&[private_cid.clone(), shared_cid.clone()])
        .unwrap();
    assert!(private.contains(&private_cid) && !private.contains(&shared_cid));

    // Deleting the record removes its blob link.
    db.apply_space_writes(
        &space,
        OWNER,
        vec![SpaceWrite::Delete {
            collection: POST.into(),
            rkey: "a".into(),
        }],
    )
    .unwrap();
    assert!(!db.is_blob_in_space(&s, OWNER, &private_cid).unwrap());
    assert!(!db.is_private_space_blob(&private_cid).unwrap());
}

#[test]
fn legacy_space_data_is_reset() {
    let (db, lfs) = setup();
    let space = space();
    create_space_row(&db, &space);
    drop(db);

    let conn = Connection::open(lfs.get_path_pds_db()).unwrap();
    conn.execute_batch("CREATE TABLE SpaceRepoRecord (SpaceUri TEXT)")
        .unwrap();
    let log = Logger::default_logger();
    PdsDb::reset_legacy_space_data(&conn, &log).unwrap();

    let legacy: bool = conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = 'SpaceRepoRecord')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!legacy);
    let spaces: i64 = conn
        .query_row("SELECT COUNT(*) FROM Space", [], |row| row.get(0))
        .unwrap();
    assert_eq!(spaces, 0);

    // A second run is a no-op.
    PdsDb::reset_legacy_space_data(&conn, &log).unwrap();
}
