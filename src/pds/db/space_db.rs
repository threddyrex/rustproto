//! Space repo storage.
//!
//! Each `(space, author repo)` pair has its own record set, LtHash repo state,
//! revision, operation log, blob links, and pending `notifyRepoUpdate` notice.
//! Every mutation updates all of them in one IMMEDIATE SQLite transaction, and
//! writers are serialized in-process as well, so no hash or revision is lost.
//!
//! Space records never touch the public repo tables (`RepoRecord`,
//! `RepoCommit`, `FirehoseEvent`), so they stay out of the public MST, CAR
//! exports, and firehose.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::space_entities::*;
use super::pds_db::{PdsDb, PdsDbError};
use crate::log::Logger;
use crate::pds::user_repo::UserRepo;
use crate::repo::{CidV1, DagCborObject, DagCborValue};
use crate::space::{
    COMMIT_VERSION, LtHash, MAX_RECORD_SIZE, SerializedRecord, SpaceCommit, format_record_element,
    serialize_record,
};
use crate::uri::{SpaceRecordUri, SpaceUri, is_valid_did};

/// The most writes accepted in one batch.
pub const MAX_SPACE_WRITES: usize = 200;

/// Serializes space repo writers within this process. SQLite's IMMEDIATE lock
/// covers other processes.
static SPACE_REPO_WRITE_LOCK: Mutex<()> = Mutex::new(());

const BUSY_TIMEOUT: Duration = Duration::from_secs(10);
const TID_ALPHABET: &[u8] = b"234567abcdefghijklmnopqrstuvwxyz";

/// One requested change to a space repo.
#[derive(Debug, Clone)]
pub enum SpaceWrite {
    /// Create a record; fails with `SpaceRecordAlreadyExists` if present.
    Create {
        collection: String,
        rkey: String,
        record: DagCborObject,
    },
    /// Replace a record; fails with `SpaceRecordNotFound` if absent.
    Update {
        collection: String,
        rkey: String,
        record: DagCborObject,
    },
    /// Create or replace a record (`putRecord`).
    Put {
        collection: String,
        rkey: String,
        record: DagCborObject,
    },
    /// Delete a record; fails with `SpaceRecordNotFound` if absent.
    Delete { collection: String, rkey: String },
    /// Delete a record if present (`deleteRecord` is idempotent).
    DeleteIfExists { collection: String, rkey: String },
}

/// The outcome of one [`SpaceWrite`], in request order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpaceWriteResult {
    Create { uri: String, cid: String },
    Update { uri: String, cid: String },
    Delete,
}

/// The result of [`PdsDb::apply_space_writes`]. `commit` is `None` when the
/// batch changed nothing, in which case no revision was created.
#[derive(Debug, Clone)]
pub struct SpaceWriteOutcome {
    pub commit: Option<SpaceCommit>,
    pub results: Vec<SpaceWriteResult>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteKind {
    Create,
    Update,
    Put,
    Delete,
    DeleteIfExists,
}

struct PreparedWrite {
    kind: WriteKind,
    collection: String,
    rkey: String,
    /// Bytes, CID, and referenced blob CIDs for writes that store a record.
    record: Option<(Vec<u8>, String, Vec<String>)>,
}

fn invalid(message: impl Into<String>) -> PdsDbError {
    PdsDbError::InvalidInput(message.into())
}

fn validate_path(collection: &str, rkey: &str) -> Result<(), PdsDbError> {
    if !SpaceUri::is_valid_nsid(collection) {
        return Err(invalid(format!("Invalid collection: {}", collection)));
    }
    if !SpaceUri::is_valid_skey(rkey) {
        return Err(invalid(format!("Invalid record key: {}", rkey)));
    }
    Ok(())
}

fn prepare_write(write: SpaceWrite) -> Result<PreparedWrite, PdsDbError> {
    let (kind, collection, rkey, record) = match write {
        SpaceWrite::Create {
            collection,
            rkey,
            record,
        } => (WriteKind::Create, collection, rkey, Some(record)),
        SpaceWrite::Update {
            collection,
            rkey,
            record,
        } => (WriteKind::Update, collection, rkey, Some(record)),
        SpaceWrite::Put {
            collection,
            rkey,
            record,
        } => (WriteKind::Put, collection, rkey, Some(record)),
        SpaceWrite::Delete { collection, rkey } => (WriteKind::Delete, collection, rkey, None),
        SpaceWrite::DeleteIfExists { collection, rkey } => {
            (WriteKind::DeleteIfExists, collection, rkey, None)
        }
    };
    validate_path(&collection, &rkey)?;
    let record = match record {
        Some(record) => {
            let (serialized, cid) =
                serialize_record(&collection, &rkey, &record).map_err(invalid)?;
            if serialized.bytes.len() as u64 > MAX_RECORD_SIZE {
                return Err(invalid(format!(
                    "Record too large: {}/{}",
                    collection, rkey
                )));
            }
            let mut blobs = Vec::new();
            collect_blob_cids(&record, &mut blobs);
            blobs.sort();
            blobs.dedup();
            Some((serialized.bytes, cid.base32, blobs))
        }
        None => None,
    };
    Ok(PreparedWrite {
        kind,
        collection,
        rkey,
        record,
    })
}

/// Collect the CIDs of every blob reference (`{"$type": "blob", "ref": <cid>}`)
/// in a record.
pub fn collect_blob_cids(object: &DagCborObject, out: &mut Vec<String>) {
    match &object.value {
        DagCborValue::Map(map) => {
            let is_blob = map
                .get("$type")
                .and_then(|t| t.value.as_string())
                .is_some_and(|t| t == "blob");
            if is_blob {
                if let Some(DagCborValue::Cid(cid)) = map.get("ref").map(|r| &r.value) {
                    out.push(cid.base32.clone());
                }
            }
            for value in map.values() {
                collect_blob_cids(value, out);
            }
        }
        DagCborValue::Array(items) => {
            for item in items {
                collect_blob_cids(item, out);
            }
        }
        _ => {}
    }
}

fn decode_tid(tid: &str) -> Option<u64> {
    if tid.len() != 13 {
        return None;
    }

    tid.bytes().try_fold(0u64, |acc, c| {
        let digit = TID_ALPHABET.iter().position(|&a| a == c)? as u64;
        acc.checked_mul(32)?.checked_add(digit)
    })
}

pub fn space_rev_timestamp_micros(tid: &str) -> Option<u64> {
    let value = decode_tid(tid)?;
    (value <= (u64::MAX >> 1)).then_some(value >> 10)
}

fn encode_tid(mut value: u64) -> String {
    let mut out = [0u8; 13];
    for slot in out.iter_mut().rev() {
        *slot = TID_ALPHABET[(value & 31) as usize];
        value >>= 5;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A fresh TID strictly greater than `prev`, so revisions always advance even
/// if the clock steps backwards.
pub fn next_space_rev(prev: Option<&str>) -> String {
    let candidate = UserRepo::generate_tid();
    match prev.and_then(decode_tid) {
        Some(prev) if decode_tid(&candidate).is_none_or(|c| c <= prev) => {
            encode_tid((prev + 1) & (u64::MAX >> 1))
        }
        _ => candidate,
    }
}

fn record_uri(space: &SpaceUri, repo: &str, collection: &str, rkey: &str) -> String {
    SpaceRecordUri::from_space_uri(space, repo, collection, rkey).to_string()
}

fn build_commit(
    space: &str,
    repo: &str,
    rev: &str,
    hash: &LtHash,
) -> Result<SpaceCommit, PdsDbError> {
    let commit = SpaceCommit {
        ver: COMMIT_VERSION,
        repo: repo.to_string(),
        space: space.to_string(),
        rev: rev.to_string(),
        data: hash.digest(),
    };
    commit.validate(repo, space).map_err(invalid)?;
    Ok(commit)
}

fn load_repo_state(
    tx: &Connection,
    space: &str,
    repo: &str,
) -> Result<Option<(String, LtHash)>, PdsDbError> {
    let row: Option<(String, Vec<u8>)> = tx
        .query_row(
            "SELECT Rev, SetHash FROM SpaceRepo WHERE Space = ?1 AND Repo = ?2",
            params![space, repo],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match row {
        Some((rev, state)) => {
            let hash = LtHash::from_state(&state)
                .map_err(|e| invalid(format!("Corrupt space repo state: {}", e)))?;
            Ok(Some((rev, hash)))
        }
        None => Ok(None),
    }
}

/// Persist the new repo state and the outgoing notice for it. The notice
/// coalesces: only the newest revision per `(space, repo)` is kept.
fn save_repo_state(
    tx: &Transaction,
    commit: &SpaceCommit,
    hash: &LtHash,
    now: &str,
) -> Result<(), PdsDbError> {
    tx.execute(
        "INSERT INTO SpaceRepo (Space, Repo, Rev, SetHash) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (Space, Repo) DO UPDATE SET Rev = excluded.Rev, SetHash = excluded.SetHash",
        params![commit.space, commit.repo, commit.rev, hash.state().to_vec()],
    )?;
    tx.execute(
        "INSERT INTO SpaceRepoNotice (Space, Repo, RepoRev, Data, Attempts, CreatedDate)
         VALUES (?1, ?2, ?3, ?4, 0, ?5)
         ON CONFLICT (Space, Repo) DO UPDATE SET RepoRev = excluded.RepoRev,
             Data = excluded.Data, Attempts = 0, CreatedDate = excluded.CreatedDate
         WHERE excluded.RepoRev > SpaceRepoNotice.RepoRev",
        params![
            commit.space,
            commit.repo,
            commit.rev,
            commit.data.to_vec(),
            now
        ],
    )?;
    Ok(())
}

fn delete_record_blob_links(
    tx: &Transaction,
    space: &str,
    repo: &str,
    collection: &str,
    rkey: &str,
) -> Result<(), PdsDbError> {
    tx.execute(
        "DELETE FROM SpaceRecordBlob WHERE Space = ?1 AND Repo = ?2 AND Collection = ?3 AND Rkey = ?4",
        params![space, repo, collection, rkey],
    )?;
    Ok(())
}

/// Space tables are created at install time; databases installed before
/// Step 6 do not have them yet.
fn has_space_blob_table(conn: &Connection) -> Result<bool, PdsDbError> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'SpaceRecordBlob')",
        [],
        |row| row.get(0),
    )?;
    Ok(exists)
}

/// True when the blob is linked from a space record and from no public repo
/// record.
fn is_private_space_blob_conn(conn: &Connection, cid: &str) -> Result<bool, PdsDbError> {
    let in_space: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM SpaceRecordBlob WHERE BlobCid = ?1)",
        [cid],
        |row| row.get(0),
    )?;
    if !in_space {
        return Ok(false);
    }
    // A public record links the blob by its binary CID.
    let Ok(parsed) = CidV1::from_base32(cid) else {
        return Ok(true);
    };
    let in_public: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM RepoRecord WHERE instr(DagCborObject, ?1) > 0)",
        [parsed.all_bytes],
        |row| row.get(0),
    )?;
    Ok(!in_public)
}

impl PdsDb {

    /// Replace a space policy and its authority-repo publication atomically.
    pub fn update_space_policy(
        &self,
        space: &SpaceUri,
        policy_json: &str,
        policy_record: Option<DagCborObject>,
    ) -> Result<(), PdsDbError> {
        let uri = space.to_string();
        let policy: serde_json::Value = serde_json::from_str(policy_json)
            .map_err(|e| invalid(format!("Invalid policy: {e}")))?;
        let new_type = policy["$type"]
            .as_str()
            .ok_or_else(|| invalid("Policy is missing $type"))?;
        let policy_write = policy_record
            .map(|record| {
                prepare_write(SpaceWrite::Put {
                    collection: "com.atproto.space.policy".into(),
                    rkey: "self".into(),
                    record,
                })
            })
            .transpose()?;

        let _guard = SPACE_REPO_WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.get_space_write_connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old_json: String = tx
            .query_row(
                "SELECT PolicyJson FROM Space WHERE Uri = ?1",
                [&uri],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| PdsDbError::SpaceNotFound(uri.clone()))?;
        let old_policy: serde_json::Value = serde_json::from_str(&old_json)
            .map_err(|e| invalid(format!("Invalid stored policy: {e}")))?;
        let old_type = old_policy["$type"].as_str().unwrap_or_default();
        let old_publish = old_policy["publishPolicy"].as_bool() == Some(true);
        let old_publish_members = old_policy["publishMembers"].as_bool() == Some(true);
        let new_publish = policy["publishPolicy"].as_bool() == Some(true);
        let new_publish_members = policy["publishMembers"].as_bool() == Some(true);
        let policy_type_changed = old_type != new_type;

        let mut writes = Vec::new();
        if new_publish {
            writes.push(policy_write.ok_or_else(|| {
                invalid("Published policy record was not prepared")
            })?);
        } else if old_publish {
            writes.push(prepare_write(SpaceWrite::DeleteIfExists {
                collection: "com.atproto.space.policy".into(),
                rkey: "self".into(),
            })?);
        }

        if policy_type_changed
            || old_publish_members != new_publish_members
        {
            let members: Vec<(String, bool, bool)> = {
                let mut statement =
                    tx.prepare("SELECT Did, CanRead, CanWrite FROM SpaceMember WHERE Space = ?1 ORDER BY Did")?;
                let rows = statement.query_map([&uri], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?;
                rows.collect::<Result<_, _>>()?
            };
            if old_publish_members || policy_type_changed {
                for (did, _, _) in &members {
                    writes.push(prepare_write(SpaceWrite::DeleteIfExists {
                        collection: "com.atproto.memberspace.member".into(),
                        rkey: did.clone(),
                    })?);
                }
            }
            if new_publish_members && !policy_type_changed {
                for (did, read, write) in &members {
                    let record = crate::pds::user_repo::parse_json_to_dag_cbor(
                        &serde_json::json!({
                            "$type": "com.atproto.memberspace.member",
                            "read": read,
                            "write": write
                        }),
                    )
                    .map_err(|e| invalid(format!("Invalid member record: {e}")))?;
                    writes.push(prepare_write(SpaceWrite::Put {
                        collection: "com.atproto.memberspace.member".into(),
                        rkey: did.clone(),
                        record,
                    })?);
                }
            }
            if policy_type_changed {
                for (did, _, can_write) in &members {
                    if *can_write {
                        super::space_sync_db::remove_writer_tx(&tx, &uri, did)?;
                    }
                }
                tx.execute("DELETE FROM SpaceMember WHERE Space = ?1", [&uri])?;
            }
        }

        tx.execute(
            "UPDATE Space SET PolicyJson = ?2 WHERE Uri = ?1",
            params![uri, policy_json],
        )?;
        if !writes.is_empty() {
            Self::apply_prepared_space_writes(&tx, space, &space.authority, writes)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Atomically change the member list and, when enabled, its published records.
    pub fn change_space_members(
        &self,
        space: &SpaceUri,
        members: &[(String, Option<(bool, bool)>)],
    ) -> Result<(), PdsDbError> {
        let _guard = SPACE_REPO_WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.get_space_write_connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let uri = space.to_string();
        let policy: String = tx.query_row("SELECT PolicyJson FROM Space WHERE Uri = ?1", [&uri], |r| r.get(0))
            .optional()?.ok_or_else(|| PdsDbError::SpaceNotFound(uri.clone()))?;
        let policy: serde_json::Value = serde_json::from_str(&policy).map_err(|e| invalid(format!("Invalid stored policy: {e}")))?;
        if policy["$type"].as_str() != Some("com.atproto.memberspace.policy") {
            return Err(PdsDbError::SpacePolicyMismatch);
        }
        let publish = policy["publishMembers"].as_bool().unwrap_or(false);
        let mut writes = Vec::new();
        for (did, access) in members {
            match access {
                Some((read, write)) => {
                    tx.execute("INSERT INTO SpaceMember (Space, Did, CanRead, CanWrite) VALUES (?1, ?2, ?3, ?4)
                        ON CONFLICT(Space, Did) DO UPDATE SET CanRead=excluded.CanRead, CanWrite=excluded.CanWrite",
                        params![uri, did, read, write])?;
                    if !write {
                        super::space_sync_db::remove_writer_tx(&tx, &uri, did)?;
                    }
                    if publish {
                        let record = crate::pds::user_repo::parse_json_to_dag_cbor(&serde_json::json!({
                            "$type": "com.atproto.memberspace.member", "read": read, "write": write
                        })).map_err(|e| invalid(format!("Invalid member record: {e}")))?;
                        writes.push(prepare_write(SpaceWrite::Put { collection: "com.atproto.memberspace.member".into(), rkey: did.replace("%3A", ":"), record })?);
                    }
                }
                None => {
                    let removed = tx.execute("DELETE FROM SpaceMember WHERE Space = ?1 AND Did = ?2", params![uri, did])?;
                    if removed > 0 {
                        super::space_sync_db::remove_writer_tx(&tx, &uri, did)?;
                    }
                    if removed > 0 && publish {
                        writes.push(prepare_write(SpaceWrite::DeleteIfExists { collection: "com.atproto.memberspace.member".into(), rkey: did.replace("%3A", ":") })?);
                    }
                }
            }
        }
        if !writes.is_empty() {
            Self::apply_prepared_space_writes(&tx, space, &space.authority, writes)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// List a space's members, rejecting spaces that do not use the member policy.
    pub fn list_space_members(
        &self,
        space: &str,
    ) -> Result<Vec<(String, bool, bool)>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let policy: Option<String> = conn
            .query_row(
                "SELECT PolicyJson FROM Space WHERE Uri = ?1",
                [space],
                |row| row.get(0),
            )
            .optional()?;
        let Some(policy) = policy else {
            return Err(PdsDbError::SpaceNotFound(space.to_string()));
        };
        let policy: serde_json::Value = serde_json::from_str(&policy)
            .map_err(|e| invalid(format!("Invalid stored policy: {e}")))?;
        if policy["$type"].as_str() != Some("com.atproto.memberspace.policy") {
            return Err(PdsDbError::SpacePolicyMismatch);
        }
        let mut statement = conn.prepare(
            "SELECT Did, CanRead, CanWrite FROM SpaceMember WHERE Space = ?1 ORDER BY Did",
        )?;
        let rows = statement.query_map([space], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        rows.collect::<Result<_, _>>().map_err(Into::into)
    }

    pub fn space_member_can_read(&self, space: &str, did: &str) -> Result<bool, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        Ok(conn.query_row("SELECT CanRead FROM SpaceMember WHERE Space = ?1 AND Did = ?2",
            params![space, did], |r| r.get::<_, bool>(0)).optional()?.unwrap_or(false))
    }

    pub fn space_member_access(
        &self,
        space: &str,
        did: &str,
    ) -> Result<Option<(bool, bool)>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        conn.query_row(
            "SELECT CanRead, CanWrite FROM SpaceMember WHERE Space = ?1 AND Did = ?2",
            params![space, did],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(Into::into)
    }

    // =========================================================================
    // SPACE
    // =========================================================================

    /// Create the Space table.
    ///
    /// Stores `simplespace`-managed permissioned spaces. A space is keyed by its
    /// canonical URI and records the owner DID plus the `policy`/`appAccess`
    /// configuration it was created with, serialized as JSON.
    pub fn create_table_space(conn: &Connection, log: &Logger) -> Result<(), PdsDbError> {
        log.info("table: Space");
        conn.execute(
            "CREATE TABLE IF NOT EXISTS Space (
                Uri TEXT NOT NULL PRIMARY KEY,
                OwnerDid TEXT NOT NULL,
                SpaceType TEXT NOT NULL,
                Skey TEXT NOT NULL,
                PolicyJson TEXT NOT NULL,
                AppAccessJson TEXT NOT NULL,
                CreatedDate TEXT NOT NULL
            )",
            [],
        )?;
        Ok(())
    }

    /// Create membership and credential security tables.
    pub fn create_tables_space_access(conn: &Connection, log: &Logger) -> Result<(), PdsDbError> {
        log.info("table: SpaceMember, SpaceDelegationReplay, SpaceCredentialRevocation");
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS SpaceMember (
                Space TEXT NOT NULL, Did TEXT NOT NULL, CanRead INTEGER NOT NULL, CanWrite INTEGER NOT NULL,
                PRIMARY KEY (Space, Did)
            );
            CREATE TABLE IF NOT EXISTS SpaceDelegationReplay (
                Issuer TEXT NOT NULL, Jti TEXT NOT NULL, Expires INTEGER NOT NULL,
                PRIMARY KEY (Issuer, Jti)
            );
            CREATE TABLE IF NOT EXISTS SpaceCredentialRevocation (
                Space TEXT NOT NULL, Jti TEXT NOT NULL, Expires INTEGER NOT NULL,
                PRIMARY KEY (Space, Jti)
            );",
        )?;
        Ok(())
    }

    /// Insert a new space record.
    pub fn insert_space(&self, space: &DbSpace) -> Result<(), PdsDbError> {
        if space.uri.is_empty() || space.owner_did.is_empty() {
            return Err(PdsDbError::InvalidInput(
                "Space uri and owner DID cannot be empty.".to_string(),
            ));
        }

        let conn = self.get_connection()?;
        conn.execute(
            "INSERT INTO Space (Uri, OwnerDid, SpaceType, Skey, PolicyJson, AppAccessJson, CreatedDate)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                space.uri,
                space.owner_did,
                space.space_type,
                space.skey,
                space.policy_json,
                space.app_access_json,
                space.created_date,
            ],
        )?;
        Ok(())
    }

    /// Create a space and its optional published policy in one transaction.
    pub fn create_space_with_policy_record(
        &self,
        space: &SpaceUri,
        policy_json: &str,
        policy_record: Option<DagCborObject>,
    ) -> Result<(), PdsDbError> {
        let prepared = policy_record
            .map(|record| prepare_write(SpaceWrite::Create {
                collection: "com.atproto.space.policy".into(),
                rkey: "self".into(),
                record,
            }))
            .transpose()?;
        let uri = space.to_string();
        let _guard = SPACE_REPO_WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.get_space_write_connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let inserted = tx.execute(
            "INSERT INTO Space (Uri, OwnerDid, SpaceType, Skey, PolicyJson, AppAccessJson, CreatedDate)
             VALUES (?1, ?2, ?3, ?4, ?5, '{}', ?6) ON CONFLICT(Uri) DO NOTHING",
            params![uri, space.authority, space.space_type, space.skey, policy_json, PdsDb::get_current_datetime_for_db()],
        )?;
        if inserted == 0 {
            return Err(PdsDbError::SpaceAlreadyExists(uri));
        }
        tx.execute("DELETE FROM SpaceSyncDeleted WHERE Space=?1", [&uri])?;
        tx.execute("DELETE FROM SpaceSyncDelivery WHERE Space=?1 AND Kind='deleted'", [&uri])?;
        if let Some(write) = prepared {
            Self::apply_prepared_space_writes(&tx, space, &space.authority, vec![write])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Get a space record by its canonical URI.
    pub fn get_space(&self, uri: &str) -> Result<DbSpace, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let result = conn.query_row(
            "SELECT Uri, OwnerDid, SpaceType, Skey, PolicyJson, AppAccessJson, CreatedDate
             FROM Space WHERE Uri = ?1 LIMIT 1",
            [uri],
            |row| {
                Ok(DbSpace {
                    uri: row.get(0)?,
                    owner_did: row.get(1)?,
                    space_type: row.get(2)?,
                    skey: row.get(3)?,
                    policy_json: row.get(4)?,
                    app_access_json: row.get(5)?,
                    created_date: row.get(6)?,
                })
            },
        );

        match result {
            Ok(space) => Ok(space),
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                Err(PdsDbError::SpaceNotFound(uri.to_string()))
            }
            Err(e) => Err(PdsDbError::SqliteError(e)),
        }
    }

    /// Get all space records.
    pub fn get_all_spaces(&self) -> Result<Vec<DbSpace>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let mut stmt = conn.prepare(
            "SELECT Uri, OwnerDid, SpaceType, Skey, PolicyJson, AppAccessJson, CreatedDate
             FROM Space ORDER BY CreatedDate DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(DbSpace {
                uri: row.get(0)?,
                owner_did: row.get(1)?,
                space_type: row.get(2)?,
                skey: row.get(3)?,
                policy_json: row.get(4)?,
                app_access_json: row.get(5)?,
                created_date: row.get(6)?,
            })
        })?;

        let mut spaces = Vec::new();
        for space in rows {
            spaces.push(space?);
        }
        Ok(spaces)
    }

    /// Delete a space record by its canonical URI.
    pub fn delete_space(&self, uri: &str) -> Result<(), PdsDbError> {
        let conn = self.get_connection()?;
        conn.execute("DELETE FROM Space WHERE Uri = ?1", [uri])?;
        Ok(())
    }

    /// Check whether a space with the given URI exists.
    pub fn space_exists(&self, uri: &str) -> Result<bool, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let result: Result<i32, rusqlite::Error> = conn.query_row(
            "SELECT 1 FROM Space WHERE Uri = ?1 LIMIT 1",
            [uri],
            |row| row.get(0),
        );

        match result {
            Ok(_) => Ok(true),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(false),
            Err(e) => Err(PdsDbError::SqliteError(e)),
        }
    }

    // =========================================================================
    // SPACE NOTIFY REGISTRATION
    // =========================================================================

    /// Create the SpaceNotifyRegistration table.
    ///
    /// Records that a service wants to be notified about activity in a
    /// permissioned space, as requested via `com.atproto.space.registerNotify`
    /// and removed via `com.atproto.space.unregisterNotify`. A registration is
    /// keyed by the space URI plus the service identifier.
    pub fn create_table_space_notify_registration(
        conn: &Connection,
        log: &Logger,
    ) -> Result<(), PdsDbError> {
        log.info("table: SpaceNotifyRegistration");
        conn.execute(
            "CREATE TABLE IF NOT EXISTS SpaceNotifyRegistration (
                SpaceUri TEXT NOT NULL,
                Service TEXT NOT NULL,
                CreatedDate TEXT NOT NULL,
                PRIMARY KEY (SpaceUri, Service)
            )",
            [],
        )?;
        Ok(())
    }

    /// Insert (or replace) a space notify registration record.
    pub fn insert_space_notify_registration(
        &self,
        registration: &DbSpaceNotifyRegistration,
    ) -> Result<(), PdsDbError> {
        if registration.space_uri.is_empty() || registration.service.is_empty() {
            return Err(PdsDbError::InvalidInput(
                "Space notify registration space uri and service cannot be empty.".to_string(),
            ));
        }

        let conn = self.get_connection()?;
        conn.execute(
            "INSERT OR REPLACE INTO SpaceNotifyRegistration (SpaceUri, Service, CreatedDate)
             VALUES (?1, ?2, ?3)",
            rusqlite::params![
                registration.space_uri,
                registration.service,
                registration.created_date,
            ],
        )?;
        Ok(())
    }

    /// Check whether a space notify registration exists for the given space and
    /// service.
    pub fn space_notify_registration_exists(
        &self,
        space_uri: &str,
        service: &str,
    ) -> Result<bool, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let result: Result<i32, rusqlite::Error> = conn.query_row(
            "SELECT 1 FROM SpaceNotifyRegistration WHERE SpaceUri = ?1 AND Service = ?2 LIMIT 1",
            rusqlite::params![space_uri, service],
            |row| row.get(0),
        );

        match result {
            Ok(_) => Ok(true),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(false),
            Err(e) => Err(PdsDbError::SqliteError(e)),
        }
    }

    /// Delete a space notify registration record by its space URI and service.
    pub fn delete_space_notify_registration(
        &self,
        space_uri: &str,
        service: &str,
    ) -> Result<(), PdsDbError> {
        let conn = self.get_connection()?;
        conn.execute(
            "DELETE FROM SpaceNotifyRegistration WHERE SpaceUri = ?1 AND Service = ?2",
            rusqlite::params![space_uri, service],
        )?;
        Ok(())
    }

    /// Get all space notify registration records.
    pub fn get_all_space_notify_registrations(
        &self,
    ) -> Result<Vec<DbSpaceNotifyRegistration>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let mut stmt = conn.prepare(
            "SELECT SpaceUri, Service, CreatedDate
             FROM SpaceNotifyRegistration ORDER BY CreatedDate DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(DbSpaceNotifyRegistration {
                space_uri: row.get(0)?,
                service: row.get(1)?,
                created_date: row.get(2)?,
            })
        })?;

        let mut registrations = Vec::new();
        for registration in rows {
            registrations.push(registration?);
        }
        Ok(registrations)
    }    


    // =========================================================================
    // SPACE REPO SCHEMA
    // =========================================================================

    /// Create the space repo tables: `SpaceRepo` (revision and full LtHash
    /// state), `SpaceRecord`, `SpaceRecordOp` (ordered oplog),
    /// `SpaceRecordBlob` (blob links), and `SpaceRepoNotice` (outbox).
    pub fn create_tables_space_repo(conn: &Connection, log: &Logger) -> Result<(), PdsDbError> {
        log.info("table: SpaceRepo, SpaceRecord, SpaceRecordOp, SpaceRecordBlob, SpaceRepoNotice");
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS SpaceRepo (
                Space TEXT NOT NULL,
                Repo TEXT NOT NULL,
                Rev TEXT NOT NULL,
                SetHash BLOB NOT NULL,
                PRIMARY KEY (Space, Repo)
            );
            CREATE TABLE IF NOT EXISTS SpaceRecord (
                Space TEXT NOT NULL,
                Repo TEXT NOT NULL,
                Collection TEXT NOT NULL,
                Rkey TEXT NOT NULL,
                Cid TEXT NOT NULL,
                Value BLOB NOT NULL,
                RepoRev TEXT NOT NULL,
                IndexedAt TEXT NOT NULL,
                PRIMARY KEY (Space, Repo, Collection, Rkey)
            );
            CREATE TABLE IF NOT EXISTS SpaceRecordOp (
                Space TEXT NOT NULL,
                Repo TEXT NOT NULL,
                Rev TEXT NOT NULL,
                Idx INTEGER NOT NULL,
                Collection TEXT NOT NULL,
                Rkey TEXT NOT NULL,
                Cid TEXT,
                Prev TEXT,
                PRIMARY KEY (Space, Repo, Rev, Idx)
            );
            CREATE TABLE IF NOT EXISTS SpaceRecordBlob (
                Space TEXT NOT NULL,
                Repo TEXT NOT NULL,
                Collection TEXT NOT NULL,
                Rkey TEXT NOT NULL,
                BlobCid TEXT NOT NULL,
                PRIMARY KEY (Space, Repo, Collection, Rkey, BlobCid)
            );
            CREATE INDEX IF NOT EXISTS SpaceRecordBlob_BlobCid
                ON SpaceRecordBlob (BlobCid);
            CREATE INDEX IF NOT EXISTS SpaceRecordBlob_SpaceBlob
                ON SpaceRecordBlob (Space, Repo, BlobCid);
            CREATE TABLE IF NOT EXISTS SpaceRepoNotice (
                Space TEXT NOT NULL,
                Repo TEXT NOT NULL,
                RepoRev TEXT NOT NULL,
                Data BLOB NOT NULL,
                Attempts INTEGER NOT NULL DEFAULT 0,
                CreatedDate TEXT NOT NULL,
                PRIMARY KEY (Space, Repo)
            );",
        )?;
        Ok(())
    }

    /// Remove pre-repo-state Spaces data. The legacy `SpaceRepoRecord` table
    /// marks a database that has not been upgraded; when present, it is
    /// dropped and the `Space` and `SpaceNotifyRegistration` rows (which may
    /// use the old URI format) are cleared. No data is migrated or backfilled.
    pub fn reset_legacy_space_data(conn: &Connection, log: &Logger) -> Result<(), PdsDbError> {
        let legacy: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'SpaceRepoRecord')",
            [],
            |row| row.get(0),
        )?;
        if !legacy {
            return Ok(());
        }
        log.info("Clearing legacy Spaces data (SpaceRepoRecord, Space, SpaceNotifyRegistration).");
        conn.execute_batch(
            "BEGIN IMMEDIATE;
             DROP TABLE SpaceRepoRecord;
             DELETE FROM Space;
             DELETE FROM SpaceNotifyRegistration;
             COMMIT;",
        )?;
        Ok(())
    }

    fn get_space_write_connection(&self) -> Result<Connection, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        Ok(conn)
    }

    // =========================================================================
    // SPACE REPO MUTATIONS
    // =========================================================================

    /// Apply a batch of writes to `repo`'s records in `space` as one commit.
    ///
    /// Each write sees the ones before it. All writes share one new revision;
    /// operations are logged in request order. Any failure rolls back the
    /// whole batch. The first write implicitly creates the repo, but never the
    /// space: when `repo` is the space authority, the space must already exist.
    pub fn apply_space_writes(
        &self,
        space: &SpaceUri,
        repo: &str,
        writes: Vec<SpaceWrite>,
    ) -> Result<SpaceWriteOutcome, PdsDbError> {
        if !is_valid_did(repo) {
            return Err(invalid(format!("Invalid repo DID: {}", repo)));
        }
        if writes.len() > MAX_SPACE_WRITES {
            return Err(invalid(format!(
                "Too many writes. Max: {}",
                MAX_SPACE_WRITES
            )));
        }
        let prepared = writes
            .into_iter()
            .map(prepare_write)
            .collect::<Result<Vec<_>, _>>()?;
        if prepared.is_empty() {
            return Ok(SpaceWriteOutcome {
                commit: None,
                results: Vec::new(),
            });
        }
        let _guard = SPACE_REPO_WRITE_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut conn = self.get_space_write_connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let outcome = Self::apply_prepared_space_writes(&tx, space, repo, prepared)?;
        tx.commit()?;
        Ok(outcome)
    }

    fn apply_prepared_space_writes(
        tx: &Transaction<'_>,
        space: &SpaceUri,
        repo: &str,
        prepared: Vec<PreparedWrite>,
    ) -> Result<SpaceWriteOutcome, PdsDbError> {
        let space_str = space.to_string();
        if space.authority == repo {
            let exists: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM Space WHERE Uri = ?1)",
                [&space_str],
                |row| row.get(0),
            )?;
            if !exists {
                return Err(PdsDbError::SpaceNotFound(space_str));
            }
        }

        let state = load_repo_state(&tx, &space_str, repo)?;
        let (prev_rev, mut hash) = match state {
            Some((rev, hash)) => (Some(rev), hash),
            None => (None, LtHash::new()),
        };
        let rev = next_space_rev(prev_rev.as_deref());
        let now = PdsDb::get_current_datetime_for_db();

        let mut results = Vec::with_capacity(prepared.len());
        let mut idx: i64 = 0;
        for write in prepared {
            let uri = record_uri(space, repo, &write.collection, &write.rkey);
            let current: Option<String> = tx
                .query_row(
                    "SELECT Cid FROM SpaceRecord
                     WHERE Space = ?1 AND Repo = ?2 AND Collection = ?3 AND Rkey = ?4",
                    params![space_str, repo, write.collection, write.rkey],
                    |row| row.get(0),
                )
                .optional()?;

            let kind = match (write.kind, &current) {
                (WriteKind::Put, Some(_)) => WriteKind::Update,
                (WriteKind::Put, None) => WriteKind::Create,
                (WriteKind::Create, Some(_)) => {
                    return Err(PdsDbError::SpaceRecordAlreadyExists(uri));
                }
                (WriteKind::Update | WriteKind::Delete, None) => {
                    return Err(PdsDbError::SpaceRecordNotFound(uri));
                }
                (WriteKind::DeleteIfExists, None) => {
                    results.push(SpaceWriteResult::Delete);
                    continue;
                }
                (WriteKind::DeleteIfExists, Some(_)) => WriteKind::Delete,
                (kind, _) => kind,
            };

            if let Some(prev) = &current {
                hash.remove(&format_record_element(&write.collection, &write.rkey, prev));
                delete_record_blob_links(&tx, &space_str, repo, &write.collection, &write.rkey)?;
            }

            let new_cid = match (kind, write.record) {
                (WriteKind::Delete, _) => {
                    tx.execute(
                        "DELETE FROM SpaceRecord
                         WHERE Space = ?1 AND Repo = ?2 AND Collection = ?3 AND Rkey = ?4",
                        params![space_str, repo, write.collection, write.rkey],
                    )?;
                    results.push(SpaceWriteResult::Delete);
                    None
                }
                (_, Some((bytes, cid, blobs))) => {
                    hash.add(&format_record_element(&write.collection, &write.rkey, &cid));
                    tx.execute(
                        "INSERT INTO SpaceRecord
                             (Space, Repo, Collection, Rkey, Cid, Value, RepoRev, IndexedAt)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                         ON CONFLICT (Space, Repo, Collection, Rkey) DO UPDATE SET
                             Cid = excluded.Cid, Value = excluded.Value,
                             RepoRev = excluded.RepoRev, IndexedAt = excluded.IndexedAt",
                        params![
                            space_str,
                            repo,
                            write.collection,
                            write.rkey,
                            cid,
                            bytes,
                            rev,
                            now
                        ],
                    )?;
                    for blob in &blobs {
                        tx.execute(
                            "INSERT OR IGNORE INTO SpaceRecordBlob
                                 (Space, Repo, Collection, Rkey, BlobCid)
                             VALUES (?1, ?2, ?3, ?4, ?5)",
                            params![space_str, repo, write.collection, write.rkey, blob],
                        )?;
                    }
                    results.push(if kind == WriteKind::Create {
                        SpaceWriteResult::Create {
                            uri,
                            cid: cid.clone(),
                        }
                    } else {
                        SpaceWriteResult::Update {
                            uri,
                            cid: cid.clone(),
                        }
                    });
                    Some(cid)
                }
                (_, None) => return Err(invalid("record missing for write")),
            };

            tx.execute(
                "INSERT INTO SpaceRecordOp (Space, Repo, Rev, Idx, Collection, Rkey, Cid, Prev)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    space_str,
                    repo,
                    rev,
                    idx,
                    write.collection,
                    write.rkey,
                    new_cid,
                    current
                ],
            )?;
            idx += 1;
        }

        if idx == 0 {
            // Nothing changed (e.g. deleting an absent record): no new revision.
            return Ok(SpaceWriteOutcome {
                commit: None,
                results,
            });
        }

        let commit = build_commit(&space_str, repo, &rev, &hash)?;
        save_repo_state(&tx, &commit, &hash, &now)?;
        Ok(SpaceWriteOutcome {
            commit: Some(commit),
            results,
        })
    }

    /// Delete every record in `repo`'s repo in `space`, except those in the
    /// `keep` collections (system-published configuration). Clears the oplog,
    /// recomputes the hash from the kept records, and advances the revision.
    /// Never deletes the space. Returns `None` when nothing was deleted.
    pub fn clear_space_records(
        &self,
        space: &SpaceUri,
        repo: &str,
        keep: &[&str],
    ) -> Result<Option<SpaceCommit>, PdsDbError> {
        let space_str = space.to_string();
        let _guard = SPACE_REPO_WRITE_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut conn = self.get_space_write_connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let Some((prev_rev, _)) = load_repo_state(&tx, &space_str, repo)? else {
            return Ok(None);
        };

        let records: Vec<(String, String, String)> = {
            let mut stmt = tx.prepare(
                "SELECT Collection, Rkey, Cid FROM SpaceRecord WHERE Space = ?1 AND Repo = ?2",
            )?;
            stmt.query_map(params![space_str, repo], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<Result<_, _>>()?
        };

        let mut hash = LtHash::new();
        let mut deleted = 0usize;
        for (collection, rkey, cid) in &records {
            if keep.contains(&collection.as_str()) {
                hash.add(&format_record_element(collection, rkey, cid));
                continue;
            }
            tx.execute(
                "DELETE FROM SpaceRecord
                 WHERE Space = ?1 AND Repo = ?2 AND Collection = ?3 AND Rkey = ?4",
                params![space_str, repo, collection, rkey],
            )?;
            delete_record_blob_links(&tx, &space_str, repo, collection, rkey)?;
            deleted += 1;
        }
        if deleted == 0 {
            return Ok(None);
        }

        tx.execute(
            "DELETE FROM SpaceRecordOp WHERE Space = ?1 AND Repo = ?2",
            params![space_str, repo],
        )?;

        let rev = next_space_rev(Some(&prev_rev));
        let now = PdsDb::get_current_datetime_for_db();
        let commit = build_commit(&space_str, repo, &rev, &hash)?;
        save_repo_state(&tx, &commit, &hash, &now)?;
        tx.commit()?;
        Ok(Some(commit))
    }

    // =========================================================================
    // SPACE REPO READS
    // =========================================================================

    /// The current commit of `repo`'s repo in `space`, or `None` if it has
    /// never been written.
    pub fn get_space_repo_commit(
        &self,
        space: &str,
        repo: &str,
    ) -> Result<Option<SpaceCommit>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        match load_repo_state(&conn, space, repo)? {
            Some((rev, hash)) => Ok(Some(build_commit(space, repo, &rev, &hash)?)),
            None => Ok(None),
        }
    }

    /// Recompute the repo's LtHash from its stored records. Used to check the
    /// incrementally maintained state.
    pub fn recompute_space_repo_hash(&self, space: &str, repo: &str) -> Result<LtHash, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let mut stmt = conn.prepare(
            "SELECT Collection, Rkey, Cid FROM SpaceRecord WHERE Space = ?1 AND Repo = ?2",
        )?;
        let mut hash = LtHash::new();
        let rows = stmt.query_map(params![space, repo], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (collection, rkey, cid) = row?;
            hash.add(&format_record_element(&collection, &rkey, &cid));
        }
        Ok(hash)
    }

    /// Get one space record, or `None` if absent.
    pub fn get_space_record(
        &self,
        space: &str,
        repo: &str,
        collection: &str,
        rkey: &str,
    ) -> Result<Option<DbSpaceRecord>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        Ok(conn
            .query_row(
                "SELECT Space, Repo, Collection, Rkey, Cid, Value, RepoRev, IndexedAt
                 FROM SpaceRecord
                 WHERE Space = ?1 AND Repo = ?2 AND Collection = ?3 AND Rkey = ?4",
                params![space, repo, collection, rkey],
                Self::map_space_record,
            )
            .optional()?)
    }

    fn map_space_record(row: &rusqlite::Row) -> rusqlite::Result<DbSpaceRecord> {
        Ok(DbSpaceRecord {
            space: row.get(0)?,
            repo: row.get(1)?,
            collection: row.get(2)?,
            rkey: row.get(3)?,
            cid: row.get(4)?,
            value: row.get(5)?,
            repo_rev: row.get(6)?,
            indexed_at: row.get(7)?,
        })
    }

    /// List records in descending `collection/rkey` order (the order of their
    /// URIs). `before` is the `collection/rkey` path of the previous page's
    /// last record.
    pub fn list_space_records(
        &self,
        space: &str,
        repo: &str,
        collection: Option<&str>,
        before: Option<&str>,
        limit: u32,
    ) -> Result<Vec<DbSpaceRecord>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let mut sql = String::from(
            "SELECT Space, Repo, Collection, Rkey, Cid, Value, RepoRev, IndexedAt
             FROM SpaceRecord WHERE Space = ?1 AND Repo = ?2",
        );
        let mut args: Vec<String> = vec![space.to_string(), repo.to_string()];
        if let Some(collection) = collection {
            args.push(collection.to_string());
            sql.push_str(&format!(" AND Collection = ?{}", args.len()));
        }
        if let Some(before) = before {
            args.push(before.to_string());
            sql.push_str(&format!(
                " AND (Collection || '/' || Rkey) < ?{}",
                args.len()
            ));
        }
        sql.push_str(&format!(
            " ORDER BY (Collection || '/' || Rkey) DESC LIMIT {}",
            limit
        ));
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(
            rusqlite::params_from_iter(args.iter()),
            Self::map_space_record,
        )?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The repo's commit and every record, in strict bytewise path order, read
    /// from one snapshot, ready for a STAR export. `None` if the repo has never
    /// been written.
    pub fn get_space_repo_export(
        &self,
        space: &str,
        repo: &str,
    ) -> Result<Option<(SpaceCommit, Vec<SerializedRecord>)>, PdsDbError> {
        let mut conn = self.get_connection_read_only()?;
        let tx = conn.transaction()?;
        let Some((rev, hash)) = load_repo_state(&tx, space, repo)? else {
            return Ok(None);
        };
        let commit = build_commit(space, repo, &rev, &hash)?;
        let mut stmt = tx.prepare(
            "SELECT Collection, Rkey, Value FROM SpaceRecord WHERE Space = ?1 AND Repo = ?2",
        )?;
        let rows = stmt.query_map(params![space, repo], |row| {
            Ok(SerializedRecord {
                collection: row.get(0)?,
                rkey: row.get(1)?,
                bytes: row.get(2)?,
            })
        })?;
        let mut records: Vec<SerializedRecord> = rows.collect::<Result<_, _>>()?;
        records.sort_by(|a, b| {
            format!("{}/{}", a.collection, a.rkey)
                .as_bytes()
                .cmp(format!("{}/{}", b.collection, b.rkey).as_bytes())
        });
        Ok(Some((commit, records)))
    }

    /// The repo's current commit plus oplog entries in `(rev, idx)` order after
    /// `since` (a revision) and/or `cursor` (`(rev, idx)` of the previous
    /// page's last op), read from one snapshot. Values are inlined only while
    /// the op's CID is still the record's current CID. `None` if the repo has
    /// never been written.
    pub fn list_space_repo_ops(
        &self,
        space: &str,
        repo: &str,
        since: Option<&str>,
        cursor: Option<(&str, i64)>,
        limit: u32,
    ) -> Result<Option<(SpaceCommit, Vec<DbSpaceRecordOp>)>, PdsDbError> {
        let mut conn = self.get_connection_read_only()?;
        let tx = conn.transaction()?;
        let Some((rev, hash)) = load_repo_state(&tx, space, repo)? else {
            return Ok(None);
        };
        let commit = build_commit(space, repo, &rev, &hash)?;
        let mut sql = String::from(
            "SELECT o.Rev, o.Idx, o.Collection, o.Rkey, o.Cid, o.Prev, r.Value
             FROM SpaceRecordOp o
             LEFT JOIN SpaceRecord r ON r.Space = o.Space AND r.Repo = o.Repo
                 AND r.Collection = o.Collection AND r.Rkey = o.Rkey AND r.Cid = o.Cid
             WHERE o.Space = ?1 AND o.Repo = ?2",
        );
        let mut args: Vec<rusqlite::types::Value> =
            vec![space.to_string().into(), repo.to_string().into()];
        // Only the later of `since` and the cursor bounds the page.
        match (cursor, since) {
            (Some((rev, idx)), since) if since.is_none_or(|s| rev > s) => {
                args.push(rev.to_string().into());
                args.push(idx.into());
                sql.push_str(" AND (o.Rev > ?3 OR (o.Rev = ?3 AND o.Idx > ?4))");
            }
            (_, Some(since)) => {
                args.push(since.to_string().into());
                sql.push_str(" AND o.Rev > ?3");
            }
            _ => {}
        }
        sql.push_str(&format!(" ORDER BY o.Rev ASC, o.Idx ASC LIMIT {}", limit));
        let mut stmt = tx.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args.iter()), |row| {
            Ok(DbSpaceRecordOp {
                rev: row.get(0)?,
                idx: row.get(1)?,
                collection: row.get(2)?,
                rkey: row.get(3)?,
                cid: row.get(4)?,
                prev: row.get(5)?,
                value: row.get(6)?,
            })
        })?;
        let ops = rows.collect::<Result<_, _>>()?;
        Ok(Some((commit, ops)))
    }

    /// Distinct blob CIDs referenced by `repo`'s records in `space`, ascending.
    pub fn list_space_blobs(
        &self,
        space: &str,
        repo: &str,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let mut stmt = conn.prepare(&format!(
            "SELECT DISTINCT BlobCid FROM SpaceRecordBlob
             WHERE Space = ?1 AND Repo = ?2 AND BlobCid > ?3
             ORDER BY BlobCid ASC LIMIT {}",
            limit
        ))?;
        let rows = stmt.query_map(params![space, repo, cursor.unwrap_or("")], |row| row.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Whether one of `repo`'s records in `space` references the blob.
    pub fn is_blob_in_space(&self, space: &str, repo: &str, cid: &str) -> Result<bool, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        Ok(conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM SpaceRecordBlob
                 WHERE Space = ?1 AND Repo = ?2 AND BlobCid = ?3)",
            params![space, repo, cid],
            |row| row.get(0),
        )?)
    }

    /// Whether a blob is referenced by space records but by no public repo
    /// record. Such blobs must not be served by public blob endpoints.
    pub fn is_private_space_blob(&self, cid: &str) -> Result<bool, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        if !has_space_blob_table(&conn)? {
            return Ok(false);
        }
        is_private_space_blob_conn(&conn, cid)
    }

    /// Of the given blob CIDs, those that are private to spaces.
    pub fn filter_private_space_blobs(
        &self,
        cids: &[String],
    ) -> Result<HashSet<String>, PdsDbError> {
        let mut private = HashSet::new();
        if cids.is_empty() {
            return Ok(private);
        }
        let conn = self.get_connection_read_only()?;
        if !has_space_blob_table(&conn)? {
            return Ok(private);
        }
        for cid in cids {
            if is_private_space_blob_conn(&conn, cid)? {
                private.insert(cid.clone());
            }
        }
        Ok(private)
    }

    // =========================================================================
    // SPACE REPO NOTICES (OUTBOX)
    // =========================================================================

    /// All pending repo update notices.
    pub fn get_space_repo_notices(&self) -> Result<Vec<DbSpaceRepoNotice>, PdsDbError> {
        let conn = self.get_connection_read_only()?;
        let mut stmt = conn.prepare(
            "SELECT Space, Repo, RepoRev, Data, Attempts, CreatedDate
             FROM SpaceRepoNotice ORDER BY CreatedDate ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(DbSpaceRepoNotice {
                space: row.get(0)?,
                repo: row.get(1)?,
                repo_rev: row.get(2)?,
                data: row.get(3)?,
                attempts: row.get(4)?,
                created_date: row.get(5)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Remove a delivered notice, unless a newer revision has replaced it.
    pub fn delete_space_repo_notice(
        &self,
        space: &str,
        repo: &str,
        repo_rev: &str,
    ) -> Result<(), PdsDbError> {
        let mut conn = self.get_space_write_connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM SpaceRepoNotice WHERE Space = ?1 AND Repo = ?2 AND RepoRev = ?3",
            params![space, repo, repo_rev],
        )?;
        tx.execute(
            "DELETE FROM SpaceRepoNoticeRetry WHERE Space = ?1 AND Repo = ?2 AND RepoRev = ?3",
            params![space, repo, repo_rev],
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tid_roundtrip_and_next_rev_advances() {
        let tid = UserRepo::generate_tid();
        assert_eq!(encode_tid(decode_tid(&tid).unwrap()), tid);
        // A previous revision far in the future still yields a greater one.
        let future = "7zzzzzzzzzzzz";
        let next = next_space_rev(Some(future));
        assert!(next.as_str() > future, "{next} should follow {future}");
        assert_eq!(next.len(), 13);
        assert!(next_space_rev(Some(&next)) > next);
    }
}
