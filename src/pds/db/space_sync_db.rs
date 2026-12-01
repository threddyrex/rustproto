//! Persistent authority-side writer state and notification work.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Value, json};
use std::time::Duration;

use super::{PdsDb, PdsDbError, next_space_rev};
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};

#[derive(Debug, Clone)]
pub struct SpaceWriter {
    pub repo: String,
    pub repo_rev: Option<String>,
    pub data: Option<Vec<u8>>,
    pub space_rev: String,
}

#[derive(Debug)]
pub struct SyncDelivery {
    pub id: i64,
    pub space: String,
    pub endpoint: String,
    pub token: String,
    pub kind: String,
    pub update: String,
    pub attempts: i64,
    pub deadline: i64,
}

pub(super) fn create_sync_tables(conn: &Connection) -> Result<(), PdsDbError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS SpaceSyncWriter (
            Space TEXT NOT NULL, Repo TEXT NOT NULL, RepoRev TEXT, Data BLOB,
            SpaceRev TEXT NOT NULL, Removed INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (Space, Repo)
        );
        CREATE INDEX IF NOT EXISTS SpaceSyncWriter_Rev ON SpaceSyncWriter (Space, SpaceRev);
        CREATE TABLE IF NOT EXISTS SpaceSyncRegistration (
            Space TEXT NOT NULL, Endpoint TEXT NOT NULL, Token TEXT NOT NULL,
            Expires INTEGER NOT NULL, ExpiryNotified INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (Space, Endpoint, Token)
        );
        CREATE TABLE IF NOT EXISTS SpaceSyncDelivery (
            Id INTEGER PRIMARY KEY AUTOINCREMENT, Space TEXT NOT NULL, Endpoint TEXT NOT NULL,
            Token TEXT NOT NULL, Kind TEXT NOT NULL, UpdateJson TEXT NOT NULL,
            Attempts INTEGER NOT NULL DEFAULT 0, RetryAt INTEGER NOT NULL,
            Deadline INTEGER NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS SpaceSyncDelivery_Status
            ON SpaceSyncDelivery (Space, Endpoint, Token, Kind) WHERE Kind != 'update';
        CREATE TABLE IF NOT EXISTS SpaceRepoNoticeRetry (
            Space TEXT NOT NULL, Repo TEXT NOT NULL, RepoRev TEXT NOT NULL,
            Attempts INTEGER NOT NULL, RetryAt INTEGER NOT NULL,
            PRIMARY KEY (Space, Repo)
        );
        CREATE TABLE IF NOT EXISTS SpaceSyncLease (
            Id INTEGER PRIMARY KEY CHECK(Id=1), Owner TEXT NOT NULL, Expires INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS SpaceSyncDeleted (
            Space TEXT PRIMARY KEY NOT NULL, DeletedAt INTEGER NOT NULL
        );",
    )?;
    Ok(())
}

fn current_rev(tx: &Transaction<'_>, space: &str) -> Result<Option<String>, PdsDbError> {
    Ok(tx.query_row(
        "SELECT MAX(SpaceRev) FROM SpaceSyncWriter WHERE Space = ?1",
        [space],
        |r| r.get(0),
    )?)
}

fn queue_update(tx: &Transaction<'_>, space: &str, update: &Value) -> Result<(), PdsDbError> {
    let now = chrono::Utc::now().timestamp();
    let rev = update["spaceRev"]
        .as_str()
        .ok_or_else(|| PdsDbError::InvalidInput("Writer update has no revision".into()))?;
    tx.execute(
        "INSERT INTO SpaceSyncDelivery (Space, Endpoint, Token, Kind, UpdateJson, RetryAt, Deadline)
         SELECT Space, Endpoint, Token, 'update', ?2, ?3, ?3
         FROM SpaceSyncRegistration WHERE Space = ?1 AND Expires > ?3",
        params![space, update.to_string(), now],
    )?;
    let expired = json!({
        "$type": "com.atproto.space.notifySpaceUpdate#registrationExpired",
        "spaceRev": rev
    });
    tx.execute(
        "INSERT OR IGNORE INTO SpaceSyncDelivery (Space, Endpoint, Token, Kind, UpdateJson, RetryAt, Deadline)
         SELECT Space, Endpoint, Token, 'expired', ?2, ?3, ?4
         FROM SpaceSyncRegistration WHERE Space = ?1 AND Expires <= ?3 AND ExpiryNotified=0",
        params![space, expired.to_string(), now, now + 72 * 3600],
    )?;
    tx.execute(
        "UPDATE SpaceSyncRegistration SET ExpiryNotified=1 WHERE Space=?1 AND Expires<=?2",
        params![space, now],
    )?;
    Ok(())
}

pub(super) fn remove_writer_tx(
    tx: &Transaction<'_>,
    space: &str,
    repo: &str,
) -> Result<bool, PdsDbError> {
    let present: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM SpaceSyncWriter WHERE Space=?1 AND Repo=?2 AND Removed=0)",
        params![space, repo],
        |r| r.get(0),
    )?;
    if !present {
        return Ok(false);
    }
    let previous = current_rev(tx, space)?;
    let rev = next_space_rev(previous.as_deref());
    tx.execute(
        "UPDATE SpaceSyncWriter SET SpaceRev=?3, Removed=1 WHERE Space=?1 AND Repo=?2",
        params![space, repo, rev],
    )?;
    let mut update =
        json!({"$type":"com.atproto.space.defs#repoRemoved", "repo":repo, "spaceRev":rev});
    if let Some(previous) = previous {
        update["prevSpaceRev"] = json!(previous);
    }
    queue_update(tx, space, &update)?;
    Ok(true)
}

impl PdsDb {
    /// Renew a confirmed registration and read the revision after registration.
    pub fn renew_sync_registration(
        &self,
        space: &str,
        endpoint: &str,
        token: &str,
        expires: i64,
    ) -> Result<Option<String>, PdsDbError> {
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        create_sync_tables(&tx)?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM Space WHERE Uri=?1)",
            [space],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(PdsDbError::SpaceNotFound(space.into()));
        }
        tx.execute(
            "INSERT INTO SpaceSyncRegistration (Space,Endpoint,Token,Expires) VALUES (?1,?2,?3,?4)
             ON CONFLICT(Space,Endpoint,Token) DO UPDATE SET Expires=excluded.Expires, ExpiryNotified=0",
            params![space, endpoint, token, expires],
        )?;
        tx.execute("DELETE FROM SpaceSyncDelivery WHERE Space=?1 AND Endpoint=?2 AND Token=?3 AND Kind='expired'",
            params![space, endpoint, token])?;
        let rev = current_rev(&tx, space)?;
        tx.commit()?;
        Ok(rev)
    }

    pub fn has_sync_registration(
        &self,
        space: &str,
        endpoint: &str,
        token: &str,
    ) -> Result<bool, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM SpaceSyncRegistration WHERE Space=?1 AND Endpoint=?2 AND Token=?3)",
            params![space, endpoint, token], |r| r.get(0))?)
    }

    pub fn remove_sync_registration(
        &self,
        space: &str,
        endpoint: &str,
        token: &str,
    ) -> Result<(), PdsDbError> {
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        create_sync_tables(&tx)?;
        tx.execute(
            "DELETE FROM SpaceSyncRegistration WHERE Space=?1 AND Endpoint=?2 AND Token=?3",
            params![space, endpoint, token],
        )?;
        tx.execute(
            "DELETE FROM SpaceSyncDelivery WHERE Space=?1 AND Endpoint=?2 AND Token=?3",
            params![space, endpoint, token],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn acquire_sync_lease(&self, owner: &str, now: i64) -> Result<bool, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        Ok(conn.execute(
            "INSERT INTO SpaceSyncLease (Id, Owner, Expires) VALUES (1,?1,?2)
            ON CONFLICT(Id) DO UPDATE SET Owner=excluded.Owner, Expires=excluded.Expires
            WHERE SpaceSyncLease.Owner=?1 OR SpaceSyncLease.Expires<=?3",
            params![owner, now + 120, now],
        )? == 1)
    }

    pub fn due_sync_deliveries(&self, now: i64) -> Result<Vec<SyncDelivery>, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        let mut stmt = conn.prepare(
            "SELECT Id, Space, Endpoint, Token, Kind, UpdateJson, Attempts, Deadline
             FROM SpaceSyncDelivery WHERE RetryAt<=?1 ORDER BY Id LIMIT 5",
        )?;
        let rows = stmt.query_map([now], |r| {
            Ok(SyncDelivery {
                id: r.get(0)?,
                space: r.get(1)?,
                endpoint: r.get(2)?,
                token: r.get(3)?,
                kind: r.get(4)?,
                update: r.get(5)?,
                attempts: r.get(6)?,
                deadline: r.get(7)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn finish_sync_delivery(
        &self,
        delivery: &SyncDelivery,
        abandon: bool,
    ) -> Result<(), PdsDbError> {
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let deleted = tx.execute("DELETE FROM SpaceSyncDelivery WHERE Id=?1", [delivery.id])?;
        if deleted != 0 && abandon && delivery.kind == "expired" {
            tx.execute("DELETE FROM SpaceSyncRegistration WHERE Space=?1 AND Endpoint=?2 AND Token=?3 AND Expires<=?4",
                params![delivery.space,delivery.endpoint,delivery.token,chrono::Utc::now().timestamp()])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn retry_sync_delivery(
        &self,
        delivery: &SyncDelivery,
        next: i64,
    ) -> Result<(), PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.execute("UPDATE SpaceSyncDelivery SET Attempts=Attempts+1, RetryAt=?2 WHERE Id=?1 AND Attempts=?3",
            params![delivery.id,next,delivery.attempts])?;
        Ok(())
    }

    pub fn sync_delivery_owed(
        &self,
        delivery: &SyncDelivery,
        now: i64,
    ) -> Result<bool, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM SpaceSyncDelivery d
             WHERE d.Id=?1 AND (
                 (d.Kind='deleted' AND EXISTS(SELECT 1 FROM SpaceSyncDeleted s WHERE s.Space=d.Space))
                 OR (d.Kind!='deleted' AND EXISTS(SELECT 1 FROM SpaceSyncRegistration r
                     WHERE r.Space=d.Space AND r.Endpoint=d.Endpoint AND r.Token=d.Token
                     AND (d.Kind!='expired' OR r.Expires<=?2)))))", params![delivery.id, now], |r| r.get(0))?)
    }

    pub fn is_space_deleted(&self, space: &str) -> Result<bool, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM SpaceSyncDeleted WHERE Space=?1)",
            [space],
            |r| r.get(0),
        )?)
    }

    pub fn delete_current_space(&self, space: &str, owner: &str) -> Result<(), PdsDbError> {
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        create_sync_tables(&tx)?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM Space WHERE Uri=?1 AND OwnerDid=?2)",
            params![space, owner],
            |r| r.get(0),
        )?;
        if !exists {
            let deleted: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM SpaceSyncDeleted WHERE Space=?1)",
                [space],
                |r| r.get(0),
            )?;
            if deleted {
                tx.commit()?;
                return Ok(());
            }
            return Err(PdsDbError::SpaceNotFound(space.into()));
        }
        let now = chrono::Utc::now().timestamp();
        let update =
            json!({"$type":"com.atproto.space.notifySpaceUpdate#spaceDeleted"}).to_string();
        tx.execute("DELETE FROM SpaceSyncDelivery WHERE Space=?1", [space])?;
        tx.execute("INSERT INTO SpaceSyncDelivery (Space,Endpoint,Token,Kind,UpdateJson,RetryAt,Deadline)
            SELECT Space,Endpoint,Token,'deleted',?2,?3,?4 FROM SpaceSyncRegistration WHERE Space=?1",
            params![space,update,now,now+72*3600])?;
        tx.execute(
            "INSERT INTO SpaceSyncDeleted (Space,DeletedAt) VALUES (?1,?2)
            ON CONFLICT(Space) DO UPDATE SET DeletedAt=excluded.DeletedAt",
            params![space, now],
        )?;
        tx.execute("DELETE FROM SpaceSyncRegistration WHERE Space=?1", [space])?;
        tx.execute("DELETE FROM SpaceSyncWriter WHERE Space=?1", [space])?;
        tx.execute("CREATE TABLE IF NOT EXISTS SpaceMember (
            Space TEXT NOT NULL, Did TEXT NOT NULL, CanRead INTEGER NOT NULL, CanWrite INTEGER NOT NULL,
            PRIMARY KEY (Space, Did))", [])?;
        tx.execute("DELETE FROM SpaceMember WHERE Space=?1", [space])?;
        for table in [
            "SpaceRecordBlob",
            "SpaceRecordOp",
            "SpaceRecord",
            "SpaceRepoNotice",
            "SpaceRepo",
        ] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE Space=?1 AND Repo=?2"),
                params![space, owner],
            )?;
        }
        tx.execute("DELETE FROM Space WHERE Uri=?1", [space])?;
        tx.commit()?;
        Ok(())
    }

    /// Convert a delayed write notification to an expiry notice before sending it.
    pub fn expire_delayed_sync_update(
        &self,
        delivery: &SyncDelivery,
        now: i64,
    ) -> Result<bool, PdsDbError> {
        if delivery.kind != "update" {
            return Ok(false);
        }
        let update: Value = serde_json::from_str(&delivery.update)
            .map_err(|e| PdsDbError::InvalidInput(format!("Corrupt sync update: {e}")))?;
        let rev = update["spaceRev"]
            .as_str()
            .ok_or_else(|| PdsDbError::InvalidInput("Corrupt sync update revision".into()))?;
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let lapsed: Option<bool> = tx
            .query_row(
                "SELECT ExpiryNotified FROM SpaceSyncRegistration
            WHERE Space=?1 AND Endpoint=?2 AND Token=?3 AND Expires<=?4",
                params![delivery.space, delivery.endpoint, delivery.token, now],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(already_notified) = lapsed {
            if !already_notified {
                let expired = json!({"$type":"com.atproto.space.notifySpaceUpdate#registrationExpired","spaceRev":rev});
                tx.execute("INSERT OR IGNORE INTO SpaceSyncDelivery (Space,Endpoint,Token,Kind,UpdateJson,RetryAt,Deadline)
                    VALUES (?1,?2,?3,'expired',?4,?5,?6)",
                    params![delivery.space,delivery.endpoint,delivery.token,expired.to_string(),now,now+72*3600])?;
                tx.execute("UPDATE SpaceSyncRegistration SET ExpiryNotified=1 WHERE Space=?1 AND Endpoint=?2 AND Token=?3",
                    params![delivery.space,delivery.endpoint,delivery.token])?;
            }
            tx.execute("DELETE FROM SpaceSyncDelivery WHERE Id=?1", [delivery.id])?;
        }
        tx.commit()?;
        Ok(lapsed.is_some())
    }

    pub fn due_repo_notices(&self, now: i64) -> Result<Vec<super::DbSpaceRepoNotice>, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        let mut stmt = conn.prepare(
            "SELECT n.Space,n.Repo,n.RepoRev,n.Data,COALESCE(r.Attempts,0),n.CreatedDate
            FROM SpaceRepoNotice n LEFT JOIN SpaceRepoNoticeRetry r
            ON r.Space=n.Space AND r.Repo=n.Repo AND r.RepoRev=n.RepoRev
            WHERE r.RetryAt IS NULL OR r.RetryAt<=?1 ORDER BY n.CreatedDate LIMIT 5",
        )?;
        let rows = stmt.query_map([now], |r| {
            Ok(super::DbSpaceRepoNotice {
                space: r.get(0)?,
                repo: r.get(1)?,
                repo_rev: r.get(2)?,
                data: r.get(3)?,
                attempts: r.get(4)?,
                created_date: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn retry_repo_notice(
        &self,
        notice: &super::DbSpaceRepoNotice,
        next: i64,
    ) -> Result<(), PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.execute("INSERT INTO SpaceRepoNoticeRetry (Space,Repo,RepoRev,Attempts,RetryAt) VALUES (?1,?2,?3,?4,?5)
            ON CONFLICT(Space,Repo) DO UPDATE SET RepoRev=excluded.RepoRev,Attempts=excluded.Attempts,RetryAt=excluded.RetryAt
            WHERE EXISTS(SELECT 1 FROM SpaceRepoNotice n WHERE n.Space=excluded.Space AND n.Repo=excluded.Repo AND n.RepoRev=excluded.RepoRev)",
            params![notice.space,notice.repo,notice.repo_rev,notice.attempts+1,next])?;
        Ok(())
    }

    /// Sequence an authorized writer update, provided the policy has not changed.
    pub fn record_space_writer(
        &self,
        space: &str,
        repo: &str,
        repo_rev: &str,
        data: &[u8],
        policy: &str,
    ) -> Result<bool, PdsDbError> {
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        create_sync_tables(&tx)?;
        let current: Option<String> = tx
            .query_row("SELECT PolicyJson FROM Space WHERE Uri=?1", [space], |r| {
                r.get(0)
            })
            .optional()?;
        match current {
            None => return Err(PdsDbError::SpaceNotFound(space.into())),
            Some(p) if p != policy => {
                return Err(PdsDbError::InvalidInput(
                    "Space policy changed; retry".into(),
                ));
            }
            _ => {}
        }
        let parsed: Value = serde_json::from_str(policy)
            .map_err(|e| PdsDbError::InvalidInput(format!("Corrupt space policy: {e}")))?;
        let owner: String =
            tx.query_row("SELECT OwnerDid FROM Space WHERE Uri=?1", [space], |r| {
                r.get(0)
            })?;
        if repo != owner && parsed["$type"].as_str() == Some("com.atproto.memberspace.policy") {
            tx.execute_batch("CREATE TABLE IF NOT EXISTS SpaceMember (
                Space TEXT NOT NULL, Did TEXT NOT NULL, CanRead INTEGER NOT NULL, CanWrite INTEGER NOT NULL,
                PRIMARY KEY (Space, Did)
            );")?;
            let member: Option<bool> = tx
                .query_row(
                    "SELECT CanWrite FROM SpaceMember WHERE Space=?1 AND Did=?2",
                    params![space, repo],
                    |r| r.get(0),
                )
                .optional()?;
            let allowed = member.unwrap_or(parsed["publicWrite"].as_bool() == Some(true));
            if !allowed {
                return Err(PdsDbError::InvalidInput(
                    "Repo is not authorized to write".into(),
                ));
            }
        }
        let prev_repo_rev: Option<String> = tx
            .query_row(
                "SELECT RepoRev FROM SpaceSyncWriter WHERE Space=?1 AND Repo=?2",
                params![space, repo],
                |r| r.get(0),
            )
            .optional()?;
        if prev_repo_rev
            .as_deref()
            .is_some_and(|prev| prev >= repo_rev)
        {
            tx.commit()?;
            return Ok(false);
        }
        let previous = current_rev(&tx, space)?;
        let rev = next_space_rev(previous.as_deref());
        tx.execute(
            "INSERT INTO SpaceSyncWriter (Space,Repo,RepoRev,Data,SpaceRev,Removed)
             VALUES (?1,?2,?3,?4,?5,0) ON CONFLICT(Space,Repo) DO UPDATE SET
             RepoRev=excluded.RepoRev, Data=excluded.Data, SpaceRev=excluded.SpaceRev, Removed=0",
            params![space, repo, repo_rev, data, rev],
        )?;
        let mut update = json!({"$type":"com.atproto.space.defs#repoWrite","repo":repo,"repoRev":repo_rev,
            "data":{"$bytes":STANDARD_NO_PAD.encode(data)},"spaceRev":rev});
        if let Some(previous) = previous {
            update["prevSpaceRev"] = json!(previous);
        }
        queue_update(&tx, space, &update)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn remove_space_writer(&self, space: &str, repo: &str) -> Result<bool, PdsDbError> {
        let mut conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        create_sync_tables(&tx)?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM Space WHERE Uri=?1)",
            [space],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(PdsDbError::SpaceNotFound(space.into()));
        }
        let removed = remove_writer_tx(&tx, space, repo)?;
        tx.commit()?;
        Ok(removed)
    }

    pub fn list_space_writers(
        &self,
        space: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<Vec<SpaceWriter>, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        let mut stmt = conn.prepare(
            "SELECT Repo, CASE WHEN Removed=1 THEN NULL ELSE RepoRev END,
             CASE WHEN Removed=1 THEN NULL ELSE Data END, SpaceRev FROM SpaceSyncWriter
             WHERE Space=?1 AND SpaceRev>?2 ORDER BY SpaceRev ASC LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![space, cursor, limit], |row| {
            Ok(SpaceWriter {
                repo: row.get(0)?,
                repo_rev: row.get(1)?,
                data: row.get(2)?,
                space_rev: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn current_space_rev(&self, space: &str) -> Result<Option<String>, PdsDbError> {
        let conn = self.get_connection()?;
        conn.busy_timeout(Duration::from_secs(10))?;
        create_sync_tables(&conn)?;
        Ok(conn.query_row(
            "SELECT MAX(SpaceRev) FROM SpaceSyncWriter WHERE Space=?1",
            [space],
            |r| r.get(0),
        )?)
    }
}
