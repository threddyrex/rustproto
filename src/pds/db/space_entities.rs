

/// A record stored in one author's repo within a permissioned space.
///
/// Keyed by `(space, repo, collection, rkey)`. The author (`repo`) is explicit
/// even though rustproto hosts a single account. Record bytes are kept exactly
/// as written so their CID never changes.
#[derive(Debug, Clone)]
pub struct DbSpaceRecord {
    /// Canonical space URI (`at:space/{authority}/{spaceType}/{skey}`).
    pub space: String,
    /// Author DID of the repo holding the record.
    pub repo: String,
    /// Collection name (NSID).
    pub collection: String,
    /// Record key.
    pub rkey: String,
    /// CID of the record (base32 encoded).
    pub cid: String,
    /// DAG-CBOR serialized record data.
    pub value: Vec<u8>,
    /// Repo revision (TID) that last wrote the record.
    pub repo_rev: String,
    /// When the record was last written.
    pub indexed_at: String,
}

/// One entry in a space repo's operation log. `cid` is absent for deletes,
/// `prev` for creates. Operations sharing a `rev` were one commit, applied in
/// `idx` order.
#[derive(Debug, Clone)]
pub struct DbSpaceRecordOp {
    pub rev: String,
    pub idx: i64,
    pub collection: String,
    pub rkey: String,
    pub cid: Option<String>,
    pub prev: Option<String>,
    /// The record's bytes, only when `cid` is still the record's current CID.
    pub value: Option<Vec<u8>>,
}

/// The newest repo update for one `(space, repo)` still to be announced to the
/// space authority via `com.atproto.space.notifyRepoUpdate`.
#[derive(Debug, Clone)]
pub struct DbSpaceRepoNotice {
    pub space: String,
    pub repo: String,
    pub repo_rev: String,
    /// SHA-256 digest of the repo's LtHash state at `repo_rev`.
    pub data: Vec<u8>,
    pub attempts: i64,
    pub created_date: String,
}

/// A permissioned space managed by the `simplespace` implementation.
///
/// Spaces are not implicit: they come into existence through
/// `com.atproto.simplespace.createSpace`, which anchors the space on the
/// owner's DID and persists its configuration (user `policy` and app
/// `appAccess`). `com.atproto.simplespace.getSpace` reads this record back.
#[derive(Debug, Clone)]
pub struct DbSpace {
    /// Canonical space URI (`at:space/{owner}/{spaceType}/{skey}`).
    pub uri: String,
    /// DID the space is anchored on (its owner / authority).
    pub owner_did: String,
    /// The NSID of the space type (e.g. `my.bulletin.board`).
    pub space_type: String,
    /// The space key differentiating spaces of the same type under one owner.
    pub skey: String,
    /// Serialized user-access `policy` union (JSON object).
    pub policy_json: String,
    /// Serialized app-access `appAccess` union (JSON object).
    pub app_access_json: String,
    /// Creation timestamp (ISO 8601).
    pub created_date: String,
}


/// A registration recording that a service wants to be notified about activity
/// in a permissioned space.
///
/// Created by `com.atproto.space.registerNotify` and removed by
/// `com.atproto.space.unregisterNotify`. This only records the intent to be
/// notified; delivering the notifications themselves is handled elsewhere.
///
/// A registration is keyed by the space URI plus the service identifier.
#[derive(Debug, Clone)]
pub struct DbSpaceNotifyRegistration {
    /// Canonical space URI the service wants to be notified about.
    pub space_uri: String,
    /// Identifier of the service to notify (e.g. `did:web:bulletin.my#bulletin`).
    pub service: String,
    /// Creation timestamp (ISO 8601).
    pub created_date: String,
}
