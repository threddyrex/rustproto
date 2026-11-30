//! Database entity types for PDS.
//!
//! This module defines the data structures used to store and retrieve
//! data from the PDS SQLite database.

use chrono::{DateTime, Utc};

/// A blob stored in the PDS.
#[derive(Debug, Clone)]
pub struct Blob {
    /// Content identifier (CID) of the blob.
    pub cid: String,
    /// MIME content type.
    pub content_type: String,
    /// Size in bytes.
    pub content_length: i32,
}

/// An OAuth authorization request.
#[derive(Debug, Clone)]
pub struct OauthRequest {
    /// Unique request URI identifier.
    pub request_uri: String,
    /// Expiration date in ISO 8601 format.
    pub expires_date: String,
    /// DPoP proof.
    pub dpop: String,
    /// Request body.
    pub body: String,
    /// Authorization code (set after user authorizes).
    pub authorization_code: Option<String>,
    /// Authentication type (e.g., "Legacy", "Passkey").
    pub auth_type: Option<String>,
}

/// An OAuth session.
#[derive(Debug, Clone)]
pub struct OauthSession {
    /// Unique session identifier.
    pub session_id: String,
    /// OAuth client identifier.
    pub client_id: String,
    /// Effective (resolved) scopes, recomputed from `requested_scope` at each
    /// token issuance. Any `include:<nsid>` permission sets in the request are
    /// expanded into concrete granular scopes here.
    pub scope: String,
    /// The scopes as originally requested by the client (with any `include:`
    /// permission-set references intact). This is the immutable authorization
    /// boundary the user consented to; `scope` is derived from it.
    pub requested_scope: String,
    /// DPoP JWK thumbprint for token binding.
    pub dpop_jwk_thumbprint: String,
    /// Refresh token value.
    pub refresh_token: String,
    /// Refresh token expiration date in ISO 8601 format.
    pub refresh_token_expires_date: String,
    /// Session creation date in ISO 8601 format.
    pub created_date: String,
    /// Client IP address.
    pub ip_address: String,
    /// Authentication type (e.g., "Legacy", "Passkey").
    pub auth_type: String,
    /// Last used date in ISO 8601 format.
    pub last_used_date: String,
}

/// A legacy (non-OAuth) session.
#[derive(Debug, Clone)]
pub struct LegacySession {
    /// Session creation date in ISO 8601 format.
    pub created_date: String,
    /// Access JWT token.
    pub access_jwt: String,
    /// Refresh JWT token.
    pub refresh_jwt: String,
    /// Client IP address.
    pub ip_address: String,
    /// Client user agent string.
    pub user_agent: String,
    /// Last used date in ISO 8601 format.
    pub last_used_date: String,
}

/// An admin session for the PDS admin interface.
#[derive(Debug, Clone)]
pub struct AdminSession {
    /// Unique session identifier.
    pub session_id: String,
    /// Client IP address.
    pub ip_address: String,
    /// Client user agent string.
    pub user_agent: String,
    /// Session creation date in ISO 8601 format.
    pub created_date: String,
    /// Authentication type.
    pub auth_type: String,
    /// Last used date in ISO 8601 format.
    pub last_used_date: String,
}

/// A WebAuthn passkey credential.
#[derive(Debug, Clone)]
pub struct Passkey {
    /// User-friendly name for the passkey.
    pub name: String,
    /// Creation date in ISO 8601 format.
    pub created_date: String,
    /// WebAuthn credential ID.
    pub credential_id: String,
    /// Public key in JWK format.
    pub public_key: String,
}

/// A WebAuthn passkey challenge.
#[derive(Debug, Clone)]
pub struct PasskeyChallenge {
    /// Challenge creation date in ISO 8601 format.
    pub created_date: String,
    /// Challenge value (base64url encoded).
    pub challenge: String,
}

/// Key for identifying a statistic.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StatisticKey {
    /// Statistic name.
    pub name: String,
    /// Client IP address.
    pub ip_address: String,
    /// Client user agent string.
    pub user_agent: String,
}

/// A statistic record.
#[derive(Debug, Clone)]
pub struct Statistic {
    /// Statistic name.
    pub name: String,
    /// Client IP address.
    pub ip_address: String,
    /// Client user agent string.
    pub user_agent: String,
    /// Current value.
    pub value: i64,
    /// Last update date in ISO 8601 format.
    pub last_updated_date: String,
}

/// A firehose event (AT Protocol event stream frame).
#[derive(Debug, Clone)]
pub struct FirehoseEvent {
    /// Sequence number in the firehose stream.
    pub sequence_number: i64,
    /// Creation date in ISO 8601 format.
    pub created_date: String,
    /// Operation type (1 = message, -1 = error).
    pub header_op: i32,
    /// Event type (e.g., "#commit"). None if op is -1.
    pub header_t: Option<String>,
    /// Full header object in DAG-CBOR format (serialized bytes).
    pub header_dag_cbor_bytes: Vec<u8>,
    /// Full body object in DAG-CBOR format (serialized bytes).
    pub body_dag_cbor_bytes: Vec<u8>,
}

impl FirehoseEvent {
    /// Get the current datetime formatted for database storage.
    pub fn get_new_created_date() -> String {
        format_datetime_for_db(Utc::now())
    }

    /// Get a datetime string for N hours ago.
    pub fn get_created_date_minus_hours(hours: i64) -> String {
        let dt = Utc::now() - chrono::Duration::hours(hours);
        format_datetime_for_db(dt)
    }
}

/// Repository header stored in the database.
#[derive(Debug, Clone)]
pub struct DbRepoHeader {
    /// CID of the repo commit (base32 encoded).
    pub repo_commit_cid: String,
    /// Version number.
    pub version: i32,
}

/// Repository commit stored in the database.
#[derive(Debug, Clone)]
pub struct DbRepoCommit {
    /// Version number.
    pub version: i32,
    /// CID of this commit (base32 encoded).
    pub cid: String,
    /// CID of the root MST node (base32 encoded).
    pub root_mst_node_cid: String,
    /// Revision string (TID).
    pub rev: String,
    /// CID of the previous MST node (base32 encoded), if any.
    pub prev_mst_node_cid: Option<String>,
    /// Signature bytes.
    pub signature: Vec<u8>,
}

/// Repository record stored in the database.
#[derive(Debug, Clone)]
pub struct DbRepoRecord {
    /// Collection name (NSID).
    pub collection: String,
    /// Record key.
    pub rkey: String,
    /// CID of the record (base32 encoded).
    pub cid: String,
    /// DAG-CBOR serialized record data.
    pub dag_cbor_bytes: Vec<u8>,
}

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

/// Format a DateTime for database storage.
///
/// Uses ISO 8601 format with milliseconds: `yyyy-MM-ddTHH:mm:ss.fffZ`
pub fn format_datetime_for_db(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// Get the current datetime formatted for database storage.
pub fn get_current_datetime_for_db() -> String {
    format_datetime_for_db(Utc::now())
}
