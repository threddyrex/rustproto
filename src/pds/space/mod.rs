//! Support for atproto spaces
//!


mod apply_writes;
mod authorize_space_sync;
mod clear_records;
mod client_attestation;
mod space_lifecycle;
mod create_space;
mod create_space_record;
mod delete_space_record;
mod get_delegation_token;
mod get_latest_commit;
mod get_space;
mod get_space_blob;
mod get_space_repo;
mod get_space_repo_record;
mod issuer_key;
mod list_repo_ops;
mod list_space_blobs;
mod list_space_records;
mod managed_policy;
mod members;
mod put_space_record;
mod register_notify;
mod repo_common;
mod safe_fetch;
mod sync_read_auth;
mod sync_revocation;
mod unregister_notify;
mod writer_sync;
mod sync_notifications;

pub(crate) use sync_revocation::is_revoked as is_space_credential_revoked;
pub use apply_writes::apply_writes;
pub use authorize_space_sync::authorize_space_sync;
pub use clear_records::clear_records;
pub use space_lifecycle::{create_current_space, get_current_space, update_current_space};
pub use create_space::create_space;
pub use create_space_record::create_space_record;
pub use delete_space_record::delete_space_record;
pub use get_delegation_token::get_delegation_token;
pub use get_latest_commit::get_latest_commit;
pub use get_space::get_space;
pub use get_space_blob::get_space_blob;
pub use get_space_repo::get_space_repo;
pub use get_space_repo_record::get_space_repo_record;
pub use list_repo_ops::list_repo_ops;
pub use list_space_blobs::list_space_blobs;
pub use list_space_records::list_space_records;
pub use members::{list_members, put_members, remove_members};
pub use put_space_record::put_space_record;
pub use sync_revocation::notify_credentials_revoked;
pub use register_notify::register_notify;
pub use unregister_notify::unregister_notify;
pub use writer_sync::{delete_current_space, list_writers, notify_repo_update, remove_writer};
pub(super) use sync_notifications::run_sync_notifications;


use std::sync::Arc;

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;

use crate::pds::server::PdsState;


/// Error body returned by space XRPC endpoints when the feature is unavailable.
#[derive(Serialize)]
struct SpaceFeatureError {
    error: String,
    message: String,
}

/// Check if the spaces feature is enabled in the PDS configuration.
///
/// Spaces are enabled if the `FeatureEnabled_Spaces` config property is set to
/// true. Defaults to `false` when the property is unset.
pub fn is_spaces_enabled(state: &Arc<PdsState>) -> bool {
    state
        .db
        .get_config_property_bool("FeatureEnabled_Spaces")
        .unwrap_or(false)
}

/// Standard error response returned by space XRPC endpoints when the spaces
/// feature is disabled.
pub fn spaces_disabled_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(SpaceFeatureError {
            error: "SpacesDisabled".to_string(),
            message: "The spaces feature is not enabled on this PDS.".to_string(),
        }),
    )
        .into_response()
}
