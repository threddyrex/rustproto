//! database implementation
//!
//! This module provides SQLite database operations for the PDS,
//! including table creation, configuration storage, and data access.

mod entities;
mod pds_db;
mod space_entities;
mod space_db;
mod space_sync_db;
mod sqlite_db;

pub use entities::*;
pub use space_entities::*;
pub(crate) use space_sync_db::create_sync_tables;
pub use space_sync_db::{SpaceWriter, SyncDelivery};

pub use pds_db::{PdsDb, PdsDbError};
pub use space_db::{
    collect_blob_cids, next_space_rev, space_rev_timestamp_micros, SpaceWrite, SpaceWriteOutcome, SpaceWriteResult, MAX_SPACE_WRITES,
};
pub use sqlite_db::SqliteDb;
