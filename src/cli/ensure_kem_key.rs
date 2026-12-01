use std::collections::HashMap;

use crate::cli::get_arg;
use crate::pds::db::PdsDb;
use crate::pds::kem_key::ensure_kem_key;

pub fn cmd_ensure_kem_key(args: &HashMap<String, String>) -> Result<(), String> {
    let data_dir = get_arg(args, "datadir")
        .filter(|dir| !dir.is_empty())
        .ok_or("Usage: rustproto /command EnsureKemKey /dataDir <path>")?;
    let db = PdsDb::connect_from_data_dir(data_dir)
        .map_err(|e| format!("Failed to connect to PDS database: {e}"))?;
    let public_key =
        ensure_kem_key(&db).map_err(|e| format!("Failed to provision KEM key: {e}"))?;
    println!("atproto_kem: {public_key}");
    Ok(())
}
