//! (offline) inspect a STAR archive file: print its metadata, then its contents
//! according to the metadata's $type (space repo, space meta, or generic pairs).
use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;

use super::hex_encode;
use crate::cli::get_arg;
use crate::log::logger;
use crate::space::{
    read_space_meta_star, RepoStarReader, REPO_STAR_TYPE, SPACE_META_STAR_TYPE,
};
use crate::star::{decode_drisl, StarLimits, StarReader};

/// Inspect a local STAR archive. This checks structure and digests only; it
/// does not authenticate the archive.
pub fn cmd_inspect_star(args: &HashMap<String, String>) {
    let log = logger();
    let Some(path) = get_arg(args, "starFile") else {
        log.error("Missing required argument: /starFile");
        return;
    };
    let open = || File::open(path).map(BufReader::new).map_err(|e| format!("Failed to open {path}: {e}"));

    let result = open().and_then(|file| {
        let star = StarReader::open(file, StarLimits::default()).map_err(|e| e.to_string())?;
        log.info(&format!("$type: {}", star.meta_type()));
        log.info(&format!("metadata: {}", star.meta().to_json_string()));
        match star.meta_type() {
            REPO_STAR_TYPE => inspect_repo(open()?),
            SPACE_META_STAR_TYPE => inspect_space_meta(open()?),
            _ => inspect_pairs(star),
        }
    });
    match result {
        Ok(()) => log.info("Archive is well formed (not authenticated: nothing here proves who wrote it)"),
        Err(e) => log.error(&format!("Invalid archive: {e}")),
    }
}

fn inspect_repo(file: BufReader<File>) -> Result<(), String> {
    let log = logger();
    let mut reader = RepoStarReader::open(file)?;
    let commit = reader.commit();
    log.info(&format!(
        "commit: repo={} space={} rev={} data={}",
        commit.repo,
        commit.space,
        commit.rev,
        hex_encode(&commit.data)
    ));
    let mut count = 0;
    while let Some(record) = reader.next_record()? {
        count += 1;
        log.info(&format!(
            "{}/{} {} {}",
            record.collection,
            record.rkey,
            record.cid.get_base32(),
            record.record.to_json_string()
        ));
    }
    log.info(&format!("{count} records; their digest matches the commit data"));
    Ok(())
}

fn inspect_space_meta(file: BufReader<File>) -> Result<(), String> {
    let log = logger();
    let archive = read_space_meta_star(file)?;
    log.info(&format!("space: {}", archive.space));
    log.info(&format!("policy: {}", archive.policy.to_json_string()));
    for entry in &archive.policy_state {
        log.info(&format!("policy state {}: {}", entry.key, entry.value.to_json_string()));
    }
    for writer in &archive.writers {
        log.info(&format!(
            "writer {}: repoRev={} spaceRev={} data={}",
            writer.did,
            writer.repo_rev,
            writer.space_rev,
            hex_encode(&writer.data)
        ));
    }
    Ok(())
}

fn inspect_pairs(mut star: StarReader<BufReader<File>>) -> Result<(), String> {
    let log = logger();
    let mut count = 0;
    while let Some(pair) = star.next_pair().map_err(|e| e.to_string())? {
        count += 1;
        let key = match std::str::from_utf8(&pair.key) {
            Ok(key) => format!("{key:?}"),
            Err(_) => format!("0x{}", hex_encode(&pair.key)),
        };
        let value = match decode_drisl(&pair.value) {
            Ok(value) => value.to_json_string(),
            Err(_) => format!("0x{}", hex_encode(&pair.value)),
        };
        log.info(&format!("{key} ({} bytes): {value}", pair.value.len()));
    }
    log.info(&format!("{count} pairs"));
    Ok(())
}
