//! The `atproto-space-repo` STAR profile: one repo's records in one space.
//!
//! The metadata is the repo's commit plus `$type`; each pair is a record path
//! (`collection/rkey`) and the record's DRISL bytes, in strict bytewise path
//! order. Blobs are not included. Reading folds every record into an LtHash and
//! checks the result against the commit's `data` once the archive ends.
//!
//! Reading checks that the archive is internally consistent. It does not
//! authenticate the commit: [`super::open_verified_repo_star`] checks it
//! against the response MAC.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::io::{Read, Write};

use super::repo_state::valid_tid;
use super::{format_record_element, LtHash, SpaceCommit};
use crate::repo::{CidV1, DagCborObject, DagCborValue};
use crate::star::{decode_drisl, StarLimits, StarReader, StarWriter};
use crate::uri::{is_valid_did, SpaceUri};

pub const REPO_STAR_TYPE: &str = "atproto-space-repo";
pub const COMMIT_VERSION: u64 = 1;
/// The maximum size of a record's DRISL encoding.
pub const MAX_RECORD_SIZE: u64 = 1024 * 1024;
pub const REPO_STAR_LIMITS: StarLimits = StarLimits {
    max_meta_length: 64 * 1024,
    max_key_length: 4 * 1024,
    max_value_length: MAX_RECORD_SIZE,
};

/// A record ready to write: its path and canonical DRISL bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerializedRecord {
    pub collection: String,
    pub rkey: String,
    pub bytes: Vec<u8>,
}

/// A record read from an archive. `cid` is computed from `bytes`.
#[derive(Debug, Clone)]
pub struct VerifiedRecord {
    pub collection: String,
    pub rkey: String,
    pub cid: CidV1,
    pub record: DagCborObject,
    pub bytes: Vec<u8>,
}

/// Encode a record and compute its CID.
pub fn serialize_record(
    collection: &str,
    rkey: &str,
    record: &DagCborObject,
) -> Result<(SerializedRecord, CidV1), String> {
    if record.value.as_map().is_none() {
        return Err("record must be a map".into());
    }
    let bytes = record.to_bytes().map_err(|e| e.to_string())?;
    let cid = CidV1::compute_cid_for_dag_cbor_bytes(&bytes).map_err(|e| e.to_string())?;
    let serialized = SerializedRecord {
        collection: collection.to_string(),
        rkey: rkey.to_string(),
        bytes,
    };
    Ok((serialized, cid))
}

/// Split a record path into collection and record key.
pub fn parse_record_path(path: &str) -> Result<(&str, &str), String> {
    let mut parts = path.split('/');
    let (Some(collection), Some(rkey), None) = (parts.next(), parts.next(), parts.next()) else {
        return Err(format!("invalid record path: {path}"));
    };
    if !SpaceUri::is_valid_nsid(collection) {
        return Err(format!("invalid NSID in record path: {path}"));
    }
    if !SpaceUri::is_valid_skey(rkey) {
        return Err(format!("invalid record key in record path: {path}"));
    }
    Ok((collection, rkey))
}

/// Write a repo as a STAR archive. Records must be in strict path order.
pub fn write_repo_star<W, I>(writer: W, commit: &SpaceCommit, records: I) -> Result<W, String>
where
    W: Write,
    I: IntoIterator,
    I::Item: Borrow<SerializedRecord>,
{
    let mut meta = commit.to_dag_cbor()?;
    if let DagCborValue::Map(map) = &mut meta.value {
        map.insert("$type".into(), DagCborObject::new_text(REPO_STAR_TYPE.into()));
    }
    let mut star = StarWriter::new(writer, &meta).map_err(|e| e.to_string())?;
    let mut prev_key: Option<String> = None;
    for record in records {
        let record = record.borrow();
        let path = format!("{}/{}", record.collection, record.rkey);
        parse_record_path(&path)?;
        if prev_key.as_ref().is_some_and(|prev| path.as_bytes() <= prev.as_bytes()) {
            return Err(format!("records out of order at {path}"));
        }
        if path.len() as u64 > REPO_STAR_LIMITS.max_key_length {
            return Err(format!("record path too long: {path}"));
        }
        if record.bytes.len() as u64 > MAX_RECORD_SIZE {
            return Err(format!("record too large at {path}"));
        }
        star.write_pair(path.as_bytes(), &record.bytes)
            .map_err(|e| e.to_string())?;
        prev_key = Some(path);
    }
    star.finish().map_err(|e| e.to_string())
}

/// Streaming reader for a repo archive.
///
/// Records are yielded as they are read, but only reaching the end without an
/// error shows that the archive held exactly the committed records. Consume
/// every record (or use [`read_repo_star`]) before trusting any of them.
pub struct RepoStarReader<R: Read> {
    star: StarReader<R>,
    commit: SpaceCommit,
    hash: LtHash,
    prev_key: Option<Vec<u8>>,
    failed: bool,
}

impl<R: Read> RepoStarReader<R> {
    /// Read the commit without checking which repo or space it is for. Suits a
    /// host importing an account's own repo.
    pub fn open(reader: R) -> Result<Self, String> {
        let star = StarReader::open(reader, REPO_STAR_LIMITS).map_err(|e| e.to_string())?;
        let commit = parse_meta(star.meta())?;
        Ok(Self {
            star,
            commit,
            hash: LtHash::new(),
            prev_key: None,
            failed: false,
        })
    }

    /// Read the commit and require it to describe the requested repo and space.
    /// This binds the archive to the request but does not authenticate it.
    pub fn open_for_request(reader: R, repo: &str, space: &str) -> Result<Self, String> {
        let archive = Self::open(reader)?;
        archive.commit.validate(repo, space)?;
        Ok(archive)
    }

    pub fn commit(&self) -> &SpaceCommit {
        &self.commit
    }

    /// Read the next record, or `None` once the archive has ended and its
    /// records match the commit.
    pub fn next_record(&mut self) -> Result<Option<VerifiedRecord>, String> {
        if self.failed {
            return Err("repo archive already failed to read".into());
        }
        let result = self.read_record();
        self.failed = result.is_err();
        result
    }

    fn read_record(&mut self) -> Result<Option<VerifiedRecord>, String> {
        let Some(pair) = self.star.next_pair().map_err(|e| e.to_string())? else {
            if self.hash.digest() != self.commit.data {
                return Err("records do not match the commit data".into());
            }
            return Ok(None);
        };
        let path = String::from_utf8(pair.key)
            .map_err(|e| format!("invalid record path: {}", String::from_utf8_lossy(e.as_bytes())))?;
        let (collection, rkey) = parse_record_path(&path)?;
        if self.prev_key.as_deref().is_some_and(|prev| path.as_bytes() <= prev) {
            return Err(format!("records out of order at {path}"));
        }
        let record = decode_drisl(&pair.value)
            .map_err(|e| format!("invalid record cbor at {path}: {e}"))?;
        if record.value.as_map().is_none() {
            return Err(format!("invalid record at {path}"));
        }
        let cid = CidV1::compute_cid_for_dag_cbor_bytes(&pair.value).map_err(|e| e.to_string())?;
        self.hash.add(&format_record_element(collection, rkey, cid.get_base32()));
        let verified = VerifiedRecord {
            collection: collection.to_string(),
            rkey: rkey.to_string(),
            cid,
            record,
            bytes: pair.value,
        };
        self.prev_key = Some(path.into_bytes());
        Ok(Some(verified))
    }
}

impl<R: Read> Iterator for RepoStarReader<R> {
    type Item = Result<VerifiedRecord, String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        self.next_record().transpose()
    }
}

/// Read a whole repo archive, checking its records against its commit.
pub fn read_repo_star<R: Read>(reader: R) -> Result<(SpaceCommit, Vec<VerifiedRecord>), String> {
    let mut archive = RepoStarReader::open(reader)?;
    let mut records = Vec::new();
    while let Some(record) = archive.next_record()? {
        records.push(record);
    }
    Ok((archive.commit, records))
}

// Lexicon objects are open, so unknown metadata fields are ignored.
fn parse_meta(meta: &DagCborObject) -> Result<SpaceCommit, String> {
    let invalid = |reason: &str| format!("invalid repo metadata: {reason}");
    let map: &HashMap<String, DagCborObject> = meta.value.as_map().ok_or_else(|| invalid("not a map"))?;
    let text = |key: &str| {
        map.get(key)
            .and_then(|v| v.value.as_string())
            .ok_or_else(|| invalid(&format!("{key} must be a string")))
    };
    if text("$type")? != REPO_STAR_TYPE {
        return Err(invalid(&format!("$type must be {REPO_STAR_TYPE}")));
    }
    let ver = map
        .get("ver")
        .and_then(|v| v.value.as_int())
        .ok_or_else(|| invalid("ver must be an integer"))?;
    let repo = text("repo")?;
    if !is_valid_did(repo) {
        return Err(invalid("repo must be a DID"));
    }
    let space = text("space")?;
    if SpaceUri::from_string(space).is_none() {
        return Err(invalid("space must be a space reference"));
    }
    let rev = text("rev")?;
    if !valid_tid(rev) {
        return Err(invalid("rev must be a TID"));
    }
    let data = map
        .get("data")
        .and_then(|v| v.value.as_bytes())
        .ok_or_else(|| invalid("data must be bytes"))?;
    let data: [u8; 32] = data
        .as_slice()
        .try_into()
        .map_err(|_| invalid("data must be 32 bytes"))?;
    if ver != COMMIT_VERSION as i64 {
        return Err(format!("unsupported commit version: {ver}"));
    }
    Ok(SpaceCommit {
        ver: COMMIT_VERSION,
        repo: repo.to_string(),
        space: space.to_string(),
        rev: rev.to_string(),
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::star::write_star;

    const SPACE: &str = "at:space/did:example:space/app.bsky.group/test";
    const REPO: &str = "did:example:alice";
    const REV: &str = "3kbcq3p7ad42b";

    fn map(entries: &[(&str, DagCborObject)]) -> DagCborObject {
        DagCborObject::new_map(
            entries
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    fn text(s: &str) -> DagCborObject {
        DagCborObject::new_text(s.into())
    }

    // In path order: likes sort before posts.
    fn records() -> Vec<(SerializedRecord, CidV1)> {
        [
            ("app.bsky.feed.like", "3kbcq3p7ad403", "subject", "at://x"),
            ("app.bsky.feed.post", "3kbcq3p7ad401", "text", "hello"),
            ("app.bsky.feed.post", "3kbcq3p7ad402", "text", "world"),
        ]
        .into_iter()
        .map(|(c, r, k, v)| serialize_record(c, r, &map(&[(k, text(v))])).unwrap())
        .collect()
    }

    fn commit_for(records: &[(SerializedRecord, CidV1)]) -> SpaceCommit {
        let mut hash = LtHash::new();
        for (r, cid) in records {
            hash.add(&format_record_element(&r.collection, &r.rkey, cid.get_base32()));
        }
        SpaceCommit {
            ver: 1,
            repo: REPO.into(),
            space: SPACE.into(),
            rev: REV.into(),
            data: hash.digest(),
        }
    }

    fn pairs() -> Vec<(Vec<u8>, Vec<u8>)> {
        records()
            .into_iter()
            .map(|(r, _)| (format!("{}/{}", r.collection, r.rkey).into_bytes(), r.bytes))
            .collect()
    }

    // An archive written as given, for what write_repo_star refuses to write.
    fn raw_star(pairs: &[(Vec<u8>, Vec<u8>)], overrides: &[(&str, DagCborObject)]) -> Vec<u8> {
        let mut meta = commit_for(&records()).to_dag_cbor().unwrap();
        let DagCborValue::Map(m) = &mut meta.value else { unreachable!() };
        m.insert("$type".into(), text(REPO_STAR_TYPE));
        for (k, v) in overrides {
            m.insert(k.to_string(), v.clone());
        }
        write_star(&meta, pairs.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))).unwrap()
    }

    fn read_err(bytes: &[u8]) -> String {
        read_repo_star(bytes).unwrap_err()
    }

    #[test]
    fn round_trips_commit_and_records() {
        let records = records();
        let commit = commit_for(&records);
        let star = write_repo_star(Vec::new(), &commit, records.iter().map(|(r, _)| r)).unwrap();

        let (read_commit, read) = read_repo_star(star.as_slice()).unwrap();
        assert_eq!(read_commit, commit);
        assert_eq!(read.len(), 3);
        for (got, (want, cid)) in read.iter().zip(&records) {
            assert_eq!(got.collection, want.collection);
            assert_eq!(got.rkey, want.rkey);
            assert_eq!(got.bytes, want.bytes);
            assert_eq!(got.cid.get_base32(), cid.get_base32());
        }

        assert!(RepoStarReader::open_for_request(star.as_slice(), REPO, SPACE).is_ok());
        let other = "at:space/did:example:space/app.bsky.group/other";
        assert!(RepoStarReader::open_for_request(star.as_slice(), REPO, other).is_err());
        assert!(RepoStarReader::open_for_request(star.as_slice(), "did:example:bob", SPACE).is_err());
    }

    #[test]
    fn reads_an_empty_repo() {
        let commit = commit_for(&[]);
        let star = write_repo_star(Vec::new(), &commit, Vec::<SerializedRecord>::new()).unwrap();
        let (read_commit, read) = read_repo_star(star.as_slice()).unwrap();
        assert_eq!(read_commit, commit);
        assert!(read.is_empty());
    }

    #[test]
    fn rejects_bad_metadata() {
        let p = pairs();
        let other_type = raw_star(&p, &[("$type", text("atproto-space-meta"))]);
        assert!(read_err(&other_type).contains("invalid repo metadata"));
        let bad_rev = raw_star(&p, &[("rev", text("not-a-tid"))]);
        assert!(read_err(&bad_rev).contains("invalid repo metadata"));
        let ver2 = raw_star(&p, &[("ver", DagCborObject::new_unsigned_int(2))]);
        assert!(read_err(&ver2).contains("unsupported commit version: 2"));
        // Unknown fields are allowed.
        let extra = raw_star(&p, &[("extra", text("x"))]);
        assert!(read_repo_star(extra.as_slice()).is_ok());
    }

    #[test]
    fn rejects_bad_records() {
        let p = pairs();
        let extra_value = map(&[("text", text("extra"))]).to_bytes().unwrap();
        let changed = map(&[("subject", text("at://y"))]).to_bytes().unwrap();
        let like = |v: Vec<u8>| (p[0].0.clone(), v);
        let cases: Vec<(Vec<(Vec<u8>, Vec<u8>)>, &str)> = vec![
            (p[..2].to_vec(), "records do not match the commit data"),
            (
                [p.clone(), vec![(b"app.bsky.feed.post/3kbcq3p7ad404".to_vec(), extra_value)]].concat(),
                "records do not match the commit data",
            ),
            (
                [vec![like(changed)], p[1..].to_vec()].concat(),
                "records do not match the commit data",
            ),
            (vec![p[1].clone(), p[0].clone(), p[2].clone()], "records out of order at app.bsky.feed.like"),
            ([vec![p[0].clone()], p.clone()].concat(), "records out of order at app.bsky.feed.like"),
            (vec![(b"not-a-path".to_vec(), vec![0xa0])], "invalid record path: not-a-path"),
            (vec![(vec![0xff], vec![0xa0])], "invalid record path"),
            (vec![like(vec![0xa1])], "invalid record cbor at app.bsky.feed.like"),
            (vec![like(text("hello").to_bytes().unwrap())], "invalid record at app.bsky.feed.like"),
        ];
        for (pairs, message) in cases {
            let err = read_err(&raw_star(&pairs, &[]));
            assert!(err.contains(message), "{err} should contain {message}");
        }
    }

    #[test]
    fn enforces_profile_limits() {
        let filler = text(&"x".repeat(64 * 1024));
        let big_meta = raw_star(&[], &[("filler", filler)]);
        assert!(read_err(&big_meta).contains("exceeds limit of 65536"));

        let long_key = format!("app.bsky.feed.post/{}", "x".repeat(4 * 1024)).into_bytes();
        let big_key = raw_star(&[(long_key, vec![0xa0])], &[]);
        assert!(read_err(&big_key).contains("exceeds limit of 4096"));

        // Cut off after the value's length: the length alone must reject it.
        let value = vec![0u8; MAX_RECORD_SIZE as usize + 1];
        let star = raw_star(&[(pairs()[0].0.clone(), value.clone())], &[]);
        let truncated = &star[..star.len() - value.len() - 1];
        assert!(read_err(truncated).contains("exceeds limit of 1048576"));
    }

    #[test]
    fn writer_rejects_out_of_order_or_invalid_records() {
        let records = records();
        let commit = commit_for(&records);
        let reversed: Vec<_> = records.iter().rev().map(|(r, _)| r).collect();
        let err = write_repo_star(Vec::new(), &commit, reversed).unwrap_err();
        assert!(err.contains("records out of order"), "{err}");

        let bad = SerializedRecord {
            collection: "not-an-nsid".into(),
            rkey: "x".into(),
            bytes: vec![0xa0],
        };
        assert!(write_repo_star(Vec::new(), &commit, [bad]).is_err());
    }

    #[test]
    fn fails_closed_after_an_error() {
        let star = raw_star(&[(b"bad".to_vec(), vec![0xa0])], &[]);
        let mut reader = RepoStarReader::open(star.as_slice()).unwrap();
        assert!(reader.next_record().is_err());
        assert!(reader.next_record().is_err());
        assert!(reader.next().is_none());
    }
}
