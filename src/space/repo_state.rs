//! Pure space-repository state and canonical DAG-CBOR adapters.

use std::collections::HashMap;

use super::{format_record_element, LtHash};
use crate::repo::{CidV1, DagCborObject, DagCborValue};
use crate::uri::{is_valid_did, SpaceUri};

pub(super) fn valid_tid(rev: &str) -> bool {
    let b = rev.as_bytes();
    b.len() == 13
        && b"234567abcdefghij".contains(&b[0])
        && b.iter()
            .all(|c| b"234567abcdefghijklmnopqrstuvwxyz".contains(c))
}

// Restrict the existing general-purpose decoder to small, flat protocol maps.
// Re-encoding afterwards also rejects non-canonical key order and lengths.
fn decode_flat_map(bytes: &[u8]) -> Result<DagCborObject, String> {
    if bytes.len() > 8192 || bytes.first() != Some(&0xa5) {
        return Err("invalid CBOR map".into());
    }
    fn item(bytes: &[u8], pos: &mut usize, key: bool) -> Result<(), String> {
        let first = *bytes.get(*pos).ok_or("truncated CBOR")?;
        *pos += 1;
        if !key && matches!(first, 0xf6 | 0x00..=0x17) {
            return Ok(());
        }
        if !key && first == 0xd8 {
            if bytes.get(*pos..*pos + 3) != Some(&[0x2a, 0x58, 0x25]) {
                return Err("invalid CID tag".into());
            }
            *pos += 3;
            let end = pos.checked_add(37).ok_or("invalid link length")?;
            let link = bytes.get(*pos..end).ok_or("truncated CID")?;
            if link[0] != 0 || link[1..5] != [1, 0x71, 0x12, 32] {
                return Err("invalid CID link".into());
            }
            *pos = end;
            return Ok(());
        }
        let major = first >> 5;
        if (key && major != 3) || (!key && major != 2 && major != 3) {
            return Err("invalid CBOR value".into());
        }
        let additional = first & 31;
        let len = match additional {
            0..=23 => additional as usize,
            24 => {
                let n = *bytes.get(*pos).ok_or("truncated CBOR length")? as usize;
                *pos += 1;
                n
            }
            25 => {
                let slice = bytes.get(*pos..*pos + 2).ok_or("truncated CBOR length")?;
                *pos += 2;
                u16::from_be_bytes([slice[0], slice[1]]) as usize
            }
            _ => return Err("invalid CBOR length".into()),
        };
        *pos = pos
            .checked_add(len)
            .filter(|end| *end <= bytes.len())
            .ok_or("truncated CBOR value")?;
        Ok(())
    }
    let mut pos = 1;
    for _ in 0..5 {
        item(bytes, &mut pos, true)?;
        item(bytes, &mut pos, false)?;
    }
    if pos != bytes.len() {
        return Err("trailing CBOR".into());
    }
    let object = DagCborObject::from_bytes(bytes).map_err(|e| e.to_string())?;
    if object.to_bytes().map_err(|e| e.to_string())? != bytes {
        return Err("non-canonical CBOR".into());
    }
    Ok(object)
}

// Space records are DAG-CBOR CIDv1/sha2-256 links, in canonical lower-case base32.
pub(super) fn valid_cid(cid: &str) -> bool {
    if cid.len() != 59
        || !cid
            .bytes()
            .all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b))
    {
        return false;
    }
    let Ok(parsed) = CidV1::from_base32(cid) else {
        return false;
    };
    parsed.all_bytes.len() == 36
        && parsed.all_bytes[..4] == [1, 0x71, 0x12, 32]
        && format!(
            "b{}",
            crate::repo::Base32Encoding::bytes_to_base32(&parsed.all_bytes)
        ) == cid
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceCommit {
    pub ver: u64,
    pub repo: String,
    pub space: String,
    pub rev: String,
    pub data: [u8; 32],
}

impl SpaceCommit {
    pub fn from_bytes(bytes: &[u8], repo: &str, space: &str) -> Result<Self, String> {
        Self::from_dag_cbor(&decode_flat_map(bytes)?, repo, space)
    }
    /// Validate structure and bind the commit to the requested repository and space.
    /// This does not authenticate the commit.
    pub fn validate(&self, repo: &str, space: &str) -> Result<(), String> {
        if self.ver != 1 {
            return Err("unsupported commit version".into());
        }
        if !is_valid_did(&self.repo)
            || SpaceUri::from_string(&self.space).is_none()
            || !valid_tid(&self.rev)
        {
            return Err("invalid commit identifiers".into());
        }
        if self.repo != repo || self.space != space {
            return Err("commit repo or space mismatch".into());
        }
        Ok(())
    }

    pub fn to_dag_cbor(&self) -> Result<DagCborObject, String> {
        self.validate(&self.repo, &self.space)?;
        Ok(DagCborObject::new_map(HashMap::from([
            ("ver".into(), DagCborObject::new_unsigned_int(1)),
            ("repo".into(), DagCborObject::new_text(self.repo.clone())),
            ("space".into(), DagCborObject::new_text(self.space.clone())),
            ("rev".into(), DagCborObject::new_text(self.rev.clone())),
            (
                "data".into(),
                DagCborObject::new_byte_string(self.data.to_vec()),
            ),
        ])))
    }

    pub fn from_dag_cbor(object: &DagCborObject, repo: &str, space: &str) -> Result<Self, String> {
        let map = object.value.as_map().ok_or("commit must be a map")?;
        if map.len() != 5 {
            return Err("unexpected commit fields".into());
        }
        let text = |key: &str| {
            map.get(key)
                .and_then(|v| v.value.as_string())
                .map(str::to_owned)
                .ok_or_else(|| format!("invalid {key}"))
        };
        let ver = match map.get("ver").map(|v| &v.value) {
            Some(DagCborValue::UnsignedInt(v)) if *v >= 0 => *v as u64,
            _ => return Err("invalid ver".into()),
        };
        let data = map
            .get("data")
            .and_then(|v| v.value.as_bytes())
            .ok_or("invalid data")?
            .as_slice()
            .try_into()
            .map_err(|_| "data must be 32 bytes")?;
        let commit = Self {
            ver,
            repo: text("repo")?,
            space: text("space")?,
            rev: text("rev")?,
            data,
        };
        commit.validate(repo, space)?;
        Ok(commit)
    }
}

/// One record transition. `prev` is absent for creation, `cid` for deletion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoOp {
    pub rev: String,
    pub collection: String,
    pub rkey: String,
    pub cid: Option<String>,
    pub prev: Option<String>,
}

impl RepoOp {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        Self::from_dag_cbor(&decode_flat_map(bytes)?)
    }
    fn validate(&self) -> Result<(), String> {
        if !valid_tid(&self.rev)
            || !SpaceUri::is_valid_nsid(&self.collection)
            || !SpaceUri::is_valid_skey(&self.rkey)
            || self.cid.as_deref().is_some_and(|c| !valid_cid(c))
            || self.prev.as_deref().is_some_and(|c| !valid_cid(c))
            || (self.cid.is_none() && self.prev.is_none())
        {
            return Err("invalid operation".into());
        }
        Ok(())
    }

    pub fn to_dag_cbor(&self) -> Result<DagCborObject, String> {
        self.validate()?;
        let link = |cid: &Option<String>| -> Result<DagCborObject, String> {
            match cid {
                Some(cid) => Ok(DagCborObject::new_cid(CidV1::from_base32(cid)?)),
                None => Ok(DagCborObject::new_null()),
            }
        };
        Ok(DagCborObject::new_map(HashMap::from([
            ("rev".into(), DagCborObject::new_text(self.rev.clone())),
            (
                "collection".into(),
                DagCborObject::new_text(self.collection.clone()),
            ),
            ("rkey".into(), DagCborObject::new_text(self.rkey.clone())),
            ("cid".into(), link(&self.cid)?),
            ("prev".into(), link(&self.prev)?),
        ])))
    }

    pub fn from_dag_cbor(object: &DagCborObject) -> Result<Self, String> {
        let map = object.value.as_map().ok_or("operation must be a map")?;
        if map.len() != 5 {
            return Err("unexpected operation fields".into());
        }
        let text = |key: &str| {
            map.get(key)
                .and_then(|v| v.value.as_string())
                .map(str::to_owned)
                .ok_or_else(|| format!("invalid {key}"))
        };
        let link = |key: &str| -> Result<Option<String>, String> {
            match map.get(key).map(|v| &v.value) {
                Some(DagCborValue::Null) => Ok(None),
                Some(DagCborValue::Cid(cid)) => {
                    let mut encoded = Vec::new();
                    cid.write_cid(&mut encoded).map_err(|e| e.to_string())?;
                    if encoded != cid.all_bytes
                        || !valid_cid(&cid.base32)
                        || format!(
                            "b{}",
                            crate::repo::Base32Encoding::bytes_to_base32(&encoded)
                        ) != cid.base32
                    {
                        return Err("invalid CID link".into());
                    }
                    Ok(Some(cid.base32.clone()))
                }
                _ => Err(format!("invalid {key}")),
            }
        };
        let op = Self {
            rev: text("rev")?,
            collection: text("collection")?,
            rkey: text("rkey")?,
            cid: link("cid")?,
            prev: link("prev")?,
        };
        op.validate()?;
        Ok(op)
    }
}

/// Owns the record set so duplicate creates and stale updates cannot corrupt LtHash.
#[derive(Debug, Clone, Default)]
pub struct SpaceRepoState {
    records: HashMap<(String, String), String>,
    hash: LtHash,
}

#[cfg(test)]
mod tests {
    use super::*;

    const REPO: &str = "did:web:author.example";
    const SPACE: &str = "at:space/did:web:space.example/com.example.group/self";
    const REV: &str = "3jzfcijpj2z2a";

    fn op(key: &str, cid: Option<&str>, prev: Option<&str>) -> RepoOp {
        RepoOp {
            rev: REV.into(),
            collection: "com.example.post".into(),
            rkey: key.into(),
            cid: cid.map(str::to_owned),
            prev: prev.map(str::to_owned),
        }
    }

    #[test]
    fn transitions_equal_full_recomputation() {
        let a = CidV1::compute_cid_for_dag_cbor_bytes(b"one")
            .unwrap()
            .base32;
        let b = CidV1::compute_cid_for_dag_cbor_bytes(b"two")
            .unwrap()
            .base32;
        let c = CidV1::compute_cid_for_dag_cbor_bytes(b"three")
            .unwrap()
            .base32;
        let mut state = SpaceRepoState::new();
        state.apply(&op("one", Some(&a), None)).unwrap();
        state.apply(&op("two", Some(&b), None)).unwrap();
        assert!(state.apply(&op("one", Some(&a), None)).is_err());
        assert!(state.apply(&op("one", Some(&b), Some(&b))).is_err());
        state.apply(&op("one", Some(&c), Some(&a))).unwrap();
        state.apply(&op("two", None, Some(&b))).unwrap();
        let mut recomputed = SpaceRepoState::new();
        recomputed.apply(&op("one", Some(&c), None)).unwrap();
        let commit = state.commit(REPO, SPACE, REV).unwrap();
        assert_eq!(
            commit.data,
            recomputed.commit(REPO, SPACE, REV).unwrap().data
        );
        let mut full = LtHash::new();
        full.add(&format_record_element("com.example.post", "one", &c));
        assert_eq!(commit.data, full.digest());
        assert!(recomputed.matches(&commit, REPO, SPACE).unwrap());
        assert!(recomputed.matches(&commit, "did:plc:other", SPACE).is_err());
        assert!(recomputed
            .matches(
                &commit,
                REPO,
                "at:space/did:plc:other/com.example.group/self"
            )
            .is_err());
        let mut wrong = commit.clone();
        wrong.ver = 2;
        assert!(recomputed.matches(&wrong, REPO, SPACE).is_err());
    }

    #[test]
    fn cbor_commit_bytes_and_operation_links() {
        let commit = SpaceRepoState::new().commit(REPO, SPACE, REV).unwrap();
        let object = commit.to_dag_cbor().unwrap();
        let bytes = object.to_bytes().unwrap();
        let mut expected = b"\xa5\x63rev\x6d3jzfcijpj2z2a\x63ver\x01\x64data\x58\x20".to_vec();
        expected.extend_from_slice(&[
            0xe5, 0xa0, 0x0a, 0xa9, 0x99, 0x1a, 0xc8, 0xa5, 0xee, 0x31, 0x09, 0x84, 0x4d, 0x84,
            0xa5, 0x55, 0x83, 0xbd, 0x20, 0x57, 0x2a, 0xd3, 0xff, 0xcd, 0x42, 0x79, 0x2f, 0x3c,
            0x36, 0xb1, 0x83, 0xad,
        ]);
        expected.extend_from_slice(b"\x64repo\x76did:web:author.example\x65space\x78\x35at:space/did:web:space.example/com.example.group/self");
        assert_eq!(bytes, expected);
        assert_eq!(
            SpaceCommit::from_bytes(&bytes, REPO, SPACE).unwrap(),
            commit
        );
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(SpaceCommit::from_bytes(&extra, REPO, SPACE).is_err());
        let mut noncanonical = bytes.clone();
        noncanonical.splice(1..2, [0x78, 3]);
        assert!(SpaceCommit::from_bytes(&noncanonical, REPO, SPACE).is_err());
        let cid = CidV1::compute_cid_for_dag_cbor_bytes(b"one")
            .unwrap()
            .base32;
        let operation = op("one", Some(&cid), None);
        let encoded = operation.to_dag_cbor().unwrap().to_bytes().unwrap();
        assert!(encoded.windows(4).any(|w| w == [0xd8, 0x2a, 0x58, 0x25]));
        assert_eq!(RepoOp::from_bytes(&encoded).unwrap(), operation);
        let mut bad_link = encoded.clone();
        let offset = bad_link
            .windows(4)
            .position(|w| w == [0xd8, 0x2a, 0x58, 0x25])
            .unwrap();
        bad_link[offset + 4] = 1;
        assert!(RepoOp::from_bytes(&bad_link).is_err());
        assert!(op("one", Some(&(cid + "a")), None).to_dag_cbor().is_err());
        let mut fields = object.value.as_map().unwrap().clone();
        fields.insert("data".into(), DagCborObject::new_byte_string(vec![0; 31]));
        assert!(SpaceCommit::from_dag_cbor(&DagCborObject::new_map(fields), REPO, SPACE).is_err());
    }
}

impl SpaceRepoState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, op: &RepoOp) -> Result<(), String> {
        op.validate()?;
        let key = (op.collection.clone(), op.rkey.clone());
        if self.records.get(&key).map(String::as_str) != op.prev.as_deref() {
            return Err("operation prev does not match current record".into());
        }
        if let Some(prev) = &op.prev {
            self.hash
                .remove(&format_record_element(&op.collection, &op.rkey, prev));
        }
        if let Some(cid) = &op.cid {
            self.hash
                .add(&format_record_element(&op.collection, &op.rkey, cid));
            self.records.insert(key, cid.clone());
        } else {
            self.records.remove(&key);
        }
        Ok(())
    }

    pub fn commit(&self, repo: &str, space: &str, rev: &str) -> Result<SpaceCommit, String> {
        let commit = SpaceCommit {
            ver: 1,
            repo: repo.into(),
            space: space.into(),
            rev: rev.into(),
            data: self.hash.digest(),
        };
        commit.validate(repo, space)?;
        Ok(commit)
    }

    pub fn matches(&self, commit: &SpaceCommit, repo: &str, space: &str) -> Result<bool, String> {
        commit.validate(repo, space)?;
        Ok(self.hash.digest() == commit.data)
    }
}
