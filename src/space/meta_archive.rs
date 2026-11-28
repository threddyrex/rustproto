//! The `atproto-space-meta` STAR profile: a space authority's host-side state
//! for one space, carried between hosts when the authority's account migrates.
//!
//! After the metadata come three sections, in this order, each in strict
//! bytewise key order:
//!
//! 1. `policy`: the space's policy object.
//! 2. Policy state: anything else the policy keeps (e.g. a member list), keyed
//!    like record paths (`{nsid}/{rkey}`), with values the policy defines.
//! 3. `writer/{did}`: one entry per repo in the writer set.
//!
//! Policy and policy-state contents are only checked to be DRISL maps here.

use std::collections::HashMap;
use std::io::{Read, Write};

use super::repo_state::valid_tid;
use crate::repo::DagCborObject;
use crate::star::{decode_drisl, StarLimits, StarReader, StarWriter};
use crate::uri::{is_valid_did, SpaceUri};

pub const SPACE_META_STAR_TYPE: &str = "atproto-space-meta";
pub const SPACE_META_VERSION: i64 = 1;
pub const SPACE_META_STAR_LIMITS: StarLimits = StarLimits {
    max_meta_length: 64 * 1024,
    max_key_length: 4 * 1024,
    max_value_length: 1024 * 1024,
};

const POLICY_KEY: &str = "policy";
const WRITER_KEY_PREFIX: &str = "writer/";

#[derive(Debug, Clone)]
pub struct SpaceMetaArchive {
    pub space: String,
    pub policy: DagCborObject,
    pub policy_state: Vec<PolicyStateEntry>,
    pub writers: Vec<SpaceMetaWriter>,
}

#[derive(Debug, Clone)]
pub struct PolicyStateEntry {
    pub key: String,
    pub value: DagCborObject,
}

/// A repo in the writer set, keyed by its DID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceMetaWriter {
    pub did: String,
    pub repo_rev: String,
    pub data: Vec<u8>,
    pub space_rev: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Section {
    Policy,
    PolicyState,
    Writers,
}

fn section_of(key: &str) -> Section {
    if key == POLICY_KEY {
        Section::Policy
    } else if key.starts_with(WRITER_KEY_PREFIX) {
        Section::Writers
    } else {
        Section::PolicyState
    }
}

/// Write a space meta archive, putting each section into key order.
pub fn write_space_meta_star<W: Write>(writer: W, archive: &SpaceMetaArchive) -> Result<W, String> {
    if SpaceUri::from_string(&archive.space).is_none() {
        return Err(format!("invalid space: {}", archive.space));
    }
    let meta = DagCborObject::new_map(HashMap::from([
        ("$type".into(), DagCborObject::new_text(SPACE_META_STAR_TYPE.into())),
        ("ver".into(), DagCborObject::new_unsigned_int(SPACE_META_VERSION)),
        ("space".into(), DagCborObject::new_text(archive.space.clone())),
    ]));

    let mut policy_state = archive
        .policy_state
        .iter()
        .map(|entry| {
            if section_of(&entry.key) != Section::PolicyState {
                return Err(format!("invalid policy state key: {}", entry.key));
            }
            Ok((entry.key.clone(), encode_map(&entry.key, &entry.value)?))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mut writers = archive
        .writers
        .iter()
        .map(|w| {
            let key = format!("{WRITER_KEY_PREFIX}{}", w.did);
            if !is_valid_did(&w.did) {
                return Err(format!("invalid DID in writer key: {key}"));
            }
            if !valid_tid(&w.repo_rev) || !valid_tid(&w.space_rev) {
                return Err(format!("invalid writer revs at {key}"));
            }
            let value = DagCborObject::new_map(HashMap::from([
                ("repoRev".into(), DagCborObject::new_text(w.repo_rev.clone())),
                ("data".into(), DagCborObject::new_byte_string(w.data.clone())),
                ("spaceRev".into(), DagCborObject::new_text(w.space_rev.clone())),
            ]));
            Ok((key.clone(), encode_map(&key, &value)?))
        })
        .collect::<Result<Vec<_>, String>>()?;
    sort_unique(&mut policy_state)?;
    sort_unique(&mut writers)?;

    let mut star = StarWriter::new(writer, &meta).map_err(|e| e.to_string())?;
    let policy = encode_map(POLICY_KEY, &archive.policy)?;
    let pairs = std::iter::once((POLICY_KEY.to_string(), policy))
        .chain(policy_state)
        .chain(writers);
    for (key, value) in pairs {
        if key.len() as u64 > SPACE_META_STAR_LIMITS.max_key_length {
            return Err(format!("key too long: {key}"));
        }
        if value.len() as u64 > SPACE_META_STAR_LIMITS.max_value_length {
            return Err(format!("value too large at {key}"));
        }
        star.write_pair(key.as_bytes(), &value).map_err(|e| e.to_string())?;
    }
    star.finish().map_err(|e| e.to_string())
}

fn encode_map(key: &str, value: &DagCborObject) -> Result<Vec<u8>, String> {
    if value.value.as_map().is_none() {
        return Err(format!("value at {key} is not a map"));
    }
    value.to_bytes().map_err(|e| e.to_string())
}

fn sort_unique(pairs: &mut [(String, Vec<u8>)]) -> Result<(), String> {
    pairs.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    match pairs.windows(2).find(|w| w[0].0 == w[1].0) {
        Some(w) => Err(format!("duplicate key: {}", w[0].0)),
        None => Ok(()),
    }
}

/// Read a space meta archive, rejecting it if a length limit is exceeded, a
/// section is missing or out of place, or a key is duplicated or out of order.
pub fn read_space_meta_star<R: Read>(reader: R) -> Result<SpaceMetaArchive, String> {
    let mut star = StarReader::open(reader, SPACE_META_STAR_LIMITS).map_err(|e| e.to_string())?;
    let space = parse_meta(star.meta())?;

    let mut policy = None;
    let mut policy_state = Vec::new();
    let mut writers = Vec::new();
    let mut section: Option<Section> = None;
    let mut prev_key: Option<Vec<u8>> = None;

    while let Some(pair) = star.next_pair().map_err(|e| e.to_string())? {
        let key = String::from_utf8(pair.key)
            .map_err(|e| format!("invalid key: {}", String::from_utf8_lossy(e.as_bytes())))?;
        let key_section = section_of(&key);
        if section != Some(key_section) {
            if section.is_some_and(|s| key_section < s) {
                return Err(format!("section out of order at {key}"));
            }
            section = Some(key_section);
            prev_key = None;
        }
        if prev_key.as_deref().is_some_and(|prev| key.as_bytes() <= prev) {
            return Err(format!("duplicate or out-of-order key: {key}"));
        }
        prev_key = Some(key.as_bytes().to_vec());

        let value = decode_drisl(&pair.value).map_err(|e| format!("invalid cbor at {key}: {e}"))?;
        if value.value.as_map().is_none() {
            return Err(format!("value at {key} is not a map"));
        }
        match key_section {
            Section::Policy => policy = Some(value),
            Section::PolicyState => policy_state.push(PolicyStateEntry { key, value }),
            Section::Writers => writers.push(parse_writer(&key, &value)?),
        }
    }

    let policy = policy.ok_or("missing policy")?;
    Ok(SpaceMetaArchive {
        space,
        policy,
        policy_state,
        writers,
    })
}

// Lexicon objects are open, so unknown metadata fields are ignored.
fn parse_meta(meta: &DagCborObject) -> Result<String, String> {
    let invalid = |reason: &str| format!("invalid space meta archive metadata: {reason}");
    let map = meta.value.as_map().ok_or_else(|| invalid("not a map"))?;
    let field = |key: &str| map.get(key).map(|v| &v.value);
    if field("$type").and_then(|v| v.as_string()) != Some(SPACE_META_STAR_TYPE) {
        return Err(invalid(&format!("$type must be {SPACE_META_STAR_TYPE}")));
    }
    if field("ver").and_then(|v| v.as_int()) != Some(SPACE_META_VERSION) {
        return Err(invalid(&format!("ver must be {SPACE_META_VERSION}")));
    }
    let space = field("space").and_then(|v| v.as_string()).unwrap_or_default();
    if SpaceUri::from_string(space).is_none() {
        return Err(invalid("space must be a space reference"));
    }
    Ok(space.to_string())
}

// The DID comes from the key; any `did` in the value is ignored.
fn parse_writer(key: &str, value: &DagCborObject) -> Result<SpaceMetaWriter, String> {
    let did = &key[WRITER_KEY_PREFIX.len()..];
    if !is_valid_did(did) {
        return Err(format!("invalid DID in writer key: {key}"));
    }
    let map = value.value.as_map().ok_or("writer must be a map")?;
    let tid = |field: &str| {
        map.get(field)
            .and_then(|v| v.value.as_string())
            .filter(|rev| valid_tid(rev))
            .map(str::to_string)
            .ok_or_else(|| format!("invalid writer: \"{field}\" must be a TID at {key}"))
    };
    let repo_rev = tid("repoRev")?;
    let data = map
        .get("data")
        .and_then(|v| v.value.as_bytes())
        .cloned()
        .ok_or_else(|| format!("invalid writer: \"data\" must be bytes at {key}"))?;
    let space_rev = tid("spaceRev")?;
    Ok(SpaceMetaWriter {
        did: did.to_string(),
        repo_rev,
        data,
        space_rev,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::star::{read_star, write_star, StarLimits};

    const SPACE: &str = "at:space/did:example:forum/com.example.forum/general";

    fn text(s: &str) -> DagCborObject {
        DagCborObject::new_text(s.into())
    }

    fn map(entries: Vec<(&str, DagCborObject)>) -> DagCborObject {
        DagCborObject::new_map(entries.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    fn policy() -> DagCborObject {
        map(vec![("$type", text("com.example.policy")), ("readAccess", text("members"))])
    }

    fn member_value() -> DagCborObject {
        map(vec![
            ("$type", text("com.example.member")),
            ("role", text("reader")),
        ])
    }

    fn member(did: &str) -> PolicyStateEntry {
        PolicyStateEntry {
            key: format!("com.example.member/{did}"),
            value: member_value(),
        }
    }

    fn writer(did: &str) -> SpaceMetaWriter {
        SpaceMetaWriter {
            did: did.into(),
            repo_rev: "3kbcq3p7ad42b".into(),
            data: vec![1; 32],
            space_rev: "3kbcq3p7ad42c".into(),
        }
    }

    fn writer_value() -> DagCborObject {
        let w = writer("did:example:x");
        map(vec![
            ("repoRev", text(&w.repo_rev)),
            ("data", DagCborObject::new_byte_string(w.data)),
            ("spaceRev", text(&w.space_rev)),
        ])
    }

    // An archive written as given, for what write_space_meta_star won't write.
    fn raw_archive(pairs: Vec<(&str, Vec<u8>)>, meta: Vec<(&str, DagCborObject)>) -> Vec<u8> {
        let mut entries = vec![
            ("$type", text(SPACE_META_STAR_TYPE)),
            ("ver", DagCborObject::new_unsigned_int(1)),
            ("space", text(SPACE)),
        ];
        entries.extend(meta);
        write_star(
            &map(entries),
            pairs.iter().map(|(k, v)| (k.as_bytes(), v.as_slice())),
        )
        .unwrap()
    }

    fn enc(value: &DagCborObject) -> Vec<u8> {
        value.to_bytes().unwrap()
    }

    fn read_err(bytes: &[u8]) -> String {
        read_space_meta_star(bytes).unwrap_err()
    }

    fn archive() -> SpaceMetaArchive {
        SpaceMetaArchive {
            space: SPACE.into(),
            policy: policy(),
            policy_state: vec![member("did:example:carol"), member("did:example:alice")],
            writers: vec![writer("did:example:carol"), writer("did:example:alice")],
        }
    }

    #[test]
    fn writes_sections_in_key_order_and_round_trips() {
        let star = write_space_meta_star(Vec::new(), &archive()).unwrap();
        let (meta, pairs) = read_star(&star, StarLimits::default()).unwrap();
        let expected_meta = map(vec![
            ("$type", text(SPACE_META_STAR_TYPE)),
            ("ver", DagCborObject::new_unsigned_int(1)),
            ("space", text(SPACE)),
        ]);
        assert_eq!(enc(&meta), enc(&expected_meta));
        let keys: Vec<_> = pairs.iter().map(|p| String::from_utf8(p.key.clone()).unwrap()).collect();
        assert_eq!(
            keys,
            [
                "policy",
                "com.example.member/did:example:alice",
                "com.example.member/did:example:carol",
                "writer/did:example:alice",
                "writer/did:example:carol",
            ]
        );

        let read = read_space_meta_star(star.as_slice()).unwrap();
        assert_eq!(read.space, SPACE);
        assert_eq!(enc(&read.policy), enc(&policy()));
        let state_keys: Vec<_> = read.policy_state.iter().map(|e| e.key.as_str()).collect();
        assert_eq!(state_keys, ["com.example.member/did:example:alice", "com.example.member/did:example:carol"]);
        assert_eq!(read.writers, vec![writer("did:example:alice"), writer("did:example:carol")]);
    }

    #[test]
    fn round_trips_a_space_with_no_state_or_writers() {
        let empty = SpaceMetaArchive {
            space: SPACE.into(),
            policy: policy(),
            policy_state: vec![],
            writers: vec![],
        };
        let star = write_space_meta_star(Vec::new(), &empty).unwrap();
        let read = read_space_meta_star(star.as_slice()).unwrap();
        assert!(read.policy_state.is_empty() && read.writers.is_empty());
    }

    #[test]
    fn takes_writer_did_from_its_key() {
        let mut value = writer_value();
        if let crate::repo::DagCborValue::Map(m) = &mut value.value {
            m.insert("did".into(), text("not a did"));
        }
        let star = raw_archive(vec![("policy", enc(&policy())), ("writer/did:example:bob", enc(&value))], vec![]);
        let read = read_space_meta_star(star.as_slice()).unwrap();
        assert_eq!(read.writers, vec![writer("did:example:bob")]);
    }

    #[test]
    fn rejects_malformed_archives() {
        let p = enc(&policy());
        let m = enc(&member_value());
        let w = enc(&writer_value());
        let without = |field: &str| {
            let mut value = writer_value();
            if let crate::repo::DagCborValue::Map(map) = &mut value.value {
                map.remove(field);
            }
            enc(&value)
        };
        let cases: Vec<(Vec<(&str, Vec<u8>)>, &str)> = vec![
            (vec![("com.example.member/did:example:bob", m.clone())], "missing policy"),
            (
                vec![("com.example.member/did:example:bob", m.clone()), ("policy", p.clone())],
                "section out of order at policy",
            ),
            (
                vec![
                    ("policy", p.clone()),
                    ("writer/did:example:bob", w.clone()),
                    ("com.example.member/did:example:bob", m.clone()),
                ],
                "section out of order at com.example.member",
            ),
            (
                vec![
                    ("policy", p.clone()),
                    ("com.example.member/did:example:bob", m.clone()),
                    ("com.example.member/did:example:bob", m.clone()),
                ],
                "duplicate or out-of-order key",
            ),
            (
                vec![
                    ("policy", p.clone()),
                    ("writer/did:example:carol", w.clone()),
                    ("writer/did:example:bob", w.clone()),
                ],
                "duplicate or out-of-order key: writer/did:example:bob",
            ),
            (vec![("policy", p.clone()), ("policy", p.clone())], "duplicate or out-of-order key: policy"),
            (vec![("policy", p.clone()), ("writer/bob", w.clone())], "invalid DID in writer key"),
            (
                vec![("policy", p.clone()), ("writer/did:example:bob", without("repoRev"))],
                "invalid writer: \"repoRev\"",
            ),
            (
                vec![("policy", p.clone()), ("writer/did:example:bob", without("spaceRev"))],
                "invalid writer: \"spaceRev\"",
            ),
            (vec![("policy", enc(&text("members")))], "value at policy is not a map"),
            (vec![("policy", vec![0xa1])], "invalid cbor at policy"),
        ];
        for (pairs, message) in cases {
            let err = read_err(&raw_archive(pairs, vec![]));
            assert!(err.contains(message), "{err} should contain {message}");
        }
    }

    #[test]
    fn rejects_bad_metadata() {
        let pairs = || vec![("policy", enc(&policy()))];
        for meta in [
            vec![("$type", text("atproto-space-repo"))],
            vec![("ver", DagCborObject::new_unsigned_int(2))],
            vec![("space", text("not a space"))],
        ] {
            let err = read_err(&raw_archive(pairs(), meta));
            assert!(err.contains("invalid space meta archive metadata"), "{err}");
        }
    }

    #[test]
    fn enforces_profile_limits() {
        let filler = vec![("filler", text(&"x".repeat(64 * 1024)))];
        let big_meta = raw_archive(vec![("policy", enc(&policy()))], filler);
        assert!(read_err(&big_meta).contains("exceeds limit of 65536"));

        let long_key = format!("com.example.member/{}", "x".repeat(4 * 1024));
        let big_key = raw_archive(vec![("policy", enc(&policy())), (&long_key, enc(&member_value()))], vec![]);
        assert!(read_err(&big_key).contains("exceeds limit of 4096"));

        let big_policy = map(vec![("filler", text(&"x".repeat(1024 * 1024)))]);
        let big_value = raw_archive(vec![("policy", enc(&big_policy))], vec![]);
        assert!(read_err(&big_value).contains("exceeds limit of 1048576"));
    }

    #[test]
    fn writer_rejects_conflicting_keys() {
        let mut bad = archive();
        bad.policy_state.push(member("did:example:alice"));
        assert!(write_space_meta_star(Vec::new(), &bad).unwrap_err().contains("duplicate key"));

        let mut bad = archive();
        bad.policy_state.push(PolicyStateEntry { key: "writer/did:example:x".into(), value: member_value() });
        assert!(write_space_meta_star(Vec::new(), &bad).is_err());

        let mut bad = archive();
        bad.writers.push(writer("bob"));
        assert!(write_space_meta_star(Vec::new(), &bad).is_err());
    }
}
