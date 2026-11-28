//! Identifiers for permissioned spaces and their records.

pub const SPACE_MARKER: &str = "space";

/// Validate the generic DID syntax, including percent-encoded octets.
pub fn is_valid_did(did: &str) -> bool {
    if did.len() > 2048 || !did.is_ascii() {
        return false;
    }
    let Some((method, id)) = did.strip_prefix("did:").and_then(|s| s.split_once(':')) else {
        return false;
    };
    if method.is_empty()
        || !method
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        || id.is_empty()
        || id.ends_with(':')
    {
        return false;
    }
    let bytes = id.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len()
                && bytes[i + 1].is_ascii_hexdigit()
                && bytes[i + 2].is_ascii_hexdigit() =>
            {
                i += 3
            }
            b if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b':') => i += 1,
            _ => return false,
        }
    }
    true
}

/// A space reference: `at:space/{spaceDid}/{spaceType}/{skey}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceUri {
    pub authority: String,
    pub space_type: String,
    pub skey: String,
}

impl SpaceUri {
    pub fn from_string(uri: &str) -> Option<Self> {
        let parts: Vec<_> = uri.strip_prefix("at:space/")?.split('/').collect();
        if parts.len() != 3
            || !is_valid_did(parts[0])
            || !Self::is_valid_nsid(parts[1])
            || !Self::is_valid_skey(parts[2])
        {
            return None;
        }
        Some(Self {
            authority: parts[0].into(),
            space_type: parts[1].into(),
            skey: parts[2].into(),
        })
    }

    /// Read an alpha-era stored record value; never use for validating new input.
    pub fn from_legacy_record_value(uri: &str) -> Option<Self> {
        let parts: Vec<_> = uri.strip_prefix("at://")?.split('/').collect();
        if parts.len() != 4 || parts[1] != SPACE_MARKER {
            return None;
        }
        Self::from_string(&format!("at:space/{}/{}/{}", parts[0], parts[2], parts[3]))
    }

    pub fn is_valid_nsid(nsid: &str) -> bool {
        if nsid.len() > 317 || !nsid.is_ascii() {
            return false;
        }
        let Some((authority, name)) = nsid.rsplit_once('.') else {
            return false;
        };
        let labels: Vec<_> = authority.split('.').collect();
        if authority.len() > 253
            || labels.len() < 2
            || name.is_empty()
            || name.len() > 63
            || !name.as_bytes()[0].is_ascii_alphabetic()
            || !name.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return false;
        }
        labels.iter().enumerate().all(|(i, label)| {
            !label.is_empty()
                && label.len() <= 63
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && (i != 0 || label.as_bytes()[0].is_ascii_alphabetic())
                && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    }

    pub fn is_valid_skey(key: &str) -> bool {
        !key.is_empty()
            && key.len() <= 512
            && key != "."
            && key != ".."
            && key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b':' | b'~'))
    }
}

impl std::fmt::Display for SpaceUri {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "at:space/{}/{}/{}",
            self.authority, self.space_type, self.skey
        )
    }
}

/// A record in a space, identified by its author and record path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceRecordUri {
    pub authority: String,
    pub space_type: String,
    pub skey: String,
    pub repo_did: String,
    pub collection: String,
    pub rkey: String,
}

impl SpaceRecordUri {
    pub fn new(
        authority: &str,
        space_type: &str,
        skey: &str,
        repo_did: &str,
        collection: &str,
        rkey: &str,
    ) -> Self {
        Self {
            authority: authority.into(),
            space_type: space_type.into(),
            skey: skey.into(),
            repo_did: repo_did.into(),
            collection: collection.into(),
            rkey: rkey.into(),
        }
    }
    pub fn from_space_uri(space: &SpaceUri, repo_did: &str, collection: &str, rkey: &str) -> Self {
        Self::new(
            &space.authority,
            &space.space_type,
            &space.skey,
            repo_did,
            collection,
            rkey,
        )
    }
    pub fn from_string(uri: &str) -> Option<Self> {
        let parts: Vec<_> = uri.strip_prefix("at:space/")?.split('/').collect();
        if parts.len() != 6
            || !is_valid_did(parts[0])
            || !SpaceUri::is_valid_nsid(parts[1])
            || !SpaceUri::is_valid_skey(parts[2])
            || !is_valid_did(parts[3])
            || !SpaceUri::is_valid_nsid(parts[4])
            || !SpaceUri::is_valid_skey(parts[5])
        {
            return None;
        }
        Some(Self::new(
            parts[0], parts[1], parts[2], parts[3], parts[4], parts[5],
        ))
    }
    pub fn from_legacy_record_value(uri: &str) -> Option<Self> {
        let parts: Vec<_> = uri.strip_prefix("at://")?.split('/').collect();
        if parts.len() != 7 || parts[1] != SPACE_MARKER {
            return None;
        }
        Self::from_string(&format!(
            "at:space/{}/{}/{}/{}/{}/{}",
            parts[0], parts[2], parts[3], parts[4], parts[5], parts[6]
        ))
    }
    pub fn space_uri(&self) -> SpaceUri {
        SpaceUri {
            authority: self.authority.clone(),
            space_type: self.space_type.clone(),
            skey: self.skey.clone(),
        }
    }
}

impl std::fmt::Display for SpaceRecordUri {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{}/{}/{}",
            self.space_uri(),
            self.repo_did,
            self.collection,
            self.rkey
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::uri::AtUri;

    #[test]
    fn both_forms_and_legacy_reader() {
        let space = "at:space/did:web:example.com:users:alice/com.example.group/self";
        let record = format!("{space}/did:web:author.example/com.example.post/3jzfcijpj2z2a");
        assert_eq!(SpaceUri::from_string(space).unwrap().to_string(), space);
        assert_eq!(
            SpaceRecordUri::from_string(&record).unwrap().to_string(),
            record
        );
        assert!(SpaceUri::from_string(&record).is_none());
        assert!(AtUri::is_valid(space) && AtUri::is_valid(&record));
        let old = "at://did:web:example.com/space/com.example.group/self";
        assert!(SpaceUri::from_string(old).is_none());
        assert!(!AtUri::is_valid(old));
        assert_eq!(
            SpaceUri::from_legacy_record_value(old).unwrap().to_string(),
            "at:space/did:web:example.com/com.example.group/self"
        );
        let old_record = format!("{old}/did:plc:abc/com.example.post/key");
        assert!(SpaceRecordUri::from_string(&old_record).is_none());
        assert_eq!(
            SpaceRecordUri::from_legacy_record_value(&old_record)
                .unwrap()
                .to_string(),
            "at:space/did:web:example.com/com.example.group/self/did:plc:abc/com.example.post/key"
        );
        let public = "at://alice.example/com.example.post/key";
        assert!(AtUri::is_valid(public));
        assert_eq!(AtUri::from_at_uri(public).unwrap().to_at_uri(), public);
    }

    #[test]
    fn rejects_bad_segments() {
        for uri in [
            "at:space/alice.example/com.example.group/self",
            "at:space/did:plc:/com.example.group/self",
            "at:space/did:plc:ab%xy/com.example.group/self",
            "at:space/did:plc:abc/com.example/self",
            "at:space/did:plc:abc/com.example.-group/self",
            "at:space/did:plc:abc/com.example.group/..",
            "at:space/did:plc:abc/com.example.group/self/",
            "at:space/did:plc:abc/com.example.group",
            "at:space/did:plc:abc/com.example.group/self/did:plc:abc",
            "at:space/did:plc:abc/com.example.group/self/alice.example/com.example.post/key",
            "at:space/did:plc:abc/com.example.group/self/did:plc:abc/com.example/key",
            "at:space/did:plc:abc/com.example.group/self/did:plc:abc/com.example.post/.",
            "at:space/did:plc:abc/com.example.group/self/did:plc:abc/com.example.post/key/extra",
        ] {
            assert!(!AtUri::is_valid(uri), "{uri}");
        }
    }
}
