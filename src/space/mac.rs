//! Response MACs for space repo reads.
//!
//! A requester asks for a MAC in `Accept-Signature` (RFC 9421 §5.1),
//! naming its key share (see [`super::kem`]) as `keyid` and the profile as
//! `tag`:
//!
//! ```text
//! Accept-Signature: mac=("atproto-space-commit";sf);keyid="did:key:z...";tag="atproto-space-commit"
//! ```
//!
//! The responder decapsulates the key share and answers with the profile's
//! covered field, a structured dictionary describing what it returned, and an
//! HMAC-SHA256 signature over exactly that field under the requested
//! parameters and label:
//!
//! - `atproto-space-commit`: `ver`, `repo`, `space`, `rev`, and `data` of the
//!   repo's commit, for commit and STAR snapshot reads.
//! - `atproto-space-record`: `uri` and `cid` of a record, for record reads.
//!
//! The requester checks the MAC with its secret, then checks the covered
//! field against what it asked for and what the body holds. These MACs
//! authenticate a response to the one requester; they are not transferable
//! proof of authorship.
//!
//! Reference: upstream `packages/space/src/mac.ts`, `repo-commit.ts`, and
//! `sync/consumer.ts`.

use std::io::Read;

use http::HeaderMap;
use http::header::{HeaderName, HeaderValue};
use sfv::{
    BareItem, Dictionary, InnerList, Integer, Item, KeyRef, ListEntry, Parameters, StringRef,
    key_ref,
};

use super::error::SpaceError;
use super::repo_archive::{COMMIT_VERSION, RepoStarReader, VerifiedRecord};
use super::repo_state::{SpaceCommit, valid_cid};
use crate::httpsig::{
    self, ACCEPT_SIGNATURE_HEADER, ALG_HMAC_SHA256, HttpSigError, SIGNATURE_HEADER,
    SIGNATURE_INPUT_HEADER, SignatureRequirements,
};
use crate::repo::{CidV1, DagCborObject};
use crate::uri::is_valid_did;

/// The label for MACs requested here. Responses use the requested label;
/// verification ignores labels.
pub const MAC_LABEL: &str = "mac";
/// The MAC algorithm.
pub const MAC_ALG: &str = ALG_HMAC_SHA256;

/// A response MAC profile. Its name is both the `tag` and the covered field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MacProfile {
    /// `atproto-space-commit`, covering a repo commit.
    Commit,
    /// `atproto-space-record`, covering a record's URI and CID.
    Record,
}

impl MacProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Commit => "atproto-space-commit",
            Self::Record => "atproto-space-record",
        }
    }

    /// The covered components: the profile's field, as a structured field.
    pub fn components(self) -> [Item; 1] {
        [httpsig::sf_component(self.as_str()).expect("valid component")]
    }
}

impl std::fmt::Display for MacProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A MAC request, as the responder read it from `Accept-Signature`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MacRequest {
    pub profile: MacProfile,
    /// The label to answer under.
    pub label: String,
    /// The requester's key share, a `did:key`.
    pub key_share: String,
    /// The requested signature parameters, serialized, to sign under.
    pub signature_params: String,
}

/// The fields of a MAC'd response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MacHeaders {
    pub profile: MacProfile,
    /// The covered field's value.
    pub covered: String,
    pub signature_input: String,
    pub signature: String,
}

impl MacHeaders {
    /// Set these fields on `headers`, replacing any existing values.
    pub fn apply(&self, headers: &mut HeaderMap) -> Result<(), SpaceError> {
        let fields = [
            (
                HeaderName::from_static(self.profile.as_str()),
                &self.covered,
            ),
            (
                HeaderName::from_static(SIGNATURE_INPUT_HEADER),
                &self.signature_input,
            ),
            (HeaderName::from_static(SIGNATURE_HEADER), &self.signature),
        ];
        for (name, value) in fields {
            let value = HeaderValue::from_str(value)
                .map_err(|_| SpaceError::mac(format!("invalid \"{name}\" field value")))?;
            headers.insert(name, value);
        }
        Ok(())
    }
}

/// What a requester needs to check a response MAC.
#[derive(Debug, Clone, Copy)]
pub struct ResponseMac<'a> {
    /// The response's fields.
    pub headers: &'a HeaderMap,
    /// The key share the MAC was requested with.
    pub key_share: &'a str,
    /// The secret from encapsulating that key share.
    pub secret: &'a [u8],
}

/// A record as returned by a record read.
#[derive(Debug, Clone, Copy)]
pub struct ReturnedRecord<'a> {
    pub uri: &'a str,
    pub cid: &'a str,
    pub value: &'a DagCborObject,
}

fn mac_error(e: HttpSigError) -> SpaceError {
    SpaceError::mac(e.0)
}

fn string_item(value: &str) -> Result<Item, SpaceError> {
    StringRef::from_str(value)
        .map(Item::new)
        .map_err(|_| SpaceError::mac(format!("cannot MAC {value:?}")))
}

fn param_str<'a>(params: &'a Parameters, name: &KeyRef) -> Option<&'a str> {
    params
        .get(name)
        .and_then(BareItem::as_string)
        .map(StringRef::as_str)
}

fn member_item<'a>(dictionary: &'a Dictionary, name: &str) -> Option<&'a BareItem> {
    match dictionary.get(key_ref(name))? {
        ListEntry::Item(item) => Some(&item.bare_item),
        ListEntry::InnerList(_) => None,
    }
}

fn member_str<'a>(dictionary: &'a Dictionary, name: &str) -> Option<&'a str> {
    member_item(dictionary, name)
        .and_then(BareItem::as_string)
        .map(StringRef::as_str)
}

/// An `Accept-Signature` member requesting a MAC under [`MAC_LABEL`], e.g.
/// `mac=("atproto-space-commit";sf);keyid="did:key:z...";tag="atproto-space-commit"`.
pub fn format_mac_request(profile: MacProfile, key_share: &str) -> Result<String, SpaceError> {
    let mut params = Parameters::new();
    params.insert(
        key_ref("keyid").to_owned(),
        httpsig::string_param(key_share).map_err(mac_error)?,
    );
    params.insert(
        key_ref("tag").to_owned(),
        httpsig::string_param(profile.as_str()).map_err(mac_error)?,
    );
    let signature_params = httpsig::signature_params(&profile.components(), &params);
    httpsig::signature_input_member(MAC_LABEL, &signature_params).map_err(mac_error)
}

/// Read the request for a `profile` MAC from an `Accept-Signature` value:
/// `Ok(None)` when no MAC with that tag is requested.
pub fn parse_mac_request(
    accept_signature: Option<&str>,
    profile: MacProfile,
) -> Result<Option<MacRequest>, SpaceError> {
    let Some(accept_signature) = accept_signature else {
        return Ok(None);
    };
    let requests = httpsig::parse_dictionary(accept_signature)
        .map_err(|_| SpaceError::mac("malformed Accept-Signature header"))?;
    let tagged = httpsig::members_with_tag(&requests, profile.as_str());
    let (label, requested) = match tagged[..] {
        [] => return Ok(None),
        [(label, requested)] => (label, requested),
        _ => {
            return Err(SpaceError::mac(format!(
                "more than one MAC requested with tag \"{profile}\""
            )));
        }
    };
    check_requested(profile, requested)?;
    let key_share = param_str(&requested.params, key_ref("keyid"))
        .filter(|key_share| is_valid_did(key_share))
        .ok_or_else(|| SpaceError::mac("missing or malformed keyid"))?;
    Ok(Some(MacRequest {
        profile,
        label: label.to_string(),
        key_share: key_share.to_string(),
        signature_params: httpsig::serialize_inner_list(requested),
    }))
}

fn check_requested(profile: MacProfile, requested: &InnerList) -> Result<(), SpaceError> {
    let expected = httpsig::format_components(&profile.components());
    if httpsig::format_components(&requested.items) != expected {
        return Err(SpaceError::mac(format!(
            "MAC must cover exactly {expected}"
        )));
    }
    for (name, _) in &requested.params {
        if !matches!(name.as_str(), "keyid" | "tag" | "alg") {
            return Err(SpaceError::mac(format!(
                "unsupported MAC parameter: {}",
                name.as_str()
            )));
        }
    }
    if requested.params.contains_key(key_ref("alg"))
        && param_str(&requested.params, key_ref("alg")) != Some(MAC_ALG)
    {
        return Err(SpaceError::mac(format!("MAC algorithm must be {MAC_ALG}")));
    }
    Ok(())
}

/// Read the request for a `profile` MAC from a request's fields. A repeated
/// `Accept-Signature` field is rejected.
pub fn mac_request_from_headers(
    headers: &HeaderMap,
    profile: MacProfile,
) -> Result<Option<MacRequest>, SpaceError> {
    let accept_signature = httpsig::single_field(headers, ACCEPT_SIGNATURE_HEADER)
        .map_err(|_| SpaceError::mac("missing or malformed Accept-Signature header"))?;
    parse_mac_request(accept_signature, profile)
}

// The covered dictionary, serialized, and the MAC fields over it.
fn create_mac_headers(
    request: &MacRequest,
    expected: MacProfile,
    covered: &Dictionary,
    secret: &[u8],
) -> Result<MacHeaders, SpaceError> {
    if request.profile != expected {
        return Err(SpaceError::mac(format!(
            "a {} request cannot be answered with a {expected} MAC",
            request.profile
        )));
    }
    let covered = httpsig::serialize_dictionary(covered);
    let base = httpsig::signature_base(
        &expected.components(),
        &[&covered],
        &request.signature_params,
    )
    .map_err(mac_error)?;
    let mac = httpsig::sign_hmac_sha256(secret, &base);
    Ok(MacHeaders {
        profile: expected,
        covered,
        signature_input: httpsig::signature_input_member(&request.label, &request.signature_params)
            .map_err(mac_error)?,
        signature: httpsig::signature_member(&request.label, &mac).map_err(mac_error)?,
    })
}

/// The `atproto-space-commit` field for a commit, e.g.
/// `ver=1, repo="did:...", space="at:space/...", rev="...", data=:...:`.
pub fn commit_mac_field(commit: &SpaceCommit) -> Result<Dictionary, SpaceError> {
    let ver = Integer::try_from(commit.ver)
        .map_err(|_| SpaceError::mac("cannot MAC this commit version"))?;
    let mut covered = Dictionary::new();
    covered.insert(key_ref("ver").to_owned(), Item::new(ver).into());
    covered.insert(
        key_ref("repo").to_owned(),
        string_item(&commit.repo)?.into(),
    );
    covered.insert(
        key_ref("space").to_owned(),
        string_item(&commit.space)?.into(),
    );
    covered.insert(key_ref("rev").to_owned(), string_item(&commit.rev)?.into());
    covered.insert(
        key_ref("data").to_owned(),
        Item::new(&commit.data[..]).into(),
    );
    Ok(covered)
}

/// The `atproto-space-record` field for a record, `uri="...", cid="..."`.
pub fn record_mac_field(uri: &str, cid: &str) -> Result<Dictionary, SpaceError> {
    let mut covered = Dictionary::new();
    covered.insert(key_ref("uri").to_owned(), string_item(uri)?.into());
    covered.insert(key_ref("cid").to_owned(), string_item(cid)?.into());
    Ok(covered)
}

/// MAC a commit (or STAR snapshot) response, for a commit MAC request.
pub fn create_commit_mac_headers(
    commit: &SpaceCommit,
    request: &MacRequest,
    secret: &[u8],
) -> Result<MacHeaders, SpaceError> {
    create_mac_headers(
        request,
        MacProfile::Commit,
        &commit_mac_field(commit)?,
        secret,
    )
}

/// MAC a record response, for a record MAC request.
pub fn create_record_mac_headers(
    uri: &str,
    cid: &str,
    request: &MacRequest,
    secret: &[u8],
) -> Result<MacHeaders, SpaceError> {
    create_mac_headers(
        request,
        MacProfile::Record,
        &record_mac_field(uri, cid)?,
        secret,
    )
}

/// Check the one `profile` MAC on a response and return its covered field.
/// Signature parameters other than `keyid`, `alg`, and `tag` are covered but
/// not interpreted.
pub fn verify_mac(mac: &ResponseMac<'_>, profile: MacProfile) -> Result<Dictionary, SpaceError> {
    let components = profile.components();
    let found = httpsig::find_signature_in_headers(
        mac.headers,
        &SignatureRequirements {
            tag: profile.as_str(),
            components: &components,
            alg: MAC_ALG,
            key_id: mac.key_share,
        },
    )
    .map_err(mac_error)?;
    let malformed = || SpaceError::mac(format!("missing or malformed {profile} header"));
    let field = httpsig::single_field(mac.headers, profile.as_str())
        .map_err(|_| malformed())?
        .ok_or_else(malformed)?;
    let covered = httpsig::parse_dictionary(field).map_err(|_| malformed())?;
    let base = httpsig::signature_base(
        &components,
        &[&httpsig::serialize_dictionary(&covered)],
        &found.signature_params,
    )
    .map_err(mac_error)?;
    if !httpsig::verify_hmac_sha256(mac.secret, &base, &found.signature) {
        return Err(SpaceError::mac("MAC does not match"));
    }
    Ok(covered)
}

/// Check a response's commit MAC and that it covers `commit`.
pub fn verify_commit_mac(mac: &ResponseMac<'_>, commit: &SpaceCommit) -> Result<(), SpaceError> {
    let covered = verify_mac(mac, MacProfile::Commit)?;
    let ver = member_item(&covered, "ver")
        .and_then(BareItem::as_integer)
        .map(i64::from);
    let data = member_item(&covered, "data").and_then(BareItem::as_byte_sequence);
    let matches = u64::try_from(ver.unwrap_or(-1)).ok() == Some(commit.ver)
        && member_str(&covered, "repo") == Some(commit.repo.as_str())
        && member_str(&covered, "space") == Some(commit.space.as_str())
        && member_str(&covered, "rev") == Some(commit.rev.as_str())
        && data == Some(&commit.data[..]);
    if !matches {
        return Err(SpaceError::mac("commit does not match its MAC"));
    }
    Ok(())
}

/// Check a response's record MAC and that it covers `uri` and `cid`.
pub fn verify_record_mac(mac: &ResponseMac<'_>, uri: &str, cid: &str) -> Result<(), SpaceError> {
    let covered = verify_mac(mac, MacProfile::Record)?;
    if member_str(&covered, "uri") != Some(uri) || member_str(&covered, "cid") != Some(cid) {
        return Err(SpaceError::mac("record does not match its MAC"));
    }
    Ok(())
}

/// Authenticate a commit returned for a read of `repo` in `space`: it must be
/// a supported commit for that repo and space, and match the response MAC.
pub fn verify_commit(
    commit: &SpaceCommit,
    repo: &str,
    space: &str,
    mac: &ResponseMac<'_>,
) -> Result<(), SpaceError> {
    if commit.ver != COMMIT_VERSION {
        return Err(SpaceError::repo("unsupported commit version"));
    }
    if commit.repo != repo {
        return Err(SpaceError::repo(format!(
            "commit is for another repo: {}",
            commit.repo
        )));
    }
    if commit.space != space {
        return Err(SpaceError::repo(format!(
            "commit is for another space: {}",
            commit.space
        )));
    }
    commit.validate(repo, space).map_err(SpaceError::repo)?;
    verify_commit_mac(mac, commit)
}

/// Authenticate a record returned for a read of `uri`: the URI must be the
/// one requested, the MAC must cover its URI and CID, and the value must
/// hash to that CID.
pub fn verify_record(
    record: &ReturnedRecord<'_>,
    uri: &str,
    mac: &ResponseMac<'_>,
) -> Result<(), SpaceError> {
    if record.uri != uri {
        return Err(SpaceError::repo(format!(
            "record is not the one requested: {}",
            record.uri
        )));
    }
    if !valid_cid(record.cid) {
        return Err(SpaceError::repo("invalid record cid"));
    }
    verify_record_mac(mac, record.uri, record.cid)?;
    let mismatch = || SpaceError::repo("record value does not match its cid");
    if record.value.value.as_map().is_none() {
        return Err(mismatch());
    }
    let bytes = record.value.to_bytes().map_err(|_| mismatch())?;
    let cid = CidV1::compute_cid_for_dag_cbor_bytes(&bytes).map_err(|_| mismatch())?;
    if cid.get_base32() != record.cid {
        return Err(mismatch());
    }
    Ok(())
}

/// Open a STAR snapshot returned for a read of `repo` in `space`, and
/// authenticate its commit against the response MAC before any record is
/// read. Records are checked against the commit as they stream; only reaching
/// the end without an error shows the snapshot is complete.
pub fn open_verified_repo_star<R: Read>(
    reader: R,
    repo: &str,
    space: &str,
    mac: &ResponseMac<'_>,
) -> Result<RepoStarReader<R>, SpaceError> {
    let archive = RepoStarReader::open(reader).map_err(SpaceError::repo)?;
    verify_commit(archive.commit(), repo, space, mac)?;
    Ok(archive)
}

/// Read and authenticate a whole STAR snapshot, as
/// [`open_verified_repo_star`] does, draining every record.
pub fn read_verified_repo_star<R: Read>(
    reader: R,
    repo: &str,
    space: &str,
    mac: &ResponseMac<'_>,
) -> Result<(SpaceCommit, Vec<VerifiedRecord>), SpaceError> {
    let mut archive = open_verified_repo_star(reader, repo, space, mac)?;
    let mut records = Vec::new();
    while let Some(record) = archive.next_record().map_err(SpaceError::repo)? {
        records.push(record);
    }
    Ok((archive.commit().clone(), records))
}

#[cfg(test)]
mod tests {
    use p256::SecretKey;
    use p256::elliptic_curve::Generate;

    use super::*;
    use crate::space::{
        LtHash, SerializedRecord, decapsulate, encapsulate, format_record_element, kem_did_key,
        serialize_record, write_repo_star,
    };

    const UPSTREAM_KEY: &str = "did:key:zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169";
    const UPSTREAM_ACCEPT: &str = r#"mac=("atproto-space-commit";sf);keyid="did:key:zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169";tag="atproto-space-commit""#;
    const UPSTREAM_COMMIT: &str = r#"ver=1, repo="did:plc:ewvi7nxzyoun6zhxrhs64oiz", space="at:space/did:plc:authority/com.example.space/self", rev="3mwcj3b6uak2f", data=://79/Pv6+fj39vX08/Lx8O/u7ezr6uno5+bl5OPi4eA=:"#;
    const UPSTREAM_MAC: &str = "mac=:RgCMidPiM+JB413OT2kIARLYnwFVDZkFMYArBOmbvBU=:";

    const SPACE: &str = "at:space/did:example:space/app.bsky.group/test";
    const REPO: &str = "did:example:alice";
    const REV: &str = "3kbcq3p7ad42b";

    fn upstream_secret() -> Vec<u8> {
        (0..32).collect()
    }

    fn upstream_commit() -> SpaceCommit {
        let mut data = [0u8; 32];
        for (i, b) in data.iter_mut().enumerate() {
            *b = 0xff - i as u8;
        }
        SpaceCommit {
            ver: 1,
            repo: "did:plc:ewvi7nxzyoun6zhxrhs64oiz".into(),
            space: "at:space/did:plc:authority/com.example.space/self".into(),
            rev: "3mwcj3b6uak2f".into(),
            data,
        }
    }

    fn commit() -> SpaceCommit {
        SpaceCommit {
            ver: 1,
            repo: REPO.into(),
            space: SPACE.into(),
            rev: REV.into(),
            data: [1; 32],
        }
    }

    fn request(profile: MacProfile, key_share: &str) -> MacRequest {
        let accept = format_mac_request(profile, key_share).unwrap();
        parse_mac_request(Some(&accept), profile).unwrap().unwrap()
    }

    fn headers(mac: &MacHeaders) -> HeaderMap {
        let mut headers = HeaderMap::new();
        mac.apply(&mut headers).unwrap();
        headers
    }

    fn set(headers: &mut HeaderMap, name: &'static str, value: &str) {
        headers.insert(name, HeaderValue::from_str(value).unwrap());
    }

    fn response<'a>(
        headers: &'a HeaderMap,
        key_share: &'a str,
        secret: &'a [u8],
    ) -> ResponseMac<'a> {
        ResponseMac {
            headers,
            key_share,
            secret,
        }
    }

    fn commit_err(headers: &HeaderMap, secret: &[u8]) -> String {
        verify_commit_mac(&response(headers, UPSTREAM_KEY, secret), &commit())
            .unwrap_err()
            .to_string()
    }

    // MAC headers for `commit()`, signed under the given signature parameters.
    fn commit_headers_with(signature_params: &str, secret: &[u8]) -> HeaderMap {
        let request = MacRequest {
            profile: MacProfile::Commit,
            label: "sig1".into(),
            key_share: UPSTREAM_KEY.into(),
            signature_params: signature_params.into(),
        };
        headers(&create_commit_mac_headers(&commit(), &request, secret).unwrap())
    }

    #[test]
    fn formats_and_parses_requests() {
        assert_eq!(
            format_mac_request(MacProfile::Commit, UPSTREAM_KEY).unwrap(),
            UPSTREAM_ACCEPT
        );
        let parsed = parse_mac_request(Some(UPSTREAM_ACCEPT), MacProfile::Commit)
            .unwrap()
            .unwrap();
        assert_eq!(parsed.label, "mac");
        assert_eq!(parsed.key_share, UPSTREAM_KEY);
        assert_eq!(
            parsed.signature_params,
            UPSTREAM_ACCEPT.strip_prefix("mac=").unwrap()
        );

        let record = format_mac_request(MacProfile::Record, UPSTREAM_KEY).unwrap();
        assert_eq!(
            record,
            UPSTREAM_ACCEPT.replace("atproto-space-commit", "atproto-space-record")
        );
        // Each profile is requested separately, under any label.
        let both = format!("{UPSTREAM_ACCEPT}, other={}", &record["mac=".len()..]);
        let parsed = parse_mac_request(Some(&both), MacProfile::Record)
            .unwrap()
            .unwrap();
        assert_eq!(parsed.label, "other");
        assert_eq!(parsed.profile, MacProfile::Record);

        // An explicit hmac-sha256 is allowed.
        let with_alg = UPSTREAM_ACCEPT.replace(";tag=", ";alg=\"hmac-sha256\";tag=");
        assert!(
            parse_mac_request(Some(&with_alg), MacProfile::Commit)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn finds_no_request_without_one() {
        assert_eq!(parse_mac_request(None, MacProfile::Commit).unwrap(), None);
        assert_eq!(
            parse_mac_request(Some(UPSTREAM_ACCEPT), MacProfile::Record).unwrap(),
            None
        );
        assert_eq!(
            mac_request_from_headers(&HeaderMap::new(), MacProfile::Commit).unwrap(),
            None
        );
    }

    #[test]
    fn rejects_bad_requests() {
        let err = |accept: &str| {
            parse_mac_request(Some(accept), MacProfile::Commit)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(err("mac=("), "malformed Accept-Signature header");
        let other_label = UPSTREAM_ACCEPT.replacen("mac=", "mac2=", 1);
        assert_eq!(
            err(&format!("{UPSTREAM_ACCEPT}, {other_label}")),
            "more than one MAC requested with tag \"atproto-space-commit\""
        );
        let covers = "MAC must cover exactly (\"atproto-space-commit\";sf)";
        assert_eq!(err(&UPSTREAM_ACCEPT.replace(";sf)", ")")), covers);
        assert_eq!(
            err(&UPSTREAM_ACCEPT.replace(";sf)", ";sf \"date\")")),
            covers
        );
        assert_eq!(
            err(&UPSTREAM_ACCEPT.replace(";tag=", ";created=1;tag=")),
            "unsupported MAC parameter: created"
        );
        assert_eq!(
            err(&UPSTREAM_ACCEPT.replace(";tag=", ";alg=\"hmac-sha512\";tag=")),
            "MAC algorithm must be hmac-sha256"
        );
        let no_keyid = "mac=(\"atproto-space-commit\";sf);tag=\"atproto-space-commit\"";
        assert_eq!(err(no_keyid), "missing or malformed keyid");
        assert_eq!(
            err(&UPSTREAM_ACCEPT.replace(UPSTREAM_KEY, "not-a-did")),
            "missing or malformed keyid"
        );

        let mut headers = HeaderMap::new();
        headers.append(
            ACCEPT_SIGNATURE_HEADER,
            HeaderValue::from_static(UPSTREAM_ACCEPT),
        );
        headers.append(
            ACCEPT_SIGNATURE_HEADER,
            HeaderValue::from_static(UPSTREAM_ACCEPT),
        );
        let e = mac_request_from_headers(&headers, MacProfile::Commit).unwrap_err();
        assert_eq!(e.code(), "InvalidSpaceMac");
        assert_eq!(
            e.to_string(),
            "missing or malformed Accept-Signature header"
        );
    }

    #[test]
    fn matches_upstream_commit_mac() {
        let request = parse_mac_request(Some(UPSTREAM_ACCEPT), MacProfile::Commit)
            .unwrap()
            .unwrap();
        let secret = upstream_secret();
        let mac = create_commit_mac_headers(&upstream_commit(), &request, &secret).unwrap();
        assert_eq!(mac.covered, UPSTREAM_COMMIT);
        assert_eq!(mac.signature_input, UPSTREAM_ACCEPT);
        assert_eq!(mac.signature, UPSTREAM_MAC);

        let mut headers = HeaderMap::new();
        set(&mut headers, "atproto-space-commit", UPSTREAM_COMMIT);
        set(&mut headers, SIGNATURE_INPUT_HEADER, UPSTREAM_ACCEPT);
        set(&mut headers, SIGNATURE_HEADER, UPSTREAM_MAC);
        let commit = upstream_commit();
        verify_commit(
            &commit,
            &commit.repo,
            &commit.space,
            &response(&headers, UPSTREAM_KEY, &secret),
        )
        .unwrap();
    }

    #[test]
    fn formats_upstream_commit_field() {
        let mut commit = commit();
        commit.rev = "3kbcq3p7ad400".into();
        assert_eq!(
            httpsig::serialize_dictionary(&commit_mac_field(&commit).unwrap()),
            r#"ver=1, repo="did:example:alice", space="at:space/did:example:space/app.bsky.group/test", rev="3kbcq3p7ad400", data=:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=:"#
        );
    }

    #[test]
    fn accepts_optional_signature_parameters() {
        let secret = upstream_secret();
        for params in [
            r#"("atproto-space-commit";sf);keyid="did:key:zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169";tag="atproto-space-commit";created=1700000000"#,
            r#"("atproto-space-commit";sf);tag="atproto-space-commit""#,
            r#"("atproto-space-commit";sf);alg="hmac-sha256";tag="atproto-space-commit""#,
        ] {
            let headers = commit_headers_with(params, &secret);
            verify_commit_mac(&response(&headers, UPSTREAM_KEY, &secret), &commit()).unwrap();
        }
    }

    #[test]
    fn rejects_mismatched_signature_parameters() {
        let secret = upstream_secret();
        let headers = commit_headers_with(
            r#"("atproto-space-commit";sf);keyid="did:key:zDnOther";tag="atproto-space-commit""#,
            &secret,
        );
        assert_eq!(
            commit_err(&headers, &secret),
            "signature keyid does not match the expected key"
        );
        let headers = commit_headers_with(
            r#"("atproto-space-commit";sf);alg="hmac-sha512";tag="atproto-space-commit""#,
            &secret,
        );
        assert_eq!(
            commit_err(&headers, &secret),
            "signature algorithm must be hmac-sha256"
        );
        let headers = commit_headers_with(
            r#"("atproto-space-commit");tag="atproto-space-commit""#,
            &secret,
        );
        assert_eq!(
            commit_err(&headers, &secret),
            "signature must cover exactly (\"atproto-space-commit\";sf), in order"
        );
    }

    #[test]
    fn rejects_wrong_keys_and_altered_responses() {
        let secret = upstream_secret();
        let mac = create_commit_mac_headers(
            &commit(),
            &request(MacProfile::Commit, UPSTREAM_KEY),
            &secret,
        )
        .unwrap();
        let good = headers(&mac);
        let resp = response(&good, UPSTREAM_KEY, &secret);
        verify_commit_mac(&resp, &commit()).unwrap();

        assert_eq!(commit_err(&good, &[7; 32]), "MAC does not match");

        let mut altered = good.clone();
        set(
            &mut altered,
            "atproto-space-commit",
            &mac.covered.replace(REV, "3kbcq3p7ad42c"),
        );
        assert_eq!(commit_err(&altered, &secret), "MAC does not match");

        // A covered field with extra members still has to match the MAC.
        let mut extended = good.clone();
        set(
            &mut extended,
            "atproto-space-commit",
            &format!("{}, extra=1", mac.covered),
        );
        assert_eq!(commit_err(&extended, &secret), "MAC does not match");

        let mut missing = good.clone();
        missing.remove("atproto-space-commit");
        assert_eq!(
            commit_err(&missing, &secret),
            "missing or malformed atproto-space-commit header"
        );

        let mut unsigned = good.clone();
        unsigned.remove(SIGNATURE_HEADER);
        assert_eq!(
            commit_err(&unsigned, &secret),
            "missing or malformed signature headers"
        );

        // The body's commit must be the one the MAC covers.
        let mut other = commit();
        other.data = [2; 32];
        let e = verify_commit_mac(&resp, &other).unwrap_err();
        assert_eq!(e, SpaceError::mac("commit does not match its MAC"));
    }

    #[test]
    fn rejects_the_other_profile() {
        let secret = upstream_secret();
        let uri = format!("{SPACE}/{REPO}/app.bsky.feed.post/3kbcq3p7ad401");
        let cid = "bafyreie5737gdxlw5i64vzichcalba3z2v5n6icifvx5xytvske7mr3hpm";
        let record_request = request(MacProfile::Record, UPSTREAM_KEY);
        let record_mac = create_record_mac_headers(&uri, cid, &record_request, &secret).unwrap();
        let record_headers = headers(&record_mac);
        assert_eq!(
            commit_err(&record_headers, &secret),
            "missing or malformed signature with tag \"atproto-space-commit\""
        );
        verify_record_mac(&response(&record_headers, UPSTREAM_KEY, &secret), &uri, cid).unwrap();

        let e = create_commit_mac_headers(&commit(), &record_request, &secret).unwrap_err();
        assert_eq!(e.code(), "InvalidSpaceMac");
    }

    #[test]
    fn checks_commit_binding_before_mac() {
        let secret = upstream_secret();
        let mac = create_commit_mac_headers(
            &commit(),
            &request(MacProfile::Commit, UPSTREAM_KEY),
            &secret,
        )
        .unwrap();
        let headers = headers(&mac);
        let resp = response(&headers, UPSTREAM_KEY, &secret);
        let err =
            |repo: &str, space: &str| verify_commit(&commit(), repo, space, &resp).unwrap_err();
        assert_eq!(
            err("did:example:bob", SPACE),
            SpaceError::repo("commit is for another repo: did:example:alice")
        );
        assert_eq!(
            err(REPO, "at:space/did:example:space/app.bsky.group/other"),
            SpaceError::repo(format!("commit is for another space: {SPACE}"))
        );
        let mut v2 = commit();
        v2.ver = 2;
        assert_eq!(
            verify_commit(&v2, REPO, SPACE, &resp).unwrap_err(),
            SpaceError::repo("unsupported commit version")
        );
        verify_commit(&commit(), REPO, SPACE, &resp).unwrap();
    }

    fn map(entries: &[(&str, &str)]) -> DagCborObject {
        DagCborObject::new_map(
            entries
                .iter()
                .map(|(k, v)| (k.to_string(), DagCborObject::new_text(v.to_string())))
                .collect(),
        )
    }

    fn records() -> Vec<(SerializedRecord, CidV1)> {
        [
            ("app.bsky.feed.like", "3kbcq3p7ad403", "subject", "at://x"),
            ("app.bsky.feed.post", "3kbcq3p7ad401", "text", "hello"),
            ("app.bsky.feed.post", "3kbcq3p7ad402", "text", "world"),
        ]
        .into_iter()
        .map(|(c, r, k, v)| serialize_record(c, r, &map(&[(k, v)])).unwrap())
        .collect()
    }

    fn commit_for(records: &[(SerializedRecord, CidV1)]) -> SpaceCommit {
        let mut hash = LtHash::new();
        for (r, cid) in records {
            hash.add(&format_record_element(
                &r.collection,
                &r.rkey,
                cid.get_base32(),
            ));
        }
        SpaceCommit {
            data: hash.digest(),
            ..commit()
        }
    }

    // The responder: a host holding a KEM key, answering one MAC request.
    struct Host {
        kem_key: SecretKey,
    }

    impl Host {
        fn respond(
            &self,
            request: &HeaderMap,
            profile: MacProfile,
            mac: impl FnOnce(&MacRequest, &[u8]) -> MacHeaders,
        ) -> HeaderMap {
            let request = mac_request_from_headers(request, profile).unwrap().unwrap();
            let secret = decapsulate(&self.kem_key, &request.key_share).unwrap();
            headers(&mac(&request, secret.as_bytes()))
        }
    }

    // The requester: a fresh key share and request for each read.
    fn request_headers(
        host: &Host,
        profile: MacProfile,
    ) -> (HeaderMap, crate::space::Encapsulation) {
        let exchange = encapsulate(&kem_did_key(&host.kem_key.public_key())).unwrap();
        let mut headers = HeaderMap::new();
        set(
            &mut headers,
            ACCEPT_SIGNATURE_HEADER,
            &format_mac_request(profile, &exchange.key_share).unwrap(),
        );
        (headers, exchange)
    }

    #[test]
    fn authenticates_reads_end_to_end() {
        let host = Host {
            kem_key: SecretKey::generate(),
        };
        let records = records();
        let commit = commit_for(&records);

        // A commit read.
        let (req, exchange) = request_headers(&host, MacProfile::Commit);
        let resp = host.respond(&req, MacProfile::Commit, |r, s| {
            create_commit_mac_headers(&commit, r, s).unwrap()
        });
        let mac = response(&resp, &exchange.key_share, exchange.secret.as_bytes());
        verify_commit(&commit, REPO, SPACE, &mac).unwrap();

        // A record read.
        let (record, cid) = &records[1];
        let uri = format!("{SPACE}/{REPO}/{}/{}", record.collection, record.rkey);
        let value = DagCborObject::from_bytes(&record.bytes).unwrap();
        let (req, exchange) = request_headers(&host, MacProfile::Record);
        let resp = host.respond(&req, MacProfile::Record, |r, s| {
            create_record_mac_headers(&uri, cid.get_base32(), r, s).unwrap()
        });
        let mac = response(&resp, &exchange.key_share, exchange.secret.as_bytes());
        let returned = ReturnedRecord {
            uri: &uri,
            cid: cid.get_base32(),
            value: &value,
        };
        verify_record(&returned, &uri, &mac).unwrap();

        let other = map(&[("text", "goodbye")]);
        let e = verify_record(
            &ReturnedRecord {
                value: &other,
                ..returned
            },
            &uri,
            &mac,
        )
        .unwrap_err();
        assert_eq!(e, SpaceError::repo("record value does not match its cid"));
        let other_uri = uri.replace("3kbcq3p7ad401", "3kbcq3p7ad402");
        let e = verify_record(&returned, &other_uri, &mac).unwrap_err();
        assert_eq!(
            e,
            SpaceError::repo(format!("record is not the one requested: {uri}"))
        );
        let other_cid = records[2].1.get_base32();
        let e = verify_record(
            &ReturnedRecord {
                cid: other_cid,
                ..returned
            },
            &uri,
            &mac,
        )
        .unwrap_err();
        assert_eq!(e, SpaceError::mac("record does not match its MAC"));
        let e = verify_record(
            &ReturnedRecord {
                cid: "bafy",
                ..returned
            },
            &uri,
            &mac,
        )
        .unwrap_err();
        assert_eq!(e, SpaceError::repo("invalid record cid"));

        // A STAR snapshot read.
        let star = write_repo_star(Vec::new(), &commit, records.iter().map(|(r, _)| r)).unwrap();
        let (req, exchange) = request_headers(&host, MacProfile::Commit);
        let resp = host.respond(&req, MacProfile::Commit, |r, s| {
            create_commit_mac_headers(&commit, r, s).unwrap()
        });
        let mac = response(&resp, &exchange.key_share, exchange.secret.as_bytes());
        let (read_commit, read) = read_verified_repo_star(&star[..], REPO, SPACE, &mac).unwrap();
        assert_eq!(read_commit, commit);
        assert_eq!(read.len(), records.len());

        // A snapshot of other records fails, though internally consistent.
        let fewer = &records[..2];
        let other_star =
            write_repo_star(Vec::new(), &commit_for(fewer), fewer.iter().map(|(r, _)| r)).unwrap();
        let e = read_verified_repo_star(&other_star[..], REPO, SPACE, &mac).unwrap_err();
        assert_eq!(e, SpaceError::mac("commit does not match its MAC"));

        // The secret is bound to this exchange: another key share's secret fails.
        let (_, stale) = request_headers(&host, MacProfile::Commit);
        let mac = response(&resp, &exchange.key_share, stale.secret.as_bytes());
        let e = open_verified_repo_star(&star[..], REPO, SPACE, &mac)
            .err()
            .unwrap();
        assert_eq!(e, SpaceError::mac("MAC does not match"));
    }
}
