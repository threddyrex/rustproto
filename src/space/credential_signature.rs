//! HTTP message signatures for space credential use.
//!
//! A request authorized by a space credential carries the credential in
//! `Authorization` and the DID it is addressed to in `Atproto-Space-Audience`,
//! and is signed (RFC 9421) by the P-256 key the credential is bound to (its
//! `cnf.kid`). The signature covers exactly those two fields, in that order,
//! and is identified by `tag="atproto-space-credential"` under any label.
//!
//! The expected audience comes from the operation: the repo DID for repo
//! reads, the authority DID for host reads. See
//! [`verify_credential_sig_for_audience`].
//!
//! Reference: upstream `packages/space/src/http-signature.ts`.

use http::HeaderMap;
use http::header::{AUTHORIZATION, HeaderName, HeaderValue};
use p256::ecdsa::{SigningKey, VerifyingKey};
use sfv::{Item, Parameters, key_ref};

use crate::httpsig::{
    self, ALG_ECDSA_P256_SHA256, ECDSA_P256_SIGNATURE_LENGTH, HttpSigError, SIGNATURE_HEADER,
    SIGNATURE_INPUT_HEADER, SignatureRequirements,
};

/// The label for signatures created here. Verification ignores labels.
pub const SPACE_SIGNATURE_LABEL: &str = "sig";
/// The `tag` identifying a space credential signature.
pub const SPACE_SIGNATURE_TAG: &str = "atproto-space-credential";
/// The signature algorithm of a space credential signature.
pub const SPACE_SIGNATURE_ALG: &str = ALG_ECDSA_P256_SHA256;
/// The field naming the DID a credential use is addressed to.
pub const SPACE_AUDIENCE_HEADER: &str = "atproto-space-audience";
/// The `Authorization` scheme for space credentials. Matched case-insensitively.
pub const SPACE_CREDENTIAL_AUTH_SCHEME: &str = "Atproto-Space-Credential";

const P256_PUBLIC_KEY_PREFIX: [u8; 2] = [0x80, 0x24];
const DID_KEY_PREFIX: &str = "did:key:z";

/// A signature over a credential use, ready for the `Signature-Input` and
/// `Signature` fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceSig {
    /// The serialized signature parameters (the `Signature-Input` member value).
    pub signature_input: String,
    /// The 64-byte `r || s` signature.
    pub signature: [u8; ECDSA_P256_SIGNATURE_LENGTH],
}

/// The fields of a request authorized by a space credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceSigHeaders {
    pub authorization: String,
    pub audience: String,
    pub signature_input: String,
    pub signature: String,
}

impl SpaceSigHeaders {
    /// Set these fields on `headers`, replacing any existing values.
    pub fn apply(&self, headers: &mut HeaderMap) -> Result<(), HttpSigError> {
        let fields = [
            (AUTHORIZATION, &self.authorization),
            (
                HeaderName::from_static(SPACE_AUDIENCE_HEADER),
                &self.audience,
            ),
            (
                HeaderName::from_static(SIGNATURE_INPUT_HEADER),
                &self.signature_input,
            ),
            (HeaderName::from_static(SIGNATURE_HEADER), &self.signature),
        ];
        for (name, value) in fields {
            let value = HeaderValue::from_str(value)
                .map_err(|_| HttpSigError::new(format!("invalid \"{name}\" field value")))?;
            headers.insert(name, value);
        }
        Ok(())
    }
}

/// The covered components: `("authorization" "atproto-space-audience")`.
pub fn credential_components() -> [Item; 2] {
    [
        httpsig::component(AUTHORIZATION.as_str()).expect("valid component"),
        httpsig::component(SPACE_AUDIENCE_HEADER).expect("valid component"),
    ]
}

/// Sign a credential use: the exact `authorization` value presenting the
/// credential and the `audience` DID it is addressed to.
pub fn create_space_sig(
    authorization: &str,
    audience: &str,
    key: &SigningKey,
) -> Result<SpaceSig, HttpSigError> {
    let components = credential_components();
    let mut params = Parameters::new();
    params.insert(
        key_ref("tag").to_owned(),
        httpsig::string_param(SPACE_SIGNATURE_TAG)?,
    );
    let signature_input = httpsig::signature_params(&components, &params);
    let base = httpsig::signature_base(&components, &[authorization, audience], &signature_input)?;
    let signature = httpsig::sign_ecdsa_p256_sha256(key, &base)?;
    Ok(SpaceSig {
        signature_input,
        signature,
    })
}

/// Create the authorization, audience, and signature fields for a request.
pub fn create_space_sig_headers(
    authorization: &str,
    audience: &str,
    key: &SigningKey,
) -> Result<SpaceSigHeaders, HttpSigError> {
    let SpaceSig {
        signature_input,
        signature,
    } = create_space_sig(authorization, audience, key)?;
    Ok(SpaceSigHeaders {
        authorization: authorization.to_string(),
        audience: audience.to_string(),
        signature_input: httpsig::signature_input_member(SPACE_SIGNATURE_LABEL, &signature_input)?,
        signature: httpsig::signature_member(SPACE_SIGNATURE_LABEL, &signature)?,
    })
}

/// A verified credential use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedSpaceSig {
    /// The `Authorization` value, exactly as signed.
    pub authorization: String,
    /// The `Atproto-Space-Audience` value, exactly as signed.
    pub audience: String,
}

/// Verify the signature on a request authorized by a space credential against
/// the P-256 `did:key` the credential is bound to. The audience is returned
/// unchecked; see [`verify_credential_sig_for_audience`].
pub fn verify_credential_sig(
    headers: &HeaderMap,
    key_id: &str,
) -> Result<VerifiedSpaceSig, HttpSigError> {
    let (authorization, audience) = credential_values(headers)?;
    let components = credential_components();
    let found = httpsig::find_signature_in_headers(
        headers,
        &SignatureRequirements {
            tag: SPACE_SIGNATURE_TAG,
            components: &components,
            alg: SPACE_SIGNATURE_ALG,
            key_id,
        },
    )?;
    let key = parse_p256_did_key(key_id)?;
    let base = httpsig::signature_base(
        &components,
        &[authorization, audience],
        &found.signature_params,
    )?;
    if !httpsig::verify_ecdsa_p256_sha256(&key, &base, &found.signature) {
        return Err(HttpSigError::new("invalid HTTP message signature"));
    }
    Ok(VerifiedSpaceSig {
        authorization: authorization.to_string(),
        audience: audience.to_string(),
    })
}

/// Verify a credential use as [`verify_credential_sig`] does, and that it is
/// addressed to `expected_audience`: the repo DID for repo reads, the
/// authority DID for host reads.
pub fn verify_credential_sig_for_audience(
    headers: &HeaderMap,
    key_id: &str,
    expected_audience: &str,
) -> Result<VerifiedSpaceSig, HttpSigError> {
    let verified = verify_credential_sig(headers, key_id)?;
    if verified.audience.trim_matches([' ', '\t']) != expected_audience {
        return Err(HttpSigError::new(
            "space audience does not match this request",
        ));
    }
    Ok(verified)
}

// The values a credential use covers, each required exactly once.
fn credential_values(headers: &HeaderMap) -> Result<(&str, &str), HttpSigError> {
    let required = |name: &str| match httpsig::single_field(headers, name)? {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(HttpSigError::new(format!(
            "missing or malformed \"{name}\" field"
        ))),
    };
    Ok((
        required(AUTHORIZATION.as_str())?,
        required(SPACE_AUDIENCE_HEADER)?,
    ))
}

/// The space credential presented in an `Authorization` value, if it uses the
/// `Atproto-Space-Credential` scheme (matched case-insensitively).
pub fn space_credential_from_authorization(authorization: &str) -> Option<&str> {
    let (scheme, credential) = authorization.trim_matches([' ', '\t']).split_once(' ')?;
    if !scheme.eq_ignore_ascii_case(SPACE_CREDENTIAL_AUTH_SCHEME) {
        return None;
    }
    let credential = credential.trim_start_matches(' ');
    (!credential.is_empty() && !credential.contains([' ', '\t'])).then_some(credential)
}

/// The `did:key` for a P-256 public key.
pub fn p256_did_key(key: &VerifyingKey) -> String {
    let mut bytes = P256_PUBLIC_KEY_PREFIX.to_vec();
    bytes.extend_from_slice(key.to_sec1_point(true).as_bytes());
    format!("{DID_KEY_PREFIX}{}", bs58::encode(bytes).into_string())
}

/// The P-256 public key in a `did:key`, the only kind a space credential can
/// be bound to.
pub fn parse_p256_did_key(key_id: &str) -> Result<VerifyingKey, HttpSigError> {
    let not_p256 = || HttpSigError::new("signature key must be a P-256 did:key");
    let encoded = key_id.strip_prefix(DID_KEY_PREFIX).ok_or_else(not_p256)?;
    let bytes = bs58::decode(encoded).into_vec().map_err(|_| not_p256())?;
    let key = bytes
        .strip_prefix(&P256_PUBLIC_KEY_PREFIX)
        .ok_or_else(not_p256)?;
    VerifyingKey::from_sec1_bytes(key).map_err(|_| not_p256())
}

/// Whether `key_id` is a P-256 `did:key`.
pub fn is_p256_did_key(key_id: &str) -> bool {
    parse_p256_did_key(key_id).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
    use p256::ecdsa::Signature;

    // Fixtures generated by @atproto/space 0.0.0-spaces-alpha-20261124235736 and
    // @atproto/crypto 0.5.8, signing with the RFC 9421 test-key-ecc-p256 key.
    const UPSTREAM_PRIVATE_KEY: &str = "UpuF81l-kOxbjf7T4mNSv0r5tN67Gim7rnf6EFpcYDs";
    const UPSTREAM_DID: &str = "did:key:zDnaeu17qkMASJ85C3awZDjW4u1HT48SN1QbKFJ6Yhr8LXdV9";
    const UPSTREAM_AUTHORIZATION: &str = "Atproto-Space-Credential eyJhbGciOiJFUzI1NiIsInR5cCI6ImF0cHJvdG8tc3BhY2UtY3JlZGVudGlhbCtqd3QifQ.eyJpc3MiOiJkaWQ6cGxjOmF1dGhvcml0eSJ9.c2lnbmF0dXJl";
    const UPSTREAM_AUDIENCE: &str = "did:plc:ewvi7nxzyoun6zhxrhs64oiz";
    const UPSTREAM_SIGNATURE_INPUT: &str =
        r#"sig=("authorization" "atproto-space-audience");tag="atproto-space-credential""#;
    const UPSTREAM_SIGNATURE: &str = "sig=:mhgCTGqG7MQaEmC2ni8KA51Np/eDHYsopi29GFSf2RAmQridKJOMUgRl3AXcb4gV8Nkge5GhQyG3cFriv5S1gw==:";

    // Signed here with UPSTREAM_PRIVATE_KEY under a non-default label and extra
    // parameters, and verified by upstream verifyCredentialSig.
    const RUST_SIGNATURE_INPUT: &str = r#"other=("authorization" "atproto-space-audience");created=1618884473;keyid="did:key:zDnaeu17qkMASJ85C3awZDjW4u1HT48SN1QbKFJ6Yhr8LXdV9";alg="ecdsa-p256-sha256";tag="atproto-space-credential""#;
    const RUST_SIGNATURE: &str = "other=:a6A4rGBlMkenHci/5UpB5cQM+aKUR5XlSdm1TCw5SdwGc+N/6zq+a59E7lGt7JjLZQYob8tc1bX4sdALj4FxtA==:";

    fn upstream_key() -> SigningKey {
        SigningKey::from_slice(&URL_SAFE_NO_PAD.decode(UPSTREAM_PRIVATE_KEY).unwrap()).unwrap()
    }

    fn other_key() -> SigningKey {
        SigningKey::from_slice(&[7u8; 32]).unwrap()
    }

    fn headers(fields: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in fields {
            headers.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    fn upstream_headers() -> HeaderMap {
        headers(&[
            ("authorization", UPSTREAM_AUTHORIZATION),
            ("atproto-space-audience", UPSTREAM_AUDIENCE),
            ("signature-input", UPSTREAM_SIGNATURE_INPUT),
            ("signature", UPSTREAM_SIGNATURE),
        ])
    }

    fn with(mut headers: HeaderMap, name: &str, value: &str) -> HeaderMap {
        headers.insert(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
        headers
    }

    fn error(headers: &HeaderMap) -> String {
        verify_credential_sig(headers, UPSTREAM_DID).unwrap_err().0
    }

    // Sign the upstream credential use with `signature_input` (a full member),
    // as a client choosing its own label and parameters would.
    fn sign_input(signature_input: &str, key: &SigningKey) -> HeaderMap {
        let dictionary = httpsig::parse_dictionary(signature_input).unwrap();
        let (label, member) = dictionary.iter().next().unwrap();
        let sfv::ListEntry::InnerList(params) = member else {
            panic!()
        };
        let params = httpsig::serialize_inner_list(params);
        let base = httpsig::signature_base(
            &credential_components(),
            &[UPSTREAM_AUTHORIZATION, UPSTREAM_AUDIENCE],
            &params,
        )
        .unwrap();
        let signature = httpsig::sign_ecdsa_p256_sha256(key, &base).unwrap();
        let upstream = upstream_headers();
        let headers = with(upstream, "signature-input", signature_input);
        with(
            headers,
            "signature",
            &httpsig::signature_member(label.as_str(), &signature).unwrap(),
        )
    }

    #[test]
    fn derives_the_upstream_did_key() {
        let key = upstream_key();
        assert_eq!(p256_did_key(key.verifying_key()), UPSTREAM_DID);
        assert_eq!(
            &parse_p256_did_key(UPSTREAM_DID).unwrap(),
            key.verifying_key()
        );
        assert!(is_p256_did_key(UPSTREAM_DID));
        // secp256k1 (multicodec 0xe7 0x01).
        assert!(!is_p256_did_key(
            "did:key:zQ3shokFTS3brHcDQrn82RUDfCZESWL1ZdCEJwekUDPQiYBme"
        ));
        assert!(!is_p256_did_key("did:plc:ewvi7nxzyoun6zhxrhs64oiz"));
        assert!(!is_p256_did_key("did:key:zDnae"));
    }

    #[test]
    fn signs_identically_to_upstream() {
        let signed =
            create_space_sig_headers(UPSTREAM_AUTHORIZATION, UPSTREAM_AUDIENCE, &upstream_key())
                .unwrap();
        assert_eq!(signed.signature_input, UPSTREAM_SIGNATURE_INPUT);
        assert_eq!(signed.signature, UPSTREAM_SIGNATURE);
    }

    #[test]
    fn verifies_upstream_signature() {
        let verified = verify_credential_sig(&upstream_headers(), UPSTREAM_DID).unwrap();
        assert_eq!(verified.authorization, UPSTREAM_AUTHORIZATION);
        assert_eq!(verified.audience, UPSTREAM_AUDIENCE);
    }

    #[test]
    fn verifies_own_signature_round_trip() {
        let key = other_key();
        let did = p256_did_key(key.verifying_key());
        let signed =
            create_space_sig_headers("atproto-space-credential abc", "did:web:example.com", &key)
                .unwrap();
        let mut headers = HeaderMap::new();
        signed.apply(&mut headers).unwrap();
        verify_credential_sig(&headers, &did).unwrap();
        assert!(verify_credential_sig(&headers, UPSTREAM_DID).is_err());
    }

    #[test]
    fn verifies_any_label_with_optional_parameters() {
        let headers = sign_input(RUST_SIGNATURE_INPUT, &upstream_key());
        assert_eq!(headers.get("signature").unwrap(), RUST_SIGNATURE);
        verify_credential_sig(&headers, UPSTREAM_DID).unwrap();
        // Parameters are covered even though they are not interpreted.
        let changed = RUST_SIGNATURE_INPUT.replace("created=1618884473", "created=1618884474");
        assert_eq!(
            error(&with(headers, "signature-input", &changed)),
            "invalid HTTP message signature"
        );
    }

    #[test]
    fn accepts_high_s_and_rejects_der() {
        let signatures = httpsig::parse_dictionary(UPSTREAM_SIGNATURE).unwrap();
        let sfv::ListEntry::Item(item) = &signatures[0] else {
            panic!()
        };
        let low_s = Signature::from_slice(item.bare_item.as_byte_sequence().unwrap()).unwrap();
        let (r, s) = low_s.split_scalars();
        let high_s = Signature::from_scalars(r, -*s).unwrap();
        let high_s = httpsig::signature_member("sig", &high_s.to_bytes()).unwrap();
        verify_credential_sig(
            &with(upstream_headers(), "signature", &high_s),
            UPSTREAM_DID,
        )
        .unwrap();

        let der = httpsig::signature_member("sig", &low_s.to_der().to_bytes()).unwrap();
        assert_eq!(
            error(&with(upstream_headers(), "signature", &der)),
            "invalid HTTP message signature"
        );
    }

    #[test]
    fn trims_whitespace_around_covered_values() {
        let headers = with(
            upstream_headers(),
            "atproto-space-audience",
            &format!(" {UPSTREAM_AUDIENCE}\t"),
        );
        verify_credential_sig(&headers, UPSTREAM_DID).unwrap();
        verify_credential_sig_for_audience(&headers, UPSTREAM_DID, UPSTREAM_AUDIENCE).unwrap();
    }

    #[test]
    fn checks_the_expected_audience() {
        verify_credential_sig_for_audience(&upstream_headers(), UPSTREAM_DID, UPSTREAM_AUDIENCE)
            .unwrap();
        let error = verify_credential_sig_for_audience(
            &upstream_headers(),
            UPSTREAM_DID,
            "did:plc:authority",
        );
        assert_eq!(
            error.unwrap_err().0,
            "space audience does not match this request"
        );
    }

    #[test]
    fn rejects_altered_covered_fields() {
        let altered = format!("{UPSTREAM_AUTHORIZATION}x");
        assert_eq!(
            error(&with(upstream_headers(), "authorization", &altered)),
            "invalid HTTP message signature"
        );
        let altered = with(
            upstream_headers(),
            "atproto-space-audience",
            "did:plc:other",
        );
        assert_eq!(error(&altered), "invalid HTTP message signature");
        // The authorization value is covered exactly, including its scheme's case.
        let altered =
            UPSTREAM_AUTHORIZATION.replace("Atproto-Space-Credential", "atproto-space-credential");
        assert_eq!(
            error(&with(upstream_headers(), "authorization", &altered)),
            "invalid HTTP message signature"
        );
    }

    #[test]
    fn rejects_missing_or_duplicate_covered_fields() {
        for name in ["authorization", "atproto-space-audience"] {
            let expected = format!("missing or malformed \"{name}\" field");
            let mut missing = upstream_headers();
            missing.remove(name);
            assert_eq!(error(&missing), expected);
            assert_eq!(error(&with(upstream_headers(), name, "")), expected);
            let mut duplicate = upstream_headers();
            let value = duplicate.get(name).unwrap().clone();
            duplicate.append(HeaderName::from_bytes(name.as_bytes()).unwrap(), value);
            assert_eq!(error(&duplicate), expected);
        }
    }

    #[test]
    fn rejects_missing_or_unparseable_signature_fields() {
        for name in ["signature-input", "signature"] {
            let mut missing = upstream_headers();
            missing.remove(name);
            assert_eq!(error(&missing), "missing or malformed signature headers");
        }
        let unparseable = with(upstream_headers(), "signature-input", "sig=(");
        assert_eq!(
            error(&unparseable),
            "missing or malformed signature headers"
        );
    }

    #[test]
    fn selects_by_tag_alone() {
        let untagged = UPSTREAM_SIGNATURE_INPUT.replace(r#";tag="atproto-space-credential""#, "");
        let expected = r#"missing or malformed signature with tag "atproto-space-credential""#;
        assert_eq!(
            error(&with(upstream_headers(), "signature-input", &untagged)),
            expected
        );
        let other = UPSTREAM_SIGNATURE_INPUT.replace("atproto-space-credential", "other");
        assert_eq!(
            error(&with(upstream_headers(), "signature-input", &other)),
            expected
        );
        let unsigned = with(upstream_headers(), "signature", "other=:AAAA:");
        assert_eq!(error(&unsigned), expected);
        let not_bytes = with(upstream_headers(), "signature", "sig=\"abc\"");
        assert_eq!(error(&not_bytes), expected);

        // An unrelated signature alongside is ignored.
        let mut headers = upstream_headers();
        headers.append(
            "signature-input",
            r#"a=("authorization");tag="unrelated""#.parse().unwrap(),
        );
        headers.append("signature", "a=:AAAA:".parse().unwrap());
        verify_credential_sig(&headers, UPSTREAM_DID).unwrap();

        let mut ambiguous = upstream_headers();
        ambiguous.append(
            "signature-input",
            UPSTREAM_SIGNATURE_INPUT
                .replacen("sig=", "sig2=", 1)
                .parse()
                .unwrap(),
        );
        ambiguous.append(
            "signature",
            UPSTREAM_SIGNATURE
                .replacen("sig=", "sig2=", 1)
                .parse()
                .unwrap(),
        );
        assert_eq!(
            error(&ambiguous),
            r#"more than one signature with tag "atproto-space-credential""#
        );
    }

    #[test]
    fn requires_exactly_the_credential_components() {
        let expected =
            r#"signature must cover exactly ("authorization" "atproto-space-audience"), in order"#;
        for input in [
            r#"sig=("atproto-space-audience" "authorization");tag="atproto-space-credential""#,
            r#"sig=("authorization");tag="atproto-space-credential""#,
            r#"sig=("authorization" "atproto-space-audience" "date");tag="atproto-space-credential""#,
            r#"sig=("authorization";sf "atproto-space-audience");tag="atproto-space-credential""#,
        ] {
            assert_eq!(
                error(&with(upstream_headers(), "signature-input", input)),
                expected
            );
        }
    }

    #[test]
    fn checks_optional_alg_and_keyid() {
        let key = upstream_key();
        let tagged =
            r#"sig=("authorization" "atproto-space-audience");tag="atproto-space-credential""#;
        let wrong_alg = sign_input(&format!(r#"{tagged};alg="hmac-sha256""#), &key);
        assert_eq!(
            error(&wrong_alg),
            "signature algorithm must be ecdsa-p256-sha256"
        );
        let wrong_keyid = sign_input(&format!(r#"{tagged};keyid="did:key:zOther""#), &key);
        assert_eq!(
            error(&wrong_keyid),
            "signature keyid does not match the expected key"
        );
    }

    #[test]
    fn rejects_other_keys() {
        let headers = sign_input(UPSTREAM_SIGNATURE_INPUT, &other_key());
        assert_eq!(error(&headers), "invalid HTTP message signature");
        let secp256k1 = "did:key:zQ3shokFTS3brHcDQrn82RUDfCZESWL1ZdCEJwekUDPQiYBme";
        assert_eq!(
            verify_credential_sig(&upstream_headers(), secp256k1)
                .unwrap_err()
                .0,
            "signature key must be a P-256 did:key"
        );
    }

    #[test]
    fn signatures_use_padded_standard_base64() {
        let signatures = httpsig::parse_dictionary(UPSTREAM_SIGNATURE).unwrap();
        let sfv::ListEntry::Item(item) = &signatures[0] else {
            panic!()
        };
        let bytes = item.bare_item.as_byte_sequence().unwrap();
        assert_eq!(bytes.len(), 64);
        assert_eq!(
            UPSTREAM_SIGNATURE,
            format!("sig=:{}:", STANDARD.encode(bytes))
        );
    }

    #[test]
    fn recognizes_the_credential_scheme_case_insensitively() {
        assert_eq!(
            space_credential_from_authorization("Atproto-Space-Credential a.b.c"),
            Some("a.b.c")
        );
        assert_eq!(
            space_credential_from_authorization("atproto-space-credential  a.b.c"),
            Some("a.b.c")
        );
        assert_eq!(
            space_credential_from_authorization("ATPROTO-SPACE-CREDENTIAL a.b.c "),
            Some("a.b.c")
        );
        assert_eq!(space_credential_from_authorization("DPoP a.b.c"), None);
        assert_eq!(
            space_credential_from_authorization("Atproto-Space-Credential"),
            None
        );
        assert_eq!(
            space_credential_from_authorization("Atproto-Space-Credential a b"),
            None
        );
    }
}
