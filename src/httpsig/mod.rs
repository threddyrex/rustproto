//! HTTP Message Signatures (RFC 9421), limited to what atproto uses.
//!
//! Applications identify their signature by a `tag` parameter rather than by
//! label, since labels carry no meaning (RFC 9421 §7.2.5). Covered components
//! are header fields; derived components (`@method`, `@authority`, ...) are not
//! resolved from a message here, though callers may pass their values.
//!
//! Field values are parsed and serialized as RFC 9651 structured fields with
//! the `sfv` crate. Signatures use ECDSA P-256 with SHA-256 (64-byte `r || s`)
//! or HMAC-SHA256.
//!
//! References:
//! - <https://www.rfc-editor.org/rfc/rfc9421>
//! - <https://www.rfc-editor.org/rfc/rfc9651>

use hmac::{Hmac, Mac};
use http::HeaderMap;
use p256::ecdsa::signature::hazmat::{PrehashSigner, PrehashVerifier};
use p256::ecdsa::{Signature, SigningKey, VerifyingKey};
use sfv::{
    BareItem, Dictionary, FieldType, InnerList, Item, KeyRef, List, ListEntry, Parameters, Parser,
    StringRef, key_ref,
};
use sha2::{Digest, Sha256};

/// The `Signature-Input` field name.
pub const SIGNATURE_INPUT_HEADER: &str = "signature-input";
/// The `Signature` field name.
pub const SIGNATURE_HEADER: &str = "signature";
/// The `Accept-Signature` field name.
pub const ACCEPT_SIGNATURE_HEADER: &str = "accept-signature";
/// RFC 9421 algorithm name for ECDSA P-256 with SHA-256.
pub const ALG_ECDSA_P256_SHA256: &str = "ecdsa-p256-sha256";
/// RFC 9421 algorithm name for HMAC-SHA256.
pub const ALG_HMAC_SHA256: &str = "hmac-sha256";
/// Length of an ECDSA P-256 signature in `r || s` form.
pub const ECDSA_P256_SIGNATURE_LENGTH: usize = 64;
/// Length of an HMAC-SHA256 tag.
pub const HMAC_SHA256_LENGTH: usize = 32;

/// A signature that could not be created, found, or verified.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct HttpSigError(pub String);

impl HttpSigError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub type Result<T> = std::result::Result<T, HttpSigError>;

/// What an application requires of its signature.
#[derive(Debug, Clone)]
pub struct SignatureRequirements<'a> {
    /// The `tag` parameter identifying the application's signature.
    pub tag: &'a str,
    /// The exact covered components, in order.
    pub components: &'a [Item],
    /// The algorithm an optional `alg` parameter must name.
    pub alg: &'a str,
    /// The key an optional `keyid` parameter must name.
    pub key_id: &'a str,
}

/// A signature selected by tag from a message's signature fields.
#[derive(Debug, Clone, PartialEq)]
pub struct FoundSignature {
    /// The label it was found under.
    pub label: String,
    /// Its parsed `Signature-Input` member.
    pub params: InnerList,
    /// Its re-serialized `Signature-Input` member, the value of the
    /// `@signature-params` line in the signature base.
    pub signature_params: String,
    /// The signature bytes.
    pub signature: Vec<u8>,
}

/// A covered component naming a field or derived component, without parameters.
pub fn component(name: &str) -> Result<Item> {
    let name = StringRef::from_str(name)
        .map_err(|e| HttpSigError::new(format!("invalid component name {name:?}: {e}")))?;
    Ok(Item::new(name))
}

/// A covered component naming a structured field (the `sf` flag, RFC 9421
/// §2.1.1), whose value is covered in its canonical serialization.
pub fn sf_component(name: &str) -> Result<Item> {
    let mut item = component(name)?;
    item.params
        .insert(key_ref("sf").to_owned(), BareItem::Boolean(true));
    Ok(item)
}

/// A `String` parameter value, e.g. for `tag` or `keyid`.
pub fn string_param(value: &str) -> Result<BareItem> {
    StringRef::from_str(value)
        .map(BareItem::from)
        .map_err(|e| HttpSigError::new(format!("invalid parameter value {value:?}: {e}")))
}

/// Serialize an inner list, e.g. a `Signature-Input` member.
pub fn serialize_inner_list(inner_list: &InnerList) -> String {
    let list: List = vec![ListEntry::InnerList(inner_list.clone())];
    list.serialize().unwrap_or_default()
}

/// The serialized signature parameters for `components` with `params`, e.g.
/// `("authorization" "atproto-space-audience");tag="atproto-space-credential"`.
pub fn signature_params(components: &[Item], params: &Parameters) -> String {
    serialize_inner_list(&InnerList::with_params(components.to_vec(), params.clone()))
}

/// A covered component list without its parameters, e.g.
/// `("authorization" "atproto-space-audience")`.
pub fn format_components(components: &[Item]) -> String {
    serialize_inner_list(&InnerList::new(components.to_vec()))
}

/// The signature base (RFC 9421 §2.5) for a signature covering `components`,
/// whose values are given in order, under the serialized `signature_params`.
///
/// Values are stripped of leading and trailing whitespace. A value containing
/// a line break is rejected, since it could forge further lines of the base.
pub fn signature_base(
    components: &[Item],
    values: &[&str],
    signature_params: &str,
) -> Result<Vec<u8>> {
    if components.len() != values.len() {
        return Err(HttpSigError::new(
            "a value is required for each covered component",
        ));
    }
    let mut base = String::new();
    for (component, value) in components.iter().zip(values) {
        if value.contains(['\r', '\n']) {
            return Err(HttpSigError::new(
                "covered component values cannot contain line breaks",
            ));
        }
        base.push_str(&component.serialize());
        base.push_str(": ");
        base.push_str(value.trim_matches([' ', '\t']));
        base.push('\n');
    }
    if signature_params.contains(['\r', '\n']) {
        return Err(HttpSigError::new(
            "signature parameters cannot contain line breaks",
        ));
    }
    base.push_str("\"@signature-params\": ");
    base.push_str(signature_params);
    Ok(base.into_bytes())
}

/// Parse a structured dictionary field such as `Signature-Input`, `Signature`,
/// or `Accept-Signature`.
pub fn parse_dictionary(field: &str) -> Result<Dictionary> {
    Parser::new(field)
        .parse::<Dictionary>()
        .map_err(|e| HttpSigError::new(format!("malformed structured dictionary: {e}")))
}

/// Serialize a structured dictionary. An empty dictionary serializes as an
/// empty string.
pub fn serialize_dictionary(dictionary: &Dictionary) -> String {
    dictionary.serialize().unwrap_or_default()
}

/// The canonical value of a structured dictionary field, as covered by an
/// `sf` component.
pub fn canonical_dictionary(field: &str) -> Result<String> {
    Ok(serialize_dictionary(&parse_dictionary(field)?))
}

fn param_str<'a>(params: &'a Parameters, name: &KeyRef) -> Option<&'a str> {
    params
        .get(name)
        .and_then(BareItem::as_string)
        .map(StringRef::as_str)
}

/// The labels and inner lists of the members of a `Signature-Input` or
/// `Accept-Signature` dictionary tagged `tag`, in field order.
pub fn members_with_tag<'a>(members: &'a Dictionary, tag: &str) -> Vec<(&'a str, &'a InnerList)> {
    members
        .iter()
        .filter_map(|(label, member)| match member {
            ListEntry::InnerList(inner)
                if param_str(&inner.params, key_ref("tag")) == Some(tag) =>
            {
                Some((label.as_str(), inner))
            }
            _ => None,
        })
        .collect()
}

// The signature bytes under `label` in a `Signature` dictionary, if well formed.
fn get_signature<'a>(signatures: &'a Dictionary, label: &str) -> Option<&'a [u8]> {
    let ListEntry::Item(item) = signatures.get(key_ref(label))? else {
        return None;
    };
    if !item.params.is_empty() {
        return None;
    }
    item.bare_item.as_byte_sequence()
}

/// Find the one signature tagged `required.tag` in a message's
/// `Signature-Input` and `Signature` fields, and check it meets the
/// application's requirements. Other parameters, like `created`, are covered
/// by the signature but not interpreted.
pub fn find_signature(
    input_field: Option<&str>,
    signature_field: Option<&str>,
    required: &SignatureRequirements<'_>,
) -> Result<FoundSignature> {
    const MALFORMED: &str = "missing or malformed signature headers";
    let (Some(input_field), Some(signature_field)) = (input_field, signature_field) else {
        return Err(HttpSigError::new(MALFORMED));
    };
    let inputs = parse_dictionary(input_field).map_err(|_| HttpSigError::new(MALFORMED))?;
    let signatures = parse_dictionary(signature_field).map_err(|_| HttpSigError::new(MALFORMED))?;

    let tag = required.tag;
    let tagged = members_with_tag(&inputs, tag);
    if tagged.len() > 1 {
        return Err(HttpSigError::new(format!(
            "more than one signature with tag \"{tag}\""
        )));
    }
    let found = tagged
        .first()
        .and_then(|(label, inner)| Some((*label, *inner, get_signature(&signatures, label)?)));
    let Some((label, params, signature)) = found else {
        return Err(HttpSigError::new(format!(
            "missing or malformed signature with tag \"{tag}\""
        )));
    };

    let expected = format_components(required.components);
    if format_components(&params.items) != expected {
        return Err(HttpSigError::new(format!(
            "signature must cover exactly {expected}, in order"
        )));
    }
    if params.params.contains_key(key_ref("alg"))
        && param_str(&params.params, key_ref("alg")) != Some(required.alg)
    {
        return Err(HttpSigError::new(format!(
            "signature algorithm must be {}",
            required.alg
        )));
    }
    if params.params.contains_key(key_ref("keyid"))
        && param_str(&params.params, key_ref("keyid")) != Some(required.key_id)
    {
        return Err(HttpSigError::new(
            "signature keyid does not match the expected key",
        ));
    }

    Ok(FoundSignature {
        label: label.to_string(),
        params: params.clone(),
        signature_params: serialize_inner_list(params),
        signature: signature.to_vec(),
    })
}

/// A `Signature-Input` (or `Accept-Signature`) member, `label=params`.
pub fn signature_input_member(label: &str, signature_params: &str) -> Result<String> {
    validate_label(label)?;
    Ok(format!("{label}={signature_params}"))
}

/// A `Signature` member, `label=:base64:`, in padded standard base64.
pub fn signature_member(label: &str, signature: &[u8]) -> Result<String> {
    validate_label(label)?;
    let mut dictionary = Dictionary::new();
    dictionary.insert(key_ref(label).to_owned(), Item::new(signature).into());
    Ok(serialize_dictionary(&dictionary))
}

fn validate_label(label: &str) -> Result<()> {
    KeyRef::from_str(label)
        .map(|_| ())
        .map_err(|e| HttpSigError::new(format!("invalid signature label {label:?}: {e}")))
}

/// The value of a field that must appear at most once: `Ok(None)` when absent,
/// an error when repeated or not visible ASCII.
pub fn single_field<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    let malformed = || HttpSigError::new(format!("missing or malformed \"{name}\" field"));
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(malformed());
    }
    value.to_str().map(Some).map_err(|_| malformed())
}

/// The combined value of a field that may span several field lines, joined
/// with `", "` (RFC 9110 §5.3), or `Ok(None)` when absent.
pub fn combined_field(headers: &HeaderMap, name: &str) -> Result<Option<String>> {
    let mut combined: Option<String> = None;
    for value in headers.get_all(name) {
        let value = value
            .to_str()
            .map_err(|_| HttpSigError::new(format!("missing or malformed \"{name}\" field")))?;
        match &mut combined {
            Some(combined) => {
                combined.push_str(", ");
                combined.push_str(value);
            }
            None => combined = Some(value.to_string()),
        }
    }
    Ok(combined)
}

/// Find the one signature tagged `required.tag` in a message's headers.
pub fn find_signature_in_headers(
    headers: &HeaderMap,
    required: &SignatureRequirements<'_>,
) -> Result<FoundSignature> {
    let malformed = |_| HttpSigError::new("missing or malformed signature headers");
    let inputs = combined_field(headers, SIGNATURE_INPUT_HEADER).map_err(malformed)?;
    let signatures = combined_field(headers, SIGNATURE_HEADER).map_err(malformed)?;
    find_signature(inputs.as_deref(), signatures.as_deref(), required)
}

/// Sign `base` with ECDSA P-256/SHA-256, deterministically (RFC 6979), as a
/// 64-byte low-S `r || s` signature.
pub fn sign_ecdsa_p256_sha256(
    key: &SigningKey,
    base: &[u8],
) -> Result<[u8; ECDSA_P256_SIGNATURE_LENGTH]> {
    let digest: [u8; 32] = Sha256::digest(base).into();
    let signature: Signature = key
        .sign_prehash(&digest)
        .map_err(|e| HttpSigError::new(format!("signing failed: {e}")))?;
    let bytes = signature.normalize_s().to_bytes();
    let mut out = [0u8; ECDSA_P256_SIGNATURE_LENGTH];
    out.copy_from_slice(&bytes);
    Ok(out)
}

/// Verify a 64-byte `r || s` ECDSA P-256/SHA-256 signature over `base`.
/// High-S signatures are accepted; DER and other encodings are not.
pub fn verify_ecdsa_p256_sha256(key: &VerifyingKey, base: &[u8], signature: &[u8]) -> bool {
    if signature.len() != ECDSA_P256_SIGNATURE_LENGTH {
        return false;
    }
    let Ok(signature) = Signature::from_slice(signature) else {
        return false;
    };
    let digest: [u8; 32] = Sha256::digest(base).into();
    key.verify_prehash(&digest, &signature.normalize_s())
        .is_ok()
}

fn hmac_sha256(secret: &[u8]) -> Hmac<Sha256> {
    <Hmac<Sha256> as Mac>::new_from_slice(secret).expect("HMAC accepts keys of any length")
}

/// HMAC-SHA256 of `base` under `secret`.
pub fn sign_hmac_sha256(secret: &[u8], base: &[u8]) -> [u8; HMAC_SHA256_LENGTH] {
    let mut mac = hmac_sha256(secret);
    mac.update(base);
    mac.finalize().into_bytes().into()
}

/// Check an HMAC-SHA256 tag over `base` in constant time.
pub fn verify_hmac_sha256(secret: &[u8], base: &[u8], tag: &[u8]) -> bool {
    let mut mac = hmac_sha256(secret);
    mac.update(base);
    mac.verify_slice(tag).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
    use sfv::Integer;

    fn components(names: &[&str]) -> Vec<Item> {
        names.iter().map(|name| component(name).unwrap()).collect()
    }

    fn params(entries: &[(&str, BareItem)]) -> Parameters {
        entries
            .iter()
            .map(|(k, v)| (key_ref(k).to_owned(), v.clone()))
            .collect()
    }

    fn requirements<'a>(components: &'a [Item], key_id: &'a str) -> SignatureRequirements<'a> {
        SignatureRequirements {
            tag: "app",
            components,
            alg: ALG_ECDSA_P256_SHA256,
            key_id,
        }
    }

    // RFC 9421 §B.2.4: ECDSA P-256 over a response. ECDSA signatures are not
    // deterministic there, so the published signature can only be verified.
    #[test]
    fn verifies_rfc9421_ecdsa_p256_example() {
        let mut point = vec![0x04];
        point.extend(
            URL_SAFE_NO_PAD
                .decode("qIVYZVLCrPZHGHjP17CTW0_-D9Lfw0EkjqF7xB4FivA")
                .unwrap(),
        );
        point.extend(
            URL_SAFE_NO_PAD
                .decode("Mc4nN9LTDOBhfoUeg8Ye9WedFRhnZXZJA12Qp0zZ6F0")
                .unwrap(),
        );
        let key = VerifyingKey::from_sec1_bytes(&point).unwrap();

        let covered = components(&[
            "@status",
            "content-type",
            "content-digest",
            "content-length",
        ]);
        let published = r#"("@status" "content-type" "content-digest" "content-length");created=1618884473;keyid="test-key-ecc-p256""#;
        let signature = "sig-b24=:wNmSUAhwb5LxtOtOpNa6W5xj067m5hFrj0XQ4fvpaCLx0NKocgPquLgyahnzDnDAUy5eCdlYUEkLIj+32oiasw==:";
        let signature = parse_dictionary(signature).unwrap();
        let signature = get_signature(&signature, "sig-b24").unwrap();

        let values = [
            "200",
            "application/json",
            "sha-512=:mEWXIS7MaLRuGgxOBdODa3xqM1XdEvxoYhvlCFJ41QJgJc4GTsPp29l5oGX69wWdXymyU0rjJuahq4l5aGgfLQ==:",
            "23",
        ];
        let reserialized = serialize_inner_list(
            match &parse_dictionary(&format!("sig-b24={published}")).unwrap()[0] {
                ListEntry::InnerList(inner) => inner,
                ListEntry::Item(_) => unreachable!(),
            },
        );
        assert_eq!(reserialized, published);
        let base = signature_base(&covered, &values, published).unwrap();
        assert!(verify_ecdsa_p256_sha256(&key, &base, signature));
        let altered = signature_base(
            &covered,
            &["201", values[1], values[2], values[3]],
            published,
        )
        .unwrap();
        assert!(!verify_ecdsa_p256_sha256(&key, &altered, signature));
    }

    // RFC 9421 §B.2.5: HMAC-SHA256 over a request.
    #[test]
    fn matches_rfc9421_hmac_sha256_example() {
        let secret = STANDARD
            .decode("uzvJfB4u3N0Jy4T7NZ75MDVcr8zSTInedJtkgcu46YW4XByzNJjxBdtjUkdJPBtbmHhIDi6pcl8jsasjlTMtDQ==")
            .unwrap();
        let covered = components(&["date", "@authority", "content-type"]);
        let params = params(&[
            ("created", BareItem::Integer(Integer::constant(1618884473))),
            ("keyid", string_param("test-shared-secret").unwrap()),
        ]);
        let signature_params = signature_params(&covered, &params);
        assert_eq!(
            signature_params,
            r#"("date" "@authority" "content-type");created=1618884473;keyid="test-shared-secret""#
        );
        let base = signature_base(
            &covered,
            &[
                "Tue, 20 Apr 2021 02:07:55 GMT",
                "example.com",
                "application/json",
            ],
            &signature_params,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(base.clone()).unwrap(),
            "\"date\": Tue, 20 Apr 2021 02:07:55 GMT\n\"@authority\": example.com\n\"content-type\": application/json\n\"@signature-params\": (\"date\" \"@authority\" \"content-type\");created=1618884473;keyid=\"test-shared-secret\""
        );
        let mac = sign_hmac_sha256(&secret, &base);
        assert_eq!(
            signature_member("sig-b25", &mac).unwrap(),
            "sig-b25=:pxcQw6G3AjtMBQjwo8XzkZf/bws5LelbaMk5rGIGtE8=:"
        );
        assert!(verify_hmac_sha256(&secret, &base, &mac));
        assert!(!verify_hmac_sha256(&secret, &base, &mac[..31]));
        let mut altered = mac;
        altered[0] ^= 1;
        assert!(!verify_hmac_sha256(&secret, &base, &altered));
    }

    // A space commit MAC from @atproto/space 0.0.0-spaces-alpha-20261124235736:
    // a request advertises the MAC it accepts in Accept-Signature, and the
    // response covers its structured commit field under the shared secret.
    #[test]
    fn verifies_upstream_space_commit_mac() {
        let key_id = "did:key:zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169";
        let secret: Vec<u8> = (0..32).collect();
        let covered = vec![sf_component("atproto-space-commit").unwrap()];
        let accept = r#"mac=("atproto-space-commit";sf);keyid="did:key:zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169";tag="atproto-space-commit""#;
        let accepted = parse_dictionary(accept).unwrap();
        let [(label, requested)] = members_with_tag(&accepted, "atproto-space-commit")[..] else {
            panic!()
        };
        assert_eq!(label, "mac");
        assert_eq!(
            format_components(&requested.items),
            format_components(&covered)
        );
        assert_eq!(param_str(&requested.params, key_ref("keyid")), Some(key_id));

        let commit = r#"ver=1, repo="did:plc:ewvi7nxzyoun6zhxrhs64oiz", space="at:space/did:plc:authority/com.example.space/self", rev="3mwcj3b6uak2f", data=://79/Pv6+fj39vX08/Lx8O/u7ezr6uno5+bl5OPi4eA=:"#;
        let mac = "mac=:RgCMidPiM+JB413OT2kIARLYnwFVDZkFMYArBOmbvBU=:";
        let required = SignatureRequirements {
            tag: "atproto-space-commit",
            components: &covered,
            alg: ALG_HMAC_SHA256,
            key_id,
        };
        let found = find_signature(Some(accept), Some(mac), &required).unwrap();
        assert_eq!(found.signature_params, serialize_inner_list(requested));

        // Re-serialization is canonical, so insignificant whitespace is not covered.
        let spaced = commit.replace(", ", " ,  ");
        let base = signature_base(
            &covered,
            &[&canonical_dictionary(&spaced).unwrap()],
            &found.signature_params,
        )
        .unwrap();
        assert!(verify_hmac_sha256(&secret, &base, &found.signature));
        assert_eq!(
            signature_member("mac", &sign_hmac_sha256(&secret, &base)).unwrap(),
            mac
        );

        let altered =
            canonical_dictionary(&commit.replace("rev=\"3mwcj3b6uak2f\"", "rev=\"3mwcj3b6uak2g\""))
                .unwrap();
        let base = signature_base(&covered, &[&altered], &found.signature_params).unwrap();
        assert!(!verify_hmac_sha256(&secret, &base, &found.signature));
    }

    #[test]
    fn signature_base_trims_values_and_rejects_line_breaks() {
        let covered = components(&["a"]);
        let base = signature_base(&covered, &[" \tx y\t "], "(\"a\")").unwrap();
        assert_eq!(base, b"\"a\": x y\n\"@signature-params\": (\"a\")");
        assert!(signature_base(&covered, &["x\n\"b\": y"], "(\"a\")").is_err());
        assert!(signature_base(&covered, &["x\r"], "(\"a\")").is_err());
        assert!(signature_base(&covered, &[], "(\"a\")").is_err());
    }

    #[test]
    fn sf_components_serialize_with_the_flag() {
        let covered = vec![sf_component("atproto-space-commit").unwrap()];
        assert_eq!(
            format_components(&covered),
            r#"("atproto-space-commit";sf)"#
        );
        assert_ne!(
            format_components(&covered),
            format_components(&components(&["atproto-space-commit"]))
        );
        assert_eq!(
            canonical_dictionary("a=1 ,  b=\"x\";p").unwrap(),
            r#"a=1, b="x";p"#
        );
        assert!(canonical_dictionary("a=").is_err());
    }

    #[test]
    fn selects_by_tag_and_checks_requirements() {
        let covered = components(&["a", "b"]);
        let req = requirements(&covered, "k");
        let sig = "x=:AAAA:, y=:AQID:";

        let found = find_signature(
            Some(r#"x=("a" "b");tag="other", y=("a" "b");created=1;tag="app""#),
            Some(sig),
            &req,
        )
        .unwrap();
        assert_eq!(found.label, "y");
        assert_eq!(found.signature, [1, 2, 3]);
        assert_eq!(found.signature_params, r#"("a" "b");created=1;tag="app""#);

        let error =
            |input: &str, sig: &str| find_signature(Some(input), Some(sig), &req).unwrap_err().0;
        assert_eq!(
            error(r#"x=("a" "b");tag="app", y=("a" "b");tag="app""#, sig),
            r#"more than one signature with tag "app""#
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="other""#, sig),
            r#"missing or malformed signature with tag "app""#
        );
        assert_eq!(
            error(r#"x=("a" "b");tag=app"#, sig),
            r#"missing or malformed signature with tag "app""#
        );
        assert_eq!(
            error(r#"z=("a" "b");tag="app""#, sig),
            r#"missing or malformed signature with tag "app""#
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="app""#, "x=\"AAAA\""),
            r#"missing or malformed signature with tag "app""#
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="app""#, "x=:AAAA:;p"),
            r#"missing or malformed signature with tag "app""#
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="app""#, "x=(:AAAA:)"),
            r#"missing or malformed signature with tag "app""#
        );
        assert_eq!(
            error(r#"x=("b" "a");tag="app""#, sig),
            r#"signature must cover exactly ("a" "b"), in order"#
        );
        assert_eq!(
            error(r#"x=("a");tag="app""#, sig),
            r#"signature must cover exactly ("a" "b"), in order"#
        );
        assert_eq!(
            error(r#"x=("a";sf "b");tag="app""#, sig),
            r#"signature must cover exactly ("a" "b"), in order"#
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="app";alg="hmac-sha256""#, sig),
            "signature algorithm must be ecdsa-p256-sha256"
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="app";alg=ecdsa-p256-sha256"#, sig),
            "signature algorithm must be ecdsa-p256-sha256"
        );
        assert_eq!(
            error(r#"x=("a" "b");tag="app";keyid="j""#, sig),
            "signature keyid does not match the expected key"
        );
        assert_eq!(error("x=(", sig), "missing or malformed signature headers");
        assert_eq!(
            error(r#"x=("a" "b");tag="app""#, "x=:AA"),
            "missing or malformed signature headers"
        );
        assert!(find_signature(None, Some(sig), &req).is_err());
        assert!(find_signature(Some(r#"x=("a" "b");tag="app""#), None, &req).is_err());

        let ok = r#"x=("a" "b");tag="app";alg="ecdsa-p256-sha256";keyid="k""#;
        assert!(find_signature(Some(ok), Some(sig), &req).is_ok());
    }

    #[test]
    fn reads_signature_fields_from_headers() {
        let covered = components(&["a"]);
        let req = requirements(&covered, "k");
        let mut headers = HeaderMap::new();
        headers.append(
            SIGNATURE_INPUT_HEADER,
            r#"x=("a");tag="other""#.parse().unwrap(),
        );
        headers.append(
            SIGNATURE_INPUT_HEADER,
            r#"y=("a");tag="app""#.parse().unwrap(),
        );
        headers.append(SIGNATURE_HEADER, "x=:AAAA:".parse().unwrap());
        headers.append(SIGNATURE_HEADER, "y=:AQID:".parse().unwrap());
        let found = find_signature_in_headers(&headers, &req).unwrap();
        assert_eq!(
            (found.label.as_str(), found.signature.as_slice()),
            ("y", [1, 2, 3].as_slice())
        );

        headers.append("a", "1".parse().unwrap());
        assert_eq!(single_field(&headers, "a").unwrap(), Some("1"));
        assert_eq!(single_field(&headers, "b").unwrap(), None);
        headers.append("a", "2".parse().unwrap());
        assert_eq!(
            single_field(&headers, "a").unwrap_err().0,
            r#"missing or malformed "a" field"#
        );
    }

    #[test]
    fn ecdsa_signatures_are_raw_and_accept_high_s() {
        let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let base = b"base";
        let signature = sign_ecdsa_p256_sha256(&key, base).unwrap();
        assert_eq!(signature, sign_ecdsa_p256_sha256(&key, base).unwrap());
        assert!(verify_ecdsa_p256_sha256(
            key.verifying_key(),
            base,
            &signature
        ));
        assert!(!verify_ecdsa_p256_sha256(
            key.verifying_key(),
            b"other",
            &signature
        ));

        let parsed = Signature::from_slice(&signature).unwrap();
        let (r, s) = parsed.split_scalars();
        let high_s = Signature::from_scalars(r, -*s).unwrap();
        assert!(verify_ecdsa_p256_sha256(
            key.verifying_key(),
            base,
            &high_s.to_bytes()
        ));
        assert!(!verify_ecdsa_p256_sha256(
            key.verifying_key(),
            base,
            &parsed.to_der().to_bytes()
        ));
        assert!(!verify_ecdsa_p256_sha256(
            key.verifying_key(),
            base,
            &signature[..63]
        ));
    }

    #[test]
    fn formats_members() {
        assert_eq!(
            signature_input_member("sig", "(\"a\")").unwrap(),
            "sig=(\"a\")"
        );
        assert_eq!(
            signature_member("sig", &[0xff, 0xfe]).unwrap(),
            "sig=://4=:"
        );
        assert!(signature_input_member("Sig", "()").is_err());
        assert!(signature_member("", &[]).is_err());
    }
}
