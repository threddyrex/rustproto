//! Shared secrets for response MACs, by HPKE secret export (RFC 9180).
//!
//! A requester encapsulates to the responder's P-256 KEM key with a fresh
//! ephemeral key, sends the ephemeral public key as the `keyid` of its MAC
//! request (the key share), and keeps the shared secret. The responder
//! decapsulates the key share with its KEM private key to get the same
//! secret, and MACs its response with it.
//!
//! The secret is an HPKE base-mode export (RFC 9180 §5.3) with
//! DHKEM(P-256, HKDF-SHA256), HKDF-SHA256, the export-only AEAD, info
//! `atproto-mac`, an empty exporter context, and length 32. Keys travel as
//! compressed P-256 `did:key`s, and are converted to HPKE's uncompressed
//! encoding (`0x04 || x || y`) for the key schedule.
//!
//! The ECDH and HKDF steps use the `p256` and `hkdf` crates; the HPKE labels
//! and key schedule are spelled out here, and checked against the RFC 9180
//! test vectors.
//!
//! Reference: upstream `packages/space/src/kem.ts`.

use hkdf::{Hkdf, HkdfExtract};
use p256::ecdsa::VerifyingKey;
use p256::elliptic_curve::Generate;
use p256::elliptic_curve::sec1::ToSec1Point;
use p256::elliptic_curve::zeroize::{Zeroize, Zeroizing};
use p256::{PublicKey, SecretKey};
use sha2_0_11::Sha256;

use super::credential_signature::p256_did_key;
use super::error::SpaceError;

/// The HPKE `info` for response MAC secrets.
pub const MAC_SECRET_INFO: &[u8] = b"atproto-mac";
/// The length of a response MAC secret.
pub const MAC_SECRET_LENGTH: usize = 32;

const HPKE_VERSION: &[u8] = b"HPKE-v1";
const KEM_ID: u16 = 0x0010;
const KDF_ID: u16 = 0x0001;
const AEAD_EXPORT_ONLY: u16 = 0xffff;
const MODE_BASE: u8 = 0x00;
const HASH_LENGTH: usize = 32;
const P256_DID_KEY_PREFIX: &str = "did:key:z";
const P256_MULTICODEC: [u8; 2] = [0x80, 0x24];
const COMPRESSED_POINT_LENGTH: usize = 33;

type Secret = Zeroizing<[u8; HASH_LENGTH]>;

/// A shared secret for response MACs. Zeroed on drop.
#[derive(Clone)]
pub struct MacSecret([u8; MAC_SECRET_LENGTH]);

impl MacSecret {
    pub fn from_bytes(bytes: [u8; MAC_SECRET_LENGTH]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; MAC_SECRET_LENGTH] {
        &self.0
    }
}

impl Drop for MacSecret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for MacSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MacSecret(..)")
    }
}

/// A requester's side of a key exchange.
#[derive(Debug, Clone)]
pub struct Encapsulation {
    /// The ephemeral public key, as a P-256 `did:key`, to send as the `keyid`
    /// of a MAC request.
    pub key_share: String,
    /// The secret the response MAC is keyed with.
    pub secret: MacSecret,
}

/// Encapsulate to a responder's KEM key, a P-256 `did:key`, with a fresh
/// ephemeral key. Use a new encapsulation for each request.
pub fn encapsulate(kem_key: &str) -> Result<Encapsulation, SpaceError> {
    let recipient = parse_kem_did_key(kem_key)?;
    let ephemeral = SecretKey::generate();
    Ok(encapsulate_with(&ephemeral, &recipient))
}

/// Recover the secret for a MAC request from its key share, a P-256
/// `did:key`, with the responder's KEM private key.
pub fn decapsulate(kem_key: &SecretKey, key_share: &str) -> Result<MacSecret, SpaceError> {
    let ephemeral = parse_kem_did_key(key_share)?;
    let dh = kem_key.diffie_hellman(&ephemeral);
    let shared_secret =
        dhkem_shared_secret(dh.raw_secret_bytes(), &ephemeral, &kem_key.public_key());
    Ok(mac_secret(&shared_secret[..]))
}

/// The `did:key` for a KEM public key.
pub fn kem_did_key(key: &PublicKey) -> String {
    p256_did_key(&VerifyingKey::from(key))
}

/// The P-256 public key in a KEM key or key share `did:key`.
pub fn parse_kem_did_key(key: &str) -> Result<PublicKey, SpaceError> {
    let invalid = || SpaceError::kem("invalid KEM key");
    let encoded = key.strip_prefix(P256_DID_KEY_PREFIX).ok_or_else(invalid)?;
    let bytes = bs58::decode(encoded).into_vec().map_err(|_| invalid())?;
    if bytes.len() < P256_MULTICODEC.len() {
        return Err(invalid());
    }
    let point = bytes
        .strip_prefix(&P256_MULTICODEC)
        .ok_or_else(|| SpaceError::kem("KEM key must be a P-256 did:key"))?;
    if point.len() != COMPRESSED_POINT_LENGTH {
        return Err(invalid());
    }
    PublicKey::from_sec1_bytes(point).map_err(|_| invalid())
}

fn encapsulate_with(ephemeral: &SecretKey, recipient: &PublicKey) -> Encapsulation {
    let ephemeral_public = ephemeral.public_key();
    let dh = ephemeral.diffie_hellman(recipient);
    let shared_secret = dhkem_shared_secret(dh.raw_secret_bytes(), &ephemeral_public, recipient);
    Encapsulation {
        key_share: kem_did_key(&ephemeral_public),
        secret: mac_secret(&shared_secret[..]),
    }
}

fn mac_secret(shared_secret: &[u8]) -> MacSecret {
    let suite = suite_id(AEAD_EXPORT_ONLY);
    let exporter = exporter_secret(&suite, shared_secret, MAC_SECRET_INFO);
    MacSecret(*export(&suite, &exporter[..], b""))
}

fn kem_suite_id() -> [u8; 5] {
    let mut id = *b"KEM\0\0";
    id[3..].copy_from_slice(&KEM_ID.to_be_bytes());
    id
}

fn suite_id(aead_id: u16) -> [u8; 10] {
    let mut id = *b"HPKE\0\0\0\0\0\0";
    id[4..6].copy_from_slice(&KEM_ID.to_be_bytes());
    id[6..8].copy_from_slice(&KDF_ID.to_be_bytes());
    id[8..].copy_from_slice(&aead_id.to_be_bytes());
    id
}

fn uncompressed(key: &PublicKey) -> Vec<u8> {
    key.to_sec1_point(false).as_bytes().to_vec()
}

// LabeledExtract (RFC 9180 §4).
fn labeled_extract(suite_id: &[u8], salt: &[u8], label: &[u8], ikm: &[u8]) -> Secret {
    let mut extract = HkdfExtract::<Sha256>::new(Some(salt));
    for part in [HPKE_VERSION, suite_id, label, ikm] {
        extract.input_ikm(part);
    }
    let (prk, _) = extract.finalize();
    let mut out = Zeroizing::new([0u8; HASH_LENGTH]);
    out.copy_from_slice(&prk);
    out
}

// LabeledExpand (RFC 9180 §4), for outputs of one hash length.
fn labeled_expand(suite_id: &[u8], prk: &[u8], label: &[u8], info: &[u8]) -> Secret {
    let length = (HASH_LENGTH as u16).to_be_bytes();
    let mut out = Zeroizing::new([0u8; HASH_LENGTH]);
    Hkdf::<Sha256>::from_prk(prk)
        .expect("PRK is one hash length")
        .expand_multi_info(
            &[&length, HPKE_VERSION, suite_id, label, info],
            &mut out[..],
        )
        .expect("output is one hash length");
    out
}

// DHKEM ExtractAndExpand (RFC 9180 §4.1), with kem_context = enc || pkRm.
fn dhkem_shared_secret(dh: &[u8], ephemeral: &PublicKey, recipient: &PublicKey) -> Secret {
    let suite = kem_suite_id();
    let mut kem_context = uncompressed(ephemeral);
    kem_context.extend_from_slice(&uncompressed(recipient));
    let eae_prk = labeled_extract(&suite, b"", b"eae_prk", dh);
    labeled_expand(&suite, &eae_prk[..], b"shared_secret", &kem_context)
}

// The base-mode key schedule (RFC 9180 §5.1), as far as the exporter secret.
fn exporter_secret(suite_id: &[u8], shared_secret: &[u8], info: &[u8]) -> Secret {
    let psk_id_hash = labeled_extract(suite_id, b"", b"psk_id_hash", b"");
    let info_hash = labeled_extract(suite_id, b"", b"info_hash", info);
    let mut context = vec![MODE_BASE];
    context.extend_from_slice(&psk_id_hash[..]);
    context.extend_from_slice(&info_hash[..]);
    let secret = labeled_extract(suite_id, shared_secret, b"secret", b"");
    labeled_expand(suite_id, &secret[..], b"exp", &context)
}

// Secret export (RFC 9180 §5.3) of one hash length.
fn export(suite_id: &[u8], exporter_secret: &[u8], exporter_context: &[u8]) -> Secret {
    labeled_expand(suite_id, exporter_secret, b"sec", exporter_context)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn generate_kem_key() -> (SecretKey, String) {
        let key = SecretKey::generate();
        let did = kem_did_key(&key.public_key());
        (key, did)
    }

    // RFC 9180 Appendix A.3.1: DHKEM(P-256, HKDF-SHA256), HKDF-SHA256,
    // AES-128-GCM, base mode. The exporter does not depend on the AEAD beyond
    // its id in the suite.
    #[test]
    fn matches_rfc9180_p256_base_mode_vectors() {
        let info = hex("4f6465206f6e2061204772656369616e2055726e");
        let sk_e = SecretKey::from_slice(&hex(
            "4995788ef4b9d6132b249ce59a77281493eb39af373d236a1fe415cb0c2d7beb",
        ))
        .unwrap();
        let sk_r = SecretKey::from_slice(&hex(
            "f3ce7fdae57e1a310d87f1ebbde6f328be0a99cdbcadf4d6589cf29de4b8ffd2",
        ))
        .unwrap();
        let enc = hex(
            "04a92719c6195d5085104f469a8b9814d5838ff72b60501e2c4466e5e67b325
             ac98536d7b61a1af4b78e5b7f951c0900be863c403ce65c9bfcb9382657222d18c4",
        );
        let pk_rm = hex(
            "04fe8c19ce0905191ebc298a9245792531f26f0cece2460639e8bc39cb7f70
             6a826a779b4cf969b8a0e539c7f62fb3d30ad6aa8f80e30f1d128aafd68a2ce72ea0",
        );
        assert_eq!(uncompressed(&sk_e.public_key()), enc);
        assert_eq!(uncompressed(&sk_r.public_key()), pk_rm);

        let pk_e = PublicKey::from_sec1_bytes(&enc).unwrap();
        let pk_r = sk_r.public_key();
        let decap = sk_r.diffie_hellman(&pk_e);
        let encap = sk_e.diffie_hellman(&pk_r);
        assert_eq!(decap.raw_secret_bytes(), encap.raw_secret_bytes());

        let shared_secret = dhkem_shared_secret(decap.raw_secret_bytes(), &pk_e, &pk_r);
        assert_eq!(
            shared_secret.to_vec(),
            hex("c0d26aeab536609a572b07695d933b589dcf363ff9d93c93adea537aeabb8cb8")
        );

        let suite = suite_id(0x0001);
        let exporter = exporter_secret(&suite, &shared_secret[..], &info);
        assert_eq!(
            exporter.to_vec(),
            hex("14ad94af484a7ad3ef40e9f3be99ecc6fa9036df9d4920548424df127ee0d99f")
        );
        for (context, exported) in [
            (
                "",
                "5e9bc3d236e1911d95e65b576a8a86d478fb827e8bdfe77b741b289890490d4d",
            ),
            (
                "00",
                "6cff87658931bda83dc857e6353efe4987a201b849658d9b047aab4cf216e796",
            ),
            (
                "54657374436f6e74657874",
                "d8f1ea7942adbba7412c6d431c62d01371ea476b823eb697e1f6e6cae1dab85a",
            ),
        ] {
            assert_eq!(
                export(&suite, &exporter[..], &hex(context)).to_vec(),
                hex(exported)
            );
        }
    }

    // Upstream's vector: the RFC 9180 export-only key pair, exported by Go's
    // crypto/hpke with info "atproto-mac".
    #[test]
    fn matches_upstream_export_only_vector() {
        let enc = hex(
            "04d804370b7e24b94749eb1dc8df6d4d4a5d75f9effad01739ebcad5c54a40d57a
             aa8b4190fc124dbde2e4f1e1d1b012a3bc4038157dc29b55533a932306d8d38d",
        );
        let sk_r = SecretKey::from_slice(&hex(
            "62c3868357a464f8461d03aa0182c7cebcde841036aea7230ddc7339f1088346",
        ))
        .unwrap();
        let key_share = kem_did_key(&PublicKey::from_sec1_bytes(&enc).unwrap());
        assert_eq!(
            decapsulate(&sk_r, &key_share).unwrap().as_bytes().to_vec(),
            hex("2060e0558d1b34c10086bc137f849bb79ba59fcdc30544418e35c9cd301f0d0d")
        );
    }

    #[test]
    fn encapsulation_and_decapsulation_agree() {
        let (kem_key, kem_did) = generate_kem_key();
        let encapsulated = encapsulate(&kem_did).unwrap();
        let decapsulated = decapsulate(&kem_key, &encapsulated.key_share).unwrap();
        assert_eq!(encapsulated.secret.as_bytes(), decapsulated.as_bytes());
        assert!(parse_kem_did_key(&encapsulated.key_share).is_ok());
    }

    #[test]
    fn uses_a_fresh_key_share_per_encapsulation() {
        let (_, kem_did) = generate_kem_key();
        let first = encapsulate(&kem_did).unwrap();
        let second = encapsulate(&kem_did).unwrap();
        assert_ne!(first.key_share, second.key_share);
        assert_ne!(first.secret.as_bytes(), second.secret.as_bytes());
    }

    #[test]
    fn another_kem_key_derives_another_secret() {
        let (_, kem_did) = generate_kem_key();
        let (other_key, _) = generate_kem_key();
        let encapsulated = encapsulate(&kem_did).unwrap();
        let decapsulated = decapsulate(&other_key, &encapsulated.key_share).unwrap();
        assert_ne!(encapsulated.secret.as_bytes(), decapsulated.as_bytes());
    }

    #[test]
    fn rejects_malformed_and_non_p256_keys() {
        let (kem_key, kem_did) = generate_kem_key();
        // A secp256k1 did:key.
        let k256 = "did:key:zQ3shokFTS3brHcDQrn82RUDfCZESWL1ZdCEJwekUDPQiYBme";
        let p256_did = |point: &[u8]| {
            let mut bytes = P256_MULTICODEC.to_vec();
            bytes.extend_from_slice(point);
            format!("did:key:z{}", bs58::encode(bytes).into_string())
        };
        let compressed = parse_kem_did_key(&kem_did).unwrap().to_sec1_point(true);
        let truncated = p256_did(&compressed.as_bytes()[..32]);
        let off_curve = p256_did(&[[0x02].as_slice(), &[0xff; 32]].concat());
        for key in [
            "",
            "did:web:example.com",
            "did:key:z",
            "did:key:z0OIl",
            &truncated,
            &off_curve,
            &kem_did.replacen("did:key:z", "did:key:", 1),
        ] {
            let err = encapsulate(key).unwrap_err();
            assert_eq!(err, SpaceError::kem("invalid KEM key"), "{key}");
            assert_eq!(decapsulate(&kem_key, key).unwrap_err(), err, "{key}");
        }
        let err = encapsulate(k256).unwrap_err();
        assert_eq!(err, SpaceError::kem("KEM key must be a P-256 did:key"));
        assert_eq!(err.code(), "InvalidKemKey");
        assert_eq!(decapsulate(&kem_key, k256).unwrap_err(), err);

        // An uncompressed point is not a P-256 did:key.
        let mut bytes = P256_MULTICODEC.to_vec();
        bytes.extend(uncompressed(&kem_key.public_key()));
        let uncompressed_did = format!("did:key:z{}", bs58::encode(bytes).into_string());
        assert_eq!(
            encapsulate(&uncompressed_did).unwrap_err(),
            SpaceError::kem("invalid KEM key")
        );
    }

    #[test]
    fn redacts_secrets_in_debug_output() {
        let secret = MacSecret::from_bytes([7; MAC_SECRET_LENGTH]);
        assert_eq!(format!("{secret:?}"), "MacSecret(..)");
    }
}
