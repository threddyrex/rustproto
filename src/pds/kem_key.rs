//! Persistent account KEM key provisioning.

use p256::SecretKey;
use p256::elliptic_curve::Generate;

use super::db::{PdsDb, PdsDbError};
use crate::space::kem_did_key;

const KEY_PROPERTY: &str = "UserKemPrivateKeyMultibase";
const P256_PRIVATE_PREFIX: [u8; 2] = [0x86, 0x26];

fn decode_key(encoded: &str) -> Result<SecretKey, PdsDbError> {
    let invalid = || PdsDbError::ConfigPropertyInvalid(KEY_PROPERTY.to_string());
    let encoded = encoded.strip_prefix('z').ok_or_else(invalid)?;
    let bytes = bs58::decode(encoded).into_vec().map_err(|_| invalid())?;
    let scalar = bytes
        .strip_prefix(&P256_PRIVATE_PREFIX)
        .ok_or_else(invalid)?;
    if scalar.len() != 32 {
        return Err(invalid());
    }
    SecretKey::from_slice(scalar).map_err(|_| invalid())
}

/// Read the KEM private key, if provisioned. Invalid stored keys are errors.
pub fn get_kem_key(db: &PdsDb) -> Result<Option<SecretKey>, PdsDbError> {
    match db.get_config_property(KEY_PROPERTY) {
        Ok(encoded) => decode_key(&encoded).map(Some),
        Err(PdsDbError::ConfigPropertyNotFound(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Create a KEM key only if absent, returning its public did:key.
pub fn ensure_kem_key(db: &PdsDb) -> Result<String, PdsDbError> {
    if let Some(key) = get_kem_key(db)? {
        return Ok(kem_did_key(&key.public_key()));
    }
    let key = SecretKey::generate();
    let mut bytes = P256_PRIVATE_PREFIX.to_vec();
    bytes.extend_from_slice(&key.to_bytes());
    let encoded = format!("z{}", bs58::encode(bytes).into_string());
    let conn = db.get_connection()?;
    conn.execute(
        "INSERT INTO ConfigProperty (Key, Value) VALUES (?1, ?2) ON CONFLICT(Key) DO NOTHING",
        [KEY_PROPERTY, &encoded],
    )?;
    let key = get_kem_key(db)?
        .ok_or_else(|| PdsDbError::ConfigPropertyNotFound(KEY_PROPERTY.to_string()))?;
    Ok(kem_did_key(&key.public_key()))
}
