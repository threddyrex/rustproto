//! Verify client attestations against the OAuth client's published JWKS.

use super::{authorize_space_sync::consume_single_use, safe_fetch::get_json};
use crate::pds::server::PdsState;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde_json::Value;
use std::sync::Arc;

pub async fn verify(state: &Arc<PdsState>, token: &str, audience: &str) -> Result<String, String> {
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 {
        return Err("Malformed client attestation".into());
    }
    let parse = |s| -> Result<Value, String> {
        let bytes = URL_SAFE_NO_PAD
            .decode(s)
            .map_err(|_| "Malformed client attestation")?;
        serde_json::from_slice(&bytes).map_err(|_| "Malformed client attestation".into())
    };
    let header = parse(parts[0])?;
    let payload = parse(parts[1])?;
    let client = payload["iss"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing client ID")?;
    let jti = payload["jti"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 512)
        .ok_or("Missing attestation identifier")?;
    let exp = payload["exp"]
        .as_i64()
        .ok_or("Missing attestation expiry")?;
    if header["typ"].as_str() != Some("atproto-client-attestation+jwt")
        || header.get("crit").is_some()
        || payload["sub"].as_str() != Some(client)
        || payload["aud"].as_str() != Some(audience)
        || exp <= chrono::Utc::now().timestamp() - 5
    {
        return Err("Invalid client attestation claims".into());
    }
    let alg = match header["alg"].as_str() {
        Some("ES256") => Algorithm::ES256,
        Some("RS256") => Algorithm::RS256,
        Some("PS256") => Algorithm::PS256,
        Some("EdDSA") => Algorithm::EdDSA,
        _ => return Err("Unsupported client attestation algorithm".into()),
    };
    let metadata = get_json(client).await?;
    if metadata["client_id"].as_str() != Some(client) {
        return Err("Client metadata does not match client ID".into());
    }
    let jwks = if let Some(keys) = metadata.get("jwks") {
        keys.clone()
    } else {
        get_json(
            metadata["jwks_uri"]
                .as_str()
                .ok_or("Client metadata has no JWKS")?,
        )
        .await?
    };
    verify_signature(token, &header, &jwks, alg, client, audience)?;
    match consume_single_use(state, &format!("client:{client}"), jti, exp) {
        Ok(true) => Ok(client.to_string()),
        Ok(false) => Err("Client attestation has already been used".into()),
        Err(e) => {
            state
                .log
                .error(&format!("[SPACE] Failed to record client attestation: {e}"));
            Err("Failed to check client attestation replay".into())
        }
    }
}

fn verify_signature(
    token: &str,
    header: &Value,
    jwks: &Value,
    alg: Algorithm,
    client: &str,
    audience: &str,
) -> Result<(), String> {
    let kid = header["kid"].as_str();
    let keys = jwks["keys"].as_array().ok_or("Invalid client JWKS")?;
    let candidates: Vec<_> = keys
        .iter()
        .filter(|key| {
            (kid.is_none() || key["kid"].as_str() == kid)
                && key.get("use").is_none_or(|v| v.as_str() == Some("sig"))
                && key.get("key_ops").is_none_or(|v| {
                    v.as_array()
                        .is_some_and(|ops| ops.iter().any(|op| op.as_str() == Some("verify")))
                })
                && match alg {
                    Algorithm::ES256 => key["kty"] == "EC" && key["crv"] == "P-256",
                    Algorithm::RS256 | Algorithm::PS256 => key["kty"] == "RSA",
                    Algorithm::EdDSA => key["kty"] == "OKP" && key["crv"] == "Ed25519",
                    _ => false,
                }
                && key
                    .get("alg")
                    .is_none_or(|v| v.as_str() == header["alg"].as_str())
                && key.get("d").is_none()
        })
        .collect();
    if candidates.len() != 1 {
        return Err("Client signing key is missing or ambiguous".into());
    }
    let jwk: jsonwebtoken::jwk::Jwk =
        serde_json::from_value(candidates[0].clone()).map_err(|_| "Invalid client signing key")?;
    let key = DecodingKey::from_jwk(&jwk).map_err(|_| "Invalid client signing key")?;
    let mut validation = Validation::new(alg);
    validation.set_audience(&[audience]);
    validation.set_issuer(&[client]);
    validation.sub = Some(client.to_string());
    validation.leeway = 5;
    decode::<Value>(token, &key, &validation)
        .map(|_| ())
        .map_err(|_| "Invalid client attestation signature".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::{Signature, SigningKey, signature::Signer};
    use serde_json::json;

    #[test]
    fn validates_signature_and_rejects_wrong_keys_or_audience() {
        let signing_key = SigningKey::from_bytes((&[3u8; 32]).into()).unwrap();
        let point = signing_key.verifying_key().to_sec1_point(false);
        let jwks = json!({"keys": [{
            "kty":"EC", "crv":"P-256", "kid":"one", "alg":"ES256",
            "x":URL_SAFE_NO_PAD.encode(point.x().unwrap()),
            "y":URL_SAFE_NO_PAD.encode(point.y().unwrap())
        }]});
        let header = json!({"typ":"atproto-client-attestation+jwt", "alg":"ES256", "kid":"one"});
        let client = "https://app.example/client.json";
        let audience = "did:example:alice#atproto_pds";
        let payload = json!({"iss":client, "sub":client, "aud":audience, "exp":chrono::Utc::now().timestamp()+60, "jti":"one"});
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(payload.to_string())
        );
        let signature: Signature = signing_key.sign(input.as_bytes());
        let token = format!("{}.{}", input, URL_SAFE_NO_PAD.encode(signature.to_bytes()));
        assert!(
            verify_signature(&token, &header, &jwks, Algorithm::ES256, client, audience).is_ok()
        );
        assert!(
            verify_signature(
                &token,
                &header,
                &jwks,
                Algorithm::ES256,
                client,
                "did:example:other#atproto_pds"
            )
            .is_err()
        );
        let mut wrong = jwks.clone();
        wrong["keys"][0]["kid"] = json!("other");
        assert!(
            verify_signature(&token, &header, &wrong, Algorithm::ES256, client, audience).is_err()
        );
    }
}
