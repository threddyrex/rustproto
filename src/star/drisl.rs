//! Strict DRISL decoding for untrusted bytes.
//!
//! The general-purpose `DagCborObject` decoder trusts its input: it allocates
//! from declared lengths, recurses without a depth limit, and accepts
//! non-canonical encodings. This module first walks the bytes, checking every
//! length against the remaining input and enforcing DRISL's deterministic
//! encoding rules, and only then hands them to the existing decoder.
//!
//! Reference: <https://dasl.ing/drisl.html>

use crate::repo::DagCborObject;

const MAX_DEPTH: usize = 64;

/// Decode exactly one canonical DRISL value occupying all of `bytes`.
pub fn decode_drisl(bytes: &[u8]) -> Result<DagCborObject, String> {
    let mut pos = 0;
    check_item(bytes, &mut pos, 0)?;
    if pos != bytes.len() {
        return Err("trailing bytes after DRISL value".into());
    }
    let object = DagCborObject::from_bytes(bytes).map_err(|e| e.to_string())?;
    // Belt and braces: the existing encoder must reproduce the input exactly.
    if object.to_bytes().map_err(|e| e.to_string())? != bytes {
        return Err("non-canonical DRISL".into());
    }
    Ok(object)
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, len: u64) -> Result<&'a [u8], String> {
    let remaining = (bytes.len() - *pos) as u64;
    if len > remaining {
        return Err("truncated DRISL value".into());
    }
    let start = *pos;
    *pos += len as usize;
    Ok(&bytes[start..*pos])
}

// Read a header, returning (major type, additional info, argument). Arguments
// must use the shortest form, and indefinite lengths are not allowed.
fn read_header(bytes: &[u8], pos: &mut usize) -> Result<(u8, u8, u64), String> {
    let first = take(bytes, pos, 1)?[0];
    let (major, info) = (first >> 5, first & 31);
    let arg = match info {
        0..=23 => info as u64,
        24..=27 => {
            let raw = take(bytes, pos, 1u64 << (info - 24))?;
            let arg = raw.iter().fold(0u64, |acc, b| (acc << 8) | *b as u64);
            let min = match info {
                24 => 24,
                25 => 0x100,
                26 => 0x1_0000,
                _ => 0x1_0000_0000,
            };
            // Major type 7 uses these widths for float payloads, not lengths.
            if major != 7 && arg < min {
                return Err("non-minimal DRISL integer encoding".into());
            }
            arg
        }
        _ => return Err("indefinite or reserved DRISL length".into()),
    };
    Ok((major, info, arg))
}

fn check_item(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err("DRISL value nested too deeply".into());
    }
    let (major, info, arg) = read_header(bytes, pos)?;
    match major {
        0 | 1 if arg > i64::MAX as u64 => Err("DRISL integer out of range".into()),
        0 | 1 => Ok(()),
        2 => take(bytes, pos, arg).map(|_| ()),
        3 => {
            std::str::from_utf8(take(bytes, pos, arg)?)
                .map_err(|_| "invalid UTF-8 in DRISL text".to_string())?;
            Ok(())
        }
        4 => {
            // Every item takes at least one byte, which bounds the count.
            if arg > (bytes.len() - *pos) as u64 {
                return Err("truncated DRISL array".into());
            }
            for _ in 0..arg {
                check_item(bytes, pos, depth + 1)?;
            }
            Ok(())
        }
        5 => {
            if arg > ((bytes.len() - *pos) / 2) as u64 {
                return Err("truncated DRISL map".into());
            }
            let mut prev: Option<&[u8]> = None;
            for _ in 0..arg {
                let (key_major, _, key_len) = read_header(bytes, pos)?;
                if key_major != 3 {
                    return Err("DRISL map keys must be text".into());
                }
                let key = take(bytes, pos, key_len)?;
                std::str::from_utf8(key).map_err(|_| "invalid UTF-8 in DRISL map key")?;
                // Canonical order is by length, then bytewise; this also rejects duplicates.
                if let Some(prev) = prev
                    && (prev.len(), prev) >= (key.len(), key)
                {
                    return Err("DRISL map keys out of order or duplicated".into());
                }
                prev = Some(key);
                check_item(bytes, pos, depth + 1)?;
            }
            Ok(())
        }
        6 => {
            if arg != 42 {
                return Err(format!("unsupported DRISL tag: {arg}"));
            }
            check_cid_link(bytes, pos)
        }
        _ => match info {
            20..=22 => Ok(()),
            25..=27 => Err("floats are not supported in atproto data".into()),
            _ => Err("unsupported DRISL simple value".into()),
        },
    }
}

// A tag-42 link: a byte string of 0x00 followed by a CIDv1 with a DASL codec
// (raw or DRISL), a DASL hash (sha2-256 or BLAKE3), and a 32-byte digest.
fn check_cid_link(bytes: &[u8], pos: &mut usize) -> Result<(), String> {
    let (major, _, len) = read_header(bytes, pos)?;
    let link = take(bytes, pos, len)?;
    if major != 2
        || link.len() != 37
        || link[0] != 0
        || link[1] != 1
        || !matches!(link[2], 0x55 | 0x71)
        || !matches!(link[3], 0x12 | 0x1e)
        || link[4] != 32
    {
        return Err("invalid DRISL CID link".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::CidV1;

    fn link_bytes() -> Vec<u8> {
        let cid = CidV1::compute_cid_for_dag_cbor_bytes(b"x").unwrap();
        DagCborObject::new_cid(cid).to_bytes().unwrap()
    }

    #[test]
    fn accepts_canonical_values() {
        // {"a": [1, -2, true, null, h'ff'], "bb": "x"}
        let bytes = [
            0xa2, 0x61, b'a', 0x85, 0x01, 0x21, 0xf5, 0xf6, 0x41, 0xff, 0x62, b'b', b'b', 0x61,
            b'x',
        ];
        let object = decode_drisl(&bytes).unwrap();
        assert_eq!(object.to_bytes().unwrap(), bytes);
        assert!(decode_drisl(&link_bytes()).is_ok());
    }

    #[test]
    fn rejects_non_canonical_and_hostile_input() {
        let cases: &[&[u8]] = &[
            &[],
            &[0x18, 0x01],                                           // non-minimal integer
            &[0x5f, 0xff],                                           // indefinite byte string
            &[0xa2, 0x61, b'b', 0x01, 0x61, b'a', 0x01],             // unsorted keys
            &[0xa2, 0x61, b'a', 0x01, 0x61, b'a', 0x01],             // duplicate keys
            &[0xa1, 0x01, 0x01],                                     // non-text key
            &[0x62, 0xff, 0xfe],                                     // invalid UTF-8
            &[0xfb, 0, 0, 0, 0, 0, 0, 0, 0],                         // float
            &[0xc1, 0x01],                                           // unsupported tag
            &[0x01, 0x01],                                           // trailing bytes
            &[0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff], // huge array
            &[0x5a, 0xff, 0xff, 0xff, 0xff],                         // huge byte string
            &[0x1b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff], // integer out of range
        ];
        for bad in cases {
            assert!(decode_drisl(bad).is_err(), "{bad:02x?}");
        }
        assert!(decode_drisl(&vec![0x81; 10_000]).is_err());

        let mut link = link_bytes();
        link[7] = 0x13; // unknown hash function
        assert!(decode_drisl(&link).is_err());
    }
}
