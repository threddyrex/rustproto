//! STAR (Streaming Archive) reading and writing.
//!
//! A STAR archive is a magic number, a DRISL metadata map, then key/value
//! pairs each preceded by a `0x01` control byte, then a `0x00` control byte:
//!
//! ```text
//! [ magic | len | meta ] [ 1 | len | key | len | val ] ... [ 0 ]
//! ```
//!
//! Each `len` is an unsigned varint in its shortest form (at most 9 bytes).
//! The metadata `$type` names a profile, which defines what keys and values
//! mean; this module only handles framing. Profiles for spaces live in
//! `crate::space`.
//!
//! Reference: <https://dasl.ing/star.html>

mod drisl;

use std::io::{self, Read, Write};

use crate::repo::{DagCborObject, DagCborValue};

pub use drisl::decode_drisl;

/// Magic bytes at the start of every STAR archive.
pub const STAR_MAGIC: [u8; 4] = [0x2a, 0x6c, 0x01, 0x00];
/// Media type for STAR archives.
pub const STAR_MEDIA_TYPE: &str = "application/vnd.dasl.star";
/// File extension for STAR archives (without the dot).
pub const STAR_FILE_EXTENSION: &str = "star";

const CONTROL_PAIR: u8 = 0x01;
const CONTROL_END: u8 = 0x00;
const MAX_VARINT_BYTES: usize = 9;
// Frames are read incrementally, so a declared length never preallocates more than this.
const MAX_INITIAL_CAPACITY: u64 = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum StarError {
    #[error("I/O error reading STAR archive: {0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Invalid(String),
}

fn invalid<T>(message: impl Into<String>) -> Result<T, StarError> {
    Err(StarError::Invalid(message.into()))
}

/// Frame size limits, checked before a frame is read. STAR sets no limits of
/// its own; profiles and applications handling untrusted input should.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StarLimits {
    pub max_meta_length: u64,
    pub max_key_length: u64,
    pub max_value_length: u64,
}

impl Default for StarLimits {
    fn default() -> Self {
        Self {
            max_meta_length: u64::MAX,
            max_key_length: u64::MAX,
            max_value_length: u64::MAX,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StarPair {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderState {
    Pairs,
    Ended,
    Failed,
}

/// Streaming STAR reader. The header is read by [`StarReader::open`]; pairs
/// are read lazily, and the end of the archive is only accepted once the
/// terminator has been read with nothing after it.
pub struct StarReader<R: Read> {
    reader: R,
    limits: StarLimits,
    meta: DagCborObject,
    meta_type: String,
    meta_bytes: Vec<u8>,
    state: ReaderState,
}

impl<R: Read> StarReader<R> {
    pub fn open(mut reader: R, limits: StarLimits) -> Result<Self, StarError> {
        let mut magic = [0u8; 4];
        read_exact(&mut reader, &mut magic)?;
        if magic != STAR_MAGIC {
            return invalid("invalid magic bytes");
        }
        let meta_bytes = read_frame(&mut reader, limits.max_meta_length)?;
        let meta = decode_drisl(&meta_bytes)
            .map_err(|e| StarError::Invalid(format!("invalid metadata: {e}")))?;
        let meta_type = match &meta.value {
            DagCborValue::Map(map) => map.get("$type").and_then(|t| t.value.as_string()),
            _ => None,
        };
        let Some(meta_type) = meta_type.map(str::to_string) else {
            return invalid("metadata must be a map with a $type");
        };
        Ok(Self {
            reader,
            limits,
            meta,
            meta_type,
            meta_bytes,
            state: ReaderState::Pairs,
        })
    }

    pub fn meta(&self) -> &DagCborObject {
        &self.meta
    }

    /// The metadata `$type`, which names the archive's profile.
    pub fn meta_type(&self) -> &str {
        &self.meta_type
    }

    /// The canonical DRISL bytes of the metadata, exactly as read.
    pub fn meta_bytes(&self) -> &[u8] {
        &self.meta_bytes
    }

    /// Read the next pair, or `None` once the archive has ended cleanly.
    pub fn next_pair(&mut self) -> Result<Option<StarPair>, StarError> {
        match self.state {
            ReaderState::Ended => return Ok(None),
            ReaderState::Failed => return invalid("STAR archive already failed to read"),
            ReaderState::Pairs => {}
        }
        let result = self.read_pair();
        self.state = match &result {
            Ok(Some(_)) => ReaderState::Pairs,
            Ok(None) => ReaderState::Ended,
            Err(_) => ReaderState::Failed,
        };
        result
    }

    fn read_pair(&mut self) -> Result<Option<StarPair>, StarError> {
        match read_byte(&mut self.reader)? {
            CONTROL_PAIR => {
                let key = read_frame(&mut self.reader, self.limits.max_key_length)?;
                let value = read_frame(&mut self.reader, self.limits.max_value_length)?;
                Ok(Some(StarPair { key, value }))
            }
            CONTROL_END => {
                let mut trailing = [0u8; 1];
                if read_some(&mut self.reader, &mut trailing)? > 0 {
                    return invalid("unexpected bytes after end of archive");
                }
                Ok(None)
            }
            control => invalid(format!("invalid control byte: {control}")),
        }
    }
}

impl<R: Read> Iterator for StarReader<R> {
    type Item = Result<StarPair, StarError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.state == ReaderState::Failed {
            return None;
        }
        self.next_pair().transpose()
    }
}

/// Read a whole archive from memory.
pub fn read_star(
    bytes: &[u8],
    limits: StarLimits,
) -> Result<(DagCborObject, Vec<StarPair>), StarError> {
    let mut reader = StarReader::open(bytes, limits)?;
    let mut pairs = Vec::new();
    while let Some(pair) = reader.next_pair()? {
        pairs.push(pair);
    }
    Ok((reader.meta, pairs))
}

/// Streaming STAR writer. Call [`StarWriter::finish`] to write the terminator;
/// an archive whose writer is dropped unfinished is truncated and invalid.
pub struct StarWriter<W: Write> {
    writer: W,
}

impl<W: Write> StarWriter<W> {
    /// Write the magic bytes and metadata, which must be a map with a text `$type`.
    pub fn new(mut writer: W, meta: &DagCborObject) -> Result<Self, StarError> {
        let has_type = meta
            .value
            .as_map()
            .and_then(|map| map.get("$type"))
            .is_some_and(|t| t.value.as_string().is_some());
        if !has_type {
            return invalid("metadata must be a map with a $type");
        }
        let meta_bytes = meta.to_bytes()?;
        // Only write metadata that readers (including this one) will accept.
        decode_drisl(&meta_bytes)
            .map_err(|e| StarError::Invalid(format!("invalid metadata: {e}")))?;
        writer.write_all(&STAR_MAGIC)?;
        write_frame(&mut writer, &meta_bytes)?;
        Ok(Self { writer })
    }

    pub fn write_pair(&mut self, key: &[u8], value: &[u8]) -> Result<(), StarError> {
        self.writer.write_all(&[CONTROL_PAIR])?;
        write_frame(&mut self.writer, key)?;
        write_frame(&mut self.writer, value)?;
        Ok(())
    }

    /// Write the terminator and return the underlying writer.
    pub fn finish(mut self) -> Result<W, StarError> {
        self.writer.write_all(&[CONTROL_END])?;
        self.writer.flush()?;
        Ok(self.writer)
    }
}

/// Write a whole archive to memory.
pub fn write_star<'a>(
    meta: &DagCborObject,
    pairs: impl IntoIterator<Item = (&'a [u8], &'a [u8])>,
) -> Result<Vec<u8>, StarError> {
    let mut writer = StarWriter::new(Vec::new(), meta)?;
    for (key, value) in pairs {
        writer.write_pair(key, value)?;
    }
    writer.finish()
}

fn write_frame<W: Write>(writer: &mut W, bytes: &[u8]) -> io::Result<()> {
    writer.write_all(&encode_varint(bytes.len() as u64))?;
    writer.write_all(bytes)
}

fn encode_varint(mut value: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(MAX_VARINT_BYTES);
    while value >= 0x80 {
        bytes.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
    bytes
}

fn read_varint<R: Read>(reader: &mut R) -> Result<u64, StarError> {
    let mut value = 0u64;
    for i in 0..MAX_VARINT_BYTES {
        let byte = read_byte(reader)?;
        value |= ((byte & 0x7f) as u64) << (7 * i);
        if byte < 0x80 {
            // A final zero byte only pads the encoding, which STAR forbids.
            if byte == 0 && i > 0 {
                return invalid("non-canonical varint");
            }
            return Ok(value);
        }
    }
    invalid("varint too long")
}

fn read_frame<R: Read>(reader: &mut R, max_length: u64) -> Result<Vec<u8>, StarError> {
    let length = read_varint(reader)?;
    if length > max_length {
        return invalid(format!("length {length} exceeds limit of {max_length}"));
    }
    let mut bytes = Vec::with_capacity(length.min(MAX_INITIAL_CAPACITY) as usize);
    reader.by_ref().take(length).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != length {
        return invalid("unexpected end of archive");
    }
    Ok(bytes)
}

fn read_byte<R: Read>(reader: &mut R) -> Result<u8, StarError> {
    let mut byte = [0u8; 1];
    read_exact(reader, &mut byte)?;
    Ok(byte[0])
}

fn read_exact<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<(), StarError> {
    reader.read_exact(buf).map_err(|e| match e.kind() {
        io::ErrorKind::UnexpectedEof => StarError::Invalid("unexpected end of archive".into()),
        _ => StarError::Io(e),
    })
}

fn read_some<R: Read>(reader: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        match reader.read(buf) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn meta(type_name: &str) -> DagCborObject {
        DagCborObject::new_map(HashMap::from([(
            "$type".to_string(),
            DagCborObject::new_text(type_name.to_string()),
        )]))
    }

    /// Yields one byte per read, to exercise frames spanning reads.
    struct OneByte<'a>(&'a [u8]);

    impl Read for OneByte<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() || buf.is_empty() {
                return Ok(0);
            }
            buf[0] = self.0[0];
            self.0 = &self.0[1..];
            Ok(1)
        }
    }

    #[test]
    fn round_trips_pairs() {
        let big = vec![7u8; 300];
        let pairs: Vec<(&[u8], &[u8])> = vec![(b"a", b"1"), (b"", b""), (b"b", &big)];
        let bytes = write_star(&meta("test"), pairs.clone()).unwrap();
        assert_eq!(&bytes[..4], &STAR_MAGIC);

        let mut reader = StarReader::open(OneByte(&bytes), StarLimits::default()).unwrap();
        assert_eq!(reader.meta_type(), "test");
        let read: Vec<StarPair> = reader.by_ref().collect::<Result<_, _>>().unwrap();
        assert_eq!(
            read,
            pairs
                .iter()
                .map(|(k, v)| StarPair { key: k.to_vec(), value: v.to_vec() })
                .collect::<Vec<_>>()
        );
        assert!(reader.next_pair().unwrap().is_none());
    }

    #[test]
    fn varints_are_strict() {
        for value in [0u64, 1, 127, 128, 300, 16_384, u32::MAX as u64, (1 << 63) - 1] {
            let encoded = encode_varint(value);
            assert!(encoded.len() <= MAX_VARINT_BYTES);
            assert_eq!(read_varint(&mut encoded.as_slice()).unwrap(), value);
        }
        assert!(read_varint(&mut [0x80, 0x00].as_slice()).is_err());
        assert!(read_varint(&mut [0x80; 10].as_slice()).is_err());
        assert!(read_varint(&mut [0x80].as_slice()).is_err());
    }

    #[test]
    fn limits_are_checked_before_reading() {
        // The value claims 1 MiB but the archive is truncated; the limit must fire first.
        let mut bytes = write_star(&meta("test"), []).unwrap();
        bytes.pop();
        bytes.extend([CONTROL_PAIR, 1, b'k']);
        bytes.extend(encode_varint(1 << 20));
        let limits = StarLimits { max_value_length: 1000, ..Default::default() };
        let mut reader = StarReader::open(bytes.as_slice(), limits).unwrap();
        let err = reader.next_pair().unwrap_err().to_string();
        assert!(err.contains("exceeds limit"), "{err}");
        assert!(reader.next_pair().is_err());
        assert!(reader.next().is_none());

        let limits = StarLimits { max_meta_length: 4, ..Default::default() };
        let bytes = write_star(&meta("test"), []).unwrap();
        assert!(StarReader::open(bytes.as_slice(), limits).is_err());
    }

    #[test]
    fn rejects_bad_metadata_on_write() {
        let no_type = DagCborObject::new_map(HashMap::new());
        assert!(StarWriter::new(Vec::new(), &no_type).is_err());
        assert!(StarWriter::new(Vec::new(), &DagCborObject::new_null()).is_err());
    }
}
