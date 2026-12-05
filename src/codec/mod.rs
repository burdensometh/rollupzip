//! Stable sketch encodings.
//!
//! Version 1 stores only raw observations and is kept so migration tests use a
//! format produced by a real legacy writer.  Version 2 stores compactor levels,
//! compaction epochs, the accumulated error budget, and a checksum.  Integer
//! fields are little endian and values are signed two's-complement `i64`.

use crate::error::{Error, Result};
use crate::sketch::Sketch;

const MAGIC_V1: &[u8; 4] = b"RZP1";
const MAGIC_V2: &[u8; 4] = b"RZP2";
const VERSION_V1: u16 = 1;
const VERSION_V2: u16 = 2;
const MAX_PAYLOAD: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    V1,
    V2,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeReceipt {
    pub sketch: Sketch,
    pub source_format: Format,
    pub migrated: bool,
    pub checksum: u32,
    pub canonical_len: usize,
}

pub fn encode_v1(k: usize, raw_values: &[i64]) -> Result<Vec<u8>> {
    let mut body = Writer::new();
    body.u16(VERSION_V1);
    body.u32(to_u32(k, "v1 capacity")?);
    body.u64(raw_values.len() as u64);
    for value in raw_values {
        body.i64(*value);
    }
    envelope(MAGIC_V1, body.finish())
}

pub fn encode_v2(sketch: &Sketch) -> Result<Vec<u8>> {
    let mut body = Writer::new();
    body.u16(VERSION_V2);
    body.u32(to_u32(sketch.k(), "capacity")?);
    body.u64(sketch.count());
    // Persist the unclamped accumulated budget.  Query intervals clamp at read
    // time; truncating here would let a sealed rollup silently discard the
    // actual contributions of its child tenants.
    body.u64(sketch.raw_rank_error());
    body.u16(to_u16(sketch.level_count(), "level count")?);
    for (index, values) in sketch.raw_levels().iter().enumerate() {
        body.u64(sketch.raw_compactions()[index]);
        body.u32(to_u32(values.len(), "retained count")?);
        let mut canonical = values.clone();
        canonical.sort_unstable();
        for value in canonical {
            body.i64(value);
        }
    }
    envelope(MAGIC_V2, body.finish())
}

pub fn decode(bytes: &[u8]) -> Result<DecodeReceipt> {
    if bytes.len() < 12 {
        return Err(Error::CorruptData("envelope is shorter than header".into()));
    }
    let magic = &bytes[..4];
    let payload_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if payload_len > MAX_PAYLOAD {
        return Err(Error::CorruptData(
            "payload exceeds configured limit".into(),
        ));
    }
    let expected = 8usize
        .checked_add(payload_len)
        .and_then(|value| value.checked_add(4))
        .ok_or(Error::Overflow("envelope length"))?;
    if bytes.len() != expected {
        return Err(Error::CorruptData(format!(
            "envelope length mismatch: expected {expected}, got {}",
            bytes.len()
        )));
    }
    let payload = &bytes[8..8 + payload_len];
    let declared_checksum = u32::from_le_bytes(bytes[8 + payload_len..].try_into().unwrap());
    let actual_checksum = crc32(payload);
    if declared_checksum != actual_checksum {
        return Err(Error::CorruptData(format!(
            "checksum mismatch: declared {declared_checksum:08x}, actual {actual_checksum:08x}"
        )));
    }
    let mut reader = Reader::new(payload);
    let receipt = if magic == MAGIC_V1 {
        decode_v1(&mut reader, actual_checksum)?
    } else if magic == MAGIC_V2 {
        decode_v2(&mut reader, actual_checksum)?
    } else {
        return Err(Error::CorruptData("unknown sketch magic".into()));
    };
    if !reader.is_empty() {
        return Err(Error::CorruptData(format!(
            "{} trailing payload bytes",
            reader.remaining()
        )));
    }
    Ok(receipt)
}

fn decode_v1(reader: &mut Reader<'_>, checksum: u32) -> Result<DecodeReceipt> {
    let version = reader.u16()?;
    if version != VERSION_V1 {
        return Err(Error::UnsupportedVersion(version));
    }
    let k = reader.u32()? as usize;
    let count = reader.u64()?;
    let count_usize =
        usize::try_from(count).map_err(|_| Error::CorruptData("v1 count too large".into()))?;
    let required = count_usize
        .checked_mul(8)
        .ok_or(Error::Overflow("v1 values length"))?;
    if reader.remaining() != required {
        return Err(Error::CorruptData(
            "v1 observation count does not match payload".into(),
        ));
    }
    let mut sketch = Sketch::new(k)?;
    for _ in 0..count_usize {
        sketch.insert(reader.i64()?)?;
    }
    let canonical_len = encode_v2(&sketch)?.len();
    Ok(DecodeReceipt {
        sketch,
        source_format: Format::V1,
        migrated: true,
        checksum,
        canonical_len,
    })
}

fn decode_v2(reader: &mut Reader<'_>, checksum: u32) -> Result<DecodeReceipt> {
    let version = reader.u16()?;
    if version != VERSION_V2 {
        return Err(Error::UnsupportedVersion(version));
    }
    let k = reader.u32()? as usize;
    let count = reader.u64()?;
    let rank_error = reader.u64()?;
    let level_count = reader.u16()? as usize;
    if level_count == 0 || level_count > 63 {
        return Err(Error::CorruptData("invalid level count".into()));
    }
    let mut levels = Vec::with_capacity(level_count);
    let mut compactions = Vec::with_capacity(level_count);
    for _ in 0..level_count {
        compactions.push(reader.u64()?);
        let retained = reader.u32()? as usize;
        let required = retained
            .checked_mul(8)
            .ok_or(Error::Overflow("retained values length"))?;
        if required > reader.remaining() {
            return Err(Error::CorruptData("retained values exceed payload".into()));
        }
        let mut values = Vec::with_capacity(retained);
        for _ in 0..retained {
            values.push(reader.i64()?);
        }
        if !values.windows(2).all(|pair| pair[0] <= pair[1]) {
            return Err(Error::CorruptData(
                "v2 level values are not canonical".into(),
            ));
        }
        levels.push(values);
    }
    let sketch = Sketch::from_parts(k, count, rank_error, levels, compactions)?;
    let canonical_len = encode_v2(&sketch)?.len();
    Ok(DecodeReceipt {
        sketch,
        source_format: Format::V2,
        migrated: false,
        checksum,
        canonical_len,
    })
}

fn envelope(magic: &[u8; 4], payload: Vec<u8>) -> Result<Vec<u8>> {
    if payload.len() > MAX_PAYLOAD {
        return Err(Error::InvalidInput("encoded payload exceeds limit".into()));
    }
    let mut result = Vec::with_capacity(8 + payload.len() + 4);
    result.extend_from_slice(magic);
    result.extend_from_slice(&to_u32(payload.len(), "payload length")?.to_le_bytes());
    result.extend_from_slice(&payload);
    result.extend_from_slice(&crc32(&payload).to_le_bytes());
    Ok(result)
}

pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in bytes {
        crc ^= *byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

fn to_u32(value: usize, label: &'static str) -> Result<u32> {
    u32::try_from(value).map_err(|_| Error::Overflow(label))
}

fn to_u16(value: usize, label: &'static str) -> Result<u16> {
    u16::try_from(value).map_err(|_| Error::Overflow(label))
}

struct Writer {
    bytes: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    fn u16(&mut self, value: u16) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn i64(&mut self, value: i64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.cursor
    }

    fn is_empty(&self) -> bool {
        self.cursor == self.bytes.len()
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        if self.remaining() < N {
            return Err(Error::CorruptData("unexpected end of payload".into()));
        }
        let result = self.bytes[self.cursor..self.cursor + N].try_into().unwrap();
        self.cursor += N;
        Ok(result)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_round_trip_is_canonical() {
        let sketch = Sketch::from_values(8, (0..500).rev()).unwrap();
        let bytes = encode_v2(&sketch).unwrap();
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded.source_format, Format::V2);
        assert_eq!(decoded.sketch.k(), sketch.k());
        assert_eq!(decoded.sketch.count(), sketch.count());
        assert_eq!(decoded.sketch.rank_error(), sketch.rank_error());
        for fraction in [0.0, 0.1, 0.5, 0.9, 1.0] {
            assert_eq!(
                decoded.sketch.quantile(fraction).unwrap(),
                sketch.quantile(fraction).unwrap()
            );
        }
        assert_eq!(encode_v2(&decoded.sketch).unwrap(), bytes);
    }

    #[test]
    fn v1_is_migrated_by_real_decoder() {
        let bytes = encode_v1(16, &[9, 1, 4, 4, 7]).unwrap();
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded.source_format, Format::V1);
        assert!(decoded.migrated);
        assert_eq!(decoded.sketch.quantile(0.5).unwrap().value, 4);
    }

    #[test]
    fn v2_preserves_unclamped_raw_rank_error() {
        // Folding many compacted tenants drives the raw budget above the total
        // row count; sealing must not truncate it to the clamped query bound.
        let mut folded = Sketch::from_values(8, 0..1_000).unwrap();
        for index in 1..20u64 {
            let start = (index * 1_000) as i64;
            let next = Sketch::from_values(8, start..start + 1_000).unwrap();
            folded = folded.merge(&next).unwrap();
        }
        assert!(folded.raw_rank_error() > folded.count());
        let bytes = encode_v2(&folded).unwrap();
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded.sketch.raw_rank_error(), folded.raw_rank_error());
        assert_eq!(decoded.sketch.rank_error(), folded.rank_error());
        assert_eq!(encode_v2(&decoded.sketch).unwrap(), bytes);
    }

    #[test]
    fn truncation_and_corruption_are_rejected() {
        let bytes = encode_v2(&Sketch::from_values(8, 0..100).unwrap()).unwrap();
        assert!(decode(&bytes[..bytes.len() - 1]).is_err());
        let mut corrupt = bytes;
        corrupt[12] ^= 0x40;
        assert!(matches!(decode(&corrupt), Err(Error::CorruptData(_))));
    }
}
