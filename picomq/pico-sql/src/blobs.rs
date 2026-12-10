use std::collections::BTreeMap;

use bytes::{Buf, BufMut};
use s3stream::StreamOffsetRange;

use crate::error::SqlError;

const RANGE_LEN: usize = 8 * 4;

pub(crate) fn encode_ranges(
    ranges: &[StreamOffsetRange],
    sizes: &[u64],
) -> Result<Vec<u8>, SqlError> {
    if ranges.len() != sizes.len() {
        return Err(SqlError::Unstorable("object ranges without one size each"));
    }

    let mut out = Vec::with_capacity(ranges.len() * RANGE_LEN);
    for (range, size) in ranges.iter().zip(sizes) {
        out.put_u64(range.stream_id);
        out.put_u64(range.start_offset);
        out.put_u64(range.end_offset);
        out.put_u64(*size);
    }
    Ok(out)
}

pub(crate) fn decode_ranges(
    mut raw: &[u8],
) -> Result<(Vec<StreamOffsetRange>, Vec<u64>), SqlError> {
    if !raw.len().is_multiple_of(RANGE_LEN) {
        return Err(SqlError::Truncated("object ranges"));
    }

    let count = raw.len() / RANGE_LEN;
    let mut ranges = Vec::with_capacity(count);
    let mut sizes = Vec::with_capacity(count);
    while raw.has_remaining() {
        ranges.push(StreamOffsetRange {
            stream_id: raw.get_u64(),
            start_offset: raw.get_u64(),
            end_offset: raw.get_u64(),
        });
        sizes.push(raw.get_u64());
    }
    Ok((ranges, sizes))
}

pub(crate) fn encode_addresses(addresses: &BTreeMap<String, String>) -> Result<Vec<u8>, SqlError> {
    let mut out = Vec::new();
    for (protocol, address) in addresses {
        for part in [protocol, address] {
            let len = u32::try_from(part.len())
                .map_err(|_| SqlError::Unstorable("a protocol address over 4 GiB"))?;
            out.put_u32(len);
            out.put_slice(part.as_bytes());
        }
    }
    Ok(out)
}

pub(crate) fn decode_addresses(mut raw: &[u8]) -> Result<BTreeMap<String, String>, SqlError> {
    let mut addresses = BTreeMap::new();
    while raw.has_remaining() {
        let protocol = take_text(&mut raw)?;
        let address = take_text(&mut raw)?;
        addresses.insert(protocol, address);
    }
    Ok(addresses)
}

fn take_text(raw: &mut &[u8]) -> Result<String, SqlError> {
    if raw.remaining() < 4 {
        return Err(SqlError::Truncated("protocol addresses"));
    }

    let len =
        usize::try_from(raw.get_u32()).map_err(|_| SqlError::Truncated("protocol addresses"))?;
    if raw.remaining() < len {
        return Err(SqlError::Truncated("protocol addresses"));
    }

    let text = String::from_utf8(raw[..len].to_vec())
        .map_err(|_| SqlError::NotUtf8("protocol address"))?;
    raw.advance(len);
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_round_trip() {
        let ranges = vec![
            StreamOffsetRange {
                stream_id: 1,
                start_offset: 0,
                end_offset: 10,
            },
            StreamOffsetRange {
                stream_id: 4,
                start_offset: 7,
                end_offset: 9,
            },
        ];
        let encoded = encode_ranges(&ranges, &[100, 20]).unwrap();

        assert_eq!(decode_ranges(&encoded).unwrap(), (ranges, vec![100, 20]));
        assert!(decode_ranges(&encoded[..encoded.len() - 1]).is_err());
    }

    #[test]
    fn addresses_round_trip() {
        let addresses = BTreeMap::from([
            ("kafka".to_owned(), "10.0.0.1:9092".to_owned()),
            ("pico".to_owned(), String::new()),
        ]);
        let encoded = encode_addresses(&addresses).unwrap();

        assert_eq!(decode_addresses(&encoded).unwrap(), addresses);
        assert!(decode_addresses(&encoded[..encoded.len() - 1]).is_err());
    }
}
