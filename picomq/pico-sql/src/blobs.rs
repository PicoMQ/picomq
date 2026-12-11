use std::collections::BTreeMap;

use bytes::{Buf, BufMut};

use crate::error::SqlError;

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
