use bytes::Bytes;
use std::io;

/// Decode a Redis listpack blob into a list of byte strings.
///
/// Listpack format:
///   tot-bytes(u32 LE) + num-elements(u16 LE) + entries... + 0xFF
///
/// Each entry: encoding byte(s) + data + back-length varint
///
/// Encoding types:
///   0xxxxxxx                -> 7-bit unsigned int (0..127)
///   10xxxxxx + N bytes      -> string, 6-bit length (0..63)
///   110xxxxx + 1 byte       -> 13-bit signed int
///   1110xxxx + 1 byte       -> string, 12-bit length (0..4095)
///   11110000 + 4 bytes      -> string, 32-bit length
///   11110001 + 2 bytes      -> i16 LE
///   11110010 + 3 bytes      -> i24 LE
///   11110011 + 4 bytes      -> i32 LE
///   11110100 + 8 bytes      -> i64 LE
pub fn decode_listpack(data: &[u8]) -> io::Result<Vec<Bytes>> {
    if data.len() < 7 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "listpack too short",
        ));
    }

    let _tot_bytes = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
    let num_elements = u16::from_le_bytes([data[4], data[5]]) as usize;

    let mut pos = 6; // after header
    let mut entries = Vec::with_capacity(num_elements);

    loop {
        if pos >= data.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "listpack: unexpected end",
            ));
        }

        // End marker
        if data[pos] == 0xFF {
            break;
        }

        let entry_start = pos;
        let enc = data[pos];

        if enc & 0x80 == 0 {
            // 0xxxxxxx: 7-bit unsigned int
            let val = (enc & 0x7F) as u64;
            entries.push(Bytes::from(val.to_string()));
            pos += 1;
        } else if enc & 0xC0 == 0x80 {
            // 10xxxxxx: string with 6-bit length
            let len = (enc & 0x3F) as usize;
            pos += 1;
            if pos + len > data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "listpack: string overflows",
                ));
            }
            entries.push(Bytes::copy_from_slice(&data[pos..pos + len]));
            pos += len;
        } else if enc & 0xE0 == 0xC0 {
            // 110xxxxx + 1 byte: 13-bit signed int
            if pos + 1 >= data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "listpack: truncated 13-bit int",
                ));
            }
            let raw = ((enc as u16 & 0x1F) << 8) | (data[pos + 1] as u16);
            // Sign-extend from 13 bits
            let val = if raw & 0x1000 != 0 {
                (raw as i16) | !0x1FFF
            } else {
                raw as i16
            };
            entries.push(Bytes::from(val.to_string()));
            pos += 2;
        } else if enc & 0xF0 == 0xE0 {
            // 1110xxxx + 1 byte: string with 12-bit length
            if pos + 1 >= data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "listpack: truncated 12-bit len",
                ));
            }
            let len = (((enc & 0x0F) as usize) << 8) | (data[pos + 1] as usize);
            pos += 2;
            if pos + len > data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "listpack: string overflows",
                ));
            }
            entries.push(Bytes::copy_from_slice(&data[pos..pos + len]));
            pos += len;
        } else {
            match enc {
                0xF0 => {
                    // 32-bit length string
                    if pos + 5 > data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "listpack: truncated 32-bit len",
                        ));
                    }
                    let len = u32::from_le_bytes([
                        data[pos + 1],
                        data[pos + 2],
                        data[pos + 3],
                        data[pos + 4],
                    ]) as usize;
                    pos += 5;
                    if pos + len > data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "listpack: string overflows",
                        ));
                    }
                    entries.push(Bytes::copy_from_slice(&data[pos..pos + len]));
                    pos += len;
                }
                0xF1 => {
                    // i16 LE
                    if pos + 3 > data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "listpack: truncated i16",
                        ));
                    }
                    let val = i16::from_le_bytes([data[pos + 1], data[pos + 2]]);
                    entries.push(Bytes::from(val.to_string()));
                    pos += 3;
                }
                0xF2 => {
                    // i24 LE (3 bytes, sign-extended)
                    if pos + 4 > data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "listpack: truncated i24",
                        ));
                    }
                    let raw = (data[pos + 1] as i32)
                        | ((data[pos + 2] as i32) << 8)
                        | ((data[pos + 3] as i32) << 16);
                    let val = if raw & 0x800000 != 0 {
                        raw | !0xFFFFFF
                    } else {
                        raw
                    };
                    entries.push(Bytes::from(val.to_string()));
                    pos += 4;
                }
                0xF3 => {
                    // i32 LE
                    if pos + 5 > data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "listpack: truncated i32",
                        ));
                    }
                    let val = i32::from_le_bytes([
                        data[pos + 1],
                        data[pos + 2],
                        data[pos + 3],
                        data[pos + 4],
                    ]);
                    entries.push(Bytes::from(val.to_string()));
                    pos += 5;
                }
                0xF4 => {
                    // i64 LE
                    if pos + 9 > data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "listpack: truncated i64",
                        ));
                    }
                    let val = i64::from_le_bytes([
                        data[pos + 1],
                        data[pos + 2],
                        data[pos + 3],
                        data[pos + 4],
                        data[pos + 5],
                        data[pos + 6],
                        data[pos + 7],
                        data[pos + 8],
                    ]);
                    entries.push(Bytes::from(val.to_string()));
                    pos += 9;
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("listpack: unknown encoding 0x{enc:02X}"),
                    ));
                }
            }
        }

        // Skip the back-length. Redis writes it to be read right to left
        // (the first byte has its high bit clear, the others set), so it
        // cannot be delimited reading forwards: its size follows from the
        // length of the entry just decoded.
        let backlen = backlen_size(pos - entry_start);
        if pos + backlen > data.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "listpack: truncated back-length",
            ));
        }
        pos += backlen;
    }

    Ok(entries)
}

/// How many bytes `lpEncodeBacklen` (Redis' listpack.c) uses for the
/// back-length of an entry of `len` bytes (encoding + data). Redis' bounds
/// are `<= 127`, `< 16383`, `< 2097151` and `< 268435455`, not powers of two.
fn backlen_size(len: usize) -> usize {
    match len {
        0..=127 => 1,
        128..=16_382 => 2,
        16_383..=2_097_150 => 3,
        2_097_151..=268_435_454 => 4,
        _ => 5,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a simple listpack from entries. Each entry is either a small uint or a short string.
    fn build_listpack(items: &[ListpackItem]) -> Vec<u8> {
        let mut body = Vec::new();

        for item in items {
            let entry_start = body.len();

            match item {
                ListpackItem::Uint(v) => {
                    assert!(*v < 128);
                    body.push(*v as u8); // 0xxxxxxx encoding
                }
                ListpackItem::Str(s) => {
                    if s.len() < 64 {
                        body.push(0x80 | s.len() as u8); // 10xxxxxx encoding
                    } else if s.len() < 4096 {
                        // 1110xxxx + 1 byte (LP_ENCODING_12BIT_STR)
                        body.push(0xE0 | (s.len() >> 8) as u8);
                        body.push(s.len() as u8);
                    } else {
                        body.push(0xF0); // LP_ENCODING_32BIT_STR
                        body.extend_from_slice(&(s.len() as u32).to_le_bytes());
                    }
                    body.extend_from_slice(s);
                }
            }

            // Back-length: entry size (encoding + data, excluding back-length itself)
            let entry_len = body.len() - entry_start;
            encode_backlen(&mut body, entry_len);
        }

        body.push(0xFF); // end marker

        let total = 6 + body.len();
        let mut data = Vec::new();
        data.extend_from_slice(&(total as u32).to_le_bytes()); // tot-bytes
        data.extend_from_slice(&(items.len() as u16).to_le_bytes()); // num-elements
        data.extend(body);

        data
    }

    enum ListpackItem<'a> {
        Uint(u64),
        Str(&'a [u8]),
    }

    /// `lpEncodeBacklen` from Redis' listpack.c, byte for byte: the
    /// high-order 7-bit group comes first with its top bit clear, each
    /// lower group follows with its top bit set, so that `lpDecodeBacklen`
    /// can read it right to left from the entry's last byte. Note Redis'
    /// bounds (`< 16383`, not `< 16384`, and so on).
    fn encode_backlen(buf: &mut Vec<u8>, len: usize) {
        let l = len as u64;
        if l <= 127 {
            buf.push(l as u8);
        } else if l < 16383 {
            buf.extend_from_slice(&[(l >> 7) as u8, ((l & 127) | 128) as u8]);
        } else if l < 2097151 {
            buf.extend_from_slice(&[
                (l >> 14) as u8,
                (((l >> 7) & 127) | 128) as u8,
                ((l & 127) | 128) as u8,
            ]);
        } else if l < 268435455 {
            buf.extend_from_slice(&[
                (l >> 21) as u8,
                (((l >> 14) & 127) | 128) as u8,
                (((l >> 7) & 127) | 128) as u8,
                ((l & 127) | 128) as u8,
            ]);
        } else {
            buf.extend_from_slice(&[
                (l >> 28) as u8,
                (((l >> 21) & 127) | 128) as u8,
                (((l >> 14) & 127) | 128) as u8,
                (((l >> 7) & 127) | 128) as u8,
                ((l & 127) | 128) as u8,
            ]);
        }
    }

    #[test]
    fn test_listpack_multibyte_backlen() {
        // A 200-byte string: 12-bit header (2 bytes) + 200 = 202-byte entry,
        // whose back-length Redis writes as [202 >> 7, (202 & 127) | 128].
        let long = vec![b'x'; 200];
        let lp = build_listpack(&[
            ListpackItem::Str(&long),
            ListpackItem::Str(b"next"),
            ListpackItem::Uint(7),
        ]);
        assert_eq!(&lp[6..8], &[0xE0, 200]);
        assert_eq!(&lp[208..210], &[0x01, 0xCA]);
        let result = decode_listpack(&lp).unwrap();
        assert_eq!(
            result,
            vec![Bytes::from(long), Bytes::from("next"), Bytes::from("7")]
        );
    }

    #[test]
    fn test_listpack_uints() {
        let lp = build_listpack(&[
            ListpackItem::Uint(0),
            ListpackItem::Uint(42),
            ListpackItem::Uint(127),
        ]);
        let result = decode_listpack(&lp).unwrap();
        assert_eq!(
            result,
            vec![Bytes::from("0"), Bytes::from("42"), Bytes::from("127")]
        );
    }

    #[test]
    fn test_listpack_strings() {
        let lp = build_listpack(&[ListpackItem::Str(b"hello"), ListpackItem::Str(b"world")]);
        let result = decode_listpack(&lp).unwrap();
        assert_eq!(result, vec![Bytes::from("hello"), Bytes::from("world")]);
    }

    #[test]
    fn test_listpack_mixed() {
        let lp = build_listpack(&[ListpackItem::Str(b"name"), ListpackItem::Uint(99)]);
        let result = decode_listpack(&lp).unwrap();
        assert_eq!(result, vec![Bytes::from("name"), Bytes::from("99")]);
    }

    #[test]
    fn test_listpack_empty() {
        let lp = build_listpack(&[]);
        let result = decode_listpack(&lp).unwrap();
        assert!(result.is_empty());
    }
}
