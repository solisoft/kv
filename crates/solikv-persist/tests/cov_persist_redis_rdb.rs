//! The Redis RDB importer (`redis_rdb`) and `RESTORE` (`dump::restore`),
//! fed byte streams built by hand following Redis' `rdb.h`, `ziplist.c`,
//! `listpack.c` and `intset.c` layouts: the older encodings (ziplists,
//! intsets, quicklists, LZF strings), the types that are skipped (modules,
//! streams, zipmaps), every opcode of the file loop, and malformed input,
//! which must fail cleanly.

use std::collections::HashMap;
use std::io::{self, Cursor};

use bytes::Bytes;
use solikv_core::types::{KeyEntry, RedisValue};
use solikv_persist::dump::{crc64, restore, RestoreError};
use solikv_persist::redis_rdb::intset::decode_intset;
use solikv_persist::redis_rdb::listpack::decode_listpack;
use solikv_persist::redis_rdb::parser::{LengthResult, RdbReader};
use solikv_persist::redis_rdb::ziplist::decode_ziplist;
use solikv_persist::redis_rdb::{import_redis_rdb, import_redis_rdb_dbs, ImportStats};

// ---------------------------------------------------------------------------
// RDB primitives
// ---------------------------------------------------------------------------

const OP_AUX: u8 = 0xFA;
const OP_RESIZEDB: u8 = 0xFB;
const OP_EXPIRETIME_MS: u8 = 0xFC;
const OP_EXPIRETIME: u8 = 0xFD;
const OP_SELECTDB: u8 = 0xFE;
const OP_EOF: u8 = 0xFF;
const OP_IDLE: u8 = 0xF8;
const OP_FREQ: u8 = 0xF9;

/// `rdbSaveLen`: 6-bit, 14-bit, 32-bit or 64-bit.
fn put_len(out: &mut Vec<u8>, n: u64) {
    if n < 64 {
        out.push(n as u8);
    } else if n < 16384 {
        out.push(0x40 | (n >> 8) as u8);
        out.push(n as u8);
    } else if n <= u32::MAX as u64 {
        out.push(0x80);
        out.extend_from_slice(&(n as u32).to_be_bytes());
    } else {
        out.push(0x81);
        out.extend_from_slice(&n.to_be_bytes());
    }
}

fn put_str(out: &mut Vec<u8>, s: &[u8]) {
    put_len(out, s.len() as u64);
    out.extend_from_slice(s);
}

fn len_bytes(n: u64) -> Vec<u8> {
    let mut v = Vec::new();
    put_len(&mut v, n);
    v
}

fn str_bytes(s: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    put_str(&mut v, s);
    v
}

// ---------------------------------------------------------------------------
// Ziplists (ziplist.c)
// ---------------------------------------------------------------------------

/// Entries given as their `encoding + data`; prevlen fields, header and end
/// marker added here.
fn ziplist(entries: &[Vec<u8>]) -> Vec<u8> {
    let mut body = Vec::new();
    let mut prev = 0usize;
    let mut tail = 0usize;
    for e in entries {
        let start = body.len();
        tail = 10 + start;
        if prev < 254 {
            body.push(prev as u8);
        } else {
            body.push(0xFE);
            body.extend_from_slice(&(prev as u32).to_le_bytes());
        }
        body.extend_from_slice(e);
        prev = body.len() - start;
    }
    body.push(0xFF);
    let mut zl = Vec::new();
    zl.extend_from_slice(&((10 + body.len()) as u32).to_le_bytes());
    zl.extend_from_slice(&(tail.max(10) as u32).to_le_bytes());
    zl.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    zl.extend(body);
    zl
}

fn zl_str(s: &[u8]) -> Vec<u8> {
    let n = s.len();
    let mut e = if n < 64 {
        vec![n as u8]
    } else if n < 16384 {
        vec![0x40 | (n >> 8) as u8, n as u8]
    } else {
        let mut v = vec![0x80];
        v.extend_from_slice(&(n as u32).to_be_bytes());
        v
    };
    e.extend_from_slice(s);
    e
}

fn zl_i16(v: i16) -> Vec<u8> {
    let mut e = vec![0xC0];
    e.extend_from_slice(&v.to_le_bytes());
    e
}

fn zl_i32(v: i32) -> Vec<u8> {
    let mut e = vec![0xD0];
    e.extend_from_slice(&v.to_le_bytes());
    e
}

fn zl_i64(v: i64) -> Vec<u8> {
    let mut e = vec![0xE0];
    e.extend_from_slice(&v.to_le_bytes());
    e
}

fn zl_i24(v: i32) -> Vec<u8> {
    let mut e = vec![0xF0];
    e.extend_from_slice(&v.to_le_bytes()[..3]);
    e
}

fn zl_i8(v: i8) -> Vec<u8> {
    vec![0xFE, v as u8]
}

/// The 4-bit immediate, 0..=12.
fn zl_imm(v: u8) -> Vec<u8> {
    assert!(v <= 12);
    vec![0xF1 + v]
}

/// A ziplist header announcing `n` entries, followed by raw `rest`.
fn zl_raw(rest: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&((10 + rest.len()) as u32).to_le_bytes());
    v.extend_from_slice(&10u32.to_le_bytes());
    v.extend_from_slice(&1u16.to_le_bytes());
    v.extend_from_slice(rest);
    v
}

// ---------------------------------------------------------------------------
// Listpacks (listpack.c)
// ---------------------------------------------------------------------------

/// `lpEncodeBacklen`, byte for byte: the high-order 7-bit group first with
/// its top bit clear, the lower groups after it with their top bit set
/// (`lpDecodeBacklen` reads it right to left). Redis' bounds are
/// `<= 127`, `< 16383`, `< 2097151`, `< 268435455`.
fn lp_backlen(l: u64) -> Vec<u8> {
    if l <= 127 {
        vec![l as u8]
    } else if l < 16383 {
        vec![(l >> 7) as u8, ((l & 127) | 128) as u8]
    } else if l < 2097151 {
        vec![
            (l >> 14) as u8,
            (((l >> 7) & 127) | 128) as u8,
            ((l & 127) | 128) as u8,
        ]
    } else if l < 268435455 {
        vec![
            (l >> 21) as u8,
            (((l >> 14) & 127) | 128) as u8,
            (((l >> 7) & 127) | 128) as u8,
            ((l & 127) | 128) as u8,
        ]
    } else {
        vec![
            (l >> 28) as u8,
            (((l >> 21) & 127) | 128) as u8,
            (((l >> 14) & 127) | 128) as u8,
            (((l >> 7) & 127) | 128) as u8,
            ((l & 127) | 128) as u8,
        ]
    }
}

/// Entries given as their `encoding + data`; each gets its back-length.
fn listpack(entries: &[Vec<u8>]) -> Vec<u8> {
    let mut body = Vec::new();
    for e in entries {
        body.extend_from_slice(e);
        body.extend(lp_backlen(e.len() as u64));
    }
    body.push(0xFF);
    let mut lp = Vec::new();
    lp.extend_from_slice(&((6 + body.len()) as u32).to_le_bytes());
    lp.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    lp.extend(body);
    lp
}

/// `LP_ENCODING_6BIT_STR`.
fn lp_str(s: &[u8]) -> Vec<u8> {
    assert!(s.len() < 64);
    let mut e = vec![0x80 | s.len() as u8];
    e.extend_from_slice(s);
    e
}

/// The smallest integer encoding `lpEncodeIntegerGetType` picks.
fn lp_int(v: i64) -> Vec<u8> {
    if (0..=127).contains(&v) {
        vec![v as u8]
    } else if (-4096..=4095).contains(&v) {
        let u = (if v < 0 { (1i64 << 13) + v } else { v }) as u16;
        vec![0xC0 | (u >> 8) as u8, u as u8]
    } else if (-32768..=32767).contains(&v) {
        let mut e = vec![0xF1];
        e.extend_from_slice(&(v as i16).to_le_bytes());
        e
    } else if (-8_388_608..=8_388_607).contains(&v) {
        let mut e = vec![0xF2];
        e.extend_from_slice(&(v as i32).to_le_bytes()[..3]);
        e
    } else if (i32::MIN as i64..=i32::MAX as i64).contains(&v) {
        let mut e = vec![0xF3];
        e.extend_from_slice(&(v as i32).to_le_bytes());
        e
    } else {
        let mut e = vec![0xF4];
        e.extend_from_slice(&v.to_le_bytes());
        e
    }
}

/// A string entry with the smallest encoding `lpEncodeString` picks:
/// 6-bit, 12-bit or 32-bit length.
fn lp_long_str(s: &[u8]) -> Vec<u8> {
    let mut e = if s.len() < 64 {
        vec![0x80 | s.len() as u8]
    } else if s.len() < 4096 {
        vec![0xE0 | (s.len() >> 8) as u8, s.len() as u8]
    } else {
        let mut e = vec![0xF0];
        e.extend_from_slice(&(s.len() as u32).to_le_bytes());
        e
    };
    e.extend_from_slice(s);
    e
}

/// A listpack header followed by raw `rest`.
fn lp_raw(rest: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&((6 + rest.len()) as u32).to_le_bytes());
    v.extend_from_slice(&1u16.to_le_bytes());
    v.extend_from_slice(rest);
    v
}

// ---------------------------------------------------------------------------
// Intsets (intset.c)
// ---------------------------------------------------------------------------

fn intset16(vals: &[i16]) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&2u32.to_le_bytes());
    v.extend_from_slice(&(vals.len() as u32).to_le_bytes());
    for x in vals {
        v.extend_from_slice(&x.to_le_bytes());
    }
    v
}

// ---------------------------------------------------------------------------
// RESTORE payloads and RDB files
// ---------------------------------------------------------------------------

/// A `DUMP` payload: type, value, RDB version, CRC64.
fn payload(ty: u8, body: &[u8]) -> Vec<u8> {
    let mut p = vec![ty];
    p.extend_from_slice(body);
    p.extend_from_slice(&9u16.to_le_bytes());
    let crc = crc64(0, &p);
    p.extend_from_slice(&crc.to_le_bytes());
    p
}

fn restored(ty: u8, body: &[u8]) -> Result<RedisValue, RestoreError> {
    restore(&payload(ty, body))
}

/// A whole RDB file: magic, version, `body`, EOF and an (unchecked) CRC64.
fn rdb_file(version: &str, body: &[u8]) -> Vec<u8> {
    let mut f = b"REDIS".to_vec();
    f.extend_from_slice(version.as_bytes());
    f.extend_from_slice(body);
    f.push(OP_EOF);
    f.extend_from_slice(&[0u8; 8]);
    f
}

type Keys = HashMap<Vec<u8>, (u32, KeyEntry)>;

fn import(file: &[u8]) -> io::Result<(Keys, ImportStats)> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dump.rdb");
    std::fs::write(&path, file).unwrap();
    let (buckets, stats) = import_redis_rdb_dbs(&path, 3)?;
    let mut keys = HashMap::new();
    for (db, k, e) in buckets.into_iter().flatten() {
        assert!(keys.insert(k.to_vec(), (db, e)).is_none(), "duplicate key");
    }
    Ok((keys, stats))
}

fn key(out: &mut Vec<u8>, ty: u8, name: &[u8], body: &[u8]) {
    out.push(ty);
    put_str(out, name);
    out.extend_from_slice(body);
}

fn expired_key(out: &mut Vec<u8>, ty: u8, name: &[u8], body: &[u8]) {
    out.push(OP_EXPIRETIME_MS);
    out.extend_from_slice(&1u64.to_le_bytes());
    key(out, ty, name, body);
}

fn now_ms() -> u64 {
    solikv_core::now_millis()
}

// ---------------------------------------------------------------------------
// Value inspection
// ---------------------------------------------------------------------------

fn strs(items: impl IntoIterator<Item = Bytes>) -> Vec<String> {
    items
        .into_iter()
        .map(|b| String::from_utf8(b.to_vec()).unwrap())
        .collect()
}

fn as_list(v: &RedisValue) -> Vec<String> {
    match v {
        RedisValue::List(l) => strs(l.iter().cloned()),
        other => panic!("expected a list, got {other:?}"),
    }
}

fn as_set(v: &RedisValue) -> Vec<String> {
    match v {
        RedisValue::Set(s) => {
            let mut m = strs(s.iter().cloned());
            m.sort();
            m
        }
        other => panic!("expected a set, got {other:?}"),
    }
}

fn as_hash(v: &RedisValue) -> Vec<(String, String)> {
    match v {
        RedisValue::Hash(h) => {
            let mut m: Vec<(String, String)> = h
                .iter()
                .map(|(f, v)| {
                    (
                        String::from_utf8(f.to_vec()).unwrap(),
                        String::from_utf8(v.to_vec()).unwrap(),
                    )
                })
                .collect();
            m.sort();
            m
        }
        other => panic!("expected a hash, got {other:?}"),
    }
}

fn zscore(v: &RedisValue, member: &str) -> Option<f64> {
    match v {
        RedisValue::ZSet(z) => z.score(&Bytes::copy_from_slice(member.as_bytes())),
        other => panic!("expected a sorted set, got {other:?}"),
    }
}

fn zlen(v: &RedisValue) -> usize {
    match v {
        RedisValue::ZSet(z) => z.len(),
        other => panic!("expected a sorted set, got {other:?}"),
    }
}

fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = p
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
    v.sort();
    v
}

fn assert_invalid<T: std::fmt::Debug>(r: io::Result<T>, needle: &str) {
    let e = r.expect_err("expected an error");
    assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
    assert!(e.to_string().contains(needle), "{e:?} lacks {needle:?}");
}

// ---------------------------------------------------------------------------
// Ziplist decoder
// ---------------------------------------------------------------------------

#[test]
fn ziplist_decodes_every_string_and_integer_encoding() {
    let medium = vec![b'm'; 100];
    let long = vec![b'L'; 20_000];
    let zl = ziplist(&[
        zl_str(b"hi"),
        zl_str(&medium),
        zl_str(&long),
        // After a 20 kB entry the prevlen takes five bytes.
        zl_i16(-300),
        zl_i32(70_000),
        zl_i64(-5_000_000_000),
        zl_i24(-100_000),
        zl_i24(100_000),
        zl_i8(-7),
        zl_imm(0),
        zl_imm(12),
        zl_str(b"after"),
    ]);
    let got = strs(decode_ziplist(&zl).unwrap());
    let mut want = vec![
        "hi".to_string(),
        String::from_utf8(medium).unwrap(),
        String::from_utf8(long).unwrap(),
    ];
    want.extend(
        [
            "-300",
            "70000",
            "-5000000000",
            "-100000",
            "100000",
            "-7",
            "0",
            "12",
            "after",
        ]
        .map(String::from),
    );
    assert_eq!(got, want);
}

#[test]
fn ziplist_damage_is_an_error_not_a_panic() {
    assert_invalid(decode_ziplist(&[0u8; 5]), "too short");
    // An entry, then the blob ends without the 0xFF marker.
    assert_invalid(decode_ziplist(&zl_raw(&[0, 1, b'a'])), "unexpected end");
    // A five-byte prevlen running off the end.
    assert_invalid(
        decode_ziplist(&zl_raw(&[0xFE, 1, 2, 3, 4])),
        "truncated entry",
    );
    let cases: &[(&[u8], &str)] = &[
        (&[0, 10, b'a'], "string overflows"),
        (&[0, 0x40], "truncated 14-bit len"),
        (&[0, 0x40, 50, b'a'], "string overflows"),
        (&[0, 0x80, 0, 0], "truncated 32-bit len"),
        (&[0, 0x80, 0, 0, 0, 9, b'a'], "string overflows"),
        (&[0, 0xC0, 1], "truncated i16"),
        (&[0, 0xD0, 1, 2], "truncated i32"),
        (&[0, 0xE0, 1], "truncated i64"),
        (&[0, 0xF0, 1], "truncated i24"),
        (&[0, 0xFE], "truncated i8"),
        (&[0, 0xC1, 0xFF], "unknown integer encoding 0xC1"),
    ];
    for (rest, needle) in cases {
        assert_invalid(decode_ziplist(&zl_raw(rest)), needle);
    }
}

// ---------------------------------------------------------------------------
// Listpack decoder
// ---------------------------------------------------------------------------

#[test]
fn listpack_decodes_every_string_and_integer_encoding() {
    // 12-bit and 32-bit string encodings with short payloads: valid (the
    // decoder goes by the encoding byte), and their entries stay under the
    // one-byte back-length.
    let mut str12 = vec![0xE0, 3];
    str12.extend_from_slice(b"abc");
    let mut str32 = vec![0xF0, 3, 0, 0, 0];
    str32.extend_from_slice(b"xyz");
    let lp = listpack(&[
        lp_int(5),
        lp_str(b"str"),
        lp_int(-1),
        lp_int(4095),
        lp_int(-4096),
        str12,
        str32,
        lp_int(-20_000),
        lp_int(1_000_000),
        lp_int(-1_000_000),
        lp_int(2_000_000_000),
        lp_int(i64::MIN),
        lp_str(b""),
    ]);
    assert_eq!(
        strs(decode_listpack(&lp).unwrap()),
        [
            "5",
            "str",
            "-1",
            "4095",
            "-4096",
            "abc",
            "xyz",
            "-20000",
            "1000000",
            "-1000000",
            "2000000000",
            &i64::MIN.to_string(),
            "",
        ]
    );
}

#[test]
fn listpack_damage_is_an_error_not_a_panic() {
    assert_invalid(decode_listpack(&[0u8; 6]), "too short");
    let cases: &[(&[u8], &str)] = &[
        // An entry and its back-length, then no end marker.
        (&[5, 1], "unexpected end"),
        (&[0x85, b'a'], "string overflows"),
        (&[0xC0], "truncated 13-bit int"),
        (&[0xE0], "truncated 12-bit len"),
        (&[0xE0, 10, b'a'], "string overflows"),
        (&[0xF0, 1, 0], "truncated 32-bit len"),
        (&[0xF0, 9, 0, 0, 0, b'a'], "string overflows"),
        (&[0xF1, 1], "truncated i16"),
        (&[0xF2, 1], "truncated i24"),
        (&[0xF3, 1], "truncated i32"),
        (&[0xF4, 1], "truncated i64"),
        (&[0xF5, 1, 0xFF], "unknown encoding 0xF5"),
        // The entry is whole but its back-length is missing.
        (&[5], "truncated back-length"),
    ];
    for (rest, needle) in cases {
        assert_invalid(decode_listpack(&lp_raw(rest)), needle);
    }
    // A 128-byte entry needs a two-byte back-length; only one is there.
    let mut rest = lp_long_str(&[b'a'; 126]);
    rest.push(0x01);
    assert_invalid(decode_listpack(&lp_raw(&rest)), "truncated back-length");
}

#[test]
fn listpack_multi_byte_back_lengths_are_skipped_whole() {
    // Entry sizes (encoding + data) on each side of Redis' back-length
    // bounds: 1 byte up to 127, 2 below 16383, 3 below 2097151, then 4.
    // Each long entry is followed by a short one, which is only read right
    // if the long entry's back-length was skipped in full.
    let mut entries = Vec::new();
    let mut want = Vec::new();
    for (i, size) in [127usize, 128, 202, 16382, 16383, 2_097_150, 2_097_151]
        .into_iter()
        .enumerate()
    {
        let header = match size {
            0..=64 => 1,
            65..=4097 => 2,
            _ => 5,
        };
        let s = vec![b'a' + i as u8; size - header];
        let e = lp_long_str(&s);
        assert_eq!(e.len(), size);
        entries.push(e);
        want.push(String::from_utf8(s).unwrap());
        entries.push(lp_str(b"after"));
        want.push("after".to_string());
        entries.push(lp_int(i as i64 + 1000));
        want.push((i + 1000).to_string());
    }
    let lp = listpack(&entries);
    // A genuine Redis 2-byte back-length for the 128-byte entry: 0x01 0x80.
    assert_eq!(lp_backlen(128), [0x01, 0x80]);
    // Redis' bound is `< 16383`: 16383 itself takes three bytes.
    assert_eq!(lp_backlen(16382), [0x7F, 0xFE]);
    assert_eq!(lp_backlen(16383), [0x00, 0xFF, 0xFF]);
    assert_eq!(strs(decode_listpack(&lp).unwrap()), want);
}

#[test]
fn hash_listpack_with_a_long_value_imports_and_what_follows_still_loads() {
    let long = vec![b'v'; 300];
    let lp = listpack(&[
        lp_str(b"big"),
        lp_long_str(&long),
        lp_str(b"small"),
        lp_int(1),
    ]);
    let mut b = Vec::new();
    key(&mut b, 16, b"h", &str_bytes(&lp));
    key(&mut b, 0, b"after", &str_bytes(b"ok"));
    let (keys, stats) = import(&rdb_file("0011", &b)).unwrap();
    assert_eq!(stats.keys_imported, 2);
    assert_eq!(
        as_hash(&keys[&b"h".to_vec()].1.value),
        vec![
            ("big".to_string(), String::from_utf8(long).unwrap()),
            ("small".to_string(), "1".to_string()),
        ]
    );
}

// ---------------------------------------------------------------------------
// Intset decoder
// ---------------------------------------------------------------------------

#[test]
fn intset_damage_is_an_error_not_a_panic() {
    assert_invalid(decode_intset(&[2, 0, 0, 0]), "too short");
    let mut bad_enc = 3u32.to_le_bytes().to_vec();
    bad_enc.extend_from_slice(&1u32.to_le_bytes());
    bad_enc.extend_from_slice(&[0, 0, 0]);
    assert_invalid(decode_intset(&bad_enc), "invalid encoding 3");
    // Five i16 announced, two present.
    let mut short = 2u32.to_le_bytes().to_vec();
    short.extend_from_slice(&5u32.to_le_bytes());
    short.extend_from_slice(&[1, 0, 2, 0]);
    assert_invalid(decode_intset(&short), "expected 18 bytes, got 12");
}

// ---------------------------------------------------------------------------
// RdbReader primitives
// ---------------------------------------------------------------------------

fn reader(bytes: &[u8]) -> RdbReader<Cursor<Vec<u8>>> {
    RdbReader::new(Cursor::new(bytes.to_vec()))
}

#[test]
fn header_with_a_garbled_version_is_refused() {
    assert_invalid(
        reader(b"REDIS\xff\xfe\x00\x01").read_header(),
        "invalid RDB version encoding",
    );
    assert_invalid(
        reader(b"REDIS00x9").read_header(),
        "invalid RDB version number: '00x9'",
    );
    assert_eq!(reader(b"REDIS0012").read_header().unwrap(), 12);
}

#[test]
fn length_encodings_including_64_bit_and_bad_markers() {
    let mut r = reader(&len_bytes(1 << 40));
    assert_eq!(r.read_length().unwrap(), 1 << 40);
    assert_eq!(r.position(), 9);

    assert_invalid(
        reader(&[0x82, 0, 0, 0, 0]).read_length(),
        "unknown length encoding discriminator: 2",
    );
    assert_invalid(reader(&[0xC4]).read_length(), "unknown special encoding: 4");
    // A special (integer) encoding where a plain length is required.
    assert_invalid(reader(&[0xC0, 1]).read_length(), "expected plain length");
    assert!(matches!(
        reader(&[0xC3]).read_length_encoding().unwrap(),
        LengthResult::Lzf
    ));
}

#[test]
fn raw_strings_decode_integer_encodings_as_decimal() {
    let mut data = vec![0xC0, 0x85]; // INT8 -123
    data.push(0xC1);
    data.extend_from_slice(&(-31_000i16).to_le_bytes());
    data.push(0xC2);
    data.extend_from_slice(&2_000_000_000i32.to_le_bytes());
    put_str(&mut data, b"plain");
    let mut r = reader(&data);
    assert_eq!(r.read_string_raw().unwrap(), b"-123");
    assert_eq!(r.read_string_raw().unwrap(), b"-31000");
    assert_eq!(r.read_string_raw().unwrap(), b"2000000000");
    assert_eq!(r.read_string_raw().unwrap(), b"plain");
    assert_eq!(r.position(), data.len() as u64);
    assert!(r.read_u8().is_err());
}

fn lzf_string(plain: &[u8]) -> Vec<u8> {
    let packed = lzf::compress(plain).unwrap();
    assert!(packed.len() < plain.len());
    let mut v = vec![0xC3];
    put_len(&mut v, packed.len() as u64);
    put_len(&mut v, plain.len() as u64);
    v.extend_from_slice(&packed);
    v
}

#[test]
fn lzf_strings_decompress_and_damage_is_refused() {
    let plain = b"abcabcabcabcabcabcabcabcabcabcabcabcabcabcabcabc".repeat(4);
    let enc = lzf_string(&plain);
    assert_eq!(
        reader(&enc).read_string().unwrap(),
        Bytes::from(plain.clone())
    );
    assert_eq!(reader(&enc).read_string_raw().unwrap(), plain);

    // Claiming fewer uncompressed bytes than the stream produces.
    let packed = lzf::compress(&plain).unwrap();
    let mut short = vec![0xC3];
    put_len(&mut short, packed.len() as u64);
    put_len(&mut short, 10);
    short.extend_from_slice(&packed);
    assert_invalid(reader(&short).read_string(), "LZF decompression failed");
    assert_invalid(
        solikv_persist::redis_rdb::lzf::decompress(&packed, 10),
        "LZF decompression failed",
    );
    assert_eq!(
        solikv_persist::redis_rdb::lzf::decompress(&packed, plain.len()).unwrap(),
        plain
    );
}

#[test]
fn zset_v1_scores_must_be_ascii_numbers() {
    assert_invalid(
        reader(&[2, 0xFF, 0xFE]).read_string_f64(),
        "invalid score string encoding",
    );
    assert_invalid(
        reader(b"\x031x5").read_string_f64(),
        "invalid score value: '1x5'",
    );
    let mut r = reader(b"\x02-4");
    assert_eq!(r.read_string_f64().unwrap(), -4.0);
}

#[test]
fn skip_consumes_exactly_and_fails_past_the_end() {
    let data: Vec<u8> = (0..10_000u32).map(|i| i as u8).collect();
    let mut r = reader(&data);
    r.skip(9_000).unwrap();
    assert_eq!(r.read_u8().unwrap(), (9_000u32 & 0xFF) as u8);
    assert!(r.skip(5_000).is_err());
}

// ---------------------------------------------------------------------------
// Value types, through RESTORE
// ---------------------------------------------------------------------------

#[test]
fn zset_with_ascii_scores_type_3() {
    let mut b = len_bytes(3);
    put_str(&mut b, b"a");
    b.extend_from_slice(b"\x031.5");
    put_str(&mut b, b"b");
    b.push(254); // +inf
    put_str(&mut b, b"c");
    b.push(255); // -inf
    let v = restored(3, &b).unwrap();
    assert_eq!(zlen(&v), 3);
    assert_eq!(zscore(&v, "a"), Some(1.5));
    assert_eq!(zscore(&v, "b"), Some(f64::INFINITY));
    assert_eq!(zscore(&v, "c"), Some(f64::NEG_INFINITY));

    let mut bad = len_bytes(1);
    put_str(&mut bad, b"a");
    bad.extend_from_slice(b"\x02zz");
    assert_eq!(restored(3, &bad).unwrap_err(), RestoreError::BadData);
}

#[test]
fn list_ziplist_type_10() {
    let zl = ziplist(&[zl_str(b"one"), zl_imm(2), zl_i16(-3)]);
    let v = restored(10, &str_bytes(&zl)).unwrap();
    assert_eq!(as_list(&v), ["one", "2", "-3"]);
}

#[test]
fn list_ziplist_compressed_with_lzf() {
    // Redis compresses any string of 20 bytes or more, ziplists included.
    let items: Vec<Vec<u8>> = (0..20).map(|_| zl_str(b"repeated-item")).collect();
    let zl = ziplist(&items);
    let v = restored(10, &lzf_string(&zl)).unwrap();
    assert_eq!(as_list(&v), vec!["repeated-item"; 20]);
}

#[test]
fn set_intset_type_11() {
    let v = restored(11, &str_bytes(&intset16(&[-3, 7, 300]))).unwrap();
    assert_eq!(as_set(&v), ["-3", "300", "7"]);
    // A damaged intset fails the value.
    let mut bad = intset16(&[1, 2]);
    bad.truncate(10);
    assert_eq!(
        restored(11, &str_bytes(&bad)).unwrap_err(),
        RestoreError::BadData
    );
}

#[test]
fn zset_ziplist_type_12() {
    let zl = ziplist(&[
        zl_str(b"m1"),
        zl_str(b"2.5"),
        zl_str(b"m2"),
        zl_imm(3),
        zl_str(b"m3"),
        zl_i16(-1000),
    ]);
    let v = restored(12, &str_bytes(&zl)).unwrap();
    assert_eq!(zlen(&v), 3);
    assert_eq!(zscore(&v, "m1"), Some(2.5));
    assert_eq!(zscore(&v, "m2"), Some(3.0));
    assert_eq!(zscore(&v, "m3"), Some(-1000.0));

    for zl in [
        ziplist(&[zl_str(b"m1"), zl_str(b"1"), zl_str(b"orphan")]),
        ziplist(&[zl_str(b"m1"), zl_str(b"nope")]),
        ziplist(&[zl_str(b"m1"), zl_str(&[0xFF, 0xFE])]),
    ] {
        assert_eq!(
            restored(12, &str_bytes(&zl)).unwrap_err(),
            RestoreError::BadData
        );
    }
}

#[test]
fn hash_ziplist_type_13() {
    let zl = ziplist(&[zl_str(b"f1"), zl_str(b"v1"), zl_str(b"f2"), zl_i16(1000)]);
    let v = restored(13, &str_bytes(&zl)).unwrap();
    assert_eq!(as_hash(&v), pairs(&[("f1", "v1"), ("f2", "1000")]));
    let odd = ziplist(&[zl_str(b"f1"), zl_str(b"v1"), zl_str(b"f2")]);
    assert_eq!(
        restored(13, &str_bytes(&odd)).unwrap_err(),
        RestoreError::BadData
    );
}

#[test]
fn list_quicklist_of_ziplists_type_14() {
    let mut b = len_bytes(2);
    put_str(&mut b, &ziplist(&[zl_str(b"a"), zl_str(b"b")]));
    put_str(&mut b, &ziplist(&[zl_imm(5)]));
    let v = restored(14, &b).unwrap();
    assert_eq!(as_list(&v), ["a", "b", "5"]);
}

#[test]
fn hash_listpack_type_16() {
    let lp = listpack(&[lp_str(b"f"), lp_str(b"v"), lp_str(b"n"), lp_int(42)]);
    let v = restored(16, &str_bytes(&lp)).unwrap();
    assert_eq!(as_hash(&v), pairs(&[("f", "v"), ("n", "42")]));
    let odd = listpack(&[lp_str(b"f")]);
    assert_eq!(
        restored(16, &str_bytes(&odd)).unwrap_err(),
        RestoreError::BadData
    );
}

#[test]
fn zset_listpack_type_17() {
    let lp = listpack(&[lp_str(b"x"), lp_str(b"1.25"), lp_str(b"y"), lp_int(-2)]);
    let v = restored(17, &str_bytes(&lp)).unwrap();
    assert_eq!(zlen(&v), 2);
    assert_eq!(zscore(&v, "x"), Some(1.25));
    assert_eq!(zscore(&v, "y"), Some(-2.0));
    for lp in [
        listpack(&[lp_str(b"x"), lp_str(b"1"), lp_str(b"y")]),
        listpack(&[lp_str(b"x"), lp_str(b"one")]),
    ] {
        assert_eq!(
            restored(17, &str_bytes(&lp)).unwrap_err(),
            RestoreError::BadData
        );
    }
}

#[test]
fn list_quicklist_2_plain_and_packed_nodes_type_18() {
    let mut b = len_bytes(2);
    put_len(&mut b, 1); // PLAIN
    put_str(&mut b, b"plain-element");
    put_len(&mut b, 2); // PACKED
    put_str(&mut b, &listpack(&[lp_str(b"p1"), lp_int(9)]));
    let v = restored(18, &b).unwrap();
    assert_eq!(as_list(&v), ["plain-element", "p1", "9"]);

    let mut bad = len_bytes(1);
    put_len(&mut bad, 3);
    put_str(&mut bad, b"?");
    assert_eq!(restored(18, &bad).unwrap_err(), RestoreError::BadData);
}

#[test]
fn set_listpack_type_20() {
    let lp = listpack(&[lp_str(b"s1"), lp_int(100), lp_str(b"s1")]);
    let v = restored(20, &str_bytes(&lp)).unwrap();
    assert_eq!(as_set(&v), ["100", "s1"]);
}

#[test]
fn hash_metadata_pre_ga_type_22_has_absolute_deadlines() {
    let far = now_ms() + 3_600_000;
    let mut b = len_bytes(3);
    for (ttl, f, v) in [(0u64, "a", "1"), (far, "b", "2"), (1, "c", "3")] {
        put_len(&mut b, ttl);
        put_str(&mut b, f.as_bytes());
        put_str(&mut b, v.as_bytes());
    }
    let v = restored(22, &b).unwrap();
    // `c` was due long ago: dropped on load, as Redis does.
    assert_eq!(as_hash(&v), pairs(&[("a", "1"), ("b", "2")]));
    match &v {
        RedisValue::Hash(h) => {
            assert_eq!(h.field_ttl(b"a"), None);
            assert_eq!(h.field_ttl(b"b"), Some(far));
        }
        _ => unreachable!(),
    }
}

#[test]
fn hash_metadata_type_24_deadline_overflow_is_refused() {
    let mut b = (i64::MAX).to_le_bytes().to_vec(); // minimum deadline
    put_len(&mut b, 1);
    put_len(&mut b, u64::MAX);
    put_str(&mut b, b"f");
    put_str(&mut b, b"v");
    assert_eq!(restored(24, &b).unwrap_err(), RestoreError::BadData);
}

#[test]
fn hash_listpack_ex_pre_ga_type_23() {
    let far = now_ms() + 3_600_000;
    let lp = listpack(&[
        lp_str(b"f"),
        lp_str(b"v"),
        lp_int(0),
        lp_str(b"g"),
        lp_str(b"w"),
        lp_int(far as i64),
    ]);
    let v = restored(23, &str_bytes(&lp)).unwrap();
    assert_eq!(as_hash(&v), pairs(&[("f", "v"), ("g", "w")]));
    match &v {
        RedisValue::Hash(h) => {
            assert_eq!(h.field_ttl(b"f"), None);
            assert_eq!(h.field_ttl(b"g"), Some(far));
        }
        _ => unreachable!(),
    }

    for lp in [
        listpack(&[lp_str(b"f"), lp_str(b"v")]),
        listpack(&[lp_str(b"f"), lp_str(b"v"), lp_str(b"soon")]),
    ] {
        assert_eq!(
            restored(23, &str_bytes(&lp)).unwrap_err(),
            RestoreError::BadData
        );
    }
}

#[test]
fn unsupported_and_unknown_types_do_not_restore() {
    // A zipmap is skipped by the importer: nothing to restore.
    assert_eq!(
        restored(9, &str_bytes(b"zipmap-bytes")).unwrap_err(),
        RestoreError::BadData
    );
    assert_eq!(
        restored(8, &str_bytes(b"x")).unwrap_err(),
        RestoreError::BadData
    );
}

#[test]
fn restore_refuses_short_payloads_and_newer_versions() {
    assert_eq!(
        restore(&[0u8; 10]).unwrap_err(),
        RestoreError::VersionOrChecksum
    );
    let mut p = vec![0u8];
    put_str(&mut p, b"v");
    p.extend_from_slice(&13u16.to_le_bytes());
    let crc = crc64(0, &p);
    p.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(restore(&p).unwrap_err(), RestoreError::VersionOrChecksum);

    // A zero checksum is not checked (Redis with checksums off).
    let mut p = vec![0u8];
    put_str(&mut p, b"v");
    p.extend_from_slice(&9u16.to_le_bytes());
    p.extend_from_slice(&[0u8; 8]);
    assert!(matches!(restore(&p), Ok(RedisValue::String(s)) if &s[..] == b"v"));
}

// ---------------------------------------------------------------------------
// Whole files
// ---------------------------------------------------------------------------

#[test]
fn every_opcode_of_the_file_loop() {
    let far_secs = (now_ms() / 1000 + 3600) as u32;
    let mut b = Vec::new();
    b.push(OP_AUX);
    put_str(&mut b, b"redis-ver");
    put_str(&mut b, b"7.2.4");
    b.push(OP_AUX);
    put_str(&mut b, b"redis-bits");
    b.extend_from_slice(&[0xC0, 64]); // INT8
    b.push(OP_SELECTDB);
    put_len(&mut b, 2);
    b.push(OP_RESIZEDB);
    put_len(&mut b, 3);
    put_len(&mut b, 1);
    b.push(OP_IDLE);
    put_len(&mut b, 120);
    key(&mut b, 0, b"k1", &str_bytes(b"v1"));
    b.push(OP_FREQ);
    b.push(5);
    b.push(OP_EXPIRETIME);
    b.extend_from_slice(&far_secs.to_le_bytes());
    key(&mut b, 0, b"k2", &str_bytes(b"v2"));
    b.push(OP_EXPIRETIME);
    b.extend_from_slice(&1u32.to_le_bytes());
    key(&mut b, 0, b"gone", &str_bytes(b"x"));
    b.push(OP_SELECTDB);
    put_len(&mut b, 0);
    key(&mut b, 0, b"k3", &[0xC1, 0x39, 0x30]); // INT16 12345

    let (keys, stats) = import(&rdb_file("0011", &b)).unwrap();
    assert_eq!(stats.rdb_version, 11);
    assert_eq!(stats.keys_imported, 3);
    assert_eq!(stats.keys_expired, 1);
    assert_eq!(stats.keys_skipped, 0);
    assert_eq!(stats.databases_seen, 2);
    assert_eq!(
        stats.to_string(),
        "RDB v11: 3 keys imported, 0 skipped (unsupported type), 1 expired, 2 database(s)"
    );

    let (db, e) = &keys[&b"k1".to_vec()];
    assert_eq!(*db, 2);
    assert!(matches!(&e.value, RedisValue::String(s) if &s[..] == b"v1"));
    assert_eq!(e.expires_at, None);
    let (db, e) = &keys[&b"k2".to_vec()];
    assert_eq!(*db, 2);
    assert_eq!(e.expires_at, Some(far_secs as u64 * 1000));
    let (db, e) = &keys[&b"k3".to_vec()];
    assert_eq!(*db, 0);
    assert!(matches!(&e.value, RedisValue::String(s) if &s[..] == b"12345"));
    assert!(!keys.contains_key(b"gone".as_slice()));
}

#[test]
fn old_versions_end_without_a_checksum() {
    let mut f = b"REDIS0004".to_vec();
    key(&mut f, 0, b"k", &str_bytes(b"v"));
    f.push(OP_EOF);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.rdb");
    std::fs::write(&path, &f).unwrap();
    let (shards, stats) = import_redis_rdb(&path, 2).unwrap();
    assert_eq!(stats.rdb_version, 4);
    assert_eq!(stats.keys_imported, 1);
    let all: Vec<_> = shards.into_iter().flatten().collect();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].0, Bytes::from("k"));
}

#[test]
fn a_file_without_the_redis_magic_or_eof_fails() {
    assert!(import(b"NOTREDIS0009").is_err());
    // Ends after a key, with no EOF opcode.
    let mut f = b"REDIS0009".to_vec();
    key(&mut f, 0, b"k", &str_bytes(b"v"));
    let e = import(&f).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
}

/// A stream as `rdbSaveObject` writes one, for the importer to skip: one
/// listpack node, one consumer group with one pending entry, one consumer.
fn stream_body(ty: u8) -> Vec<u8> {
    let mut b = Vec::new();
    put_len(&mut b, 1);
    put_str(&mut b, &[0u8; 16]); // master ID
    put_str(&mut b, &listpack(&[lp_int(1), lp_str(b"field")]));
    put_len(&mut b, 1); // items
    put_len(&mut b, 1_700_000_000_000); // last ID ms
    put_len(&mut b, 0); // last ID seq
    if ty >= 19 {
        put_len(&mut b, 1_700_000_000_000); // first ID
        put_len(&mut b, 0);
        put_len(&mut b, 0); // max deleted ID
        put_len(&mut b, 0);
        put_len(&mut b, 1); // entries added
    }
    put_len(&mut b, 1); // groups
    put_str(&mut b, b"grp");
    put_len(&mut b, 1_700_000_000_000);
    put_len(&mut b, 0);
    if ty >= 19 {
        put_len(&mut b, 1); // entries read
    }
    put_len(&mut b, 1); // group PEL
    b.extend_from_slice(&[7u8; 16]);
    b.extend_from_slice(&1_700_000_000_000u64.to_le_bytes());
    put_len(&mut b, 2); // delivery count
    put_len(&mut b, 1); // consumers
    put_str(&mut b, b"alice");
    b.extend_from_slice(&1_700_000_000_000u64.to_le_bytes()); // seen time
    if ty >= 21 {
        b.extend_from_slice(&1_700_000_000_000u64.to_le_bytes()); // active time
    }
    put_len(&mut b, 1); // consumer PEL
    b.extend_from_slice(&[7u8; 16]);
    b
}

/// A MODULE_2 value: module ID, then typed opcodes up to EOF (0).
fn module2_body() -> Vec<u8> {
    let mut b = len_bytes(0x1234_5678_9abc);
    put_len(&mut b, 1); // signed int
    put_len(&mut b, 42);
    put_len(&mut b, 2); // unsigned int
    put_len(&mut b, 1 << 33);
    put_len(&mut b, 4); // double
    b.extend_from_slice(&2.5f64.to_le_bytes());
    put_len(&mut b, 5); // string
    put_str(&mut b, b"module-data");
    put_len(&mut b, 0); // EOF
    b
}

#[test]
fn unsupported_types_are_skipped_and_what_follows_still_loads() {
    let mut b = Vec::new();
    key(&mut b, 7, b"module", &module2_body());
    key(&mut b, 9, b"zipmap", &str_bytes(b"\x02\x01a\x01\x00b\xff"));
    for ty in [15u8, 19, 21, 26] {
        key(
            &mut b,
            ty,
            format!("stream{ty}").as_bytes(),
            &stream_body(ty),
        );
    }
    key(&mut b, 0, b"after", &str_bytes(b"still here"));

    let (keys, stats) = import(&rdb_file("0011", &b)).unwrap();
    assert_eq!(stats.keys_skipped, 6);
    assert_eq!(stats.keys_imported, 1);
    assert_eq!(keys.len(), 1);
    let (_, e) = &keys[&b"after".to_vec()];
    assert!(matches!(&e.value, RedisValue::String(s) if &s[..] == b"still here"));
}

#[test]
fn expired_keys_of_every_type_are_skipped_byte_exactly() {
    let zl = ziplist(&[zl_str(b"a"), zl_str(b"1")]);
    let lp = listpack(&[lp_str(b"a"), lp_int(1)]);
    let mut bodies: Vec<(u8, Vec<u8>)> = vec![
        (0, str_bytes(b"plain")),
        (0, vec![0xC0, 1]),
        (0, vec![0xC1, 1, 2]),
        (0, vec![0xC2, 1, 2, 3, 4]),
        (
            0,
            lzf_string(&b"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz".repeat(3)),
        ),
    ];
    let mut list = len_bytes(2);
    put_str(&mut list, b"x");
    put_str(&mut list, b"y");
    bodies.push((1, list.clone()));
    bodies.push((2, list));
    let mut zset1 = len_bytes(2);
    put_str(&mut zset1, b"m");
    zset1.extend_from_slice(b"\x011");
    put_str(&mut zset1, b"n");
    zset1.push(254);
    bodies.push((3, zset1));
    let mut hash = len_bytes(1);
    put_str(&mut hash, b"f");
    put_str(&mut hash, b"v");
    bodies.push((4, hash));
    let mut zset2 = len_bytes(1);
    put_str(&mut zset2, b"m");
    zset2.extend_from_slice(&1.5f64.to_le_bytes());
    bodies.push((5, zset2));
    bodies.push((7, module2_body()));
    for ty in [9u8, 10, 12, 13] {
        bodies.push((ty, str_bytes(&zl)));
    }
    bodies.push((11, str_bytes(&intset16(&[1, 2]))));
    let mut ql = len_bytes(2);
    put_str(&mut ql, &zl);
    put_str(&mut ql, &zl);
    bodies.push((14, ql));
    for ty in [16u8, 17, 20] {
        bodies.push((ty, str_bytes(&lp)));
    }
    let mut ql2 = len_bytes(2);
    put_len(&mut ql2, 1);
    put_str(&mut ql2, b"plain");
    put_len(&mut ql2, 2);
    put_str(&mut ql2, &lp);
    bodies.push((18, ql2));
    for ty in [15u8, 19, 21, 26] {
        bodies.push((ty, stream_body(ty)));
    }

    let mut b = Vec::new();
    for (i, (ty, body)) in bodies.iter().enumerate() {
        expired_key(&mut b, *ty, format!("dead{i}").as_bytes(), body);
    }
    key(&mut b, 0, b"survivor", &str_bytes(b"ok"));

    let (keys, stats) = import(&rdb_file("0011", &b)).unwrap();
    assert_eq!(stats.keys_expired, bodies.len());
    assert_eq!(stats.keys_imported, 1);
    assert_eq!(stats.keys_skipped, 0);
    assert_eq!(keys.len(), 1);
    let (_, e) = &keys[&b"survivor".to_vec()];
    assert!(matches!(&e.value, RedisValue::String(s) if &s[..] == b"ok"));
}

#[test]
fn expired_hashes_with_field_ttls_types_22_to_25_are_skipped() {
    let far = now_ms() + 3_600_000;
    let mut bodies: Vec<(u8, Vec<u8>)> = Vec::new();
    // 22 (METADATA_PRE_GA): len, then (ttl, field, value) with absolute ttls.
    let mut b22 = len_bytes(2);
    for (ttl, f, v) in [(0u64, "a", "1"), (far, "b", "2")] {
        put_len(&mut b22, ttl);
        put_str(&mut b22, f.as_bytes());
        put_str(&mut b22, v.as_bytes());
    }
    bodies.push((22, b22));
    // 24 (METADATA): the minimum deadline as an i64 LE first, then ttls
    // relative to it plus one.
    let mut b24 = (far as i64).to_le_bytes().to_vec();
    put_len(&mut b24, 2);
    for (ttl, f, v) in [(0u64, "a", "1"), (1, "b", "2")] {
        put_len(&mut b24, ttl);
        put_str(&mut b24, f.as_bytes());
        put_str(&mut b24, v.as_bytes());
    }
    bodies.push((24, b24));
    let lp = listpack(&[lp_str(b"f"), lp_str(b"v"), lp_int(far as i64)]);
    // 23 (LISTPACK_EX_PRE_GA): the field/value/ttl listpack alone.
    bodies.push((23, str_bytes(&lp)));
    // 25 (LISTPACK_EX): the minimum deadline, then the listpack.
    let mut b25 = (far as i64).to_le_bytes().to_vec();
    put_str(&mut b25, &lp);
    bodies.push((25, b25));

    let mut b = Vec::new();
    for (ty, body) in &bodies {
        expired_key(&mut b, *ty, format!("dead{ty}").as_bytes(), body);
    }
    key(&mut b, 0, b"survivor", &str_bytes(b"ok"));

    let (keys, stats) = import(&rdb_file("0012", &b)).unwrap();
    assert_eq!(stats.keys_expired, 4);
    assert_eq!(stats.keys_imported, 1);
    assert_eq!(keys.len(), 1);
    let (_, e) = &keys[&b"survivor".to_vec()];
    assert!(matches!(&e.value, RedisValue::String(s) if &s[..] == b"ok"));
}

#[test]
fn module_2_float_opcode_is_four_bytes() {
    // `RM_SaveFloat` writes RDB_MODULE_OPCODE_FLOAT (3) and a 4-byte
    // float; only RDB_MODULE_OPCODE_DOUBLE (4) is 8 bytes.
    let mut body = len_bytes(0x1234_5678_9abc);
    put_len(&mut body, 3); // float
    body.extend_from_slice(&1.5f32.to_le_bytes());
    put_len(&mut body, 5); // string
    put_str(&mut body, b"module-data");
    put_len(&mut body, 4); // double
    body.extend_from_slice(&2.5f64.to_le_bytes());
    put_len(&mut body, 0); // EOF

    for expired in [false, true] {
        let mut b = Vec::new();
        if expired {
            expired_key(&mut b, 7, b"m", &body);
        } else {
            key(&mut b, 7, b"m", &body);
        }
        key(&mut b, 0, b"after", &str_bytes(b"ok"));
        let (keys, stats) = import(&rdb_file("0011", &b)).unwrap();
        assert_eq!(stats.keys_imported, 1);
        assert_eq!(stats.keys_skipped, usize::from(!expired));
        assert_eq!(stats.keys_expired, usize::from(expired));
        let (_, e) = &keys[&b"after".to_vec()];
        assert!(matches!(&e.value, RedisValue::String(s) if &s[..] == b"ok"));
    }
}

#[test]
fn module_old_values_cannot_be_skipped() {
    for expired in [false, true] {
        let mut b = Vec::new();
        if expired {
            expired_key(&mut b, 6, b"m", b"opaque");
        } else {
            key(&mut b, 6, b"m", b"opaque");
        }
        let e = import(&rdb_file("0009", &b)).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::Unsupported, "{e}");
        assert!(e.to_string().contains("MODULE_OLD"), "{e}");
    }
}

#[test]
fn module_2_with_an_unknown_opcode_fails() {
    let mut body = len_bytes(1);
    put_len(&mut body, 9);
    let mut b = Vec::new();
    key(&mut b, 7, b"m", &body);
    assert_invalid(import(&rdb_file("0009", &b)), "MODULE_2: unknown opcode 9");
}

#[test]
fn unknown_types_fail_the_import() {
    let mut b = Vec::new();
    key(&mut b, 8, b"k", &str_bytes(b"v"));
    assert_invalid(
        import(&rdb_file("0009", &b)),
        "unknown Redis value type code: 8",
    );

    let mut b = Vec::new();
    expired_key(&mut b, 8, b"k", &str_bytes(b"v"));
    assert_invalid(import(&rdb_file("0009", &b)), "cannot skip unknown type 8");
}

#[test]
fn a_damaged_value_fails_the_import() {
    let mut b = Vec::new();
    key(&mut b, 0, b"ok", &str_bytes(b"v"));
    key(&mut b, 10, b"broken", &str_bytes(&zl_raw(&[0, 10, b'a'])));
    assert_invalid(import(&rdb_file("0009", &b)), "ziplist: string overflows");

    // An odd hash ziplist read from a file.
    let mut b = Vec::new();
    let odd = ziplist(&[zl_str(b"f")]);
    key(&mut b, 13, b"h", &str_bytes(&odd));
    assert_invalid(
        import(&rdb_file("0009", &b)),
        "HASH_ZIPLIST: odd number of entries",
    );
}

#[test]
fn imported_values_of_the_compact_encodings_keep_their_contents() {
    let mut b = Vec::new();
    key(&mut b, 14, b"ql", &{
        let mut q = len_bytes(1);
        put_str(&mut q, &ziplist(&[zl_str(b"x"), zl_i32(-77)]));
        q
    });
    key(&mut b, 11, b"is", &str_bytes(&intset16(&[5, 6])));
    key(
        &mut b,
        16,
        b"hl",
        &str_bytes(&listpack(&[lp_str(b"k"), lp_str(b"v")])),
    );
    let (keys, stats) = import(&rdb_file("0010", &b)).unwrap();
    assert_eq!(stats.keys_imported, 3);
    assert_eq!(as_list(&keys[&b"ql".to_vec()].1.value), ["x", "-77"]);
    assert_eq!(as_set(&keys[&b"is".to_vec()].1.value), ["5", "6"]);
    assert_eq!(
        as_hash(&keys[&b"hl".to_vec()].1.value),
        pairs(&[("k", "v")])
    );
}
