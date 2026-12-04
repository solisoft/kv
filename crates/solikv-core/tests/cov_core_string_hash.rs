//! Edge cases of the string, hash, bloom and HyperLogLog commands of
//! `ShardStore`, through the public API: wrong types, missing keys,
//! out-of-range indexes, overflow, expiry interactions.

use std::collections::VecDeque;

use bytes::Bytes;
use solikv_core::store::ExpireCond;
use solikv_core::string_ops::{BitOverflow, BitType, BitfieldOp, SetOptions};
use solikv_core::{
    now_millis, CommandResponse, FieldExpiry, LoadingGuard, RedisValue, SetExpiry, ShardStore,
};

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn int(r: CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn bulk(r: CommandResponse) -> Bytes {
    match r {
        CommandResponse::BulkString(v) => v,
        other => panic!("expected bulk, got {other:?}"),
    }
}

fn err(r: CommandResponse) -> String {
    match r {
        CommandResponse::Error(e) => e,
        other => panic!("expected error, got {other:?}"),
    }
}

fn arr(r: CommandResponse) -> Vec<CommandResponse> {
    match r {
        CommandResponse::Array(v) => v,
        other => panic!("expected array, got {other:?}"),
    }
}

fn ints(r: CommandResponse) -> Vec<i64> {
    arr(r).into_iter().map(int).collect()
}

fn is_nil(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Nil)
}

fn is_ok(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Ok)
}

fn wrongtype(r: CommandResponse) {
    assert_eq!(err(r), WRONGTYPE);
}

/// A store holding a list at `list` and a string at `str`.
fn store_with_list() -> ShardStore {
    let mut s = ShardStore::new();
    s.set(
        b("list"),
        RedisValue::List(VecDeque::from(vec![b("a")])),
        None,
    );
    s.set(b("str"), RedisValue::String(b("v")), None);
    s
}

fn set_str(s: &mut ShardStore, k: &str, v: &str) {
    s.set(b(k), RedisValue::String(b(v)), None);
}

fn get_str(s: &mut ShardStore, k: &str) -> Bytes {
    bulk(s.string_get(&b(k)))
}

// ---------------------------------------------------------------- strings

#[test]
fn string_reads_on_wrong_type() {
    let mut s = store_with_list();
    let k = b("list");
    wrongtype(s.string_get(&k));
    wrongtype(s.string_getset(k.clone(), b("x")));
    wrongtype(s.string_getdel(&k));
    wrongtype(s.string_getex(&k, None, false));
    wrongtype(s.string_getex_at(&k, None, true));
    wrongtype(s.string_strlen(&k));
    wrongtype(s.string_getrange(&k, 0, -1));
    wrongtype(s.string_getbit(&k, 0));
    wrongtype(s.string_bitcount(&k, None, None));
    wrongtype(s.string_bitcount_mode(&k, Some((0, -1)), true));
    wrongtype(s.string_bitpos(&k, 1, None, None, false));
    wrongtype(s.string_get_raw(&k));
    // The list survives all of them.
    assert_eq!(s.key_type(&k), "list");
}

#[test]
fn string_writes_on_wrong_type() {
    let mut s = store_with_list();
    let k = b("list");
    wrongtype(s.string_set(k.clone(), b("x"), None, false, false, true));
    wrongtype(s.string_set_opts(
        k.clone(),
        b("x"),
        SetOptions {
            get: true,
            ..Default::default()
        },
    ));
    wrongtype(s.string_incr(&k));
    wrongtype(s.string_incrbyfloat_text(&k, 1.0, Some("1")));
    wrongtype(s.string_incrbyfloat(&k, 1.0));
    wrongtype(s.string_append(&k, &b("x")));
    wrongtype(s.string_setrange(&k, 0, &b("x")));
    wrongtype(s.string_setbit(&k, 3, 1));
    let t = BitType {
        signed: false,
        bits: 8,
    };
    wrongtype(s.string_bitfield(&k, &[BitfieldOp::Get(t, 0)]));
    wrongtype(s.string_bitfield(&k, &[BitfieldOp::Set(t, 0, 1, BitOverflow::Wrap)]));
    assert_eq!(s.key_type(&k), "list");
}

#[test]
fn set_with_get_on_missing_and_conditions() {
    let mut s = ShardStore::new();
    // GET on a missing key answers nil and still sets.
    assert!(is_nil(&s.string_set(
        b("k"),
        b("1"),
        None,
        false,
        false,
        true
    )));
    assert_eq!(get_str(&mut s, "k"), b("1"));
    // NX + GET on an existing key: old value, nothing changed.
    assert_eq!(
        bulk(s.string_set(b("k"), b("2"), None, true, false, true)),
        b("1")
    );
    assert_eq!(get_str(&mut s, "k"), b("1"));
    // XX + GET on a missing key: nil, not created.
    assert!(is_nil(&s.string_set(
        b("nope"),
        b("2"),
        None,
        false,
        true,
        true
    )));
    assert!(!s.exists(&b("nope")));
    // XX without GET on an existing key: OK.
    assert!(is_ok(&s.string_set(
        b("k"),
        b("3"),
        None,
        false,
        true,
        false
    )));
    assert_eq!(get_str(&mut s, "k"), b("3"));
}

#[test]
fn set_opts_every_combination() {
    let mut s = ShardStore::new();
    let get = SetOptions {
        get: true,
        ..Default::default()
    };
    // GET on missing: nil, value written.
    assert!(is_nil(&s.string_set_opts(b("k"), b("a"), get)));
    assert_eq!(get_str(&mut s, "k"), b("a"));

    // NX with GET on an existing key: the old value, unchanged.
    let nx_get = SetOptions {
        nx: true,
        get: true,
        ..Default::default()
    };
    assert_eq!(bulk(s.string_set_opts(b("k"), b("b"), nx_get)), b("a"));
    assert_eq!(get_str(&mut s, "k"), b("a"));

    // NX without GET, existing: nil.
    let nx = SetOptions {
        nx: true,
        ..Default::default()
    };
    assert!(is_nil(&s.string_set_opts(b("k"), b("b"), nx)));
    // NX without GET, missing: OK.
    assert!(is_ok(&s.string_set_opts(b("k2"), b("b"), nx)));

    // XX with GET on missing: nil, not created.
    let xx_get = SetOptions {
        xx: true,
        get: true,
        ..Default::default()
    };
    assert!(is_nil(&s.string_set_opts(b("missing"), b("b"), xx_get)));
    assert!(!s.exists(&b("missing")));
    // XX without GET, missing: nil.
    let xx = SetOptions {
        xx: true,
        ..Default::default()
    };
    assert!(is_nil(&s.string_set_opts(b("missing"), b("b"), xx)));
    assert!(!s.exists(&b("missing")));

    // Absolute expiry, then KEEPTTL keeps it.
    let at = now_millis() + 100_000;
    let ex = SetOptions {
        expire_at: Some(at),
        ..Default::default()
    };
    assert!(is_ok(&s.string_set_opts(b("t"), b("1"), ex)));
    let pttl = s.pttl(&b("t"));
    assert!(pttl > 90_000 && pttl <= 100_000, "{pttl}");
    let keep = SetOptions {
        keep_ttl: true,
        ..Default::default()
    };
    assert!(is_ok(&s.string_set_opts(b("t"), b("2"), keep)));
    assert_eq!(get_str(&mut s, "t"), b("2"));
    assert!(s.pttl(&b("t")) > 90_000);
    // A plain set drops it.
    assert!(is_ok(&s.string_set_opts(
        b("t"),
        b("3"),
        SetOptions::default()
    )));
    assert_eq!(s.pttl(&b("t")), -1);
}

#[test]
fn setex_psetex_getset_getdel() {
    let mut s = ShardStore::new();
    assert!(is_ok(&s.string_setex(b("a"), 100, b("x"))));
    assert!(s.ttl(&b("a")) > 90);
    assert!(is_ok(&s.string_psetex(b("p"), 50_000, b("y"))));
    assert!(s.pttl(&b("p")) > 40_000);
    assert!(is_nil(&s.string_getset(b("new"), b("1"))));
    assert_eq!(bulk(s.string_getset(b("new"), b("2"))), b("1"));
    assert_eq!(bulk(s.string_getdel(&b("new"))), b("2"));
    assert!(!s.exists(&b("new")));
    assert!(is_nil(&s.string_getdel(&b("new"))));
    // SETNX
    assert_eq!(int(s.string_setnx(b("a"), b("z"))), 0);
    assert_eq!(int(s.string_setnx(b("nx"), b("z"))), 1);
}

#[test]
fn getex_relative_and_persist() {
    let mut s = ShardStore::new();
    assert!(is_nil(&s.string_getex(&b("k"), Some(1000), false)));
    set_str(&mut s, "k", "v");
    assert_eq!(bulk(s.string_getex(&b("k"), Some(60_000), false)), b("v"));
    let pttl = s.pttl(&b("k"));
    assert!(pttl > 50_000 && pttl <= 60_000, "{pttl}");
    // No option: TTL untouched.
    assert_eq!(bulk(s.string_getex(&b("k"), None, false)), b("v"));
    assert!(s.pttl(&b("k")) > 50_000);
    assert_eq!(bulk(s.string_getex(&b("k"), None, true)), b("v"));
    assert_eq!(s.pttl(&b("k")), -1);
}

#[test]
fn getex_at_absolute_past_and_persist() {
    let mut s = ShardStore::new();
    assert!(is_nil(&s.string_getex_at(&b("k"), Some(1), false)));
    set_str(&mut s, "k", "v");
    let at = now_millis() + 30_000;
    assert_eq!(bulk(s.string_getex_at(&b("k"), Some(at), false)), b("v"));
    assert!(s.pttl(&b("k")) > 20_000);
    assert_eq!(bulk(s.string_getex_at(&b("k"), None, true)), b("v"));
    assert_eq!(s.pttl(&b("k")), -1);
    // No option: a plain read, the TTL stays absent.
    assert_eq!(bulk(s.string_getex_at(&b("k"), None, false)), b("v"));
    assert_eq!(s.pttl(&b("k")), -1);
    // A deadline already past: the value is returned and the key deleted.
    assert_eq!(bulk(s.string_getex_at(&b("k"), Some(1), false)), b("v"));
    assert!(!s.exists(&b("k")));
}

#[test]
fn mset_msetnx_mget() {
    let mut s = store_with_list();
    assert!(is_ok(
        &s.string_mset(vec![(b("a"), b("1")), (b("b"), b("2"))])
    ));
    assert_eq!(
        int(s.string_msetnx(vec![(b("c"), b("3")), (b("a"), b("x"))])),
        0
    );
    assert!(!s.exists(&b("c")));
    assert_eq!(
        int(s.string_msetnx(vec![(b("c"), b("3")), (b("d"), b("4"))])),
        1
    );
    let got = arr(s.string_mget(&[b("a"), b("zz"), b("list"), b("d")]));
    assert_eq!(bulk(got[0].clone()), b("1"));
    assert!(is_nil(&got[1]));
    // Each element is the per-key GET reply, WRONGTYPE included.
    assert!(matches!(got[2], CommandResponse::Error(_)));
    assert_eq!(bulk(got[3].clone()), b("4"));
}

#[test]
fn incr_family_errors_and_overflow() {
    let mut s = ShardStore::new();
    set_str(&mut s, "max", &i64::MAX.to_string());
    assert_eq!(
        err(s.string_incr(&b("max"))),
        "ERR increment or decrement would overflow"
    );
    // Unchanged after the refusal.
    assert_eq!(get_str(&mut s, "max"), Bytes::from(i64::MAX.to_string()));
    set_str(&mut s, "min", &i64::MIN.to_string());
    assert_eq!(
        err(s.string_decr(&b("min"))),
        "ERR increment or decrement would overflow"
    );
    assert_eq!(int(s.string_decrby(&b("fresh"), 5)), -5);
    assert_eq!(get_str(&mut s, "fresh"), b("-5"));
    assert_eq!(int(s.string_incrby(&b("fresh"), 7)), 2);
    set_str(&mut s, "txt", "12a");
    assert_eq!(
        err(s.string_incr(&b("txt"))),
        "ERR value is not an integer or out of range"
    );
    s.set(
        b("bin"),
        RedisValue::String(Bytes::from_static(&[0xff, 0xfe])),
        None,
    );
    assert_eq!(
        err(s.string_incr(&b("bin"))),
        "ERR value is not an integer or out of range"
    );
    // INCR keeps the TTL.
    s.set(b("ttl"), RedisValue::String(b("1")), Some(60_000));
    assert_eq!(int(s.string_incr(&b("ttl"))), 2);
    assert!(s.pttl(&b("ttl")) > 50_000);
}

#[test]
fn incrbyfloat_exact_and_f64_paths() {
    let mut s = ShardStore::new();
    // Missing key, exact path.
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("f"), 0.1, Some("0.1"))),
        b("0.1")
    );
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("f"), 0.2, Some("0.2"))),
        b("0.3")
    );
    // A leading '+' is accepted.
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("f"), 1.0, Some("+1"))),
        b("1.3")
    );
    // Negative result keeps the sign.
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("f"), -3.0, Some("-3"))),
        b("-1.7")
    );
    // More than 17 decimals: rounded half away from zero.
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("r"), 0.0, Some("0.123456789012345678"))),
        b("0.12345678901234568")
    );
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("rn"), 0.0, Some("-0.123456789012345674"))),
        b("-0.12345678901234567")
    );

    // f64 path: missing key, no text.
    assert_eq!(bulk(s.string_incrbyfloat(&b("g"), 1.5)), b("1.5"));
    assert_eq!(bulk(s.string_incrbyfloat(&b("g"), 1.5)), b("3"));

    // Texts the exact path refuses fall back to f64.
    // Huge exponent (scale out of range).
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("e"), 1e3, Some("1e3"))),
        b("1000")
    );
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("h"), 1e50, Some("1e50"))),
        Bytes::from(format!("{}", 1e50))
    );
    // A lone dot and a non-numeric text.
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("d"), 0.5, Some("."))),
        b("0.5")
    );
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("d"), 0.5, Some("abc"))),
        b("1")
    );
    // More than 36 significant digits.
    let long = "1".repeat(40);
    assert_eq!(
        bulk(s.string_incrbyfloat_text(&b("l"), 1.0, Some(&long))),
        b("1")
    );

    // Stored value is not a float.
    set_str(&mut s, "bad", "abc");
    assert_eq!(
        err(s.string_incrbyfloat(&b("bad"), 1.0)),
        "ERR value is not a valid float"
    );
    s.set(
        b("binf"),
        RedisValue::String(Bytes::from_static(&[0xff])),
        None,
    );
    assert_eq!(
        err(s.string_incrbyfloat_text(&b("binf"), 1.0, Some("1"))),
        "ERR value is not a valid float"
    );
    // Overflowing to infinity is refused and leaves the value.
    set_str(&mut s, "big", "1.7e308");
    assert_eq!(
        err(s.string_incrbyfloat(&b("big"), 1.7e308)),
        "ERR increment would produce NaN or Infinity"
    );
    assert_eq!(get_str(&mut s, "big"), b("1.7e308"));
}

#[test]
fn append_strlen_getrange() {
    let mut s = ShardStore::new();
    assert_eq!(int(s.string_strlen(&b("k"))), 0);
    assert_eq!(int(s.string_append(&b("k"), &b("hello"))), 5);
    assert_eq!(int(s.string_append(&b("k"), &b(" world"))), 11);
    assert_eq!(int(s.string_strlen(&b("k"))), 11);
    // Appending to an empty but existing string goes through the buffer.
    set_str(&mut s, "e", "");
    assert_eq!(int(s.string_append(&b("e"), &b("ab"))), 2);
    assert_eq!(get_str(&mut s, "e"), b("ab"));

    assert_eq!(bulk(s.string_getrange(&b("missing"), 0, -1)), b(""));
    set_str(&mut s, "empty", "");
    assert_eq!(bulk(s.string_getrange(&b("empty"), 0, -1)), b(""));
    assert_eq!(bulk(s.string_getrange(&b("k"), 0, 4)), b("hello"));
    assert_eq!(bulk(s.string_getrange(&b("k"), -5, -1)), b("world"));
    assert_eq!(bulk(s.string_getrange(&b("k"), -100, 1)), b("he"));
    assert_eq!(bulk(s.string_getrange(&b("k"), 6, 1000)), b("world"));
    // start after end, and start beyond the string: empty.
    assert_eq!(bulk(s.string_getrange(&b("k"), 5, 2)), b(""));
    assert_eq!(bulk(s.string_getrange(&b("k"), 50, 60)), b(""));
}

#[test]
fn setrange_edges() {
    let mut s = ShardStore::new();
    // Empty value: nothing created, current length returned.
    assert_eq!(int(s.string_setrange(&b("k"), 10, &b(""))), 0);
    assert!(!s.exists(&b("k")));
    set_str(&mut s, "k", "hello");
    assert_eq!(int(s.string_setrange(&b("k"), 3, &b(""))), 5);
    // Zero-padded growth.
    assert_eq!(int(s.string_setrange(&b("k"), 7, &b("xy"))), 9);
    assert_eq!(get_str(&mut s, "k"), Bytes::from_static(b"hello\0\0xy"));
    assert_eq!(int(s.string_setrange(&b("k"), 0, &b("J"))), 9);
    assert_eq!(get_str(&mut s, "k").slice(0..5), b("Jello"));
    // Offsets past the maximum are refused.
    assert_eq!(
        err(s.string_setrange(&b("k"), usize::MAX, &b("x"))),
        "ERR string exceeds maximum allowed size (proto-max-bulk-len)"
    );
    assert_eq!(
        err(s.string_setrange(&b("k"), solikv_core::MAX_STRING_LEN, &b("x"))),
        "ERR string exceeds maximum allowed size (proto-max-bulk-len)"
    );
}

#[test]
fn setbit_getbit_bitcount() {
    let mut s = ShardStore::new();
    assert_eq!(
        err(s.string_setbit(&b("k"), solikv_core::MAX_BIT_OFFSET, 1)),
        "ERR bit offset is not an integer or out of range"
    );
    assert!(!s.exists(&b("k")));
    assert_eq!(int(s.string_setbit(&b("k"), 7, 1)), 0);
    assert_eq!(get_str(&mut s, "k"), Bytes::from_static(&[0x01]));
    assert_eq!(int(s.string_setbit(&b("k"), 7, 1)), 1);
    // Clearing a bit returns its old value.
    assert_eq!(int(s.string_setbit(&b("k"), 7, 0)), 1);
    assert_eq!(get_str(&mut s, "k"), Bytes::from_static(&[0x00]));
    assert_eq!(int(s.string_getbit(&b("k"), 7)), 0);
    assert_eq!(int(s.string_getbit(&b("k"), 1000)), 0);
    assert_eq!(int(s.string_getbit(&b("missing"), 3)), 0);

    assert_eq!(int(s.string_bitcount(&b("missing"), None, None)), 0);
    set_str(&mut s, "e", "");
    assert_eq!(int(s.string_bitcount(&b("e"), None, None)), 0);
    s.set(
        b("bits"),
        RedisValue::String(Bytes::from_static(&[0xff, 0x0f, 0x01])),
        None,
    );
    assert_eq!(int(s.string_bitcount(&b("bits"), None, None)), 13);
    assert_eq!(int(s.string_bitcount(&b("bits"), Some(1), Some(-1))), 5);
    assert_eq!(int(s.string_bitcount(&b("bits"), Some(-100), Some(0))), 8);
    assert_eq!(int(s.string_bitcount(&b("bits"), Some(2), Some(1))), 0);
    assert_eq!(int(s.string_bitcount(&b("bits"), Some(0), Some(100))), 13);
}

#[test]
fn bitcount_bit_mode() {
    let mut s = ShardStore::new();
    assert_eq!(int(s.string_bitcount_mode(&b("missing"), None, true)), 0);
    s.set(
        b("bits"),
        RedisValue::String(Bytes::from_static(&[0b1010_0000, 0xff])),
        None,
    );
    // BYTE mode delegates to the byte ranges.
    assert_eq!(
        int(s.string_bitcount_mode(&b("bits"), Some((1, 1)), false)),
        8
    );
    assert_eq!(int(s.string_bitcount_mode(&b("bits"), None, true)), 10);
    assert_eq!(
        int(s.string_bitcount_mode(&b("bits"), Some((0, 2)), true)),
        2
    );
    assert_eq!(
        int(s.string_bitcount_mode(&b("bits"), Some((-8, -1)), true)),
        8
    );
    // Empty range.
    assert_eq!(
        int(s.string_bitcount_mode(&b("bits"), Some((5, 1)), true)),
        0
    );
    assert_eq!(
        int(s.string_bitcount_mode(&b("bits"), Some((100, 200)), true)),
        0
    );
}

#[test]
fn bitpos_edges() {
    let mut s = ShardStore::new();
    assert_eq!(
        int(s.string_bitpos(&b("missing"), 1, None, None, false)),
        -1
    );
    assert_eq!(int(s.string_bitpos(&b("missing"), 0, None, None, false)), 0);
    s.set(
        b("ones"),
        RedisValue::String(Bytes::from_static(&[0xff, 0xff])),
        None,
    );
    // No clear bit and no end given: the first bit past the string.
    assert_eq!(int(s.string_bitpos(&b("ones"), 0, None, None, false)), 16);
    // With an explicit end: -1.
    assert_eq!(
        int(s.string_bitpos(&b("ones"), 0, Some(0), Some(-1), false)),
        -1
    );
    s.set(
        b("v"),
        RedisValue::String(Bytes::from_static(&[0x00, 0x00, 0x10])),
        None,
    );
    assert_eq!(int(s.string_bitpos(&b("v"), 1, None, None, false)), 19);
    // Negative start counts from the end.
    assert_eq!(int(s.string_bitpos(&b("v"), 1, Some(-1), None, false)), 19);
    // Start after end: -1.
    assert_eq!(
        int(s.string_bitpos(&b("v"), 1, Some(2), Some(1), false)),
        -1
    );
    // BIT mode ranges.
    assert_eq!(
        int(s.string_bitpos(&b("v"), 1, Some(17), Some(23), true)),
        19
    );
    assert_eq!(
        int(s.string_bitpos(&b("v"), 1, Some(20), Some(23), true)),
        -1
    );
    assert_eq!(
        int(s.string_bitpos(&b("v"), 0, Some(19), Some(19), true)),
        -1
    );
}

#[test]
fn bitop_edges() {
    let mut s = ShardStore::new();
    assert_eq!(int(s.string_bitop(b("d"), "AND", &[])), 0);
    assert_eq!(get_str(&mut s, "d"), b(""));
    let srcs = vec![vec![0b1100u8], vec![0b1010u8, 0xff]];
    assert_eq!(int(s.string_bitop(b("and"), "AND", &srcs)), 2);
    assert_eq!(get_str(&mut s, "and"), Bytes::from_static(&[0b1000, 0x00]));
    assert_eq!(int(s.string_bitop(b("or"), "OR", &srcs)), 2);
    assert_eq!(get_str(&mut s, "or"), Bytes::from_static(&[0b1110, 0xff]));
    assert_eq!(int(s.string_bitop(b("xor"), "XOR", &srcs)), 2);
    assert_eq!(get_str(&mut s, "xor"), Bytes::from_static(&[0b0110, 0xff]));
    assert_eq!(int(s.string_bitop(b("not"), "NOT", &srcs[..1])), 1);
    assert_eq!(get_str(&mut s, "not"), Bytes::from_static(&[!0b1100u8]));
    // An unknown operator leaves the first source as is.
    assert_eq!(int(s.string_bitop(b("x"), "NAND", &srcs)), 2);
    assert_eq!(get_str(&mut s, "x"), Bytes::from_static(&[0b1100, 0x00]));
    // GET_RAW
    assert!(is_nil(&s.string_get_raw(&b("nope"))));
    assert_eq!(
        bulk(s.string_get_raw(&b("x"))),
        Bytes::from_static(&[0b1100, 0])
    );
}

#[test]
fn bitfield_overflow_modes() {
    let mut s = ShardStore::new();
    let i8t = BitType {
        signed: true,
        bits: 8,
    };
    let u4 = BitType {
        signed: false,
        bits: 4,
    };
    // Reads on a missing key: zeros, nothing created.
    let r = ints(s.string_bitfield(&b("bf"), &[BitfieldOp::Get(i8t, 0)]));
    assert_eq!(r, vec![0]);
    assert!(!s.exists(&b("bf")));

    // WRAP of a signed value above its max goes negative.
    let r = arr(s.string_bitfield(
        &b("bf"),
        &[
            BitfieldOp::Set(i8t, 0, 200, BitOverflow::Wrap),
            BitfieldOp::Get(i8t, 0),
        ],
    ));
    assert_eq!(int(r[0].clone()), 0);
    assert_eq!(int(r[1].clone()), -56);

    // FAIL on SET: nil and the field untouched.
    let r = arr(s.string_bitfield(
        &b("bf"),
        &[
            BitfieldOp::Set(i8t, 0, 1000, BitOverflow::Fail),
            BitfieldOp::Get(i8t, 0),
        ],
    ));
    assert!(is_nil(&r[0]));
    assert_eq!(int(r[1].clone()), -56);

    // SAT clamps at both ends.
    let r = ints(s.string_bitfield(
        &b("bf"),
        &[
            BitfieldOp::Incr(i8t, 0, -1000, BitOverflow::Sat),
            BitfieldOp::Incr(i8t, 0, 1000, BitOverflow::Sat),
        ],
    ));
    assert_eq!(r, vec![-128, 127]);

    // FAIL on INCRBY: nil.
    let r = arr(s.string_bitfield(&b("bf"), &[BitfieldOp::Incr(u4, 8, 20, BitOverflow::Fail)]));
    assert!(is_nil(&r[0]));
    // WRAP on an unsigned field.
    let r = ints(s.string_bitfield(&b("bf"), &[BitfieldOp::Incr(u4, 8, 20, BitOverflow::Wrap)]));
    assert_eq!(r, vec![4]);
    // Read-only on an existing key.
    let r = ints(s.string_bitfield(&b("bf"), &[BitfieldOp::Get(u4, 8)]));
    assert_eq!(r, vec![4]);
}

// ------------------------------------------------------------------ hashes

fn hset(s: &mut ShardStore, k: &str, pairs: &[(&str, &str)]) -> i64 {
    int(s.hash_hset(&b(k), pairs.iter().map(|(f, v)| (b(f), b(v))).collect()))
}

#[test]
fn hash_commands_on_wrong_type() {
    let mut s = store_with_list();
    let k = b("list");
    let f = [b("f")];
    wrongtype(s.hash_hset(&k, vec![(b("f"), b("v"))]));
    wrongtype(s.hash_hget(&k, &b("f")));
    wrongtype(s.hash_hdel(&k, &f));
    wrongtype(s.hash_hgetall(&k));
    wrongtype(s.hash_hmget(&k, &f));
    wrongtype(s.hash_hincrby(&k, b("f"), 1));
    wrongtype(s.hash_hincrbyfloat(&k, b("f"), 1.0));
    wrongtype(s.hash_hkeys(&k));
    wrongtype(s.hash_hvals(&k));
    wrongtype(s.hash_hlen(&k));
    wrongtype(s.hash_hexists(&k, &b("f")));
    wrongtype(s.hash_hsetnx(&k, b("f"), b("v")));
    wrongtype(s.hash_field_expire(&k, now_millis() + 1000, ExpireCond::default(), &f));
    wrongtype(s.hash_field_ttl(&k, &f, true, false));
    wrongtype(s.hash_field_persist(&k, &f));
    let (r, del) = s.hash_hgetdel(&k, &f);
    wrongtype(r);
    assert!(del.is_empty());
    let (r, ch) = s.hash_hgetex(&k, &f, FieldExpiry::Persist);
    wrongtype(r);
    assert!(ch.persisted.is_empty());
    let (r, ch) = s.hash_hsetex(&k, vec![(b("f"), b("v"))], None, SetExpiry::Discard);
    wrongtype(r);
    assert!(ch.set.is_empty());
    wrongtype(s.hash_hscan(&k, 0, None, 10));
    assert_eq!(s.key_type(&k), "list");
}

#[test]
fn hash_commands_on_missing_key() {
    let mut s = ShardStore::new();
    let k = b("h");
    let f = [b("a"), b("b")];
    assert!(is_nil(&s.hash_hget(&k, &b("a"))));
    assert_eq!(int(s.hash_hdel(&k, &f)), 0);
    assert!(arr(s.hash_hgetall(&k)).is_empty());
    assert!(arr(s.hash_hmget(&k, &f)).iter().all(is_nil));
    assert!(arr(s.hash_hkeys(&k)).is_empty());
    assert!(arr(s.hash_hvals(&k)).is_empty());
    assert_eq!(int(s.hash_hlen(&k)), 0);
    assert_eq!(int(s.hash_hexists(&k, &b("a"))), 0);
    assert_eq!(
        ints(s.hash_field_expire(&k, now_millis() + 1000, ExpireCond::default(), &f)),
        vec![-2, -2]
    );
    assert_eq!(ints(s.hash_field_ttl(&k, &f, false, false)), vec![-2, -2]);
    assert_eq!(ints(s.hash_field_persist(&k, &f)), vec![-2, -2]);
    let (r, del) = s.hash_hgetdel(&k, &f);
    assert!(arr(r).iter().all(is_nil));
    assert!(del.is_empty());
    let (r, _) = s.hash_hgetex(&k, &f, FieldExpiry::At(now_millis() + 1000));
    assert_eq!(arr(r).len(), 2);
    let scan = arr(s.hash_hscan(&k, 0, None, 10));
    assert_eq!(bulk(scan[0].clone()), b("0"));
    assert!(arr(scan[1].clone()).is_empty());
    assert!(!s.exists(&k));
}

#[test]
fn hash_basic_reads_and_hdel_removes_key() {
    let mut s = ShardStore::new();
    assert_eq!(hset(&mut s, "h", &[("a", "1"), ("b", "2")]), 2);
    assert_eq!(hset(&mut s, "h", &[("a", "9"), ("c", "3")]), 1);
    assert_eq!(int(s.hash_hlen(&b("h"))), 3);
    assert_eq!(int(s.hash_hexists(&b("h"), &b("c"))), 1);
    assert_eq!(int(s.hash_hexists(&b("h"), &b("z"))), 0);
    let m = arr(s.hash_hmget(&b("h"), &[b("a"), b("z")]));
    assert_eq!(bulk(m[0].clone()), b("9"));
    assert!(is_nil(&m[1]));
    assert_eq!(arr(s.hash_hkeys(&b("h"))).len(), 3);
    assert_eq!(arr(s.hash_hvals(&b("h"))).len(), 3);
    assert_eq!(arr(s.hash_hgetall(&b("h"))).len(), 6);
    assert_eq!(int(s.hash_hsetnx(&b("h"), b("a"), b("x"))), 0);
    assert_eq!(int(s.hash_hsetnx(&b("h"), b("d"), b("4"))), 1);
    assert_eq!(
        int(s.hash_hdel(&b("h"), &[b("a"), b("b"), b("c"), b("d"), b("z")])),
        4
    );
    assert!(!s.exists(&b("h")));
}

#[test]
fn hincrby_and_hincrbyfloat_errors() {
    let mut s = ShardStore::new();
    hset(
        &mut s,
        "h",
        &[("txt", "abc"), ("max", &i64::MAX.to_string())],
    );
    s.hash_hset(&b("h"), vec![(b("bin"), Bytes::from_static(&[0xff]))]);
    assert_eq!(int(s.hash_hincrby(&b("h"), b("n"), 5)), 5);
    assert_eq!(int(s.hash_hincrby(&b("h"), b("n"), -7)), -2);
    assert_eq!(
        err(s.hash_hincrby(&b("h"), b("txt"), 1)),
        "ERR hash value is not an integer"
    );
    assert_eq!(
        err(s.hash_hincrby(&b("h"), b("bin"), 1)),
        "ERR hash value is not an integer"
    );
    assert_eq!(
        err(s.hash_hincrby(&b("h"), b("max"), 1)),
        "ERR increment or decrement would overflow"
    );
    assert_eq!(
        bulk(s.hash_hget(&b("h"), &b("max"))),
        Bytes::from(i64::MAX.to_string())
    );

    assert_eq!(bulk(s.hash_hincrbyfloat(&b("h"), b("f"), 1.5)), b("1.5"));
    assert_eq!(bulk(s.hash_hincrbyfloat(&b("h"), b("f"), 1.0)), b("2.5"));
    assert_eq!(
        err(s.hash_hincrbyfloat(&b("h"), b("txt"), 1.0)),
        "ERR hash value is not a valid float"
    );
    assert_eq!(
        err(s.hash_hincrbyfloat(&b("h"), b("bin"), 1.0)),
        "ERR hash value is not a valid float"
    );
    hset(&mut s, "h", &[("huge", "1.7e308")]);
    assert_eq!(
        err(s.hash_hincrbyfloat(&b("h"), b("huge"), 1.7e308)),
        "ERR increment would produce NaN or Infinity"
    );
}

#[test]
fn hash_field_expire_conditions_and_past_deadline() {
    let mut s = ShardStore::new();
    hset(&mut s, "h", &[("a", "1"), ("b", "2")]);
    let later = now_millis() + 100_000;
    let nx = ExpireCond {
        nx: true,
        ..Default::default()
    };
    let xx = ExpireCond {
        xx: true,
        ..Default::default()
    };
    let gt = ExpireCond {
        gt: true,
        ..Default::default()
    };
    let lt = ExpireCond {
        lt: true,
        ..Default::default()
    };
    // XX on fields without expiry: refused. GT too (no expiry = infinite).
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), later, xx, &[b("a"), b("zz")])),
        vec![0, -2]
    );
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), later, gt, &[b("a")])),
        vec![0]
    );
    // LT on no expiry: allowed.
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), later, lt, &[b("a")])),
        vec![1]
    );
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), later, nx, &[b("a")])),
        vec![0]
    );
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), later + 1000, gt, &[b("a")])),
        vec![1]
    );
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), later + 5000, lt, &[b("a")])),
        vec![0]
    );

    // TTL reads in all four forms.
    let ttl_ms = ints(s.hash_field_ttl(&b("h"), &[b("a"), b("b"), b("z")], true, false));
    assert!(ttl_ms[0] > 90_000 && ttl_ms[0] <= 101_000, "{ttl_ms:?}");
    assert_eq!(&ttl_ms[1..], &[-1, -2]);
    let ttl_s = ints(s.hash_field_ttl(&b("h"), &[b("a")], false, false));
    assert!(ttl_s[0] > 90 && ttl_s[0] <= 101, "{ttl_s:?}");
    assert_eq!(
        ints(s.hash_field_ttl(&b("h"), &[b("a")], true, true)),
        vec![(later + 1000) as i64]
    );
    assert_eq!(
        ints(s.hash_field_ttl(&b("h"), &[b("a")], false, true)),
        vec![((later + 1000) / 1000) as i64]
    );

    // Persist: 1 for a, -1 for b, -2 for missing.
    assert_eq!(
        ints(s.hash_field_persist(&b("h"), &[b("a"), b("b"), b("z")])),
        vec![1, -1, -2]
    );
    assert_eq!(
        ints(s.hash_field_ttl(&b("h"), &[b("a")], true, false)),
        vec![-1]
    );

    // A deadline already past deletes the fields, then the empty key.
    assert_eq!(
        ints(s.hash_field_expire(&b("h"), 1, ExpireCond::default(), &[b("a"), b("b")])),
        vec![2, 2]
    );
    assert!(!s.exists(&b("h")));
}

#[test]
fn hash_field_expire_while_loading_keeps_past_deadlines() {
    let mut s = ShardStore::new();
    hset(&mut s, "h", &[("a", "1")]);
    {
        let _g = LoadingGuard::new();
        assert_eq!(
            ints(s.hash_field_expire(&b("h"), 1, ExpireCond::default(), &[b("a")])),
            vec![1]
        );
        assert_eq!(bulk(s.hash_hget(&b("h"), &b("a"))), b("1"));
    }
    // Loading over: the overdue field is purged on the next read.
    assert!(is_nil(&s.hash_hget(&b("h"), &b("a"))));
    assert!(!s.exists(&b("h")));
}

#[test]
fn hgetdel_removes_fields_and_key() {
    let mut s = ShardStore::new();
    hset(&mut s, "h", &[("a", "1"), ("b", "2")]);
    let (r, del) = s.hash_hgetdel(&b("h"), &[b("a"), b("z")]);
    let r = arr(r);
    assert_eq!(bulk(r[0].clone()), b("1"));
    assert!(is_nil(&r[1]));
    assert_eq!(del, vec![b("a")]);
    assert!(s.exists(&b("h")));
    let (_, del) = s.hash_hgetdel(&b("h"), &[b("b")]);
    assert_eq!(del, vec![b("b")]);
    assert!(!s.exists(&b("h")));
}

#[test]
fn hgetex_every_option() {
    let mut s = ShardStore::new();
    hset(&mut s, "h", &[("a", "1"), ("b", "2")]);
    // Keep: values only, nothing changed.
    let (r, ch) = s.hash_hgetex(&b("h"), &[b("a"), b("z")], FieldExpiry::Keep);
    let r = arr(r);
    assert_eq!(bulk(r[0].clone()), b("1"));
    assert!(is_nil(&r[1]));
    assert!(ch.expire_at.is_none() && ch.deleted.is_empty());

    // A future deadline on a and a missing field (skipped).
    let at = now_millis() + 50_000;
    let (_, ch) = s.hash_hgetex(&b("h"), &[b("a"), b("z")], FieldExpiry::At(at));
    assert_eq!(ch.expire_at, Some((at, vec![b("a")])));
    assert_eq!(
        ints(s.hash_field_ttl(&b("h"), &[b("a")], true, true)),
        vec![at as i64]
    );

    // Persist: only a had one.
    let (_, ch) = s.hash_hgetex(&b("h"), &[b("a"), b("b")], FieldExpiry::Persist);
    assert_eq!(ch.persisted, vec![b("a")]);

    // A past deadline removes the fields and the emptied key.
    let (r, ch) = s.hash_hgetex(&b("h"), &[b("a"), b("b")], FieldExpiry::At(1));
    let r = arr(r);
    assert_eq!(bulk(r[0].clone()), b("1"));
    assert_eq!(bulk(r[1].clone()), b("2"));
    assert_eq!(ch.deleted, vec![b("a"), b("b")]);
    assert!(!s.exists(&b("h")));
}

#[test]
fn hsetex_conditions_and_expiry() {
    let mut s = ShardStore::new();
    let pairs = |v: &[(&str, &str)]| -> Vec<(Bytes, Bytes)> {
        v.iter().map(|(f, x)| (b(f), b(x))).collect()
    };
    // FXX on a missing key: refused.
    let (r, ch) = s.hash_hsetex(
        &b("h"),
        pairs(&[("a", "1")]),
        Some(false),
        SetExpiry::Discard,
    );
    assert_eq!(int(r), 0);
    assert!(ch.set.is_empty());
    assert!(!s.exists(&b("h")));
    // FNX on a missing key: set.
    let at = now_millis() + 60_000;
    let (r, ch) = s.hash_hsetex(
        &b("h"),
        pairs(&[("a", "1"), ("b", "2")]),
        Some(true),
        SetExpiry::At(at),
    );
    assert_eq!(int(r), 1);
    assert_eq!(ch.expire_at, Some((at, vec![b("a"), b("b")])));
    assert_eq!(ch.set.len(), 2);
    // FNX again: refused, one exists.
    let (r, _) = s.hash_hsetex(
        &b("h"),
        pairs(&[("a", "x"), ("c", "3")]),
        Some(true),
        SetExpiry::Discard,
    );
    assert_eq!(int(r), 0);
    assert_eq!(bulk(s.hash_hget(&b("h"), &b("a"))), b("1"));
    // KEEPTTL keeps a's deadline.
    let (r, ch) = s.hash_hsetex(
        &b("h"),
        pairs(&[("a", "11"), ("c", "3")]),
        None,
        SetExpiry::Keep,
    );
    assert_eq!(int(r), 1);
    assert_eq!(ch.kept, vec![(b("a"), at)]);
    assert_eq!(
        ints(s.hash_field_ttl(&b("h"), &[b("a"), b("c")], true, true)),
        vec![at as i64, -1]
    );
    // Discard drops the expiry, as HSET does.
    let (_, _) = s.hash_hsetex(
        &b("h"),
        pairs(&[("a", "12")]),
        Some(false),
        SetExpiry::Discard,
    );
    assert_eq!(
        ints(s.hash_field_ttl(&b("h"), &[b("a")], true, false)),
        vec![-1]
    );
    // Past deadline: the fields are removed, then the empty key.
    let (r, ch) = s.hash_hsetex(
        &b("h"),
        pairs(&[("a", "1"), ("b", "2"), ("c", "3")]),
        None,
        SetExpiry::At(1),
    );
    assert_eq!(int(r), 1);
    assert_eq!(ch.deleted.len(), 3);
    assert!(!s.exists(&b("h")));
    // Past deadline on a brand new key: created and removed again.
    let (r, _) = s.hash_hsetex(&b("n"), pairs(&[("a", "1")]), None, SetExpiry::At(1));
    assert_eq!(int(r), 1);
    assert!(!s.exists(&b("n")));
}

#[test]
fn hscan_walks_every_field_with_pattern() {
    let mut s = ShardStore::new();
    let pairs: Vec<(Bytes, Bytes)> = (0..25)
        .map(|i| (Bytes::from(format!("f{i}")), Bytes::from(format!("v{i}"))))
        .collect();
    s.hash_hset(&b("h"), pairs);
    // Full walk with COUNT 7.
    let mut cursor = 0usize;
    let mut seen = Vec::new();
    let mut rounds = 0;
    loop {
        let r = arr(s.hash_hscan(&b("h"), cursor, None, 7));
        let next: usize = std::str::from_utf8(&bulk(r[0].clone()))
            .unwrap()
            .parse()
            .unwrap();
        let items = arr(r[1].clone());
        assert_eq!(items.len() % 2, 0);
        for pair in items.chunks(2) {
            let f = bulk(pair[0].clone());
            let v = bulk(pair[1].clone());
            assert_eq!(&f[1..], &v[1..]);
            seen.push(f);
        }
        rounds += 1;
        cursor = next;
        if cursor == 0 {
            break;
        }
        assert!(rounds < 100);
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 25);
    // MATCH f1*: f1, f10..f19.
    let r = arr(s.hash_hscan(&b("h"), 0, Some("f1*"), 100));
    assert_eq!(bulk(r[0].clone()), b("0"));
    assert_eq!(arr(r[1].clone()).len(), 22);
}

// ------------------------------------------------------------------- bloom

#[test]
fn bloom_errors_and_info() {
    let mut s = store_with_list();
    let k = b("list");
    wrongtype(s.bf_add(&k, &b("x")));
    wrongtype(s.bf_madd(&k, &[b("x")]));
    wrongtype(s.bf_exists(&k, &b("x")));
    wrongtype(s.bf_mexists(&k, &[b("x")]));
    wrongtype(s.bf_info(&k));

    assert_eq!(
        err(s.bf_reserve(&b("bf"), 0.01, 0)),
        "ERR (capacity should be larger than 0)"
    );
    assert_eq!(
        err(s.bf_reserve(&b("bf"), 0.0, 10)),
        "ERR (0 < error rate range < 1)"
    );
    assert_eq!(
        err(s.bf_reserve(&b("bf"), 1.0, 10)),
        "ERR (0 < error rate range < 1)"
    );
    assert_eq!(
        err(s.bf_reserve(&b("bf"), f64::NAN, 10)),
        "ERR (0 < error rate range < 1)"
    );
    assert_eq!(
        err(s.bf_reserve(&b("bf"), 0.0001, 1 << 60)),
        "ERR filter would exceed the maximum size (512 MB)"
    );
    assert!(!s.exists(&b("bf")));
    assert_eq!(err(s.bf_info(&b("bf"))), "ERR not found");
    assert_eq!(int(s.bf_exists(&b("bf"), &b("x"))), 0);
    assert_eq!(ints(s.bf_mexists(&b("bf"), &[b("x"), b("y")])), vec![0, 0]);

    assert!(is_ok(&s.bf_reserve(&b("bf"), 0.01, 500)));
    assert_eq!(
        ints(s.bf_madd(&b("bf"), &[b("x"), b("y"), b("x")])),
        vec![1, 1, 0]
    );
    assert_eq!(ints(s.bf_mexists(&b("bf"), &[b("x"), b("y")])), vec![1, 1]);
    let info = arr(s.bf_info(&b("bf")));
    assert_eq!(bulk(info[0].clone()), b("Capacity"));
    assert_eq!(int(info[1].clone()), 500);
    assert_eq!(bulk(info[6].clone()), b("Number of items inserted"));
    assert_eq!(int(info[7].clone()), 2);
}

// --------------------------------------------------------------------- hll

#[test]
fn hll_wrong_type_and_missing() {
    let mut s = store_with_list();
    let l = b("list");
    wrongtype(s.pfadd(&l, &[b("a")]));
    wrongtype(s.pfcount(std::slice::from_ref(&l)));
    wrongtype(s.pfcount(&[b("missing"), l.clone()]));
    wrongtype(s.pfget_registers(&l));
    wrongtype(s.pfmerge(&l, &[b("x")]));
    wrongtype(s.pfmerge(&b("d"), std::slice::from_ref(&l)));
    assert!(!s.exists(&b("d")));

    assert!(is_nil(&s.pfget_registers(&b("missing"))));
    assert_eq!(int(s.pfcount(&[b("missing")])), 0);
    assert_eq!(int(s.pfcount(&[b("missing"), b("missing2")])), 0);
}

#[test]
fn hll_merge_with_existing_destination() {
    let mut s = ShardStore::new();
    assert_eq!(int(s.pfadd(&b("a"), &[b("1"), b("2"), b("3")])), 1);
    assert_eq!(int(s.pfadd(&b("a"), &[b("1")])), 0);
    assert_eq!(int(s.pfadd(&b("b"), &[b("3"), b("4")])), 1);
    assert_eq!(int(s.pfadd(&b("d"), &[b("5")])), 1);
    // Destination counts, a missing source is ignored.
    assert!(is_ok(&s.pfmerge(&b("d"), &[b("a"), b("missing"), b("b")])));
    assert_eq!(int(s.pfcount(&[b("d")])), 5);
    assert_eq!(int(s.pfcount(&[b("a"), b("b"), b("missing")])), 4);

    // Registers round-trip through get/set.
    let regs = bulk(s.pfget_registers(&b("d")));
    assert!(is_ok(&s.pfset_registers(&b("copy"), regs.to_vec())));
    assert_eq!(int(s.pfcount(&[b("copy")])), 5);
}

/// PFCOUNT of huge cardinalities. The classic large-range correction,
/// `-2^32 ln(1 - E/2^32)`, is for 32-bit hashes; these are 64-bit. It
/// inflated counts above ~143M and, past 2^32, took the log of a negative
/// number: NaN, counted as 0. Now the raw estimate stands at every size.
#[test]
fn hll_count_of_huge_cardinalities_is_the_raw_estimate() {
    let raw = |reg: u8| {
        // 2^14 registers, as `HyperLogLogValue::new()` allocates.
        let m = solikv_core::HyperLogLogValue::new().registers.len() as f64;
        0.7213 / (1.0 + 1.079 / m) * m * 2f64.powi(reg as i32)
    };
    for reg in [15u8, 20, 40] {
        let mut h = solikv_core::HyperLogLogValue::new();
        h.registers.iter_mut().for_each(|r| *r = reg);
        let n = h.count() as f64;
        let want = raw(reg);
        assert!((n - want).abs() < 1.0, "registers at {reg}: {n} vs {want}");
    }
    assert!(raw(20) > 4_294_967_296.0);
}
