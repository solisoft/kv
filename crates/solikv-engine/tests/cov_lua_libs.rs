//! The `cjson`, `cmsgpack`, `bit` and `struct` libraries, as scripts see
//! them through `EVAL`. Expected bytes are those of the C modules Redis
//! links (lua-cjson 2.1, lua-cmsgpack 0.4, LuaBitOp, struct).

mod cov_util;

use cov_util::*;
use solikv_engine::CommandEngine;

fn bytes_of(e: &CommandEngine, script: &str) -> Vec<u8> {
    bulk(&eval(e, script, &[]))
}

fn str_of(e: &CommandEngine, script: &str) -> String {
    String::from_utf8(bytes_of(e, script)).unwrap()
}

fn ints(e: &CommandEngine, script: &str) -> Vec<i64> {
    let r = eval(e, script, &[]);
    arr(&r).iter().map(int).collect()
}

#[track_caller]
fn fails(e: &CommandEngine, script: &str, msg: &str) {
    let r = eval(e, script, &[]);
    let m = err(&r);
    assert!(m.contains(msg), "{script}: {m}");
}

fn hex(b: &[u8]) -> String {
    b.iter()
        .map(|x| format!("{x:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

// ---------------------------------------------------------------------------
// cjson
// ---------------------------------------------------------------------------

#[test]
fn cjson_encodes_values() {
    let e = engine();
    assert_eq!(str_of(&e, "return cjson.encode({1,2,3})"), "[1,2,3]");
    assert_eq!(
        str_of(&e, "return cjson.encode({a={1,'x',true,false}})"),
        r#"{"a":[1,"x",true,false]}"#
    );
    assert_eq!(str_of(&e, "return cjson.encode(cjson.null)"), "null");
    assert_eq!(str_of(&e, "return cjson.encode(nil)"), "null");
    assert_eq!(
        str_of(&e, "return cjson.encode({[1]=1,[3]=3})"),
        "[1,null,3]"
    );
    assert_eq!(str_of(&e, "return cjson.encode({})"), "{}");
    assert_eq!(
        str_of(&e, "return cjson.encode({[1.5]='a'})"),
        r#"{"1.5":"a"}"#
    );
    for (expr, out) in [
        ("0.1", "0.1"),
        ("1e300", "1e+300"),
        ("0.00001", "1e-05"),
        ("0.0001", "0.0001"),
        ("-2.5", "-2.5"),
        ("1/3", "0.33333333333333"),
        ("123456.789", "123456.789"),
        ("1e15 + 0.5", "1e+15"),
    ] {
        assert_eq!(
            str_of(&e, &format!("return cjson.encode({expr})")),
            out,
            "{expr}"
        );
    }
    assert_eq!(
        str_of(&e, r#"return cjson.encode("q\"\\/\n\r\t\b\f\1\127é")"#),
        r#""q\"\\\/\n\r\t\b\f\u0001\u007fé""#
    );
    // An integer key makes an object whose key is the number's text.
    let r = eval(
        &e,
        "local t = cjson.decode(cjson.encode({[1]='a', x='b'})) return {t['1'], t.x}",
        &[],
    );
    assert_eq!(strings(&r), ["a", "b"]);
}

#[test]
fn cjson_refuses_what_json_cannot_hold() {
    let e = engine();
    fails(
        &e,
        "return cjson.encode(1/0)",
        "Cannot serialise number: must not be NaN or Inf",
    );
    fails(
        &e,
        "return cjson.encode({[1]=1,[20]=2})",
        "excessively sparse array",
    );
    fails(
        &e,
        "return cjson.encode({[true]=1})",
        "table key must be a number or string",
    );
    fails(
        &e,
        "return cjson.encode(function() end)",
        "Cannot serialise function: type not supported",
    );
}

/// Run `f` on a thread with a large stack: the 1000-level nesting limits
/// recurse that deep, which an unoptimised build's frames do not fit in a
/// test thread's 2 MiB (a release build does).
fn on_big_stack(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn cjson_nesting_limits() {
    on_big_stack(|| {
        let e = engine();
        // At the limit, both ways.
        assert_eq!(
            int(&eval(
                &e,
                "local t = {} local c = t for i=1,999 do c[1] = {} c = c[1] end \
                 local s = cjson.encode(t) local d = cjson.decode(s) return #s",
                &[]
            )),
            2000
        );
        fails(
            &e,
            "local t = {} local c = t for i=1,1001 do c[1] = {} c = c[1] end return cjson.encode(t)",
            "Cannot serialise, excessive nesting (1001)",
        );
        fails(
            &e,
            "return cjson.decode(string.rep('[', 1001))",
            "Found too many nested data structures (1001)",
        );
    });
}

#[test]
fn cjson_decodes_documents() {
    let e = engine();
    let r = eval(
        &e,
        r#"local t = cjson.decode('{"a":[1,2,{"b":null}],"c":"\\u00e9\\ud83d\\ude00","d":true,"e":false,"f":-1.5e2, "g" : [ ] , "h":{}}')
           return {t.a[2], t.a[3].b == cjson.null and 1 or 0, t.c, t.d and 1 or 0,
                   t.e and 1 or 0, t.f, #t.g, next(t.h) == nil and 1 or 0}"#,
        &[],
    );
    let v = arr(&r);
    assert_eq!(int(&v[0]), 2);
    assert_eq!(int(&v[1]), 1);
    assert_eq!(text(&v[2]), "é😀");
    assert_eq!(int(&v[3]), 1);
    assert_eq!(int(&v[4]), 0);
    assert_eq!(int(&v[5]), -150);
    assert_eq!(int(&v[6]), 0);
    assert_eq!(int(&v[7]), 1);
    assert_eq!(
        bytes_of(&e, r#"return cjson.decode('"\\"\\\\\\/\\b\\f\\n\\r\\t"')"#),
        b"\"\\/\x08\x0c\n\r\t"
    );
    assert_eq!(str_of(&e, r#"return cjson.decode(' "x" ')"#), "x");
}

#[test]
fn cjson_decode_errors_name_the_position() {
    let e = engine();
    let cases: &[(&str, &str)] = &[
        (
            "''",
            "Expected value but found invalid token at character 1",
        ),
        (
            "'[1 2]'",
            "Expected comma or array end but found invalid token at character 4",
        ),
        (
            r#"'{"a" 1}'"#,
            "Expected colon but found invalid token at character 6",
        ),
        (
            "'{1:2}'",
            "Expected object key string but found invalid token at character 2",
        ),
        (
            r#"'{"a":1 "b"}'"#,
            "Expected comma or object end but found invalid token at character 8",
        ),
        (r#"'"abc'"#, "Expected string"),
        (r#"'"\\x"'"#, "Expected string"),
        (r#"'"\\u12"'"#, "Expected string"),
        (r#"'"\\uZZZZ"'"#, "Expected string"),
        (r#"'"a\nb"'"#, "Expected string"),
        (r#"'"\\'"#, "Expected string"),
        (
            "'1 2'",
            "Expected the end but found invalid token at character 3",
        ),
        (
            "'-'",
            "Expected value but found invalid token at character 1",
        ),
        ("'nul'", "Expected value"),
    ];
    for (arg, msg) in cases {
        fails(&e, &format!("return cjson.decode({arg})"), msg);
    }
}

#[test]
fn cjson_settings_report_the_defaults() {
    let e = engine();
    assert_eq!(
        ints(
            &e,
            "return {cjson.encode_max_depth(5), cjson.decode_max_depth(), \
             cjson.encode_number_precision(3), cjson.encode_keep_buffer() and 1 or 0, \
             cjson.encode_invalid_numbers(true) and 1 or 0, \
             cjson.decode_invalid_numbers() and 1 or 0}"
        ),
        [1000, 1000, 14, 0, 0, 0]
    );
    assert_eq!(
        ints(
            &e,
            "local a, b, c = cjson.encode_sparse_array(true) return {a and 1 or 0, b, c}"
        ),
        [0, 2, 10]
    );
    let r = eval(&e, "return {cjson._NAME, cjson._VERSION}", &[]);
    assert_eq!(strings(&r), ["cjson", "2.1.0"]);
}

// ---------------------------------------------------------------------------
// cmsgpack
// ---------------------------------------------------------------------------

#[test]
fn cmsgpack_packs_integers_in_the_smallest_form() {
    let e = engine();
    assert_eq!(
        hex(&bytes_of(
            &e,
            "return cmsgpack.pack(0, 127, 128, 255, 256, 65535, 65536, 4294967295, 4294967296)"
        )),
        "00 7f cc 80 cc ff cd 01 00 cd ff ff ce 00 01 00 00 ce ff ff ff ff \
         cf 00 00 00 01 00 00 00 00"
    );
    assert_eq!(
        hex(&bytes_of(
            &e,
            "return cmsgpack.pack(-1, -32, -33, -128, -129, -32768, -32769, -2147483648, -2147483649)"
        )),
        "ff e0 d0 df d0 80 d1 ff 7f d1 80 00 d2 ff ff 7f ff d2 80 00 00 00 \
         d3 ff ff ff ff 7f ff ff ff"
    );
    // Floats: single precision when exact, else double; infinity too.
    assert_eq!(
        hex(&bytes_of(&e, "return cmsgpack.pack(1.5, 0.1, 1/0)")),
        "ca 3f c0 00 00 cb 3f b9 99 99 99 99 99 9a ca 7f 80 00 00"
    );
    assert_eq!(
        hex(&bytes_of(
            &e,
            "return cmsgpack.pack(true, false, nil, function() end)"
        )),
        "c3 c2 c0 c0"
    );
}

#[test]
fn cmsgpack_packs_strings_arrays_and_maps() {
    let e = engine();
    let head = |script: &str, n: usize| hex(&bytes_of(&e, script)[..n]);
    assert_eq!(
        head("return cmsgpack.pack(string.rep('a', 31))", 2),
        "bf 61"
    );
    assert_eq!(
        head("return cmsgpack.pack(string.rep('a', 32))", 3),
        "d9 20 61"
    );
    assert_eq!(
        head("return cmsgpack.pack(string.rep('a', 256))", 4),
        "da 01 00 61"
    );
    assert_eq!(
        head("return cmsgpack.pack(string.rep('a', 65536))", 6),
        "db 00 01 00 00 61"
    );
    assert_eq!(hex(&bytes_of(&e, "return cmsgpack.pack({})")), "90");
    assert_eq!(
        head(
            "local t = {} for i=1,16 do t[i] = i end return cmsgpack.pack(t)",
            4
        ),
        "dc 00 10 01"
    );
    assert_eq!(
        head(
            "local t = {} for i=1,65536 do t[i] = 0 end return cmsgpack.pack(t)",
            6
        ),
        "dd 00 01 00 00 00"
    );
    assert_eq!(
        hex(&bytes_of(&e, "return cmsgpack.pack({a=1})")),
        "81 a1 61 01"
    );
    assert_eq!(
        head(
            "local t = {} for i=1,16 do t['k'..i] = i end return cmsgpack.pack(t)",
            3
        ),
        "de 00 10"
    );
    assert_eq!(
        head(
            // Integer keys from 2 make it a map. String keys are covered by
            // cmsgpack_packs_a_map_past_the_lua_reference_limit.
            "local t = {} for i=2,65537 do t[i] = 1 end return cmsgpack.pack(t)",
            5
        ),
        "df 00 01 00 00"
    );
    // A table with holes is a map.
    assert_eq!(head("return cmsgpack.pack({[1]=1,[3]=3})", 1), "82");
    // Past 16 levels of nesting: nil.
    let deep = bytes_of(
        &e,
        "local t = {} local c = t for i=1,20 do c[1] = {} c = c[1] end return cmsgpack.pack(t)",
    );
    let mut want = vec![0x91u8; 16];
    want.push(0xc0);
    assert_eq!(deep, want);
    fails(
        &e,
        "return cmsgpack.pack()",
        "MessagePack pack needs input.",
    );
}

#[test]
fn cmsgpack_packs_a_map_past_the_lua_reference_limit() {
    // 65,536 string keys: more pairs than mlua has reference slots, so the
    // encoder must not hold them all at once. lua-cmsgpack writes a 0xdf map.
    let e = engine();
    assert_eq!(
        ints(
            &e,
            "local t = {} for i=1,65536 do t['k'..i] = i end \
             local s = cmsgpack.pack(t) local u = cmsgpack.unpack(s) \
             local n = 0 for _ in pairs(u) do n = n + 1 end \
             return {#s, n, u.k1, u.k255, u.k32768, u.k65536, string.byte(s, 1, 5)}"
        ),
        // 5-byte header, then per entry a fixstr/str8 key and an int:
        // keys k1..k9 are 2+1 bytes, k10..k99 3+1, k100..k999 4+1,
        // k1000..k9999 5+1, k10000..k65536 6+1; values 1..127 take 1 byte,
        // 128..255 2, 256..65535 3, 65536 5.
        [
            5 + 9 * 3 + 90 * 4 + 900 * 5 + 9000 * 6 + 55537 * 7 + 127 + 128 * 2 + 65280 * 3 + 5,
            65536,
            1,
            255,
            32768,
            65536,
            0xdf,
            0,
            1,
            0,
            0
        ]
    );
}

#[test]
fn cmsgpack_unpacks_every_format() {
    let e = engine();
    let r = eval(
        &e,
        "local a, b, c = cmsgpack.unpack(cmsgpack.pack({1, 2, {x='y'}}, 'str', -5)) \
         return {a[1], a[2], a[3].x, b, c}",
        &[],
    );
    let v = arr(&r);
    assert_eq!((int(&v[0]), int(&v[1])), (1, 2));
    assert_eq!((text(&v[2]), text(&v[3])), ("y".into(), "str".into()));
    assert_eq!(int(&v[4]), -5);

    let r = eval(
        &e,
        "return {cmsgpack.unpack(string.char(0xc4,2,65,66)), \
                 cmsgpack.unpack(string.char(0xc5,0,2,65,66)), \
                 cmsgpack.unpack(string.char(0xc6,0,0,0,2,65,66)), \
                 #cmsgpack.unpack(cmsgpack.pack(string.rep('z', 300))), \
                 #cmsgpack.unpack(cmsgpack.pack(string.rep('z', 70000))), \
                 tostring(cmsgpack.unpack(string.char(0xca,0x3f,0xc0,0,0))), \
                 tostring(cmsgpack.unpack(cmsgpack.pack(0.1)))}",
        &[],
    );
    let v = arr(&r);
    assert_eq!(text(&v[0]), "AB");
    assert_eq!(text(&v[1]), "AB");
    assert_eq!(text(&v[2]), "AB");
    assert_eq!(int(&v[3]), 300);
    assert_eq!(int(&v[4]), 70000);
    assert_eq!(text(&v[5]), "1.5");
    assert_eq!(text(&v[6]), "0.1");

    assert_eq!(
        ints(
            &e,
            "local u = cmsgpack.unpack local c = string.char return { \
               u(c(0xcc,0xff)), u(c(0xcd,0xff,0xff)), u(c(0xce,0xff,0xff,0xff,0xff)), \
               u(c(0xcf,0,0,0,0,0,0,0,1)), \
               u(c(0xcf,255,255,255,255,255,255,255,255)) > 1e19 and 1 or 0, \
               u(c(0xd0,0xff)), u(c(0xd1,0xff,0xfe)), u(c(0xd2,0xff,0xff,0xff,0xfd)), \
               u(c(0xd3,255,255,255,255,255,255,255,0xfc)), u(c(0xe0)), \
               u(c(0xc3)) and 1 or 0, u(c(0xc2)) and 1 or 0, \
               #u(c(0xdc,0,2,1,2)), #u(c(0xdd,0,0,0,3,1,2,3)), \
               u(c(0xde,0,1,0xa1,0x61,7)).a, u(c(0xdf,0,0,0,1,0xa1,0x61,8)).a, \
               next(u(c(0x81,0xc0,1))) == nil and 1 or 0}"
        ),
        [255, 65535, 4294967295, 1, 1, -1, -2, -3, -4, -32, 1, 0, 2, 3, 7, 8, 1]
    );
    fails(
        &e,
        "return cmsgpack.unpack(string.char(0xc1))",
        "Bad data format in input.",
    );
    fails(
        &e,
        "return cmsgpack.unpack(string.char(0xcd, 1))",
        "Missing bytes in input.",
    );
}

#[test]
fn cmsgpack_unpack_one_and_limit_walk_the_input() {
    let e = engine();
    assert_eq!(
        ints(
            &e,
            "local s = cmsgpack.pack(1, 2, 3) \
             local o1, v1 = cmsgpack.unpack_one(s) \
             local o2, v2 = cmsgpack.unpack_one(s, o1) \
             local o3, v3 = cmsgpack.unpack_one(s, o2) \
             return {o1, v1, o2, v2, o3, v3}"
        ),
        [1, 1, 2, 2, -1, 3]
    );
    assert_eq!(
        ints(
            &e,
            "local s = cmsgpack.pack(1, 2, 3) local o, a, b = cmsgpack.unpack_limit(s, 2) \
             local o2, x, y, z = cmsgpack.unpack_limit(s, 0) return {o, a, b, o2, x, y, z}"
        ),
        [2, 1, 2, -1, 1, 2, 3]
    );
    fails(
        &e,
        "return cmsgpack.unpack_one(cmsgpack.pack(1), 10)",
        "Start offset greater than input length.",
    );
    fails(
        &e,
        "return cmsgpack.unpack_limit(cmsgpack.pack(1), 1, -1)",
        "Start offset greater than input length.",
    );
    let r = eval(&e, "return {cmsgpack._NAME, cmsgpack._VERSION}", &[]);
    assert_eq!(strings(&r), ["cmsgpack", "lua-cmsgpack 0.4.0"]);
}

// ---------------------------------------------------------------------------
// bit
// ---------------------------------------------------------------------------

#[test]
fn bit_operations_on_32_bit_integers() {
    let e = engine();
    assert_eq!(
        ints(
            &e,
            "return {bit.tobit(0xffffffff), bit.tobit(2^32 + 5), bit.bnot(0), \
             bit.bswap(0x12345678), bit.band(0xff, 0x0f, 0x3), bit.bor(1, 2, 4), \
             bit.bxor(5, 3), bit.lshift(1, 31), bit.rshift(-1, 28), bit.arshift(-256, 4), \
             bit.rol(0x12345678, 4), bit.ror(0x12345678, 4), bit.tobit(0/0), bit.tobit(1/0), \
             bit.band('12', 10), bit.lshift(1, 33), bit.tobit(2.5), bit.tobit(3.5), bit.band(7)}"
        ),
        [
            -1,
            5,
            -1,
            0x78563412,
            3,
            7,
            6,
            -2147483648,
            15,
            -16,
            0x23456781,
            0x81234567u32 as i32 as i64,
            0,
            0,
            8,
            2,
            2,
            4,
            7
        ]
    );
    let r = eval(
        &e,
        "return {bit.tohex(255), bit.tohex(255, 2), bit.tohex(255, -4), bit.tohex(-1, 10), \
         bit.tohex(0x1234, 0)}",
        &[],
    );
    assert_eq!(strings(&r), ["000000ff", "ff", "00FF", "ffffffff", "4"]);
    fails(
        &e,
        "return bit.band('x')",
        "bad argument #1 (number expected, got string)",
    );
    fails(
        &e,
        "return bit.bor(1, {})",
        "bad argument #2 (number expected, got table)",
    );
    fails(
        &e,
        "return bit.band()",
        "bad argument #1 (number expected, got nil)",
    );
    fails(
        &e,
        "return bit.tohex(1, 'z')",
        "bad argument #2 (number expected, got string)",
    );
}

// ---------------------------------------------------------------------------
// struct
// ---------------------------------------------------------------------------

#[test]
fn struct_pack_formats() {
    let e = engine();
    let cases: &[(&str, &str)] = &[
        ("'>I2', 258", "01 02"),
        ("'<I2', 258", "02 01"),
        ("'=I2', 1", "01 00"),
        ("'b', -1", "ff"),
        ("'B', 255", "ff"),
        ("'<h', -2", "fe ff"),
        ("'>H', 0xABCD", "ab cd"),
        ("'<l', -1", "ff ff ff ff ff ff ff ff"),
        ("'>L', 1", "00 00 00 00 00 00 00 01"),
        ("'T', 1", "01 00 00 00 00 00 00 00"),
        ("'<i', 1", "01 00 00 00"),
        ("'>I3', 0x010203", "01 02 03"),
        ("'<i10', 1", "01 00 00 00 00 00 00 00 00 00"),
        ("'<f', 1.5", "00 00 c0 3f"),
        ("'>f', 1.5", "3f c0 00 00"),
        ("'>d', 1.5", "3f f8 00 00 00 00 00 00"),
        ("'<d', 1.5", "00 00 00 00 00 00 f8 3f"),
        ("'bxb', 1, 2", "01 00 02"),
        ("'c3', 'abcdef'", "61 62 63"),
        ("'c0', 'hey'", "68 65 79"),
        ("'s', 'hi'", "68 69 00"),
        ("'c', 12", "31"),
        ("'s', 1.5", "31 2e 35 00"),
        ("'!4 b i', 1, 2", "01 00 00 00 02 00 00 00"),
    ];
    for (args, want) in cases {
        let got = hex(&bytes_of(&e, &format!("return struct.pack({args})")));
        assert_eq!(&got, want, "struct.pack({args})");
    }
    assert_eq!(
        bytes_of(&e, "return struct.pack('<i16', -1)"),
        vec![0xffu8; 16]
    );
}

#[test]
fn struct_pack_errors() {
    let e = engine();
    let cases: &[(&str, &str)] = &[
        ("1", "bad argument #1 to 'pack' (string expected)"),
        (
            "'i', 'x'",
            "bad argument #2 to 'pack' (number expected, got string)",
        ),
        (
            "'b i'",
            "bad argument #2 to 'pack' (number expected, got nil)",
        ),
        ("'c5', 'ab'", "bad argument #2 to 'pack' (string too short)"),
        (
            "'s', {}",
            "bad argument #2 to 'pack' (string expected, got table)",
        ),
        ("'i40', 1", "integral size 40 is larger than limit of 32"),
        ("'!3'", "is not a power of 2"),
        ("'!8 i3', 1", "alignment must be power of 2"),
        ("'z'", "invalid format option 'z'"),
    ];
    for (args, msg) in cases {
        fails(&e, &format!("return struct.pack({args})"), msg);
    }
}

#[test]
fn struct_unpack_formats() {
    let e = engine();
    let cases: &[(&str, &[i64])] = &[
        (r"'>I2', '\1\2'", &[258, 3]),
        (r"'<i2', '\254\255'", &[-2, 3]),
        (r"'b', '\255'", &[-1, 2]),
        (r"'B', '\255'", &[255, 2]),
        (r"'>i3', '\255\255\254'", &[-2, 4]),
        (r"'<l', string.rep('\255', 8)", &[-1, 9]),
        (r"'<L', '\1\0\0\0\0\0\0\0'", &[1, 9]),
        (r"'<i16', string.rep('\255', 16)", &[-1, 17]),
        (r"'xB', '\0\7'", &[7, 3]),
        (r"'B', '\1\2', 2", &[2, 3]),
        (r"'!4 b i', struct.pack('!4 b i', 1, 2)", &[1, 2, 9]),
    ];
    for (args, want) in cases {
        assert_eq!(
            &ints(&e, &format!("return {{struct.unpack({args})}}")),
            want,
            "struct.unpack({args})"
        );
    }
    let r = eval(
        &e,
        r"local a = struct.unpack('<f', struct.pack('<f', 1.5))
          local b = struct.unpack('>f', struct.pack('>f', -0.25))
          local c = struct.unpack('>d', struct.pack('>d', 0.1))
          local d = struct.unpack('<d', struct.pack('<d', 1e100))
          local s1, n1 = struct.unpack('c2', 'abc')
          local s2, n2 = struct.unpack('B c0', '\3abcd')
          local s3, n3 = struct.unpack('s', 'hi\0rest')
          return {tostring(a), tostring(b), tostring(c), tostring(d), s1, n1, s2, n2, s3, n3}",
        &[],
    );
    let v = arr(&r);
    assert_eq!(text(&v[0]), "1.5");
    assert_eq!(text(&v[1]), "-0.25");
    assert_eq!(text(&v[2]), "0.1");
    assert_eq!(text(&v[3]), "1e+100");
    assert_eq!((text(&v[4]), int(&v[5])), ("ab".into(), 3));
    assert_eq!((text(&v[6]), int(&v[7])), ("abc".into(), 5));
    assert_eq!((text(&v[8]), int(&v[9])), ("hi".into(), 4));

    let errs: &[(&str, &str)] = &[
        ("'c0', 'abc'", "format 'c0' needs a previous size"),
        ("'s', 'hi'", "unfinished string in data"),
        (r"'i', '\1'", "data string too short"),
        ("'c5', 'ab'", "data string too short"),
        ("'B', 'x', 0", "offset must be 1 or greater"),
        ("'z', 'x'", "invalid format option 'z'"),
    ];
    for (args, msg) in errs {
        fails(&e, &format!("return struct.unpack({args})"), msg);
    }
}

#[test]
fn struct_size_of_fixed_formats() {
    let e = engine();
    assert_eq!(
        ints(
            &e,
            "return {struct.size('>i2 b !4 i'), struct.size('c3x'), struct.size('d f'), \
             struct.size('<I8')}"
        ),
        [8, 4, 12, 8]
    );
    fails(
        &e,
        "return struct.size('s')",
        "options 's' has no fixed size",
    );
    fails(
        &e,
        "return struct.size('c0')",
        "options 'c0' has no fixed size",
    );
    fails(&e, "return struct.size('z')", "invalid format option 'z'");
}
