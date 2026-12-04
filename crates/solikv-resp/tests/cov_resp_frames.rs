//! Frame codec, command parser, incremental decoder and connection state:
//! constructors, partial frames, malformed headers and size limits.

use bytes::{Bytes, BytesMut};
use solikv_resp::codec::{
    decode_frame, decode_frame_with_auth, encode_frame, RespFrame, MAX_INLINE_LEN,
    MAX_NESTING_DEPTH, MAX_UNAUTH_ARRAY_LEN, MAX_UNAUTH_BULK_LEN,
};
use solikv_resp::{ClientConnection, CommandDecoder, Name, ParsedCommand, Resolved, RespCodec};
use tokio_util::codec::{Decoder, Encoder};

fn enc(f: &RespFrame) -> Vec<u8> {
    let mut b = BytesMut::new();
    encode_frame(f, &mut b);
    b.to_vec()
}

// ---------------------------------------------------------------- frames

#[test]
fn frame_constructors_build_the_expected_variants() {
    assert_eq!(RespFrame::ok(), RespFrame::SimpleString(Bytes::from("OK")));
    assert_eq!(enc(&RespFrame::pong()), b"+PONG\r\n");
    assert_eq!(RespFrame::null(), RespFrame::Null);
    assert_eq!(enc(&RespFrame::null()), b"$-1\r\n");
    assert_eq!(enc(&RespFrame::error("ERR boom")), b"-ERR boom\r\n");
    assert_eq!(RespFrame::integer(-7), RespFrame::Integer(-7));
    assert_eq!(enc(&RespFrame::integer(-7)), b":-7\r\n");
    assert_eq!(
        enc(&RespFrame::integer(i64::MIN)),
        b":-9223372036854775808\r\n"
    );
    assert_eq!(enc(&RespFrame::integer(0)), b":0\r\n");
    assert_eq!(
        RespFrame::bulk(Bytes::from("ab")),
        RespFrame::BulkString(Bytes::from("ab"))
    );
    assert_eq!(
        enc(&RespFrame::bulk_string("héllo")),
        b"$6\r\nh\xc3\xa9llo\r\n"
    );
    assert_eq!(enc(&RespFrame::bulk(Bytes::new())), b"$0\r\n\r\n");
    let arr = RespFrame::array(vec![RespFrame::integer(1), RespFrame::null()]);
    assert_eq!(enc(&arr), b"*2\r\n:1\r\n$-1\r\n");
    assert_eq!(enc(&RespFrame::array(vec![])), b"*0\r\n");
}

#[test]
fn every_frame_type_round_trips_through_decode() {
    let frames = vec![
        RespFrame::ok(),
        RespFrame::error("WRONGTYPE nope"),
        RespFrame::integer(i64::MAX),
        RespFrame::bulk(Bytes::from_static(b"bin\r\nary")),
        RespFrame::Null,
        RespFrame::array(vec![
            RespFrame::integer(1),
            RespFrame::array(vec![RespFrame::bulk_string("x"), RespFrame::Null]),
        ]),
    ];
    for f in frames {
        let bytes = enc(&f);
        let (decoded, used) = decode_frame(&bytes).unwrap().unwrap();
        assert_eq!(decoded, f);
        assert_eq!(used, bytes.len());
    }
}

#[test]
fn partial_frames_ask_for_more_data() {
    for partial in [
        &b""[..],
        b"+OK",
        b"+OK\r",
        b"-ERR",
        b":12",
        b"$5",
        b"$5\r\nhel",
        b"$5\r\nhello\r",
        b"*2",
        b"*2\r\n:1\r\n",
        b"*2\r\n:1\r\n$3\r\nab",
        b"GET key",
    ] {
        assert_eq!(decode_frame(partial).unwrap(), None, "{partial:?}");
    }
    // A lone CR inside a line is not a terminator: keep scanning.
    assert_eq!(decode_frame(b"+a\rb").unwrap(), None);
    let (f, used) = decode_frame(b"+a\rb\r\n").unwrap().unwrap();
    assert_eq!(f, RespFrame::SimpleString(Bytes::from_static(b"a\rb")));
    assert_eq!(used, 6);
}

#[test]
fn null_and_negative_lengths() {
    assert_eq!(
        decode_frame(b"*-1\r\n").unwrap(),
        Some((RespFrame::Null, 5))
    );
    assert_eq!(
        decode_frame(b"$-1\r\n").unwrap(),
        Some((RespFrame::Null, 5))
    );
    let e = decode_frame(b"*-2\r\n").unwrap_err();
    assert!(e.contains("invalid array count: -2"), "{e}");
    let e = decode_frame(b"$-5\r\n").unwrap_err();
    assert!(e.contains("invalid bulk length: -5"), "{e}");
}

#[test]
fn malformed_headers_are_errors() {
    assert!(decode_frame(b":abc\r\n")
        .unwrap_err()
        .contains("invalid integer"));
    assert!(decode_frame(b":\xff\r\n")
        .unwrap_err()
        .contains("invalid utf8 in integer"));
    assert!(decode_frame(b"$x\r\n")
        .unwrap_err()
        .contains("invalid bulk length"));
    assert!(decode_frame(b"$\xff\r\n")
        .unwrap_err()
        .contains("invalid utf8 in bulk length"));
    assert!(decode_frame(b"*x\r\n")
        .unwrap_err()
        .contains("invalid array count"));
    assert!(decode_frame(b"*\xfe\r\n")
        .unwrap_err()
        .contains("invalid utf8 in array count"));
    assert!(decode_frame(b"GET \xff\r\n")
        .unwrap_err()
        .contains("invalid utf8 in inline"));
    // An error line keeps non-UTF-8 bytes lossily.
    let (f, _) = decode_frame(b"-E\xff\r\n").unwrap().unwrap();
    assert_eq!(f, RespFrame::Error("E\u{fffd}".into()));
}

#[test]
fn inline_commands_split_on_whitespace() {
    let (f, used) = decode_frame(b"  SET  k   v \r\nrest").unwrap().unwrap();
    assert_eq!(used, 15);
    assert_eq!(
        f,
        RespFrame::Array(vec![
            RespFrame::bulk_string("SET"),
            RespFrame::bulk_string("k"),
            RespFrame::bulk_string("v"),
        ])
    );
    // Unauthenticated inline requests are bounded in word count.
    let many = format!("{}\r\n", vec!["a"; MAX_UNAUTH_ARRAY_LEN + 1].join(" "));
    let e = decode_frame_with_auth(many.as_bytes(), false).unwrap_err();
    assert!(e.contains("exceeds maximum"), "{e}");
    let ok = format!("{}\r\n", vec!["a"; MAX_UNAUTH_ARRAY_LEN].join(" "));
    assert!(decode_frame_with_auth(ok.as_bytes(), false)
        .unwrap()
        .is_some());
}

#[test]
fn unauthenticated_limits() {
    // Array count.
    let hdr = format!("*{}\r\n", MAX_UNAUTH_ARRAY_LEN + 1);
    assert!(decode_frame_with_auth(hdr.as_bytes(), false)
        .unwrap_err()
        .contains("exceeds maximum"));
    assert_eq!(decode_frame_with_auth(hdr.as_bytes(), true).unwrap(), None);
    // Bulk length.
    let hdr = format!("${}\r\n", MAX_UNAUTH_BULK_LEN + 1);
    assert!(decode_frame_with_auth(hdr.as_bytes(), false)
        .unwrap_err()
        .contains("exceeds maximum"));
    assert_eq!(decode_frame_with_auth(hdr.as_bytes(), true).unwrap(), None);
    // Nesting: none at all before AUTH.
    let e = decode_frame_with_auth(b"*1\r\n*1\r\n:1\r\n", false).unwrap_err();
    assert!(e.contains("nesting exceeds maximum depth 1"), "{e}");
    assert!(decode_frame_with_auth(b"*1\r\n*1\r\n:1\r\n", true)
        .unwrap()
        .is_some());
}

#[test]
fn authenticated_limits() {
    let deep = "*1\r\n".repeat(MAX_NESTING_DEPTH + 1) + ":1\r\n";
    let e = decode_frame(deep.as_bytes()).unwrap_err();
    assert!(
        e.contains(&format!("maximum depth {MAX_NESTING_DEPTH}")),
        "{e}"
    );
    let ok = "*1\r\n".repeat(MAX_NESTING_DEPTH - 1) + ":1\r\n";
    assert!(decode_frame(ok.as_bytes()).unwrap().is_some());

    let e = decode_frame(b"$536870913\r\n").unwrap_err();
    assert!(e.contains("exceeds maximum"), "{e}");
    let e = decode_frame(b"*1048577\r\n").unwrap_err();
    assert!(e.contains("exceeds maximum"), "{e}");

    // A line with no CRLF past the inline bound is rejected, terminated or not.
    let long = vec![b'a'; MAX_INLINE_LEN + 1];
    assert!(decode_frame(&long).unwrap_err().contains("too big inline"));
    let mut plus = vec![b'+'];
    plus.extend(std::iter::repeat_n(b'x', MAX_INLINE_LEN + 1));
    plus.extend_from_slice(b"\r\n");
    assert!(decode_frame(&plus).unwrap_err().contains("too big inline"));
}

#[test]
fn tokio_codec_decodes_and_encodes() {
    let mut codec = RespCodec::new();
    let mut buf = BytesMut::new();
    assert!(codec.decode(&mut buf).unwrap().is_none());

    buf.extend_from_slice(b"$3\r\nfo");
    assert!(codec.decode(&mut buf).unwrap().is_none());
    assert_eq!(buf.len(), 6, "incomplete input is left in place");
    buf.extend_from_slice(b"o\r\n:5\r\n");
    assert_eq!(
        codec.decode(&mut buf).unwrap(),
        Some(RespFrame::bulk_string("foo"))
    );
    assert_eq!(codec.decode(&mut buf).unwrap(), Some(RespFrame::Integer(5)));
    assert!(buf.is_empty());

    buf.extend_from_slice(b"$-9\r\n");
    let err = codec.decode(&mut buf).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    let mut out = BytesMut::new();
    RespCodec
        .encode(RespFrame::array(vec![RespFrame::ok()]), &mut out)
        .unwrap();
    assert_eq!(&out[..], b"*1\r\n+OK\r\n");
}

// ---------------------------------------------------------------- parser

#[test]
fn parsed_command_from_frame() {
    let cmd = ParsedCommand::from_frame(RespFrame::array(vec![
        RespFrame::bulk_string("set"),
        RespFrame::SimpleString(Bytes::from("k")),
        RespFrame::Integer(-42),
        RespFrame::bulk_string("3.5"),
        RespFrame::bulk(Bytes::from_static(b"\xff")),
    ]))
    .unwrap();
    assert_eq!(cmd.name, "SET");
    assert!(PartialEq::<str>::eq(&cmd.name, "SET"));
    assert_eq!(cmd.name.as_str(), "SET");
    assert_eq!(cmd.name.to_string(), "SET");
    assert_eq!(cmd.name.len(), 3, "derefs to str");
    assert_eq!(cmd.arg_str(0), Some("k"));
    assert_eq!(cmd.arg_bytes(1), Some(&Bytes::from("-42")));
    assert_eq!(cmd.arg_i64(1), Some(-42));
    assert_eq!(cmd.arg_u64(1), None, "negative is not u64");
    assert_eq!(cmd.arg_usize(1), None);
    assert_eq!(cmd.arg_f64(2), Some(3.5));
    assert_eq!(cmd.arg_i64(2), None);
    assert_eq!(cmd.arg_str(3), None, "non-UTF-8 argument");
    assert_eq!(cmd.arg_bytes(3), Some(&Bytes::from_static(b"\xff")));
    assert_eq!(cmd.arg_str(9), None);
    assert_eq!(cmd.arg_bytes(9), None);

    let cmd = ParsedCommand::from_frame(RespFrame::array(vec![
        RespFrame::bulk_string("GET"),
        RespFrame::bulk_string("7"),
    ]))
    .unwrap();
    assert_eq!(cmd.name, "GET");
    assert_eq!(cmd.arg_u64(0), Some(7));
    assert_eq!(cmd.arg_usize(0), Some(7));
}

#[test]
fn parsed_command_name_casing() {
    // Non-ASCII but valid UTF-8 name: Unicode upper-casing.
    let cmd =
        ParsedCommand::from_frame(RespFrame::array(vec![RespFrame::bulk_string("ﬁx")])).unwrap();
    assert_eq!(cmd.name, "FIX");
    assert!(cmd.args.is_empty());
    // Not UTF-8 at all.
    let e = ParsedCommand::from_frame(RespFrame::array(vec![RespFrame::bulk(Bytes::from_static(
        b"\xff\xfe",
    ))]))
    .unwrap_err();
    assert_eq!(e, "ERR invalid command name");
    // Mixed case.
    let cmd = ParsedCommand::from_frame(RespFrame::array(vec![RespFrame::bulk_string("hGetAll")]))
        .unwrap();
    assert_eq!(cmd.name, "HGETALL");
}

#[test]
fn parsed_command_rejects_non_commands() {
    for f in [
        RespFrame::array(vec![]),
        RespFrame::Null,
        RespFrame::integer(1),
        RespFrame::bulk_string("GET"),
    ] {
        assert_eq!(
            ParsedCommand::from_frame(f).unwrap_err(),
            "ERR Protocol error: expected array"
        );
    }
    for inner in [
        RespFrame::Null,
        RespFrame::error("x"),
        RespFrame::array(vec![]),
    ] {
        assert_eq!(
            ParsedCommand::from_frame(RespFrame::array(vec![RespFrame::bulk_string("GET"), inner]))
                .unwrap_err(),
            "ERR Protocol error: expected string in array"
        );
    }
}

#[test]
fn name_constructors() {
    let a = Name::from_static("PING");
    let b = Name::from_raw(b"ping");
    assert_eq!(a, b);
    assert_eq!(Name::from_raw(b"a\xffb").as_str(), "A\u{fffd}B");
    assert_eq!(format!("{a}"), "PING");
}

// ---------------------------------------------------------------- decoder

fn known(name: &[u8]) -> Option<Resolved> {
    match name.to_ascii_uppercase().as_slice() {
        b"GET" => Some(Resolved {
            name: "GET",
            zero_copy: true,
        }),
        b"SET" => Some(Resolved {
            name: "SET",
            zero_copy: false,
        }),
        _ => None,
    }
}

fn args(c: &ParsedCommand) -> Vec<&[u8]> {
    c.args.iter().map(|a| a.as_ref()).collect()
}

#[test]
fn decoder_inline_commands() {
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(&b"\r\n  \r\nget  k\r\nfoo a b\r\nSET"[..]);
    let c = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(c.name, "GET", "blank lines skipped, name resolved");
    assert_eq!(args(&c), vec![&b"k"[..]]);
    let c = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(c.name, "FOO", "unknown name upper-cased from raw");
    assert_eq!(args(&c), vec![&b"a"[..], b"b"]);
    assert!(d.next(&mut buf, true, known).unwrap().is_none());
    assert_eq!(&buf[..], b"SET", "partial inline left in buffer");
    assert!(!d.in_progress());

    // Too many words before AUTH.
    let line = format!("{}\r\n", vec!["x"; MAX_UNAUTH_ARRAY_LEN + 1].join(" "));
    let mut buf = BytesMut::from(line.as_bytes());
    let e = d.next(&mut buf, false, known).unwrap_err();
    assert_eq!(
        e,
        format!(
            "array count {} exceeds maximum {}",
            MAX_UNAUTH_ARRAY_LEN + 1,
            MAX_UNAUTH_ARRAY_LEN
        )
    );
    let line = format!("{}\r\n", vec!["x"; MAX_UNAUTH_ARRAY_LEN].join(" "));
    let mut buf = BytesMut::from(line.as_bytes());
    let c = d.next(&mut buf, false, known).unwrap().unwrap();
    assert_eq!(c.args.len(), MAX_UNAUTH_ARRAY_LEN - 1);
}

#[test]
fn decoder_resumes_partial_multibulk() {
    let mut d = CommandDecoder::new();
    let whole = b"*3\r\n$3\r\nset\r\n$1\r\nk\r\n$5\r\nhello\r\n";
    let mut buf = BytesMut::new();
    // Feed byte by byte: only the last byte completes the command.
    for (i, &b) in whole.iter().enumerate() {
        buf.extend_from_slice(&[b]);
        let r = d.next(&mut buf, true, known).unwrap();
        if i + 1 < whole.len() {
            assert!(r.is_none(), "complete too early at byte {i}");
        } else {
            let c = r.unwrap();
            assert_eq!(c.name, "SET");
            assert_eq!(args(&c), vec![&b"k"[..], b"hello"]);
        }
    }
    assert!(buf.is_empty());
    assert!(!d.in_progress());

    // The decoder reports how much of a bulk it still waits for.
    let mut buf = BytesMut::from(&b"*2\r\n$3\r\nGET\r\n$10\r\nabc"[..]);
    assert!(d.next(&mut buf, true, known).unwrap().is_none());
    assert!(d.in_progress());
    assert_eq!(d.missing(), 9);
    buf.extend_from_slice(b"defghij\r\n");
    let c = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(c.name, "GET");
    assert_eq!(args(&c), vec![&b"abcdefghij"[..]]);
    assert_eq!(d.missing(), 0);
}

#[test]
fn decoder_skips_empty_multibulk_and_keeps_pipeline() {
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(&b"*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n*1\r\n$3\r\nGET\r\n"[..]);
    let c = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(c.name, "PING");
    assert!(c.args.is_empty());
    let c = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(c.name, "GET");
    assert!(d.next(&mut buf, true, known).unwrap().is_none());
}

#[test]
fn decoder_protocol_errors() {
    let cases: &[(&[u8], bool, &str)] = &[
        (b"*x\r\n", true, "invalid multibulk length"),
        (b"*\r\n", true, "invalid multibulk length"),
        (
            b"*1234567890123456789\r\n",
            true,
            "invalid multibulk length",
        ),
        (b"*33\r\n", false, "invalid multibulk length"),
        (b"*1048577\r\n", true, "invalid multibulk length"),
        (b"*1\r\n*1\r\n", true, "array nesting is not allowed"),
        (b"*1\r\n:1\r\n", true, "expected '$', got ':'"),
        (b"*1\r\n$-1\r\n", true, "invalid bulk length"),
        (b"*1\r\n$1x\r\n", true, "invalid bulk length"),
        (b"*1\r\n$65537\r\n", false, "invalid bulk length"),
        (b"*1\r\n$536870913\r\n", true, "invalid bulk length"),
        (b"*1\r\n$3\r\nGETxx", true, "not terminated by CRLF"),
    ];
    for (input, auth, want) in cases {
        let mut d = CommandDecoder::new();
        let mut buf = BytesMut::from(*input);
        let e = d.next(&mut buf, *auth, known).unwrap_err();
        assert!(e.contains(want), "{input:?}: {e}");
    }
    // An unauthenticated peer may still send exactly the limit.
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(&b"*32\r\n"[..]);
    assert!(d.next(&mut buf, false, known).unwrap().is_none());
    assert!(d.in_progress());
}

#[test]
fn decoder_line_bounds() {
    // A header line with a stray CR keeps scanning; a CRLF later completes it.
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(&b"*1\r"[..]);
    assert!(d.next(&mut buf, true, known).unwrap().is_none());
    let mut buf = BytesMut::from(&b"*1\rx\r\n"[..]);
    assert!(d
        .next(&mut buf, true, known)
        .unwrap_err()
        .contains("invalid multibulk length"));

    // Inline with a stray CR inside the line: CR is whitespace, so it
    // separates words rather than ending the line.
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(&b"ECHO a\rb\r\n"[..]);
    let c = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(c.name, "ECHO");
    assert_eq!(args(&c), vec![&b"a"[..], b"b"]);

    // An unterminated line past the inline bound is an error.
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(vec![b'a'; MAX_INLINE_LEN + 1].as_slice());
    assert!(d
        .next(&mut buf, true, known)
        .unwrap_err()
        .contains("too big inline request"));
    let mut d = CommandDecoder::new();
    let mut big = b"*".to_vec();
    big.extend(std::iter::repeat_n(b'1', MAX_INLINE_LEN + 1));
    let mut buf = BytesMut::from(big.as_slice());
    assert!(d
        .next(&mut buf, true, known)
        .unwrap_err()
        .contains("too big inline request"));
}

#[test]
fn decoder_zero_copy_and_owned_args_carry_the_same_bytes() {
    let mut d = CommandDecoder::new();
    let mut buf = BytesMut::from(
        &b"*2\r\n$3\r\nget\r\n$2\r\nk1\r\n*3\r\n$3\r\nset\r\n$2\r\nk2\r\n$0\r\n\r\n"[..],
    );
    let g = d.next(&mut buf, true, known).unwrap().unwrap();
    let s = d.next(&mut buf, true, known).unwrap().unwrap();
    assert_eq!(g.name, "GET");
    assert_eq!(args(&g), vec![&b"k1"[..]]);
    assert_eq!(s.name, "SET");
    assert_eq!(args(&s), vec![&b"k2"[..], b""]);
    assert!(buf.is_empty());
}

// ---------------------------------------------------------------- connection

#[test]
fn client_connection_state() {
    let addr = "127.0.0.1:6379".parse().unwrap();
    let mut c = ClientConnection::new(addr, true);
    assert!(!c.authenticated);
    assert_eq!(c.db, 0);
    assert!(!c.is_subscribed());
    assert!(ClientConnection::new(addr, false).authenticated);

    c.in_transaction = true;
    c.tx_queue.push(vec![Bytes::from("SET")]);
    c.watch_keys.push(Bytes::from("w"));
    c.subscriptions.push(Bytes::from("ch"));
    c.reset_transaction();
    assert!(!c.in_transaction);
    assert!(c.tx_queue.is_empty());
    assert!(c.watch_keys.is_empty());
    assert!(
        c.is_subscribed(),
        "subscriptions survive a transaction reset"
    );

    c.subscriptions.clear();
    c.psubscriptions.push("p*".into());
    assert!(c.is_subscribed());
    c.psubscriptions.clear();
    c.ssubscriptions.push(Bytes::from("s"));
    assert!(c.is_subscribed());
}
