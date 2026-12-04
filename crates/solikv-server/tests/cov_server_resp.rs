//! The RESP connection loop, end to end over a socket: AUTH and HELLO and
//! their failure accounting, pub/sub mode in RESP2 and RESP3, tracking
//! pushes, the replication handshake as a master sees it, `MIGRATE`,
//! blocking commands, pauses and busy scripts, TLS handshake limits — and
//! the reply encoders.

mod cov_server_util;

use bytes::{Bytes, BytesMut};
use cov_server_util::*;
use solikv_core::CommandResponse;
use solikv_server::resp_server::{encode_for, encode_response, encode_response3, ConnLimits};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SHORT: Duration = Duration::from_millis(300);

fn bulk(s: &str) -> String {
    format!("${}\r\n{}\r\n", s.len(), s)
}

fn arr(items: &[String]) -> String {
    format!("*{}\r\n{}", items.len(), items.concat())
}

fn push(items: &[String]) -> String {
    format!(">{}\r\n{}", items.len(), items.concat())
}

/// Wait until a `PUBLISH` on `ch` reaches nobody (a subscriber's
/// forwarding tasks end shortly after its connection does).
async fn no_subscriber_left(c: &mut Conn, ch: &str) {
    for _ in 0..250 {
        if c.cmd(&["PUBLISH", ch, "probe"]).await == ":0\r\n" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("channel {ch} still has subscribers");
}

/// The id of the connection `c` (`CLIENT ID`).
async fn client_id(c: &mut Conn) -> String {
    let r = c.cmd(&["CLIENT", "ID"]).await;
    r.trim_start_matches(':').trim().to_string()
}

// ---------------------------------------------------------------- encoders

#[test]
fn resp2_encoder_flattens_resp3_types() {
    let enc = |r: CommandResponse| {
        let mut b = BytesMut::new();
        encode_response(&r, &mut b);
        String::from_utf8(b.to_vec()).unwrap()
    };
    let b = |s: &str| CommandResponse::BulkString(Bytes::from(s.to_string()));
    assert_eq!(enc(CommandResponse::Set(vec![b("a")])), "*1\r\n$1\r\na\r\n");
    assert_eq!(
        enc(CommandResponse::Push(vec![b("x"), b("y")])),
        arr(&[bulk("x"), bulk("y")])
    );
    assert_eq!(enc(CommandResponse::Double(1.5)), bulk("1.5"));
    assert_eq!(enc(CommandResponse::Double(3.0)), bulk("3"));
    assert_eq!(enc(CommandResponse::Bool(true)), ":1\r\n");
    assert_eq!(enc(CommandResponse::Bool(false)), ":0\r\n");
    assert_eq!(
        enc(CommandResponse::Verbatim("txt", Bytes::from("hi"))),
        bulk("hi")
    );
    assert_eq!(enc(CommandResponse::Queued), "+QUEUED\r\n");
    assert_eq!(enc(CommandResponse::NilArray), "*-1\r\n");
    assert_eq!(enc(CommandResponse::Integer(-42)), ":-42\r\n");
    assert_eq!(
        enc(CommandResponse::Map(vec![(
            b("k"),
            CommandResponse::Integer(1)
        )])),
        "*2\r\n$1\r\nk\r\n:1\r\n"
    );
    assert_eq!(
        enc(CommandResponse::Pairs(vec![(
            b("m"),
            CommandResponse::Double(2.5)
        )])),
        arr(&[bulk("m"), bulk("2.5")])
    );
    assert_eq!(
        enc(CommandResponse::SimpleString(Bytes::from("PONG"))),
        "+PONG\r\n"
    );
}

#[test]
fn resp3_encoder_keeps_its_types() {
    let enc = |r: CommandResponse| {
        let mut b = BytesMut::new();
        encode_response3(&r, &mut b);
        String::from_utf8(b.to_vec()).unwrap()
    };
    let b = |s: &str| CommandResponse::BulkString(Bytes::from(s.to_string()));
    assert_eq!(enc(CommandResponse::Nil), "_\r\n");
    assert_eq!(enc(CommandResponse::NilArray), "_\r\n");
    assert_eq!(
        enc(CommandResponse::Push(vec![b("p")])),
        ">1\r\n$1\r\np\r\n"
    );
    assert_eq!(enc(CommandResponse::Set(vec![b("s")])), "~1\r\n$1\r\ns\r\n");
    assert_eq!(enc(CommandResponse::Bool(true)), "#t\r\n");
    assert_eq!(enc(CommandResponse::Bool(false)), "#f\r\n");
    assert_eq!(enc(CommandResponse::Double(0.25)), ",0.25\r\n");
    assert_eq!(
        enc(CommandResponse::Map(vec![(b("k"), CommandResponse::Nil)])),
        "%1\r\n$1\r\nk\r\n_\r\n"
    );
    assert_eq!(
        enc(CommandResponse::Pairs(vec![(
            b("m"),
            CommandResponse::Double(1.0)
        )])),
        "*1\r\n*2\r\n$1\r\nm\r\n,1\r\n"
    );
    assert_eq!(
        enc(CommandResponse::Verbatim("txt", Bytes::from("hi"))),
        "=6\r\ntxt:hi\r\n"
    );
    assert_eq!(
        enc(CommandResponse::Array(vec![
            CommandResponse::Nil,
            CommandResponse::Ok
        ])),
        "*2\r\n_\r\n+OK\r\n"
    );
    // Anything else is as in RESP2.
    assert_eq!(enc(CommandResponse::Integer(7)), ":7\r\n");

    let mut out = BytesMut::new();
    encode_for(3, "GET", &[], CommandResponse::Nil, &mut out);
    encode_for(2, "GET", &[], CommandResponse::Nil, &mut out);
    assert_eq!(&out[..], b"_\r\n$-1\r\n");
}

// ---------------------------------------------------------------- AUTH / HELLO

/// Wrong passwords count per address; past ten, AUTH and HELLO answer
/// "too many failures" and the connection is closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_auths_lock_the_address_out() {
    let (engine, pubsub) = engine();
    let port = start_resp(engine, pubsub, Some("pw"), ConnLimits::default(), None).await;
    let mut c = Conn::connect(port).await;
    // Arity errors are not guesses.
    assert_eq!(
        c.cmd(&["AUTH", "a", "b", "c"]).await,
        "-ERR wrong number of arguments for 'auth' command\r\n"
    );
    // HELLO without credentials on a protected server.
    let r = c.cmd(&["HELLO", "3"]).await;
    assert!(r.starts_with("-NOAUTH HELLO must be called"), "{r}");
    // HELLO with a wrong password counts.
    let r = c.cmd(&["HELLO", "3", "AUTH", "default", "nope"]).await;
    assert!(r.starts_with("-WRONGPASS"), "{r}");
    // A user that does not exist, and the default user's wrong password.
    assert!(c
        .cmd(&["AUTH", "ghost", "x"])
        .await
        .starts_with("-WRONGPASS"));
    for _ in 0..8 {
        assert!(c.cmd(&["AUTH", "nope"]).await.starts_with("-WRONGPASS"));
    }
    // Ten failures: even the right password is refused, and the
    // connection ends.
    assert_eq!(
        c.cmd(&["AUTH", "pw"]).await,
        "-ERR too many failures, please wait\r\n"
    );
    assert!(c.closed_within(Duration::from_secs(5)).await);

    let mut h = Conn::connect(port).await;
    assert_eq!(
        h.cmd(&["HELLO", "3", "AUTH", "default", "pw"]).await,
        "-ERR too many failures, please wait\r\n"
    );
    assert!(h.closed_within(Duration::from_secs(5)).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hello_options_and_errors() {
    let (port, _) = open_server().await;
    let mut c = Conn::connect(port).await;
    // AUTH with no password configured, as Redis words it.
    let r = c.cmd(&["AUTH", "whatever"]).await;
    assert!(
        r.starts_with("-ERR AUTH <password> called without any password configured"),
        "{r}"
    );
    assert_eq!(
        c.cmd(&["HELLO", "4"]).await,
        "-NOPROTO unsupported protocol version\r\n"
    );
    assert_eq!(
        c.cmd(&["HELLO", "two"]).await,
        "-ERR Protocol version is not an integer or out of range\r\n"
    );
    assert_eq!(
        c.cmd(&["HELLO", "3", "BOGUS"]).await,
        "-ERR Syntax error in HELLO option 'bogus'\r\n"
    );
    // SETNAME checks the name like CLIENT SETNAME.
    let r = c.cmd(&["HELLO", "3", "SETNAME", "has space"]).await;
    assert!(r.starts_with("-ERR"), "{r}");
    // Still RESP2: the error above did not switch the protocol.
    assert_eq!(c.cmd(&["GET", "nothing"]).await, "$-1\r\n");

    let r = c.cmd(&["HELLO", "3", "SETNAME", "cov-client"]).await;
    assert!(r.starts_with("%7\r\n"), "{r}");
    assert!(r.contains(&bulk("proto")) && r.contains(":3\r\n"), "{r}");
    assert!(r.contains(&bulk("standalone")), "{r}");
    assert_eq!(c.cmd(&["CLIENT", "GETNAME"]).await, bulk("cov-client"));
    // RESP3 nulls.
    assert_eq!(c.cmd(&["GET", "nothing"]).await, "_\r\n");
    // And back.
    let r = c.cmd(&["HELLO", "2"]).await;
    assert!(r.starts_with("*14\r\n"), "{r}");
    assert_eq!(c.cmd(&["GET", "nothing"]).await, "$-1\r\n");
}

// ---------------------------------------------------------------- pub/sub

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_mode_in_resp2() {
    let (port, _) = open_server().await;
    let mut p = Conn::connect(port).await;
    let mut s = Conn::connect(port).await;

    // Outside pub/sub mode, the unsubscribe commands just answer.
    assert_eq!(
        s.cmd(&["UNSUBSCRIBE"]).await,
        arr(&[bulk("unsubscribe"), "$-1\r\n".into(), ":0\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["UNSUBSCRIBE", "x"]).await,
        arr(&[bulk("unsubscribe"), "$-1\r\n".into(), ":0\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE"]).await,
        arr(&[bulk("punsubscribe"), "$-1\r\n".into(), ":0\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE", "x*"]).await,
        arr(&[bulk("punsubscribe"), "$-1\r\n".into(), ":0\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["SUNSUBSCRIBE", "x"]).await,
        arr(&[bulk("sunsubscribe"), "$-1\r\n".into(), ":0\r\n".into()])
    );

    assert_eq!(
        s.cmd(&["SUBSCRIBE", "a"]).await,
        arr(&[bulk("subscribe"), bulk("a"), ":1\r\n".into()])
    );
    // Inside it.
    assert_eq!(
        s.cmd(&["SUBSCRIBE", "b"]).await,
        arr(&[bulk("subscribe"), bulk("b"), ":2\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["SUBSCRIBE", "b"]).await,
        arr(&[bulk("subscribe"), bulk("b"), ":2\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PSUBSCRIBE", "p*"]).await,
        arr(&[bulk("psubscribe"), bulk("p*"), ":3\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["SSUBSCRIBE", "sh"]).await,
        arr(&[bulk("ssubscribe"), bulk("sh"), ":1\r\n".into()])
    );
    assert_eq!(s.cmd(&["PING"]).await, arr(&[bulk("pong"), bulk("")]));
    assert_eq!(
        s.cmd(&["PING", "hi"]).await,
        arr(&[bulk("pong"), bulk("hi")])
    );
    let r = s.cmd(&["GET", "a"]).await;
    assert!(r.starts_with("-ERR Can't execute 'get'"), "{r}");
    // Not an array: a protocol error, and the connection goes on.
    s.send_raw(b"+hello\r\n").await;
    assert_eq!(s.reply().await, "-ERR Protocol error: expected array\r\n");

    // CLIENT LIST shows the counts.
    let list = p.cmd(&["CLIENT", "LIST"]).await;
    assert!(list.contains("sub=2 psub=1"), "{list}");

    // Messages of all three kinds.
    assert_eq!(p.cmd(&["PUBLISH", "a", "m1"]).await, ":1\r\n");
    assert_eq!(
        s.reply().await,
        arr(&[bulk("message"), bulk("a"), bulk("m1")])
    );
    assert_eq!(p.cmd(&["PUBLISH", "px", "m2"]).await, ":1\r\n");
    assert_eq!(
        s.reply().await,
        arr(&[bulk("pmessage"), bulk("p*"), bulk("px"), bulk("m2")])
    );
    assert_eq!(p.cmd(&["SPUBLISH", "sh", "m3"]).await, ":1\r\n");
    assert_eq!(
        s.reply().await,
        arr(&[bulk("smessage"), bulk("sh"), bulk("m3")])
    );

    // Unsubscribing, piece by piece.
    assert_eq!(
        s.cmd(&["UNSUBSCRIBE", "zzz"]).await,
        arr(&[bulk("unsubscribe"), "$-1\r\n".into(), ":3\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["UNSUBSCRIBE", "a"]).await,
        arr(&[bulk("unsubscribe"), bulk("a"), ":2\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE", "nope*"]).await,
        arr(&[bulk("punsubscribe"), "$-1\r\n".into(), ":2\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE", "p*"]).await,
        arr(&[bulk("punsubscribe"), bulk("p*"), ":1\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["SUNSUBSCRIBE", "nope"]).await,
        arr(&[bulk("sunsubscribe"), "$-1\r\n".into(), ":1\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["SUNSUBSCRIBE", "sh"]).await,
        arr(&[bulk("sunsubscribe"), bulk("sh"), ":0\r\n".into()])
    );
    // The last channel: out of pub/sub mode, back to normal mode (see
    // `leaving_pubsub_mode_keeps_the_connection`); each way out below
    // starts from a connection of its own.
    assert_eq!(
        s.cmd(&["UNSUBSCRIBE"]).await,
        arr(&[bulk("unsubscribe"), bulk("b"), ":0\r\n".into()])
    );
    no_subscriber_left(&mut p, "b").await;

    // Leaving by SUNSUBSCRIBE and PUNSUBSCRIBE without arguments.
    let mut s = Conn::connect(port).await;
    assert_eq!(
        s.cmd(&["SSUBSCRIBE", "s2"]).await,
        arr(&[bulk("ssubscribe"), bulk("s2"), ":1\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["SUNSUBSCRIBE"]).await,
        arr(&[bulk("sunsubscribe"), bulk("s2"), ":0\r\n".into()])
    );
    let mut s = Conn::connect(port).await;
    assert_eq!(
        s.cmd(&["PSUBSCRIBE", "q*"]).await,
        arr(&[bulk("psubscribe"), bulk("q*"), ":1\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE"]).await,
        arr(&[bulk("punsubscribe"), bulk("q*"), ":0\r\n".into()])
    );
    no_subscriber_left(&mut p, "qx").await;

    // RESET leaves pub/sub mode too.
    let mut s = Conn::connect(port).await;
    s.cmd(&["SUBSCRIBE", "c"]).await;
    assert_eq!(s.cmd(&["RESET"]).await, "+RESET\r\n");
    no_subscriber_left(&mut p, "c").await;

    // A frame that cannot be decoded is answered with an error.
    let mut s = Conn::connect(port).await;
    s.cmd(&["SUBSCRIBE", "d"]).await;
    s.send_raw(b"$abc\r\n").await;
    assert!(s.reply().await.starts_with('-'));
    drop(s);

    // QUIT in pub/sub mode.
    let mut q = Conn::connect(port).await;
    q.cmd(&["SUBSCRIBE", "e"]).await;
    assert_eq!(q.cmd(&["QUIT"]).await, "+OK\r\n");
    assert!(q.closed_within(Duration::from_secs(5)).await);
}

/// Leaving pub/sub mode keeps the connection, in normal mode, as Redis does:
/// by dropping the last subscription of any kind, or by RESET — which also
/// resets the connection itself. Commands pipelined behind SUBSCRIBE are
/// answered in pub/sub mode, not dropped. (SoliKV used to close the
/// connection on the way out, and to lose the pipelined commands.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leaving_pubsub_mode_keeps_the_connection() {
    let (port, _) = open_server().await;
    let mut c = Conn::connect(port).await;
    assert_eq!(c.cmd(&["SET", "x", "1"]).await, "+OK\r\n");

    c.cmd(&["SUBSCRIBE", "a"]).await;
    assert_eq!(
        c.cmd(&["UNSUBSCRIBE"]).await,
        arr(&[bulk("unsubscribe"), bulk("a"), ":0\r\n".into()])
    );
    assert_eq!(c.cmd(&["GET", "x"]).await, "$1\r\n1\r\n");

    c.cmd(&["PSUBSCRIBE", "p*"]).await;
    assert_eq!(
        c.cmd(&["PUNSUBSCRIBE"]).await,
        arr(&[bulk("punsubscribe"), bulk("p*"), ":0\r\n".into()])
    );
    assert_eq!(c.cmd(&["GET", "x"]).await, "$1\r\n1\r\n");

    c.cmd(&["SSUBSCRIBE", "sh"]).await;
    assert_eq!(
        c.cmd(&["SUNSUBSCRIBE"]).await,
        arr(&[bulk("sunsubscribe"), bulk("sh"), ":0\r\n".into()])
    );
    assert_eq!(c.cmd(&["GET", "x"]).await, "$1\r\n1\r\n");

    // RESET leaves pub/sub mode and resets the connection: SELECT undone.
    assert_eq!(c.cmd(&["SELECT", "1"]).await, "+OK\r\n");
    assert_eq!(c.cmd(&["GET", "x"]).await, "$-1\r\n");
    c.cmd(&["SUBSCRIBE", "a"]).await;
    assert_eq!(c.cmd(&["RESET"]).await, "+RESET\r\n");
    assert_eq!(c.cmd(&["GET", "x"]).await, "$1\r\n1\r\n");

    // One write: SUBSCRIBE, then commands that pub/sub mode must see.
    let batch = [
        encode_str(&["SUBSCRIBE", "b"]),
        encode_str(&["SET", "y", "1"]),
        encode_str(&["UNSUBSCRIBE"]),
        encode_str(&["GET", "x"]),
    ]
    .concat();
    c.send_raw(&batch).await;
    assert_eq!(
        c.reply().await,
        arr(&[bulk("subscribe"), bulk("b"), ":1\r\n".into()])
    );
    let r = c.reply().await;
    assert!(r.starts_with("-ERR Can't execute 'set'"), "{r}");
    assert_eq!(
        c.reply().await,
        arr(&[bulk("unsubscribe"), bulk("b"), ":0\r\n".into()])
    );
    assert_eq!(c.reply().await, "$1\r\n1\r\n");
    // The SET was refused, not run.
    assert_eq!(c.cmd(&["GET", "y"]).await, "$-1\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_mode_in_resp3() {
    let (port, _) = open_server().await;
    let mut p = Conn::connect(port).await;
    let mut s = Conn::connect(port).await;
    assert!(s.cmd(&["HELLO", "3"]).await.starts_with('%'));
    assert_eq!(p.cmd(&["SET", "k", "v"]).await, "+OK\r\n");
    assert_eq!(
        s.cmd(&["SUBSCRIBE", "ch"]).await,
        push(&[bulk("subscribe"), bulk("ch"), ":1\r\n".into()])
    );
    // RESP3 lets a subscriber run anything.
    assert_eq!(s.cmd(&["PING"]).await, "+PONG\r\n");
    assert_eq!(s.cmd(&["GET", "k"]).await, bulk("v"));
    assert_eq!(s.cmd(&["GET", "none"]).await, "_\r\n");
    assert_eq!(p.cmd(&["PUBLISH", "ch", "m"]).await, ":1\r\n");
    assert_eq!(
        s.reply().await,
        push(&[bulk("message"), bulk("ch"), bulk("m")])
    );
    assert_eq!(
        s.cmd(&["PSUBSCRIBE", "c*"]).await,
        push(&[bulk("psubscribe"), bulk("c*"), ":2\r\n".into()])
    );
    assert_eq!(p.cmd(&["PUBLISH", "cx", "pm"]).await, ":1\r\n");
    assert_eq!(
        s.reply().await,
        push(&[bulk("pmessage"), bulk("c*"), bulk("cx"), bulk("pm")])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE", "zz*"]).await,
        push(&[bulk("punsubscribe"), "_\r\n".into(), ":2\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["PUNSUBSCRIBE"]).await,
        push(&[bulk("punsubscribe"), bulk("c*"), ":1\r\n".into()])
    );
    assert_eq!(
        s.cmd(&["UNSUBSCRIBE"]).await,
        push(&[bulk("unsubscribe"), bulk("ch"), ":0\r\n".into()])
    );
    no_subscriber_left(&mut p, "ch").await;
}

/// `CLIENT KILL` reaches a subscriber waiting for messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_subscriber_is_disconnected() {
    let (port, _) = open_server().await;
    let mut s = Conn::connect(port).await;
    let id = client_id(&mut s).await;
    s.cmd(&["SUBSCRIBE", "k"]).await;
    let mut admin = Conn::connect(port).await;
    assert_eq!(admin.cmd(&["CLIENT", "KILL", "ID", &id]).await, ":1\r\n");
    assert!(s.closed_within(Duration::from_secs(5)).await);
    no_subscriber_left(&mut admin, "k").await;
}

/// A subscriber whose queue passes the pub/sub hard limit is dropped, as
/// Redis does, instead of buffering without bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscriber_over_the_hard_limit_is_dropped() {
    let (engine, pubsub) = engine();
    engine.set_output_limits("pubsub 64kb 0 0").unwrap();
    let port = start_resp(engine, pubsub, None, ConnLimits::default(), None).await;
    let mut s = Conn::connect(port).await;
    s.cmd(&["SUBSCRIBE", "flood"]).await;
    // It stops reading; the publisher keeps going.
    let mut p = Conn::connect(port).await;
    let payload = "x".repeat(8192);
    let mut batch = Vec::new();
    for _ in 0..200 {
        batch.extend(encode_str(&["PUBLISH", "flood", &payload]));
    }
    let mut dropped = false;
    for _ in 0..20 {
        p.send_raw(&batch).await;
        for _ in 0..200 {
            p.reply().await;
        }
        if p.cmd(&["PUBLISH", "flood", "x"]).await == ":0\r\n" {
            dropped = true;
            break;
        }
    }
    assert!(dropped, "the slow subscriber was never disconnected");
    assert!(s.closed_within(Duration::from_secs(10)).await);
}

/// The soft limit: over it for longer than allowed (0 s here), the
/// subscriber is dropped even though it reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscriber_over_the_soft_limit_is_dropped() {
    let (engine, pubsub) = engine();
    engine.set_output_limits("pubsub 0 1kb 0").unwrap();
    let port = start_resp(engine, pubsub, None, ConnLimits::default(), None).await;
    let mut s = Conn::connect(port).await;
    s.cmd(&["SUBSCRIBE", "soft"]).await;
    let reader = tokio::spawn(async move { s.closed_within(Duration::from_secs(20)).await });
    let mut p = Conn::connect(port).await;
    let payload = "y".repeat(2048);
    let mut batch = Vec::new();
    for _ in 0..300 {
        batch.extend(encode_str(&["PUBLISH", "soft", &payload]));
    }
    let mut dropped = false;
    for _ in 0..30 {
        p.send_raw(&batch).await;
        for _ in 0..300 {
            p.reply().await;
        }
        if p.cmd(&["PUBLISH", "soft", "x"]).await == ":0\r\n" {
            dropped = true;
            break;
        }
    }
    assert!(dropped, "the subscriber was never disconnected");
    assert!(reader.await.unwrap());
}

/// Messages lost to a subscriber (its broadcast queue overran) end its
/// connection: Redis never drops a message silently.
#[tokio::test]
async fn a_lagging_subscriber_is_dropped() {
    let (port, _) = open_server().await;
    let mut s = Conn::connect(port).await;
    s.cmd(&["SUBSCRIBE", "lag"]).await;
    let mut p = Conn::connect(port).await;
    let mut batch = Vec::new();
    for _ in 0..3000 {
        batch.extend(encode_str(&["PUBLISH", "lag", "x"]));
    }
    let mut dropped = false;
    for _ in 0..10 {
        p.send_raw(&batch).await;
        for _ in 0..3000 {
            p.reply().await;
        }
        if p.cmd(&["PUBLISH", "lag", "x"]).await == ":0\r\n" {
            dropped = true;
            break;
        }
    }
    assert!(dropped, "the lagging subscriber was never disconnected");
    assert!(s.closed_within(Duration::from_secs(10)).await);
}

/// More than a megabyte pending from a subscriber that never completes a
/// frame: the connection is closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscriber_flooding_input_is_disconnected() {
    let (port, _) = open_server().await;
    let mut s = Conn::connect(port).await;
    s.cmd(&["SUBSCRIBE", "in"]).await;
    let mut big = b"*2\r\n$4\r\nPING\r\n$2000000\r\n".to_vec();
    big.extend(std::iter::repeat_n(b'z', 1_200_000));
    let _ = s.s.write_all(&big).await;
    assert!(s.closed_within(Duration::from_secs(10)).await);
}

/// Per-channel ACL rules apply to subscriptions made inside pub/sub mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channel_permissions_inside_pubsub_mode() {
    let (port, _) = open_server().await;
    let mut admin = Conn::connect(port).await;
    assert_eq!(
        admin
            .cmd(&[
                "ACL",
                "SETUSER",
                "chan",
                "on",
                ">pw",
                "~*",
                "&news*",
                "+@all",
                "-replconf",
                "-cluster",
                "-migrate",
                "-blpop",
            ])
            .await,
        "+OK\r\n"
    );
    let mut c = Conn::connect(port).await;
    assert_eq!(c.cmd(&["AUTH", "chan", "pw"]).await, "+OK\r\n");
    // Outside pub/sub mode.
    assert!(c.cmd(&["SUBSCRIBE", "secret"]).await.starts_with("-NOPERM"));
    // Commands the connection loop handles itself are checked too.
    assert!(c
        .cmd(&["REPLCONF", "listening-port", "1"])
        .await
        .starts_with("-NOPERM"));
    assert!(c.cmd(&["CLUSTER", "INFO"]).await.starts_with("-NOPERM"));
    assert!(c
        .cmd(&["MIGRATE", "127.0.0.1", "1", "k", "0", "10"])
        .await
        .starts_with("-NOPERM"));
    // A blocking command alone (fast path) and behind SELECT (slow path).
    assert!(c.cmd(&["BLPOP", "q", "0"]).await.starts_with("-NOPERM"));
    c.send_raw(
        &[
            encode_str(&["SELECT", "0"]),
            encode_str(&["BLPOP", "q", "0"]),
        ]
        .concat(),
    )
    .await;
    assert_eq!(c.reply().await, "+OK\r\n");
    assert!(c.reply().await.starts_with("-NOPERM"));

    assert_eq!(
        c.cmd(&["SUBSCRIBE", "news1"]).await,
        arr(&[bulk("subscribe"), bulk("news1"), ":1\r\n".into()])
    );
    assert!(c.cmd(&["SUBSCRIBE", "secret"]).await.starts_with("-NOPERM"));
    assert!(c.cmd(&["PSUBSCRIBE", "sec*"]).await.starts_with("-NOPERM"));
    assert!(c
        .cmd(&["SSUBSCRIBE", "secret"])
        .await
        .starts_with("-NOPERM"));
    assert_eq!(
        c.cmd(&["SUBSCRIBE", "news2"]).await,
        arr(&[bulk("subscribe"), bulk("news2"), ":2\r\n".into()])
    );
}

// ---------------------------------------------------------------- tracking

/// RESP3 invalidation pushes reach a client waiting for input; a RESP2
/// client in pub/sub mode gets them as `__redis__:invalidate` messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tracking_invalidations_are_pushed() {
    let (port, _) = open_server().await;
    let mut t = Conn::connect(port).await;
    t.cmd(&["HELLO", "3"]).await;
    assert_eq!(t.cmd(&["CLIENT", "TRACKING", "ON"]).await, "+OK\r\n");
    assert_eq!(t.cmd(&["GET", "k1"]).await, "_\r\n");
    assert_eq!(t.cmd(&["GET", "k2"]).await, "_\r\n");

    // A RESP2 subscriber as the REDIRECT target of another client.
    let mut sub = Conn::connect(port).await;
    let sub_id = client_id(&mut sub).await;
    sub.cmd(&["SUBSCRIBE", "__redis__:invalidate"]).await;
    let mut r = Conn::connect(port).await;
    assert_eq!(
        r.cmd(&["CLIENT", "TRACKING", "ON", "REDIRECT", &sub_id])
            .await,
        "+OK\r\n"
    );
    assert_eq!(r.cmd(&["GET", "k1"]).await, "$-1\r\n");

    let mut w = Conn::connect(port).await;
    assert_eq!(w.cmd(&["MSET", "k1", "a", "k2", "b"]).await, "+OK\r\n");
    let mut seen = String::new();
    while !(seen.contains(&bulk("k1")) && seen.contains(&bulk("k2"))) {
        let p = t.try_reply(Duration::from_secs(5)).await.expect("a push");
        assert!(p.starts_with(">2\r\n$10\r\ninvalidate\r\n"), "{p}");
        seen.push_str(&p);
    }
    assert_eq!(
        sub.reply().await,
        arr(&[
            bulk("message"),
            bulk("__redis__:invalidate"),
            arr(&[bulk("k1")]),
        ])
    );
    // The tracking client still answers normally.
    assert_eq!(t.cmd(&["GET", "k1"]).await, bulk("a"));
    // A client's own write invalidates what it tracks: the push follows
    // the reply.
    assert_eq!(t.cmd(&["SET", "k1", "mine"]).await, "+OK\r\n");
    assert_eq!(
        t.reply().await,
        push(&[bulk("invalidate"), arr(&[bulk("k1")])])
    );
}

// ---------------------------------------------------------------- replication (master side)

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replconf_and_wait_arguments() {
    let (port, _) = open_server().await;
    let mut c = Conn::connect(port).await;
    assert_eq!(c.cmd(&["REPLCONF", "a"]).await, "-ERR syntax error\r\n");
    assert_eq!(
        c.cmd(&["REPLCONF", "listening-port", "huge"]).await,
        "-ERR value is not an integer or out of range\r\n"
    );
    assert_eq!(
        c.cmd(&["REPLCONF", "bogus", "1"]).await,
        "-ERR Unrecognized REPLCONF option: bogus\r\n"
    );
    assert_eq!(
        c.cmd(&[
            "REPLCONF",
            "ip-address",
            "10.0.0.1",
            "capa",
            "eof",
            "listening-port",
            "7000"
        ])
        .await,
        "+OK\r\n"
    );
    // ACK has no reply: the next one is PING's.
    c.send(&["REPLCONF", "ACK", "5"]).await;
    assert_eq!(c.cmd(&["PING"]).await, "+PONG\r\n");

    assert_eq!(
        c.cmd(&["WAIT", "1"]).await,
        "-ERR wrong number of arguments for 'wait' command\r\n"
    );
    assert_eq!(
        c.cmd(&["WAIT", "0", "-1"]).await,
        "-ERR timeout is negative\r\n"
    );
    assert_eq!(
        c.cmd(&["WAIT", "-1", "0"]).await,
        "-ERR value is out of range, must be positive\r\n"
    );
    assert_eq!(
        c.cmd(&["WAIT", "x", "0"]).await,
        "-ERR value is out of range, must be positive\r\n"
    );
    // Replies already produced go out before WAIT waits.
    c.send_raw(
        &[
            encode_str(&["SET", "w", "1"]),
            encode_str(&["WAIT", "0", "0"]),
        ]
        .concat(),
    )
    .await;
    assert_eq!(c.reply().await, "+OK\r\n");
    assert_eq!(c.reply().await, ":0\r\n");
    assert_eq!(
        c.cmd(&["PSYNC", "only-one"]).await,
        "-ERR wrong number of arguments for 'psync' command\r\n"
    );
}

/// `SYNC` (no `+FULLRESYNC` line) behind a pipelined command, on a shard
/// big enough to be snapshotted in several steps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_sends_a_snapshot_of_every_key() {
    let (engine, pubsub) = engine_with(1);
    for i in 0..3000 {
        engine.execute("SET", &[Bytes::from(format!("key:{i}")), Bytes::from("v")]);
    }
    let port = start_resp(engine, pubsub, None, ConnLimits::default(), None).await;
    let mut r = Conn::connect(port).await;
    r.send_raw(&[encode_str(&["PING"]), encode_str(&["SYNC"])].concat())
        .await;
    assert_eq!(r.line().await, "+PONG");
    let header = r.line().await;
    let len: usize = header
        .strip_prefix('$')
        .unwrap_or_else(|| panic!("{header}"))
        .parse()
        .unwrap();
    let payload = r.read_exact_bytes(len).await;
    let tmp = Tmp::new("sync");
    let path = tmp.path("snap.rdb");
    std::fs::write(&path, &payload).unwrap();
    let mut keys = 0;
    solikv_persist::rdb::load_snapshot_file(&path, |_, db, _, _| {
        assert_eq!(db, 0);
        keys += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(keys, 3000);

    // A replica link ends with CLIENT KILL TYPE replica.
    let mut admin = Conn::connect(port).await;
    assert_eq!(
        admin.cmd(&["CLIENT", "KILL", "TYPE", "replica"]).await,
        ":1\r\n"
    );
    assert!(r.closed_within(Duration::from_secs(5)).await);
}

/// `WAIT n 0` waits for as long as it takes: a replica acknowledging
/// releases it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_without_timeout_returns_on_ack() {
    let (port, _) = open_server().await;
    let mut r = Conn::connect(port).await;
    assert_eq!(
        r.cmd(&["REPLCONF", "listening-port", "6999"]).await,
        "+OK\r\n"
    );
    r.send(&["PSYNC", "?", "-1"]).await;
    let full = r.line().await;
    assert!(full.starts_with("+FULLRESYNC "), "{full}");
    let len: usize = r.line().await[1..].parse().unwrap();
    r.read_exact_bytes(len).await;

    let mut c = Conn::connect(port).await;
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, "+OK\r\n");
    let info = c.cmd(&["INFO", "replication"]).await;
    assert!(info.contains("connected_slaves:1"), "{info}");
    assert!(info.contains("port=6999"), "{info}");
    c.send(&["WAIT", "1", "0"]).await;
    assert!(c.try_reply(SHORT).await.is_none(), "WAIT returned early");
    // An unreadable offset is ignored, a real one counts.
    r.send(&["REPLCONF", "ACK", "abc"]).await;
    assert!(c.try_reply(SHORT).await.is_none(), "WAIT returned early");
    r.send(&["REPLCONF", "ACK", "100000000"]).await;
    assert_eq!(c.reply().await, ":1\r\n");
    drop(r);
}

// ---------------------------------------------------------------- MIGRATE

/// A target that answers `+OK` to every command, closing its first
/// connection after the first batch. Returns its port and the number of
/// connections it accepted.
async fn flaky_target() -> (
    u16,
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::sync::mpsc::Receiver<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (closed_tx, closed_rx) = tokio::sync::mpsc::channel(4);
    let n = accepted.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let nth = n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let closed_tx = closed_tx.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = vec![0u8; 65536];
                loop {
                    let got = match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..got]);
                    let mut replies = Vec::new();
                    while let Some(len) = frame_len(&buf) {
                        buf.drain(..len);
                        replies.extend_from_slice(b"+OK\r\n");
                    }
                    if replies.is_empty() {
                        continue;
                    }
                    let _ = sock.write_all(&replies).await;
                    if nth == 0 {
                        drop(sock);
                        let _ = closed_tx.send(()).await;
                        return;
                    }
                }
            });
        }
    });
    (port, accepted, closed_rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn migrate_moves_keys_and_reports_errors() {
    let (src_port, _) = open_server().await;
    let (teng, tpub) = engine();
    let tport = start_resp(teng, tpub, Some("tpw"), ConnLimits::default(), None).await;
    let tp = tport.to_string();
    let mut c = Conn::connect(src_port).await;
    let mut t = Conn::connect(tport).await;
    assert_eq!(t.cmd(&["AUTH", "tpw"]).await, "+OK\r\n");

    // Arguments.
    assert_eq!(
        c.cmd(&["MIGRATE", "127.0.0.1", &tp, "k", "0"]).await,
        "-ERR wrong number of arguments for 'migrate' command\r\n"
    );
    for args in [
        ["MIGRATE", "127.0.0.1", "port", "k", "0", "100"],
        ["MIGRATE", "127.0.0.1", &tp, "k", "db", "100"],
        ["MIGRATE", "127.0.0.1", &tp, "k", "0", "soon"],
    ] {
        assert_eq!(
            c.cmd(&args).await,
            "-ERR value is not an integer or out of range\r\n"
        );
    }
    assert_eq!(
        c.cmd(&["MIGRATE", "127.0.0.1", &tp, "k", "0", "100", "BOGUS"])
            .await,
        "-ERR syntax error\r\n"
    );
    let r = c
        .cmd(&["MIGRATE", "127.0.0.1", &tp, "k", "0", "100", "KEYS", "a"])
        .await;
    assert!(r.starts_with("-ERR When using MIGRATE KEYS option"), "{r}");
    // Nothing to move. A reply already produced goes out first.
    c.send_raw(
        &[
            encode_str(&["SET", "other", "1"]),
            encode_str(&["MIGRATE", "127.0.0.1", &tp, "absent", "0", "100"]),
        ]
        .concat(),
    )
    .await;
    assert_eq!(c.reply().await, "+OK\r\n");
    assert_eq!(c.reply().await, "+NOKEY\r\n");

    // AUTH, a TTL, the key gone here and there on the target.
    c.cmd(&["SET", "k1", "v1", "PX", "100000"]).await;
    assert_eq!(
        c.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &tp,
            "k1",
            "0",
            "5000",
            "AUTH",
            "tpw"
        ])
        .await,
        "+OK\r\n"
    );
    assert_eq!(c.cmd(&["EXISTS", "k1"]).await, ":0\r\n");
    assert_eq!(t.cmd(&["GET", "k1"]).await, bulk("v1"));
    let ttl: i64 = t.cmd(&["PTTL", "k1"]).await[1..].trim().parse().unwrap();
    assert!(ttl > 0 && ttl <= 100000, "{ttl}");

    // AUTH2 as an ACL user, COPY and REPLACE, several keys, another db.
    assert_eq!(
        t.cmd(&["ACL", "SETUSER", "mig", "on", ">mpw", "~*", "+@all"])
            .await,
        "+OK\r\n"
    );
    c.cmd(&["MSET", "k2", "two", "k3", "three"]).await;
    assert_eq!(
        c.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &tp,
            "",
            "3",
            "5000",
            "COPY",
            "REPLACE",
            "AUTH2",
            "mig",
            "mpw",
            "KEYS",
            "k2",
            "k3",
            "nope"
        ])
        .await,
        "+OK\r\n"
    );
    assert_eq!(c.cmd(&["GET", "k2"]).await, bulk("two"));
    t.cmd(&["SELECT", "3"]).await;
    assert_eq!(
        t.cmd(&["MGET", "k2", "k3"]).await,
        arr(&[bulk("two"), bulk("three")])
    );
    t.cmd(&["SELECT", "0"]).await;

    // The target refuses the credentials.
    c.cmd(&["SET", "k4", "v4"]).await;
    let r = c
        .cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &tp,
            "k4",
            "0",
            "5000",
            "AUTH",
            "wrong",
        ])
        .await;
    assert!(
        r.starts_with("-ERR Target instance replied with error: WRONGPASS"),
        "{r}"
    );
    assert_eq!(c.cmd(&["EXISTS", "k4"]).await, ":1\r\n");
    // The key exists there and REPLACE was not given: it stays here.
    t.cmd(&["SET", "k4", "theirs"]).await;
    let r = c
        .cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &tp,
            "k4",
            "0",
            "5000",
            "AUTH",
            "tpw",
        ])
        .await;
    assert!(
        r.starts_with("-ERR Target instance replied with error: BUSYKEY"),
        "{r}"
    );
    assert_eq!(c.cmd(&["GET", "k4"]).await, bulk("v4"));
    assert_eq!(t.cmd(&["GET", "k4"]).await, bulk("theirs"));

    // Nobody listening.
    let dead = free_port().to_string();
    let r = c
        .cmd(&["MIGRATE", "127.0.0.1", &dead, "k4", "0", "1000"])
        .await;
    assert!(
        r.starts_with("-IOERR error or timeout connecting to the client"),
        "{r}"
    );
    // A target that never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_port = silent.local_addr().unwrap().port().to_string();
    let hold = tokio::spawn(async move {
        let mut socks = Vec::new();
        while let Ok((s, _)) = silent.accept().await {
            socks.push(s);
        }
    });
    let started = Instant::now();
    assert_eq!(
        c.cmd(&["MIGRATE", "127.0.0.1", &silent_port, "k4", "0", "200"])
            .await,
        "-IOERR error or timeout reading to target instance\r\n"
    );
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert_eq!(c.cmd(&["GET", "k4"]).await, bulk("v4"));
    hold.abort();
}

/// A cached connection the target closed meanwhile is replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn migrate_retries_a_stale_cached_connection() {
    let (port, _) = open_server().await;
    let (tport, accepted, mut closed) = flaky_target().await;
    let tp = tport.to_string();
    let mut c = Conn::connect(port).await;
    c.cmd(&["SET", "a", "1"]).await;
    assert_eq!(
        c.cmd(&["MIGRATE", "127.0.0.1", &tp, "a", "0", "5000"])
            .await,
        "+OK\r\n"
    );
    closed.recv().await.unwrap();
    c.cmd(&["SET", "b", "2"]).await;
    assert_eq!(
        c.cmd(&["MIGRATE", "127.0.0.1", &tp, "b", "0", "5000"])
            .await,
        "+OK\r\n"
    );
    assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(c.cmd(&["EXISTS", "a", "b"]).await, ":0\r\n");
}

// ---------------------------------------------------------------- blocking, pauses, scripts

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_commands_flush_and_end_with_the_client() {
    let (port, _) = open_server().await;
    let mut w = Conn::connect(port).await;

    // A reply already produced goes out while the client blocks.
    let mut b = Conn::connect(port).await;
    b.send_raw(
        &[
            encode_str(&["SET", "a", "1"]),
            encode_str(&["BLPOP", "q", "0"]),
        ]
        .concat(),
    )
    .await;
    assert_eq!(b.reply().await, "+OK\r\n");
    assert!(b.try_reply(SHORT).await.is_none());
    assert_eq!(w.cmd(&["RPUSH", "q", "x"]).await, ":1\r\n");
    assert_eq!(b.reply().await, arr(&[bulk("q"), bulk("x")]));

    // The slow path too (SELECT in the batch).
    b.send_raw(
        &[
            encode_str(&["SELECT", "0"]),
            encode_str(&["BLPOP", "q1", "0"]),
        ]
        .concat(),
    )
    .await;
    assert_eq!(b.reply().await, "+OK\r\n");
    assert!(b.try_reply(SHORT).await.is_none());
    assert_eq!(w.cmd(&["RPUSH", "q1", "y"]).await, ":1\r\n");
    assert_eq!(b.reply().await, arr(&[bulk("q1"), bulk("y")]));

    // A client that hangs up stops waiting: the element stays.
    let mut gone = Conn::connect(port).await;
    gone.send(&["BLPOP", "q2", "0"]).await;
    assert!(gone.try_reply(SHORT).await.is_none());
    drop(gone);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(w.cmd(&["RPUSH", "q2", "z"]).await, ":1\r\n");
    assert_eq!(w.cmd(&["LLEN", "q2"]).await, ":1\r\n");

    // CLIENT KILL ends a blocked client.
    let mut k = Conn::connect(port).await;
    let id = client_id(&mut k).await;
    k.send(&["BLPOP", "q3", "0"]).await;
    assert!(k.try_reply(SHORT).await.is_none());
    assert_eq!(w.cmd(&["CLIENT", "KILL", "ID", &id]).await, ":1\r\n");
    assert!(k.closed_within(Duration::from_secs(5)).await);
}

/// `CLIENT PAUSE … WRITE` holds a write in a batch the connection loop
/// handles itself, after sending what was already answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_writes_wait_in_the_slow_path() {
    let (port, _) = open_server().await;
    let mut admin = Conn::connect(port).await;
    let mut c = Conn::connect(port).await;
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "400", "WRITE"]).await,
        "+OK\r\n"
    );
    let started = Instant::now();
    c.send_raw(
        &[
            encode_str(&["PING"]),
            encode_str(&["SELECT", "0"]),
            encode_str(&["SET", "p", "1"]),
        ]
        .concat(),
    )
    .await;
    assert_eq!(c.reply().await, "+PONG\r\n");
    assert_eq!(c.reply().await, "+OK\r\n");
    assert_eq!(c.reply().await, "+OK\r\n");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(c.cmd(&["GET", "p"]).await, bulk("1"));
}

/// A script past `busy-reply-threshold`: commands in the slow path get
/// `-BUSY`, and the REST readiness probe says busy until it is killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn busy_script_gates_the_slow_path_and_readiness() {
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(60));
        eprintln!("WATCHDOG: busy_script_gates_the_slow_path_and_readiness did not finish");
        std::process::exit(3);
    });
    let (engine, pubsub) = engine();
    engine.set_busy_threshold_ms(100);
    let port = start_resp(engine.clone(), pubsub, None, ConnLimits::default(), None).await;
    let rest = start_rest(
        engine,
        solikv_server::rest_server::RestConfig {
            handshake_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    )
    .await;
    let http = reqwest::Client::new();
    let ready = format!("http://127.0.0.1:{rest}/ready");
    let r = http.get(&ready).send().await.unwrap();
    assert_eq!(r.status(), 200);

    let mut runner = Conn::connect(port).await;
    runner.send(&["EVAL", "while true do end", "0"]).await;
    // Until the script has run past the threshold.
    let mut c = Conn::connect(port).await;
    eventually(Duration::from_secs(10), || {
        let http = http.clone();
        let ready = ready.clone();
        async move { http.get(&ready).send().await.unwrap().status() == 503 }
    })
    .await;
    let body: serde_json::Value = http.get(&ready).send().await.unwrap().json().await.unwrap();
    assert_eq!(body["status"], "busy");
    c.send_raw(
        &[
            encode_str(&["PING"]),
            encode_str(&["SELECT", "0"]),
            encode_str(&["GET", "x"]),
        ]
        .concat(),
    )
    .await;
    for _ in 0..3 {
        let r = c.reply().await;
        assert!(r.starts_with("-BUSY Redis is busy running a script"), "{r}");
    }
    let mut killer = Conn::connect(port).await;
    assert_eq!(killer.cmd(&["SCRIPT", "KILL"]).await, "+OK\r\n");
    let r = runner.reply().await;
    assert!(r.starts_with('-') && r.contains("killed"), "{r}");
    let r = http.get(&ready).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(c.cmd(&["PING"]).await, "+PONG\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_only_commands_without_cluster_mode() {
    let (port, _) = open_server().await;
    let mut c = Conn::connect(port).await;
    for cmd in ["ASKING", "READONLY", "READWRITE"] {
        assert_eq!(
            c.cmd(&[cmd]).await,
            "-ERR This instance has cluster support disabled\r\n"
        );
    }
    assert_eq!(
        c.cmd(&["CLUSTER", "INFO"]).await,
        "-ERR This instance has cluster support disabled\r\n"
    );
}

/// Large replies in a slow-path batch go out as they accumulate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_pipelines_flush_as_they_go() {
    let (port, _) = open_server().await;
    let mut c = Conn::connect(port).await;
    let big = "v".repeat(400_000);
    assert_eq!(c.cmd(&["SET", "big", &big]).await, "+OK\r\n");
    let mut batch = encode_str(&["SELECT", "0"]);
    for _ in 0..4 {
        batch.extend(encode_str(&["GET", "big"]));
    }
    c.send_raw(&batch).await;
    assert_eq!(c.reply().await, "+OK\r\n");
    for _ in 0..4 {
        assert_eq!(c.reply().await, bulk(&big));
    }
    // The fast path: a run of reads of one shard, batched.
    let mut batch = Vec::new();
    for _ in 0..4 {
        batch.extend(encode_str(&["GET", "big"]));
    }
    c.send_raw(&batch).await;
    for _ in 0..4 {
        assert_eq!(c.reply().await, bulk(&big));
    }
}

/// `QUIT` and `RESET` outside pub/sub mode; `MONITOR` until `QUIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quit_reset_and_monitor() {
    let (engine, pubsub) = engine();
    let port = start_resp(engine, pubsub, Some("pw"), ConnLimits::default(), None).await;
    let mut c = Conn::connect(port).await;
    assert_eq!(c.cmd(&["AUTH", "pw"]).await, "+OK\r\n");
    assert_eq!(c.cmd(&["SELECT", "2"]).await, "+OK\r\n");
    // RESET goes back to the default user: with a password, that is
    // unauthenticated again.
    assert_eq!(c.cmd(&["RESET"]).await, "+RESET\r\n");
    assert_eq!(
        c.cmd(&["GET", "k"]).await,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(c.cmd(&["QUIT"]).await, "+OK\r\n");
    assert!(c.closed_within(Duration::from_secs(5)).await);

    let mut m = Conn::connect(port).await;
    m.cmd(&["AUTH", "pw"]).await;
    assert_eq!(m.cmd(&["MONITOR"]).await, "+OK\r\n");
    let mut w = Conn::connect(port).await;
    w.cmd(&["AUTH", "pw"]).await;
    assert_eq!(w.cmd(&["SET", "watched", "1"]).await, "+OK\r\n");
    let line = m.reply().await;
    assert!(line.contains("\"set\" \"watched\" \"1\""), "{line}");
    // Anything but QUIT/RESET is ignored; QUIT ends it.
    m.send(&["GET", "x"]).await;
    m.send(&["QUIT"]).await;
    let mut rest = String::new();
    while let Some(r) = m.try_reply(Duration::from_secs(5)).await {
        rest.push_str(&r);
    }
    assert!(rest.ends_with("+OK\r\n"), "{rest}");
}

/// `run` is `run_with_limits` with the default limits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_serves_with_default_limits() {
    let (engine, pubsub) = engine();
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    tokio::spawn(async move {
        solikv_server::resp_server::run(
            &addr,
            engine,
            pubsub,
            Some(Arc::new("pw".into())),
            None,
            None,
        )
        .await
        .unwrap();
    });
    wait_listening(port).await;
    let mut c = Conn::connect(port).await;
    assert_eq!(
        c.cmd(&["GET", "x"]).await,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(c.cmd(&["AUTH", "pw"]).await, "+OK\r\n");
    assert_eq!(c.cmd(&["GET", "x"]).await, "$-1\r\n");
}

// ---------------------------------------------------------------- TLS

/// A peer that opens a socket and never starts the handshake is dropped
/// after the handshake timeout; a client whose certificate names no user
/// starts as any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_handshake_timeout_and_unknown_certificate_user() {
    let tmp = Tmp::new("resp-tls");
    let p = pki(&tmp.0, "n", "nobody-here");
    let tls = solikv_server::tls::Tls::load(&solikv_server::tls::TlsOptions {
        cert: p.cert.clone(),
        key: p.key.clone(),
        ca: Some(p.ca.clone()),
        auth_clients: Some(solikv_server::tls::ClientAuth::Optional),
        replication: false,
        cluster: false,
    })
    .unwrap();
    let (engine, pubsub) = engine();
    let port = start_resp(
        engine,
        pubsub,
        None,
        ConnLimits {
            handshake_timeout: Duration::from_millis(300),
            tls_cert_user: true,
            ..Default::default()
        },
        Some((*tls.server).clone()),
    )
    .await;
    let mut idle = Conn::connect(port).await;
    let started = Instant::now();
    assert!(idle.closed_within(Duration::from_secs(5)).await);
    assert!(started.elapsed() >= Duration::from_millis(200));

    let s = tls_connect(port, p.client(true)).await.unwrap();
    let mut c = Conn::over(s);
    assert_eq!(c.cmd(&["PING"]).await, "+PONG\r\n");
    assert_eq!(c.cmd(&["ACL", "WHOAMI"]).await, bulk("default"));
}

/// Cluster mode, as a connection sees it: database 0 only, the cluster
/// down while no slot is served, `HELLO` saying so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_mode_connection_rules() {
    let (engine, pubsub) = engine();
    let port = free_port();
    let cluster = Arc::new(solikv_cluster::ClusterManager::new(
        "127.0.0.1".into(),
        port,
        free_port(),
        solikv_cluster::ClusterConfig::default(),
    ));
    let addr = format!("127.0.0.1:{port}");
    tokio::spawn(async move {
        solikv_server::resp_server::run_with_limits(
            &addr,
            engine,
            pubsub,
            None,
            Some(cluster),
            None,
            ConnLimits::default(),
        )
        .await
        .unwrap();
    });
    wait_listening(port).await;
    let mut c = Conn::connect(port).await;
    let r = c.cmd(&["GET", "k"]).await;
    assert!(r.starts_with("-CLUSTERDOWN"), "{r}");
    // The same in the slow path, and for shard channels.
    c.send_raw(&[encode_str(&["SELECT", "0"]), encode_str(&["GET", "k"])].concat())
        .await;
    assert_eq!(c.reply().await, "+OK\r\n");
    assert!(c.reply().await.starts_with("-CLUSTERDOWN"));
    assert!(c
        .cmd(&["SSUBSCRIBE", "ch"])
        .await
        .starts_with("-CLUSTERDOWN"));
    assert_eq!(
        c.cmd(&["SELECT", "1"]).await,
        "-ERR SELECT is not allowed in cluster mode\r\n"
    );
    assert_eq!(c.cmd(&["SELECT", "0"]).await, "+OK\r\n");
    for cmd in ["ASKING", "READONLY", "READWRITE"] {
        assert_eq!(c.cmd(&[cmd]).await, "+OK\r\n");
    }
    let r = c.cmd(&["HELLO", "3"]).await;
    assert!(r.contains(&bulk("cluster")), "{r}");
    let r = c.cmd(&["CLUSTER", "INFO"]).await;
    assert!(r.contains("cluster_state:fail"), "{r}");
    // Keyless commands are served.
    assert_eq!(c.cmd(&["PING"]).await, "+PONG\r\n");
}
