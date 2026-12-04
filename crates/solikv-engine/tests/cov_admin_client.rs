//! `CLIENT TRACKING`/`CACHING`/`GETREDIR`/`TRACKINGINFO`, invalidation
//! delivery, `CLIENT REPLY`, connection info and `WATCH` against flushes.

mod cov_util;

use bytes::Bytes;
use cov_util::*;
use solikv_core::CommandResponse;
use solikv_engine::tracking::Push;
use solikv_engine::{CommandEngine, Session};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

fn session(e: &CommandEngine) -> Session {
    e.new_session("127.0.0.1:6000".into(), "127.0.0.1:6379".into())
}

/// A session whose out-of-band pushes land in the returned receiver.
fn listening(e: &CommandEngine) -> (Session, UnboundedReceiver<Push>) {
    let s = session(e);
    let (tx, rx) = unbounded_channel();
    s.info.set_push(tx);
    (s, rx)
}

/// Every key invalidated so far (`None` for a flush).
fn drain(rx: &mut UnboundedReceiver<Push>) -> Vec<Option<Vec<String>>> {
    let mut out = Vec::new();
    while let Ok(Push::Invalidate(keys)) = rx.try_recv() {
        out.push(keys.map(|ks| {
            ks.iter()
                .map(|k| String::from_utf8_lossy(k).to_string())
                .collect()
        }));
    }
    out
}

fn info_flags(r: &CommandResponse) -> Vec<String> {
    strings(field(r, "flags"))
}

#[test]
fn tracking_option_errors() {
    let e = engine();
    let mut s = session(&e);
    let mut t = |args: &[&str]| {
        let mut v = vec!["CLIENT", "TRACKING"];
        v.extend_from_slice(args);
        run_s(&e, &mut s, &v)
    };
    assert!(err(&t(&[])).contains("wrong number"));
    assert!(err(&t(&["maybe"])).contains("syntax"));
    assert!(err(&t(&["ON", "BOGUS"])).contains("syntax"));
    assert_eq!(err(&t(&["ON", "REDIRECT", "abc"])), "ERR Invalid client ID");
    assert!(err(&t(&["ON", "PREFIX", "a"])).contains("PREFIX option requires BCAST"));
    assert!(err(&t(&["ON", "OPTIN", "OPTOUT"])).contains("both OPTIN and OPTOUT"));
    assert!(err(&t(&["ON", "BCAST", "OPTIN"])).contains("not compatible with BCAST"));
    assert!(err(&t(&["ON", "BCAST", "OPTOUT"])).contains("not compatible with BCAST"));
    assert!(err(&t(&["ON", "REDIRECT", "987654"])).contains("does not exist"));
    // Still off after all that.
    assert_eq!(int(&run_s(&e, &mut s, &["CLIENT", "GETREDIR"])), -1);
}

#[test]
fn tracking_info_reflects_the_mode() {
    let e = engine();
    let mut s = session(&e);
    let info = run_s(&e, &mut s, &["CLIENT", "TRACKINGINFO"]);
    assert_eq!(info_flags(&info), ["off"]);
    assert_eq!(int(field(&info, "redirect")), -1);
    assert!(arr(field(&info, "prefixes")).is_empty());

    assert_ok(&run_s(
        &e,
        &mut s,
        &[
            "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "a:", "PREFIX", "b:", "NOLOOP",
        ],
    ));
    assert_eq!(e.tracking().tracking_clients(), 1);
    let info = run_s(&e, &mut s, &["CLIENT", "TRACKINGINFO"]);
    assert_eq!(info_flags(&info), ["on", "bcast", "noloop"]);
    assert_eq!(int(field(&info, "redirect")), 0);
    assert_eq!(strings(field(&info, "prefixes")), ["a:", "b:"]);
    assert_eq!(int(&run_s(&e, &mut s, &["CLIENT", "GETREDIR"])), 0);
    // BCAST cannot be switched while on.
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "TRACKING", "ON"])).contains("switch BCAST"));
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "TRACKING", "OFF"]));
    assert_eq!(e.tracking().tracking_clients(), 0);
    // Off twice is fine.
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "TRACKING", "OFF"]));

    // OPTIN with CACHING YES, then re-enabled as OPTOUT with CACHING NO.
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "TRACKING", "ON", "OPTIN"]));
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "CACHING", "NO"])).contains("OPTOUT mode"));
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "CACHING", "YES"]));
    let info = run_s(&e, &mut s, &["CLIENT", "TRACKINGINFO"]);
    assert_eq!(info_flags(&info), ["on", "optin", "caching-yes"]);
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "TRACKING", "ON", "OPTOUT"]));
    assert_eq!(e.tracking().tracking_clients(), 1);
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "CACHING", "YES"])).contains("OPTIN mode"));
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "CACHING", "no"]));
    let info = run_s(&e, &mut s, &["CLIENT", "TRACKINGINFO"]);
    assert_eq!(info_flags(&info), ["on", "optout", "caching-no"]);
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "CACHING", "MAYBE"])).contains("syntax"));
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "CACHING"])).contains("wrong number"));

    assert_ok(&run_s(&e, &mut s, &["CLIENT", "TRACKING", "OFF"]));
    let m = err(&run_s(&e, &mut s, &["CLIENT", "CACHING", "YES"]));
    assert!(
        m.contains("only when the client is in tracking mode"),
        "{m}"
    );
}

#[test]
fn default_mode_invalidates_what_was_read_once() {
    let e = engine();
    let (mut reader, mut rx) = listening(&e);
    let mut writer = session(&e);
    assert_ok(&run_s(&e, &mut reader, &["CLIENT", "TRACKING", "ON"]));
    run_s(&e, &mut writer, &["SET", "k1", "a"]);
    assert!(drain(&mut rx).is_empty(), "nothing was read yet");

    run_s(&e, &mut reader, &["GET", "k1"]);
    run_s(&e, &mut reader, &["MGET", "k2", "k3"]);
    assert_eq!(e.tracking().tracked_keys(), 3);
    run_s(&e, &mut writer, &["SET", "k1", "b"]);
    assert_eq!(drain(&mut rx), [Some(vec!["k1".to_string()])]);
    // Told once: the next write needs a new read.
    run_s(&e, &mut writer, &["SET", "k1", "c"]);
    assert!(drain(&mut rx).is_empty());
    // A flush tells everyone to drop everything.
    run_s(&e, &mut writer, &["FLUSHALL"]);
    assert_eq!(drain(&mut rx), [None]);
}

#[test]
fn redirect_and_optin_tracking() {
    let e = engine();
    let (target, mut rx) = listening(&e);
    let mut reader = session(&e);
    let mut writer = session(&e);
    let id = target.info.id.to_string();
    assert_ok(&run_s(
        &e,
        &mut reader,
        &["CLIENT", "TRACKING", "ON", "REDIRECT", &id, "OPTIN"],
    ));
    assert_eq!(
        int(&run_s(&e, &mut reader, &["CLIENT", "GETREDIR"])),
        target.info.id as i64
    );
    let info = run_s(&e, &mut reader, &["CLIENT", "TRACKINGINFO"]);
    assert_eq!(int(field(&info, "redirect")), target.info.id as i64);
    assert!(reader.info.describe().contains(&format!("redir={id}")));

    // OPTIN: only reads right after CACHING YES are tracked.
    run_s(&e, &mut reader, &["GET", "plain"]);
    assert_ok(&run_s(&e, &mut reader, &["CLIENT", "CACHING", "YES"]));
    run_s(&e, &mut reader, &["GET", "cached"]);
    run_s(&e, &mut writer, &["MSET", "plain", "1", "cached", "2"]);
    assert_eq!(drain(&mut rx), [Some(vec!["cached".to_string()])]);
}

#[test]
fn bcast_noloop_skips_the_clients_own_writes() {
    let e = engine();
    let (mut me, mut rx) = listening(&e);
    let mut other = session(&e);
    assert_ok(&run_s(
        &e,
        &mut me,
        &[
            "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "user:", "NOLOOP",
        ],
    ));
    run_s(&e, &mut me, &["SET", "user:1", "mine"]);
    run_s(&e, &mut other, &["SET", "item:1", "x"]);
    assert!(drain(&mut rx).is_empty());
    run_s(&e, &mut other, &["SET", "user:2", "theirs"]);
    assert_eq!(drain(&mut rx), [Some(vec!["user:2".to_string()])]);
    // A dropped connection stops tracking.
    drop(me);
    assert_eq!(e.tracking().tracking_clients(), 0);
}

#[test]
fn tracking_table_limit_evicts_and_invalidates() {
    let e = engine();
    assert_ok(&run(&e, &["CONFIG", "SET", "tracking-table-max-keys", "2"]));
    let (mut reader, mut rx) = listening(&e);
    assert_ok(&run_s(&e, &mut reader, &["CLIENT", "TRACKING", "ON"]));
    run_s(&e, &mut reader, &["MGET", "a", "b", "c"]);
    assert_eq!(e.tracking().tracked_keys(), 2);
    let got = drain(&mut rx);
    assert_eq!(got.len(), 1, "{got:?}");
    let evicted = got[0].as_ref().unwrap();
    assert_eq!(evicted.len(), 1);
    assert!(["a", "b", "c"].contains(&evicted[0].as_str()));
    // Removing on the engine's own (expiry) also invalidates: a direct call.
    e.tracking().invalidate(&[], 0);
    e.tracking().remember(1, 1, false, &[]);
    assert_eq!(e.tracking().tracked_keys(), 2);
}

#[test]
fn client_reply_off_and_skip() {
    let e = engine();
    let mut s = session(&e);
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "REPLY"])).contains("wrong number"));
    assert!(err(&run_s(&e, &mut s, &["CLIENT", "REPLY", "LOUD"])).contains("syntax"));
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "REPLY", "SKIP"]));
    assert!(!s.reply_allowed(), "the SKIP itself is not answered");
    run_s(&e, &mut s, &["PING"]);
    assert!(!s.reply_allowed(), "the next command is skipped");
    run_s(&e, &mut s, &["PING"]);
    assert!(s.reply_allowed());

    assert_ok(&run_s(&e, &mut s, &["CLIENT", "REPLY", "OFF"]));
    assert!(!s.reply_allowed());
    run_s(&e, &mut s, &["PING"]);
    assert!(!s.reply_allowed());
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "REPLY", "ON"]));
    assert!(s.reply_allowed());
}

#[test]
fn client_info_flags_and_type() {
    let e = engine();
    let mut s = session(&e);
    assert_eq!(s.info.client_type(), "normal");
    assert!(s.info.age_secs() < 60);
    assert!(s.info.describe().contains("flags=N"));
    assert_ok(&run_s(&e, &mut s, &["MULTI"]));
    let d = s.info.describe();
    assert!(d.contains("flags=x ") && d.contains("multi=0"), "{d}");
    assert!(matches!(
        run_s(&e, &mut s, &["SET", "a", "1"]),
        CommandResponse::Queued
    ));
    assert!(s.info.describe().contains("multi=1"));
    assert_ok(&run_s(&e, &mut s, &["DISCARD"]));

    s.info.subs.store(1, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(s.info.client_type(), "pubsub");
    s.info.set_no_touch(true);
    assert!(s.info.describe().contains("flags=PT "));
    assert!(s.info.no_touch());

    // A client without a push channel just does not get pushes.
    e.clients().push(s.info.id, Push::Invalidate(None));
    assert!(!s.info.is_killed());
    s.info.kill_now();
    assert!(s.info.is_killed());
}

#[test]
fn watch_is_broken_by_flushes() {
    let e = engine();
    let mut s = session(&e);
    let mut other = session(&e);
    for flush in [&["FLUSHDB"][..], &["FLUSHALL"][..]] {
        assert_ok(&run_s(&e, &mut s, &["SET", "w", "0"]));
        assert_ok(&run_s(&e, &mut s, &["WATCH", "w"]));
        // Watching twice is harmless.
        assert_ok(&run_s(&e, &mut s, &["WATCH", "w"]));
        assert_ok(&run_s(&e, &mut other, flush));
        assert_ok(&run_s(&e, &mut s, &["MULTI"]));
        run_s(&e, &mut s, &["SET", "w", "1"]);
        assert!(
            matches!(run_s(&e, &mut s, &["EXEC"]), CommandResponse::Nil),
            "{flush:?} must abort the transaction"
        );
    }
    // FLUSHDB of another database leaves the watch alone.
    assert_ok(&run_s(&e, &mut s, &["SET", "w", "0"]));
    assert_ok(&run_s(&e, &mut s, &["WATCH", "w"]));
    assert_ok(&run_s(&e, &mut other, &["SELECT", "5"]));
    assert_ok(&run_s(&e, &mut other, &["FLUSHDB"]));
    assert_ok(&run_s(&e, &mut s, &["MULTI"]));
    run_s(&e, &mut s, &["SET", "w", "2"]);
    let r = run_s(&e, &mut s, &["EXEC"]);
    assert_eq!(arr(&r).len(), 1, "{r:?}");
    assert_eq!(text(&e.execute("GET", &[Bytes::from("w")])), "2");
    // UNWATCH with nothing watched.
    assert_ok(&run_s(&e, &mut s, &["UNWATCH"]));
}
