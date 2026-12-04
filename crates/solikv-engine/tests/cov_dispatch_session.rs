//! Connection-level commands through `CommandEngine::execute_session`
//! (MULTI/EXEC, WATCH, RESET, CLIENT, ACL checks, tracking), blocking
//! commands through `block_start`, and the RESP3 / JSON / command-table
//! helpers.

mod cov_dispatch_util;
use bytes::Bytes;
use cov_dispatch_util::*;
use solikv_engine::{BlockStart, CommandEngine, Session};

fn sess(e: &CommandEngine) -> Session {
    e.new_session("127.0.0.1:5000".into(), "127.0.0.1:6379".into())
}

fn s(e: &CommandEngine, session: &mut Session, line: &str) -> R {
    let mut it = line.split_whitespace();
    let name = it.next().unwrap().to_ascii_uppercase();
    let a: Vec<Bytes> = it.map(b).collect();
    e.execute_session(session, &name, &a)
}

fn queued(r: &R) -> bool {
    matches!(r, R::Queued) || matches!(r, R::SimpleString(b) if &b[..] == b"QUEUED")
}

#[test]
fn transaction_commands() {
    let e = engine();
    let mut c = sess(&e);
    assert_arity(&s(&e, &mut c, "SELECT 1 2"), "select");
    assert_arity(&s(&e, &mut c, "MULTI now"), "multi");
    assert_arity(&s(&e, &mut c, "WATCH"), "watch");
    assert_eq!(err(&s(&e, &mut c, "DISCARD")), "ERR DISCARD without MULTI");
    assert_ok(&s(&e, &mut c, "MULTI"));
    assert!(queued(&s(&e, &mut c, "SET a 1")));
    assert_ok(&s(&e, &mut c, "DISCARD"));
    assert!(is_nil(&s(&e, &mut c, "GET a")));

    // A pub/sub command cannot be queued: the transaction is aborted.
    assert_ok(&s(&e, &mut c, "MULTI"));
    assert_eq!(
        err(&s(&e, &mut c, "SUBSCRIBE ch")),
        "ERR Command not allowed inside a transaction: 'subscribe'"
    );
    assert_err(&s(&e, &mut c, "EXEC"), "EXECABORT");

    // A transaction that needs every shard (a script, a keyless command),
    // with SELECT and CLIENT inside it.
    assert_ok(&s(&e, &mut c, "MULTI"));
    for line in [
        "SET k v",
        "PING",
        "EVAL return(1) 0",
        "DBSIZE",
        "SELECT 1",
        "SET k other",
        "SELECT 99",
        "CLIENT SETNAME inmulti",
    ] {
        assert!(queued(&s(&e, &mut c, line)), "{line}");
    }
    let r = arr(&s(&e, &mut c, "EXEC"));
    assert_ok(&r[0]);
    assert_eq!(bulk(&r[1]), "PONG");
    assert_eq!(int(&r[2]), 1);
    assert_eq!(int(&r[3]), 1);
    assert_ok(&r[4]);
    assert_ok(&r[5]);
    assert_eq!(err(&r[6]), "ERR DB index is out of range");
    assert_ok(&r[7]);
    assert_eq!(c.db, 1);
    assert_eq!(bulk(&s(&e, &mut c, "GET k")), "other");
    assert_eq!(bulk(&s(&e, &mut c, "CLIENT GETNAME")), "inmulti");

    // RESET: back to db 0, no name, RESP2, no transaction.
    assert_ok(&s(&e, &mut c, "MULTI"));
    assert_eq!(bulk(&s(&e, &mut c, "RESET")), "RESET");
    assert_eq!(c.db, 0);
    assert!(!c.in_multi());
    assert!(is_nil(&s(&e, &mut c, "CLIENT GETNAME")));
    assert_eq!(bulk(&s(&e, &mut c, "GET k")), "v");
}

#[test]
fn resp3_replies_inside_exec() {
    let e = engine();
    let mut c = sess(&e);
    c.set_resp(3);
    s(&e, &mut c, "HSET h f v");
    assert_ok(&s(&e, &mut c, "MULTI"));
    assert!(queued(&s(&e, &mut c, "HGETALL h")));
    let r = arr(&s(&e, &mut c, "EXEC"));
    assert!(matches!(&r[0], R::Map(p) if p.len() == 1), "{:?}", r[0]);
}

#[test]
fn watched_keys_and_whole_db_moves() {
    let e = engine();
    let mut c = sess(&e);
    let mut other = sess(&e);
    s(&e, &mut c, "SET k v");
    assert_ok(&s(&e, &mut c, "WATCH k"));
    assert_ok(&s(&e, &mut other, "SWAPDB 0 1"));
    assert_ok(&s(&e, &mut c, "MULTI"));
    s(&e, &mut c, "SET k mine");
    assert!(
        is_nil(&s(&e, &mut c, "EXEC")),
        "SWAPDB touches watched keys"
    );

    s(&e, &mut c, "SET m v");
    assert_ok(&s(&e, &mut c, "WATCH m"));
    assert_eq!(int(&s(&e, &mut other, "MOVE m 1")), 1);
    assert_ok(&s(&e, &mut c, "MULTI"));
    s(&e, &mut c, "SET m mine");
    assert!(is_nil(&s(&e, &mut c, "EXEC")), "MOVE touches watched keys");
}

#[test]
fn client_subcommands() {
    let e = engine();
    let mut c = sess(&e);
    let mut other = sess(&e);
    let other_id = other.info.id;
    assert_arity(&e.execute_session(&mut c, "CLIENT", &[]), "client");
    assert_arity(&s(&e, &mut c, "CLIENT UNBLOCK 1 2 3"), "client|unblock");
    assert_not_int(&s(&e, &mut c, "CLIENT UNBLOCK x"));
    assert_eq!(
        err(&s(&e, &mut c, "CLIENT UNBLOCK 1 LATER")),
        "ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"
    );
    assert_eq!(int(&s(&e, &mut c, "CLIENT UNBLOCK 12345 ERROR")), 0);
    assert_arity(&s(&e, &mut c, "CLIENT SETNAME"), "client|setname");
    assert_err(
        &e.execute_session(&mut c, "CLIENT", &[b("SETNAME"), b("a b")]),
        "ERR Client names cannot contain spaces",
    );
    assert!(is_nil(&s(&e, &mut c, "CLIENT GETNAME")));
    assert_arity(&s(&e, &mut c, "CLIENT SETINFO lib-name"), "client|setinfo");
    assert_err(
        &s(&e, &mut c, "CLIENT SETINFO lib-color red"),
        "ERR Unrecognized option",
    );

    // LIST, filtered by ID.
    let list = bulk(&s(&e, &mut c, &format!("CLIENT LIST ID {other_id}")));
    assert_eq!(list.lines().count(), 1);
    assert!(list.contains(&format!("id={other_id} ")), "{list}");
    assert_eq!(
        err(&s(&e, &mut c, "CLIENT LIST ID x")),
        "ERR Invalid client ID"
    );
    assert_syntax(&s(&e, &mut c, "CLIENT LIST BOGUS"));
    assert_eq!(
        bulk(&s(&e, &mut c, "CLIENT LIST TYPE pubsub")),
        "",
        "nobody subscribed"
    );

    // REPLY modes.
    assert_arity(&s(&e, &mut c, "CLIENT REPLY"), "client|reply");
    assert_syntax(&s(&e, &mut c, "CLIENT REPLY MAYBE"));
    assert_ok(&s(&e, &mut c, "CLIENT REPLY SKIP"));
    assert!(!c.reply_allowed(), "SKIP suppresses its own reply");
    assert!(!c.reply_allowed(), "and the next command's");
    assert!(c.reply_allowed(), "but not the one after");
    assert_ok(&s(&e, &mut c, "CLIENT REPLY OFF"));
    assert!(!c.reply_allowed());
    assert_ok(&s(&e, &mut c, "CLIENT REPLY ON"));
    assert!(c.reply_allowed());

    assert_syntax(&s(&e, &mut c, "CLIENT NO-EVICT MAYBE"));
    assert_arity(&s(&e, &mut c, "CLIENT PAUSE 1 ALL x"), "client|pause");
    assert_syntax(&s(&e, &mut c, "CLIENT PAUSE 1 SOME"));
    assert_ok(&s(&e, &mut c, "CLIENT PAUSE 1"));
    assert_arity(&s(&e, &mut c, "CLIENT UNPAUSE now"), "client|unpause");
    assert_ok(&s(&e, &mut c, "CLIENT UNPAUSE"));
    let help = strs(&s(&e, &mut c, "CLIENT HELP"));
    assert!(help[0].starts_with("CLIENT <subcommand>"));
    assert_eq!(
        err(&s(&e, &mut c, "CLIENT BOGUS")),
        "ERR unknown subcommand 'bogus'. Try CLIENT HELP."
    );

    // KILL, old form and filters.
    assert_eq!(
        err(&s(&e, &mut c, "CLIENT KILL 10.0.0.1:1")),
        "ERR No such client"
    );
    assert_syntax(&s(&e, &mut c, "CLIENT KILL ID 1 SKIPME"));
    assert_eq!(
        err(&s(&e, &mut c, "CLIENT KILL ID x")),
        "ERR client-id should be greater than 0"
    );
    assert_syntax(&s(&e, &mut c, "CLIENT KILL SKIPME maybe"));
    assert_eq!(
        err(&s(&e, &mut c, "CLIENT KILL TYPE robot")),
        "ERR Unknown client type 'robot'"
    );
    assert_not_int(&s(&e, &mut c, "CLIENT KILL MAXAGE x"));
    assert_syntax(&s(&e, &mut c, "CLIENT KILL COLOR red"));
    assert_eq!(int(&s(&e, &mut c, "CLIENT KILL USER nobody")), 0);
    assert_eq!(int(&s(&e, &mut c, "CLIENT KILL TYPE pubsub MAXAGE 0")), 0);
    assert_eq!(
        int(&s(
            &e,
            &mut c,
            &format!("CLIENT KILL ID {other_id} SKIPME no")
        )),
        1
    );
    assert!(other.info.is_killed());
    // Old form, by address (another client from a distinct address).
    let mut third = e.new_session("10.1.2.3:4444".into(), "127.0.0.1:6379".into());
    assert_ok(&s(&e, &mut c, "CLIENT KILL 10.1.2.3:4444"));
    assert!(third.info.is_killed());
    let _ = s(&e, &mut third, "PING");
    let _ = s(&e, &mut other, "PING");
}

#[test]
fn acl_checks_on_a_session() {
    let e = engine();
    let mut c = sess(&e);
    assert_ok(&s(
        &e,
        &mut c,
        "ACL SETUSER alice on nopass ~* +get +multi +exec +eval +client",
    ));
    let alice = e.acl().user("alice").unwrap();
    c.set_user(alice, e.acl().version());

    assert!(e.acl_gate(&mut c, "GET", &[b("k")]).is_none());
    let denied = e.acl_gate(&mut c, "BLPOP", &[b("k"), b("0")]).unwrap();
    assert_err(&denied, "NOPERM");
    // Inside MULTI a refused command aborts the transaction.
    assert_ok(&s(&e, &mut c, "MULTI"));
    assert_err(&s(&e, &mut c, "SET k v"), "NOPERM");
    assert_err(&s(&e, &mut c, "EXEC"), "EXECABORT");
    // A script's own calls are checked too.
    let r = e.execute_session(
        &mut c,
        "EVAL",
        &[b("return redis.call('set','k','v')"), b("0")],
    );
    assert!(err(&r).contains("NOPERM"), "{r:?}");
    assert!(is_nil(&s(&e, &mut c, "GET k")));

    // A rule change is picked up at the next command.
    e.execute("ACL", &args(&["SETUSER", "alice", "+set"]));
    assert!(e.acl_gate(&mut c, "SET", &[b("k"), b("v")]).is_none());
    assert_ok(&s(&e, &mut c, "SET k v"));
    // A deleted user's connection is closed.
    e.execute("ACL", &args(&["DELUSER", "alice"]));
    let _ = e.acl_gate(&mut c, "GET", &[b("k")]);
    assert!(c.info.is_killed());
}

#[test]
fn tracking_modes_decide_what_is_remembered() {
    let e = engine();
    let mut writer = sess(&e);
    let track = |mode: &str| {
        let mut c = sess(&e);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        c.info.set_push(tx);
        assert_ok(&e.execute_session(&mut c, "CLIENT", &args(&["TRACKING", "ON", mode])));
        (c, rx)
    };
    run(&e, "MSET a 1 b 2 c 3");

    // OPTIN: only reads after CACHING YES are tracked.
    let (mut optin, mut optin_rx) = track("OPTIN");
    s(&e, &mut optin, "GET a");
    assert_ok(&s(&e, &mut optin, "CLIENT CACHING YES"));
    s(&e, &mut optin, "GET b");
    // OPTOUT: everything but reads after CACHING NO.
    let (mut optout, mut optout_rx) = track("OPTOUT");
    s(&e, &mut optout, "GET a");
    assert_ok(&s(&e, &mut optout, "CLIENT CACHING NO"));
    s(&e, &mut optout, "GET c");
    // BCAST: keys are not remembered per client; every write is announced.
    let (mut bcast, mut bcast_rx) = track("BCAST");
    s(&e, &mut bcast, "GET a");

    s(&e, &mut writer, "SET b x");
    s(&e, &mut writer, "SET c x");
    let invalidated = |rx: &mut tokio::sync::mpsc::UnboundedReceiver<_>| {
        let mut keys = Vec::new();
        while let Ok(solikv_engine::tracking::Push::Invalidate(Some(k))) = rx.try_recv() {
            keys.extend(k.iter().map(|k| String::from_utf8_lossy(k).to_string()));
        }
        keys
    };
    assert_eq!(invalidated(&mut optin_rx), ["b"]);
    assert!(invalidated(&mut optout_rx).is_empty());
    s(&e, &mut writer, "SET a x");
    assert_eq!(invalidated(&mut optout_rx), ["a"]);
    let mut seen = invalidated(&mut bcast_rx);
    seen.sort();
    assert_eq!(seen, ["a", "b", "c"]);
}

#[tokio::test]
async fn blocking_commands_through_block_start() {
    let e = engine();
    let mut c1 = sess(&e);
    let mut c2 = sess(&e);
    let mut c3 = sess(&e);

    // Not a blocking form: run at once.
    match e.block_start(&mut c1, "XREAD", &args(&["STREAMS", "s", "0"])) {
        BlockStart::Done(r) => assert!(is_nil(&r)),
        BlockStart::Wait(_) => panic!("XREAD without BLOCK waited"),
    }
    // XREAD BLOCK on `$` of a stream that does not exist yet.
    let BlockStart::Wait(xr) = e.block_start(
        &mut c1,
        "XREAD",
        &args(&["BLOCK", "0", "STREAMS", "s", "$"]),
    ) else {
        panic!("XREAD BLOCK $ should wait")
    };
    run(&e, "XADD s 1-0 f v");
    let r = arr(&xr.wait().await);
    assert_eq!(bulk(&arr(&r[0])[0]), "s");

    // Three clients wait on one list; one push serves only the first.
    let wait = |c: &mut Session| match e.block_start(c, "BLPOP", &args(&["l", "0"])) {
        BlockStart::Wait(w) => w,
        BlockStart::Done(r) => panic!("BLPOP served at once: {r:?}"),
    };
    let w1 = wait(&mut c1);
    let w2 = wait(&mut c2);
    let w3 = wait(&mut c3);
    run(&e, "RPUSH l only");
    assert_eq!(strs(&w1.wait().await), ["l", "only"]);
    run(&e, "RPUSH l second");
    assert_eq!(strs(&w2.wait().await), ["l", "second"]);
    assert_ok(&run(&e, "SET unrelated x"));
    drop(w3);

    // In a transaction (or a script) a blocking command answers at once.
    assert!(is_nil(&run(&e, "BLPOP nothing 0")));
    assert_err(&run(&e, "BLPOP nothing x"), "ERR");
}

#[test]
fn resp3_shapes() {
    use solikv_engine::resp3::shape;
    let e = engine();
    run(&e, "ZADD z 1 a 2 b");
    run(&e, "HSET h f v");
    run(&e, "XADD s 1-0 f v");
    run(&e, "XGROUP CREATE s g 0");

    let r = shape("ZPOPMIN", &args(&["z"]), run(&e, "ZPOPMIN z"));
    let v = arr(&r);
    assert_eq!(bulk(&v[0]), "a");
    assert!(matches!(v[1], R::Double(d) if d == 1.0));
    let r = shape("ZPOPMAX", &args(&["z", "5"]), run(&e, "ZPOPMAX z 5"));
    assert!(matches!(&r, R::Pairs(p) if p.len() == 1), "{r:?}");
    let r = shape(
        "BZPOPMIN",
        &[],
        R::Array(vec![
            R::BulkString(b("z")),
            R::BulkString(b("m")),
            R::BulkString(b("3.5")),
        ]),
    );
    assert!(matches!(&arr(&r)[2], R::Double(d) if *d == 3.5));
    // ZMPOP/BZMPOP: `[key, [member, score, …]]` becomes `[key, pairs]`.
    let flat = R::Array(vec![
        R::BulkString(b("z")),
        R::Array(vec![
            R::BulkString(b("a")),
            R::BulkString(b("1")),
            R::BulkString(b("b")),
            R::BulkString(b("2")),
        ]),
    ]);
    let r = shape("BZMPOP", &[], flat);
    assert!(
        matches!(&arr(&r)[1], R::Pairs(p) if p.len() == 2 && matches!(p[1].1, R::Double(d) if d == 2.0)),
        "{r:?}"
    );
    let r = shape(
        "ZMSCORE",
        &[],
        R::Array(vec![R::BulkString(b("-inf")), R::Nil]),
    );
    assert!(matches!(&arr(&r)[0], R::Double(d) if *d == f64::NEG_INFINITY));
    // A score that is not a number stays a bulk string.
    assert!(matches!(
        shape("ZSCORE", &[], R::BulkString(b("nan?"))),
        R::BulkString(_)
    ));
    let r = shape(
        "ZADD",
        &args(&["z", "INCR", "1", "a"]),
        R::BulkString(b("+inf")),
    );
    assert!(matches!(r, R::Double(d) if d == f64::INFINITY));

    let r = shape(
        "HRANDFIELD",
        &args(&["h", "1", "WITHVALUES"]),
        run(&e, "HRANDFIELD h 1 WITHVALUES"),
    );
    assert!(matches!(&r, R::Pairs(p) if p.len() == 1), "{r:?}");
    let r = shape("XREAD", &[], run(&e, "XREAD STREAMS s 0"));
    assert!(matches!(&r, R::Map(p) if p.len() == 1), "{r:?}");
    // An odd item is left as it is.
    let r = shape("XREAD", &[], R::Array(vec![R::Integer(1)]));
    assert!(matches!(r, R::Array(_)));
    let r = shape("XINFO", &args(&["STREAM", "s"]), run(&e, "XINFO STREAM s"));
    assert!(matches!(r, R::Map(_)));
    let r = shape("XINFO", &args(&["GROUPS", "s"]), run(&e, "XINFO GROUPS s"));
    assert!(matches!(&arr(&r)[0], R::Map(_)));
    let r = shape("XINFO", &args(&["HELP"]), run(&e, "XINFO HELP"));
    assert!(matches!(r, R::Array(_)));
    let r = shape("FUNCTION", &args(&["STATS"]), run(&e, "FUNCTION STATS"));
    assert!(matches!(r, R::Map(_)));
    let r = shape("COMMAND", &args(&["DOCS"]), R::Array(vec![]));
    assert!(matches!(r, R::Map(ref p) if p.is_empty()));
    let r = shape("INFO", &[], R::BulkString(b("# Server")));
    assert!(matches!(r, R::Verbatim("txt", _)));
    let r = shape("CLIENT", &args(&["LIST"]), R::BulkString(b("id=1")));
    assert!(matches!(r, R::Verbatim(..)));
    let r = shape("MEMORY", &args(&["DOCTOR"]), R::BulkString(b("ok")));
    assert!(matches!(r, R::Verbatim(..)));
    // Errors and non-matching shapes pass through.
    assert!(shape("HGETALL", &[], R::Error("ERR x".into())).is_error());
    assert!(matches!(
        shape("HGETALL", &[], R::Integer(3)),
        R::Integer(3)
    ));
    assert!(matches!(shape("SMEMBERS", &[], R::Nil), R::Nil));
    assert!(matches!(shape("CLIENT", &args(&["INFO"]), R::Nil), R::Nil));
    assert!(matches!(
        shape("ZPOPMIN", &args(&["z"]), R::Array(vec![])),
        R::Array(_)
    ));
    assert!(matches!(shape("BZPOPMAX", &[], R::Nil), R::Nil));
    assert!(matches!(shape("BZMPOP", &[], R::Nil), R::Nil));
    assert!(matches!(shape("ZMSCORE", &[], R::Nil), R::Nil));
    assert!(matches!(shape("XREAD", &[], R::Nil), R::Nil));
    assert!(matches!(
        shape(
            "HRANDFIELD",
            &args(&["h", "1", "WITHVALUES"]),
            R::Array(vec![R::Nil])
        ),
        R::Array(_)
    ));
    assert!(matches!(shape("XINFO", &args(&["GROUPS"]), R::Nil), R::Nil));
}

#[test]
fn json_rendering_of_replies() {
    use serde_json::json;
    use solikv_engine::response::response_to_json as j;
    assert_eq!(j(&R::Ok), json!({"result": "OK"}));
    assert_eq!(j(&R::NilArray), serde_json::Value::Null);
    assert_eq!(
        j(&R::BulkString(Bytes::from_static(&[0xff, 0]))),
        json!("<binary:2 bytes>")
    );
    assert_eq!(j(&R::SimpleString(b("PONG"))), json!("PONG"));
    assert_eq!(
        j(&R::SimpleString(Bytes::from_static(&[0xff]))),
        json!("OK")
    );
    assert_eq!(j(&R::Array(vec![R::Integer(1), R::Nil])), json!([1, null]));
    assert_eq!(j(&R::Error("ERR x".into())), json!({"error": "ERR x"}));
    assert_eq!(j(&R::Queued), json!("QUEUED"));
    assert_eq!(j(&R::Double(1.5)), json!(1.5));
    assert_eq!(j(&R::Bool(true)), json!(true));
    assert_eq!(
        j(&R::Map(vec![
            (R::BulkString(b("k")), R::Integer(1)),
            (R::Integer(7), R::Bool(false)),
        ])),
        json!({"k": 1, "7": false})
    );
    assert_eq!(j(&R::Set(vec![R::BulkString(b("a"))])), json!(["a"]));
    assert_eq!(j(&R::Push(vec![R::Integer(2)])), json!([2]));
    assert_eq!(
        j(&R::Pairs(vec![(R::BulkString(b("m")), R::Double(2.0))])),
        json!([["m", 2.0]])
    );
    assert_eq!(j(&R::Verbatim("txt", b("hello"))), json!("hello"));
}

#[test]
fn command_table_key_positions() {
    use solikv_engine::commands::{keys_of, lookup};
    let k = |name: &str, a: &[&str]| -> Vec<String> {
        keys_of(name, &args(a))
            .unwrap()
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect()
    };
    assert_eq!(
        k(
            "GEORADIUS",
            &["g", "0", "0", "1", "km", "STORE", "d1", "STOREDIST", "d2"]
        ),
        ["g", "d1", "d2"]
    );
    assert_eq!(k("GEORADIUS", &["g", "0", "0", "1", "km", "STORE"]), ["g"]);
    assert_eq!(k("MEMORY", &["USAGE", "key"]), ["key"]);
    assert!(k("MEMORY", &["STATS"]).is_empty());
    assert_eq!(k("MIGRATE", &["h", "1", "key", "0", "100"]), ["key"]);
    assert_eq!(
        k("MIGRATE", &["h", "1", "", "0", "100", "KEYS", "a", "b"]),
        ["a", "b"]
    );
    assert!(k("MIGRATE", &["h", "1", "", "0", "100"]).is_empty());
    assert!(k("MIGRATE", &["h", "1"]).is_empty());
    assert_eq!(k("OBJECT", &["ENCODING", "key"]), ["key"]);
    assert!(k("OBJECT", &["HELP"]).is_empty());
    assert_eq!(k("XINFO", &["STREAM", "s"]), ["s"]);
    assert!(k("XREAD", &["COUNT", "1"]).is_empty());
    assert_eq!(
        k("SORT", &["l", "LIMIT", "0", "1", "STORE", "d"]),
        ["l", "d"]
    );
    assert!(keys_of("NOSUCH", &[]).is_none());
    assert_eq!(lookup("GEORADIUS").unwrap().key_range(), (0, 0, 0));
    assert_eq!(lookup("GET").unwrap().key_range(), (1, 1, 1));
}

#[test]
fn engine_settings_and_accessors() {
    let e = engine();
    assert!(e.repl_controller().is_none());
    assert_eq!(e.blocking().blocked_clients(), 0);
    assert_eq!(e.databases(), 16);
    assert_eq!(
        e.notify_flags().load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(e.functions_registry().counts(), (0, 0));
    assert_eq!(
        e.set_debug_mode("sometimes").unwrap_err(),
        "invalid enable-debug-command 'sometimes'"
    );
    assert!(e.set_debug_mode("local").is_ok());
    assert!(e.set_output_limits("replica 64mb 16mb 60").is_ok());

    e.set_static_config("cov-setting", "1");
    e.set_static_config("cov-setting", "2");
    let r = strs(&run(&e, "CONFIG GET cov-setting"));
    assert_eq!(r, ["cov-setting", "2"]);

    // A WRITE pause holds writes (and the commands that may write or
    // publish), not reads.
    e.pause_clients(60_000, false);
    assert!(e.pause_holds("SET", &args(&["k", "v"])));
    assert!(e.pause_holds("PFCOUNT", &args(&["h"])));
    assert!(e.pause_holds("PUBLISH", &args(&["c", "m"])));
    assert!(!e.pause_holds("GET", &args(&["k"])));
    // An ALL pause holds everything but CLIENT UNPAUSE.
    e.pause_clients(60_000, true);
    assert!(e.pause_holds("GET", &args(&["k"])));
    assert!(!e.pause_holds("CLIENT", &args(&["UNPAUSE"])));
    e.pause_clients(0, false);
    assert!(!e.pause_holds("SET", &args(&["k", "v"])));
}

#[test]
fn keys_expiring_on_their_own_invalidate_tracked_reads() {
    let e = engine();
    let mut reader = sess(&e);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    reader.info.set_push(tx);
    assert_ok(&s(&e, &mut reader, "CLIENT TRACKING ON"));
    run(&e, "SET k v PX 50");
    s(&e, &mut reader, "GET k");
    // Wait (bounded) for the key to expire; reading it removes it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !is_nil(&run(&e, "GET k")) {
        assert!(std::time::Instant::now() < deadline, "key never expired");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    match rx.try_recv() {
        Ok(solikv_engine::tracking::Push::Invalidate(Some(keys))) => {
            assert_eq!(keys, vec![b("k")])
        }
        other => panic!("no invalidation: {other:?}"),
    }
}
