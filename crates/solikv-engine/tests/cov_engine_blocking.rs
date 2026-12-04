//! Blocking commands driven from outside, as a connection drives them:
//! `CommandEngine::block_start`, then `Blocked::wait`. Covers argument
//! errors, every blocking form's wake-up, FIFO service between clients,
//! whole-keyspace writes, type changes and deleted streams.

use bytes::Bytes;
use solikv_core::CommandResponse;
use solikv_engine::{BlockStart, Blocked, CommandEngine, Session, ShardManager};
use solikv_pubsub::PubSubBroker;
use std::sync::Arc;
use std::time::Duration;

fn engine() -> Arc<CommandEngine> {
    let e = Arc::new(CommandEngine::new(
        Arc::new(ShardManager::new(4)),
        Arc::new(PubSubBroker::new()),
    ));
    e.init_self_ref(Arc::downgrade(&e));
    e
}

fn session(e: &CommandEngine) -> Session {
    e.new_session("127.0.0.1:40000".into(), "127.0.0.1:6379".into())
}

fn args(cmd: &[&str]) -> Vec<Bytes> {
    cmd[1..]
        .iter()
        .map(|s| Bytes::from(s.to_string()))
        .collect()
}

fn run(e: &CommandEngine, cmd: &[&str]) -> CommandResponse {
    e.execute(cmd[0], &args(cmd))
}

fn start(e: &CommandEngine, s: &mut Session, cmd: &[&str]) -> BlockStart {
    e.block_start(s, cmd[0], &args(cmd))
}

/// The reply of a command that must not block.
fn done(e: &CommandEngine, s: &mut Session, cmd: &[&str]) -> CommandResponse {
    match start(e, s, cmd) {
        BlockStart::Done(r) => r,
        BlockStart::Wait(_) => panic!("{cmd:?} blocked"),
    }
}

/// A command that must block.
fn blocks(e: &CommandEngine, s: &mut Session, cmd: &[&str]) -> Blocked {
    match start(e, s, cmd) {
        BlockStart::Wait(b) => b,
        BlockStart::Done(r) => panic!("{cmd:?} did not block: {r:?}"),
    }
}

/// The reply a blocked client gets (within 5 s).
async fn reply(b: &Blocked) -> CommandResponse {
    tokio::time::timeout(Duration::from_secs(5), b.wait())
        .await
        .expect("the blocked client was answered")
}

/// Whether `b` is still waiting after a short while.
async fn still_blocked(b: &Blocked) -> bool {
    tokio::time::timeout(Duration::from_millis(30), b.wait())
        .await
        .is_err()
}

fn err(r: CommandResponse) -> String {
    match r {
        CommandResponse::Error(e) => e,
        other => panic!("expected an error, got {other:?}"),
    }
}

fn bulk(r: &CommandResponse) -> String {
    match r {
        CommandResponse::BulkString(b) => String::from_utf8_lossy(b).to_string(),
        other => panic!("expected a bulk string, got {other:?}"),
    }
}

/// `[key, value]`, as `BLPOP` answers.
fn pair(r: CommandResponse) -> (String, String) {
    match r {
        CommandResponse::Array(items) if items.len() == 2 => (bulk(&items[0]), bulk(&items[1])),
        other => panic!("expected [key, value], got {other:?}"),
    }
}

fn int(r: CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => n,
        other => panic!("expected an integer, got {other:?}"),
    }
}

/// Stream reply `[[key, [[id, [f, v…]]…]]…]`: `(key, ids)` per stream.
fn streams(r: CommandResponse) -> Vec<(String, Vec<String>)> {
    let CommandResponse::Array(per_key) = r else {
        panic!("expected streams, got {r:?}");
    };
    per_key
        .into_iter()
        .map(|kv| match kv {
            CommandResponse::Array(kv) => {
                let key = bulk(&kv[0]);
                let CommandResponse::Array(entries) = &kv[1] else {
                    panic!("{kv:?}");
                };
                let ids = entries
                    .iter()
                    .map(|en| match en {
                        CommandResponse::Array(en) => bulk(&en[0]),
                        other => panic!("{other:?}"),
                    })
                    .collect();
                (key, ids)
            }
            other => panic!("{other:?}"),
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Arguments
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bad_arguments_are_refused_before_blocking() {
    let e = engine();
    let mut s = session(&e);
    let cases: &[(&[&str], &str)] = &[
        (&["BLPOP", "k", "1e13"], "ERR timeout is out of range"),
        (&["BLPOP", "k", "-1"], "ERR timeout is negative"),
        (
            &["XREAD", "BLOCK", "-1", "STREAMS", "s", "$"],
            "ERR timeout is negative",
        ),
        (
            &["XREAD", "BLOCK", "x", "STREAMS", "s", "$"],
            "ERR timeout is not an integer or out of range",
        ),
        (&["BLMPOP", "0", "3", "a", "b", "LEFT"], "ERR syntax error"),
        (
            &["BLMPOP", "0", "1", "a", "LEFT", "COUNT"],
            "ERR syntax error",
        ),
        (&["BLMPOP", "0", "1", "a", "UP"], "ERR syntax error"),
        (
            &["BLMPOP", "0", "1", "a", "LEFT", "COUNT", "0"],
            "ERR count should be greater than 0",
        ),
        (
            &["BLMPOP", "0", "0", "a", "LEFT"],
            "ERR numkeys should be greater than 0",
        ),
        (&["BZMPOP", "0", "1", "z", "LEFT"], "ERR syntax error"),
        (&["BLMOVE", "a", "b", "UP", "LEFT", "0"], "ERR syntax error"),
        (
            &["XREAD", "COUNT", "many", "BLOCK", "0", "STREAMS", "s", "$"],
            "ERR value is not an integer or out of range",
        ),
        (
            &["XREAD", "BLOCK", "0", "SOMETHING", "STREAMS", "s", "$"],
            "ERR syntax error",
        ),
        (&["XREAD", "BLOCK", "0", "STREAMS", "s"], "ERR Unbalanced"),
        (&["XREAD", "BLOCK"], "ERR syntax error"),
        (
            &["XREAD", "BLOCK", "0", "STREAMS", "s", "not-an-id"],
            "ERR Invalid stream ID",
        ),
        (&["XREADGROUP", "GROUP", "g"], "ERR syntax error"),
        (
            &[
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "COUNT",
                "many",
                "BLOCK",
                "0",
                "STREAMS",
                "s",
                ">",
            ],
            "ERR value is not an integer or out of range",
        ),
        (
            &[
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "BLOCK",
                "0",
                "WHAT",
                "STREAMS",
                "s",
                ">",
            ],
            "ERR syntax error",
        ),
        (
            &[
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "BLOCK",
                "0",
                "STREAMS",
                "s",
                "t",
                ">",
            ],
            "ERR Unbalanced",
        ),
    ];
    for (cmd, want) in cases {
        let got = err(done(&e, &mut s, cmd));
        assert!(got.starts_with(want), "{cmd:?}: {got}");
    }
    assert_eq!(e.blocking().blocked_clients(), 0);
}

#[tokio::test]
async fn forms_that_do_not_block_run_as_usual() {
    let e = engine();
    let mut s = session(&e);
    // XREAD and XREADGROUP block only with BLOCK before STREAMS.
    assert!(!e.is_blocking_form("XREAD", &args(&["XREAD", "COUNT", "1"])));
    assert!(!e.is_blocking_form("XREAD", &args(&["XREAD", "STREAMS", "BLOCK", "0"])));
    assert!(e.is_blocking_form(
        "XREAD",
        &args(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
    ));
    assert!(e.is_blocking_form("BLPOP", &args(&["BLPOP", "k", "0"])));
    assert!(!e.is_blocking_form("GET", &args(&["GET", "k"])));

    // Not a blocking command at all.
    run(&e, &["SET", "k", "v"]);
    assert_eq!(bulk(&done(&e, &mut s, &["GET", "k"])), "v");
    // XREAD without BLOCK answers at once.
    run(&e, &["XADD", "s", "1-1", "f", "v"]);
    let r = done(&e, &mut s, &["XREAD", "STREAMS", "s", "0"]);
    assert_eq!(streams(r), vec![("s".into(), vec!["1-1".into()])]);
    // XREADGROUP reading history (an id, not `>`) answers at once.
    assert!(!run(&e, &["XGROUP", "CREATE", "s", "g", "0"]).is_error());
    let r = done(
        &e,
        &mut s,
        &[
            "XREADGROUP",
            "GROUP",
            "g",
            "c",
            "BLOCK",
            "0",
            "STREAMS",
            "s",
            "0",
        ],
    );
    assert_eq!(streams(r), vec![("s".into(), vec![])]);
}

// ---------------------------------------------------------------------------
// Lists and sorted sets
// ---------------------------------------------------------------------------

#[tokio::test]
async fn blocked_clients_are_served_in_the_order_they_blocked() {
    let e = engine();
    let (mut a, mut b) = (session(&e), session(&e));
    let first = blocks(&e, &mut a, &["BLPOP", "q", "0"]);
    let second = blocks(&e, &mut b, &["BLPOP", "q", "0"]);
    assert_eq!(e.blocking().blocked_clients(), 2);
    assert_eq!(e.blocking().blocking_keys(), 1);

    // One element: the first client only; the second keeps waiting.
    run(&e, &["RPUSH", "q", "one"]);
    assert_eq!(pair(reply(&first).await), ("q".into(), "one".into()));
    assert!(still_blocked(&second).await);
    assert_eq!(e.blocking().blocked_clients(), 1);
    assert_eq!(e.blocking().blocking_keys(), 1);

    run(&e, &["RPUSH", "q", "two", "three"]);
    assert_eq!(pair(reply(&second).await), ("q".into(), "two".into()));
    assert_eq!(e.blocking().blocked_clients(), 0);
    assert_eq!(int(run(&e, &["LLEN", "q"])), 1);
}

#[tokio::test]
async fn a_key_named_twice_is_waited_on_once() {
    let e = engine();
    let mut s = session(&e);
    let w = blocks(&e, &mut s, &["BRPOP", "k", "k", "other", "0"]);
    assert_eq!(e.blocking().blocking_keys(), 2);
    run(&e, &["RPUSH", "k", "a", "b"]);
    assert_eq!(pair(reply(&w).await), ("k".into(), "b".into()));
    assert_eq!(e.blocking().blocking_keys(), 0);
}

#[tokio::test]
async fn a_client_that_blocks_again_replaces_its_old_wait() {
    let e = engine();
    let mut s = session(&e);
    let old = blocks(&e, &mut s, &["BLPOP", "old", "0.05"]);
    let new = blocks(&e, &mut s, &["BLPOP", "new", "0"]);
    assert_eq!(e.blocking().blocked_clients(), 1);
    // The old key has no waiter any more.
    run(&e, &["RPUSH", "old", "x"]);
    assert_eq!(int(run(&e, &["LLEN", "old"])), 1);
    // The old wait just times out.
    assert!(matches!(reply(&old).await, CommandResponse::NilArray));
    run(&e, &["RPUSH", "new", "y"]);
    assert_eq!(pair(reply(&new).await), ("new".into(), "y".into()));
    drop(old);
    assert_eq!(e.blocking().blocked_clients(), 0);
}

#[tokio::test]
async fn brpoplpush_and_blmove_move_what_arrives() {
    let e = engine();
    let (mut a, mut b) = (session(&e), session(&e));
    let mover = blocks(&e, &mut a, &["BRPOPLPUSH", "src", "dst", "0"]);
    // A second mover waits on the first one's destination.
    let chained = blocks(&e, &mut b, &["BLMOVE", "dst", "end", "LEFT", "RIGHT", "0"]);
    run(&e, &["RPUSH", "src", "x", "y"]);
    assert_eq!(bulk(&reply(&mover).await), "y");
    assert_eq!(bulk(&reply(&chained).await), "y");
    assert_eq!(int(run(&e, &["LLEN", "dst"])), 0);
    assert_eq!(bulk(&run(&e, &["LINDEX", "end", "0"])), "y");
    assert_eq!(int(run(&e, &["LLEN", "src"])), 1);
    // With data there, BRPOPLPUSH answers at once.
    assert_eq!(
        bulk(&done(&e, &mut a, &["BRPOPLPUSH", "src", "dst", "1"])),
        "x"
    );
    // And it times out with a nil.
    let w = blocks(&e, &mut a, &["BRPOPLPUSH", "src", "dst", "0.02"]);
    assert!(matches!(reply(&w).await, CommandResponse::Nil));
}

#[tokio::test]
async fn multi_pops_wait_for_any_of_their_keys() {
    let e = engine();
    let (mut a, mut b) = (session(&e), session(&e));
    let l = blocks(
        &e,
        &mut a,
        &["BLMPOP", "0", "2", "l1", "l2", "RIGHT", "COUNT", "2"],
    );
    let z = blocks(&e, &mut b, &["BZMPOP", "0", "1", "z", "MAX", "COUNT", "1"]);
    run(&e, &["RPUSH", "l2", "a", "b", "c"]);
    match reply(&l).await {
        CommandResponse::Array(v) => {
            assert_eq!(bulk(&v[0]), "l2");
            let CommandResponse::Array(items) = &v[1] else {
                panic!("{v:?}")
            };
            let got: Vec<String> = items.iter().map(bulk).collect();
            assert_eq!(got, vec!["c", "b"]);
        }
        other => panic!("{other:?}"),
    }
    run(&e, &["ZADD", "z", "1", "low", "9", "high"]);
    match reply(&z).await {
        CommandResponse::Array(v) => assert_eq!(bulk(&v[0]), "z"),
        other => panic!("{other:?}"),
    }
    assert_eq!(int(run(&e, &["ZCARD", "z"])), 1);

    // BZPOPMIN answers [key, member, score].
    let w = blocks(&e, &mut a, &["BZPOPMIN", "z2", "0"]);
    run(&e, &["ZADD", "z2", "3", "m"]);
    match reply(&w).await {
        CommandResponse::Array(v) => {
            assert_eq!(bulk(&v[0]), "z2");
            assert_eq!(bulk(&v[1]), "m");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_key_of_another_type_does_not_serve_a_list_waiter() {
    let e = engine();
    let mut s = session(&e);
    let w = blocks(&e, &mut s, &["BLPOP", "k", "0"]);
    run(&e, &["SET", "k", "a string"]);
    assert!(still_blocked(&w).await);
    run(&e, &["DEL", "k"]);
    run(&e, &["LPUSH", "k", "v"]);
    assert_eq!(pair(reply(&w).await), ("k".into(), "v".into()));
    // Blocking on a key of the wrong type answers WRONGTYPE at once.
    run(&e, &["SET", "str", "x"]);
    assert!(err(done(&e, &mut s, &["BLPOP", "str", "0"])).starts_with("WRONGTYPE"));
}

#[tokio::test]
async fn whole_keyspace_writes_wake_whoever_now_has_data() {
    let e = engine();
    let mut s = session(&e);
    let w = blocks(&e, &mut s, &["BLPOP", "k", "0"]);
    // FLUSHALL touches every key and gives nobody anything.
    assert!(!run(&e, &["FLUSHALL"]).is_error());
    assert!(still_blocked(&w).await);
    // A list in database 1 swapped into database 0 serves the waiter.
    let args1: Vec<Bytes> = vec![Bytes::from("k"), Bytes::from("from-db1")];
    assert!(!e.execute_in_db(1, "RPUSH", &args1).is_error());
    assert!(still_blocked(&w).await);
    assert!(!run(&e, &["SWAPDB", "0", "1"]).is_error());
    assert_eq!(pair(reply(&w).await), ("k".into(), "from-db1".into()));
}

#[tokio::test]
async fn client_unblock_answers_with_a_timeout_or_an_error() {
    let e = engine();
    let (mut a, mut b) = (session(&e), session(&e));
    let wa = blocks(&e, &mut a, &["BLPOP", "k", "0"]);
    let wb = blocks(&e, &mut b, &["BLMOVE", "k", "d", "LEFT", "LEFT", "0"]);
    assert!(e.blocking().unblock(a.info.id, false));
    assert!(matches!(reply(&wa).await, CommandResponse::NilArray));
    assert!(e.blocking().unblock(b.info.id, true));
    assert!(err(reply(&wb).await).starts_with("UNBLOCKED"));
    assert!(!e.blocking().unblock(b.info.id, true), "no longer blocked");
}

// ---------------------------------------------------------------------------
// Streams
// ---------------------------------------------------------------------------

#[tokio::test]
async fn xread_block_counts_and_resolves_its_ids() {
    let e = engine();
    let (mut a, mut b, mut c) = (session(&e), session(&e), session(&e));
    run(&e, &["XADD", "s", "5-1", "f", "v"]);
    // `$`: only what comes after the current end.
    let after_end = blocks(
        &e,
        &mut a,
        &["XREAD", "COUNT", "1", "BLOCK", "0", "STREAMS", "s", "$"],
    );
    // A partial id `5` means `5-0`: 5-1 is already after it.
    let r = done(&e, &mut b, &["XREAD", "BLOCK", "0", "STREAMS", "s", "5"]);
    assert_eq!(streams(r), vec![("s".into(), vec!["5-1".into()])]);
    // `-` is the smallest id; an empty stream key blocks.
    let other = blocks(&e, &mut c, &["XREAD", "BLOCK", "0", "STREAMS", "t", "-"]);

    run(&e, &["XADD", "s", "6-1", "f", "v"]);
    run(&e, &["XADD", "s", "6-2", "f", "v"]);
    assert_eq!(
        streams(reply(&after_end).await),
        vec![("s".into(), vec!["6-1".into()])]
    );
    run(&e, &["XADD", "t", "1-1", "f", "v"]);
    assert_eq!(
        streams(reply(&other).await),
        vec![("t".into(), vec!["1-1".into()])]
    );
    // Reading never consumes: a timeout gives a nil array.
    let w = blocks(&e, &mut a, &["XREAD", "BLOCK", "20", "STREAMS", "s", "$"]);
    assert!(matches!(reply(&w).await, CommandResponse::NilArray));
}

#[tokio::test]
async fn xreadgroup_block_delivers_new_entries_once() {
    let e = engine();
    let (mut a, mut b) = (session(&e), session(&e));
    run(&e, &["XADD", "s", "1-1", "f", "v"]);
    assert!(!run(&e, &["XGROUP", "CREATE", "s", "g", "$"]).is_error());
    let acked = blocks(
        &e,
        &mut a,
        &[
            "XREADGROUP",
            "GROUP",
            "g",
            "alice",
            "COUNT",
            "1",
            "BLOCK",
            "0",
            "STREAMS",
            "s",
            ">",
        ],
    );
    let noack = blocks(
        &e,
        &mut b,
        &[
            "XREADGROUP",
            "GROUP",
            "g",
            "bob",
            "COUNT",
            "1",
            "NOACK",
            "BLOCK",
            "0",
            "STREAMS",
            "s",
            ">",
        ],
    );
    run(&e, &["XADD", "s", "2-1", "f", "v"]);
    assert_eq!(
        streams(reply(&acked).await),
        vec![("s".into(), vec!["2-1".into()])]
    );
    assert!(still_blocked(&noack).await, "the entry went to alice");
    run(&e, &["XADD", "s", "3-1", "f", "v"]);
    assert_eq!(
        streams(reply(&noack).await),
        vec![("s".into(), vec!["3-1".into()])]
    );
    // Only alice's entry is pending: bob read with NOACK.
    match run(&e, &["XPENDING", "s", "g"]) {
        CommandResponse::Array(summary) => assert_eq!(int(summary[0].clone()), 1),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_stream_deleted_under_xreadgroup_unblocks_it_with_an_error() {
    let e = engine();
    let (mut a, mut b) = (session(&e), session(&e));
    let cmd = |consumer: &'static str, key: &'static str| -> Vec<&'static str> {
        vec![
            "XREADGROUP",
            "GROUP",
            "g",
            consumer,
            "BLOCK",
            "0",
            "STREAMS",
            key,
            ">",
        ]
    };
    run(&e, &["XADD", "s", "1-1", "f", "v"]);
    run(&e, &["XGROUP", "CREATE", "s", "g", "$"]);
    let w = blocks(&e, &mut a, &cmd("c", "s"));
    run(&e, &["DEL", "s"]);
    assert_eq!(
        err(reply(&w).await),
        "UNBLOCKED the stream key no longer exists"
    );

    // Replaced by a key of another type: that type's error.
    run(&e, &["XADD", "t", "1-1", "f", "v"]);
    run(&e, &["XGROUP", "CREATE", "t", "g", "$"]);
    let w = blocks(&e, &mut b, &cmd("d", "t"));
    run(&e, &["SET", "t", "now a string"]);
    let got = err(reply(&w).await);
    assert!(got.starts_with("WRONGTYPE"), "{got}");
}
