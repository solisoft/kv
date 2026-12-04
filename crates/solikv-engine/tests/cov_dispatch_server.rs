//! String, generic-key and server commands through `CommandEngine::execute`:
//! their argument validation, error replies and less common paths.

mod cov_dispatch_util;
use bytes::Bytes;
use cov_dispatch_util::*;
use std::sync::{Arc, Mutex};

#[test]
fn connection_and_server_basics() {
    let e = engine();
    assert_eq!(bulk(&run(&e, "PING hello")), "hello");
    assert_arity(&run(&e, "DBSIZE x"), "dbsize");
    assert_ok(&run(&e, "QUIT"));
    assert_eq!(bulk(&run(&e, "RESET")), "RESET");
    assert!(is_nil(&run(&e, "RANDOMKEY")));

    run(&e, "SET a 1");
    assert_ok(&run(&e, "FLUSHDB ASYNC"));
    assert_eq!(int(&run(&e, "DBSIZE")), 0);
    run(&e, "SET a 1");
    assert_ok(&run(&e, "FLUSHALL sync"));
    assert_eq!(int(&run(&e, "DBSIZE")), 0);
    assert_syntax(&run(&e, "FLUSHDB BOGUS"));
    assert_syntax(&run(&e, "FLUSHALL ASYNC SYNC"));

    assert_eq!(
        err(&run(&e, "SWAPDB 0 99")),
        "ERR invalid first/second DB index"
    );
    assert_eq!(
        err(&run(&e, "SWAPDB x 1")),
        "ERR invalid first/second DB index"
    );
    // SELECT is a connection's (or a script's) business.
    assert_not_int(&run(&e, "SELECT abc"));
    assert_eq!(err(&run(&e, "SELECT 99")), "ERR DB index is out of range");
    assert_eq!(
        err(&run(&e, "SELECT 1")),
        "ERR SELECT is only supported on a RESP connection or inside a script"
    );
    assert_eq!(
        err(&run(&e, "NOSUCHCOMMAND")),
        "ERR unknown command 'NOSUCHCOMMAND'"
    );

    // SHUTDOWN validates its options before shutting anything down.
    assert_eq!(
        err(&run(&e, "SHUTDOWN ABORT")),
        "ERR No shutdown in progress."
    );
    assert_syntax(&run(&e, "SHUTDOWN BOGUS"));
    assert_arity(&run(&e, "SAVE now"), "save");
    assert_syntax(&run(&e, "BGSAVE SCHEDULE extra"));
}

#[test]
fn latency_memory_and_spublish_hook() {
    let e = engine();
    run(&e, "SET k somevalue");
    assert!(int(&run(&e, "MEMORY USAGE k")) > 0);
    assert!(is_nil(&run(&e, "MEMORY USAGE nokey")));
    assert!(matches!(run(&e, "LATENCY LATEST"), R::Array(_)));

    let seen: Arc<Mutex<Vec<(String, String, bool)>>> = Arc::default();
    let s = seen.clone();
    e.set_publish_hook(Box::new(move |ch, msg, shard| {
        s.lock().unwrap().push((
            String::from_utf8_lossy(ch).to_string(),
            String::from_utf8_lossy(msg).to_string(),
            shard,
        ))
    }));
    assert_eq!(int(&run(&e, "SPUBLISH sch hi")), 0);
    assert_eq!(int(&run(&e, "PUBLISH ch yo")), 0);
    let seen = seen.lock().unwrap().clone();
    assert!(
        seen.contains(&("sch".into(), "hi".into(), true)),
        "{seen:?}"
    );
    assert!(
        seen.contains(&("ch".into(), "yo".into(), false)),
        "{seen:?}"
    );
}

#[test]
fn string_argument_errors() {
    let e = engine();
    run(&e, "SET s hello");
    assert_not_int(&run(&e, "SETEX k abc v"));
    assert_not_int(&run(&e, "PSETEX k abc v"));
    assert_not_int(&run(&e, "INCRBY n abc"));
    assert_not_int(&run(&e, "DECRBY n abc"));
    assert_eq!(
        err(&run(&e, "INCRBYFLOAT n abc")),
        "ERR value is not a valid float"
    );
    assert_not_int(&run(&e, "GETRANGE s a 1"));
    assert_not_int(&run(&e, "GETRANGE s 0 b"));
    assert_not_int(&run(&e, "SETRANGE s x v"));
    assert_syntax(&run(&e, "GETEX s EX"));
    assert_eq!(
        err(&run(&e, "GETEX s EX -5")),
        "ERR invalid expire time in 'getex' command"
    );
    assert_syntax(&run(&e, "GETEX s BOGUS"));
    assert_syntax(&run(&e, "GETEX s PERSIST PERSIST"));
    assert_syntax(&run(&e, "SET s v EX"));
    assert_not_int(&run(&e, "SET s v EX x"));
    assert_eq!(
        err(&run(&e, "SETBIT s 0 2")),
        "ERR bit is not an integer or out of range"
    );
    // Nothing was changed by the rejected commands.
    assert_eq!(bulk(&run(&e, "GET s")), "hello");
    assert_eq!(int(&run(&e, "EXISTS k n")), 0);
}

#[test]
fn mget_on_one_shard_and_across() {
    let e = engine();
    run(&e, "MSET {t}a 1 {t}b 2 other 3");
    let r = run(&e, "MGET {t}a {t}b {t}c");
    let v = arr(&r);
    assert_eq!(bulk(&v[0]), "1");
    assert_eq!(bulk(&v[1]), "2");
    assert!(is_nil(&v[2]));
    let v = arr(&run(&e, "MGET other {t}a nope"));
    assert_eq!(bulk(&v[0]), "3");
    assert_eq!(bulk(&v[1]), "1");
    assert!(is_nil(&v[2]));
}

#[test]
fn unlink_frees_every_type_and_large_values_lazily() {
    let e = engine();
    run(&e, "SET str v");
    run(&e, "RPUSH {u}list a b c");
    run(&e, "HSET {u}hash f v");
    run(&e, "SADD {u}set a");
    run(&e, "ZADD {u}zset 1 a");
    run(&e, "XADD {u}stream 1-1 f v");
    assert_eq!(
        int(&run(
            &e,
            "UNLINK str {u}list {u}hash {u}set {u}zset {u}stream missing"
        )),
        6
    );
    assert_eq!(int(&run(&e, "DBSIZE")), 0);

    // Past the lazy-free threshold the value is dropped on another thread.
    let mut a = vec![b("big")];
    a.extend((0..70_000).map(|i| Bytes::from(i.to_string())));
    assert_eq!(int(&e.execute("RPUSH", &a)), 70_000);
    assert_eq!(int(&run(&e, "UNLINK big")), 1);
    assert_eq!(int(&run(&e, "EXISTS big")), 0);
}

#[test]
fn key_command_errors_and_renames() {
    let e = engine();
    run(&e, "SET k v");
    assert_not_int(&run(&e, "MOVE k abc"));
    assert_eq!(
        err(&run(&e, "EXPIRE k 10 BOGUS")),
        "ERR Unsupported option BOGUS"
    );
    assert_eq!(
        err(&run(&e, "EXPIRE k 10 GT LT")),
        "ERR GT and LT options at the same time are not compatible"
    );

    // Same shard (hash tag): renamed in place.
    assert_eq!(err(&run(&e, "RENAME {r}missing {r}x")), "ERR no such key");
    run(&e, "SET {r}a 1");
    run(&e, "SET {r}b 2");
    assert_eq!(int(&run(&e, "RENAMENX {r}a {r}b")), 0);
    assert_eq!(int(&run(&e, "RENAMENX {r}a {r}c")), 1);
    assert_eq!(bulk(&run(&e, "GET {r}c")), "1");
    assert_eq!(int(&run(&e, "EXISTS {r}a")), 0);

    // Across shards.
    let (src, dst) = cross_shard_pair("src");
    assert_eq!(err(&cmd(&e, "RENAME", &[&src, &dst])), "ERR no such key");
    run(&e, &format!("SET {src} moved"));
    assert_ok(&cmd(&e, "RENAME", &[&src, &dst]));
    assert_eq!(bulk(&cmd(&e, "GET", &[&dst])), "moved");
}

#[test]
fn scan_option_errors() {
    let e = engine();
    run(&e, "SET k v");
    assert_not_int(&run(&e, "SCAN 0 COUNT abc"));
    assert_syntax(&run(&e, "SCAN 0 COUNT 0"));
    assert_syntax(&run(&e, "SCAN 0 MATCH"));
    assert_syntax(&run(&e, "SCAN 0 BOGUS x"));
    // TYPE is SCAN's alone.
    run(&e, "HSET h f v");
    assert_syntax(&run(&e, "HSCAN h 0 TYPE string"));
    assert_eq!(err(&run(&e, "HSCAN h x")), "ERR invalid cursor");
    assert_eq!(err(&run(&e, "ZSCAN h x")), "ERR invalid cursor");
    assert_eq!(err(&run(&e, "SSCAN h x")), "ERR invalid cursor");
    assert_syntax(&run(&e, "ZSCAN h 0 MATCH"));
    assert_syntax(&run(&e, "SSCAN h 0 COUNT"));
}

#[test]
fn object_subcommands() {
    let e = engine();
    run(&e, "SET k v");
    assert_arity(&run(&e, "OBJECT ENCODING"), "object|encoding");
    assert_arity(&run(&e, "OBJECT IDLETIME"), "object|idletime");
    assert_arity(&run(&e, "OBJECT refcount k extra"), "object|refcount");
    assert_eq!(int(&run(&e, "OBJECT REFCOUNT k")), 1);
    assert!(is_nil(&run(&e, "OBJECT REFCOUNT nokey")));
    assert_err(
        &run(&e, "OBJECT FREQ k"),
        "ERR An LFU maxmemory policy is not selected",
    );
    let help = arr(&run(&e, "OBJECT HELP"));
    assert!(bulk(&help[0]).starts_with("OBJECT <subcommand>"));
    assert_eq!(help.len(), 5);
    assert_eq!(err(&run(&e, "OBJECT BOGUS k")), "ERR Unknown subcommand");

    assert_ok(&run(&e, "CONFIG SET maxmemory-policy allkeys-lfu"));
    assert_err(
        &run(&e, "OBJECT IDLETIME k"),
        "ERR An LFU maxmemory policy is selected",
    );
    assert!(int(&run(&e, "OBJECT FREQ k")) >= 0);
}

#[test]
fn command_introspection() {
    let e = engine();
    let n = solikv_engine::commands::all().len();
    assert_eq!(arr(&run(&e, "COMMAND")).len(), n);
    assert_eq!(arr(&run(&e, "COMMAND INFO")).len(), n);
    assert!(arr(&run(&e, "COMMAND DOCS")).is_empty());
    let names = strs(&run(&e, "COMMAND LIST"));
    assert_eq!(names.len(), n);
    assert!(names.contains(&"get".to_string()));
    assert_arity(&run(&e, "COMMAND GETKEYS"), "command|getkeys");
    assert_eq!(
        err(&run(&e, "COMMAND GETKEYS NOSUCH a")),
        "ERR Invalid command specified"
    );
    assert_eq!(
        err(&run(&e, "COMMAND GETKEYS GET")),
        "ERR Invalid number of arguments specified for command"
    );
    assert_eq!(
        err(&run(&e, "COMMAND GETKEYS PING")),
        "ERR The command has no key arguments"
    );
    assert_eq!(strs(&run(&e, "COMMAND GETKEYS mset a 1 b 2")), ["a", "b"]);
    assert_eq!(
        err(&run(&e, "COMMAND BOGUS")),
        "ERR unknown subcommand 'bogus'. Try COMMAND HELP."
    );
    // A long or non-ASCII subcommand still reads (it is upper-cased on the heap).
    let long = "x".repeat(80);
    assert_eq!(
        err(&cmd(&e, "COMMAND", &[&long])),
        format!("ERR unknown subcommand '{long}'. Try COMMAND HELP.")
    );
}

#[test]
fn pubsub_introspection() {
    let (e, pubsub) = engine_and_pubsub();
    let _a = pubsub.subscribe(b("news.tech"));
    let _b = pubsub.subscribe(b("weather"));
    let _p = pubsub.psubscribe("news.*".to_string());
    let _s = pubsub.subscribe(solikv_pubsub::broker::shard_channel(b"orders"));

    assert_eq!(strs(&run(&e, "PUBSUB CHANNELS news*")), ["news.tech"]);
    let mut all = strs(&run(&e, "PUBSUB CHANNELS"));
    all.sort();
    assert_eq!(all, ["news.tech", "weather"]);
    assert_arity(&run(&e, "PUBSUB CHANNELS a b"), "pubsub|channels");
    assert_eq!(strs(&run(&e, "PUBSUB SHARDCHANNELS ord*")), ["orders"]);
    assert!(strs(&run(&e, "PUBSUB SHARDCHANNELS x*")).is_empty());
    let r = arr(&run(&e, "PUBSUB SHARDNUMSUB orders nobody"));
    assert_eq!(bulk(&r[0]), "orders");
    assert_eq!(int(&r[1]), 1);
    assert_eq!(bulk(&r[2]), "nobody");
    assert_eq!(int(&r[3]), 0);
    assert_eq!(int(&run(&e, "PUBSUB NUMPAT")), 1);
    assert_arity(&run(&e, "PUBSUB NUMPAT x"), "pubsub|numpat");
    assert_eq!(
        err(&run(&e, "PUBSUB BOGUS")),
        "ERR unknown subcommand 'bogus'. Try PUBSUB HELP."
    );
    assert_eq!(int(&run(&e, "PUBLISH news.tech hi")), 2);
}

#[test]
fn script_command_paths() {
    let e = engine();
    let bad = Bytes::from_static(&[0xff, 0xfe]);
    assert_eq!(
        err(&e.execute("EVAL", &[bad.clone(), b("0")])),
        "ERR invalid script encoding"
    );
    assert_eq!(
        err(&cmd(&e, "EVAL", &["return 1", "-1"])),
        "ERR Number of keys can't be negative"
    );
    assert_eq!(
        err(&cmd(&e, "EVAL", &["return 1", "99999999999999999999999"])),
        "ERR Number of keys can't be greater than number of args"
    );
    assert_not_int(&cmd(&e, "EVAL", &["return 1", "abc"]));
    let sha = bulk(&cmd(&e, "SCRIPT", &["LOAD", "return 1"]));
    assert_not_int(&cmd(&e, "EVALSHA", &[&sha, "x"]));
    assert_eq!(int(&cmd(&e, "EVALSHA", &[&sha, "0"])), 1);
    assert_not_int(&cmd(&e, "FCALL", &["f", "x"]));
    assert_eq!(
        err(&cmd(&e, "EVAL_RO", &["#!lua\nreturn 1", "0"])),
        "ERR Can not execute a script with write flag using *_ro command."
    );
    assert_eq!(
        int(&cmd(
            &e,
            "EVAL_RO",
            &["#!lua flags=no-writes\nreturn 7", "0"]
        )),
        7
    );

    assert_arity(&run(&e, "SCRIPT LOAD"), "script|load");
    assert_eq!(
        err(&cmd(&e, "SCRIPT", &["LOAD", "#!python\nreturn 1"])),
        "ERR Could not find engine 'python'"
    );
    assert_eq!(
        err(&e.execute("SCRIPT", &[b("LOAD"), bad])),
        "ERR invalid script encoding"
    );
    assert_arity(&run(&e, "SCRIPT EXISTS"), "script|exists");
    assert_ok(&run(&e, "SCRIPT FLUSH ASYNC"));
    assert_ok(&run(&e, "SCRIPT FLUSH sync"));
    assert_err(&run(&e, "SCRIPT FLUSH BOGUS"), "ERR");
    assert_arity(&run(&e, "SCRIPT FLUSH SYNC extra"), "script|flush");
    let help = strs(&run(&e, "SCRIPT HELP"));
    assert!(help[0].starts_with("SCRIPT <subcommand>"));
    assert!(help.contains(&"KILL".to_string()));
    assert_eq!(
        err(&run(&e, "SCRIPT BOGUS")),
        "ERR unknown subcommand 'bogus'. Try SCRIPT HELP."
    );
}

const LIB: &str =
    "#!lua name=covlib\nredis.register_function('covf', function(keys, args) return 1 end)";
const LIB2: &str =
    "#!lua name=covlib\nredis.register_function('covf', function(keys, args) return 2 end)";

#[test]
fn function_command_paths() {
    let e = engine();
    assert_eq!(bulk(&cmd(&e, "FUNCTION", &["LOAD", LIB])), "covlib");
    assert_err(&cmd(&e, "FUNCTION", &["LOAD", LIB]), "ERR");
    assert_eq!(
        bulk(&cmd(&e, "FUNCTION", &["LOAD", "REPLACE", LIB2])),
        "covlib"
    );
    assert_eq!(int(&run(&e, "FCALL covf 0")), 2);
    assert_arity(&cmd(&e, "FUNCTION", &["LOAD", "a", "b"]), "function|load");
    assert_eq!(
        err(&e.execute("FUNCTION", &[b("LOAD"), Bytes::from_static(&[0xff])])),
        "ERR library code must be valid UTF-8"
    );
    assert_err(&cmd(&e, "FUNCTION", &["LOAD", "not a library"]), "ERR");

    // LIST, filtered and with code.
    let libs = arr(&run(&e, "FUNCTION LIST WITHCODE LIBRARYNAME cov*"));
    assert_eq!(libs.len(), 1);
    let entry = strs_lossy(&libs[0]);
    assert!(entry.contains(&"library_code".to_string()), "{entry:?}");
    assert!(entry.contains(&LIB2.to_string()));
    assert!(arr(&run(&e, "FUNCTION LIST LIBRARYNAME nomatch*")).is_empty());
    assert_eq!(
        err(&run(&e, "FUNCTION LIST BOGUS")),
        "ERR Unknown argument BOGUS"
    );

    // STATS: nothing running, one library, one function.
    let stats = arr(&run(&e, "FUNCTION STATS"));
    assert_eq!(bulk(&stats[0]), "running_script");
    assert!(is_nil(&stats[1]));
    let engines = arr(&stats[3]);
    assert_eq!(bulk(&engines[0]), "LUA");
    let counts = arr(&engines[1]);
    assert_eq!(int(&counts[1]), 1);
    assert_eq!(int(&counts[3]), 1);

    // DUMP / RESTORE.
    let R::BulkString(dump) = run(&e, "FUNCTION DUMP") else {
        panic!("dump")
    };
    assert_arity(&run(&e, "FUNCTION RESTORE"), "function|restore");
    assert_err(
        &e.execute("FUNCTION", &[b("RESTORE"), dump.clone(), b("BOGUS")]),
        "ERR",
    );
    assert_err(&run(&e, "FUNCTION RESTORE garbage"), "ERR");
    // APPEND onto an existing library of the same name fails.
    assert_err(&e.execute("FUNCTION", &[b("RESTORE"), dump.clone()]), "ERR");
    assert_ok(&e.execute("FUNCTION", &[b("RESTORE"), dump.clone(), b("REPLACE")]));

    assert_arity(&run(&e, "FUNCTION DELETE"), "function|delete");
    assert_eq!(
        err(&run(&e, "FUNCTION DELETE nosuch")),
        "ERR Library not found"
    );
    assert_syntax(&run(&e, "FUNCTION FLUSH BOGUS"));
    assert_syntax(&run(&e, "FUNCTION FLUSH SYNC ASYNC"));
    assert_ok(&run(&e, "FUNCTION FLUSH ASYNC"));
    assert!(arr(&run(&e, "FUNCTION LIST")).is_empty());
    assert_ok(&e.execute("FUNCTION", &[b("RESTORE"), dump, b("FLUSH")]));
    assert_eq!(int(&run(&e, "FCALL covf 0")), 2);

    let help = strs(&run(&e, "FUNCTION HELP"));
    assert!(help[0].starts_with("FUNCTION <subcommand>"));
    assert_eq!(help.len(), 9);
    assert_eq!(
        err(&run(&e, "FUNCTION BOGUS")),
        "ERR unknown subcommand 'bogus'. Try FUNCTION HELP."
    );
}

/// Every bulk/simple string at the top level of an array, others skipped.
fn strs_lossy(r: &R) -> Vec<String> {
    arr(r)
        .iter()
        .filter_map(|x| match x {
            R::BulkString(b) | R::SimpleString(b) => Some(String::from_utf8_lossy(b).to_string()),
            _ => None,
        })
        .collect()
}

#[test]
fn hyperloglog_merge_and_count_paths() {
    let e = engine();
    run(&e, "PFADD h1 a b c");
    run(&e, "PFADD h2 c d");
    run(&e, "RPUSH notahll x");
    assert_eq!(int(&run(&e, "PFCOUNT h1 h2 missing")), 4);
    assert_err(&run(&e, "PFCOUNT h1 notahll"), "WRONGTYPE");
    // Destination already an HLL: its registers are kept.
    run(&e, "PFADD dest z");
    assert_ok(&run(&e, "PFMERGE dest h1 missing"));
    assert_eq!(int(&run(&e, "PFCOUNT dest")), 4);
    assert_err(&run(&e, "PFMERGE notahll h1"), "WRONGTYPE");
    assert_err(&run(&e, "PFMERGE dest2 h1 notahll"), "WRONGTYPE");
    assert_eq!(int(&run(&e, "EXISTS dest2")), 0);
}

#[test]
fn bloom_multi_item_commands() {
    let e = engine();
    let r = arr(&run(&e, "BF.MADD bf a b a"));
    assert_eq!(r.iter().map(int).collect::<Vec<_>>(), [1, 1, 0]);
    let r = arr(&run(&e, "BF.MEXISTS bf a b zzz"));
    assert_eq!(r.iter().map(int).collect::<Vec<_>>(), [1, 1, 0]);
    assert_arity(&run(&e, "BF.MADD bf"), "bf.madd");
    assert_arity(&run(&e, "BF.MEXISTS bf"), "bf.mexists");
}

#[test]
fn bitop_paths() {
    let e = engine();
    run(&e, "SET a abc");
    run(&e, "RPUSH l x");
    assert_eq!(
        err(&run(&e, "BITOP NOT d a a")),
        "ERR BITOP NOT requires one and only one key"
    );
    assert_syntax(&run(&e, "BITOP NAND d a"));
    assert_err(&run(&e, "BITOP AND d a l"), "WRONGTYPE");
    // A missing source counts as zeros.
    assert_eq!(int(&run(&e, "BITOP AND d a missing")), 3);
    let R::BulkString(v) = run(&e, "GET d") else {
        panic!()
    };
    assert_eq!(&v[..], &[0, 0, 0]);
}

/// A replication controller that records what it is asked, and refuses
/// when `fail` is set.
struct FakeRepl {
    calls: Mutex<Vec<String>>,
    fail: bool,
}

impl solikv_engine::replication::ReplController for FakeRepl {
    fn replicaof(&self, host: String, port: u16) -> Result<(), String> {
        self.calls.lock().unwrap().push(format!("{host}:{port}"));
        if self.fail {
            Err("ERR cannot follow".into())
        } else {
            Ok(())
        }
    }
    fn no_one(&self) -> Result<(), String> {
        self.calls.lock().unwrap().push("no one".into());
        if self.fail {
            Err("ERR cannot stop".into())
        } else {
            Ok(())
        }
    }
    fn status(&self) -> Option<solikv_engine::replication::ReplicaStatus> {
        None
    }
}

#[test]
fn replicaof_goes_to_the_controller() {
    let e = engine();
    assert_ok(&run(&e, "REPLICAOF NO ONE"));
    assert_err(
        &run(&e, "REPLICAOF host 6380"),
        "ERR replication is not available",
    );

    let ctl = Arc::new(FakeRepl {
        calls: Mutex::default(),
        fail: false,
    });
    e.set_repl_controller(ctl.clone());
    assert!(e.repl_controller().is_some());
    assert_ok(&run(&e, "REPLICAOF no one"));
    assert_ok(&run(&e, "SLAVEOF primary 6380"));
    assert_eq!(
        err(&run(&e, "REPLICAOF primary port")),
        "ERR Invalid master port"
    );
    assert_eq!(*ctl.calls.lock().unwrap(), ["no one", "primary:6380"]);

    let e = engine();
    e.set_repl_controller(Arc::new(FakeRepl {
        calls: Mutex::default(),
        fail: true,
    }));
    assert_eq!(err(&run(&e, "REPLICAOF NO ONE")), "ERR cannot stop");
    assert_eq!(err(&run(&e, "REPLICAOF primary 6380")), "ERR cannot follow");
}
