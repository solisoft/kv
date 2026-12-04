//! Argument-count checks of every command: the engine checks the command
//! table's arity before any arm runs, so a command called with too few (or,
//! for fixed-arity commands, too many) arguments answers Redis' "wrong
//! number of arguments" error under its own name — and no shape of
//! arguments makes an arm panic.

mod cov_dispatch_util;
use cov_dispatch_util::*;

use std::panic::{catch_unwind, AssertUnwindSafe};

fn wrong_arity(name: &str) -> String {
    format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_lowercase()
    )
}

#[test]
fn every_command_rejects_missing_arguments() {
    let e = engine();
    let mut checked = 0;
    for s in solikv_engine::commands::all() {
        let need = if s.arity > 0 {
            s.arity - 1
        } else {
            -s.arity - 1
        };
        if need == 0 {
            continue;
        }
        let r = e.execute(s.name, &[]);
        assert_eq!(err(&r), wrong_arity(s.name), "{}", s.name);
        checked += 1;
    }
    assert!(checked > 150, "only {checked} commands checked");
}

#[test]
fn fixed_arity_commands_reject_extra_arguments() {
    let e = engine();
    let mut checked = 0;
    for s in solikv_engine::commands::all() {
        if s.arity <= 1 {
            continue;
        }
        let a: Vec<_> = (0..s.arity).map(|i| b(&format!("x{i}"))).collect();
        let r = e.execute(s.name, &a);
        assert_eq!(err(&r), wrong_arity(s.name), "{}", s.name);
        checked += 1;
    }
    assert!(checked > 50, "only {checked} commands checked");
}

/// The regressions that started this: a bare `CONFIG`, `EVAL`, `SCRIPT`…
/// indexed their first argument and panicked; `GET a b` and `ECHO a b`
/// answered as if the extra argument were not there.
#[test]
fn the_commands_that_used_to_panic_or_ignore_extra_arguments() {
    let e = engine();
    for name in [
        "CONFIG",
        "ACL",
        "SLOWLOG",
        "LATENCY",
        "MEMORY",
        "EVAL",
        "EVALSHA",
        "EVAL_RO",
        "EVALSHA_RO",
        "SCRIPT",
        "FCALL",
        "FCALL_RO",
        "FUNCTION",
        "SPUBLISH",
    ] {
        assert_eq!(err(&e.execute(name, &[])), wrong_arity(name), "{name}");
    }
    assert_eq!(
        err(&e.execute("GET", &[b("a"), b("b")])),
        wrong_arity("GET")
    );
    assert_eq!(
        err(&e.execute("ECHO", &[b("a"), b("b")])),
        wrong_arity("ECHO")
    );
    // The right counts still work.
    assert!(is_nil(&e.execute("GET", &[b("a")])));
    assert_eq!(bulk(&e.execute("ECHO", &[b("a")])), "a");
}

/// A session reports the arity error before the ACL is consulted, and
/// inside MULTI the error dooms the transaction: EXEC answers EXECABORT.
#[test]
fn a_session_checks_arity_and_a_bad_count_aborts_the_transaction() {
    let e = engine();
    let mut s = e.new_session("127.0.0.1:5000".into(), "127.0.0.1:6379".into());
    assert_eq!(
        err(&e.execute_session(&mut s, "CONFIG", &[])),
        wrong_arity("CONFIG")
    );
    assert_ok(&e.execute_session(&mut s, "MULTI", &[]));
    assert!(matches!(
        e.execute_session(&mut s, "SET", &[b("k"), b("v")]),
        R::Queued
    ));
    assert_eq!(
        err(&e.execute_session(&mut s, "GET", &[b("k"), b("extra")])),
        wrong_arity("GET")
    );
    let r = e.execute_session(&mut s, "EXEC", &[]);
    assert!(err(&r).starts_with("EXECABORT"), "{r:?}");
    // Nothing of the transaction ran.
    assert!(is_nil(&e.execute("GET", &[b("k")])));
}

/// Subcommand words the sweep below tries in first position, so that each
/// container command's arms (`CONFIG GET`, `XINFO STREAM`…) see every
/// argument count from none up.
const WORDS: &[&str] = &[
    "x",
    "GET",
    "SET",
    "HELP",
    "LIST",
    "INFO",
    "LOAD",
    "FLUSH",
    "KILL",
    "EXISTS",
    "USAGE",
    "STATS",
    "DOCTOR",
    "RESET",
    "LEN",
    "LATEST",
    "HISTORY",
    "GRAPH",
    "HISTOGRAM",
    "RESETSTAT",
    "REWRITE",
    "SETUSER",
    "GETUSER",
    "DELUSER",
    "USERS",
    "WHOAMI",
    "CAT",
    "LOG",
    "SAVE",
    "DRYRUN",
    "GENPASS",
    "DELETE",
    "DUMP",
    "RESTORE",
    "ENCODING",
    "FREQ",
    "IDLETIME",
    "REFCOUNT",
    "CHANNELS",
    "NUMSUB",
    "NUMPAT",
    "SHARDCHANNELS",
    "SHARDNUMSUB",
    "COUNT",
    "DOCS",
    "GETKEYS",
    "GETKEYSANDFLAGS",
    "STREAM",
    "GROUPS",
    "CONSUMERS",
    "CREATE",
    "SETID",
    "DESTROY",
    "CREATECONSUMER",
    "DELCONSUMER",
    "MALLOC-STATS",
    "PURGE",
    "NO-EVICT",
    "TRACKING",
    "CACHING",
    "ID",
    "SETNAME",
    "GETNAME",
    "REPLY",
    "UNBLOCK",
    "PAUSE",
    "UNPAUSE",
    "FULL",
    "WITHSCORES",
    "LIMIT",
    "MATCH",
    "TYPE",
    "STORE",
    "BYSCORE",
    "BYLEX",
    "REV",
];

/// Commands the sweep leaves out: they act on the host (save, shut down,
/// replicate, fail over), stream forever, or block on purpose.
const SKIP: &[&str] = &[
    "SHUTDOWN",
    "SAVE",
    "BGSAVE",
    "BGREWRITEAOF",
    "DEBUG",
    "MONITOR",
    "SYNC",
    "PSYNC",
    "REPLICAOF",
    "SLAVEOF",
    "FAILOVER",
    "WAIT",
    "WAITAOF",
    "CLIENT",
];

#[test]
fn no_argument_shape_makes_a_command_panic() {
    let e = engine();
    let mut panicked = Vec::new();
    let mut calls = 0;
    for s in solikv_engine::commands::all() {
        if SKIP.contains(&s.name) || s.has(solikv_engine::commands::F_BLOCKING) {
            continue;
        }
        let mut shapes: Vec<Vec<bytes::Bytes>> = vec![vec![]];
        for w in WORDS {
            for extra in 0..4 {
                let mut a = vec![b(w)];
                a.extend((0..extra).map(|i| b(&format!("x{i}"))));
                shapes.push(a);
            }
        }
        for a in shapes {
            calls += 1;
            if catch_unwind(AssertUnwindSafe(|| e.execute(s.name, &a))).is_err() {
                let shown: Vec<_> = a.iter().map(|x| String::from_utf8_lossy(x)).collect();
                panicked.push(format!("{} {}", s.name, shown.join(" ")));
            }
        }
    }
    assert!(calls > 10_000, "only {calls} calls");
    assert!(panicked.is_empty(), "these calls panicked: {panicked:#?}");
}
