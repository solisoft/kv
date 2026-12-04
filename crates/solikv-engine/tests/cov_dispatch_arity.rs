//! Argument-count checks of every command arm: called with no arguments
//! (and, for fixed-arity commands, with one argument too many), a command
//! answers Redis' "wrong number of arguments" error under its own name.

mod cov_dispatch_util;
use cov_dispatch_util::*;

/// Commands whose arm does not validate a missing first argument itself
/// (the table's arity is the only guard); see the report.
const NO_GUARD: &[&str] = &[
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
];

/// Commands a connection handles itself: the engine refuses them.
const CONNECTION_ONLY: &[(&str, &str)] = &[
    ("AUTH", "ERR unknown command 'AUTH'"),
    (
        "CLIENT",
        "ERR CLIENT is only available on a RESP connection",
    ),
    ("PSYNC", "ERR unknown command 'PSYNC'"),
    ("CLUSTER", "ERR unknown command 'CLUSTER'"),
    ("MIGRATE", "ERR unknown command 'MIGRATE'"),
    ("DEBUG", "ERR DEBUG is only available on a RESP connection"),
    ("WATCH", "ERR WATCH is only available on a RESP connection"),
    ("SUBSCRIBE", "ERR unknown command 'SUBSCRIBE'"),
    ("PSUBSCRIBE", "ERR unknown command 'PSUBSCRIBE'"),
    (
        "SSUBSCRIBE",
        "ERR SSUBSCRIBE is only available on a RESP connection",
    ),
];

fn reported_name(name: &str) -> String {
    match name {
        "RESTORE-ASKING" => "restore".into(),
        "SUBSTR" => "getrange".into(),
        _ => name.to_lowercase(),
    }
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
        if need == 0 || NO_GUARD.contains(&s.name) {
            continue;
        }
        let r = e.execute(s.name, &[]);
        if let Some((_, msg)) = CONNECTION_ONLY.iter().find(|(n, _)| *n == s.name) {
            assert_eq!(err(&r), *msg, "{}", s.name);
            continue;
        }
        if s.name == "WAIT" {
            // WAIT is answered from the replication state, whatever its
            // arguments (the connection checks them).
            assert_eq!(int(&r), 0);
            continue;
        }
        assert_eq!(
            err(&r),
            format!(
                "ERR wrong number of arguments for '{}' command",
                reported_name(s.name)
            ),
            "{}",
            s.name
        );
        checked += 1;
    }
    assert!(checked > 150, "only {checked} commands checked");
}

#[test]
fn fixed_arity_commands_reject_extra_arguments() {
    let e = engine();
    let mut checked = 0;
    for s in solikv_engine::commands::all() {
        if s.arity <= 1 || NO_GUARD.contains(&s.name) {
            continue;
        }
        if CONNECTION_ONLY.iter().any(|(n, _)| *n == s.name) {
            continue;
        }
        let a: Vec<_> = (0..s.arity).map(|i| b(&format!("x{i}"))).collect();
        let r = e.execute(s.name, &a);
        match s.name {
            // These arms only check for a missing argument.
            "ECHO" => assert_eq!(bulk(&r), "x0"),
            "GET" => assert!(is_nil(&r)),
            "WAIT" => assert_eq!(int(&r), 0),
            _ => {
                assert_eq!(
                    err(&r),
                    format!(
                        "ERR wrong number of arguments for '{}' command",
                        reported_name(s.name)
                    ),
                    "{}",
                    s.name
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 50, "only {checked} commands checked");
}
