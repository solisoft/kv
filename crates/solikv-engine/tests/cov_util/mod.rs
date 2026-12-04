//! Helpers shared by the `cov_admin_*` and `cov_lua_*` integration tests:
//! an in-process engine, argument vectors and reply accessors.
#![allow(dead_code)]

use bytes::Bytes;
use solikv_core::CommandResponse;
use solikv_engine::{CommandEngine, ShardManager};
use solikv_pubsub::PubSubBroker;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

/// A fresh engine with `shards` shards, wired up like the server's.
pub fn engine_with(shards: usize) -> Arc<CommandEngine> {
    let shards = Arc::new(ShardManager::new(shards));
    let pubsub = Arc::new(PubSubBroker::new());
    let engine = Arc::new(CommandEngine::new(shards, pubsub));
    engine.init_self_ref(Arc::downgrade(&engine));
    engine
}

pub fn engine() -> Arc<CommandEngine> {
    engine_with(4)
}

/// An engine whose snapshots go to a private temporary directory.
pub fn engine_in(dir: &TempDir) -> Arc<CommandEngine> {
    let shards = Arc::new(ShardManager::new(4));
    let pubsub = Arc::new(PubSubBroker::new());
    let engine =
        Arc::new(CommandEngine::new(shards, pubsub).with_rdb_path(dir.path().clone(), "dump"));
    engine.init_self_ref(Arc::downgrade(&engine));
    engine
}

pub fn argv(args: &[&str]) -> Vec<Bytes> {
    args.iter().map(|a| Bytes::from(a.to_string())).collect()
}

/// Run `cmd` (`["NAME", args…]`) without a connection.
pub fn run(e: &CommandEngine, cmd: &[&str]) -> CommandResponse {
    e.execute(cmd[0], &argv(&cmd[1..]))
}

/// Run `cmd` for a connection.
pub fn run_s(e: &CommandEngine, s: &mut solikv_engine::Session, cmd: &[&str]) -> CommandResponse {
    e.execute_session(s, cmd[0], &argv(&cmd[1..]))
}

/// `EVAL script 0 args…`.
pub fn eval(e: &CommandEngine, script: &str, args: &[&str]) -> CommandResponse {
    let mut v = vec![Bytes::from(script.to_string()), Bytes::from("0")];
    v.extend(argv(args));
    e.execute("EVAL", &v)
}

pub fn err(r: &CommandResponse) -> String {
    match r {
        CommandResponse::Error(s) => s.clone(),
        other => panic!("expected an error, got {other:?}"),
    }
}

pub fn bulk(r: &CommandResponse) -> Vec<u8> {
    match r {
        CommandResponse::BulkString(b) => b.to_vec(),
        other => panic!("expected a bulk string, got {other:?}"),
    }
}

pub fn text(r: &CommandResponse) -> String {
    match r {
        CommandResponse::BulkString(b) | CommandResponse::SimpleString(b) => {
            String::from_utf8_lossy(b).to_string()
        }
        other => panic!("expected a string, got {other:?}"),
    }
}

pub fn int(r: &CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => *n,
        other => panic!("expected an integer, got {other:?}"),
    }
}

pub fn arr(r: &CommandResponse) -> &[CommandResponse] {
    match r {
        CommandResponse::Array(v) | CommandResponse::Set(v) => v,
        other => panic!("expected an array, got {other:?}"),
    }
}

/// An array of strings as `String`s.
pub fn strings(r: &CommandResponse) -> Vec<String> {
    arr(r).iter().map(text).collect()
}

pub fn is_ok(r: &CommandResponse) -> bool {
    match r {
        CommandResponse::Ok => true,
        CommandResponse::SimpleString(s) => s.as_ref() == b"OK",
        _ => false,
    }
}

#[track_caller]
pub fn assert_ok(r: &CommandResponse) {
    assert!(is_ok(r), "expected OK, got {r:?}");
}

/// A flat `[field, value, …]` reply's value for `field`.
pub fn field<'a>(r: &'a CommandResponse, name: &str) -> &'a CommandResponse {
    let items = arr(r);
    let mut i = 0;
    while i + 1 < items.len() {
        if text(&items[i]) == name {
            return &items[i + 1];
        }
        i += 2;
    }
    panic!("no field {name} in {r:?}")
}

/// A temporary directory removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(tag: &str) -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "solikv-cov-{}-{}-{}",
            tag,
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }

    pub fn path(&self) -> &PathBuf {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
