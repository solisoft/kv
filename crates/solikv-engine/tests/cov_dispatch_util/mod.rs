//! Shared helpers for the `cov_dispatch_*` integration tests: an in-process
//! engine and small assertions over `CommandResponse`.
#![allow(dead_code)]

use bytes::Bytes;
use solikv_core::CommandResponse;
use solikv_engine::{CommandEngine, ShardManager};
use solikv_pubsub::PubSubBroker;
use std::sync::Arc;

pub type R = CommandResponse;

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

/// An engine and the broker its notifications go to.
pub fn engine_and_pubsub() -> (Arc<CommandEngine>, Arc<PubSubBroker>) {
    let shards = Arc::new(ShardManager::new(4));
    let pubsub = Arc::new(PubSubBroker::new());
    let engine = Arc::new(CommandEngine::new(shards, pubsub.clone()));
    engine.init_self_ref(Arc::downgrade(&engine));
    (engine, pubsub)
}

pub fn b(s: &str) -> Bytes {
    Bytes::from(s.to_string())
}

pub fn args(v: &[&str]) -> Vec<Bytes> {
    v.iter().map(|s| b(s)).collect()
}

/// Run `line`, split on whitespace: `run(&e, "SET k v")`.
pub fn run(e: &CommandEngine, line: &str) -> R {
    let mut it = line.split_whitespace();
    let name = it.next().expect("command").to_ascii_uppercase();
    let a: Vec<Bytes> = it.map(b).collect();
    e.execute(&name, &a)
}

/// Run a command whose arguments may contain spaces.
pub fn cmd(e: &CommandEngine, name: &str, a: &[&str]) -> R {
    e.execute(&name.to_ascii_uppercase(), &args(a))
}

pub fn err(r: &R) -> String {
    match r {
        R::Error(s) => s.clone(),
        other => panic!("expected an error, got {:?}", other),
    }
}

/// Assert `r` is an error starting with `prefix`.
#[track_caller]
pub fn assert_err(r: &R, prefix: &str) {
    let e = err(r);
    assert!(
        e.starts_with(prefix),
        "error {:?} does not start with {:?}",
        e,
        prefix
    );
}

#[track_caller]
pub fn assert_arity(r: &R, name: &str) {
    assert_eq!(
        err(r),
        format!("ERR wrong number of arguments for '{}' command", name)
    );
}

#[track_caller]
pub fn assert_syntax(r: &R) {
    assert_eq!(err(r), "ERR syntax error");
}

#[track_caller]
pub fn assert_not_int(r: &R) {
    assert_eq!(err(r), "ERR value is not an integer or out of range");
}

#[track_caller]
pub fn assert_ok(r: &R) {
    match r {
        R::Ok => {}
        R::SimpleString(s) if &s[..] == b"OK" => {}
        other => panic!("expected OK, got {:?}", other),
    }
}

#[track_caller]
pub fn int(r: &R) -> i64 {
    match r {
        R::Integer(n) => *n,
        other => panic!("expected an integer, got {:?}", other),
    }
}

#[track_caller]
pub fn bulk(r: &R) -> String {
    match r {
        R::BulkString(b) => String::from_utf8_lossy(b).to_string(),
        R::SimpleString(b) => String::from_utf8_lossy(b).to_string(),
        other => panic!("expected a bulk string, got {:?}", other),
    }
}

#[track_caller]
pub fn arr(r: &R) -> Vec<R> {
    match r {
        R::Array(v) => v.clone(),
        other => panic!("expected an array, got {:?}", other),
    }
}

/// An array of bulk strings as `String`s.
#[track_caller]
pub fn strs(r: &R) -> Vec<String> {
    arr(r).iter().map(bulk).collect()
}

#[track_caller]
pub fn is_nil(r: &R) -> bool {
    matches!(r, R::Nil | R::NilArray)
}

/// A single-shard, unlocked ("solo") engine.
pub fn engine_solo() -> Arc<CommandEngine> {
    let shards = Arc::new(ShardManager::solo_plain());
    let pubsub = Arc::new(PubSubBroker::new());
    let engine = Arc::new(CommandEngine::new(shards, pubsub));
    engine.init_self_ref(Arc::downgrade(&engine));
    engine
}

/// A key named `prefix<n>` that lives on another shard than `a` (in a
/// 4-shard engine).
pub fn other_shard_key(a: &str, prefix: &str) -> String {
    let shard = |k: &str| solikv_core::keyspace::hash_slot(k.as_bytes()) as usize % 4;
    (0..)
        .map(|i| format!("{prefix}{i}"))
        .find(|k| shard(k) != shard(a))
        .unwrap()
}

/// `a` and a key on another shard.
pub fn cross_shard_pair(a: &str) -> (String, String) {
    (a.to_string(), other_shard_key(a, "other"))
}

/// Integers of an array reply.
#[track_caller]
pub fn ints(r: &R) -> Vec<i64> {
    arr(r).iter().map(int).collect()
}
