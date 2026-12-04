//! Shard plumbing (expiry and eviction under `WATCH` and keyspace
//! notifications, freezing, nested holds, slot routing, the cluster dump,
//! the active-expiry task) and the replication feed and stream parser.

use bytes::Bytes;
use solikv_core::store::EvictionPolicy;
use solikv_core::CommandResponse;
use solikv_engine::dispatch::{NOTIFY_EVICTED, NOTIFY_EXPIRED, NOTIFY_KEYEVENT, NOTIFY_KEYSPACE};
use solikv_engine::replication::{
    applying_master_stream, ApplyingGuard, ReplFeed, Sink, StreamParser,
};
use solikv_engine::shard::spawn_active_expiry;
use solikv_engine::watch::WatchFlag;
use solikv_engine::{CommandEngine, ShardManager};
use solikv_persist::{FsyncPolicy, PersistStats};
use solikv_pubsub::PubSubBroker;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn b(s: &str) -> Bytes {
    Bytes::from(s.to_string())
}

fn engine_over(shards: ShardManager) -> Arc<CommandEngine> {
    let e = Arc::new(CommandEngine::new(
        Arc::new(shards),
        Arc::new(PubSubBroker::new()),
    ));
    e.init_self_ref(Arc::downgrade(&e));
    e
}

fn run(e: &CommandEngine, cmd: &[&str]) -> CommandResponse {
    let args: Vec<Bytes> = cmd[1..].iter().map(|s| b(s)).collect();
    e.execute(cmd[0], &args)
}

fn int(r: CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => n,
        other => panic!("expected an integer, got {other:?}"),
    }
}

/// Whether `key` is physically in its shard (expired or not: no lazy
/// expiry on this path).
fn present(e: &CommandEngine, key: &str) -> bool {
    e.shards
        .shard_for_key_bytes(key.as_bytes())
        .with_store(|s| s.iter_all().any(|(_, k, _)| k.as_ref() == key.as_bytes()))
}

fn expire_all(e: &CommandEngine) -> usize {
    e.shards
        .all_shards()
        .iter()
        .map(|s| s.active_expire_cycle(Duration::from_millis(10)))
        .sum()
}

fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

// ---------------------------------------------------------------------------
// Expiry, eviction, watchers and notifications
// ---------------------------------------------------------------------------

#[test]
fn a_key_expiring_on_access_marks_its_watchers() {
    let e = engine_over(ShardManager::new(2));
    run(&e, &["SET", "k", "v", "PX", "30"]);
    run(&e, &["HSET", "h", "f", "v", "g", "w"]);
    assert!(matches!(
        run(&e, &["HPEXPIRE", "h", "30", "FIELDS", "1", "f"]),
        CommandResponse::Array(ref v) if matches!(v[..], [CommandResponse::Integer(1)])
    ));
    let (fk, fh) = (
        Arc::new(WatchFlag::default()),
        Arc::new(WatchFlag::default()),
    );
    e.shards.watch().watch(0, b("k"), &fk);
    e.shards.watch().watch(0, b("h"), &fh);
    sleep_ms(60);
    assert!(!fk.is_dirty() && !fh.is_dirty(), "nothing touched them yet");
    // A read finds them expired: that is a change to whoever watches.
    assert!(matches!(run(&e, &["GET", "k"]), CommandResponse::Nil));
    assert!(fk.is_dirty());
    assert!(matches!(run(&e, &["HGET", "h", "f"]), CommandResponse::Nil));
    assert!(fh.is_dirty());
    assert_eq!(int(run(&e, &["HLEN", "h"])), 1);
}

#[test]
fn active_expiry_marks_watchers_and_waits_while_frozen() {
    let e = engine_over(ShardManager::new(2));
    run(&e, &["SET", "a", "v", "PX", "20"]);
    run(&e, &["SET", "keep", "v"]);
    run(&e, &["HSET", "h", "f", "v", "g", "w"]);
    run(&e, &["HPEXPIRE", "h", "20", "FIELDS", "1", "f"]);
    let (fa, fh) = (
        Arc::new(WatchFlag::default()),
        Arc::new(WatchFlag::default()),
    );
    e.shards.watch().watch(0, b("a"), &fa);
    e.shards.watch().watch(0, b("h"), &fh);
    sleep_ms(50);

    // Frozen (shutting down): nothing changes, not even expiry.
    e.shards.freeze();
    assert_eq!(expire_all(&e), 0);
    assert!(present(&e, "a"));
    assert!(!fa.is_dirty());
    e.shards.unfreeze();

    let before = e.shards.expired_keys();
    assert!(expire_all(&e) >= 1);
    assert!(!present(&e, "a"));
    assert!(present(&e, "keep"));
    assert!(fa.is_dirty());
    assert!(e.shards.expired_keys() > before);
    assert!(matches!(run(&e, &["HGET", "h", "f"]), CommandResponse::Nil));
    assert!(fh.is_dirty());
    assert_eq!(int(run(&e, &["HLEN", "h"])), 1);
}

#[test]
fn eviction_counts_and_picks_by_policy() {
    let e = engine_over(ShardManager::new(1));
    run(&e, &["SET", "a", "1"]);
    run(&e, &["SET", "b", "2"]);
    run(&e, &["SET", "c", "3", "EX", "1000"]);
    let shard = e.shards.shard(0);
    assert_eq!(shard.evictable(EvictionPolicy::AllKeysRandom), 3);
    assert_eq!(shard.evictable(EvictionPolicy::VolatileRandom), 1);
    // The only key with a TTL goes first under volatile-ttl...
    assert_eq!(
        shard.evict_one(EvictionPolicy::VolatileTtl, 5),
        Some((0, b("c")))
    );
    // ... and then there is none left to evict that way.
    assert_eq!(shard.evict_one(EvictionPolicy::VolatileTtl, 5), None);
    assert_eq!(shard.evictable(EvictionPolicy::VolatileRandom), 0);
    assert_eq!(int(run(&e, &["DBSIZE"])), 2);
}

#[test]
fn server_side_removals_publish_keyspace_events_for_the_enabled_classes() {
    let pubsub = Arc::new(PubSubBroker::new());
    let flags = Arc::new(AtomicU16::new(
        NOTIFY_KEYSPACE | NOTIFY_KEYEVENT | NOTIFY_EXPIRED | NOTIFY_EVICTED,
    ));
    let shards = ShardManager::with_notifications(2, pubsub.clone(), flags.clone());
    let e = Arc::new(
        CommandEngine::new(Arc::new(shards), pubsub.clone()).with_notify_flags(flags.clone()),
    );
    e.init_self_ref(Arc::downgrade(&e));

    let mut space = pubsub.subscribe(b("__keyspace@0__:k"));
    let mut expired = pubsub.subscribe(b("__keyevent@0__:expired"));
    let mut evicted = pubsub.subscribe(b("__keyevent@0__:evicted"));
    run(&e, &["SET", "k", "v", "PX", "10"]);
    sleep_ms(30);
    assert!(expire_all(&e) >= 1);
    assert_eq!(space.try_recv().unwrap().message, b("expired"));
    assert_eq!(expired.try_recv().unwrap().message, b("k"));

    run(&e, &["SET", "gone", "v"]);
    let shard = e.shards.shard_for_key_bytes(b"gone");
    assert_eq!(
        shard.evict_one(EvictionPolicy::AllKeysRandom, 5),
        Some((0, b("gone")))
    );
    assert_eq!(evicted.try_recv().unwrap().message, b("gone"));

    // Without the `x` class, an expiry is not announced.
    flags.store(
        NOTIFY_KEYSPACE | NOTIFY_KEYEVENT,
        std::sync::atomic::Ordering::Relaxed,
    );
    run(&e, &["SET", "k", "v", "PX", "10"]);
    sleep_ms(30);
    assert!(expire_all(&e) >= 1);
    assert!(space.try_recv().is_err());
    assert!(expired.try_recv().is_err());
}

// ---------------------------------------------------------------------------
// Holds, routing, the log writer, the cluster dump
// ---------------------------------------------------------------------------

#[test]
fn nested_holds_add_only_the_missing_shards() {
    let e = engine_over(ShardManager::new(4));
    let m = &e.shards;
    let key_on = |i: usize| {
        (0..)
            .map(|n| format!("key{n}"))
            .find(|k| m.shard_index_for_key(k.as_bytes()) == i)
            .unwrap()
    };
    let (k0, k1) = (key_on(0), key_on(1));
    run(&e, &["SET", &k0, "zero"]);
    run(&e, &["SET", &k1, "one"]);
    assert!(!m.holding());

    let outer = m.lock_shards([0]);
    assert!(m.holding() && m.is_held(0) && !m.is_held(1));
    let inner = m.lock_shards([0, 1]);
    assert!(m.is_held(0) && m.is_held(1));
    // Reads and commands go through the held locks.
    assert_eq!(m.shard(1).with_store(|s| s.dbsize()), 1);
    assert!(matches!(run(&e, &["GET", &k1]), CommandResponse::BulkString(v) if v == "one"));
    drop(inner);
    assert!(
        m.is_held(0) && !m.is_held(1),
        "the inner hold's own shard went"
    );
    drop(outer);
    assert!(!m.holding() && !m.is_held(0));
}

#[test]
fn shards_route_slots_and_take_one_log_writer() {
    let m = ShardManager::new(4);
    assert!(!m.is_solo() && !m.shard(0).is_solo());
    assert_eq!(m.shard(3).index(), 3);
    assert_eq!(m.shard_for_slot(6).index(), 2);
    let one = ShardManager::new(1);
    assert_eq!(one.shard_for_slot(9999).index(), 0);
    let solo = ShardManager::solo_plain();
    assert!(solo.is_solo() && solo.shard(0).is_solo());
    assert_eq!(solo.shard_for_slot(9).index(), 0);
    assert_eq!(solo.shard_index_for_key(b"anything"), 0);

    let dir = std::env::temp_dir().join(format!("solikv-cov-engine-writer-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let w = solikv_persist::aof::spawn_aof_writer(
        &dir,
        1,
        1,
        FsyncPolicy::No,
        Arc::new(PersistStats::new()),
    )
    .unwrap();
    assert!(one.aof().is_none());
    assert!(one.attach_aof(w.clone()));
    assert!(!one.attach_aof(w), "a writer is attached once");
    assert!(one.aof().is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_cluster_dump_lists_database_zero_with_types_and_expiries() {
    let e = engine_over(ShardManager::new(3));
    run(&e, &["SET", "s", "v"]);
    run(&e, &["RPUSH", "l", "a"]);
    run(&e, &["HSET", "h", "f", "v"]);
    run(&e, &["SADD", "st", "m"]);
    run(&e, &["ZADD", "z", "1", "m"]);
    run(&e, &["PFADD", "hll", "a"]);
    assert!(!run(&e, &["BF.ADD", "bf", "x"]).is_error());
    run(&e, &["XADD", "x", "1-1", "f", "v"]);
    run(&e, &["SET", "exp", "v", "EX", "1000"]);
    e.execute_in_db(1, "SET", &[b("elsewhere"), b("v")]);

    let mut dump = e.shards.scan_all();
    dump.sort_by(|a, b| a.0.cmp(&b.0));
    let got: Vec<(String, String, bool)> = dump
        .into_iter()
        .map(|(k, t, exp)| (String::from_utf8_lossy(&k).to_string(), t, exp.is_some()))
        .collect();
    let want: Vec<(String, String, bool)> = [
        ("bf", "bloom", false),
        ("exp", "string", true),
        ("h", "hash", false),
        ("hll", "hll", false),
        ("l", "list", false),
        ("s", "string", false),
        ("st", "set", false),
        ("x", "stream", false),
        ("z", "zset", false),
    ]
    .iter()
    .map(|(k, t, e)| (k.to_string(), t.to_string(), *e))
    .collect();
    assert_eq!(got, want);
}

#[tokio::test]
async fn the_active_expiry_task_skips_cycles_while_disabled() {
    let e = engine_over(ShardManager::new(2));
    e.shards.set_active_expire(false);
    assert!(!e.shards.active_expire_enabled());
    let task = spawn_active_expiry(e.shards.clone(), 100);
    assert_eq!(e.shards.hz(), 100);
    run(&e, &["SET", "k", "v", "PX", "10"]);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(present(&e, "k"), "no cycle ran");

    e.shards.set_active_expire(true);
    let deadline = Instant::now() + Duration::from_secs(5);
    while present(&e, "k") {
        assert!(Instant::now() < deadline, "the key never expired");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    task.abort();
}

// ---------------------------------------------------------------------------
// The replication feed
// ---------------------------------------------------------------------------

fn sink(feed: &ReplFeed) -> Arc<Sink> {
    Arc::new(Sink {
        id: feed.next_sink_id(),
        notify: Arc::new(tokio::sync::Notify::new()),
        ack: Arc::new(AtomicU64::new(0)),
        addr: "127.0.0.1".into(),
        listening_port: 0,
        online: Arc::new(AtomicBool::new(false)),
        last_ack_ms: Arc::new(AtomicU64::new(solikv_core::now_millis())),
    })
}

fn rec(args: &[&str]) -> Vec<u8> {
    let rest: Vec<&[u8]> = args[1..].iter().map(|a| a.as_bytes()).collect();
    solikv_persist::aof::encode_command(args[0].as_bytes(), &rest)
}

#[test]
fn a_smaller_backlog_keeps_only_the_newest_bytes() {
    let f = ReplFeed::new();
    let s = sink(&f);
    f.register_full(&s);
    let value = "x".repeat(40);
    for i in 0..1000 {
        f.record(0, 0, &rec(&["SET", &format!("k{i}"), &value]), false);
    }
    let (active, _, len) = f.backlog_info();
    assert!(active && len > 32 * 1024);
    f.set_backlog_size(1); // clamped to the 16 KiB minimum
    assert_eq!(f.backlog_size(), 16 * 1024);
    let (_, first, len) = f.backlog_info();
    assert_eq!(len, 16 * 1024);
    assert_eq!(first, f.offset() - len + 1);
}

#[test]
fn records_outside_a_block_and_odd_records_go_straight_out() {
    let f = ReplFeed::new();
    let s = sink(&f);
    f.register_full(&s);
    f.record(0, 0, &rec(&["SET", "a", "1"]), false);
    f.take(&s).unwrap();

    // "Held" with no block open on this thread: written at once.
    let r = rec(&["SET", "b", "2"]);
    let before = f.offset();
    f.record(0, 0, &r, true);
    assert_eq!(f.offset(), before + r.len() as u64);
    assert_eq!(f.take(&s).unwrap(), r);

    // Whole-keyspace records are sent for shard 0 only.
    let before = f.offset();
    f.record(1, 0, &rec(&["FLUSHALL"]), false);
    assert_eq!(f.offset(), before);
    f.record(0, 0, &rec(&["FLUSHALL"]), false);
    assert!(f.offset() > before);
    f.take(&s).unwrap();

    // Records that do not parse as a command are not whole-keyspace ones.
    let before = f.offset();
    f.record(1, 0, b"no newline at all", false);
    f.record(1, 0, b"*1\r\n", false);
    assert_eq!(f.offset(), before + 17 + 4);
    assert_eq!(f.take(&s).unwrap(), b"no newline at all*1\r\n".to_vec());
}

#[test]
fn a_replica_over_its_output_limit_is_cut_off() {
    let f = ReplFeed::new();
    let (s1, s2) = (sink(&f), sink(&f));
    f.register_full(&s1);
    f.register_full(&s2);
    assert_eq!(f.connected(), 2);
    f.set_output_limit(10, 0, 0);
    f.record(0, 0, &rec(&["SET", "a", "1"]), false);
    assert!(f.take(&s1).is_none(), "over the limit");
    f.record(0, 0, &rec(&["SET", "b", "2"]), false);
    assert!(f.take(&s2).is_none());
    assert_eq!(f.connected(), 2, "registered until the link drops");
    f.unregister(&s1);
    f.unregister(&s1);
    assert_eq!(f.connected(), 1);
}

#[test]
fn a_multi_shard_hold_sends_its_writes_as_one_block_or_nothing() {
    let e = engine_over(ShardManager::new(4));
    let feed = e.shards.repl().clone();
    let s = sink(&feed);
    feed.register_full(&s);
    // A hold that wrote nothing sends nothing.
    let before = feed.offset();
    drop(e.shards.lock_all());
    assert_eq!(feed.offset(), before);

    // One that wrote to several shards: MULTI … EXEC.
    feed.take(&s).unwrap();
    {
        let _held = e.shards.lock_all();
        run(&e, &["SET", "a", "1"]);
        run(&e, &["SET", "b", "2"]);
    }
    let out = String::from_utf8(feed.take(&s).unwrap()).unwrap();
    let multi = out.find("MULTI").expect("a block");
    let exec = out.find("EXEC").expect("closed");
    assert!(multi < out.find("$1\r\na\r\n").unwrap());
    assert!(exec > out.find("$1\r\nb\r\n").unwrap());
}

#[test]
fn without_a_log_writes_still_reach_the_replication_stream() {
    let e = engine_over(ShardManager::new(2));
    assert!(e.shards.aof().is_none());
    let feed = e.shards.repl().clone();
    let s = sink(&feed);
    feed.register_full(&s);
    let big = "v".repeat(70 * 1024);
    run(&e, &["SET", "big", &big]);
    run(&e, &["SET", "small", "1"]);
    let out = feed.take(&s).unwrap();
    let mut want = rec(&["SELECT", "0"]);
    want.extend(rec(&["SET", "big", &big]));
    want.extend(rec(&["SET", "small", "1"]));
    assert_eq!(out, want);
    assert_eq!(feed.offset(), want.len() as u64);
}

#[test]
fn applying_guards_nest() {
    assert!(!applying_master_stream());
    {
        let _outer = ApplyingGuard::default();
        assert!(applying_master_stream());
        {
            let _inner = ApplyingGuard::new();
            assert!(applying_master_stream());
        }
        assert!(applying_master_stream(), "restored to the outer state");
    }
    assert!(!applying_master_stream());
}

// ---------------------------------------------------------------------------
// The replication stream parser
// ---------------------------------------------------------------------------

type Parsed = Result<Option<(Vec<Bytes>, Vec<u8>)>, String>;

fn args_of(r: Parsed) -> Vec<String> {
    r.unwrap()
        .expect("a whole command")
        .0
        .iter()
        .map(|a| String::from_utf8_lossy(a).to_string())
        .collect()
}

#[test]
fn the_stream_parser_waits_for_whole_commands() {
    let mut p = StreamParser::new();
    assert!(p.next_command().unwrap().is_none());
    // Inline lines (keepalives, or a command written inline).
    p.push(b"PIN");
    assert!(p.next_command().unwrap().is_none());
    assert_eq!(p.buffered(), 3);
    p.push(b"G now\r\n");
    let (args, raw) = p.next_command().unwrap().unwrap();
    assert_eq!(args, vec![b("PING"), b("now")]);
    assert_eq!(raw, b"PING now\r\n".to_vec());
    p.push(b"\n");
    let (args, raw) = p.next_command().unwrap().unwrap();
    assert!(args.is_empty());
    assert_eq!(raw, b"\n".to_vec());

    // A RESP command arriving a few bytes at a time.
    for piece in [&b"*2"[..], b"\r", b"\n", b"$3\r", b"\nGET", b"\r\n$1\r\n"] {
        p.push(piece);
        assert!(p.next_command().unwrap().is_none(), "{piece:?}");
    }
    p.push(b"k\r\n");
    assert_eq!(args_of(p.next_command()), vec!["GET", "k"]);
    assert_eq!(p.buffered(), 0);
}

#[test]
fn the_stream_parser_rejects_what_no_master_sends() {
    let bad: &[(&[u8], &str)] = &[
        (b"*2000000\r\n", "arguments in one command"),
        (b"*1\r\n$2000000000\r\n", "argument of"),
        (b"*1\r\n:3\r\n", "expected"),
        (
            b"*1234567890123456789012345678901234567890",
            "header too long",
        ),
        (b"*x\r\n", "bad length"),
    ];
    for (input, want) in bad {
        let mut p = StreamParser::new();
        p.push(input);
        let e = p.next_command().unwrap_err();
        assert!(e.contains(want), "{input:?}: {e}");
    }
}

#[test]
fn the_stream_parser_reclaims_what_it_has_consumed() {
    let mut p = StreamParser::new();
    let big = "x".repeat(70_000);
    let mut input = format!("*1\r\n${}\r\n{}\r\n", big.len(), big).into_bytes();
    input.extend_from_slice(b"*1\r\n$4\r\nPI");
    p.push(&input);
    let (args, raw) = p.next_command().unwrap().unwrap();
    assert_eq!(args[0].len(), 70_000);
    assert_eq!(raw.len(), 70_000 + 14);
    assert!(p.next_command().unwrap().is_none());
    // Most of the buffer is consumed: the next push compacts it.
    p.push(b"NG\r\n");
    assert_eq!(p.buffered(), 14);
    assert_eq!(args_of(p.next_command()), vec!["PING"]);
    // Everything consumed: the next push starts over.
    p.push(b"*1\r\n$4\r\nPING\r\n");
    assert_eq!(args_of(p.next_command()), vec!["PING"]);
}
