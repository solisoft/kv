//! Persistence driven through the engine's public API: turning the log on and
//! off at runtime, snapshots and rewrites that fail or must wait for another
//! snapshot, solo-mode captures, corrupt or hand-written files on startup,
//! the migration of `functions.lib`, and the log records the engine writes
//! for commands whose effect depends on the clock or on their reply.

use bytes::Bytes;
use solikv_core::CommandResponse;
use solikv_engine::persistence::{begin_snapshot_everywhere, insert_routed, snapshot_step};
use solikv_engine::{CommandEngine, PersistConfig, Persistence, ShardManager};
use solikv_persist::aof::{self, Manifest, AOF_DIRNAME};
use solikv_persist::{rdb, FsyncPolicy};
use solikv_pubsub::PubSubBroker;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// A directory removed on drop.
struct TmpDir(PathBuf);

impl TmpDir {
    fn new(tag: &str) -> Self {
        static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "solikv-cov-engine-{}-{}-{}",
            tag,
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }

    fn aof(&self) -> PathBuf {
        self.0.join(AOF_DIRNAME)
    }
}

impl Drop for TmpDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn cfg(dir: &Path, appendonly: bool) -> PersistConfig {
    PersistConfig {
        dir: dir.to_path_buf(),
        dbfilename: "dump".into(),
        appendonly,
        fsync: FsyncPolicy::Everysec,
        auto_rewrite_percentage: 0,
        auto_rewrite_min_size: 0,
        save: vec![(300, 1)],
    }
}

/// An engine over `shards` with `persistence`, not loaded yet.
fn engine_with(shards: ShardManager, persistence: Arc<Persistence>) -> Arc<CommandEngine> {
    let engine = Arc::new(
        CommandEngine::new(Arc::new(shards), Arc::new(PubSubBroker::new()))
            .with_persistence(persistence),
    );
    engine.init_self_ref(Arc::downgrade(&engine));
    engine
}

fn engine(dir: &Path, shards: ShardManager, appendonly: bool) -> Arc<CommandEngine> {
    engine_with(shards, Arc::new(Persistence::new(cfg(dir, appendonly))))
}

/// An engine over `shards`, loaded from `dir`.
fn start(dir: &Path, shards: ShardManager, appendonly: bool) -> Arc<CommandEngine> {
    let e = engine(dir, shards, appendonly);
    e.load_persisted().expect("load");
    e
}

fn stop(e: &CommandEngine) {
    e.shutdown(Some(false)).expect("shutdown");
}

fn b(s: &str) -> Bytes {
    Bytes::from(s.to_string())
}

fn run(e: &CommandEngine, cmd: &[&str]) -> CommandResponse {
    let args: Vec<Bytes> = cmd[1..].iter().map(|s| b(s)).collect();
    e.execute(&cmd[0].to_uppercase(), &args)
}

fn in_db(e: &CommandEngine, db: u32, cmd: &[&str]) -> CommandResponse {
    let args: Vec<Bytes> = cmd[1..].iter().map(|s| b(s)).collect();
    e.execute_in_db(db, &cmd[0].to_uppercase(), &args)
}

fn text(r: CommandResponse) -> Option<String> {
    match r {
        CommandResponse::BulkString(v) => Some(String::from_utf8_lossy(&v).to_string()),
        CommandResponse::Nil => None,
        other => panic!("expected a bulk string, got {other:?}"),
    }
}

fn get(e: &CommandEngine, key: &str) -> Option<String> {
    text(run(e, &["GET", key]))
}

fn get_in(e: &CommandEngine, db: u32, key: &str) -> Option<String> {
    text(in_db(e, db, &["GET", key]))
}

fn int(r: CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => n,
        other => panic!("expected an integer, got {other:?}"),
    }
}

fn ints(r: CommandResponse) -> Vec<i64> {
    match r {
        CommandResponse::Array(items) => items.into_iter().map(int).collect(),
        other => panic!("expected an array, got {other:?}"),
    }
}

fn is_ok(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Ok | CommandResponse::SimpleString(_))
}

fn err(r: CommandResponse) -> String {
    match r {
        CommandResponse::Error(e) => e,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// Poll `cond` until it holds (20 s at most).
fn wait_for(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

async fn wait_for_async(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Wait for the running log rewrite; whether it succeeded.
fn wait_rewrite(e: &CommandEngine) -> bool {
    let s = &e.persistence().stats;
    wait_for("the rewrite", || {
        !s.aof_rewrite_in_progress.load(Ordering::Acquire)
    });
    s.aof_last_rewrite_ok.load(Ordering::Relaxed)
}

/// Wait for the running background save; whether it succeeded.
fn wait_bgsave(e: &CommandEngine) -> bool {
    let s = &e.persistence().stats;
    wait_for("the background save", || {
        !s.rdb_bgsave_in_progress.load(Ordering::Acquire)
    });
    s.rdb_last_bgsave_ok.load(Ordering::Relaxed)
}

fn manifest(dir: &TmpDir) -> Manifest {
    Manifest::load(&dir.aof()).unwrap().expect("a manifest")
}

/// Every incremental log of the directory, concatenated.
fn all_logs(dir: &TmpDir) -> String {
    let mut out = Vec::new();
    let mut names: Vec<PathBuf> = std::fs::read_dir(dir.aof())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.to_string_lossy().ends_with(".aof"))
        .collect();
    names.sort();
    for p in names {
        out.extend(std::fs::read(p).unwrap());
    }
    String::from_utf8_lossy(&out).to_string()
}

fn mset(e: &CommandEngine, from: usize, to: usize) {
    let mut cmd = vec!["MSET".to_string()];
    for i in from..to {
        cmd.push(format!("k{i}"));
        cmd.push(format!("v{i}"));
    }
    let refs: Vec<&str> = cmd.iter().map(String::as_str).collect();
    assert!(is_ok(&run(e, &refs)));
}

/// Run shard `i`'s snapshot (begun elsewhere) to its end.
fn finish_snapshot(shards: &ShardManager, i: usize) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let (chunk, done) = snapshot_step(shards, i);
        body.extend_from_slice(&chunk);
        if done {
            return body;
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

// ---------------------------------------------------------------------------
// The log turned on and off at runtime
// ---------------------------------------------------------------------------

#[test]
fn the_log_turned_on_at_runtime_starts_from_the_dataset() {
    let dir = TmpDir::new("enable");
    let e = start(&dir.0, ShardManager::new(3), false);
    run(&e, &["SET", "a", "1"]);
    run(&e, &["RPUSH", "l", "x", "y"]);
    let p = e.persistence().clone();
    assert!(e.shards.aof().is_none());

    p.enable_aof(&e.shards).unwrap();
    assert!(wait_rewrite(&e), "the rewrite that starts the log");
    assert!(p.config().appendonly);
    assert!(p.stats.aof_enabled.load(Ordering::Relaxed));
    assert!(e.shards.aof_on().is_some());
    let m = manifest(&dir);
    assert_eq!((m.shards, m.base, m.incrs.clone()), (3, Some(1), vec![1]));

    // Already on: nothing to start.
    let rewrites = p.stats.aof_rewrites.load(Ordering::Relaxed);
    p.enable_aof(&e.shards).unwrap();
    assert_eq!(p.stats.aof_rewrites.load(Ordering::Relaxed), rewrites);
    run(&e, &["SET", "b", "2"]);

    // Off again: what follows is in no log.
    assert!(is_ok(&run(&e, &["CONFIG", "SET", "appendonly", "no"])));
    assert!(!p.config().appendonly);
    assert!(e.shards.aof_on().is_none());
    run(&e, &["SET", "c", "3"]);
    stop(&e);

    let e = start(&dir.0, ShardManager::new(3), true);
    assert_eq!(get(&e, "a").as_deref(), Some("1"));
    assert_eq!(get(&e, "b").as_deref(), Some("2"));
    assert_eq!(get(&e, "c"), None);
    assert_eq!(int(run(&e, &["LLEN", "l"])), 2);
}

#[test]
fn the_log_turned_on_again_starts_at_a_generation_no_file_has_used() {
    let dir = TmpDir::new("reenable");
    let e = start(&dir.0, ShardManager::new(2), true);
    run(&e, &["SET", "a", "1"]);
    assert!(is_ok(&run(&e, &["BGREWRITEAOF"])));
    assert!(wait_rewrite(&e));
    assert_eq!(manifest(&dir).base, Some(2));

    assert!(is_ok(&run(&e, &["CONFIG", "SET", "appendonly", "no"])));
    run(&e, &["SET", "b", "2"]);
    // A file left from some older log, numbered past the manifest.
    let stray = dir.aof().join("appendonly.9.incr.0.aof");
    std::fs::write(&stray, b"").unwrap();
    assert!(is_ok(&run(&e, &["CONFIG", "SET", "appendonly", "yes"])));
    assert!(wait_rewrite(&e));
    let m = manifest(&dir);
    assert_eq!((m.base, m.incrs.clone()), (Some(10), vec![10]));
    assert!(!stray.exists(), "files the new manifest does not name go");
    assert!(!aof::incr_path(&dir.aof(), 2, 0).exists());
    run(&e, &["SET", "c", "3"]);
    stop(&e);

    let e = start(&dir.0, ShardManager::new(2), true);
    for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
        assert_eq!(get(&e, k).as_deref(), Some(v), "{k}");
    }
}

#[test]
fn the_log_cannot_start_where_its_directory_cannot_be() {
    let dir = TmpDir::new("enable-fail");
    std::fs::write(dir.aof(), b"a file where the log directory goes").unwrap();
    let e = start(&dir.0, ShardManager::new(2), false);
    run(&e, &["SET", "a", "1"]);
    let p = e.persistence();
    assert_eq!(
        p.enable_aof(&e.shards).unwrap_err(),
        "ERR could not start the append-only file"
    );
    assert!(!p.stats.aof_rewrite_in_progress.load(Ordering::Relaxed));
    assert!(!p.stats.aof_last_rewrite_ok.load(Ordering::Relaxed));
    assert!(!p.config().appendonly);
    assert!(e.shards.aof_on().is_none());
    // The server carries on without it.
    assert!(is_ok(&run(&e, &["SET", "b", "2"])));
    assert_eq!(get(&e, "b").as_deref(), Some("2"));
}

#[test]
fn a_rewrite_or_save_already_running_refuses_another() {
    let dir = TmpDir::new("busy");
    let e = start(&dir.0, ShardManager::new(2), true);
    let p = e.persistence().clone();
    let s = &p.stats;

    s.rdb_bgsave_in_progress.store(true, Ordering::Release);
    assert!(err(run(&e, &["BGSAVE"])).contains("already in progress"));
    s.rdb_bgsave_in_progress.store(false, Ordering::Release);

    s.aof_rewrite_in_progress.store(true, Ordering::Release);
    assert!(err(run(&e, &["BGREWRITEAOF"])).contains("already in progress"));
    assert!(p
        .disable_aof(&e.shards)
        .unwrap_err()
        .contains("try again when it ends"));
    assert!(p.config().appendonly, "still on");
    s.aof_rewrite_in_progress.store(false, Ordering::Release);

    p.disable_aof(&e.shards).unwrap();
    s.aof_rewrite_in_progress.store(true, Ordering::Release);
    assert_eq!(
        p.enable_aof(&e.shards).unwrap_err(),
        "ERR Background append only file rewriting already in progress"
    );
    assert!(!p.config().appendonly);
    s.aof_rewrite_in_progress.store(false, Ordering::Release);
    p.enable_aof(&e.shards).unwrap();
    assert!(wait_rewrite(&e));
    assert!(p.config().appendonly);
}

#[test]
fn the_log_rewrites_itself_once_it_has_grown_enough() {
    let dir = TmpDir::new("auto");
    let e = start(&dir.0, ShardManager::new(1), true);
    let p = e.persistence().clone();
    let s = &p.stats;
    // Percentage 0: never.
    s.aof_base_size.store(1000, Ordering::Relaxed);
    s.aof_current_size.store(1_000_000, Ordering::Relaxed);
    assert!(!p.should_auto_rewrite());

    assert!(is_ok(&run(
        &e,
        &["CONFIG", "SET", "auto-aof-rewrite-percentage", "100"]
    )));
    assert!(is_ok(&run(
        &e,
        &["CONFIG", "SET", "auto-aof-rewrite-min-size", "1kb"]
    )));
    assert_eq!(p.config().auto_rewrite_percentage, 100);
    assert_eq!(p.config().auto_rewrite_min_size, 1024);
    s.aof_current_size.store(1500, Ordering::Relaxed);
    assert!(!p.should_auto_rewrite(), "grown by 50%");
    s.aof_current_size.store(2000, Ordering::Relaxed);
    assert!(p.should_auto_rewrite(), "doubled");
    s.aof_rewrite_in_progress.store(true, Ordering::Relaxed);
    assert!(!p.should_auto_rewrite(), "one is running");
    s.aof_rewrite_in_progress.store(false, Ordering::Relaxed);
    p.set_auto_rewrite(None, Some(10_000));
    assert!(!p.should_auto_rewrite(), "under the minimum size");
    p.set_auto_rewrite(None, Some(0));
    assert!(p.should_auto_rewrite());
    p.disable_aof(&e.shards).unwrap();
    assert!(!p.should_auto_rewrite(), "no log");
}

// ---------------------------------------------------------------------------
// Rewrites and snapshots that fail
// ---------------------------------------------------------------------------

#[test]
fn a_rewrite_that_fails_loses_nothing_and_the_next_one_succeeds() {
    let dir = TmpDir::new("rewrite-fail");
    let e = start(&dir.0, ShardManager::new(2), true);
    run(&e, &["SET", "a", "1"]);
    let rewrites = e.persistence().stats.aof_rewrites.load(Ordering::Relaxed);
    // The next base cannot be renamed into place.
    let blocker = aof::base_path(&dir.aof(), 2);
    std::fs::create_dir_all(blocker.join("in-the-way")).unwrap();
    assert!(is_ok(&run(&e, &["BGREWRITEAOF"])));
    assert!(!wait_rewrite(&e), "the rewrite failed");
    assert_eq!(
        e.persistence().stats.aof_rewrites.load(Ordering::Relaxed),
        rewrites
    );
    // Its generation's logs are still listed, after the old one.
    let m = manifest(&dir);
    assert_eq!((m.base, m.incrs.clone()), (Some(1), vec![1, 2]));
    run(&e, &["SET", "b", "2"]);
    stop(&e);

    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(get(&e, "a").as_deref(), Some("1"));
    assert_eq!(get(&e, "b").as_deref(), Some("2"));
    std::fs::remove_dir_all(&blocker).unwrap();
    assert!(is_ok(&run(&e, &["BGREWRITEAOF"])));
    assert!(wait_rewrite(&e));
    let m = manifest(&dir);
    assert_eq!((m.base, m.incrs.clone()), (Some(3), vec![3]));
    run(&e, &["SET", "c", "3"]);
    stop(&e);

    let e = start(&dir.0, ShardManager::new(2), true);
    for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
        assert_eq!(get(&e, k).as_deref(), Some(v), "{k}");
    }
}

#[test]
fn a_rewrite_that_cannot_list_its_generation_does_not_start() {
    let dir = TmpDir::new("rewrite-prep");
    let e = start(&dir.0, ShardManager::new(2), true);
    run(&e, &["SET", "a", "1"]);
    e.shards.aof().unwrap().sync().unwrap();
    let moved = dir.0.join("moved");
    std::fs::rename(dir.aof(), &moved).unwrap();
    std::fs::write(dir.aof(), b"not a directory").unwrap();
    assert!(err(run(&e, &["BGREWRITEAOF"])).contains("could not start"));
    let s = &e.persistence().stats;
    assert!(!s.aof_rewrite_in_progress.load(Ordering::Relaxed));
    assert!(!s.aof_last_rewrite_ok.load(Ordering::Relaxed));
    std::fs::remove_file(dir.aof()).unwrap();
    std::fs::rename(&moved, dir.aof()).unwrap();
    run(&e, &["SET", "b", "2"]);
    stop(&e);

    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(get(&e, "a").as_deref(), Some("1"));
    assert_eq!(get(&e, "b").as_deref(), Some("2"));
    assert_eq!(manifest(&dir).incrs, vec![1]);
}

#[test]
fn a_snapshot_that_cannot_be_written_fails_every_way_it_is_taken() {
    let dir = TmpDir::new("save-fail");
    let e = start(&dir.0, ShardManager::new(2), false);
    run(&e, &["SET", "a", "1"]);
    let blocker = dir.0.join("dump.rdb");
    std::fs::create_dir_all(blocker.join("in-the-way")).unwrap();

    assert!(matches!(
        run(&e, &["BGSAVE"]),
        CommandResponse::SimpleString(ref s) if s == "Background saving started"
    ));
    assert!(!wait_bgsave(&e), "the background save failed");
    assert!(run(&e, &["SAVE"]).is_error());
    // A shutdown whose final save fails leaves the server running.
    assert!(e.shutdown(Some(true)).is_err());
    assert!(is_ok(&run(&e, &["SET", "a", "2"])));
    assert_eq!(get(&e, "a").as_deref(), Some("2"));

    std::fs::remove_dir_all(&blocker).unwrap();
    assert!(is_ok(&run(&e, &["SAVE"])));
    assert!(e.shutdown(Some(true)).is_ok());
    assert!(run(&e, &["SET", "a", "3"]).is_error(), "frozen");
    let e = start(&dir.0, ShardManager::new(2), false);
    assert_eq!(get(&e, "a").as_deref(), Some("2"));
}

// ---------------------------------------------------------------------------
// Solo mode and snapshots that wait for another
// ---------------------------------------------------------------------------

#[test]
fn a_solo_store_outside_a_runtime_is_captured_whole() {
    let dir = TmpDir::new("solo-whole");
    let e = start(&dir.0, ShardManager::solo_plain(), true);
    run(&e, &["SET", "a", "1"]);
    run(&e, &["RPUSH", "l", "x"]);
    assert!(is_ok(&run(&e, &["SAVE"])));
    assert!(dir.0.join("dump.rdb").exists());
    run(&e, &["SET", "s", "saved-by-bgsave"]);
    assert!(is_ok(&run(&e, &["BGSAVE"])));
    assert!(wait_bgsave(&e));
    assert!(is_ok(&run(&e, &["BGREWRITEAOF"])));
    assert!(wait_rewrite(&e));
    let m = manifest(&dir);
    assert_eq!((m.shards, m.base, m.incrs.clone()), (1, Some(2), vec![2]));
    run(&e, &["SET", "b", "2"]);
    stop(&e);

    let e = start(&dir.0, ShardManager::solo_plain(), true);
    assert_eq!(get(&e, "a").as_deref(), Some("1"));
    assert_eq!(get(&e, "b").as_deref(), Some("2"));
    assert_eq!(int(run(&e, &["LLEN", "l"])), 1);
    stop(&e);
    // The snapshot holds what the BGSAVE saw.
    let e = start(&dir.0, ShardManager::solo_plain(), false);
    assert_eq!(get(&e, "s").as_deref(), Some("saved-by-bgsave"));
    assert_eq!(get(&e, "b"), None);
}

#[test]
fn a_solo_background_capture_waits_for_a_running_snapshot() {
    let dir = TmpDir::new("solo-steps");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let e = start(&dir.0, ShardManager::solo_plain(), true);
        mset(&e, 0, 3000);
        let s = e.persistence().stats.clone();

        // A replica's full sync holds the snapshot slot.
        let mut registered = false;
        assert!(begin_snapshot_everywhere(&e.shards, || registered = true));
        assert!(registered);
        assert!(!begin_snapshot_everywhere(&e.shards, || panic!(
            "only one snapshot at a time"
        )));

        assert!(is_ok(&run(&e, &["BGSAVE"])));
        tokio::time::sleep(Duration::from_millis(70)).await;
        assert!(
            s.rdb_bgsave_in_progress.load(Ordering::Acquire),
            "the save waits for the slot"
        );
        let body = finish_snapshot(&e.shards, 0);
        assert!(body.len() > 3000 * 4, "{} bytes", body.len());
        wait_for_async("the background save", || {
            !s.rdb_bgsave_in_progress.load(Ordering::Acquire)
        })
        .await;
        assert!(s.rdb_last_bgsave_ok.load(Ordering::Relaxed));

        // The log rewrite waits the same way.
        assert!(begin_snapshot_everywhere(&e.shards, || ()));
        assert!(is_ok(&run(&e, &["BGREWRITEAOF"])));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(s.aof_rewrite_in_progress.load(Ordering::Acquire));
        finish_snapshot(&e.shards, 0);
        wait_for_async("the rewrite", || {
            !s.aof_rewrite_in_progress.load(Ordering::Acquire)
        })
        .await;
        assert!(s.aof_last_rewrite_ok.load(Ordering::Relaxed));
        assert_eq!(manifest(&dir).base, Some(2));
        run(&e, &["SET", "after", "1"]);
        stop(&e);
    });
    let e = start(&dir.0, ShardManager::solo_plain(), true);
    assert_eq!(int(run(&e, &["DBSIZE"])), 3001);
    assert_eq!(get(&e, "k2999").as_deref(), Some("v2999"));
    stop(&e);
    let e = start(&dir.0, ShardManager::solo_plain(), false);
    assert_eq!(int(run(&e, &["DBSIZE"])), 3000);
}

#[test]
fn a_solo_capture_nobody_reads_frees_the_snapshot_slot() {
    let dir = TmpDir::new("solo-abandon");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let e = start(&dir.0, ShardManager::solo_plain(), false);
        mset(&e, 0, 100);
        let s = e.persistence().stats.clone();
        // The save cannot create its temporary file.
        let blocker = dir.0.join("dump.rdb.tmp");
        std::fs::create_dir_all(blocker.join("in-the-way")).unwrap();
        assert!(is_ok(&run(&e, &["BGSAVE"])));
        // The writer thread fails before reading a step.
        wait_for("the failed save", || {
            !s.rdb_bgsave_in_progress.load(Ordering::Acquire)
        });
        assert!(!s.rdb_last_bgsave_ok.load(Ordering::Relaxed));
        // The stepping task then finds nobody listening and gives up.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(begin_snapshot_everywhere(&e.shards, || ()), "slot freed");
        finish_snapshot(&e.shards, 0);

        std::fs::remove_dir_all(&blocker).unwrap();
        assert!(is_ok(&run(&e, &["BGSAVE"])));
        wait_for_async("the background save", || {
            !s.rdb_bgsave_in_progress.load(Ordering::Acquire)
        })
        .await;
        assert!(s.rdb_last_bgsave_ok.load(Ordering::Relaxed));
    });
    let e = start(&dir.0, ShardManager::solo_plain(), false);
    assert_eq!(int(run(&e, &["DBSIZE"])), 100);
}

#[test]
fn a_locked_shard_snapshot_waits_for_a_running_one() {
    let dir = TmpDir::new("stepped-wait");
    let e = start(&dir.0, ShardManager::new(2), true);
    mset(&e, 0, 2000);

    // Shard 1 alone is busy: a snapshot of every shard cannot begin, and
    // what it began on shard 0 is undone.
    assert!(e
        .shards
        .shard(1)
        .with_store_mut_unlogged(|s| s.begin_snapshot_with(rdb::snapshot_encoders())));
    assert!(!begin_snapshot_everywhere(&e.shards, || panic!(
        "not at the instant"
    )));
    assert!(
        e.shards
            .shard(0)
            .with_store_mut_unlogged(|s| s.begin_snapshot_with(rdb::snapshot_encoders())),
        "shard 0's slot is free again"
    );
    finish_snapshot(&e.shards, 0);

    assert!(is_ok(&run(&e, &["BGSAVE"])));
    std::thread::sleep(Duration::from_millis(80));
    let s = &e.persistence().stats;
    assert!(s.rdb_bgsave_in_progress.load(Ordering::Acquire));
    // Commands still run meanwhile.
    run(&e, &["SET", "k0", "changed"]);
    finish_snapshot(&e.shards, 1);
    assert!(wait_bgsave(&e));
    stop(&e);

    let e = start(&dir.0, ShardManager::new(3), false);
    assert_eq!(int(run(&e, &["DBSIZE"])), 2000);
    assert_eq!(get(&e, "k1999").as_deref(), Some("v1999"));
}

// ---------------------------------------------------------------------------
// Startup from unusual files
// ---------------------------------------------------------------------------

#[test]
fn corrupt_files_fail_the_load() {
    // A snapshot that is not one.
    let dir = TmpDir::new("corrupt-rdb");
    std::fs::write(dir.0.join("dump.rdb"), b"this is not a snapshot").unwrap();
    assert!(engine(&dir.0, ShardManager::new(2), false)
        .load_persisted()
        .is_err());

    // A log whose base is not one.
    let dir = TmpDir::new("corrupt-base");
    let e = start(&dir.0, ShardManager::new(2), true);
    run(&e, &["SET", "a", "1"]);
    stop(&e);
    std::fs::write(aof::base_path(&dir.aof(), 1), b"garbage").unwrap();
    assert!(engine(&dir.0, ShardManager::new(2), true)
        .load_persisted()
        .is_err());

    // A base with more sections than the manifest has shards.
    let dir = TmpDir::new("corrupt-sections");
    let m2 = ShardManager::new(2);
    let keys: Vec<String> = (0..50).map(|i| format!("key{i}")).collect();
    assert!(keys
        .iter()
        .any(|k| m2.shard_index_for_key(k.as_bytes()) == 1));
    let e = start(&dir.0, m2, true);
    for k in &keys {
        run(&e, &["SET", k, "v"]);
    }
    assert!(is_ok(&run(&e, &["BGREWRITEAOF"])));
    assert!(wait_rewrite(&e));
    stop(&e);
    let mut m = manifest(&dir);
    m.shards = 1;
    m.store(&dir.aof()).unwrap();
    let e = engine(&dir.0, ShardManager::new(1), true);
    let error = e.load_persisted().unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("beyond"), "{error}");
}

#[test]
fn a_hand_written_log_without_a_base_replays_its_commands() {
    let dir = TmpDir::new("no-base");
    std::fs::create_dir_all(dir.aof()).unwrap();
    let records: &[&[&str]] = &[
        &["SET", "a", "1"],
        &["INCR", "a"],
        &["SELECT", "2"],
        &["SET", "b", "2"],
        // Not a database: the log stays where it was.
        &["SELECT", "nope"],
        &["SET", "c", "3"],
        &["SET", "s", "text"],
        // Fails on replay, and is skipped.
        &["INCR", "s"],
        // An effect record whose payload is not an entry.
        &["#PUT", "k", "garbage"],
    ];
    let mut log = Vec::new();
    for r in records {
        let args: Vec<&[u8]> = r[1..].iter().map(|a| a.as_bytes()).collect();
        log.extend(aof::encode_command(r[0].as_bytes(), &args));
    }
    std::fs::write(aof::incr_path(&dir.aof(), 1, 0), &log).unwrap();
    // Generation 2's file never got written.
    Manifest {
        shards: 1,
        hash: ShardManager::HASH_SCHEME.to_string(),
        base: None,
        incrs: vec![1, 2],
    }
    .store(&dir.aof())
    .unwrap();

    let e = engine(&dir.0, ShardManager::new(2), true);
    let report = e.load_persisted().unwrap();
    assert_eq!(report.source, "aof");
    assert_eq!(report.keys, 4);
    let check = |e: &CommandEngine| {
        assert_eq!(get_in(e, 0, "a").as_deref(), Some("2"));
        assert_eq!(get_in(e, 2, "b").as_deref(), Some("2"));
        assert_eq!(get_in(e, 2, "c").as_deref(), Some("3"));
        assert_eq!(get_in(e, 2, "s").as_deref(), Some("text"));
        assert_eq!(get_in(e, 2, "k"), None);
        assert_eq!(get_in(e, 0, "b"), None);
    };
    check(&e);
    // Written for one shard: rewritten for this server's two.
    let m = manifest(&dir);
    assert_eq!((m.shards, m.base, m.incrs.clone()), (2, Some(3), vec![3]));
    stop(&e);
    let e = start(&dir.0, ShardManager::new(2), true);
    check(&e);
}

#[test]
fn an_import_marked_for_rewrite_is_rewritten_into_the_log_at_startup() {
    let dir = TmpDir::new("needs-rewrite");
    let e = start(&dir.0, ShardManager::new(2), true);
    run(&e, &["SET", "a", "1"]);
    stop(&e);

    let p = Arc::new(Persistence::new(cfg(&dir.0, true)));
    let e = engine_with(ShardManager::new(2), p.clone());
    p.mark_needs_rewrite();
    e.load_persisted().unwrap();
    let m = manifest(&dir);
    assert_eq!((m.base, m.incrs.clone()), (Some(2), vec![2]));
    assert!(!aof::incr_path(&dir.aof(), 1, 0).exists());
    assert_eq!(get(&e, "a").as_deref(), Some("1"));
    run(&e, &["SET", "b", "2"]);
    stop(&e);
    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(get(&e, "a").as_deref(), Some("1"));
    assert_eq!(get(&e, "b").as_deref(), Some("2"));
}

const LIB: &str =
    "#!lua name=covlib\nredis.register_function('covfn', function(keys, args) return 42 end)";

/// `FUNCTION DUMP` of a library, as `functions.lib` held it.
fn function_dump() -> Vec<u8> {
    let dir = TmpDir::new("fn-src");
    let e = start(&dir.0, ShardManager::new(1), false);
    assert!(!run(&e, &["FUNCTION", "LOAD", LIB]).is_error());
    match run(&e, &["FUNCTION", "DUMP"]) {
        CommandResponse::BulkString(b) => b.to_vec(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn libraries_from_functions_lib_move_into_the_log_or_the_next_snapshot() {
    let dump = function_dump();

    // With the log: into the log at once, and the old file goes.
    let dir = TmpDir::new("fn-aof");
    let legacy = dir.0.join("functions.lib");
    std::fs::write(&legacy, &dump).unwrap();
    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(int(run(&e, &["FCALL", "covfn", "0"])), 42);
    assert!(!legacy.exists());
    stop(&e);
    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(int(run(&e, &["FCALL", "covfn", "0"])), 42);

    // Without: kept until a snapshot holds them.
    let dir = TmpDir::new("fn-rdb");
    let legacy = dir.0.join("functions.lib");
    std::fs::write(&legacy, &dump).unwrap();
    let e = start(&dir.0, ShardManager::new(2), false);
    assert_eq!(int(run(&e, &["FCALL", "covfn", "0"])), 42);
    assert!(legacy.exists());
    assert!(is_ok(&run(&e, &["SAVE"])));
    assert!(!legacy.exists());
    let e = start(&dir.0, ShardManager::new(2), false);
    assert_eq!(int(run(&e, &["FCALL", "covfn", "0"])), 42);
}

#[test]
fn a_save_removes_snapshot_files_of_the_per_shard_format() {
    let dir = TmpDir::new("legacy-shards");
    let e = start(&dir.0, ShardManager::new(2), false);
    run(&e, &["SET", "a", "1"]);
    assert!(is_ok(&run(&e, &["SAVE"])));
    let old = dir.0.join("dump-3.rdb");
    std::fs::write(&old, b"an old per-shard snapshot").unwrap();
    let e = start(&dir.0, ShardManager::new(2), false);
    assert_eq!(get(&e, "a").as_deref(), Some("1"), "dump.rdb comes first");
    assert!(old.exists());
    assert!(is_ok(&run(&e, &["SAVE"])));
    assert!(!old.exists());
}

#[test]
fn keys_bucketed_elsewhere_are_routed_to_the_shards_that_own_them() {
    let src = start(&TmpDir::new("route-src").0, ShardManager::new(1), false);
    for i in 0..100 {
        run(&src, &["SET", &format!("k{i}"), &i.to_string()]);
    }
    in_db(&src, 3, &["SET", "x", "in-three"]);
    let entries = src
        .shards
        .shard(0)
        .with_store_mut_unlogged(|s| s.drain_entries());
    assert_eq!(int(run(&src, &["DBSIZE"])), 0);

    let dst = start(&TmpDir::new("route-dst").0, ShardManager::new(4), false);
    assert_eq!(insert_routed(&dst.shards, entries), 101);
    for i in 0..100 {
        let k = format!("k{i}");
        let owner = dst.shards.shard_for_key_bytes(k.as_bytes());
        assert!(owner.with_store(|s| s.iter_all().any(|(_, key, _)| key.as_ref() == k.as_bytes())));
        assert_eq!(get(&dst, &k), Some(i.to_string()));
    }
    assert_eq!(get_in(&dst, 3, "x").as_deref(), Some("in-three"));
}

#[test]
fn a_persistence_of_its_own_saves_and_loads_bare_shards() {
    let dir = TmpDir::new("bare");
    let shards = Arc::new(ShardManager::new(2));
    let e = CommandEngine::new(shards.clone(), Arc::new(PubSubBroker::new()));
    for i in 0..20 {
        run(&e, &["SET", &format!("k{i}"), "v"]);
    }
    let p = Persistence::new(cfg(&dir.0, false));
    assert_eq!(p.rdb_path(), dir.0.join("dump.rdb"));
    assert_eq!(p.aof_dir(), dir.aof());
    // No log attached: only the setting changes.
    p.set_fsync(FsyncPolicy::Always, &shards);
    assert!(matches!(p.config().fsync, FsyncPolicy::Always));
    p.set_save(vec![]);
    assert!(p.config().save.is_empty());

    p.save(&shards, 7).unwrap();
    assert_eq!(p.stats.rdb_dirty_at_last_save.load(Ordering::Relaxed), 7);
    assert_eq!(p.stats.rdb_saves.load(Ordering::Relaxed), 1);
    assert!(p.stats.rdb_last_save_time.load(Ordering::Relaxed) > 0);

    let other = ShardManager::new(3);
    let report = Persistence::new(cfg(&dir.0, false)).load(&other).unwrap();
    assert_eq!((report.source, report.keys), ("rdb", 20));
    let report = Persistence::new(cfg(&TmpDir::new("empty").0, false))
        .load(&ShardManager::new(1))
        .unwrap();
    assert_eq!((report.source, report.keys), ("none", 0));

    // No save points: shutdown does not snapshot unless asked.
    std::fs::remove_file(p.rdb_path()).unwrap();
    p.shutdown(&shards, 0, None).unwrap();
    assert!(!p.rdb_path().exists());
    assert!(run(&e, &["SET", "k0", "w"]).is_error(), "frozen");
}

// ---------------------------------------------------------------------------
// What the log records
// ---------------------------------------------------------------------------

#[test]
fn clock_dependent_writes_are_logged_as_their_absolute_effect() {
    let dir = TmpDir::new("records");
    let e = start(&dir.0, ShardManager::new(2), true);
    let ms = now_ms();
    let s = ms / 1000;
    let at = |n: i64| n.to_string();

    run(&e, &["SET", "k", "v"]);
    assert_eq!(int(run(&e, &["EXPIREAT", "missing", &at(s + 100)])), 0);
    assert_eq!(int(run(&e, &["PEXPIREAT", "k", &at(ms + 100_000)])), 1);
    run(&e, &["SET", "k2", "v"]);
    assert_eq!(int(run(&e, &["EXPIREAT", "k2", &at(s + 200)])), 1);
    // A deadline already past deletes the key.
    run(&e, &["SET", "gone", "v"]);
    assert_eq!(int(run(&e, &["PEXPIREAT", "gone", "1"])), 1);
    assert_eq!(get(&e, "gone"), None);

    assert!(matches!(
        run(&e, &["GETEX", "missing", "EX", "10"]),
        CommandResponse::Nil
    ));
    run(&e, &["SET", "g", "v"]);
    assert_eq!(
        get_text(run(&e, &["GETEX", "g", "EXAT", &at(s + 300)])),
        "v"
    );
    run(&e, &["SET", "g2", "v"]);
    assert_eq!(
        get_text(run(&e, &["GETEX", "g2", "PXAT", &at(ms + 400_000)])),
        "v"
    );
    assert!(matches!(
        run(&e, &["XADD", "nostream", "NOMKSTREAM", "*", "f", "v"]),
        CommandResponse::Nil | CommandResponse::NilArray
    ));

    run(
        &e,
        &["HSET", "h", "f1", "v", "f2", "v", "f3", "v", "f4", "v"],
    );
    assert_eq!(
        ints(run(&e, &["HEXPIREAT", "h", "1", "FIELDS", "1", "f1"])),
        vec![2]
    );
    assert_eq!(
        ints(run(&e, &["HEXPIRE", "h", "100", "FIELDS", "1", "nofield"])),
        vec![-2]
    );
    assert_eq!(
        ints(run(
            &e,
            &["HEXPIREAT", "h", &at(s + 500), "FIELDS", "1", "f2"]
        )),
        vec![1]
    );
    assert_eq!(
        ints(run(
            &e,
            &["HPEXPIREAT", "h", &at(ms + 600_000), "FIELDS", "1", "f3"]
        )),
        vec![1]
    );
    assert_eq!(
        ints(run(&e, &["HPEXPIRE", "h", "700000", "FIELDS", "1", "f4"])),
        vec![1]
    );
    assert_eq!(
        ints(run(&e, &["HPERSIST", "h", "FIELDS", "2", "f4", "nofield"])),
        vec![1, -2]
    );
    assert_eq!(
        ints(run(&e, &["HPERSIST", "h", "FIELDS", "1", "f2x"])),
        vec![-2]
    );
    e.shards.aof().unwrap().sync().unwrap();
    let log = all_logs(&dir);
    for record in [
        "PEXPIREAT",
        "HDEL",
        "HPEXPIREAT",
        "HPERSIST",
        "$3\r\nDEL\r\n$4\r\ngone",
    ] {
        assert!(log.contains(record), "{record:?} not in the log");
    }
    assert!(!log.contains("EXPIREAT\r\n$7\r\nmissing"));
    assert!(!log.contains("nostream"));
    stop(&e);

    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(int(run(&e, &["PEXPIRETIME", "k"])), ms + 100_000);
    assert_eq!(int(run(&e, &["EXPIRETIME", "k2"])), s + 200);
    assert_eq!(int(run(&e, &["EXISTS", "gone"])), 0);
    assert_eq!(int(run(&e, &["EXPIRETIME", "g"])), s + 300);
    assert_eq!(int(run(&e, &["PEXPIRETIME", "g2"])), ms + 400_000);
    assert_eq!(int(run(&e, &["EXISTS", "nostream"])), 0);
    assert_eq!(int(run(&e, &["HEXISTS", "h", "f1"])), 0);
    assert_eq!(
        ints(run(&e, &["HEXPIRETIME", "h", "FIELDS", "1", "f2"])),
        vec![s + 500]
    );
    assert_eq!(
        ints(run(&e, &["HPEXPIRETIME", "h", "FIELDS", "1", "f3"])),
        vec![ms + 600_000]
    );
    assert_eq!(ints(run(&e, &["HTTL", "h", "FIELDS", "1", "f4"])), vec![-1]);
}

fn get_text(r: CommandResponse) -> String {
    text(r).expect("a value")
}

#[test]
fn a_pipelined_batch_logs_each_command_it_ran_and_none_it_did_not() {
    let dir = TmpDir::new("batch");
    let e = start(&dir.0, ShardManager::new(2), true);
    let mut session = e.new_session("127.0.0.1:1000".into(), "127.0.0.1:6379".into());
    let first = vec![b("k1"), b("first-value")];
    let skipped = vec![b("k1"), b("never-ran")];
    let second = vec![b("k1"), b("second-value")];
    let left = vec![b("k1"), b("left-over")];
    let read = vec![b("k1")];
    let shard = e.batch_shard(&session, "SET", &first).expect("one shard");

    e.batch_prepare("SET", &first);
    e.batch_prepare("GET", &read);
    e.batch_prepare("SET", &skipped);
    e.batch_prepare("SET", &second);
    e.batch_prepare("SET", &left);
    let hold = e.batch_hold(shard);
    assert!(is_ok(&e.execute_session(&mut session, "SET", &first)));
    assert_eq!(
        text(e.execute_session(&mut session, "GET", &read)).as_deref(),
        Some("first-value")
    );
    assert!(is_ok(&e.execute_session(&mut session, "SET", &second)));
    e.end_batch(hold);
    assert_eq!(get(&e, "k1").as_deref(), Some("second-value"));
    // And outside a batch, with nothing prepared.
    assert!(is_ok(&run(&e, &["SET", "k2", "plain"])));

    e.shards.aof().unwrap().sync().unwrap();
    let log = all_logs(&dir);
    assert!(log.contains("first-value"));
    assert!(log.contains("second-value"));
    assert!(log.contains("plain"));
    assert!(!log.contains("never-ran"));
    assert!(!log.contains("left-over"));
    stop(&e);
    let e = start(&dir.0, ShardManager::new(2), true);
    assert_eq!(get(&e, "k1").as_deref(), Some("second-value"));
    assert_eq!(get(&e, "k2").as_deref(), Some("plain"));
}
