//! The append-only log's writer and replay, and SoliKV's own snapshot
//! format: the paths the in-crate tests leave out — records arriving out of
//! sequence, a failed rotation, malformed logs and snapshots, version-2
//! per-shard files, sliced large values.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use solikv_core::types::{HashValue, KeyEntry, RedisValue, StreamId, StreamValue};
use solikv_core::ShardStore;
use solikv_persist::aof::{incr_path, replay_log, Manifest, ReplayOutcome};
use solikv_persist::rdb::{
    decode_entry, encode_entry, load_rdb, rdb_path, rdb_path_for_shard, read_snapshot,
    serialize_store, snapshot_encoder, snapshot_large, write_entry, SnapshotWriter,
    LARGE_VALUE_ELEMENTS,
};
use solikv_persist::{spawn_aof_writer, FsyncPolicy, PersistStats};

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn replay(path: &Path) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    replay_log(path, |args| {
        out.push(
            args.iter()
                .map(|a| String::from_utf8_lossy(a).into_owned())
                .collect(),
        )
    })
    .unwrap();
    out
}

fn cmd(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|s| s.to_string()).collect()
}

fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

// ---------------------------------------------------------------------------
// Manifest
// ---------------------------------------------------------------------------

#[test]
fn manifest_rejects_unknown_keys_and_unreadable_files() {
    let e = Manifest::parse("format 1\nshards 1\nhash h\nincr 1\nbogus 3\n").unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::InvalidData);
    assert!(e.to_string().contains("unknown key"), "{e}");

    let dir = tempfile::tempdir().unwrap();
    // No manifest: none.
    assert_eq!(Manifest::load(dir.path()).unwrap(), None);
    // A manifest that cannot be read is an error, not "no manifest".
    std::fs::create_dir(dir.path().join("appendonly.manifest")).unwrap();
    assert!(Manifest::load(dir.path()).is_err());
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

#[test]
fn writer_with_fsync_no_logs_and_ignores_unknown_shards() {
    let dir = tempfile::tempdir().unwrap();
    let w = spawn_aof_writer(
        dir.path(),
        2,
        1,
        FsyncPolicy::No,
        Arc::new(PersistStats::new()),
    )
    .unwrap();
    assert_eq!(w.shards(), 2);
    let (mut s0, mut s1, mut s9) = (0u64, 0u64, 0u64);
    w.log(0, &mut s0, "SET", &[b("a"), b("1")]);
    w.log(1, &mut s1, "SET", &[b("b"), b("2")]);
    // No such shard: dropped, and its counter left alone.
    w.log(9, &mut s9, "SET", &[b("c"), b("3")]);
    assert_eq!((s0, s1, s9), (1, 1, 0));
    w.sync().unwrap();
    assert_eq!(
        replay(&incr_path(dir.path(), 1, 0)),
        [cmd(&["SET", "a", "1"])]
    );
    assert_eq!(
        replay(&incr_path(dir.path(), 1, 1)),
        [cmd(&["SET", "b", "2"])]
    );
}

#[test]
fn records_ahead_of_a_missing_predecessor_wait_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let w = spawn_aof_writer(
        dir.path(),
        1,
        1,
        FsyncPolicy::Everysec,
        Arc::new(PersistStats::new()),
    )
    .unwrap();
    let path = incr_path(dir.path(), 1, 0);

    // Numbers 2, then 1, arrive before 0: nothing can be written yet.
    let mut s2 = 2u64;
    w.log(0, &mut s2, "SET", &[b("k"), b("third")]);
    w.sync().unwrap();
    assert!(replay(&path).is_empty());
    let mut s1 = 1u64;
    w.log(0, &mut s1, "SET", &[b("k"), b("second")]);
    w.sync().unwrap();
    assert!(replay(&path).is_empty());

    // Number 0 releases all three, in sequence order.
    let mut s0 = 0u64;
    w.log(0, &mut s0, "SET", &[b("k"), b("first")]);
    w.sync().unwrap();
    assert_eq!(
        replay(&path),
        [
            cmd(&["SET", "k", "first"]),
            cmd(&["SET", "k", "second"]),
            cmd(&["SET", "k", "third"]),
        ]
    );
}

#[test]
fn a_gap_still_open_at_shutdown_is_written_rather_than_lost() {
    let dir = tempfile::tempdir().unwrap();
    let w = spawn_aof_writer(
        dir.path(),
        1,
        1,
        FsyncPolicy::Everysec,
        Arc::new(PersistStats::new()),
    )
    .unwrap();
    let path = incr_path(dir.path(), 1, 0);
    let mut s5 = 5u64;
    w.log(0, &mut s5, "SET", &[b("orphan"), b("v")]);
    w.sync().unwrap();
    assert!(replay(&path).is_empty());
    drop(w);
    wait_until("the closing writer to flush the held record", || {
        replay(&path) == [cmd(&["SET", "orphan", "v"])]
    });
}

#[test]
fn a_rotation_that_cannot_open_its_file_keeps_the_old_log() {
    let dir = tempfile::tempdir().unwrap();
    let w = spawn_aof_writer(
        dir.path(),
        1,
        1,
        FsyncPolicy::Everysec,
        Arc::new(PersistStats::new()),
    )
    .unwrap();
    // Generation 2's file name is taken by a directory.
    std::fs::create_dir(incr_path(dir.path(), 2, 0)).unwrap();
    let mut seq = 0u64;
    w.log(0, &mut seq, "SET", &[b("a"), b("1")]);
    w.rotate(0, &mut seq, 2);
    w.log(0, &mut seq, "SET", &[b("a"), b("2")]);
    w.sync().unwrap();
    assert_eq!(seq, 3);
    assert_eq!(
        replay(&incr_path(dir.path(), 1, 0)),
        [cmd(&["SET", "a", "1"]), cmd(&["SET", "a", "2"])]
    );
}

#[test]
fn a_record_larger_than_the_reused_buffer_is_written_whole() {
    let dir = tempfile::tempdir().unwrap();
    let stats = Arc::new(PersistStats::new());
    let w = spawn_aof_writer(dir.path(), 1, 1, FsyncPolicy::Everysec, stats.clone()).unwrap();
    let big = Bytes::from(vec![b'x'; 5 * 1024 * 1024]);
    let mut seq = 0u64;
    w.log(0, &mut seq, "SET", &[b("big"), big.clone()]);
    w.sync().unwrap();
    w.log(0, &mut seq, "SET", &[b("small"), b("1")]);
    w.sync().unwrap();
    let mut got = Vec::new();
    replay_log(&incr_path(dir.path(), 1, 0), |a| got.push(a)).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0][2], big);
    assert_eq!(got[1], vec![b("SET"), b("small"), b("1")]);
    let on_disk = std::fs::metadata(incr_path(dir.path(), 1, 0))
        .unwrap()
        .len();
    assert_eq!(
        stats
            .aof_current_size
            .load(std::sync::atomic::Ordering::Relaxed),
        on_disk
    );
}

// ---------------------------------------------------------------------------
// Replay of malformed logs
// ---------------------------------------------------------------------------

fn replay_bytes(bytes: &[u8]) -> io::Result<(ReplayOutcome, usize)> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.aof");
    std::fs::write(&path, bytes).unwrap();
    let mut n = 0;
    let outcome = replay_log(&path, |_| n += 1)?;
    Ok((outcome, n))
}

fn corrupt(bytes: &[u8], needle: &str) {
    let e = replay_bytes(bytes).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
    assert!(e.to_string().contains(needle), "{e:?} lacks {needle:?}");
}

#[test]
fn malformed_logs_are_corruption() {
    corrupt(
        b"*1\r\n$5\r\nMULTI\r\n*1\r\n$5\r\nMULTI\r\n",
        "MULTI inside MULTI",
    );
    corrupt(b"*1\r\n:5\r\n", "expected '$'");
    corrupt(b"*1\r\n$1\r\nAXY", "bulk not terminated by CRLF");
    let mut long = b"*".to_vec();
    long.extend_from_slice(&[b'9'; 80]);
    corrupt(&long, "header line too long");
    corrupt(b"*1\n$4\r\nPING\r\n", "not terminated by CRLF");
}

#[test]
fn a_log_cut_inside_its_first_header_loads_nothing() {
    let (outcome, n) = replay_bytes(b"*1").unwrap();
    assert_eq!(n, 0);
    assert_eq!(outcome.commands, 0);
    assert_eq!(outcome.truncated_at, Some(0));

    let (outcome, n) = replay_bytes(b"*1\r\n$4\r\nPING\r\n*2\r\n$3").unwrap();
    assert_eq!(n, 1);
    assert_eq!(outcome.truncated_at, Some(14));
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

fn snapshot(sections: &[&[u8]]) -> Vec<u8> {
    let mut w = SnapshotWriter::new(Vec::new()).unwrap();
    for (i, body) in sections.iter().enumerate() {
        w.write_section(i as u32, body).unwrap();
    }
    w.finish().unwrap().0
}

fn load(bytes: &[u8]) -> io::Result<Vec<(u32, Bytes, KeyEntry)>> {
    let mut out = Vec::new();
    read_snapshot(bytes, |_, db, k, e| {
        out.push((db, k, e));
        Ok(())
    })?;
    Ok(out)
}

fn invalid<T: std::fmt::Debug>(r: io::Result<T>, needle: &str) {
    let e = r.expect_err("expected an error");
    assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
    assert!(e.to_string().contains(needle), "{e:?} lacks {needle:?}");
}

fn string_entry(key: &str, val: &str) -> Vec<u8> {
    let mut v = Vec::new();
    write_entry(
        &mut v,
        key.as_bytes(),
        &KeyEntry::new(RedisValue::String(b(val))),
    )
    .unwrap();
    v
}

#[test]
fn expired_entries_are_left_out_of_a_snapshot() {
    let mut store = ShardStore::new();
    store.insert_entry_in(0, b("live"), KeyEntry::new(RedisValue::String(b("1"))));
    store.insert_entry_in(
        0,
        b("dead"),
        KeyEntry::with_expiry(RedisValue::String(b("0")), 1),
    );
    let mut body = Vec::new();
    serialize_store(&store, &mut body).unwrap();
    let keys: Vec<Bytes> = load(&snapshot(&[&body]))
        .unwrap()
        .into_iter()
        .map(|(_, k, _)| k)
        .collect();
    assert_eq!(keys, [b("live")]);

    let mut out = Vec::new();
    let mut cur = 0;
    snapshot_encoder(
        &mut out,
        &mut cur,
        3,
        b"dead",
        &KeyEntry::with_expiry(RedisValue::String(b("0")), 1),
    );
    assert!(out.is_empty());
    assert_eq!(cur, 0);
}

#[test]
fn a_large_list_with_an_expiry_is_sliced_and_loads_back() {
    let far = solikv_core::now_millis() + 3_600_000;
    let list: std::collections::VecDeque<Bytes> = (0..LARGE_VALUE_ELEMENTS + 10)
        .map(|i| Bytes::from(i.to_string()))
        .collect();
    let entry = KeyEntry::with_expiry(RedisValue::List(list.clone()), far);
    let (mut body, mut writer) = snapshot_large(5, b"big", &entry).expect("large enough");
    let mut steps = 0;
    loop {
        let (n, done) = writer.step(&mut body, &entry.value, 1000);
        assert!(n > 0 && n <= 1000);
        steps += 1;
        if done {
            break;
        }
    }
    assert_eq!(steps, 9);
    let got = load(&snapshot(&[&body])).unwrap();
    assert_eq!(got.len(), 1);
    let (db, k, e) = &got[0];
    assert_eq!((*db, k), (5, &b("big")));
    assert_eq!(e.expires_at, Some(far));
    assert!(matches!(&e.value, RedisValue::List(l) if *l == list));
}

#[test]
fn decode_entry_refuses_damage() {
    let mut enc = encode_entry(&KeyEntry::new(RedisValue::String(b("v"))));
    enc.push(0);
    invalid(decode_entry(&enc), "trailing bytes");

    invalid(decode_entry(&[42]), "unknown type byte: 42");

    // An HLL whose register array is not 16384 bytes.
    let mut hll = vec![5u8];
    hll.extend_from_slice(&3u32.to_le_bytes());
    hll.extend_from_slice(b"abc");
    invalid(decode_entry(&hll), "invalid HLL register size");

    // A hash with field expiry naming a field it does not have.
    let mut h = vec![9u8];
    h.extend_from_slice(&1u32.to_le_bytes());
    for s in ["f", "v"] {
        h.extend_from_slice(&1u32.to_le_bytes());
        h.extend_from_slice(s.as_bytes());
    }
    h.extend_from_slice(&1u32.to_le_bytes());
    h.extend_from_slice(&1u32.to_le_bytes());
    h.extend_from_slice(b"g");
    h.extend_from_slice(&u64::MAX.to_le_bytes());
    invalid(
        decode_entry(&h),
        "expiry for a field the hash does not have",
    );
}

#[test]
fn hash_field_expiry_round_trips() {
    let far = solikv_core::now_millis() + 3_600_000;
    let mut h = HashValue::with_capacity(2);
    h.insert(b("f"), b("v"));
    h.insert(b("g"), b("w"));
    h.set_field_ttl(&b("g"), far);
    let e = decode_entry(&encode_entry(&KeyEntry::new(RedisValue::hash(h)))).unwrap();
    match &e.value {
        RedisValue::Hash(h) => {
            assert_eq!(h.len(), 2);
            assert_eq!(h.field_ttl(b"f"), None);
            assert_eq!(h.field_ttl(b"g"), Some(far));
        }
        other => panic!("{other:?}"),
    }
}

fn id(out: &mut Vec<u8>, ms: u64, seq: u64) {
    out.extend_from_slice(&ms.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
}

fn len_str(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s);
}

/// The stream body `write_stream` writes: one entry, no groups.
fn stream_v1_body() -> Vec<u8> {
    let mut v = Vec::new();
    id(&mut v, 10, 1); // last ID
    v.extend_from_slice(&1u32.to_le_bytes());
    id(&mut v, 10, 1);
    v.extend_from_slice(&1u32.to_le_bytes());
    len_str(&mut v, b"field");
    len_str(&mut v, b"value");
    v.extend_from_slice(&0u32.to_le_bytes()); // groups
    v
}

fn as_stream(e: &KeyEntry) -> &StreamValue {
    match &e.value {
        RedisValue::Stream(s) => s,
        other => panic!("expected a stream, got {other:?}"),
    }
}

#[test]
fn a_stream_of_the_first_layout_estimates_its_metadata() {
    let mut v = vec![7u8];
    v.extend(stream_v1_body());
    let e = decode_entry(&v).unwrap();
    let s = as_stream(&e);
    assert_eq!(s.last_id, StreamId::new(10, 1));
    assert_eq!(s.entries.len(), 1);
    // Not recorded by that layout: the entry count stands in for it.
    assert_eq!(s.entries_added, 1);
}

#[test]
fn stream_metadata_for_a_group_the_stream_lacks_is_ignored() {
    let mut v = vec![8u8];
    v.extend(stream_v1_body());
    v.extend_from_slice(&40u64.to_le_bytes()); // entries added
    id(&mut v, 9, 0); // max deleted ID
    v.extend_from_slice(&1u32.to_le_bytes());
    len_str(&mut v, b"ghost");
    v.extend_from_slice(&3u64.to_le_bytes());
    v.extend_from_slice(&0u32.to_le_bytes());
    let e = decode_entry(&v).unwrap();
    let s = as_stream(&e);
    assert_eq!(s.entries_added, 40);
    assert_eq!(s.max_deleted_id, StreamId::new(9, 0));
    assert!(s.groups.is_empty());
}

#[test]
fn malformed_snapshot_files_are_refused() {
    invalid(load(b"NOTKV!\x04"), "invalid RDB magic");
    invalid(load(b"SOLIKV\x09"), "unsupported RDB version");
    invalid(load(b"SOLIKV\x04\x42"), "unexpected RDB marker 0x42");

    let mut snap = snapshot(&[&string_entry("k", "v")]);
    assert_eq!(load(&snap).unwrap().len(), 1);
    *snap.last_mut().unwrap() ^= 0xFF;
    invalid(load(&snap), "RDB checksum mismatch");

    // A version-4 section holding a value of an unknown type.
    let mut body = vec![42u8];
    len_str(&mut body, b"k");
    invalid(load(&snapshot(&[&body])), "unknown type byte: 42");
}

#[test]
fn version_2_files_may_end_without_a_marker_and_hold_no_streams() {
    let mut v2 = b"SOLIKV\x02".to_vec();
    v2.extend(string_entry("a", "1"));
    v2.extend(string_entry("b", "2"));
    let got = load(&v2).unwrap();
    let keys: Vec<Bytes> = got.into_iter().map(|(_, k, _)| k).collect();
    assert_eq!(keys, [b("a"), b("b")]);

    let mut stream = b"SOLIKV\x02".to_vec();
    stream.push(7);
    len_str(&mut stream, b"s");
    stream.extend(stream_v1_body());
    invalid(load(&stream), "unknown type byte: 7");
}

#[test]
fn load_rdb_reads_the_single_file_or_else_the_per_shard_ones() {
    let dir = tempfile::tempdir().unwrap();
    // Version-2 per-shard files, as an older server wrote them.
    for (shard, key) in [(0usize, "s0"), (1, "s1")] {
        let mut f = b"SOLIKV\x02".to_vec();
        f.extend(string_entry(key, "v"));
        std::fs::write(rdb_path_for_shard(dir.path(), "dump", shard), f).unwrap();
    }
    let mut keys = Vec::new();
    let files = load_rdb(dir.path(), "dump", |db, k, _| keys.push((db, k))).unwrap();
    assert_eq!(
        files,
        [
            rdb_path_for_shard(dir.path(), "dump", 0),
            rdb_path_for_shard(dir.path(), "dump", 1)
        ]
    );
    assert_eq!(keys, [(0, b("s0")), (0, b("s1"))]);

    // The single file wins once it exists.
    std::fs::write(
        rdb_path(dir.path(), "dump"),
        snapshot(&[&string_entry("one", "v")]),
    )
    .unwrap();
    let mut keys = Vec::new();
    let files = load_rdb(dir.path(), "dump", |_, k, _| keys.push(k)).unwrap();
    assert_eq!(files, [rdb_path(dir.path(), "dump")]);
    assert_eq!(keys, [b("one")]);

    // A damaged single file is an error.
    std::fs::write(rdb_path(dir.path(), "dump"), b"SOLIKV\x04\x42").unwrap();
    assert!(load_rdb(dir.path(), "dump", |_, _, _| {}).is_err());
}
