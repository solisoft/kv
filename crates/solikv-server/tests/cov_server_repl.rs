//! The replica side of replication against a scripted master: every step of
//! the handshake and how each refusal ends the attempt, full
//! synchronizations (SoliKV and Redis snapshots, sized and diskless), the
//! command stream, and promotion mid-stream.

mod cov_server_util;

use bytes::Bytes;
use cov_server_util::*;
use solikv_engine::replication::ReplController;
use solikv_engine::CommandEngine;
use solikv_server::replication::{ReplConfig, Replication};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// A master played by the test.
struct FakeMaster {
    listener: tokio::net::TcpListener,
    port: u16,
}

impl FakeMaster {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        Self { listener, port }
    }

    /// The replica's next connection.
    async fn accept(&self) -> Conn {
        let (s, _) = tokio::time::timeout(Duration::from_secs(10), self.listener.accept())
            .await
            .expect("the replica connects")
            .unwrap();
        Conn::over(Box::new(s))
    }
}

/// The arguments of the next command the replica sends.
async fn next_cmd(c: &mut Conn) -> Vec<String> {
    let raw = c.reply().await;
    let mut lines = raw.split("\r\n");
    let head = lines.next().unwrap();
    let n: usize = head
        .strip_prefix('*')
        .unwrap_or_else(|| panic!("not a command: {raw:?}"))
        .parse()
        .unwrap();
    (0..n)
        .map(|_| {
            lines.next().unwrap();
            lines.next().unwrap().to_string()
        })
        .collect()
}

async fn expect_cmd(c: &mut Conn, want: &[&str]) {
    assert_eq!(next_cmd(c).await, want);
}

fn replica(engine: Arc<CommandEngine>, dir: &std::path::Path, cfg: ReplConfig) -> Arc<Replication> {
    Replication::install(
        engine,
        ReplConfig {
            listening_port: 7777,
            dir: dir.to_path_buf(),
            ..cfg
        },
    )
}

fn get(engine: &CommandEngine, db: u32, key: &str) -> Option<String> {
    match engine.execute_in_db(db, "GET", &[Bytes::from(key.to_string())]) {
        solikv_core::CommandResponse::BulkString(b) => {
            Some(String::from_utf8_lossy(&b).to_string())
        }
        _ => None,
    }
}

/// The handshake up to `PSYNC` (no AUTH, no announced address).
async fn handshake(c: &mut Conn) {
    expect_cmd(c, &["PING"]).await;
    c.send_raw(b"+PONG\r\n").await;
    expect_cmd(c, &["REPLCONF", "listening-port", "7777"]).await;
    c.send_raw(b"+OK\r\n").await;
    expect_cmd(c, &["REPLCONF", "capa", "eof", "capa", "psync2"]).await;
    c.send_raw(b"+OK\r\n").await;
}

/// A SoliKV snapshot of a dataset holding `keys`, as a master sends it.
async fn soli_snapshot(keys: &[(&str, &str)]) -> Vec<u8> {
    let (engine, pubsub) = engine();
    for (k, v) in keys {
        engine.execute(
            "SET",
            &[Bytes::from(k.to_string()), Bytes::from(v.to_string())],
        );
    }
    let port = start_resp(engine, pubsub, None, Default::default(), None).await;
    let mut c = Conn::connect(port).await;
    c.send(&["SYNC"]).await;
    let len: usize = c.line().await[1..].parse().unwrap();
    c.read_exact_bytes(len).await
}

const REPLID: &str = "0123456789abcdef0123456789abcdef01234567";

/// Each refusal in the handshake ends the attempt; the replica reconnects
/// and tries again, with the credentials it has by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handshake_refusals_end_the_attempt() {
    let tmp = Tmp::new("repl-hs");
    let master = FakeMaster::new().await;
    let (engine, _) = engine();
    let repl = replica(engine.clone(), &tmp.0, ReplConfig::default());
    repl.replicaof("127.0.0.1".into(), master.port).unwrap();
    // The same master again changes nothing.
    repl.replicaof("127.0.0.1".into(), master.port).unwrap();
    assert_eq!(repl.master(), Some(("127.0.0.1".to_string(), master.port)));

    // PING answered with an error.
    let mut c = master.accept().await;
    expect_cmd(&mut c, &["PING"]).await;
    c.send_raw(b"-ERR something else\r\n").await;
    // -NOAUTH, and no masterauth to answer it with.
    let mut c = master.accept().await;
    expect_cmd(&mut c, &["PING"]).await;
    c.send_raw(b"-NOAUTH Authentication required.\r\n").await;
    assert!(c.closed_within(Duration::from_secs(5)).await);
    assert!(!repl.is_connected());

    // With an ACL user: AUTH user pass, refused.
    repl.set_masterauth(Some("repl".into()), Some("secret".into()));
    let mut c = master.accept().await;
    expect_cmd(&mut c, &["PING"]).await;
    c.send_raw(b"-NOAUTH Authentication required.\r\n").await;
    expect_cmd(&mut c, &["AUTH", "repl", "secret"]).await;
    c.send_raw(b"-WRONGPASS invalid username-password pair\r\n")
        .await;
    assert!(c.closed_within(Duration::from_secs(5)).await);

    // Accepted, then REPLCONF refused.
    let mut c = master.accept().await;
    expect_cmd(&mut c, &["PING"]).await;
    c.send_raw(b"+PONG\r\n").await;
    expect_cmd(&mut c, &["AUTH", "repl", "secret"]).await;
    c.send_raw(b"+OK\r\n").await;
    expect_cmd(&mut c, &["REPLCONF", "listening-port", "7777"]).await;
    c.send_raw(b"-ERR not today\r\n").await;
    assert!(c.closed_within(Duration::from_secs(5)).await);

    let st = repl.status().expect("a replica");
    assert_eq!(st.master_port, master.port);
    assert!(!st.sync_in_progress);
    assert!(!repl.is_connected());

    // Promotion stops the link; promoting a master changes nothing.
    repl.no_one().unwrap();
    assert!(repl.status().is_none());
    repl.no_one().unwrap();
    assert!(repl.master().is_none());
}

/// PSYNC refused, then an answer that never ends its line.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn psync_refusals_end_the_attempt() {
    let tmp = Tmp::new("repl-psync");
    let master = FakeMaster::new().await;
    let (engine, _) = engine();
    let repl = replica(engine, &tmp.0, ReplConfig::default());
    repl.replicaof("127.0.0.1".into(), master.port).unwrap();

    let mut c = master.accept().await;
    handshake(&mut c).await;
    expect_cmd(&mut c, &["PSYNC", "?", "-1"]).await;
    c.send_raw(b"-ERR no psync for you\r\n").await;
    assert!(c.closed_within(Duration::from_secs(5)).await);

    let mut c = master.accept().await;
    handshake(&mut c).await;
    expect_cmd(&mut c, &["PSYNC", "?", "-1"]).await;
    c.send_raw(&vec![b'x'; 70 * 1024]).await;
    assert!(c.closed_within(Duration::from_secs(5)).await);

    // It keeps trying.
    let mut c = master.accept().await;
    handshake(&mut c).await;
    expect_cmd(&mut c, &["PSYNC", "?", "-1"]).await;
    repl.no_one().unwrap();
}

/// A diskless synchronization (`$EOF:<mark>`), after the keep-alive
/// newlines Redis sends while it prepares one; then the command stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diskless_sync_then_the_stream() {
    let tmp = Tmp::new("repl-eof");
    let master = FakeMaster::new().await;
    let filler = "f".repeat(2000);
    let payload = soli_snapshot(&[("foo", "bar"), ("other", "x"), ("filler", &filler)]).await;
    let (engine, pubsub) = engine();
    engine.execute("SET", &[Bytes::from("stale"), Bytes::from("1")]);
    let repl = replica(
        engine.clone(),
        &tmp.0,
        ReplConfig {
            masterauth: Some("pw".into()),
            announce_ip: Some("10.9.8.7".into()),
            ..Default::default()
        },
    );
    repl.replicaof("127.0.0.1".into(), master.port).unwrap();

    let mut c = master.accept().await;
    expect_cmd(&mut c, &["PING"]).await;
    c.send_raw(b"+PONG\r\n").await;
    expect_cmd(&mut c, &["AUTH", "pw"]).await;
    c.send_raw(b"+OK\r\n").await;
    expect_cmd(&mut c, &["REPLCONF", "listening-port", "7777"]).await;
    c.send_raw(b"+OK\r\n").await;
    expect_cmd(&mut c, &["REPLCONF", "ip-address", "10.9.8.7"]).await;
    c.send_raw(b"+OK\r\n").await;
    expect_cmd(&mut c, &["REPLCONF", "capa", "eof", "capa", "psync2"]).await;
    c.send_raw(b"+OK\r\n").await;
    expect_cmd(&mut c, &["PSYNC", "?", "-1"]).await;
    c.send_raw(format!("+FULLRESYNC {REPLID} 100\r\n").as_bytes())
        .await;
    c.send_raw(b"\n\n").await;
    let mark = "m".repeat(40);
    c.send_raw(format!("$EOF:{mark}\r\n").as_bytes()).await;
    // In pieces, the mark split across two of them.
    let (a, b) = payload.split_at(payload.len() / 2);
    c.send_raw(a).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut rest = b.to_vec();
    rest.extend_from_slice(&mark.as_bytes()[..20]);
    c.send_raw(&rest).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    c.send_raw(&mark.as_bytes()[20..]).await;

    eventually(Duration::from_secs(10), || {
        let repl = repl.clone();
        async move { repl.is_connected() }
    })
    .await;
    // The snapshot replaced the dataset.
    assert_eq!(get(&engine, 0, "foo").as_deref(), Some("bar"));
    assert_eq!(get(&engine, 0, "stale"), None);

    // The stream: databases, a transaction, keep-alives, a #PUT record
    // (and one that cannot be decoded), a command that fails here,
    // PUBLISH, and a GETACK.
    let mut news = pubsub.subscribe(Bytes::from("news"));
    let put = solikv_persist::rdb::encode_entry(&solikv_core::types::KeyEntry::new(
        solikv_core::types::RedisValue::String(Bytes::from("put-value")),
    ));
    let mut stream = Vec::new();
    stream.extend(encode_str(&["SELECT", "1"]));
    stream.extend(encode_str(&["SET", "in1", "one"]));
    stream.extend(encode_str(&["SELECT", "0"]));
    stream.extend(encode_str(&["MULTI"]));
    stream.extend(encode_str(&["SET", "ta", "1"]));
    stream.extend(encode_str(&["INCR", "ta"]));
    stream.extend(encode_str(&["EXEC"]));
    stream.extend(encode_str(&["EXEC"]));
    stream.extend_from_slice(b"\n");
    stream.extend(encode(&[b"#PUT", b"putkey", &put]));
    stream.extend(encode(&[b"#PUT", b"badput", b"\xffgarbage"]));
    stream.extend(encode(&[b"#PUT", b"short"]));
    stream.extend(encode_str(&["INCR", "foo"]));
    stream.extend(encode_str(&["PUBLISH", "news", "hello"]));
    stream.extend(encode_str(&["PING"]));
    stream.extend(encode_str(&["REPLCONF", "GETACK", "*"]));
    c.send_raw(&stream).await;
    // Periodic acknowledgements may come first; the one GETACK asked for
    // counts the stream.
    let mut acked = 0;
    while acked <= 100 {
        let ack = next_cmd(&mut c).await;
        assert_eq!(&ack[..2], ["REPLCONF", "ACK"], "{ack:?}");
        acked = ack[2].parse::<u64>().unwrap();
    }

    assert_eq!(get(&engine, 1, "in1").as_deref(), Some("one"));
    assert_eq!(get(&engine, 0, "in1"), None);
    assert_eq!(get(&engine, 0, "ta").as_deref(), Some("2"));
    assert_eq!(get(&engine, 0, "putkey").as_deref(), Some("put-value"));
    assert_eq!(get(&engine, 0, "badput"), None);
    assert_eq!(get(&engine, 0, "foo").as_deref(), Some("bar"));
    let msg = tokio::time::timeout(Duration::from_secs(5), news.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&msg.message[..], b"hello");

    // Promoted mid-stream: the link stops at the next thing it reads.
    repl.no_one().unwrap();
    c.send_raw(&encode_str(&["PING"])).await;
    assert!(c.closed_within(Duration::from_secs(5)).await);
    assert!(repl.status().is_none());
    // A master again: it takes writes.
    let r = engine.execute("SET", &[Bytes::from("w"), Bytes::from("1")]);
    assert!(matches!(r, solikv_core::CommandResponse::Ok), "{r:?}");
}

/// A Redis master's snapshot (it starts with `REDIS`) is read with the
/// Redis RDB importer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_from_a_redis_snapshot() {
    let tmp = Tmp::new("repl-redis");
    let master = FakeMaster::new().await;
    let (engine, _) = engine();
    let repl = replica(engine.clone(), &tmp.0, ReplConfig::default());
    repl.replicaof("127.0.0.1".into(), master.port).unwrap();

    let mut c = master.accept().await;
    handshake(&mut c).await;
    expect_cmd(&mut c, &["PSYNC", "?", "-1"]).await;
    // REDIS0009, SELECTDB 0, a string foo=bar, EOF, an 8-byte checksum.
    let mut rdb = b"REDIS0009".to_vec();
    rdb.extend_from_slice(&[0xFE, 0x00, 0x00, 3]);
    rdb.extend_from_slice(b"foo");
    rdb.push(3);
    rdb.extend_from_slice(b"bar");
    rdb.push(0xFF);
    rdb.extend_from_slice(&[0; 8]);
    c.send_raw(format!("+FULLRESYNC {REPLID} 7\r\n${}\r\n", rdb.len()).as_bytes())
        .await;
    c.send_raw(&rdb).await;
    eventually(Duration::from_secs(10), || {
        let repl = repl.clone();
        async move { repl.is_connected() }
    })
    .await;
    assert_eq!(get(&engine, 0, "foo").as_deref(), Some("bar"));
    let info = match engine.execute("INFO", &[Bytes::from("replication")]) {
        solikv_core::CommandResponse::BulkString(b) => String::from_utf8_lossy(&b).to_string(),
        other => panic!("{other:?}"),
    };
    assert!(info.contains("role:slave"), "{info}");
    assert!(info.contains("master_link_status:up"), "{info}");
    repl.no_one().unwrap();
    drop(c);
}

/// Promoted while the snapshot is still arriving: the staged file is
/// removed and the dataset left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_during_a_full_sync_discards_it() {
    let tmp = Tmp::new("repl-abort");
    let master = FakeMaster::new().await;
    let payload = soli_snapshot(&[("remote", "1")]).await;
    let (engine, _) = engine();
    engine.execute("SET", &[Bytes::from("local"), Bytes::from("kept")]);
    let repl = replica(engine.clone(), &tmp.0, ReplConfig::default());
    repl.replicaof("127.0.0.1".into(), master.port).unwrap();

    let mut c = master.accept().await;
    handshake(&mut c).await;
    expect_cmd(&mut c, &["PSYNC", "?", "-1"]).await;
    c.send_raw(format!("+FULLRESYNC {REPLID} 1\r\n${}\r\n", payload.len()).as_bytes())
        .await;
    c.send_raw(&payload[..10]).await;
    eventually(Duration::from_secs(5), || {
        let repl = repl.clone();
        async move { repl.status().is_some_and(|s| s.sync_in_progress) }
    })
    .await;
    let staged = || {
        std::fs::read_dir(&tmp.0)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("temp-repl-")
            })
            .count()
    };
    assert_eq!(staged(), 1);
    repl.no_one().unwrap();
    c.s.write_all(&payload[10..]).await.unwrap();
    assert!(c.closed_within(Duration::from_secs(5)).await);
    eventually(Duration::from_secs(5), || {
        let n = staged();
        async move { n == 0 }
    })
    .await;
    assert_eq!(get(&engine, 0, "local").as_deref(), Some("kept"));
    assert_eq!(get(&engine, 0, "remote"), None);
}
