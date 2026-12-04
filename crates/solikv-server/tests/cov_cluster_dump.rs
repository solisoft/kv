//! `cluster_dump`: the dump/restore tool, against a real cluster node (round
//! trips of every readable type, both file formats) and against scripted
//! fake nodes (authentication, malformed and vanishing replies, nodes that
//! fail mid-way).

mod common;

use std::io::{BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use common::{wait_until, Server, TmpDir};
use solikv_server::cluster_dump::{
    connect_node, dump_cluster, read_reply, restore_cluster, scan_all_keys, Reply,
};

const SECRET: &str = "a-cluster-password-of-at-least-32-bytes!!";

// ---------------------------------------------------------------------------
// A scripted RESP node
// ---------------------------------------------------------------------------

type Log = Arc<Mutex<Vec<Vec<String>>>>;

/// What a fake node answers a command with (`None`: hang up).
type Handler = dyn Fn(&[String], u16) -> Option<Vec<u8>>;

struct Fake {
    port: u16,
    log: Log,
}

impl Fake {
    /// Every command it received, as text.
    fn received(&self) -> Vec<Vec<String>> {
        self.log.lock().unwrap().clone()
    }
}

/// A node answering each command with `handler(args, own port)`; `None`
/// closes the connection.
fn fake(handler: impl Fn(&[String], u16) -> Option<Vec<u8>> + Send + Sync + 'static) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handler = Arc::new(handler);
    let log: Log = Arc::default();
    let log2 = log.clone();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(s) = s else { continue };
            let (handler, log) = (handler.clone(), log2.clone());
            std::thread::spawn(move || serve(s, port, &*handler, &log));
        }
    });
    Fake { port, log }
}

fn serve(s: TcpStream, port: u16, handler: &Handler, log: &Log) {
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut w = s;
    // A command is an array of bulk strings: a RESP reply, as it happens.
    while let Ok(Reply::Array(Some(items))) = read_reply(&mut r) {
        let args: Vec<String> = items
            .into_iter()
            .map(|i| match i {
                Reply::Bulk(Some(b)) => String::from_utf8_lossy(&b).into_owned(),
                other => panic!("not a command argument: {other:?}"),
            })
            .collect();
        log.lock().unwrap().push(args.clone());
        match handler(&args, port) {
            Some(reply) => {
                if w.write_all(&reply).is_err() {
                    return;
                }
            }
            None => return,
        }
    }
}

fn bulk(s: &str) -> Vec<u8> {
    format!("${}\r\n{}\r\n", s.len(), s).into_bytes()
}

fn arr(items: Vec<Vec<u8>>) -> Vec<u8> {
    let mut out = format!("*{}\r\n", items.len()).into_bytes();
    for i in items {
        out.extend(i);
    }
    out
}

fn raw(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn nodes_line(id: char, port: u16, flags: &str, slots: &str) -> String {
    format!(
        "{} 127.0.0.1:{port}@{} {flags} - 0 0 1 connected {slots}\n",
        id.to_string().repeat(40),
        port as u32 + 10000
    )
}

// ---------------------------------------------------------------------------
// Replies and connections
// ---------------------------------------------------------------------------

#[test]
fn replies_too_deep_null_arrays_and_unknown_types() {
    let deep = format!("{}:1\r\n", "*1\r\n".repeat(18));
    let e = read_reply(&mut deep.as_bytes()).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
    assert!(e.to_string().contains("nested too deeply"), "{e}");
    assert_eq!(
        read_reply(&mut &b"*-1\r\n"[..]).unwrap(),
        Reply::Array(None)
    );
    let e = read_reply(&mut &b"?what\r\n"[..]).unwrap_err();
    assert!(e.to_string().contains("unexpected reply type '?'"), "{e}");
    let e = read_reply(&mut &b":12\n"[..]).unwrap_err();
    assert!(e.to_string().contains("truncated reply line"), "{e}");
}

#[test]
fn authentication_failures_name_the_reply() {
    let node = fake(|args, _| {
        Some(match (args[0].as_str(), args.len()) {
            ("AUTH", 3) => raw("-WRONGPASS invalid username-password pair\r\n"),
            ("AUTH", _) => match args[1].as_str() {
                "good" => raw("+OK\r\n"),
                "int" => raw(":1\r\n"),
                "nil" => raw("$-1\r\n"),
                _ => arr(vec![bulk("a"), raw(":2\r\n")]),
            },
            _ => raw("+PONG\r\n"),
        })
    });
    let fails = |user: Option<&str>, pwd: &str| -> String {
        match connect_node("127.0.0.1", node.port, user, Some(pwd), None) {
            Ok(_) => panic!("AUTH {pwd} accepted"),
            Err(e) => {
                assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied);
                e.to_string()
            }
        }
    };
    assert_eq!(
        fails(Some("u"), "p"),
        "authentication failed: WRONGPASS invalid username-password pair"
    );
    assert_eq!(fails(None, "int"), "authentication failed: 1");
    assert_eq!(fails(None, "nil"), "authentication failed: ");
    assert_eq!(fails(None, "arr"), "authentication failed: a 2");
    let Ok(mut conn) = connect_node("[127.0.0.1]", node.port, None, Some("good"), None) else {
        panic!("good password refused")
    };
    assert_eq!(conn.cmd(&[b"PING"]).unwrap(), Reply::Status("PONG".into()));
    let log = node.received();
    assert!(log.contains(&vec!["AUTH".into(), "u".into(), "p".into()]));
    assert!(log.contains(&vec!["AUTH".into(), "good".into()]));
}

// ---------------------------------------------------------------------------
// SCAN through a node
// ---------------------------------------------------------------------------

#[test]
fn scan_skips_vanished_keys_and_renders_every_type() {
    let node = fake(|args, _| {
        let key = args.get(1).map(String::as_str).unwrap_or("");
        Some(match args[0].as_str() {
            "SCAN" => arr(vec![
                bulk("0"),
                arr(["gone", "expired", "nodump", "s", "set", "z", "x", "l"]
                    .iter()
                    .map(|k| bulk(k))
                    .collect()),
            ]),
            "TYPE" => raw(match key {
                "gone" => "+none\r\n",
                "set" => "+set\r\n",
                "z" => "+zset\r\n",
                "x" => "+stream\r\n",
                "l" => "+list\r\n",
                _ => "+string\r\n",
            }),
            "PTTL" => raw(match key {
                "expired" => ":-2\r\n",
                "z" => ":5000\r\n",
                _ => ":-1\r\n",
            }),
            "DUMP" if key == "nodump" => raw("$-1\r\n"),
            "DUMP" => bulk(&format!("payload-{key}")),
            "GET" => raw("+hello\r\n"),
            "SMEMBERS" => arr(vec![bulk("a"), bulk("b")]),
            "ZRANGE" => arr(vec![bulk("m"), bulk("1.5"), bulk("n"), bulk("2")]),
            // Not an array: read as an empty list.
            "LRANGE" => raw(":0\r\n"),
            other => panic!("unexpected {other}"),
        })
    });
    let Ok(mut conn) = connect_node("127.0.0.1", node.port, None, None, None) else {
        panic!("connect")
    };
    let keys = scan_all_keys(&mut conn).unwrap();
    let names: Vec<&str> = keys.iter().map(|k| k.key.as_str()).collect();
    assert_eq!(
        names,
        ["s", "set", "z", "x", "l"],
        "vanished keys are skipped"
    );
    let by = |k: &str| keys.iter().find(|d| d.key == k).unwrap();
    assert_eq!(by("s").value, serde_json::json!("hello"));
    assert_eq!(by("s").ttl_ms, None);
    assert_eq!(
        by("s").dump.as_deref(),
        Some(
            base64::engine::general_purpose::STANDARD
                .encode("payload-s")
                .as_str()
        )
    );
    assert_eq!(by("set").value, serde_json::json!(["a", "b"]));
    assert_eq!(
        by("z").value,
        serde_json::json!([{"member": "m", "score": 1.5}, {"member": "n", "score": 2.0}])
    );
    assert_eq!(by("z").ttl_ms, Some(5000));
    assert_eq!(by("x").value, serde_json::Value::Null);
    assert_eq!(by("l").value, serde_json::json!([]));
}

#[test]
fn a_malformed_scan_reply_is_an_error() {
    let node = fake(|_, _| Some(arr(vec![bulk("0")])));
    let Ok(mut conn) = connect_node("127.0.0.1", node.port, None, None, None) else {
        panic!("connect")
    };
    let e = scan_all_keys(&mut conn).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(e.to_string(), "malformed SCAN reply");
}

// ---------------------------------------------------------------------------
// dump_cluster against fakes
// ---------------------------------------------------------------------------

#[test]
fn a_seed_that_lists_no_master_writes_no_dump() {
    // CLUSTER NODES answered with an array: its text is the items joined.
    let node = fake(|_, _| Some(arr(vec![bulk("x"), bulk("y")])));
    let dir = TmpDir::new("cov-dump-nomaster");
    let out = dir.0.join("d.jsonl");
    // A bare port means 127.0.0.1.
    let e = dump_cluster(
        &out,
        "jsonl",
        &node.port.to_string(),
        None,
        None,
        None,
        None,
    )
    .unwrap_err()
    .to_string();
    assert_eq!(
        e,
        format!(
            "seed node 127.0.0.1:{} listed no masters (reply: \"x y\")",
            node.port
        )
    );
    assert!(!out.exists());
}

#[test]
fn a_node_that_fails_fails_the_whole_dump() {
    let broken = fake(|args, _| {
        Some(match args[0].as_str() {
            "AUTH" => raw("+OK\r\n"),
            _ => raw("-ERR boom\r\n"),
        })
    });
    let other = broken.port;
    let seed = fake(move |args, me| {
        Some(match args[0].as_str() {
            "AUTH" => raw("+OK\r\n"),
            "CLUSTER" => bulk(&format!(
                "{}{}{}",
                nodes_line('a', me, "myself,master", "0-8191"),
                nodes_line('b', other, "master", "8192-16383"),
                nodes_line('c', 1, "slave", ""),
            )),
            "SCAN" => arr(vec![bulk("0"), arr(vec![])]),
            other => panic!("unexpected {other}"),
        })
    });
    let dir = TmpDir::new("cov-dump-broken");
    let out = dir.0.join("d.jsonl");
    let e = dump_cluster(
        &out,
        "jsonl",
        &format!("127.0.0.1:{}", seed.port),
        None,
        Some("seed-pw"),
        Some("node-pw"),
        None,
    )
    .unwrap_err()
    .to_string();
    assert!(
        e.starts_with("1 of 2 nodes could not be dumped, no file written: "),
        "{e}"
    );
    assert!(e.contains(&format!("127.0.0.1:{other}: ERR boom")), "{e}");
    assert!(!out.exists(), "no partial dump");
    // The seed is authenticated with the seed password, the others with the
    // per-node one.
    assert!(seed
        .received()
        .iter()
        .all(|c| c[0] != "AUTH" || c[1] == "seed-pw"));
    assert!(broken
        .received()
        .contains(&vec!["AUTH".into(), "node-pw".into()]));
}

// ---------------------------------------------------------------------------
// restore_cluster against fakes
// ---------------------------------------------------------------------------

fn write_jsonl(path: &Path, keys: &[serde_json::Value]) {
    let mut text = serde_json::json!({"version": 2, "nodes": [], "created_at": "now"}).to_string();
    for k in keys {
        text.push('\n');
        text.push_str(&k.to_string());
    }
    std::fs::write(path, text).unwrap();
}

#[test]
fn a_link_that_breaks_mid_restore_counts_the_key_as_failed() {
    let target = fake(|args, _| match args[0].as_str() {
        "AUTH" => Some(raw("+OK\r\n")),
        _ => None, // RESTORE: hang up
    });
    let owner = target.port;
    let seed = fake(move |args, _| {
        Some(match args[0].as_str() {
            "AUTH" => raw("+OK\r\n"),
            _ => bulk(&nodes_line('b', owner, "master", "0-16383")),
        })
    });
    let dir = TmpDir::new("cov-restore-broken");
    let file = dir.0.join("d.jsonl");
    let payload = base64::engine::general_purpose::STANDARD.encode(b"opaque");
    write_jsonl(
        &file,
        &[serde_json::json!({
            "key": "k", "key_bytes": [], "type": "string", "ttl_ms": null,
            "value": "v", "dump": payload,
        })],
    );
    let got = restore_cluster(
        &file,
        &format!("127.0.0.1:{}", seed.port),
        None,
        Some("seed-pw"),
        Some("node-pw"),
        None,
    )
    .unwrap();
    assert_eq!(got, (0, 1));
    let log = target.received();
    assert_eq!(
        log[0],
        ["AUTH", "node-pw"],
        "another node: the per-node password"
    );
    assert_eq!(log[1], ["RESTORE", "k", "0", "opaque", "REPLACE"]);
}

// ---------------------------------------------------------------------------
// A real node
// ---------------------------------------------------------------------------

fn cluster_node(dir: &Path) -> Server {
    let srv = Server::start(
        dir,
        &[
            "--cluster-enabled",
            "--cluster-password",
            SECRET,
            "--cluster-node-timeout",
            "5000",
        ],
    );
    srv.client().ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
    let mut c = srv.client();
    wait_until(Duration::from_secs(20), || {
        c.cmd(&["SET", "dump:s", "hello"]) == "+OK\r\n"
    });
    srv
}

#[test]
fn every_type_round_trips_through_both_formats() {
    let dir = TmpDir::new("cov-dump-real");
    let srv = cluster_node(&dir.0);
    let mut c = srv.client();
    assert_eq!(c.int(&["SADD", "dump:set", "a", "b"]), 2);
    assert_eq!(c.int(&["ZADD", "dump:z", "1.5", "m", "2", "n"]), 2);
    assert_eq!(c.int(&["RPUSH", "dump:l", "x", "y"]), 2);
    assert_eq!(c.int(&["HSET", "dump:h", "f", "v"]), 1);
    c.ok(&["SET", "dump:t", "ttl", "PX", "600000"]);
    let addr = format!("127.0.0.1:{}", srv.port);

    // JSONL: readable values beside the payloads.
    let jsonl = dir.0.join("d.jsonl");
    assert_eq!(
        dump_cluster(&jsonl, "jsonl", &addr, None, None, None, None).unwrap(),
        (6, 1)
    );
    let text = std::fs::read_to_string(&jsonl).unwrap();
    let mut lines = text.lines();
    let header: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["version"], 2);
    assert_eq!(header["nodes"][0]["port"], srv.port);
    let keys: Vec<serde_json::Value> = lines.map(|l| serde_json::from_str(l).unwrap()).collect();
    let by = |k: &str| keys.iter().find(|d| d["key"] == k).unwrap().clone();
    let mut set: Vec<String> = serde_json::from_value(by("dump:set")["value"].clone()).unwrap();
    set.sort();
    assert_eq!(set, ["a", "b"]);
    assert_eq!(
        by("dump:z")["value"],
        serde_json::json!([{"member": "m", "score": 1.5}, {"member": "n", "score": 2.0}])
    );
    assert_eq!(by("dump:t")["type"], "string");
    assert!(by("dump:t")["ttl_ms"].as_i64().unwrap() > 0);
    assert!(by("dump:h")["dump"].is_string());

    // Binary: the magic, then the same records; it restores everything.
    let bin = dir.0.join("d.bin");
    assert_eq!(
        dump_cluster(&bin, "binary", &addr, None, None, None, None).unwrap(),
        (6, 1)
    );
    assert!(std::fs::read(&bin)
        .unwrap()
        .starts_with(b"SLKVCLST\x02\x00"));
    c.ok(&["FLUSHALL"]);
    assert_eq!(c.int(&["DBSIZE"]), 0);
    assert_eq!(
        restore_cluster(&bin, &addr, None, None, None, None).unwrap(),
        (6, 0)
    );
    assert_eq!(c.int(&["SCARD", "dump:set"]), 2);
    assert_eq!(c.bulk(&["ZSCORE", "dump:z", "m"]), "1.5\r\n");
    assert_eq!(
        c.cmd(&["LRANGE", "dump:l", "0", "-1"]),
        "*2\r\n$1\r\nx\r\n$1\r\ny\r\n"
    );
    assert_eq!(c.bulk(&["HGET", "dump:h", "f"]), "v\r\n");
    let pttl = c.int(&["PTTL", "dump:t"]);
    assert!(pttl > 0 && pttl <= 600_000, "the TTL survives: {pttl}");

    // A version-1 file: no payloads, the key by name; a type version 1 could
    // not record fails alone.
    let v1 = dir.0.join("v1.jsonl");
    write_jsonl(
        &v1,
        &[
            serde_json::json!({"key": "v1:list", "key_bytes": [], "type": "list",
                               "ttl_ms": null, "value": ["p", "q"]}),
            serde_json::json!({"key": "v1:stream", "key_bytes": [], "type": "stream",
                               "ttl_ms": null, "value": null}),
        ],
    );
    assert_eq!(
        restore_cluster(&v1, &addr, None, None, None, None).unwrap(),
        (1, 1)
    );
    assert_eq!(
        c.cmd(&["LRANGE", "v1:list", "0", "-1"]),
        "*2\r\n$1\r\np\r\n$1\r\nq\r\n"
    );
    assert_eq!(c.int(&["EXISTS", "v1:stream"]), 0);
}
