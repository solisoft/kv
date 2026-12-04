//! The cluster bus server against raw frames (what it accepts, what it drops,
//! when it closes a connection), plus the public helpers of `auth` and
//! `consistent_hash`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use solikv_cluster::auth::{AuthError, ClusterSecret, Envelope, NonceMemory, UNBOUND_RECEIVER};
use solikv_cluster::gossip::{now_ms, start_bus_server, Bus, Header, Message};
use solikv_cluster::ConsistentHash;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const SECRET: &str = "a-cluster-secret-of-at-least-32-bytes!!";
const ME: &str = "1111111111111111111111111111111111111111";

fn secret() -> ClusterSecret {
    ClusterSecret::new(SECRET).unwrap()
}

fn header(id: &str) -> Header {
    Header {
        id: id.into(),
        ip: "127.0.0.1".into(),
        port: 7001,
        cport: 17001,
        hostname: String::new(),
        master: None,
        current_epoch: 1,
        config_epoch: 1,
        offset: 0,
        slots: vec![],
        paused: false,
        state_ok: true,
    }
}

fn ping(id: &str) -> Message {
    Message::Ping {
        h: header(id),
        ping_id: String::new(),
        gossip: vec![],
    }
}

fn seal(payload: &str, receiver: &str) -> String {
    Envelope::seal(
        payload,
        &secret(),
        now_ms(),
        &solikv_cluster::auth::new_nonce(),
        receiver,
    )
}

/// A bus server on an ephemeral port, its message queue and its bus.
async fn server() -> (SocketAddr, mpsc::UnboundedReceiver<Message>, Arc<Bus>) {
    // Find a free port, then let the bus server bind it.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let (tx, rx) = mpsc::unbounded_channel();
    let bus = Bus::new(secret());
    let me = Arc::new(parking_lot::RwLock::new(ME.to_string()));
    start_bus_server(addr, secret(), me, tx, bus.clone())
        .await
        .unwrap();
    (addr, rx, bus)
}

async fn next(rx: &mut mpsc::UnboundedReceiver<Message>) -> Message {
    tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("a message within 10 s")
        .expect("channel open")
}

/// The server closed the connection (EOF or reset) within 10 s.
async fn closed(s: &mut TcpStream) -> bool {
    let mut buf = [0u8; 16];
    matches!(
        tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf)).await,
        Ok(Ok(0)) | Ok(Err(_))
    )
}

#[tokio::test]
async fn bad_frames_are_dropped_and_good_ones_delivered_in_order() {
    let (addr, mut rx, bus) = server().await;
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut wire = Vec::new();
    wire.extend_from_slice(b"\xff\xfe not utf-8\n");
    wire.extend_from_slice(b"   \n");
    wire.extend_from_slice(b"not a signed frame\n");
    // Signed, but not a bus message.
    wire.extend_from_slice(seal("{\"type\":\"nonsense\"}", ME).as_bytes());
    // Unaddressed, and it carries authority: refused.
    let fail = Message::Fail {
        h: header(&"2".repeat(40)),
        node: ME.into(),
    };
    wire.extend_from_slice(seal(&fail.encode(), UNBOUND_RECEIVER).as_bytes());
    // An unaddressed PING is the handshake: accepted.
    wire.extend_from_slice(seal(&ping(&"2".repeat(40)).encode(), UNBOUND_RECEIVER).as_bytes());
    // The same connection claiming another node: refused.
    wire.extend_from_slice(seal(&ping(&"3".repeat(40)).encode(), ME).as_bytes());
    // Back to the first identity, addressed: accepted.
    wire.extend_from_slice(seal(&fail.encode(), ME).as_bytes());
    s.write_all(&wire).await.unwrap();

    match next(&mut rx).await {
        Message::Ping { h, .. } => assert_eq!(h.id, "2".repeat(40)),
        other => panic!("expected the handshake ping, got {other:?}"),
    }
    match next(&mut rx).await {
        Message::Fail { h, node } => {
            assert_eq!(h.id, "2".repeat(40));
            assert_eq!(node, ME);
        }
        other => panic!("expected the addressed FAIL, got {other:?}"),
    }
    assert_eq!(bus.received.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert!(rx.try_recv().is_err(), "nothing else got through");
}

#[tokio::test]
async fn a_truncated_or_oversized_frame_closes_the_connection() {
    let (addr, mut rx, _bus) = server().await;
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(b"no newline before the end").await.unwrap();
    s.shutdown().await.unwrap();
    assert!(closed(&mut s).await);

    let mut s = TcpStream::connect(addr).await.unwrap();
    let big = vec![b'a'; solikv_cluster::auth::MAX_FRAME_BYTES + 16];
    // The server may close before reading it all: a write error is fine.
    let _ = s.write_all(&big).await;
    assert!(closed(&mut s).await);
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn the_connection_closes_once_nobody_listens() {
    let (addr, rx, _bus) = server().await;
    drop(rx);
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(seal(&ping(&"2".repeat(40)).encode(), ME).as_bytes())
        .await
        .unwrap();
    assert!(closed(&mut s).await);
}

#[tokio::test]
async fn two_buses_talk_and_a_moved_peer_gets_a_new_link() {
    let (addr, mut rx, _bus) = server().await;
    let sender = Bus::new(secret());
    assert!(!sender.is_tls());
    let msg = ping(&"2".repeat(40));
    // First to a dead address, then to the live one: the link follows.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = probe.local_addr().unwrap();
    drop(probe);
    sender.send("peer", dead, ME, &msg);
    sender.send("peer", addr, ME, &msg);
    assert_eq!(next(&mut rx).await, msg);
    let links = sender.links();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].node, "peer");
    assert!(links[0].created_ms > 0);
    assert_eq!(sender.sent.load(std::sync::atomic::Ordering::Relaxed), 2);
    sender.forget("peer");
    assert!(sender.links().is_empty());
}

#[test]
fn message_kinds() {
    let h = header(ME);
    let kinds: Vec<&str> = [
        ping(ME),
        Message::Pong {
            h: h.clone(),
            ping_id: String::new(),
            gossip: vec![],
        },
        Message::Meet {
            h: h.clone(),
            ping_id: String::new(),
            gossip: vec![],
        },
        Message::Fail {
            h: h.clone(),
            node: String::new(),
        },
        Message::Update {
            h: h.clone(),
            node: String::new(),
            config_epoch: 0,
            slots: vec![],
        },
        Message::AuthRequest {
            h: h.clone(),
            force: false,
            master_epoch: 0,
            master_slots: vec![],
        },
        Message::AuthAck { h: h.clone() },
        Message::MfStart { h: h.clone() },
        Message::Publish {
            h,
            channel: String::new(),
            message: String::new(),
            shard: false,
        },
    ]
    .iter()
    .map(Message::kind)
    .collect();
    assert_eq!(
        kinds,
        ["ping", "pong", "meet", "fail", "update", "auth-req", "auth-ack", "mfstart", "publish"]
    );
}

#[test]
fn an_update_with_a_slot_past_the_table_is_refused() {
    let m = Message::Update {
        h: header(ME),
        node: ME.into(),
        config_epoch: 1,
        slots: vec![(0, 16384)],
    };
    assert_eq!(Message::decode(&m.encode()), None);
    let m = Message::Update {
        h: header(ME),
        node: ME.into(),
        config_epoch: 1,
        slots: vec![(0, 16383)],
    };
    assert_eq!(Message::decode(&m.encode()), Some(m));
}

#[test]
fn envelope_edge_cases() {
    let s = secret();
    let nonce = solikv_cluster::auth::new_nonce();
    let now = now_ms();
    let mut mem = NonceMemory::new();
    // Empty payload, empty signature, empty receiver: malformed.
    for frame in [
        format!("|{now}|{nonce}|{ME}|sig"),
        format!("p|{now}|{nonce}|{ME}|"),
        format!("p|{now}|{nonce}||sig"),
    ] {
        assert_eq!(
            Envelope::open(&frame, &s, now, &mut mem, ME).unwrap_err(),
            AuthError::Malformed,
            "{frame}"
        );
    }
    // A signature of the wrong length never verifies.
    let frame = format!("p|{now}|{nonce}|{ME}|abc");
    assert_eq!(
        Envelope::open(&frame, &s, now, &mut mem, ME).unwrap_err(),
        AuthError::BadSignature
    );
    // The nonce memory.
    assert!(!mem.contains(&nonce));
    mem.remember(&nonce, now, now).unwrap();
    assert!(mem.contains(&nonce));
    assert!(!mem.contains("not-a-nonce"));
    assert_eq!(mem.remember(&nonce, now, now), Err(AuthError::Replay));
}

#[test]
fn consistent_hash_ring() {
    let mut ring = ConsistentHash::default();
    assert_eq!(ConsistentHash::num_slots(), 16384);
    ring.distribute_evenly(); // no nodes: nothing to do
    assert_eq!(ring.get_node(b"foo"), None);
    ring.add_node("a", &[(0, 8191)]);
    ring.add_node("b", &[(8192, 20000)]); // clamped to the table
    assert_eq!(ring.nodes(), ["a".to_string(), "b".to_string()]);
    assert_eq!(ConsistentHash::key_slot(b"foo"), 12182);
    assert_eq!(ring.get_node(b"foo"), Some("b"));
    assert_eq!(ring.get_node(b"{bar}x"), Some("a"), "bar is slot 5061");
    // An empty hash tag hashes the whole key, as Redis does.
    assert_eq!(
        ConsistentHash::key_slot(b"foo{}{bar}"),
        solikv_core::keyspace::hash_slot(b"foo{}{bar}")
    );
    assert_ne!(
        ConsistentHash::key_slot(b"foo{}{bar}"),
        ConsistentHash::key_slot(b"bar")
    );
}
