//! Keyspace notifications: with `notify-keyspace-events` on, each write
//! publishes Redis' event name on `__keyevent@<db>__:<event>` (message: the
//! key) and on `__keyspace@<db>__:<key>` (message: the event).

mod cov_dispatch_util;
use bytes::Bytes;
use cov_dispatch_util::*;
use solikv_engine::dispatch::{flags_to_string, parse_notify_flags};
use solikv_engine::CommandEngine;

struct Events {
    rx: tokio::sync::broadcast::Receiver<solikv_pubsub::broker::PubSubMessage>,
}

impl Events {
    /// Every keyevent published since the last call, as `(event, key)`.
    fn take(&mut self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        while let Ok(m) = self.rx.try_recv() {
            let ch = String::from_utf8_lossy(&m.channel).to_string();
            let ev = ch.rsplit(':').next().unwrap().to_string();
            out.push((ev, String::from_utf8_lossy(&m.message).to_string()));
        }
        out
    }
}

fn setup(flags: &str) -> (std::sync::Arc<CommandEngine>, Events) {
    let (e, pubsub) = engine_and_pubsub();
    assert_ok(&cmd(
        &e,
        "CONFIG",
        &["SET", "notify-keyspace-events", flags],
    ));
    let rx = pubsub.psubscribe("__keyevent@0__:*".to_string());
    (e, Events { rx })
}

/// Run `line` (expected to succeed) and return the events it published.
#[track_caller]
fn ev(e: &CommandEngine, events: &mut Events, line: &str) -> Vec<(String, String)> {
    let r = run(e, line);
    assert!(!r.is_error(), "{line}: {r:?}");
    events.take()
}

fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
    v.iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

#[test]
fn flag_strings_round_trip() {
    let all = parse_notify_flags("KEg$lshztxe");
    assert_eq!(flags_to_string(all), "KEg$lshztxe");
    // Unknown letters are ignored; without K or E nothing is enabled.
    assert_eq!(parse_notify_flags("g$lshztxe?"), 0);
    assert_eq!(flags_to_string(0), "");
    assert_eq!(flags_to_string(parse_notify_flags("Kl")), "Kl");
}

#[test]
fn string_and_generic_events() {
    let (e, mut x) = setup("KEA");
    assert_eq!(
        ev(&e, &mut x, "MSET a 1 b 2"),
        pairs(&[("set", "a"), ("set", "b")])
    );
    assert_eq!(
        ev(&e, &mut x, "MSETNX c 1 d 2"),
        pairs(&[("set", "c"), ("set", "d")])
    );
    assert_eq!(ev(&e, &mut x, "INCR n"), pairs(&[("incrby", "n")]));
    assert_eq!(ev(&e, &mut x, "INCRBY n 4"), pairs(&[("incrby", "n")]));
    assert_eq!(ev(&e, &mut x, "DECR n"), pairs(&[("decrby", "n")]));
    assert_eq!(ev(&e, &mut x, "DECRBY n 2"), pairs(&[("decrby", "n")]));
    assert_eq!(
        ev(&e, &mut x, "INCRBYFLOAT f 1.5"),
        pairs(&[("incrbyfloat", "f")])
    );
    assert_eq!(ev(&e, &mut x, "GETDEL c"), pairs(&[("getdel", "c")]));
    assert_eq!(ev(&e, &mut x, "GETEX d EX 100"), pairs(&[("getex", "d")]));

    assert_eq!(ev(&e, &mut x, "EXPIRE a 100"), pairs(&[("expire", "a")]));
    assert_eq!(
        ev(&e, &mut x, "PEXPIRE b 100000"),
        pairs(&[("expire", "b")])
    );
    assert_eq!(ev(&e, &mut x, "PERSIST b"), pairs(&[("persist", "b")]));
    let future = solikv_core::types::now_millis() + 100_000;
    assert_eq!(
        ev(&e, &mut x, &format!("PEXPIREAT b {future}")),
        pairs(&[("expire", "b")])
    );
    assert_eq!(
        ev(&e, &mut x, &format!("EXPIREAT b {}", future / 1000)),
        pairs(&[("expire", "b")])
    );
    // A deadline already past deletes the key: "del", not "expire".
    assert_eq!(ev(&e, &mut x, "EXPIRE a 0"), pairs(&[("del", "a")]));
    assert_eq!(ev(&e, &mut x, "EXPIREAT b 1"), pairs(&[("del", "b")]));
    // Nothing changed, nothing published.
    assert_eq!(ev(&e, &mut x, "EXPIRE missing 10"), pairs(&[]));

    run(&e, "SET r v");
    x.take();
    assert_eq!(
        ev(&e, &mut x, "RENAME r r2"),
        pairs(&[("rename_from", "r"), ("rename_to", "r2")])
    );
    assert_eq!(ev(&e, &mut x, "COPY r2 r3"), pairs(&[("copy_to", "r3")]));
    // COPY onto an existing key without REPLACE copies nothing.
    assert_eq!(ev(&e, &mut x, "COPY r2 r3"), pairs(&[]));

    let dump = e.execute("DUMP", &[b("r2")]);
    let R::BulkString(payload) = dump else {
        panic!("DUMP: {dump:?}")
    };
    let r = e.execute("RESTORE", &[b("restored"), b("0"), payload]);
    assert_ok(&r);
    assert_eq!(x.take(), pairs(&[("restore", "restored")]));
    assert_eq!(bulk(&run(&e, "GET restored")), "v");

    assert_eq!(ev(&e, &mut x, "SETBIT sb 3 1"), pairs(&[("setbit", "sb")]));
    assert_eq!(
        ev(&e, &mut x, "BITOP OR dest sb"),
        pairs(&[("bitop", "dest")])
    );
    assert_eq!(
        ev(&e, &mut x, "BITFIELD bf SET u8 0 255"),
        pairs(&[("setbit", "bf")])
    );
    // A read-only BITFIELD publishes nothing.
    assert_eq!(ev(&e, &mut x, "BITFIELD bf GET u8 0"), pairs(&[]));
    assert_eq!(ev(&e, &mut x, "PFADD hl a b"), pairs(&[("pfadd", "hl")]));
    assert_eq!(
        ev(&e, &mut x, "PFMERGE hl2 hl"),
        pairs(&[("pfmerge", "hl2")])
    );
    assert_eq!(
        ev(&e, &mut x, "BF.RESERVE bf2 0.01 100"),
        pairs(&[("bf.reserve", "bf2")])
    );
    assert_eq!(ev(&e, &mut x, "BF.ADD bfk a"), pairs(&[("bf.add", "bfk")]));
    assert_eq!(
        ev(&e, &mut x, "BF.MADD bfk b c"),
        pairs(&[("bf.madd", "bfk")])
    );
}

#[test]
fn list_and_set_events() {
    let (e, mut x) = setup("KEA");
    assert_eq!(ev(&e, &mut x, "LPUSH l a"), pairs(&[("lpush", "l")]));
    assert_eq!(ev(&e, &mut x, "RPUSH l b c d"), pairs(&[("rpush", "l")]));
    assert_eq!(ev(&e, &mut x, "LPUSHX l z"), pairs(&[("lpush", "l")]));
    assert_eq!(ev(&e, &mut x, "RPUSHX l y"), pairs(&[("rpush", "l")]));
    assert_eq!(ev(&e, &mut x, "LPOP l"), pairs(&[("lpop", "l")]));
    assert_eq!(ev(&e, &mut x, "RPOP l"), pairs(&[("rpop", "l")]));
    assert_eq!(
        ev(&e, &mut x, "LINSERT l BEFORE b q"),
        pairs(&[("linsert", "l")])
    );
    assert_eq!(ev(&e, &mut x, "LSET l 0 w"), pairs(&[("lset", "l")]));
    assert_eq!(ev(&e, &mut x, "LREM l 0 w"), pairs(&[("lrem", "l")]));
    assert_eq!(ev(&e, &mut x, "LTRIM l 0 10"), pairs(&[("ltrim", "l")]));
    assert_eq!(
        ev(&e, &mut x, "LMOVE l l2 LEFT RIGHT"),
        pairs(&[("lpop", "l"), ("rpush", "l2")])
    );
    assert_eq!(
        ev(&e, &mut x, "LMOVE l l2 RIGHT LEFT"),
        pairs(&[("rpop", "l"), ("lpush", "l2")])
    );
    assert_eq!(
        ev(&e, &mut x, "RPOPLPUSH l2 l"),
        pairs(&[("rpop", "l2"), ("lpush", "l")])
    );
    // Moving from an empty list publishes nothing.
    assert_eq!(ev(&e, &mut x, "RPOPLPUSH nolist l"), pairs(&[]));

    assert_eq!(
        ev(&e, &mut x, "SORT l ALPHA STORE sorted"),
        pairs(&[("sortstore", "sorted")])
    );
    assert_eq!(
        ev(&e, &mut x, "SORT nolist STORE sorted"),
        pairs(&[("del", "sorted")])
    );

    assert_eq!(ev(&e, &mut x, "SADD s a b c"), pairs(&[("sadd", "s")]));
    assert_eq!(ev(&e, &mut x, "SREM s a"), pairs(&[("srem", "s")]));
    assert_eq!(ev(&e, &mut x, "SPOP s"), pairs(&[("spop", "s")]));
    let left = strs(&run(&e, "SMEMBERS s"));
    assert_eq!(left.len(), 1);
    assert_eq!(
        ev(&e, &mut x, &format!("SMOVE s s2 {}", left[0])),
        pairs(&[("srem", "s"), ("sadd", "s2")])
    );
}

#[test]
fn hash_events() {
    let (e, mut x) = setup("KEA");
    assert_eq!(ev(&e, &mut x, "HSET h f v"), pairs(&[("hset", "h")]));
    assert_eq!(ev(&e, &mut x, "HMSET h g v n 1"), pairs(&[("hset", "h")]));
    assert_eq!(ev(&e, &mut x, "HDEL h g"), pairs(&[("hdel", "h")]));
    assert_eq!(ev(&e, &mut x, "HINCRBY h n 2"), pairs(&[("hincrby", "h")]));
    assert_eq!(
        ev(&e, &mut x, "HINCRBYFLOAT h fl 0.5"),
        pairs(&[("hincrbyfloat", "h")])
    );
    assert_eq!(ev(&e, &mut x, "HSETNX h new v"), pairs(&[("hsetnx", "h")]));
    assert_eq!(
        ev(&e, &mut x, "HEXPIRE h 100 FIELDS 1 f"),
        pairs(&[("hexpire", "h")])
    );
    assert_eq!(
        ev(&e, &mut x, "HPEXPIRE h 100000 FIELDS 1 f"),
        pairs(&[("hexpire", "h")])
    );
    assert_eq!(
        ev(&e, &mut x, "HPERSIST h FIELDS 1 f"),
        pairs(&[("hpersist", "h")])
    );
    // No field had a TTL: nothing changed.
    assert_eq!(ev(&e, &mut x, "HPERSIST h FIELDS 1 f"), pairs(&[]));
    assert_eq!(
        ev(&e, &mut x, "HGETEX h EX 100 FIELDS 1 n"),
        pairs(&[("hexpire", "h")])
    );
    assert_eq!(
        ev(&e, &mut x, "HGETEX h PERSIST FIELDS 1 n"),
        pairs(&[("hpersist", "h")])
    );
    assert_eq!(ev(&e, &mut x, "HGETEX h FIELDS 1 n"), pairs(&[]));
    assert_eq!(
        ev(&e, &mut x, "HGETDEL h FIELDS 1 n"),
        pairs(&[("hdel", "h")])
    );
    assert_eq!(ev(&e, &mut x, "HGETDEL h FIELDS 1 nope"), pairs(&[]));
    assert_eq!(
        ev(&e, &mut x, "HSETEX h2 EX 100 FIELDS 1 a b"),
        pairs(&[("hset", "h2"), ("hexpire", "h2")])
    );
    assert_eq!(
        ev(&e, &mut x, "HSETEX h2 FIELDS 1 c d"),
        pairs(&[("hset", "h2")])
    );
    // FNX with an existing field sets nothing.
    assert_eq!(ev(&e, &mut x, "HSETEX h2 FNX FIELDS 1 c e"), pairs(&[]));
}

#[test]
fn zset_stream_geo_events() {
    let (e, mut x) = setup("KEA");
    assert_eq!(
        ev(&e, &mut x, "ZADD z 1 a 2 b 3 c 4 d 5 e"),
        pairs(&[("zadd", "z")])
    );
    assert_eq!(ev(&e, &mut x, "ZREM z e"), pairs(&[("zrem", "z")]));
    assert_eq!(ev(&e, &mut x, "ZINCRBY z 1 a"), pairs(&[("zincrby", "z")]));
    assert_eq!(ev(&e, &mut x, "ZPOPMIN z"), pairs(&[("zpopmin", "z")]));
    assert_eq!(ev(&e, &mut x, "ZPOPMAX z"), pairs(&[("zpopmax", "z")]));
    assert_eq!(
        ev(&e, &mut x, "ZUNIONSTORE {z}u 1 z"),
        pairs(&[("zunionstore", "{z}u")])
    );
    assert_eq!(
        ev(&e, &mut x, "ZINTERSTORE {z}i 1 z"),
        pairs(&[("zinterstore", "{z}i")])
    );
    assert_eq!(
        ev(&e, &mut x, "ZDIFFSTORE zd 1 z"),
        pairs(&[("zdiffstore", "zd")])
    );
    assert_eq!(
        ev(&e, &mut x, "ZRANGESTORE zr z 0 -1"),
        pairs(&[("zrangestore", "zr")])
    );
    assert_eq!(
        ev(&e, &mut x, "ZREMRANGEBYRANK z 0 0"),
        pairs(&[("zremrangebyrank", "z")])
    );
    assert_eq!(
        ev(&e, &mut x, "ZREMRANGEBYSCORE z 0 100"),
        pairs(&[("zremrangebyscore", "z")])
    );

    assert_eq!(ev(&e, &mut x, "XADD st 1-1 f v"), pairs(&[("xadd", "st")]));
    assert_eq!(ev(&e, &mut x, "XADD st 2-1 f v"), pairs(&[("xadd", "st")]));
    assert_eq!(ev(&e, &mut x, "XDEL st 1-1"), pairs(&[("xdel", "st")]));
    assert_eq!(
        ev(&e, &mut x, "XGROUP CREATE st g $"),
        pairs(&[("xgroup-create", "st")])
    );
    assert_eq!(
        ev(&e, &mut x, "XGROUP SETID st g 0"),
        pairs(&[("xgroup-setid", "st")])
    );
    assert_eq!(
        ev(&e, &mut x, "XGROUP CREATECONSUMER st g c"),
        pairs(&[("xgroup-createconsumer", "st")])
    );
    // Already there: no event.
    assert_eq!(ev(&e, &mut x, "XGROUP CREATECONSUMER st g c"), pairs(&[]));
    assert_eq!(
        ev(&e, &mut x, "XGROUP DELCONSUMER st g c"),
        pairs(&[("xgroup-delconsumer", "st")])
    );
    assert_eq!(
        ev(&e, &mut x, "XGROUP DESTROY st g"),
        pairs(&[("xgroup-destroy", "st")])
    );
    assert_eq!(ev(&e, &mut x, "XGROUP DESTROY st g"), pairs(&[]));
    assert_eq!(ev(&e, &mut x, "XSETID st 5-0"), pairs(&[("xsetid", "st")]));
    assert_eq!(
        ev(&e, &mut x, "XTRIM st MAXLEN 0"),
        pairs(&[("xtrim", "st")])
    );

    assert_eq!(
        ev(&e, &mut x, "GEOADD g 13.361389 38.115556 palermo"),
        pairs(&[("geoadd", "g")])
    );
    assert_eq!(
        ev(
            &e,
            &mut x,
            "GEOSEARCHSTORE gs g FROMLONLAT 13.36 38.11 BYRADIUS 100 km"
        ),
        pairs(&[("geosearchstore", "gs")])
    );
}

#[test]
fn keyspace_channel_and_class_filter() {
    let (e, pubsub) = engine_and_pubsub();
    // Keyspace only, lists only.
    assert_ok(&cmd(&e, "CONFIG", &["SET", "notify-keyspace-events", "Kl"]));
    let mut rx = pubsub.psubscribe("__key*".to_string());
    run(&e, "SET s v");
    run(&e, "RPUSH l a");
    let mut got = Vec::new();
    while let Ok(m) = rx.try_recv() {
        got.push((
            String::from_utf8_lossy(&m.channel).to_string(),
            String::from_utf8_lossy(&m.message).to_string(),
        ));
    }
    assert_eq!(
        got,
        vec![("__keyspace@0__:l".to_string(), "rpush".to_string())]
    );
    // An error publishes nothing.
    assert_err(
        &e.execute("LPUSH", &[b("s"), Bytes::from_static(b"x")]),
        "WRONGTYPE",
    );
    assert!(rx.try_recv().is_err());
}
