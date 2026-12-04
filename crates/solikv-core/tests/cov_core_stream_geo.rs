//! Edge cases of the stream (`stream_ops`, `stream_ext`) and geo commands,
//! driven through `ShardStore`'s public API.

use bytes::Bytes;
use solikv_core::geo_ops::{convert_distance, unit_to_meters, GeoBy, GeoFrom};
use solikv_core::stream_ext::{Claimed, XClaimOpts};
use solikv_core::*;

// ---- reply helpers ----

fn b(s: &str) -> Bytes {
    Bytes::from(s.to_string())
}

fn int(r: CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => n,
        r => panic!("expected integer, got {r:?}"),
    }
}

fn bulk(r: &CommandResponse) -> String {
    match r {
        CommandResponse::BulkString(v) => String::from_utf8(v.to_vec()).unwrap(),
        r => panic!("expected bulk, got {r:?}"),
    }
}

fn arr(r: CommandResponse) -> Vec<CommandResponse> {
    match r {
        CommandResponse::Array(v) => v,
        r => panic!("expected array, got {r:?}"),
    }
}

fn err(r: CommandResponse) -> String {
    match r {
        CommandResponse::Error(e) => e,
        r => panic!("expected error, got {r:?}"),
    }
}

fn is_nil(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Nil)
}

fn is_ok(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Ok)
}

fn wrongtype(r: CommandResponse) {
    assert!(err(r).starts_with("WRONGTYPE"));
}

fn id(ms: u64, seq: u64) -> StreamId {
    StreamId::new(ms, seq)
}

/// The ids of an array of `[id, [fields]]` entries.
fn entry_ids(r: CommandResponse) -> Vec<String> {
    arr(r)
        .into_iter()
        .map(|e| bulk(&arr(e)[0]))
        .collect::<Vec<_>>()
}

/// Looks `name` up in a flat `[name, value, name, value, …]` reply.
fn field(v: &[CommandResponse], name: &str) -> CommandResponse {
    let i = v
        .iter()
        .position(|x| matches!(x, CommandResponse::BulkString(s) if s == name.as_bytes()))
        .unwrap_or_else(|| panic!("no field {name}"));
    v[i + 1].clone()
}

fn xadd(s: &mut ShardStore, key: &Bytes, ms: u64, seq: u64) -> String {
    bulk(&s.stream_xadd(
        key,
        StreamIdInput::Explicit(id(ms, seq)),
        vec![(b("f"), b(&format!("{ms}-{seq}")))],
        false,
        None,
    ))
}

fn string_key(s: &mut ShardStore, key: &str) -> Bytes {
    let k = b(key);
    s.string_set(k.clone(), b("v"), None, false, false, false);
    k
}

// ---- XADD id generation ----

#[test]
fn xadd_partial_ids() {
    let mut s = ShardStore::new();
    let k = b("s");
    // Partial on an empty stream: seq 0.
    let r = s.stream_xadd(&k, StreamIdInput::Partial(5), vec![], false, None);
    assert_eq!(bulk(&r), "5-0");
    // Same ms: seq increments.
    let r = s.stream_xadd(&k, StreamIdInput::Partial(5), vec![], false, None);
    assert_eq!(bulk(&r), "5-1");
    // Larger ms: seq resets.
    let r = s.stream_xadd(&k, StreamIdInput::Partial(9), vec![], false, None);
    assert_eq!(bulk(&r), "9-0");
    // Smaller ms is refused and the stream is untouched.
    let e = err(s.stream_xadd(&k, StreamIdInput::Partial(3), vec![], false, None));
    assert!(e.contains("equal or smaller"), "{e}");
    assert_eq!(int(s.stream_xlen(&k)), 3);
}

#[test]
fn xadd_min_max_and_refused_new_stream() {
    let mut s = ShardStore::new();
    let k = b("s");
    for input in [StreamIdInput::Min, StreamIdInput::Max] {
        let e = err(s.stream_xadd(&k, input, vec![], false, None));
        assert!(e.contains("Invalid stream ID"), "{e}");
    }
    // A refused XADD on a missing key leaves no empty stream behind.
    assert!(!s.exists(&k));
    let e = err(s.stream_xadd(
        &k,
        StreamIdInput::Explicit(StreamId::MIN),
        vec![],
        false,
        None,
    ));
    assert!(e.contains("greater than 0-0"));
    assert!(!s.exists(&k));
}

#[test]
fn xadd_auto_after_future_last_id_keeps_monotonic() {
    let mut s = ShardStore::new();
    let k = b("s");
    xadd(&mut s, &k, 1, 0);
    // Push the top id into the far future: the clock now looks backwards.
    let future = now_millis() + 10_000_000;
    assert!(is_ok(&s.stream_xsetid(&k, id(future, 7), None, None)));
    let r = s.stream_xadd(&k, StreamIdInput::Auto, vec![], false, None);
    assert_eq!(bulk(&r), format!("{future}-8"));
}

#[test]
fn xadd_nomkstream_and_wrongtype() {
    let mut s = ShardStore::new();
    let k = b("s");
    assert!(is_nil(&s.stream_xadd(
        &k,
        StreamIdInput::Auto,
        vec![],
        true,
        None
    )));
    assert!(!s.exists(&k));
    xadd(&mut s, &k, 1, 0);
    // NOMKSTREAM on an existing stream appends normally.
    let r = s.stream_xadd(&k, StreamIdInput::Explicit(id(2, 0)), vec![], true, None);
    assert_eq!(bulk(&r), "2-0");

    let sk = string_key(&mut s, "str");
    wrongtype(s.stream_xadd(&sk, StreamIdInput::Auto, vec![], true, None));
    wrongtype(s.stream_xadd(&sk, StreamIdInput::Auto, vec![], false, None));
    wrongtype(s.stream_xlen(&sk));
    wrongtype(s.stream_xrange(&sk, StreamId::MIN, StreamId::MAX, None));
    wrongtype(s.stream_xrevrange(&sk, StreamId::MAX, StreamId::MIN, None));
    wrongtype(s.stream_xread_single(&sk, StreamId::MIN, None));
    wrongtype(s.stream_xdel(&sk, &[id(1, 0)]));
    wrongtype(s.stream_xtrim(
        &sk,
        StreamTrim::MaxLen {
            exact: true,
            threshold: 0,
            limit: 0,
        },
    ));
    wrongtype(s.stream_xinfo(&sk));
    wrongtype(s.stream_xgroup_create(&sk, b("g"), StreamIdInput::Min, true));
    wrongtype(s.stream_xgroup_destroy(&sk, &b("g")));
    wrongtype(s.stream_xgroup_delconsumer(&sk, &b("g"), &b("c")));
    wrongtype(s.stream_xreadgroup_single(&sk, &b("g"), &b("c"), StreamIdInput::Max, None));
    wrongtype(s.stream_xack(&sk, &b("g"), &[id(1, 0)]));
    wrongtype(s.stream_xpending(&sk, &b("g"), None, None, None, None));
    // The string is untouched.
    assert_eq!(s.key_type(&sk), "string");
}

#[test]
fn missing_key_replies() {
    let mut s = ShardStore::new();
    let k = b("nope");
    assert_eq!(int(s.stream_xlen(&k)), 0);
    assert!(arr(s.stream_xrange(&k, StreamId::MIN, StreamId::MAX, None)).is_empty());
    assert!(arr(s.stream_xrevrange(&k, StreamId::MAX, StreamId::MIN, None)).is_empty());
    assert!(is_nil(&s.stream_xread_single(&k, StreamId::MIN, None)));
    assert_eq!(int(s.stream_xdel(&k, &[id(1, 0)])), 0);
    assert_eq!(
        int(s.stream_xtrim(
            &k,
            StreamTrim::MinId {
                exact: true,
                threshold: id(5, 0),
                limit: 0
            }
        )),
        0
    );
    assert_eq!(err(s.stream_xinfo(&k)), "ERR no such key");
    assert_eq!(int(s.stream_xgroup_destroy(&k, &b("g"))), 0);
    assert_eq!(int(s.stream_xgroup_delconsumer(&k, &b("g"), &b("c"))), 0);
    let e = err(s.stream_xreadgroup_single(&k, &b("g"), &b("c"), StreamIdInput::Max, None));
    assert!(e.starts_with("NOGROUP"), "{e}");
    assert_eq!(int(s.stream_xack(&k, &b("g"), &[id(1, 0)])), 0);
    assert_eq!(
        err(s.stream_xpending(&k, &b("g"), None, None, None, None)),
        "ERR no such key"
    );
    // None of these created the key.
    assert!(!s.exists(&k));
}

#[test]
fn xrevrange_with_count_and_xread_after_max_seq() {
    let mut s = ShardStore::new();
    let k = b("s");
    xadd(&mut s, &k, 1, 0);
    xadd(&mut s, &k, 1, u64::MAX);
    xadd(&mut s, &k, 2, 0);
    xadd(&mut s, &k, 3, 0);
    let r = s.stream_xrevrange(&k, StreamId::MAX, StreamId::MIN, Some(2));
    assert_eq!(entry_ids(r), vec!["3-0", "2-0"]);
    let r = s.stream_xrevrange(&k, id(2, 0), id(1, 0), None);
    assert_eq!(
        entry_ids(r),
        vec!["2-0".to_string(), format!("1-{}", u64::MAX), "1-0".into()]
    );
    // Reading after an id whose seq is u64::MAX starts at the next ms.
    let r = s.stream_xread_single(&k, id(1, u64::MAX), None);
    assert_eq!(entry_ids(r), vec!["2-0", "3-0"]);
    let r = s.stream_xread_single(&k, id(1, 0), Some(1));
    assert_eq!(entry_ids(r), vec![format!("1-{}", u64::MAX)]);
    // Nothing after the top.
    assert!(is_nil(&s.stream_xread_single(&k, id(3, 0), None)));
}

#[test]
fn xinfo_on_empty_stream() {
    let mut s = ShardStore::new();
    let k = b("s");
    xadd(&mut s, &k, 4, 2);
    assert_eq!(int(s.stream_xdel(&k, &[id(4, 2), id(9, 9)])), 1);
    // Empty streams keep the key alive.
    assert!(s.exists(&k));
    let v = arr(s.stream_xinfo(&k));
    assert_eq!(int(field(&v, "length")), 0);
    assert!(is_nil(&field(&v, "first-entry")));
    assert!(is_nil(&field(&v, "last-entry")));
    assert_eq!(bulk(&field(&v, "last-generated-id")), "4-2");
}

#[test]
fn approximate_trim_removes_whole_nodes_only() {
    let mut s = ShardStore::new();
    let k = b("s");
    for i in 1..=250u64 {
        xadd(&mut s, &k, i, 0);
    }
    // ~ MAXLEN 10: 240 are due, but only whole 100-entry nodes go.
    let r = s.stream_xtrim(
        &k,
        StreamTrim::MaxLen {
            exact: false,
            threshold: 10,
            limit: 0,
        },
    );
    assert_eq!(int(r), 200);
    assert_eq!(int(s.stream_xlen(&k)), 50);
    // With a LIMIT below a node, nothing goes.
    let r = s.stream_xtrim(
        &k,
        StreamTrim::MinId {
            exact: false,
            threshold: id(1000, 0),
            limit: 50,
        },
    );
    assert_eq!(int(r), 0);
    // Exact MINID removes everything below the threshold.
    let r = s.stream_xtrim(
        &k,
        StreamTrim::MinId {
            exact: true,
            threshold: id(240, 0),
            limit: 0,
        },
    );
    assert_eq!(int(r), 39);
    let v = arr(s.stream_xinfo_full(&k, None));
    assert_eq!(bulk(&field(&v, "max-deleted-entry-id")), "239-0");
}

// ---- consumer groups ----

#[test]
fn xgroup_create_id_forms_and_entries_read() {
    let mut s = ShardStore::new();
    let k = b("s");
    for i in 1..=3u64 {
        xadd(&mut s, &k, i, 0);
    }
    // Partial id: the group starts at ms-0, in the middle: entries-read unknown.
    assert!(is_ok(&s.stream_xgroup_create(
        &k,
        b("mid"),
        StreamIdInput::Partial(2),
        false
    )));
    assert_eq!(s.stream_group_state(&k, &b("mid")), Some((id(2, 0), None)));
    // `$` takes the top id and counts all entries as read.
    assert!(is_ok(&s.stream_xgroup_create(
        &k,
        b("top"),
        StreamIdInput::Auto,
        false
    )));
    assert_eq!(
        s.stream_group_state(&k, &b("top")),
        Some((id(3, 0), Some(3)))
    );
    // 0: nothing read.
    assert!(is_ok(&s.stream_xgroup_create(
        &k,
        b("zero"),
        StreamIdInput::Min,
        false
    )));
    assert_eq!(
        s.stream_group_state(&k, &b("zero")),
        Some((id(0, 0), Some(0)))
    );
    // Explicit ENTRIESREAD wins.
    assert!(is_ok(&s.stream_xgroup_create_opts(
        &k,
        b("er"),
        StreamIdInput::Explicit(id(1, 0)),
        false,
        Some(1)
    )));
    assert_eq!(
        s.stream_group_state(&k, &b("er")),
        Some((id(1, 0), Some(1)))
    );
    // Duplicate name.
    let e = err(s.stream_xgroup_create(&k, b("mid"), StreamIdInput::Min, false));
    assert!(e.starts_with("BUSYGROUP"));
    // Unknown group / key.
    assert_eq!(s.stream_group_state(&k, &b("none")), None);
    assert_eq!(s.stream_group_state(&b("nokey"), &b("mid")), None);

    let groups = arr(s.stream_xinfo_groups(&k));
    let names: Vec<String> = groups
        .into_iter()
        .map(|g| bulk(&field(&arr(g), "name")))
        .collect();
    assert_eq!(names, vec!["er", "mid", "top", "zero"]);
}

#[test]
fn xgroup_create_requires_key_without_mkstream() {
    let mut s = ShardStore::new();
    let k = b("s");
    let e = err(s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false));
    assert!(e.contains("MKSTREAM"));
    assert!(is_ok(&s.stream_xgroup_create(
        &k,
        b("g"),
        StreamIdInput::Max,
        true
    )));
    assert_eq!(s.key_type(&k), "stream");
    assert_eq!(int(s.stream_xgroup_destroy(&k, &b("g"))), 1);
    assert_eq!(int(s.stream_xgroup_destroy(&k, &b("g"))), 0);
}

#[test]
fn delconsumer_and_xack_edge_cases() {
    let mut s = ShardStore::new();
    let k = b("s");
    xadd(&mut s, &k, 1, 0);
    xadd(&mut s, &k, 2, 0);
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false);
    let r = s.stream_xreadgroup_single(&k, &b("g"), &b("alice"), StreamIdInput::Max, None);
    assert_eq!(entry_ids(r), vec!["1-0", "2-0"]);

    let e = err(s.stream_xgroup_delconsumer(&k, &b("nog"), &b("alice")));
    assert!(e.starts_with("NOGROUP"));
    assert_eq!(int(s.stream_xgroup_delconsumer(&k, &b("g"), &b("bob"))), 0);
    // XACK on an unknown group acknowledges nothing.
    assert_eq!(int(s.stream_xack(&k, &b("nog"), &[id(1, 0)])), 0);
    assert_eq!(int(s.stream_xack(&k, &b("g"), &[id(1, 0), id(7, 0)])), 1);
    // Deleting alice drops her remaining pending entry from the group.
    assert_eq!(
        int(s.stream_xgroup_delconsumer(&k, &b("g"), &b("alice"))),
        1
    );
    let v = arr(s.stream_xpending(&k, &b("g"), None, None, None, None));
    assert_eq!(int(v[0].clone()), 0);
    assert!(is_nil(&v[1]) && is_nil(&v[2]));
}

#[test]
fn xreadgroup_history_forms() {
    let mut s = ShardStore::new();
    let k = b("s");
    for i in 1..=4u64 {
        xadd(&mut s, &k, i, 0);
    }
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false);
    let c = b("c");
    let r = s.stream_xreadgroup_single(&k, &b("g"), &c, StreamIdInput::Max, Some(3));
    assert_eq!(entry_ids(r), vec!["1-0", "2-0", "3-0"]);
    // Unknown group.
    let e = err(s.stream_xreadgroup_single(&k, &b("x"), &c, StreamIdInput::Max, None));
    assert!(e.contains("consumer group 'x'"), "{e}");

    // Explicit id: pending entries from there on, with a count.
    let r = s.stream_xreadgroup_single(&k, &b("g"), &c, StreamIdInput::Explicit(id(2, 0)), Some(1));
    assert_eq!(entry_ids(r), vec!["2-0"]);
    // Partial id.
    let r = s.stream_xreadgroup_single(&k, &b("g"), &c, StreamIdInput::Partial(3), None);
    assert_eq!(entry_ids(r), vec!["3-0"]);
    // A pending entry deleted from the stream is skipped in history.
    s.stream_xdel(&k, &[id(1, 0)]);
    let r = s.stream_xreadgroup_single(&k, &b("g"), &c, StreamIdInput::Auto, None);
    assert_eq!(entry_ids(r), vec!["2-0", "3-0"]);
    // Re-deliveries were counted.
    let p = arr(s.stream_xpending_range(&k, &b("g"), None, id(2, 0), id(2, 0), 10, None));
    assert_eq!(int(arr(p[0].clone())[3].clone()), 3);

    // A fresh consumer has no history.
    let r = s.stream_xreadgroup_single(&k, &b("g"), &b("new"), StreamIdInput::Min, None);
    assert!(arr(r).is_empty());
}

#[test]
fn xreadgroup_after_max_seq_and_noack() {
    let mut s = ShardStore::new();
    let k = b("s");
    xadd(&mut s, &k, 5, u64::MAX);
    xadd(&mut s, &k, 6, 0);
    xadd(&mut s, &k, 7, 0);
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Explicit(id(5, u64::MAX)), false);
    let r = s.stream_xreadgroup_opts(&k, &b("g"), &b("c"), StreamIdInput::Max, Some(1), true);
    assert_eq!(entry_ids(r), vec!["6-0"]);
    // NOACK: nothing entered the PEL.
    let v = arr(s.stream_xpending(&k, &b("g"), None, None, None, None));
    assert_eq!(int(v[0].clone()), 0);
    // entries_read was unknown (group started mid-stream) and stays so
    // until the group reaches the top.
    assert_eq!(s.stream_group_state(&k, &b("g")), Some((id(6, 0), None)));
    s.stream_xreadgroup_opts(&k, &b("g"), &b("c"), StreamIdInput::Max, None, true);
    assert_eq!(s.stream_group_state(&k, &b("g")), Some((id(7, 0), Some(3))));
    // Nothing new.
    assert!(is_nil(&s.stream_xreadgroup_opts(
        &k,
        &b("g"),
        &b("c"),
        StreamIdInput::Max,
        None,
        false
    )));
}

#[test]
fn xpending_detail_with_consumer_filter_and_nogroup() {
    let mut s = ShardStore::new();
    let k = b("s");
    for i in 1..=4u64 {
        xadd(&mut s, &k, i, 0);
    }
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false);
    s.stream_xreadgroup_single(&k, &b("g"), &b("a"), StreamIdInput::Max, Some(2));
    s.stream_xreadgroup_single(&k, &b("g"), &b("b"), StreamIdInput::Max, Some(2));

    let e = err(s.stream_xpending(&k, &b("nog"), None, None, None, None));
    assert!(e.starts_with("NOGROUP"));
    let r = s.stream_xpending(
        &k,
        &b("g"),
        Some(StreamId::MIN),
        Some(StreamId::MAX),
        Some(10),
        Some(&b("b")),
    );
    let rows = arr(r);
    assert_eq!(rows.len(), 2);
    for (row, want) in rows.into_iter().zip(["3-0", "4-0"]) {
        let row = arr(row);
        assert_eq!(bulk(&row[0]), want);
        assert_eq!(bulk(&row[1]), "b");
        assert_eq!(int(row[3].clone()), 1);
    }
    // Only a count: start/end default to the whole range.
    let rows = arr(s.stream_xpending(&k, &b("g"), None, None, Some(3), None));
    assert_eq!(rows.len(), 3);
}

// ---- stream_ext: XCLAIM / XAUTOCLAIM ----

fn claim_setup() -> (ShardStore, Bytes) {
    let mut s = ShardStore::new();
    let k = b("s");
    for i in 1..=5u64 {
        xadd(&mut s, &k, i, 0);
    }
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false);
    s.stream_xreadgroup_single(&k, &b("g"), &b("a"), StreamIdInput::Max, Some(3));
    (s, k)
}

#[test]
fn xclaim_missing_key_group_and_wrongtype() {
    let mut s = ShardStore::new();
    let mut fx = Vec::new();
    let opts = XClaimOpts::default();
    let e = err(s.stream_xclaim(&b("no"), &b("g"), &b("c"), 0, &[], &opts, &mut fx));
    assert!(e.ends_with("in XCLAIM command"), "{e}");
    let e = err(s.stream_xautoclaim(
        &b("no"),
        &b("g"),
        &b("c"),
        0,
        StreamId::MIN,
        10,
        false,
        &mut fx,
    ));
    assert!(e.contains("XAUTOCLAIM"));
    let sk = string_key(&mut s, "str");
    wrongtype(s.stream_xclaim(&sk, &b("g"), &b("c"), 0, &[], &opts, &mut fx));
    wrongtype(s.stream_xautoclaim(&sk, &b("g"), &b("c"), 0, StreamId::MIN, 10, false, &mut fx));
    wrongtype(s.stream_xsetid(&sk, id(1, 0), None, None));
    wrongtype(s.stream_xgroup_setid(&sk, &b("g"), None, None));
    wrongtype(s.stream_xgroup_createconsumer(&sk, &b("g"), &b("c")));
    wrongtype(s.stream_xinfo_groups(&sk));
    wrongtype(s.stream_xinfo_consumers(&sk, &b("g")));
    wrongtype(s.stream_xinfo_full(&sk, Some(0)));
    wrongtype(s.stream_xpending_range(&sk, &b("g"), None, StreamId::MIN, StreamId::MAX, 10, None));
    assert!(s.stream_pel_of(&sk, &b("g"), &[id(1, 0)]).is_empty());
    assert_eq!(s.stream_group_state(&sk, &b("g")), None);

    let (mut s, k) = claim_setup();
    let e = err(s.stream_xclaim(&k, &b("nog"), &b("c"), 0, &[id(1, 0)], &opts, &mut fx));
    assert!(e.contains("consumer group 'nog'"));
    let e = err(s.stream_xautoclaim(&k, &b("nog"), &b("c"), 0, StreamId::MIN, 10, false, &mut fx));
    assert!(e.contains("XAUTOCLAIM"));
    assert!(fx.is_empty());
}

#[test]
fn xclaim_force_lastid_retrycount_and_deleted() {
    let (mut s, k) = claim_setup();
    let mut fx: Vec<Claimed> = Vec::new();
    // 4-0 was never delivered: skipped without FORCE.
    let opts = XClaimOpts::default();
    let r = s.stream_xclaim(&k, &b("g"), &b("b"), 0, &[id(4, 0)], &opts, &mut fx);
    assert!(arr(r).is_empty());
    assert!(fx.is_empty());

    // FORCE adds it to the PEL; RETRYCOUNT sets the count; LASTID moves
    // the group's last delivered id forward.
    let opts = XClaimOpts {
        force: true,
        retrycount: Some(9),
        lastid: Some(id(4, 0)),
        time: Some(1234),
        ..Default::default()
    };
    let r = s.stream_xclaim(&k, &b("g"), &b("b"), 0, &[id(4, 0)], &opts, &mut fx);
    assert_eq!(entry_ids(r), vec!["4-0"]);
    assert_eq!(fx.len(), 1);
    assert_eq!(fx[0].id, id(4, 0));
    assert_eq!(fx[0].delivery, Some((1234, 9)));
    assert_eq!(s.stream_group_state(&k, &b("g")).unwrap().0, id(4, 0));
    // A LASTID behind the group's does not move it back.
    let opts = XClaimOpts {
        lastid: Some(id(1, 0)),
        justid: true,
        ..Default::default()
    };
    fx.clear();
    let r = s.stream_xclaim(&k, &b("g"), &b("b"), 0, &[id(1, 0)], &opts, &mut fx);
    assert_eq!(bulk(&arr(r)[0]), "1-0");
    assert_eq!(s.stream_group_state(&k, &b("g")).unwrap().0, id(4, 0));
    // JUSTID does not bump the delivery count (1 from XREADGROUP).
    assert_eq!(fx[0].delivery.unwrap().1, 1);

    // An entry deleted from the stream leaves the PEL when claimed.
    s.stream_xdel(&k, &[id(2, 0)]);
    fx.clear();
    let opts = XClaimOpts::default();
    let r = s.stream_xclaim(&k, &b("g"), &b("b"), 0, &[id(2, 0)], &opts, &mut fx);
    assert!(arr(r).is_empty());
    assert_eq!(fx.len(), 1);
    assert!(fx[0].delivery.is_none());
    let pel = s.stream_pel_of(&k, &b("g"), &[id(2, 0), id(3, 0)]);
    assert!(pel[0].delivery.is_none());
    assert!(pel[1].delivery.is_some());
    // pel_of on a missing key or group.
    assert!(s
        .stream_pel_of(&b("nokey"), &b("g"), &[id(1, 0)])
        .is_empty());
    assert!(s.stream_pel_of(&k, &b("nog"), &[id(1, 0)]).is_empty());

    // min-idle not reached: nothing claimed.
    fx.clear();
    let r = s.stream_xclaim(
        &k,
        &b("g"),
        &b("c"),
        10_000_000,
        &[id(3, 0)],
        &opts,
        &mut fx,
    );
    assert!(arr(r).is_empty());
    assert!(fx.is_empty());
}

#[test]
fn xautoclaim_reports_deleted_and_next_cursor() {
    let (mut s, k) = claim_setup();
    s.stream_xdel(&k, &[id(1, 0)]);
    let mut fx = Vec::new();
    // count 1: claims 1-0 (deleted, so reported as such) … the scan picks
    // ids up to `count` and returns the next id as the cursor.
    let r = arr(s.stream_xautoclaim(&k, &b("g"), &b("b"), 0, StreamId::MIN, 1, true, &mut fx));
    assert_eq!(bulk(&r[0]), "2-0");
    assert!(arr(r[1].clone()).is_empty());
    let deleted: Vec<String> = arr(r[2].clone()).iter().map(bulk).collect();
    assert_eq!(deleted, vec!["1-0"]);
    // The rest, with JUSTID.
    let r = arr(s.stream_xautoclaim(&k, &b("g"), &b("b"), 0, id(2, 0), 10, true, &mut fx));
    assert_eq!(bulk(&r[0]), "0-0");
    let ids: Vec<String> = arr(r[1].clone()).iter().map(bulk).collect();
    assert_eq!(ids, vec!["2-0", "3-0"]);
}

// ---- XSETID / XGROUP SETID / CREATECONSUMER ----

#[test]
fn xsetid_validation() {
    let mut s = ShardStore::new();
    let k = b("s");
    assert_eq!(
        err(s.stream_xsetid(&k, id(1, 0), None, None)),
        "ERR no such key"
    );
    xadd(&mut s, &k, 5, 0);
    xadd(&mut s, &k, 6, 0);
    let e = err(s.stream_xsetid(&k, id(9, 0), None, Some(id(10, 0))));
    assert!(e.contains("max_deleted_entry_id"));
    let e = err(s.stream_xsetid(&k, id(9, 0), Some(1), None));
    assert!(e.contains("entries_added"));
    let e = err(s.stream_xsetid(&k, id(5, 5), None, None));
    assert!(e.contains("top item"));
    assert!(is_ok(&s.stream_xsetid(
        &k,
        id(9, 0),
        Some(50),
        Some(id(4, 0))
    )));
    let v = arr(s.stream_xinfo_full(&k, None));
    assert_eq!(bulk(&field(&v, "last-generated-id")), "9-0");
    assert_eq!(int(field(&v, "entries-added")), 50);
    assert_eq!(bulk(&field(&v, "max-deleted-entry-id")), "4-0");
}

#[test]
fn xgroup_setid_and_createconsumer() {
    let mut s = ShardStore::new();
    let k = b("s");
    let e = err(s.stream_xgroup_setid(&k, &b("g"), None, None));
    assert!(e.contains("requires the key to exist"));
    let e = err(s.stream_xgroup_createconsumer(&k, &b("g"), &b("c")));
    assert!(e.contains("CREATECONSUMER"));
    for i in 1..=3u64 {
        xadd(&mut s, &k, i, 0);
    }
    assert!(err(s.stream_xgroup_setid(&k, &b("g"), None, None)).contains("XGROUP SETID"));
    assert!(err(s.stream_xgroup_createconsumer(&k, &b("g"), &b("c"))).starts_with("NOGROUP"));
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false);

    // `$`: the top id, everything read.
    assert!(is_ok(&s.stream_xgroup_setid(&k, &b("g"), None, None)));
    assert_eq!(s.stream_group_state(&k, &b("g")), Some((id(3, 0), Some(3))));
    // Mid-stream without ENTRIESREAD: unknown.
    assert!(is_ok(&s.stream_xgroup_setid(
        &k,
        &b("g"),
        Some(id(2, 0)),
        None
    )));
    assert_eq!(s.stream_group_state(&k, &b("g")), Some((id(2, 0), None)));
    // With ENTRIESREAD.
    assert!(is_ok(&s.stream_xgroup_setid(
        &k,
        &b("g"),
        Some(id(1, 0)),
        Some(1)
    )));
    assert_eq!(s.stream_group_state(&k, &b("g")), Some((id(1, 0), Some(1))));

    assert_eq!(int(s.stream_xgroup_createconsumer(&k, &b("g"), &b("c"))), 1);
    assert_eq!(int(s.stream_xgroup_createconsumer(&k, &b("g"), &b("c"))), 0);
}

// ---- XINFO ----

#[test]
fn xinfo_groups_consumers_full_errors_and_lag() {
    let mut s = ShardStore::new();
    let k = b("s");
    assert_eq!(err(s.stream_xinfo_groups(&k)), "ERR no such key");
    assert_eq!(
        err(s.stream_xinfo_consumers(&k, &b("g"))),
        "ERR no such key"
    );
    assert_eq!(err(s.stream_xinfo_full(&k, Some(0))), "ERR no such key");

    // An empty stream (MKSTREAM) has lag 0 whatever the group read.
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Explicit(id(5, 0)), true);
    let g = arr(arr(s.stream_xinfo_groups(&k))[0].clone());
    assert_eq!(int(field(&g, "lag")), 0);
    let e = err(s.stream_xinfo_consumers(&k, &b("nog")));
    assert!(e.contains("XINFO CONSUMERS"));

    xadd(&mut s, &k, 6, 0);
    xadd(&mut s, &k, 7, 0);
    // A deletion after what the group read: lag unknown.
    s.stream_xdel(&k, &[id(7, 0)]);
    let g = arr(arr(s.stream_xinfo_groups(&k))[0].clone());
    assert!(is_nil(&field(&g, "lag")));

    s.stream_xgroup_createconsumer(&k, &b("g"), &b("idle"));
    let cs = arr(s.stream_xinfo_consumers(&k, &b("g")));
    let c = arr(cs[0].clone());
    assert_eq!(bulk(&field(&c, "name")), "idle");
    assert_eq!(int(field(&c, "inactive")), -1);
}

#[test]
fn xpending_range_missing_key_and_group() {
    let mut s = ShardStore::new();
    let k = b("s");
    let e = err(s.stream_xpending_range(&k, &b("g"), None, StreamId::MIN, StreamId::MAX, 10, None));
    assert!(e.contains("XPENDING"));
    xadd(&mut s, &k, 1, 0);
    let e = err(s.stream_xpending_range(&k, &b("g"), None, StreamId::MIN, StreamId::MAX, 10, None));
    assert!(e.starts_with("NOGROUP"));
    s.stream_xgroup_create(&k, b("g"), StreamIdInput::Min, false);
    s.stream_xreadgroup_single(&k, &b("g"), &b("c"), StreamIdInput::Max, None);
    // IDLE far above anything: filtered out.
    let r = s.stream_xpending_range(
        &k,
        &b("g"),
        Some(10_000_000),
        StreamId::MIN,
        StreamId::MAX,
        10,
        Some(&b("c")),
    );
    assert!(arr(r).is_empty());
    let r = s.stream_xpending_range(&k, &b("g"), Some(0), StreamId::MIN, StreamId::MAX, 10, None);
    assert_eq!(arr(r).len(), 1);
}

// ---- geo ----

fn geo_setup() -> (ShardStore, Bytes) {
    let mut s = ShardStore::new();
    let k = b("geo");
    let r = s.geo_add(
        &k,
        false,
        false,
        false,
        &[
            (13.361389, 38.115556, b("Palermo")),
            (15.087269, 37.502669, b("Catania")),
            (12.758489, 38.788135, b("edge1")),
        ],
    );
    assert_eq!(int(r), 3);
    (s, k)
}

fn members(r: CommandResponse) -> Vec<String> {
    arr(r)
        .into_iter()
        .map(|x| match x {
            CommandResponse::Array(v) => bulk(&v[0]),
            other => bulk(&other),
        })
        .collect()
}

#[test]
fn geo_unit_conversions() {
    assert!((convert_distance(1609.344, "mi") - 1.0).abs() < 1e-9);
    assert!((convert_distance(1.0, "ft") - 3.28084).abs() < 1e-9);
    assert!((convert_distance(1500.0, "km") - 1.5).abs() < 1e-9);
    assert_eq!(convert_distance(7.0, "m"), 7.0);
    assert!((unit_to_meters(1.0, "mi") - 1609.344).abs() < 1e-9);
    assert!((unit_to_meters(3.28084, "ft") - 1.0).abs() < 1e-9);
    assert_eq!(unit_to_meters(2.0, "km"), 2000.0);
    assert_eq!(unit_to_meters(5.0, "m"), 5.0);
}

#[test]
fn geo_add_rejects_out_of_range_pairs() {
    let mut s = ShardStore::new();
    let k = b("geo");
    let e = err(s.geo_add(&k, false, false, false, &[(10.0, 86.0, b("x"))]));
    assert!(e.contains("invalid longitude,latitude pair"), "{e}");
    let e = err(s.geo_add(&k, false, false, false, &[(181.0, 0.0, b("x"))]));
    assert!(e.contains("181.000000"));
    assert!(!s.exists(&k));
}

#[test]
fn geo_readers_on_missing_and_wrongtype_keys() {
    let mut s = ShardStore::new();
    let missing = b("none");
    let r = arr(s.geo_pos(&missing, &[b("a"), b("b")]));
    assert_eq!(r.len(), 2);
    assert!(r.iter().all(is_nil));
    let r = arr(s.geo_hash(&missing, &[b("a")]));
    assert!(is_nil(&r[0]));
    assert!(is_nil(&s.geo_dist(&missing, &b("a"), &b("b"), "m")));
    let by = GeoBy::Radius(10.0, "km".into());
    let from = GeoFrom::LonLat(0.0, 0.0);
    assert!(arr(s.geo_search(&missing, &from, &by, None, None, false, false, false)).is_empty());

    let sk = string_key(&mut s, "str");
    wrongtype(s.geo_pos(&sk, &[b("a")]));
    wrongtype(s.geo_hash(&sk, &[b("a")]));
    wrongtype(s.geo_dist(&sk, &b("a"), &b("b"), "m"));
    wrongtype(s.geo_search(&sk, &from, &by, None, None, false, false, false));
    wrongtype(s.geo_search_store(&b("d"), &sk, &from, &by, None, None, false));

    let (mut s, k) = geo_setup();
    // A missing member: nil.
    assert!(is_nil(&s.geo_dist(&k, &b("Palermo"), &b("nope"), "m")));
    assert!(is_nil(&s.geo_dist(&k, &b("nope"), &b("Palermo"), "m")));
    let d: f64 = bulk(&s.geo_dist(&k, &b("Palermo"), &b("Catania"), "mi"))
        .parse()
        .unwrap();
    assert!((d - 103.3182).abs() < 0.01, "{d}");
    // GEOHASH of a missing member: nil, next to a known one.
    let r = arr(s.geo_hash(&k, &[b("nope"), b("Palermo")]));
    assert!(is_nil(&r[0]));
    assert_eq!(bulk(&r[1]), "sqc8b49rny0");
    // Searching from a missing member: empty.
    let from = GeoFrom::Member(b("nope"));
    assert!(arr(s.geo_search(&k, &from, &by, None, None, false, false, false)).is_empty());
}

#[test]
fn geo_search_desc_with_hash_and_coord() {
    let (mut s, k) = geo_setup();
    let from = GeoFrom::LonLat(15.0, 37.0);
    let by = GeoBy::Radius(200.0, "km".into());
    let r = s.geo_search(&k, &from, &by, Some(false), None, false, false, false);
    assert_eq!(members(r), vec!["Palermo", "Catania"]);

    let r = arr(s.geo_search(&k, &from, &by, Some(false), Some(1), true, true, true));
    assert_eq!(r.len(), 1);
    let item = arr(r[0].clone());
    assert_eq!(bulk(&item[0]), "Palermo");
    let dist: f64 = bulk(&item[1]).parse().unwrap();
    assert!((dist - 190.4424).abs() < 0.01, "{dist}");
    let CommandResponse::Integer(hash) = item[2] else {
        panic!("expected hash, got {:?}", item[2]);
    };
    assert_eq!(hash as u64, geo_ops::geo_encode(13.361389, 38.115556));
    let coord = arr(item[3].clone());
    let lon: f64 = bulk(&coord[0]).parse().unwrap();
    let lat: f64 = bulk(&coord[1]).parse().unwrap();
    assert!((lon - 13.361389).abs() < 1e-4 && (lat - 38.115556).abs() < 1e-4);
}

#[test]
fn geo_search_store_variants() {
    let (mut s, k) = geo_setup();
    let dest = b("dest");
    // Missing source: dest is deleted, 0 stored.
    s.string_set(dest.clone(), b("old"), None, false, false, false);
    let by = GeoBy::Radius(200.0, "km".into());
    let r = s.geo_search_store(
        &dest,
        &b("nosrc"),
        &GeoFrom::LonLat(15.0, 37.0),
        &by,
        None,
        None,
        false,
    );
    assert_eq!(int(r), 0);
    assert!(!s.exists(&dest));

    // From a missing member: same.
    s.string_set(dest.clone(), b("old"), None, false, false, false);
    let r = s.geo_search_store(
        &dest,
        &k,
        &GeoFrom::Member(b("nope")),
        &by,
        None,
        None,
        false,
    );
    assert_eq!(int(r), 0);
    assert!(!s.exists(&dest));

    // BYBOX from a member, DESC, COUNT, STOREDIST in miles.
    let by_box = GeoBy::Box(400.0, 400.0, "mi".into());
    let r = s.geo_search_store(
        &dest,
        &k,
        &GeoFrom::Member(b("Palermo")),
        &by_box,
        Some(false),
        Some(2),
        true,
    );
    assert_eq!(int(r), 2);
    // Furthest two from Palermo: Catania, then edge1.
    let d = s.zset_zscore(&dest, &b("Catania"));
    let d: f64 = bulk(&d).parse().unwrap();
    assert!((d - 103.3182).abs() < 0.01, "{d}");
    assert!(!is_nil(&s.zset_zscore(&dest, &b("edge1"))));
    assert!(is_nil(&s.zset_zscore(&dest, &b("Palermo"))));

    // Ascending, hash scores (no STOREDIST).
    let r = s.geo_search_store(
        &dest,
        &k,
        &GeoFrom::Member(b("Palermo")),
        &by_box,
        Some(true),
        Some(1),
        false,
    );
    assert_eq!(int(r), 1);
    let score: f64 = bulk(&s.zset_zscore(&dest, &b("Palermo"))).parse().unwrap();
    assert_eq!(score as u64, geo_ops::geo_encode(13.361389, 38.115556));

    // Nothing in range: dest removed.
    let tiny = GeoBy::Box(1.0, 1.0, "m".into());
    let r = s.geo_search_store(
        &dest,
        &k,
        &GeoFrom::LonLat(0.0, 0.0),
        &tiny,
        None,
        None,
        false,
    );
    assert_eq!(int(r), 0);
    assert!(!s.exists(&dest));
}

#[test]
fn geo_search_by_box_in_feet() {
    let (mut s, k) = geo_setup();
    // A box ~250 km wide around Palermo, expressed in feet.
    let ft = 250_000.0 * 3.28084;
    let by = GeoBy::Box(ft, ft, "ft".into());
    let r = s.geo_search(
        &k,
        &GeoFrom::Member(b("Palermo")),
        &by,
        Some(true),
        None,
        false,
        true,
        false,
    );
    let rows = arr(r);
    let names: Vec<String> = rows.iter().map(|r| bulk(&arr(r.clone())[0])).collect();
    assert_eq!(names, vec!["Palermo", "edge1"]);
    let d0: f64 = bulk(&arr(rows[0].clone())[1]).parse().unwrap();
    assert_eq!(d0, 0.0);
}
