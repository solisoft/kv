//! Sorted sets, sets, lists and the `SortedList` score index, through the
//! public `ShardStore` API: wrong types, missing and expired keys, range
//! edges, and the empty-collection cleanup every command must do.

use std::collections::VecDeque;

use bytes::Bytes;
use solikv_core::set_ops::{intersect, set_op_members, SetOp};
use solikv_core::sorted_list::SortedList;
use solikv_core::zset_ops::{
    format_score, parse_float, Aggregate, LexBound, ScoreBound, ZRangeBy, ZRangeQuery,
};
use solikv_core::{CommandResponse, RedisValue, SetValue, ShardStore};

fn b(s: &str) -> Bytes {
    Bytes::from(s.to_string())
}

fn bs(items: &[&str]) -> Vec<Bytes> {
    items.iter().map(|s| b(s)).collect()
}

fn int(r: &CommandResponse) -> i64 {
    match r {
        CommandResponse::Integer(n) => *n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn bulk(r: &CommandResponse) -> String {
    match r {
        CommandResponse::BulkString(v) => String::from_utf8_lossy(v).into_owned(),
        other => panic!("expected bulk, got {other:?}"),
    }
}

fn strs(r: &CommandResponse) -> Vec<String> {
    match r {
        CommandResponse::Array(items) => items.iter().map(bulk).collect(),
        other => panic!("expected array, got {other:?}"),
    }
}

fn sorted(r: &CommandResponse) -> Vec<String> {
    let mut v = strs(r);
    v.sort();
    v
}

fn is_nil(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Nil)
}

fn is_wrongtype(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Error(e) if e.starts_with("WRONGTYPE"))
}

fn err(r: &CommandResponse) -> String {
    match r {
        CommandResponse::Error(e) => e.clone(),
        other => panic!("expected error, got {other:?}"),
    }
}

/// `[cursor, [items…]]` of a SCAN-family reply.
fn scan(r: &CommandResponse) -> (usize, Vec<String>) {
    match r {
        CommandResponse::Array(parts) if parts.len() == 2 => {
            (bulk(&parts[0]).parse().unwrap(), strs(&parts[1]))
        }
        other => panic!("expected scan reply, got {other:?}"),
    }
}

/// A store holding a string at "str".
fn store_with_string() -> ShardStore {
    let mut s = ShardStore::new();
    s.set(b("str"), RedisValue::String(b("v")), None);
    s
}

/// A key whose deadline is already behind us: present in the map, dead.
fn put_expired(s: &mut ShardStore, key: &str, value: RedisValue) {
    s.set_with_absolute_expiry(b(key), value, 1);
}

fn zadd(s: &mut ShardStore, key: &str, pairs: &[(f64, &str)]) -> CommandResponse {
    s.zset_zadd(
        &b(key),
        pairs.iter().map(|(sc, m)| (*sc, b(m))).collect(),
        false,
        false,
        false,
        false,
        false,
    )
}

// ---------------------------------------------------------------- zsets

#[test]
fn zset_commands_on_wrong_type() {
    let mut s = store_with_string();
    let k = b("str");
    assert!(is_wrongtype(&zadd(&mut s, "str", &[(1.0, "a")])));
    assert!(is_wrongtype(&s.zset_zrem(&k, &bs(&["a"]))));
    assert!(is_wrongtype(&s.zset_zscore(&k, &b("a"))));
    assert!(is_wrongtype(&s.zset_zcard(&k)));
    assert!(is_wrongtype(&s.zset_zrank(&k, &b("a"))));
    assert!(is_wrongtype(&s.zset_zrevrank(&k, &b("a"))));
    assert!(is_wrongtype(&s.zset_zincrby(&k, 1.0, b("a"))));
    assert!(is_wrongtype(&s.zset_zcount(&k, 0.0, 1.0)));
    assert!(is_wrongtype(&s.zset_zrange(&k, 0, -1, false)));
    assert!(is_wrongtype(
        &s.zset_zrangebyscore(&k, 0.0, 1.0, false, 0, None)
    ));
    assert!(is_wrongtype(&s.zset_zpopmin(&k, 1)));
    assert!(is_wrongtype(&s.zset_zpopmax(&k, 1)));
    assert!(is_wrongtype(&s.zset_zscan(&k, 0, None, 10)));
    assert!(is_wrongtype(&s.zset_zinterstore(
        &b("d"),
        std::slice::from_ref(&k),
        &[],
        Aggregate::Sum
    )));
    let q = ZRangeQuery {
        by: ZRangeBy::Rank(0, -1),
        rev: false,
        limit: None,
    };
    assert!(is_wrongtype(&s.zset_remove_range(&k, &q)));
    assert!(is_wrongtype(&s.zset_source(&k).unwrap_err()));
    assert!(is_wrongtype(&s.zset_zadd_incr(
        &k,
        1.0,
        b("a"),
        (false, false, false, false)
    )));
    // The string survived every refused write.
    assert!(matches!(
        s.get(&k).map(|e| &e.value),
        Some(RedisValue::String(v)) if v == "v"
    ));
}

#[test]
fn zset_commands_on_missing_key() {
    let mut s = ShardStore::new();
    let k = b("nope");
    assert_eq!(int(&s.zset_zrem(&k, &bs(&["a"]))), 0);
    assert!(is_nil(&s.zset_zscore(&k, &b("a"))));
    assert_eq!(int(&s.zset_zcard(&k)), 0);
    assert!(is_nil(&s.zset_zrank(&k, &b("a"))));
    assert!(is_nil(&s.zset_zrevrank(&k, &b("a"))));
    assert_eq!(int(&s.zset_zcount(&k, f64::NEG_INFINITY, f64::INFINITY)), 0);
    assert!(strs(&s.zset_zrangebyscore(&k, 0.0, 1.0, true, 0, None)).is_empty());
    assert!(strs(&s.zset_zpopmin(&k, 3)).is_empty());
    assert_eq!(scan(&s.zset_zscan(&k, 0, None, 10)), (0, vec![]));
    assert!(s.zset_source(&k).unwrap().is_none());
    let q = ZRangeQuery {
        by: ZRangeBy::Score(ScoreBound::Incl(0.0), ScoreBound::Incl(10.0)),
        rev: false,
        limit: None,
    };
    assert_eq!(int(&s.zset_remove_range(&k, &q)), 0);
    assert!(!s.exists(&k), "read-only calls must not create the key");
}

#[test]
fn zset_expired_key_reads_as_missing() {
    let mut s = ShardStore::new();
    let mut z = solikv_core::ZSetValue::new();
    z.insert(1.0, b("a"));
    put_expired(&mut s, "z", RedisValue::zset(z));
    assert_eq!(int(&s.zset_zcard(&b("z"))), 0);
    assert!(is_nil(&s.zset_zscore(&b("z"), &b("a"))));
    // Writing to it starts from an empty set.
    assert_eq!(int(&zadd(&mut s, "z", &[(5.0, "b")])), 1);
    assert_eq!(strs(&s.zset_zrange(&b("z"), 0, -1, true)), vec!["b", "5"]);
}

#[test]
fn zadd_gt_lt_and_ch() {
    let mut s = ShardStore::new();
    let k = b("z");
    zadd(&mut s, "z", &[(5.0, "m")]);
    let add = |s: &mut ShardStore, score: f64, gt: bool, lt: bool| {
        int(&s.zset_zadd(&k, vec![(score, b("m"))], false, false, gt, lt, true))
    };
    // GT: only a higher score is taken.
    assert_eq!(add(&mut s, 3.0, true, false), 0);
    assert_eq!(bulk(&s.zset_zscore(&k, &b("m"))), "5");
    assert_eq!(add(&mut s, 7.0, true, false), 1);
    assert_eq!(bulk(&s.zset_zscore(&k, &b("m"))), "7");
    // LT: only a lower one.
    assert_eq!(add(&mut s, 9.0, false, true), 0);
    assert_eq!(add(&mut s, 2.0, false, true), 1);
    assert_eq!(bulk(&s.zset_zscore(&k, &b("m"))), "2");
    // Both: any different score; the same score is no change.
    assert_eq!(add(&mut s, 2.0, true, true), 0);
    assert_eq!(add(&mut s, 4.5, true, true), 1);
    assert_eq!(bulk(&s.zset_zscore(&k, &b("m"))), "4.5");
    // Without CH the reply counts only additions.
    assert_eq!(
        int(&s.zset_zadd(
            &k,
            vec![(1.0, b("m")), (1.0, b("n"))],
            false,
            false,
            false,
            false,
            false
        )),
        1
    );
}

#[test]
fn zadd_xx_on_missing_key_creates_nothing() {
    let mut s = ShardStore::new();
    let r = s.zset_zadd(
        &b("z"),
        vec![(1.0, b("a"))],
        false,
        true,
        false,
        false,
        false,
    );
    assert_eq!(int(&r), 0);
    assert!(!s.exists(&b("z")));
    // NX leaves an existing member alone.
    zadd(&mut s, "z", &[(1.0, "a")]);
    let r = s.zset_zadd(
        &b("z"),
        vec![(9.0, b("a"))],
        true,
        false,
        false,
        false,
        true,
    );
    assert_eq!(int(&r), 0);
    assert_eq!(bulk(&s.zset_zscore(&b("z"), &b("a"))), "1");
}

#[test]
fn zrem_last_member_deletes_key_and_counts_only_present() {
    let mut s = ShardStore::new();
    zadd(&mut s, "z", &[(1.0, "a"), (2.0, "b")]);
    assert_eq!(int(&s.zset_zrem(&b("z"), &bs(&["a", "x"]))), 1);
    assert!(s.exists(&b("z")));
    assert_eq!(int(&s.zset_zrem(&b("z"), &bs(&["b"]))), 1);
    assert!(!s.exists(&b("z")));
}

#[test]
fn zscore_rank_revrank_of_absent_member() {
    let mut s = ShardStore::new();
    zadd(&mut s, "z", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
    let k = b("z");
    assert!(is_nil(&s.zset_zscore(&k, &b("x"))));
    assert!(is_nil(&s.zset_zrank(&k, &b("x"))));
    assert!(is_nil(&s.zset_zrevrank(&k, &b("x"))));
    assert_eq!(int(&s.zset_zrank(&k, &b("a"))), 0);
    assert_eq!(int(&s.zset_zrevrank(&k, &b("a"))), 2);
    assert_eq!(int(&s.zset_zrevrank(&k, &b("c"))), 0);
    assert_eq!(int(&s.zset_zrevrank(&k, &b("b"))), 1);
}

#[test]
fn zincrby_refuses_nan_and_keeps_score() {
    let mut s = ShardStore::new();
    let k = b("z");
    assert_eq!(bulk(&s.zset_zincrby(&k, f64::INFINITY, b("m"))), "inf");
    let r = s.zset_zincrby(&k, f64::NEG_INFINITY, b("m"));
    assert!(err(&r).contains("NaN"));
    assert_eq!(bulk(&s.zset_zscore(&k, &b("m"))), "inf");
    assert_eq!(bulk(&s.zset_zincrby(&k, 2.5, b("n"))), "2.5");
}

#[test]
fn zrangebyscore_with_limit_and_scores() {
    let mut s = ShardStore::new();
    zadd(
        &mut s,
        "z",
        &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d"), (5.0, "e")],
    );
    let k = b("z");
    assert_eq!(
        strs(&s.zset_zrangebyscore(&k, 2.0, 4.0, false, 0, None)),
        vec!["b", "c", "d"]
    );
    assert_eq!(
        strs(&s.zset_zrangebyscore(&k, 2.0, 5.0, true, 1, Some(2))),
        vec!["c", "3", "d", "4"]
    );
    // Offset past the selection, and huge offsets/counts clamp.
    assert!(strs(&s.zset_zrangebyscore(&k, 2.0, 4.0, false, 3, None)).is_empty());
    assert_eq!(
        strs(&s.zset_zrangebyscore(&k, 0.0, 9.0, false, 4, Some(usize::MAX))),
        vec!["e"]
    );
    assert!(strs(&s.zset_zrangebyscore(&k, 0.0, 9.0, false, usize::MAX, None)).is_empty());
    // min > max selects nothing.
    assert!(strs(&s.zset_zrangebyscore(&k, 4.0, 2.0, false, 0, None)).is_empty());
}

#[test]
fn zrange_rank_edges() {
    let mut s = ShardStore::new();
    zadd(&mut s, "z", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
    let k = b("z");
    assert!(strs(&s.zset_zrange(&k, 5, 10, false)).is_empty());
    assert!(strs(&s.zset_zrange(&k, 2, 1, false)).is_empty());
    assert_eq!(
        strs(&s.zset_zrange(&k, -100, 100, false)),
        vec!["a", "b", "c"]
    );
    assert_eq!(strs(&s.zset_zrevrange(&k, 0, 0, true)), vec!["c", "3"]);
    assert_eq!(strs(&s.zset_zrevrange(&k, -2, -1, false)), vec!["b", "a"]);
}

#[test]
fn zpop_on_wrong_and_mixed() {
    let mut s = ShardStore::new();
    zadd(&mut s, "z", &[(1.0, "a"), (2.0, "b")]);
    assert_eq!(strs(&s.zset_zpopmax(&b("z"), 1)), vec!["b", "2"]);
    // Asking for more than there is pops everything and drops the key.
    assert_eq!(strs(&s.zset_zpopmin(&b("z"), 10)), vec!["a", "1"]);
    assert!(!s.exists(&b("z")));
}

#[test]
fn zscan_walks_everything_with_and_without_match() {
    let mut s = ShardStore::new();
    let pairs: Vec<(f64, String)> = (0..25).map(|i| (i as f64, format!("m{i}"))).collect();
    let refs: Vec<(f64, &str)> = pairs.iter().map(|(sc, m)| (*sc, m.as_str())).collect();
    zadd(&mut s, "z", &refs);
    let k = b("z");

    let mut cursor = 0;
    let mut seen = Vec::new();
    let mut rounds = 0;
    loop {
        let (next, items) = scan(&s.zset_zscan(&k, cursor, None, 7));
        assert_eq!(items.len() % 2, 0, "member/score pairs");
        for pair in items.chunks(2) {
            let i: usize = pair[0][1..].parse().unwrap();
            assert_eq!(pair[1], i.to_string());
            seen.push(i);
        }
        rounds += 1;
        if next == 0 {
            break;
        }
        cursor = next;
    }
    seen.sort();
    assert_eq!(seen, (0..25).collect::<Vec<_>>());
    assert_eq!(rounds, 4);

    // MATCH filters, keeping score after each member.
    let (next, items) = scan(&s.zset_zscan(&k, 0, Some("m1*"), 100));
    assert_eq!(next, 0);
    let mut members: Vec<&String> = items.iter().step_by(2).collect();
    members.sort();
    assert_eq!(
        members,
        vec!["m1", "m10", "m11", "m12", "m13", "m14", "m15", "m16", "m17", "m18", "m19"]
    );
}

#[test]
fn zunionstore_aggregates_and_skips_non_zsets() {
    let mut s = ShardStore::new();
    zadd(&mut s, "z1", &[(1.0, "a"), (5.0, "b")]);
    zadd(&mut s, "z2", &[(3.0, "a"), (2.0, "c")]);
    s.set(b("str"), RedisValue::String(b("x")), None);
    let keys = bs(&["z1", "z2", "missing", "str"]);

    assert_eq!(
        int(&s.zset_zunionstore(&b("min"), &keys, &[], Aggregate::Min)),
        3
    );
    assert_eq!(
        strs(&s.zset_zrange(&b("min"), 0, -1, true)),
        vec!["a", "1", "c", "2", "b", "5"]
    );
    assert_eq!(
        int(&s.zset_zunionstore(&b("max"), &keys, &[2.0, 1.0], Aggregate::Max)),
        3
    );
    assert_eq!(
        strs(&s.zset_zrange(&b("max"), 0, -1, true)),
        vec!["c", "2", "a", "3", "b", "10"]
    );
    // Nothing to union: the destination is removed.
    s.set(b("dest"), RedisValue::String(b("old")), None);
    assert_eq!(
        int(&s.zset_zunionstore(&b("dest"), &bs(&["missing"]), &[], Aggregate::Sum)),
        0
    );
    assert!(!s.exists(&b("dest")));
}

#[test]
fn zinterstore_missing_source_and_aggregates() {
    let mut s = ShardStore::new();
    zadd(&mut s, "z1", &[(1.0, "a"), (5.0, "b"), (7.0, "only1")]);
    zadd(&mut s, "z2", &[(3.0, "a"), (2.0, "b")]);
    assert_eq!(
        int(&s.zset_zinterstore(&b("d"), &bs(&["z1", "z2"]), &[1.0, 10.0], Aggregate::Max)),
        2
    );
    assert_eq!(
        strs(&s.zset_zrange(&b("d"), 0, -1, true)),
        vec!["b", "20", "a", "30"]
    );
    // A missing source empties the intersection (and the destination).
    assert_eq!(
        int(&s.zset_zinterstore(&b("d"), &bs(&["z1", "nope"]), &[], Aggregate::Sum)),
        0
    );
    assert!(!s.exists(&b("d")));
    // No keys at all is also empty.
    assert_eq!(
        int(&s.zset_zinterstore(&b("d"), &[], &[], Aggregate::Sum)),
        0
    );
}

#[test]
fn zset_source_reads_sets_as_score_one() {
    let mut s = ShardStore::new();
    s.set_sadd(&b("s"), bs(&["x", "y"]));
    let mut src = s.zset_source(&b("s")).unwrap().unwrap();
    src.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(src, vec![(b("x"), 1.0), (b("y"), 1.0)]);
    zadd(&mut s, "z", &[(2.5, "m")]);
    assert_eq!(
        s.zset_source(&b("z")).unwrap().unwrap(),
        vec![(b("m"), 2.5)]
    );
}

#[test]
fn zset_store_later_duplicate_wins() {
    let mut s = ShardStore::new();
    let n = s.zset_store(&b("d"), vec![(b("a"), 1.0), (b("b"), 2.0), (b("a"), 9.0)]);
    assert_eq!(n, 2);
    assert_eq!(
        strs(&s.zset_zrange(&b("d"), 0, -1, true)),
        vec!["b", "2", "a", "9"]
    );
    assert_eq!(s.zset_store(&b("d"), vec![]), 0);
    assert!(!s.exists(&b("d")));
}

#[test]
fn zadd_incr_conditions() {
    let mut s = ShardStore::new();
    let k = b("z");
    let none = (false, false, false, false);
    // XX on a missing member: nil, nothing created.
    assert!(is_nil(&s.zset_zadd_incr(
        &k,
        1.0,
        b("m"),
        (false, true, false, false)
    )));
    assert!(!s.exists(&k));
    assert_eq!(bulk(&s.zset_zadd_incr(&k, 3.0, b("m"), none)), "3");
    // NX on an existing member: nil.
    assert!(is_nil(&s.zset_zadd_incr(
        &k,
        1.0,
        b("m"),
        (true, false, false, false)
    )));
    // GT with a negative delta lowers it: refused.
    assert!(is_nil(&s.zset_zadd_incr(
        &k,
        -1.0,
        b("m"),
        (false, false, true, false)
    )));
    // LT with a positive delta: refused.
    assert!(is_nil(&s.zset_zadd_incr(
        &k,
        1.0,
        b("m"),
        (false, false, false, true)
    )));
    assert_eq!(bulk(&s.zset_zscore(&k, &b("m"))), "3");
    // GT with a positive delta goes through.
    assert_eq!(
        bulk(&s.zset_zadd_incr(&k, 0.5, b("m"), (false, false, true, false))),
        "3.5"
    );
    // inf + -inf is NaN: refused, score unchanged.
    assert_eq!(
        bulk(&s.zset_zadd_incr(&k, f64::INFINITY, b("i"), none)),
        "inf"
    );
    assert!(err(&s.zset_zadd_incr(&k, f64::NEG_INFINITY, b("i"), none)).contains("NaN"));
    assert_eq!(bulk(&s.zset_zscore(&k, &b("i"))), "inf");
}

#[test]
fn lex_and_score_bounds() {
    assert_eq!(LexBound::parse(&b("-")), Some(LexBound::Min));
    assert_eq!(LexBound::parse(&b("+")), Some(LexBound::Max));
    assert_eq!(LexBound::parse(&b("[a")), Some(LexBound::Incl(b("a"))));
    assert_eq!(LexBound::parse(&b("(a")), Some(LexBound::Excl(b("a"))));
    assert_eq!(LexBound::parse(&b("a")), None);
    assert_eq!(LexBound::parse(&b("-x")), None);
    assert_eq!(LexBound::parse(&b("")), None);

    assert_eq!(ScoreBound::parse(b"(1.5"), Some(ScoreBound::Excl(1.5)));
    assert_eq!(
        ScoreBound::parse(b"-inf"),
        Some(ScoreBound::Incl(f64::NEG_INFINITY))
    );
    assert_eq!(ScoreBound::parse(b"nan"), None);
    assert_eq!(ScoreBound::parse(b"abc"), None);
    assert_eq!(parse_float("+INF"), Some(f64::INFINITY));
    assert_eq!(parse_float("NaN"), None);

    assert_eq!(Aggregate::Min.apply(2.0, 3.0), 2.0);
    assert_eq!(Aggregate::Max.apply(2.0, 3.0), 3.0);
    assert_eq!(Aggregate::Sum.apply(2.0, 3.0), 5.0);
    assert_eq!(format_score(3.0), "3");
    assert_eq!(format_score(0.25), "0.25");
    assert_eq!(format_score(1e20), "100000000000000000000");
}

#[test]
fn lex_range_queries_with_every_bound_kind() {
    let mut s = ShardStore::new();
    zadd(
        &mut s,
        "z",
        &[(0.0, "a"), (0.0, "b"), (0.0, "c"), (0.0, "d"), (0.0, "e")],
    );
    let k = b("z");
    let lex = |min: LexBound, max: LexBound, rev: bool| ZRangeQuery {
        by: ZRangeBy::Lex(min, max),
        rev,
        limit: None,
    };
    let members = |s: &mut ShardStore, q: &ZRangeQuery| -> Vec<String> {
        s.zset_range_query(&k, q)
            .unwrap()
            .into_iter()
            .map(|(m, _)| String::from_utf8_lossy(&m).into_owned())
            .collect()
    };
    let q = lex(LexBound::Excl(b("a")), LexBound::Excl(b("d")), false);
    assert_eq!(members(&mut s, &q), vec!["b", "c"]);
    assert_eq!(int(&s.zset_range_count(&k, &q)), 2);
    let q = lex(LexBound::Incl(b("b")), LexBound::Max, true);
    assert_eq!(members(&mut s, &q), vec!["e", "d", "c", "b"]);
    // `+` as a minimum and `-` as a maximum select nothing.
    let q = lex(LexBound::Max, LexBound::Max, false);
    assert!(members(&mut s, &q).is_empty());
    let q = lex(LexBound::Min, LexBound::Min, false);
    assert!(members(&mut s, &q).is_empty());
    assert_eq!(int(&s.zset_range_count(&k, &q)), 0);
    // Remove by lex range.
    let q = lex(LexBound::Min, LexBound::Excl(b("c")), false);
    assert_eq!(int(&s.zset_remove_range(&k, &q)), 2);
    assert_eq!(strs(&s.zset_zrange(&k, 0, -1, false)), vec!["c", "d", "e"]);
    // Negative LIMIT offset selects nothing; LIMIT with rev.
    let q = ZRangeQuery {
        by: ZRangeBy::Lex(LexBound::Min, LexBound::Max),
        rev: true,
        limit: Some((1, 1)),
    };
    assert_eq!(members(&mut s, &q), vec!["d"]);
    let q = ZRangeQuery {
        by: ZRangeBy::Lex(LexBound::Min, LexBound::Max),
        rev: false,
        limit: Some((-1, 5)),
    };
    assert!(members(&mut s, &q).is_empty());
}

#[test]
fn rank_span_edges_on_empty_and_out_of_range() {
    let z = solikv_core::ZSetValue::new();
    let q = ZRangeQuery {
        by: ZRangeBy::Rank(0, -1),
        rev: false,
        limit: None,
    };
    assert_eq!(q.span(&z), (0, 0));
    assert!(q.collect(&z).is_empty());

    let mut z = solikv_core::ZSetValue::new();
    for (i, m) in ["a", "b", "c"].iter().enumerate() {
        z.insert(i as f64, b(m));
    }
    let span = |start, stop, rev| {
        ZRangeQuery {
            by: ZRangeBy::Rank(start, stop),
            rev,
            limit: None,
        }
        .span(&z)
    };
    assert_eq!(span(3, 5, false), (0, 0));
    assert_eq!(span(2, 0, false), (0, 0));
    assert_eq!(span(0, 99, false), (0, 3));
    assert_eq!(span(0, 0, true), (2, 3));
    // Exclusive score bounds.
    let q = ZRangeQuery {
        by: ZRangeBy::Score(ScoreBound::Excl(0.0), ScoreBound::Excl(2.0)),
        rev: false,
        limit: None,
    };
    assert_eq!(q.collect(&z), vec![(b("b"), 1.0)]);
}

// ---------------------------------------------------------------- sets

#[test]
fn set_commands_on_wrong_type() {
    let mut s = store_with_string();
    let k = b("str");
    assert!(is_wrongtype(&s.set_sadd(&k, bs(&["a"]))));
    assert!(is_wrongtype(&s.set_srem(&k, &bs(&["a"]))));
    assert!(is_wrongtype(&s.set_smembers(&k)));
    assert!(is_wrongtype(&s.set_sismember(&k, &b("a"))));
    assert!(is_wrongtype(&s.set_scard(&k)));
    assert!(is_wrongtype(&s.set_sinter(std::slice::from_ref(&k))));
    assert!(is_wrongtype(&s.set_sunion(std::slice::from_ref(&k))));
    assert!(is_wrongtype(&s.set_sdiff(std::slice::from_ref(&k))));
    assert!(is_wrongtype(&s.set_spop(&k, 1)));
    assert!(is_wrongtype(&s.set_srandmember(&k, None)));
    assert!(is_wrongtype(&s.set_sscan(&k, 0, None, 10)));
    assert!(is_wrongtype(
        &s.set_op(SetOp::Union, std::slice::from_ref(&k))
            .unwrap_err()
    ));
    assert!(is_wrongtype(&s.set_clone(&k).unwrap_err()));
    assert!(is_wrongtype(&s.set_check(&k).unwrap_err()));
    assert!(s.set_check(&b("missing")).is_ok());
}

#[test]
fn set_commands_on_missing_key() {
    let mut s = ShardStore::new();
    let k = b("nope");
    assert_eq!(int(&s.set_srem(&k, &bs(&["a"]))), 0);
    assert!(strs(&s.set_smembers(&k)).is_empty());
    assert_eq!(int(&s.set_sismember(&k, &b("a"))), 0);
    assert_eq!(int(&s.set_scard(&k)), 0);
    assert!(is_nil(&s.set_spop(&k, 1)));
    assert!(strs(&s.set_spop(&k, 3)).is_empty());
    assert!(is_nil(&s.set_srandmember(&k, None)));
    assert!(strs(&s.set_srandmember(&k, Some(3))).is_empty());
    assert!(strs(&s.set_srandmember(&k, Some(-3))).is_empty());
    assert_eq!(scan(&s.set_sscan(&k, 0, None, 10)), (0, vec![]));
    assert!(s.set_clone(&k).unwrap().is_none());
    assert!(strs(&s.set_sdiff(&[k.clone(), b("other")])).is_empty());
    assert!(!s.exists(&k));
}

#[test]
fn set_ops_without_keys_are_arity_errors() {
    let mut s = ShardStore::new();
    assert!(err(&s.set_sinter(&[])).contains("'sinter'"));
    assert!(err(&s.set_sunion(&[])).contains("'sunion'"));
    assert!(err(&s.set_sdiff(&[])).contains("'sdiff'"));
}

#[test]
fn set_op_and_store_round_trip() {
    let mut s = ShardStore::new();
    s.set_sadd(&b("a"), bs(&["1", "2", "3"]));
    s.set_sadd(&b("b"), bs(&["2", "3", "4"]));
    let keys = bs(&["a", "b"]);

    let inter = s.set_op(SetOp::Inter, &keys).unwrap();
    let mut v: Vec<_> = inter.iter().cloned().collect();
    v.sort();
    assert_eq!(v, bs(&["2", "3"]));
    assert_eq!(s.set_op(SetOp::Union, &keys).unwrap().len(), 4);
    let diff = s.set_op(SetOp::Diff, &keys).unwrap();
    assert_eq!(diff.iter().cloned().collect::<Vec<_>>(), bs(&["1"]));
    // Missing first key: empty difference; missing any key: empty intersection.
    assert!(s
        .set_op(SetOp::Diff, &bs(&["none", "a"]))
        .unwrap()
        .is_empty());
    assert!(s
        .set_op(SetOp::Inter, &bs(&["a", "none"]))
        .unwrap()
        .is_empty());

    assert_eq!(s.set_store(&b("dst"), inter), 2);
    assert_eq!(sorted(&s.set_smembers(&b("dst"))), vec!["2", "3"]);
    let copy = s.set_clone(&b("dst")).unwrap().unwrap();
    assert_eq!(copy.len(), 2);
    // An empty result deletes the destination.
    assert_eq!(s.set_store(&b("dst"), SetValue::default()), 0);
    assert!(!s.exists(&b("dst")));

    assert_eq!(SetOp::parse("SINTER"), Some(SetOp::Inter));
    assert_eq!(SetOp::parse("SUNION"), Some(SetOp::Union));
    assert_eq!(SetOp::parse("SDIFF"), Some(SetOp::Diff));
    assert_eq!(SetOp::parse("sinter"), None);
}

#[test]
fn set_op_helpers_on_edge_inputs() {
    assert!(intersect(&[]).is_empty());
    let a: SetValue = bs(&["x", "y"]).into_iter().collect();
    assert!(intersect(&[Some(&a), None]).is_empty());
    assert_eq!(intersect(&[Some(&a)]).len(), 2);
    assert!(set_op_members(SetOp::Diff, &[]).is_empty());
    assert_eq!(set_op_members(SetOp::Union, &[None, Some(&a)]).len(), 2);
}

#[test]
fn sunion_and_sinter_with_missing_keys() {
    let mut s = ShardStore::new();
    s.set_sadd(&b("a"), bs(&["1", "2"]));
    assert_eq!(sorted(&s.set_sunion(&bs(&["a", "none"]))), vec!["1", "2"]);
    assert!(strs(&s.set_sinter(&bs(&["a", "none"]))).is_empty());
    assert_eq!(sorted(&s.set_sdiff(&bs(&["a", "none"]))), vec!["1", "2"]);
}

#[test]
fn spop_with_count_drains_and_deletes() {
    let mut s = ShardStore::new();
    s.set_sadd(&b("s"), bs(&["a", "b", "c"]));
    let popped = sorted(&s.set_spop(&b("s"), 2));
    assert_eq!(popped.len(), 2);
    assert_eq!(int(&s.set_scard(&b("s"))), 1);
    // More than remain: returns the rest, and the key goes.
    let rest = strs(&s.set_spop(&b("s"), 5));
    assert_eq!(rest.len(), 1);
    let mut all = popped;
    all.extend(rest);
    all.sort();
    assert_eq!(all, vec!["a", "b", "c"]);
    assert!(!s.exists(&b("s")));

    s.set_sadd(&b("one"), bs(&["z"]));
    assert_eq!(bulk(&s.set_spop(&b("one"), 1)), "z");
    assert!(!s.exists(&b("one")));
}

#[test]
fn srandmember_counts() {
    let mut s = ShardStore::new();
    let members: Vec<String> = (0..20).map(|i| format!("m{i}")).collect();
    let refs: Vec<&str> = members.iter().map(String::as_str).collect();
    s.set_sadd(&b("s"), bs(&refs));
    let k = b("s");

    let one = bulk(&s.set_srandmember(&k, None));
    assert!(members.contains(&one));
    // Few of many: distinct members (sparse pick path).
    let few = strs(&s.set_srandmember(&k, Some(3)));
    assert_eq!(few.len(), 3);
    let mut d = few.clone();
    d.sort();
    d.dedup();
    assert_eq!(d.len(), 3);
    assert!(few.iter().all(|m| members.contains(m)));
    // Most of them: shuffle path; more than there are: all, once each.
    assert_eq!(strs(&s.set_srandmember(&k, Some(15))).len(), 15);
    let mut all = strs(&s.set_srandmember(&k, Some(100)));
    all.sort();
    let mut want = members.clone();
    want.sort();
    assert_eq!(all, want);
    // Negative: exactly |count| picks, repeats allowed.
    let neg = strs(&s.set_srandmember(&k, Some(-50)));
    assert_eq!(neg.len(), 50);
    assert!(neg.iter().all(|m| members.contains(m)));
    // Zero: empty array. The set is untouched throughout.
    assert!(strs(&s.set_srandmember(&k, Some(0))).is_empty());
    assert_eq!(int(&s.set_scard(&k)), 20);
}

#[test]
fn sscan_cursor_walk_and_match() {
    let mut s = ShardStore::new();
    let members: Vec<String> = (0..10).map(|i| format!("k{i}")).collect();
    let refs: Vec<&str> = members.iter().map(String::as_str).collect();
    s.set_sadd(&b("s"), bs(&refs));
    s.set_sadd(&b("s"), bs(&["other"]));

    let mut cursor = 0;
    let mut seen = Vec::new();
    loop {
        let (next, items) = scan(&s.set_sscan(&b("s"), cursor, Some("k*"), 4));
        seen.extend(items);
        if next == 0 {
            break;
        }
        cursor = next;
    }
    seen.sort();
    assert_eq!(seen, members);
}

#[test]
fn smove_cases() {
    let mut s = store_with_string();
    s.set_sadd(&b("src"), bs(&["a", "b"]));
    // Wrong-typed destination: refused, source keeps its member.
    assert!(is_wrongtype(&s.set_smove(&b("src"), b("str"), b("a"))));
    assert_eq!(int(&s.set_scard(&b("src"))), 2);
    // Wrong-typed source.
    assert!(is_wrongtype(&s.set_smove(&b("str"), b("dst"), b("a"))));
    // Same key: membership test only.
    assert_eq!(int(&s.set_smove(&b("src"), b("src"), b("a"))), 1);
    assert_eq!(int(&s.set_smove(&b("src"), b("src"), b("x"))), 0);
    assert!(is_wrongtype(&s.set_smove(&b("str"), b("str"), b("x"))));
    // Missing source / member.
    assert_eq!(int(&s.set_smove(&b("none"), b("dst"), b("a"))), 0);
    assert_eq!(int(&s.set_smove(&b("src"), b("dst"), b("x"))), 0);
    assert!(!s.exists(&b("dst")));
    // Moves; the emptied source disappears.
    assert_eq!(int(&s.set_smove(&b("src"), b("dst"), b("a"))), 1);
    assert_eq!(int(&s.set_smove(&b("src"), b("dst"), b("b"))), 1);
    assert!(!s.exists(&b("src")));
    assert_eq!(sorted(&s.set_smembers(&b("dst"))), vec!["a", "b"]);
}

#[test]
fn srem_last_member_deletes_key() {
    let mut s = ShardStore::new();
    s.set_sadd(&b("s"), bs(&["a"]));
    assert_eq!(int(&s.set_srem(&b("s"), &bs(&["x", "a"]))), 1);
    assert!(!s.exists(&b("s")));
}

#[test]
fn expired_set_reads_as_missing() {
    let mut s = ShardStore::new();
    let set: SetValue = bs(&["a"]).into_iter().collect();
    put_expired(&mut s, "s", RedisValue::set(set));
    assert_eq!(int(&s.set_scard(&b("s"))), 0);
    assert_eq!(int(&s.set_sismember(&b("s"), &b("a"))), 0);
    assert_eq!(int(&s.set_sadd(&b("s"), bs(&["b"]))), 1);
    assert_eq!(strs(&s.set_smembers(&b("s"))), vec!["b"]);
}

// ---------------------------------------------------------------- lists

#[test]
fn list_commands_on_wrong_type() {
    let mut s = store_with_string();
    let k = b("str");
    assert!(is_wrongtype(&s.list_lpush(&k, bs(&["a"]))));
    assert!(is_wrongtype(&s.list_rpush(&k, bs(&["a"]))));
    assert!(is_wrongtype(&s.list_lpop(&k, 1)));
    assert!(is_wrongtype(&s.list_rpop(&k, 2)));
    assert!(is_wrongtype(&s.list_llen(&k)));
    assert!(is_wrongtype(&s.list_lindex(&k, 0)));
    assert!(is_wrongtype(&s.list_lset(&k, 0, b("x"))));
    assert!(is_wrongtype(&s.list_lrange(&k, 0, -1)));
    assert!(is_wrongtype(&s.list_linsert(&k, true, &b("a"), b("x"))));
    assert!(is_wrongtype(&s.list_lrem(&k, 0, &b("a"))));
    assert!(is_wrongtype(&s.list_ltrim(&k, 0, -1)));
    assert!(is_wrongtype(&s.list_pop_n(&k, 2, true)));
    assert!(is_wrongtype(&s.list_pushx(&k, bs(&["a"]), true)));
    assert!(is_wrongtype(&s.list_lpos(&k, &b("a"), 1, None, 0)));
    assert!(is_wrongtype(&s.list_check(&k).unwrap_err()));
    assert!(is_wrongtype(&s.list_pop_one(&k, true).unwrap_err()));
    assert!(is_wrongtype(&s.list_push_one(&k, b("a"), true)));
    assert!(matches!(
        s.get(&k).map(|e| &e.value),
        Some(RedisValue::String(v)) if v == "v"
    ));
}

#[test]
fn list_commands_on_missing_key() {
    let mut s = ShardStore::new();
    let k = b("nope");
    assert!(is_nil(&s.list_lpop(&k, 1)));
    assert!(is_nil(&s.list_rpop(&k, 3)));
    assert!(is_nil(&s.list_lindex(&k, 0)));
    assert_eq!(err(&s.list_lset(&k, 0, b("x"))), "ERR no such key");
    assert!(strs(&s.list_lrange(&k, 0, -1)).is_empty());
    assert_eq!(int(&s.list_linsert(&k, true, &b("a"), b("x"))), 0);
    assert_eq!(int(&s.list_lrem(&k, 0, &b("a"))), 0);
    assert!(matches!(s.list_ltrim(&k, 0, 1), CommandResponse::Ok));
    assert!(matches!(
        s.list_pop_n(&k, 2, false),
        CommandResponse::NilArray
    ));
    assert_eq!(int(&s.list_pushx(&k, bs(&["a"]), false)), 0);
    assert!(is_nil(&s.list_lpos(&k, &b("a"), 1, None, 0)));
    assert!(strs(&s.list_lpos(&k, &b("a"), 1, Some(0), 0)).is_empty());
    assert!(!s.list_check(&k).unwrap());
    assert_eq!(s.list_pop_one(&k, false).unwrap(), None);
    assert!(!s.exists(&k));
}

#[test]
fn lpop_rpop_with_count() {
    let mut s = ShardStore::new();
    let k = b("l");
    s.list_rpush(&k, bs(&["a", "b", "c", "d", "e"]));
    assert_eq!(strs(&s.list_lpop(&k, 2)), vec!["a", "b"]);
    assert_eq!(strs(&s.list_rpop(&k, 2)), vec!["e", "d"]);
    // Asking for more than there is: the rest, and the key goes.
    assert_eq!(strs(&s.list_rpop(&k, 9)), vec!["c"]);
    assert!(!s.exists(&k));
    s.list_rpush(&k, bs(&["x", "y"]));
    assert_eq!(strs(&s.list_lpop(&k, 9)), vec!["x", "y"]);
    assert!(!s.exists(&k));
    // A count of 0 on an existing list pops nothing: nil.
    s.list_rpush(&k, bs(&["z"]));
    assert!(is_nil(&s.list_lpop(&k, 0)));
    assert!(is_nil(&s.list_rpop(&k, 0)));
    assert_eq!(int(&s.list_llen(&k)), 1);
    // Single pops of the last element remove the key.
    assert_eq!(bulk(&s.list_rpop(&k, 1)), "z");
    assert!(!s.exists(&k));
}

#[test]
fn pop_from_an_empty_stored_list_is_nil() {
    // Commands never leave an empty list behind, but a raw `set` (as a
    // loader does) can: pops must answer nil rather than panic.
    let mut s = ShardStore::new();
    let k = b("l");
    s.set(k.clone(), RedisValue::List(VecDeque::new()), None);
    assert!(is_nil(&s.list_lpop(&k, 1)));
    s.set(k.clone(), RedisValue::List(VecDeque::new()), None);
    assert!(is_nil(&s.list_rpop(&k, 1)));
    s.set(k.clone(), RedisValue::List(VecDeque::new()), None);
    assert!(is_nil(&s.list_rpop(&k, 3)));
    assert!(!s.exists(&k), "the empty list is cleaned up");
}

#[test]
fn lrange_and_ltrim_index_edges() {
    let mut s = ShardStore::new();
    let k = b("l");
    s.list_rpush(&k, bs(&["a", "b", "c", "d"]));
    assert_eq!(strs(&s.list_lrange(&k, -100, 1)), vec!["a", "b"]);
    assert_eq!(strs(&s.list_lrange(&k, -2, 100)), vec!["c", "d"]);
    assert!(strs(&s.list_lrange(&k, 4, 10)).is_empty());
    assert!(strs(&s.list_lrange(&k, 2, 1)).is_empty());
    assert!(strs(&s.list_lrange(&k, 0, -5)).is_empty());

    assert!(matches!(s.list_ltrim(&k, -3, -2), CommandResponse::Ok));
    assert_eq!(strs(&s.list_lrange(&k, 0, -1)), vec!["b", "c"]);
    assert!(matches!(s.list_ltrim(&k, -100, 100), CommandResponse::Ok));
    assert_eq!(strs(&s.list_lrange(&k, 0, -1)), vec!["b", "c"]);
    // An empty window empties and deletes the list.
    assert!(matches!(s.list_ltrim(&k, 5, 10), CommandResponse::Ok));
    assert!(!s.exists(&k));
}

#[test]
fn lindex_lset_negative_and_out_of_range() {
    let mut s = ShardStore::new();
    let k = b("l");
    s.list_rpush(&k, bs(&["a", "b", "c"]));
    assert_eq!(bulk(&s.list_lindex(&k, -1)), "c");
    assert!(is_nil(&s.list_lindex(&k, -4)));
    assert!(is_nil(&s.list_lindex(&k, 3)));
    assert!(matches!(s.list_lset(&k, -1, b("C")), CommandResponse::Ok));
    assert_eq!(err(&s.list_lset(&k, 3, b("x"))), "ERR index out of range");
    assert_eq!(err(&s.list_lset(&k, -4, b("x"))), "ERR index out of range");
    assert_eq!(strs(&s.list_lrange(&k, 0, -1)), vec!["a", "b", "C"]);
}

#[test]
fn linsert_and_lrem_directions() {
    let mut s = ShardStore::new();
    let k = b("l");
    s.list_rpush(&k, bs(&["x", "a", "x", "b", "x"]));
    assert_eq!(int(&s.list_linsert(&k, false, &b("a"), b("after"))), 6);
    assert_eq!(int(&s.list_linsert(&k, true, &b("a"), b("before"))), 7);
    assert_eq!(int(&s.list_linsert(&k, true, &b("zz"), b("q"))), -1);
    assert_eq!(
        strs(&s.list_lrange(&k, 0, -1)),
        vec!["x", "before", "a", "after", "x", "b", "x"]
    );
    // Negative count removes from the tail.
    assert_eq!(int(&s.list_lrem(&k, -1, &b("x"))), 1);
    assert_eq!(
        strs(&s.list_lrange(&k, 0, -1)),
        vec!["x", "before", "a", "after", "x", "b"]
    );
    assert_eq!(int(&s.list_lrem(&k, 1, &b("x"))), 1);
    assert_eq!(int(&s.list_lrem(&k, 0, &b("x"))), 1);
    assert_eq!(
        strs(&s.list_lrange(&k, 0, -1)),
        vec!["before", "a", "after", "b"]
    );
    // Removing everything deletes the key.
    s.list_rpush(&b("same"), bs(&["v", "v"]));
    assert_eq!(int(&s.list_lrem(&b("same"), -5, &b("v"))), 2);
    assert!(!s.exists(&b("same")));
}

#[test]
fn pop_n_and_pushx() {
    let mut s = ShardStore::new();
    let k = b("l");
    s.list_rpush(&k, bs(&["a", "b", "c"]));
    assert!(strs(&s.list_pop_n(&k, 0, true)).is_empty());
    assert_eq!(strs(&s.list_pop_n(&k, 2, false)), vec!["c", "b"]);
    assert_eq!(int(&s.list_pushx(&k, bs(&["l1", "l2"]), true)), 3);
    assert_eq!(int(&s.list_pushx(&k, bs(&["r"]), false)), 4);
    assert_eq!(strs(&s.list_lrange(&k, 0, -1)), vec!["l2", "l1", "a", "r"]);
    assert_eq!(
        strs(&s.list_pop_n(&k, 10, true)),
        vec!["l2", "l1", "a", "r"]
    );
    assert!(!s.exists(&k));
}

#[test]
fn lpos_rank_count_maxlen() {
    let mut s = ShardStore::new();
    let k = b("l");
    s.list_rpush(&k, bs(&["a", "b", "a", "c", "a"]));
    let e = b("a");
    assert_eq!(int(&s.list_lpos(&k, &e, 1, None, 0)), 0);
    assert_eq!(int(&s.list_lpos(&k, &e, 2, None, 0)), 2);
    assert_eq!(int(&s.list_lpos(&k, &e, -1, None, 0)), 4);
    assert_eq!(int(&s.list_lpos(&k, &e, -3, None, 0)), 0);
    assert!(is_nil(&s.list_lpos(&k, &e, 4, None, 0)));
    let ints = |r: CommandResponse| -> Vec<i64> {
        match r {
            CommandResponse::Array(v) => v.iter().map(int).collect(),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(ints(s.list_lpos(&k, &e, 1, Some(0), 0)), vec![0, 2, 4]);
    assert_eq!(ints(s.list_lpos(&k, &e, 1, Some(2), 0)), vec![0, 2]);
    assert_eq!(ints(s.list_lpos(&k, &e, -1, Some(2), 0)), vec![4, 2]);
    assert_eq!(ints(s.list_lpos(&k, &e, -1, Some(0), 0)), vec![4, 2, 0]);
    // MAXLEN limits how many elements are compared, from either end.
    assert_eq!(ints(s.list_lpos(&k, &e, 1, Some(0), 2)), vec![0]);
    assert_eq!(ints(s.list_lpos(&k, &e, -1, Some(0), 2)), vec![4]);
    assert!(is_nil(&s.list_lpos(&k, &b("c"), 1, None, 3)));
    assert!(ints(s.list_lpos(&k, &b("zz"), 1, Some(1), 0)).is_empty());
}

#[test]
fn lmove_cases() {
    let mut s = store_with_string();
    // Missing source: nil whatever the destination.
    assert!(is_nil(&s.list_lmove(&b("none"), &b("str"), true, true)));
    assert!(is_wrongtype(&s.list_lmove(&b("str"), &b("d"), true, true)));
    s.list_rpush(&b("src"), bs(&["a", "b", "c"]));
    // Wrong-typed destination: nothing moves.
    assert!(is_wrongtype(&s.list_lmove(
        &b("src"),
        &b("str"),
        true,
        true
    )));
    assert_eq!(int(&s.list_llen(&b("src"))), 3);

    assert_eq!(bulk(&s.list_lmove(&b("src"), &b("dst"), true, false)), "a");
    assert_eq!(bulk(&s.list_lmove(&b("src"), &b("dst"), false, true)), "c");
    assert_eq!(strs(&s.list_lrange(&b("dst"), 0, -1)), vec!["c", "a"]);
    // Rotating a list onto itself.
    s.list_rpush(&b("rot"), bs(&["1", "2", "3"]));
    assert_eq!(bulk(&s.list_lmove(&b("rot"), &b("rot"), true, false)), "1");
    assert_eq!(strs(&s.list_lrange(&b("rot"), 0, -1)), vec!["2", "3", "1"]);
    // The last element moved removes the source.
    assert_eq!(bulk(&s.list_lmove(&b("src"), &b("dst"), true, true)), "b");
    assert!(!s.exists(&b("src")));
    assert_eq!(strs(&s.list_lrange(&b("dst"), 0, -1)), vec!["b", "c", "a"]);
}

#[test]
fn list_pop_one_and_push_one() {
    let mut s = ShardStore::new();
    let k = b("l");
    assert_eq!(int(&s.list_push_one(&k, b("b"), true)), 1);
    assert_eq!(int(&s.list_push_one(&k, b("a"), true)), 2);
    assert_eq!(int(&s.list_push_one(&k, b("c"), false)), 3);
    assert!(s.list_check(&k).unwrap());
    assert_eq!(s.list_pop_one(&k, false).unwrap(), Some(b("c")));
    assert_eq!(s.list_pop_one(&k, true).unwrap(), Some(b("a")));
    assert_eq!(s.list_pop_one(&k, true).unwrap(), Some(b("b")));
    assert!(!s.exists(&k));
}

#[test]
fn expired_list_reads_as_missing() {
    let mut s = ShardStore::new();
    put_expired(&mut s, "l", RedisValue::List(VecDeque::from(bs(&["old"]))));
    assert_eq!(int(&s.list_llen(&b("l"))), 0);
    assert!(is_nil(&s.list_lpop(&b("l"), 1)));
    assert_eq!(int(&s.list_rpush(&b("l"), bs(&["new"]))), 1);
    assert_eq!(strs(&s.list_lrange(&b("l"), 0, -1)), vec!["new"]);
}

// ---------------------------------------------------------- SortedList

#[test]
fn sorted_list_clear_and_reuse() {
    let mut l: SortedList<u32> = SortedList::from_sorted((0..100).collect());
    assert_eq!(l.len(), 100);
    l.clear();
    assert!(l.is_empty());
    assert_eq!(l.first(), None);
    assert_eq!(l.get(0), None);
    assert!(l.insert(7));
    assert!(!l.insert(7));
    assert_eq!(l.len(), 1);
    assert_eq!(l.position(&7), Some(0));
}

#[test]
fn sorted_list_merge_that_overflows_splits_again() {
    // Ascending inserts: chunk 0 holds 0..32, chunk 1 fills to 32..96
    // (64 = twice the minimum load, not yet split).
    let mut l = SortedList::new();
    for i in 0..96u32 {
        assert!(l.insert(i));
    }
    // Draining chunk 0 below a quarter of the load merges it into chunk 1;
    // the merged chunk is then too long and splits in two.
    for i in 0..26u32 {
        assert!(l.remove(&i));
        assert!(!l.remove(&i));
    }
    assert_eq!(l.len(), 70);
    for (pos, v) in (26..96u32).enumerate() {
        assert_eq!(l.get(pos), Some(&v));
        assert_eq!(l.position(&v), Some(pos));
    }
    assert_eq!(l.partition_point(|x| *x < 50), 24);
    assert_eq!(l.first(), Some(&26));
    assert_eq!(l.last(), Some(&95));
    // Every removal keeps the order and positions consistent.
    while let Some(v) = l.pop_first() {
        if let Some(next) = l.first() {
            assert!(*next > v);
        }
    }
    assert!(l.is_empty());
}

#[test]
fn sorted_list_remove_at_and_out_of_range() {
    let mut l: SortedList<u32> = SortedList::from_sorted((0..200).map(|i| i * 2).collect());
    assert_eq!(l.remove_at(200), None);
    assert_eq!(l.remove_at(10), Some(20));
    assert_eq!(l.get(10), Some(&22));
    assert!(!l.remove(&21));
    assert_eq!(l.position(&21), None);
    assert_eq!(l.pop_last(), Some(398));
    assert_eq!(l.len(), 198);
    // Draining from the end merges the last chunk into its predecessor.
    for _ in 0..150 {
        l.pop_last();
    }
    assert_eq!(l.len(), 48);
    assert_eq!(l.last(), Some(&(2 * 48)));
    assert_eq!(l.get(47), Some(&96));
}
