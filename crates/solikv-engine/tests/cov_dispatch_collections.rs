//! Lists, hashes, sets, sorted sets and geo through `CommandEngine::execute`:
//! argument errors, cross-shard and same-shard paths, and replies.

mod cov_dispatch_util;
use bytes::Bytes;
use cov_dispatch_util::*;

#[test]
fn list_argument_errors() {
    let e = engine();
    run(&e, "RPUSH l a b c");
    assert_not_int(&run(&e, "LINDEX l x"));
    assert_not_int(&run(&e, "LSET l x v"));
    assert_not_int(&run(&e, "LRANGE l a 1"));
    assert_not_int(&run(&e, "LRANGE l 0 b"));
    assert_not_int(&run(&e, "LREM l x v"));
    assert_not_int(&run(&e, "LTRIM l a 1"));
    assert_not_int(&run(&e, "LTRIM l 0 b"));
    assert_syntax(&run(&e, "LMOVE l l2 UP DOWN"));
    assert_eq!(strs(&run(&e, "LRANGE l 0 -1")), ["a", "b", "c"]);
}

#[test]
fn lpos_options() {
    let e = engine();
    run(&e, "RPUSH l a b a c a");
    assert_eq!(int(&run(&e, "LPOS l a RANK 2")), 2);
    assert_eq!(ints(&run(&e, "LPOS l a COUNT 0")), [0, 2, 4]);
    assert_eq!(ints(&run(&e, "LPOS l a COUNT 0 MAXLEN 3")), [0, 2]);
    assert_eq!(int(&run(&e, "LPOS l a RANK -1")), 4);
    assert_syntax(&run(&e, "LPOS l a RANK"));
    assert_not_int(&run(&e, "LPOS l a RANK x"));
    assert_err(&run(&e, "LPOS l a RANK 0"), "ERR RANK can't be zero");
    assert_err(
        &run(&e, "LPOS l a RANK -9223372036854775808"),
        "ERR value is out of range",
    );
    assert_eq!(
        err(&run(&e, "LPOS l a COUNT -1")),
        "ERR COUNT can't be negative"
    );
    assert_eq!(
        err(&run(&e, "LPOS l a MAXLEN -1")),
        "ERR MAXLEN can't be negative"
    );
    assert_syntax(&run(&e, "LPOS l a BOGUS 1"));
}

#[test]
fn lmove_and_mpop_across_shards() {
    let e = engine();
    let src = "lsrc".to_string();
    let dst = other_shard_key(&src, "ldst");
    run(&e, "SET str v");
    // Source of the wrong type, on another shard than the destination.
    let d2 = other_shard_key("str", "ld2_");
    assert_err(
        &cmd(&e, "LMOVE", &["str", &d2, "LEFT", "LEFT"]),
        "WRONGTYPE",
    );
    cmd(&e, "RPUSH", &[&src, "x", "y"]);
    // Destination of the wrong type: nothing popped.
    let d3 = other_shard_key(&src, "ld3_");
    cmd(&e, "SET", &[&d3, "notalist"]);
    assert_err(&cmd(&e, "RPOPLPUSH", &[&src, &d3]), "WRONGTYPE");
    assert_eq!(int(&cmd(&e, "LLEN", &[&src])), 2);
    assert_eq!(bulk(&cmd(&e, "LMOVE", &[&src, &dst, "LEFT", "RIGHT"])), "x");
    assert_eq!(strs(&cmd(&e, "LRANGE", &[&dst, "0", "-1"])), ["x"]);
    // An empty source across shards: nil.
    let empty = other_shard_key(&dst, "lempty");
    assert!(is_nil(&cmd(&e, "LMOVE", &[&empty, &dst, "LEFT", "RIGHT"])));

    assert_err(&run(&e, "LMPOP 1 str LEFT"), "WRONGTYPE");
    assert_err(&run(&e, "ZMPOP 0 z MIN"), "ERR");
    assert_err(&run(&e, "ZMPOP 1 str MIN"), "WRONGTYPE");
    run(&e, "ZADD z 1 a 2 b");
    let r = arr(&run(&e, "ZMPOP 2 nope z MAX COUNT 5"));
    assert_eq!(bulk(&r[0]), "z");
    let pairs = arr(&r[1]);
    assert_eq!(strs(&pairs[0]), ["b", "2"]);
    assert_eq!(strs(&pairs[1]), ["a", "1"]);
    assert!(is_nil(&run(&e, "ZMPOP 1 z MIN")));
}

#[test]
fn hash_commands() {
    let e = engine();
    assert_eq!(int(&run(&e, "HSETNX h f v")), 1);
    assert_eq!(int(&run(&e, "HSETNX h f w")), 0);
    assert_eq!(bulk(&run(&e, "HGET h f")), "v");
    assert_not_int(&run(&e, "HINCRBY h n x"));
    assert_eq!(
        err(&run(&e, "HINCRBYFLOAT h n x")),
        "ERR value is not a valid float"
    );
    run(&e, "HSET h g 1");
    let r = arr(&run(&e, "HSCAN h 0 MATCH f* COUNT 100"));
    assert_eq!(bulk(&r[0]), "0");
    assert_eq!(strs(&r[1]), ["f", "v"]);
    assert_eq!(int(&run(&e, "HSTRLEN h f")), 1);

    assert_err(&run(&e, "HRANDFIELD h abc"), "ERR value is not an integer");
    assert_eq!(
        err(&run(&e, "HRANDFIELD h -9223372036854775807")),
        "ERR value is out of range"
    );
    assert_syntax(&run(&e, "HRANDFIELD h 1 WITHSCORES"));
    assert_arity(&run(&e, "ZRANDMEMBER z 1 WITHSCORES x"), "zrandmember");
}

#[test]
fn hash_field_expiry_errors() {
    let e = engine();
    run(&e, "HSET h f v g w");
    assert_not_int(&run(&e, "HEXPIRE h x FIELDS 1 f"));
    assert_eq!(
        err(&run(&e, "HEXPIRE h -1 FIELDS 1 f")),
        "ERR invalid expire time in 'hexpire' command"
    );
    assert_eq!(
        err(&run(&e, "HEXPIREAT h 9223372036854775 FIELDS 1 f")),
        "ERR invalid expire time in 'hexpireat' command"
    );
    assert_err(
        &run(&e, "HEXPIRE h 10 FIELDS 0 f"),
        "ERR Parameter `numFields`",
    );
    assert_err(
        &run(&e, "HEXPIRE h 10 NOPE 1 f"),
        "ERR Mandatory argument FIELDS",
    );
    assert_err(&run(&e, "HTTL h FIELDS x f"), "ERR value is not an integer");
    assert_err(
        &run(&e, "HPERSIST h FIELDS 2 f"),
        "ERR The `numfields` parameter",
    );
    assert_err(
        &run(&e, "HGETDEL h FIELDS 0 f"),
        "ERR Parameter `numFields`",
    );
    assert_err(&run(&e, "HGETEX h FIELDS 0 f"), "ERR Parameter `numFields`");

    // HEXPIREAT: an absolute deadline; one in the past deletes the field.
    let at = solikv_core::types::now_millis() / 1000 + 1000;
    assert_eq!(
        ints(&cmd(
            &e,
            "HEXPIREAT",
            &["h", &at.to_string(), "FIELDS", "1", "f"]
        )),
        [1]
    );
    let ttl = ints(&run(&e, "HTTL h FIELDS 1 f"))[0];
    assert!((990..=1000).contains(&ttl), "{ttl}");
    assert_eq!(ints(&run(&e, "HEXPIREAT h 1 FIELDS 1 g")), [2]);
    assert_eq!(int(&run(&e, "HEXISTS h g")), 0);

    // HGETEX options.
    run(&e, "HSET h2 a 1 b 2");
    assert_syntax(&run(&e, "HGETEX h2 PERSIST EX 10 FIELDS 1 a"));
    assert_arity(&run(&e, "HGETEX h2 EX"), "hgetex");
    assert_syntax(&run(&e, "HGETEX h2 BOGUS 10 FIELDS 1 a"));
    assert_not_int(&run(&e, "HGETEX h2 EX x FIELDS 1 a"));
    assert_eq!(
        err(&run(&e, "HGETEX h2 EX 0 FIELDS 1 a")),
        "ERR invalid expire time in 'hgetex' command"
    );
    assert_eq!(
        err(&run(&e, "HGETEX h2 PXAT 9223372036854775807 FIELDS 1 a")),
        "ERR invalid expire time in 'hgetex' command"
    );
    let at = (solikv_core::types::now_millis() / 1000 + 500).to_string();
    assert_eq!(
        strs(&cmd(&e, "HGETEX", &["h2", "EXAT", &at, "FIELDS", "1", "a"])),
        ["1"]
    );
    let t = ints(&run(&e, "HTTL h2 FIELDS 1 a"))[0];
    assert!((490..=500).contains(&t), "{t}");

    // HSETEX options.
    assert_not_int(&run(&e, "HSETEX h3 EX x FIELDS 1 a b"));
    assert_syntax(&run(&e, "HSETEX h3 BOGUS FIELDS 1 a b"));
    assert_err(
        &run(&e, "HSETEX h3 FNX EX 10 FIELDS"),
        "ERR Mandatory argument FIELDS",
    );
    assert_eq!(
        err(&run(&e, "HSETEX h3 FIELDS 0 a b")),
        "ERR invalid number of fields"
    );
    assert_eq!(int(&run(&e, "HSETEX h3 KEEPTTL FIELDS 1 a b")), 1);
    assert_eq!(bulk(&run(&e, "HGET h3 a")), "b");
}

#[test]
fn set_commands_on_one_shard_and_across() {
    let e = engine();
    run(&e, "SADD {s}a 1 2 3");
    run(&e, "SADD {s}b 2 3 4");
    let mut inter = strs(&run(&e, "SINTER {s}a {s}b"));
    inter.sort();
    assert_eq!(inter, ["2", "3"]);
    assert_eq!(int(&run(&e, "SINTERSTORE {s}d {s}a {s}b")), 2);
    assert_eq!(int(&run(&e, "SCARD {s}d")), 2);
    run(&e, "SET {s}str v");
    assert_err(&run(&e, "SUNION {s}a {s}str"), "WRONGTYPE");

    // Same shard SMOVE.
    assert_eq!(int(&run(&e, "SMOVE {s}a {s}b 1")), 1);
    assert_eq!(int(&run(&e, "SISMEMBER {s}b 1")), 1);

    // Across shards.
    let a = "seta".to_string();
    let b = other_shard_key(&a, "setb");
    cmd(&e, "SADD", &[&a, "x", "y"]);
    cmd(&e, "SET", &[&b, "notaset"]);
    assert_err(&cmd(&e, "SMOVE", &[&a, &b, "x"]), "WRONGTYPE");
    cmd(&e, "DEL", &[&b]);
    assert_eq!(int(&cmd(&e, "SMOVE", &[&a, &b, "nope"])), 0);
    assert_eq!(int(&cmd(&e, "SMOVE", &[&a, &b, "x"])), 1);
    assert_eq!(strs(&cmd(&e, "SMEMBERS", &[&b])), ["x"]);
    // A missing set in a cross-shard intersection: empty.
    let missing = other_shard_key(&a, "nosuchset");
    assert!(arr(&cmd(&e, "SINTER", &[&a, &missing])).is_empty());
    let str_elsewhere = other_shard_key(&a, "strx");
    cmd(&e, "SET", &[&str_elsewhere, "v"]);
    assert_err(&cmd(&e, "SINTER", &[&a, &str_elsewhere]), "WRONGTYPE");

    assert_eq!(
        err(&run(&e, "SINTERCARD 0 a")),
        "ERR numkeys should be greater than 0"
    );
    assert_not_int(&run(&e, "SINTERCARD x a"));
    assert_eq!(
        err(&run(&e, "SINTERCARD 3 a b")),
        "ERR Number of keys can't be greater than number of args"
    );
    assert_not_int(&run(&e, "SINTERCARD 1 a LIMIT x"));
    assert_syntax(&run(&e, "SINTERCARD 1 a BOGUS"));
    assert_eq!(int(&run(&e, "SINTERCARD 2 {s}a {s}b LIMIT 1")), 1);
}

#[test]
fn sintercard_in_solo_mode() {
    let e = engine_solo();
    run(&e, "SADD a 1 2 3");
    run(&e, "SADD b 2 3 4");
    assert_eq!(int(&run(&e, "SINTERCARD 2 a b")), 2);
    assert_eq!(int(&run(&e, "SINTERCARD 2 a b LIMIT 1")), 1);
    assert_eq!(int(&run(&e, "SINTERCARD 2 a missing")), 0);
}

#[test]
fn zset_commands() {
    let e = engine();
    run(&e, "ZADD z 1 a 2 b 3 c");
    assert_eq!(
        err(&run(&e, "ZADD z GT LT 1 a")),
        "ERR GT, LT, and/or NX options at the same time are not compatible"
    );
    assert_syntax(&run(&e, "ZADD z NX 1"));
    assert_eq!(int(&run(&e, "ZREVRANK z a")), 2);
    assert!(is_nil(&run(&e, "ZREVRANK z nope")));
    assert_eq!(
        err(&run(&e, "ZINCRBY z x a")),
        "ERR value is not a valid float"
    );
    assert_err(&run(&e, "ZCOUNT z x y"), "ERR min or max is not a float");
    assert_eq!(
        err(&run(&e, "ZLEXCOUNT z a b")),
        "ERR min or max not valid string range item"
    );
    assert_not_int(&run(&e, "ZREMRANGEBYRANK z a b"));
    assert_err(
        &run(&e, "ZREMRANGEBYSCORE z a b"),
        "ERR min or max is not a float",
    );
    run(&e, "SET str v");
    assert_err(&run(&e, "ZRANGEBYSCORE str 0 1"), "WRONGTYPE");

    let r = arr(&run(&e, "ZSCAN z 0 MATCH * COUNT 100"));
    assert_eq!(bulk(&r[0]), "0");
    assert_eq!(strs(&r[1]).len(), 6);

    run(&e, "ZADD lex 0 a 0 b 0 c");
    assert_eq!(strs(&run(&e, "ZRANGEBYLEX lex - +")), ["a", "b", "c"]);
    assert_eq!(strs(&run(&e, "ZREVRANGEBYLEX lex + [b")), ["c", "b"]);
    assert_syntax(&run(&e, "ZRANGE z 0 -1 BYSCORE LIMIT 0"));
    assert_not_int(&run(&e, "ZRANGE z 0 -1 BYSCORE LIMIT 0 x"));
    assert_syntax(&run(&e, "ZRANGE z 0 -1 BOGUS"));
    assert_eq!(
        err(&run(&e, "ZRANGE lex - + BYLEX WITHSCORES")),
        "ERR syntax error, WITHSCORES not supported in combination with BYLEX"
    );
    assert_not_int(&run(&e, "ZRANGE z a b"));

    assert_not_int(&run(&e, "ZRANGESTORE d z 0 x"));
    assert_err(&run(&e, "ZRANGESTORE d str 0 -1"), "WRONGTYPE");
}

#[test]
fn zset_algebra() {
    let e = engine();
    run(&e, "ZADD a 1 x 2 y");
    run(&e, "ZADD b 10 y 20 z");
    run(&e, "SET str v");
    assert_eq!(
        err(&run(&e, "ZUNION 2 a b WEIGHTS 1 x")),
        "ERR weight value is not a float"
    );
    assert_syntax(&run(&e, "ZUNION 2 a b AGGREGATE AVG"));
    assert_not_int(&run(&e, "ZUNION x a"));
    assert_arity(&run(&e, "ZUNIONSTORE dest"), "zunionstore");
    assert_eq!(
        err(&run(&e, "ZINTERCARD 1 a LIMIT -1")),
        "ERR LIMIT can't be negative"
    );
    assert_not_int(&run(&e, "ZINTERCARD 1 a LIMIT x"));
    assert_err(&run(&e, "ZUNION 2 a str"), "WRONGTYPE");

    assert_eq!(
        strs(&run(&e, "ZUNION 2 a b AGGREGATE MIN WITHSCORES")),
        ["x", "1", "y", "2", "z", "20"]
    );
    assert_eq!(
        strs(&run(
            &e,
            "ZINTER 2 a b WEIGHTS 2 1 AGGREGATE MAX WITHSCORES"
        )),
        ["y", "10"]
    );
    // A missing key empties an intersection, and a difference from it.
    assert!(arr(&run(&e, "ZINTER 2 a nope")).is_empty());
    assert!(arr(&run(&e, "ZDIFF 2 nope a")).is_empty());
    assert_eq!(strs(&run(&e, "ZDIFF 2 a b")), ["x"]);

    // inf + -inf and inf * 0 are NaN: Redis takes them as 0.
    run(&e, "ZADD pinf +inf m");
    run(&e, "ZADD ninf -inf m");
    assert_eq!(strs(&run(&e, "ZUNION 2 pinf ninf WITHSCORES")), ["m", "0"]);
    assert_eq!(
        strs(&run(&e, "ZUNION 1 pinf WEIGHTS 0 WITHSCORES")),
        ["m", "0"]
    );
}

#[test]
fn geo_add_and_dist() {
    let e = engine();
    assert_eq!(
        int(&run(&e, "GEOADD g NX CH 13.361389 38.115556 palermo")),
        1
    );
    assert_eq!(
        int(&run(&e, "GEOADD g XX CH 13.361389 38.115556 palermo")),
        0
    );
    assert_eq!(int(&run(&e, "GEOADD g XX 15.087269 37.502669 catania")), 0);
    assert_eq!(int(&run(&e, "GEOADD g 15.087269 37.502669 catania")), 1);
    assert_arity(&run(&e, "GEOADD g NX 1 2"), "geoadd");
    assert_eq!(
        err(&run(&e, "GEOADD g x 1 m")),
        "ERR value is not a valid float"
    );
    assert_eq!(
        err(&run(&e, "GEOADD g 1 x m")),
        "ERR value is not a valid float"
    );
    assert_err(
        &run(&e, "GEODIST g palermo catania furlongs"),
        "ERR unsupported unit",
    );
    let d: f64 = bulk(&run(&e, "GEODIST g palermo catania km"))
        .parse()
        .unwrap();
    assert!((166.0..167.0).contains(&d), "{d}");
}

fn geo_fixture() -> std::sync::Arc<solikv_engine::CommandEngine> {
    let e = engine();
    run(
        &e,
        "GEOADD {g}src 13.361389 38.115556 palermo 15.087269 37.502669 catania",
    );
    e
}

#[test]
fn geosearch_options_and_errors() {
    let e = geo_fixture();
    let g = "{g}src";
    let s = |rest: &str| run(&e, &format!("GEOSEARCH {g} {rest}"));
    // Under GEOSEARCH's arity (-7) Redis answers the argument count first.
    assert_arity(&s("FROMMEMBER"), "geosearch");
    assert_arity(&s("FROMLONLAT 15"), "geosearch");
    assert_eq!(
        err(&s("FROMLONLAT x 37 BYRADIUS 1 km")),
        "ERR value is not a valid float"
    );
    assert_eq!(
        err(&s("FROMLONLAT 15 y BYRADIUS 1 km")),
        "ERR value is not a valid float"
    );
    assert_syntax(&s("FROMLONLAT 15 37 BYRADIUS 1"));
    assert_eq!(
        err(&s("FROMLONLAT 15 37 BYRADIUS x km")),
        "ERR value is not a valid float"
    );
    assert_syntax(&s("FROMLONLAT 15 37 BYBOX 1 1"));
    assert_eq!(
        err(&s("FROMLONLAT 15 37 BYBOX x 1 km")),
        "ERR value is not a valid float"
    );
    assert_eq!(
        err(&s("FROMLONLAT 15 37 BYBOX 1 x km")),
        "ERR value is not a valid float"
    );
    assert_syntax(&s("FROMLONLAT 15 37 BYRADIUS 1 km BOGUS"));
    assert_arity(&s("BYRADIUS 1 km"), "geosearch");
    assert_arity(&s("FROMMEMBER palermo"), "geosearch");
    // Long enough, but no FROM… / no BY…: a syntax error.
    assert_syntax(&s("BYRADIUS 1 km ASC WITHCOORD"));
    assert_syntax(&s("FROMMEMBER palermo ASC COUNT 1"));

    let r = arr(&s(
        "FROMMEMBER palermo BYRADIUS 200 km ASC COUNT 1 ANY WITHHASH",
    ));
    assert_eq!(r.len(), 1);
    let item = arr(&r[0]);
    assert_eq!(bulk(&item[0]), "palermo");
    assert!(int(&item[1]) > 0, "geohash integer");
    let all = strs(&s("FROMLONLAT 14 38 BYBOX 400 400 km DESC"));
    assert_eq!(all.len(), 2);
}

#[test]
fn geosearchstore_options_and_errors() {
    let e = geo_fixture();
    let ss = |dest: &str, rest: &str| run(&e, &format!("GEOSEARCHSTORE {dest} {{g}}src {rest}"));
    // Under GEOSEARCHSTORE's arity (-8) Redis answers the argument count first.
    assert_arity(&ss("d", "FROMMEMBER"), "geosearchstore");
    assert_arity(&ss("d", "FROMLONLAT 15"), "geosearchstore");
    assert_eq!(
        err(&ss("d", "FROMLONLAT x 37 BYRADIUS 1 km")),
        "ERR value is not a valid float"
    );
    assert_eq!(
        err(&ss("d", "FROMLONLAT 15 y BYRADIUS 1 km")),
        "ERR value is not a valid float"
    );
    assert_syntax(&ss("d", "FROMLONLAT 15 37 BYRADIUS 1"));
    assert_eq!(
        err(&ss("d", "FROMLONLAT 15 37 BYRADIUS x km")),
        "ERR value is not a valid float"
    );
    assert_syntax(&ss("d", "FROMLONLAT 15 37 BYBOX 1 1"));
    assert_eq!(
        err(&ss("d", "FROMLONLAT 15 37 BYBOX x 1 km")),
        "ERR value is not a valid float"
    );
    assert_eq!(
        err(&ss("d", "FROMLONLAT 15 37 BYBOX 1 x km")),
        "ERR value is not a valid float"
    );
    assert_syntax(&ss("d", "FROMMEMBER palermo BYRADIUS 1 km BOGUS"));
    assert_arity(&ss("d", "BYRADIUS 1 km"), "geosearchstore");
    assert_arity(&ss("d", "FROMMEMBER palermo"), "geosearchstore");
    // Long enough, but no FROM… / no BY…: a syntax error.
    assert_syntax(&ss("d", "BYRADIUS 1 km ASC STOREDIST"));
    assert_syntax(&ss("d", "FROMMEMBER palermo ASC COUNT 1"));

    // Same shard as the source (hash tag).
    assert_eq!(
        int(&ss(
            "{g}d",
            "FROMMEMBER palermo BYBOX 400 400 km ASC COUNT 1 ANY STOREDIST"
        )),
        1
    );
    let r = strs(&run(&e, "ZRANGE {g}d 0 -1 WITHSCORES"));
    assert_eq!(r[0], "palermo");
    assert_eq!(r[1].parse::<f64>().unwrap(), 0.0);
    // Another shard.
    let other = other_shard_key("{g}src", "gdest");
    assert_eq!(int(&ss(&other, "FROMLONLAT 14 38 BYRADIUS 300 km DESC")), 2);
    assert_eq!(int(&cmd(&e, "ZCARD", &[&other])), 2);
    // Nothing found: the destination is deleted.
    assert_eq!(int(&ss(&other, "FROMLONLAT 0 0 BYRADIUS 1 km")), 0);
    assert_eq!(int(&cmd(&e, "EXISTS", &[&other])), 0);
    // A source of the wrong type, from another shard.
    run(&e, "SET {g}str v");
    assert_err(
        &run(
            &e,
            &format!("GEOSEARCHSTORE {other} {{g}}str FROMLONLAT 0 0 BYRADIUS 1 km"),
        ),
        "WRONGTYPE",
    );
}

#[test]
fn georadius_translation() {
    let e = geo_fixture();
    let r = strs(&run(&e, "GEORADIUSBYMEMBER {g}src palermo 200 km ASC"));
    assert_eq!(r, ["palermo", "catania"]);
    let r = arr(&run(&e, "GEORADIUS {g}src 15 37 200 km COUNT 1 WITHDIST"));
    assert_eq!(r.len(), 1);
    assert_syntax(&run(&e, "GEORADIUS {g}src 15 37 200 km COUNT"));
    assert_syntax(&run(&e, "GEORADIUS {g}src 15 37 200 km STORE"));
    assert_err(
        &run(&e, "GEORADIUS {g}src 15 37 200 km WITHDIST STORE {g}d"),
        "ERR STORE option in GEORADIUS is not compatible",
    );
    assert_eq!(
        int(&run(&e, "GEORADIUS {g}src 15 37 200 km STOREDIST {g}d")),
        2
    );
    let d = strs(&run(&e, "ZRANGE {g}d 0 -1 WITHSCORES"));
    assert_eq!(d[0], "catania");
    assert!(d[1].parse::<f64>().unwrap() < 60.0);
    // The read-only form takes no STORE.
    assert_syntax(&run(&e, "GEORADIUS_RO {g}src 15 37 200 km STORE {g}d"));
}

#[test]
fn sort_options() {
    let e = engine();
    run(&e, "RPUSH l 3 1 2");
    assert_syntax(&run(&e, "SORT l LIMIT 0"));
    assert_not_int(&run(&e, "SORT l LIMIT x 1"));
    run(&e, "SET str v");
    assert_err(&run(&e, "SORT str"), "WRONGTYPE");
    // Missing BY weights sort as 0.
    run(&e, "SET w_3 10");
    assert_eq!(strs(&run(&e, "SORT l BY w_*")), ["1", "2", "3"]);
    // A zset with BY nosort keeps score order; DESC reverses it.
    run(&e, "ZADD z 1 a 2 b 3 c");
    assert_eq!(strs(&run(&e, "SORT z BY nosort DESC")), ["c", "b", "a"]);
    assert_eq!(strs(&run(&e, "SORT z BY nosort LIMIT 1 -1")), ["b", "c"]);
}

#[test]
fn copy_restore_lcs_and_bits() {
    let e = engine();
    run(&e, "SET k v");
    assert_syntax(&run(&e, "COPY k k2 BOGUS"));
    assert_not_int(&run(&e, "COPY k k2 DB x"));
    assert_eq!(
        err(&run(&e, "COPY k k")),
        "ERR source and destination objects are the same"
    );

    let R::BulkString(dump) = run(&e, "DUMP k") else {
        panic!()
    };
    let restore = |a: &[&str]| {
        let mut v = vec![b("r"), b(a[0]), dump.clone()];
        v.extend(a[1..].iter().map(|s| b(s)));
        e.execute("RESTORE", &v)
    };
    assert_not_int(&restore(&["x"]));
    assert_eq!(
        err(&restore(&["0", "IDLETIME", "-1"])),
        "ERR Invalid IDLETIME value, must be >= 0"
    );
    assert_not_int(&restore(&["0", "IDLETIME", "x"]));
    assert_eq!(
        err(&restore(&["0", "FREQ", "300"])),
        "ERR Invalid FREQ value, must be >= 0 and <= 255"
    );
    assert_not_int(&restore(&["0", "FREQ", "x"]));
    assert_syntax(&restore(&["0", "BOGUS"]));
    // A payload that fails its checksum.
    let mut bad = dump.to_vec();
    let n = bad.len();
    bad[n - 1] ^= 0xff;
    assert_err(
        &e.execute("RESTORE", &[b("r"), b("0"), Bytes::from(bad)]),
        "ERR DUMP payload version or checksum are wrong",
    );
    // A payload with no checksum (0) whose data does not decode.
    let mut junk = vec![0xEEu8, 1, 2, 3, 10, 0];
    junk.extend([0u8; 8]);
    assert_eq!(
        err(&e.execute("RESTORE", &[b("r"), b("0"), Bytes::from(junk)])),
        "ERR Bad data format"
    );
    // An absolute TTL in the past replaces the key with nothing.
    run(&e, "SET r old");
    assert_ok(&restore(&["1", "ABSTTL", "REPLACE"]));
    assert_eq!(int(&run(&e, "EXISTS r")), 0);
    assert_ok(&restore(&["0", "IDLETIME", "100"]));
    assert!(int(&run(&e, "OBJECT IDLETIME r")) >= 100);

    // LCS, Redis' own example.
    run(&e, "MSET {l}1 ohmytext {l}2 mynewtext");
    assert_eq!(bulk(&run(&e, "LCS {l}1 {l}2")), "mytext");
    assert_eq!(int(&run(&e, "LCS {l}1 {l}2 LEN")), 6);
    let r = arr(&run(&e, "LCS {l}1 {l}2 IDX MINMATCHLEN 4 WITHMATCHLEN"));
    assert_eq!(bulk(&r[0]), "matches");
    let m = arr(&r[1]);
    assert_eq!(m.len(), 1);
    let first = arr(&m[0]);
    assert_eq!(ints(&first[0]), [4, 7]);
    assert_eq!(ints(&first[1]), [5, 8]);
    assert_eq!(int(&first[2]), 4);
    assert_eq!(int(&r[3]), 6);
    assert_eq!(int(&arr(&run(&e, "LCS {l}1 {l}2 IDX"))[3]), 6);
    run(&e, "MSET {l}3 abcbdab {l}4 bdcaba");
    assert_eq!(bulk(&run(&e, "LCS {l}3 {l}4")).len(), 4);
    assert_not_int(&run(&e, "LCS {l}1 {l}2 MINMATCHLEN x"));
    assert_syntax(&run(&e, "LCS {l}1 {l}2 BOGUS"));
    assert_err(&run(&e, "LCS {l}1 {l}2 LEN IDX"), "ERR If you want both");

    // Bits.
    run(&e, "SET bits foobar");
    assert_not_int(&run(&e, "BITCOUNT bits x 1"));
    assert_syntax(&run(&e, "BITCOUNT bits 0 1 WORD"));
    assert_syntax(&run(&e, "BITCOUNT bits 0"));
    assert_eq!(int(&run(&e, "BITCOUNT bits 1 1 BYTE")), 6);
    assert_not_int(&run(&e, "BITPOS bits 1 x"));
    assert_syntax(&run(&e, "BITPOS bits 1 0 -1 WORD"));
    assert_eq!(int(&run(&e, "BITPOS bits 1 0 -1 BIT")), 1);
    assert_syntax(&run(&e, "BITFIELD bits FROB u8 0"));
    assert_syntax(&run(&e, "BITFIELD bits GET u8"));
    assert_eq!(
        err(&run(&e, "BITFIELD bits OVERFLOW NEVER")),
        "ERR Invalid OVERFLOW type specified"
    );
    assert_not_int(&run(&e, "BITFIELD bits SET u8 0 x"));
    assert_err(
        &run(&e, "BITFIELD bits GET x8 0"),
        "ERR Invalid bitfield type",
    );
    assert_eq!(
        ints(&run(&e, "BITFIELD bits OVERFLOW SAT INCRBY u8 #0 250")),
        [255]
    );
}
