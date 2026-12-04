//! Stream commands through `CommandEngine::execute`: ID forms, trimming
//! options, consumer groups and their argument errors.

mod cov_dispatch_util;
use cov_dispatch_util::*;

const BAD_ID: &str = "ERR Invalid stream ID specified as stream command argument";

/// A stream `s` with entries 1-0 … 5-0 (so that `2` reads as `2-0`).
fn stream() -> std::sync::Arc<solikv_engine::CommandEngine> {
    let e = engine();
    for i in 1..=5 {
        run(&e, &format!("XADD s {i}-0 f v{i}"));
    }
    e
}

fn ids(r: &R) -> Vec<String> {
    arr(r).iter().map(|x| bulk(&arr(x)[0])).collect()
}

#[test]
fn xadd_and_trim_options() {
    let e = stream();
    assert_arity(&run(&e, "XADD s MAXLEN 1"), "xadd");
    assert_err(&run(&e, "XADD s notanid f v"), "ERR");
    assert_arity(&run(&e, "XADD s * f"), "xadd");
    assert_eq!(
        err(&run(&e, "XTRIM s MAXLEN ~ 10 LIMIT -1")),
        "ERR The LIMIT argument must be >= 0."
    );
    assert_err(
        &run(&e, "XTRIM s MAXLEN = 1 LIMIT 5"),
        "ERR syntax error, LIMIT",
    );
    assert_not_int(&run(&e, "XTRIM s MAXLEN abc"));
    assert_syntax(&run(&e, "XTRIM s MAXLEN ~"));
    assert_syntax(&run(&e, "XTRIM s MINID notanid"));
    assert_syntax(&run(&e, "XTRIM s BOGUS 1"));
    // `~` with the default limit: an approximate trim may keep everything.
    assert!(int(&run(&e, "XTRIM s MAXLEN ~ 10")) >= 0);
    assert_eq!(int(&run(&e, "XLEN s")), 5);
    // MINID: exact and by millisecond.
    assert_eq!(int(&run(&e, "XTRIM s MINID 2-0")), 1);
    assert_eq!(int(&run(&e, "XTRIM s MINID 3")), 1);
    assert_eq!(ids(&run(&e, "XRANGE s - +")), ["3-0", "4-0", "5-0"]);
    assert_eq!(int(&run(&e, "XTRIM s MINID = 4-0")), 1);
    // XADD trimming as it adds.
    run(&e, "XADD s MINID 5 6-0 f v");
    assert_eq!(ids(&run(&e, "XRANGE s - +")), ["5-0", "6-0"]);
}

#[test]
fn xrange_and_xrevrange_ids() {
    let e = stream();
    assert_eq!(ids(&run(&e, "XRANGE s 2-0 4")), ["2-0", "3-0", "4-0"]);
    assert_eq!(ids(&run(&e, "XRANGE s 2 3-0 COUNT 1")), ["2-0"]);
    assert_err(&run(&e, "XRANGE s bad +"), "ERR");
    assert_err(&run(&e, "XRANGE s - bad"), "ERR");
    assert_eq!(ids(&run(&e, "XREVRANGE s + - COUNT 2")), ["5-0", "4-0"]);
    assert_eq!(ids(&run(&e, "XREVRANGE s 4 2-0")), ["4-0", "3-0", "2-0"]);
    assert_eq!(ids(&run(&e, "XREVRANGE s 3-0 2")), ["3-0", "2-0"]);
    assert_eq!(ids(&run(&e, "XREVRANGE s + - BOGUS 1")).len(), 5);
    assert_err(&run(&e, "XREVRANGE s bad -"), "ERR");
    assert_err(&run(&e, "XREVRANGE s + bad"), "ERR");
    assert_arity(&run(&e, "XREVRANGE s +"), "xrevrange");
    assert!(arr(&run(&e, "XREVRANGE nostream + -")).is_empty());
}

#[test]
fn xread_and_xdel_xack_ids() {
    let e = stream();
    // BLOCK is accepted (and does not block here).
    let r = arr(&run(&e, "XREAD BLOCK 10 COUNT 1 STREAMS s 3"));
    let entries = arr(&r[0]);
    assert_eq!(bulk(&entries[0]), "s");
    assert_eq!(ids(&entries[1]), ["4-0"]);
    let r = arr(&run(&e, "XREAD COUNT 1 STREAMS s -"));
    assert_eq!(ids(&arr(&r[0])[1]), ["1-0"]);
    // `$`: only what comes later; nothing here.
    assert!(is_nil(&run(&e, "XREAD STREAMS s $")));
    assert_syntax(&run(&e, "XREAD BOGUS 1 STREAMS s 0"));
    assert_syntax(&run(&e, "XREAD STREAMS s t 0"));
    assert_err(&run(&e, "XREAD STREAMS s bad"), "ERR");

    assert_eq!(int(&run(&e, "XDEL s 1")), 1);
    assert_err(&run(&e, "XDEL s bad"), "ERR");
    run(&e, "XGROUP CREATE s g 0");
    run(&e, "XREADGROUP GROUP g c STREAMS s >");
    assert_eq!(int(&run(&e, "XACK s g 2 3-0")), 2);
    assert_err(&run(&e, "XACK s g bad"), "ERR");
}

#[test]
fn xreadgroup_options() {
    let e = stream();
    run(&e, "XGROUP CREATE s g 0");
    assert_syntax(&run(&e, "XREADGROUP NOTGROUP g c STREAMS s >"));
    assert_syntax(&run(&e, "XREADGROUP GROUP g c BOGUS 1 STREAMS s >"));
    assert_syntax(&run(&e, "XREADGROUP GROUP g c STREAMS s t >"));
    assert_err(&run(&e, "XREADGROUP GROUP g c STREAMS s bad"), "ERR");
    let r = arr(&run(
        &e,
        "XREADGROUP GROUP g c BLOCK 10 COUNT 2 STREAMS s >",
    ));
    assert_eq!(ids(&arr(&r[0])[1]), ["1-0", "2-0"]);
    // An explicit ID reads the consumer's pending entries.
    let r = arr(&run(&e, "XREADGROUP GROUP g c STREAMS s 0"));
    assert_eq!(ids(&arr(&r[0])[1]), ["1-0", "2-0"]);
}

#[test]
fn xclaim_xautoclaim_options() {
    let e = stream();
    run(&e, "XGROUP CREATE s g 0");
    run(&e, "XREADGROUP GROUP g c1 COUNT 3 STREAMS s >");
    assert_eq!(err(&run(&e, "XCLAIM s g c2 0 bad")), BAD_ID);
    assert_syntax(&run(&e, "XCLAIM s g c2 0 1-0 IDLE"));
    assert_err(
        &run(&e, "XCLAIM s g c2 0 1-0 IDLE x"),
        "ERR Invalid IDLE option",
    );
    assert_err(
        &run(&e, "XCLAIM s g c2 0 1-0 TIME x"),
        "ERR Invalid TIME option",
    );
    assert_err(
        &run(&e, "XCLAIM s g c2 0 1-0 RETRYCOUNT -1"),
        "ERR Invalid RETRYCOUNT option",
    );
    assert_eq!(err(&run(&e, "XCLAIM s g c2 0 1-0 LASTID bad")), BAD_ID);
    assert_eq!(
        err(&run(&e, "XCLAIM s g c2 0 1-0 WHAT")),
        "ERR Unrecognized XCLAIM option 'WHAT'"
    );
    // Millisecond-only IDs, and LASTID moving the group forward.
    let r = run(
        &e,
        "XCLAIM s g c2 0 1 2 JUSTID RETRYCOUNT 3 LASTID 4-0 FORCE",
    );
    assert_eq!(strs(&r), ["1-0", "2-0"]);
    let groups = arr(&run(&e, "XINFO GROUPS s"));
    let g = strs_any(&groups[0]);
    let at = g.iter().position(|x| x == "last-delivered-id").unwrap();
    assert_eq!(g[at + 1], "4-0");

    assert_err(
        &run(&e, "XAUTOCLAIM s g c2 x 0"),
        "ERR Invalid min-idle-time",
    );
    assert_eq!(err(&run(&e, "XAUTOCLAIM s g c2 0 bad")), BAD_ID);
    assert_not_int(&run(&e, "XAUTOCLAIM s g c2 0 0 COUNT x"));
    assert_syntax(&run(&e, "XAUTOCLAIM s g c2 0 0 COUNT"));
    assert_syntax(&run(&e, "XAUTOCLAIM s g c2 0 0 BOGUS"));
    let r = arr(&run(&e, "XAUTOCLAIM s g c3 0 0 COUNT 1 JUSTID"));
    assert_eq!(strs(&r[1]), ["1-0"]);
}

/// Strings and integers of an array, as strings.
fn strs_any(r: &R) -> Vec<String> {
    arr(r)
        .iter()
        .map(|x| match x {
            R::Integer(n) => n.to_string(),
            R::BulkString(b) | R::SimpleString(b) => String::from_utf8_lossy(b).to_string(),
            other => format!("{other:?}"),
        })
        .collect()
}

#[test]
fn xsetid_xinfo_xgroup_xpending() {
    let e = stream();
    assert_eq!(err(&run(&e, "XSETID s bad")), BAD_ID);
    assert_syntax(&run(&e, "XSETID s 9-0 ENTRIESADDED"));
    assert_err(
        &run(&e, "XSETID s 9-0 ENTRIESADDED -1"),
        "ERR entries_added",
    );
    assert_eq!(err(&run(&e, "XSETID s 9-0 MAXDELETEDID bad")), BAD_ID);
    assert_syntax(&run(&e, "XSETID s 9-0 BOGUS 1"));
    assert_ok(&run(&e, "XSETID s 9-0 ENTRIESADDED 10 MAXDELETEDID 0-1"));

    let help = strs(&run(&e, "XINFO HELP"));
    assert!(help[0].starts_with("XINFO <subcommand>"));
    assert_eq!(help.len(), 4);
    let full = strs_any(&run(&e, "XINFO STREAM s FULL"));
    assert!(full.contains(&"entries".to_string()), "{full:?}");
    let full = strs_any(&run(&e, "XINFO STREAM s FULL COUNT -1"));
    assert!(full.contains(&"length".to_string()));
    assert_not_int(&run(&e, "XINFO STREAM s FULL COUNT x"));
    assert_syntax(&run(&e, "XINFO STREAM s PARTIAL"));
    assert_arity(&run(&e, "XINFO STREAM"), "xinfo|stream");
    assert_arity(&run(&e, "XINFO GROUPS s x"), "xinfo|groups");
    assert_eq!(
        err(&run(&e, "XINFO BOGUS s")),
        "ERR unknown subcommand 'BOGUS'. Try XINFO HELP."
    );

    let help = strs(&run(&e, "XGROUP HELP"));
    assert!(help[0].starts_with("XGROUP <subcommand>"));
    assert_arity(&run(&e, "XGROUP CREATE s"), "xgroup|create");
    assert_eq!(err(&run(&e, "XGROUP CREATE s g bad")), BAD_ID);
    assert_ok(&run(&e, "XGROUP CREATE new g 0 MKSTREAM ENTRIESREAD 0"));
    assert_eq!(int(&run(&e, "XLEN new")), 0);
    assert_ok(&run(&e, "XGROUP SETID new g 0 ENTRIESREAD -1"));
    assert_eq!(
        err(&run(&e, "XGROUP SETID new g 0 ENTRIESREAD -5")),
        "ERR value for ENTRIESREAD must be positive or -1"
    );
    assert_not_int(&run(&e, "XGROUP SETID new g 0 ENTRIESREAD x"));
    assert_syntax(&run(&e, "XGROUP SETID new g 0 MKSTREAM"));
    assert_arity(
        &run(&e, "XGROUP CREATECONSUMER new g"),
        "xgroup|createconsumer",
    );
    assert_arity(&run(&e, "XGROUP DESTROY new"), "xgroup|destroy");
    assert_eq!(int(&run(&e, "XGROUP DESTROY new g")), 1);
    assert_eq!(
        err(&run(&e, "XGROUP BOGUS s")),
        "ERR unknown subcommand 'BOGUS'. Try XGROUP HELP."
    );

    run(&e, "XGROUP CREATE s g 0");
    run(&e, "XREADGROUP GROUP g c COUNT 2 STREAMS s >");
    assert_not_int(&run(&e, "XPENDING s g IDLE x - + 10"));
    assert_syntax(&run(&e, "XPENDING s g IDLE"));
    assert_syntax(&run(&e, "XPENDING s g - +"));
    assert_eq!(err(&run(&e, "XPENDING s g bad + 10")), BAD_ID);
    assert_eq!(err(&run(&e, "XPENDING s g - bad 10")), BAD_ID);
    assert_not_int(&run(&e, "XPENDING s g - + x"));
    let r = arr(&run(&e, "XPENDING s g IDLE 0 - + 10 c"));
    assert_eq!(r.len(), 2);
    assert_eq!(bulk(&arr(&r[0])[0]), "1-0");
}
