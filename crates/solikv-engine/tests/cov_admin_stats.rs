//! `SLOWLOG`, `LATENCY`, `MONITOR` feeds and throughput sampling.

mod cov_util;

use bytes::Bytes;
use cov_util::*;
use solikv_engine::stats::Stats;
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[test]
fn slowlog_records_session_commands() {
    let e = engine();
    let mut s = e.new_session("192.0.2.7:4242".into(), "127.0.0.1:6379".into());
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "SETNAME", "worker"]));
    assert_ok(&run(&e, &["CONFIG", "SET", "slowlog-log-slower-than", "0"]));
    assert_ok(&run(&e, &["SLOWLOG", "RESET"]));
    assert_eq!(int(&run(&e, &["SLOWLOG", "LEN"])), 0);

    assert_ok(&run_s(&e, &mut s, &["SET", "k", "v"]));
    let mut many = vec!["RPUSH", "list"];
    let items: Vec<String> = (0..39).map(|i| i.to_string()).collect();
    many.extend(items.iter().map(|s| s.as_str()));
    assert_eq!(int(&run_s(&e, &mut s, &many)), 39);
    // Secrets are redacted.
    assert_ok(&run_s(
        &e,
        &mut s,
        &["ACL", "SETUSER", "u1", "on", ">topsecret"],
    ));

    let log = run(&e, &["SLOWLOG", "GET", "-1"]);
    let entries = arr(&log);
    // Newest first; SETNAME ran before the threshold was lowered, and
    // commands run outside a connection are not logged.
    assert_eq!(entries.len(), 3, "{log:?}");
    let e0 = arr(&entries[0]);
    assert_eq!(
        strings(&e0[3]),
        ["acl", "SETUSER", "u1", "on", "(redacted)"]
    );
    assert_eq!(text(&e0[4]), "192.0.2.7:4242");
    assert_eq!(text(&e0[5]), "worker");
    let rpush = strings(&arr(&entries[1])[3]);
    assert_eq!(rpush.len(), 32);
    assert_eq!(rpush[0], "rpush");
    assert_eq!(rpush[31], "... (10 more arguments)");
    assert_eq!(strings(&arr(&entries[2])[3]), ["set", "k", "v"]);
    assert!(int(&arr(&entries[0])[0]) > int(&arr(&entries[2])[0]));

    assert_eq!(arr(&run(&e, &["SLOWLOG", "GET", "1"])).len(), 1);
    assert_eq!(arr(&run(&e, &["SLOWLOG", "GET"])).len(), 3);
    assert!(err(&run(&e, &["SLOWLOG", "GET", "-2"])).contains("greater than or equal to -1"));
    assert!(err(&run(&e, &["SLOWLOG", "GET", "x"])).contains("greater than or equal to -1"));

    // The log keeps `slowlog-max-len` entries.
    assert_ok(&run(&e, &["CONFIG", "SET", "slowlog-max-len", "2"]));
    run_s(&e, &mut s, &["GET", "k"]);
    assert_eq!(int(&run(&e, &["SLOWLOG", "LEN"])), 2);
    // Disabled: nothing more is logged.
    assert_ok(&run(
        &e,
        &["CONFIG", "SET", "slowlog-log-slower-than", "-1"],
    ));
    assert_ok(&run(&e, &["SLOWLOG", "RESET"]));
    run_s(&e, &mut s, &["GET", "k"]);
    assert_eq!(int(&run(&e, &["SLOWLOG", "LEN"])), 0);
    assert!(!e.stats().is_slow(1_000_000_000));

    assert_eq!(arr(&run(&e, &["SLOWLOG", "HELP"])).len(), 4);
    assert!(err(&run(&e, &["SLOWLOG", "NOPE"])).contains("Try SLOWLOG HELP"));
}

#[test]
fn latency_monitor_events() {
    let s = Stats::default();
    let lat = |args: &[&str]| s.latency_command(&argv(args));
    assert!(text(&lat(&["DOCTOR"])).contains("Latency monitoring is disabled"));
    // Disabled: nothing recorded.
    s.maybe_latency("command", 500);
    assert!(arr(&lat(&["LATEST"])).is_empty());

    s.latency_threshold_ms.store(10, Ordering::Relaxed);
    assert!(text(&lat(&["DOCTOR"])).contains("no latency spike was observed"));
    s.maybe_latency("command", 5); // below the threshold
    assert!(arr(&lat(&["LATEST"])).is_empty());
    s.maybe_latency("command", 50);
    s.maybe_latency("command", 70);
    s.maybe_latency("fork", 20);

    let latest = lat(&["LATEST"]);
    assert_eq!(latest_len(&latest), 2);
    let cmd = arr(&latest)
        .iter()
        .find(|e| text(&arr(e)[0]) == "command")
        .unwrap();
    assert_eq!(int(&arr(cmd)[2]), 70);
    assert_eq!(int(&arr(cmd)[3]), 70);

    // Spikes in the same second share one history sample (the max).
    let hist = lat(&["HISTORY", "command"]);
    let samples = arr(&hist);
    assert!(!samples.is_empty() && samples.len() <= 2, "{hist:?}");
    assert_eq!(int(&arr(samples.last().unwrap())[1]), 70);
    assert!(arr(&lat(&["HISTORY", "nosuch"])).is_empty());
    assert!(err(&lat(&["HISTORY"])).contains("wrong number"));

    let doc = text(&lat(&["DOCTOR"]));
    assert!(doc.contains("I have observed latency spikes"), "{doc}");
    assert!(
        doc.contains("fork: 1 latency spikes (average 20ms, max 20ms)"),
        "{doc}"
    );

    assert_eq!(int(&lat(&["RESET", "fork", "nosuch"])), 1);
    assert_eq!(latest_len(&lat(&["LATEST"])), 1);
    assert_eq!(int(&lat(&["RESET"])), 1);
    assert!(arr(&lat(&["LATEST"])).is_empty());
    assert_eq!(arr(&lat(&["HELP"])).len(), 5);
    assert!(err(&lat(&["NOPE"])).contains("Try LATENCY HELP"));
}

fn latest_len(r: &solikv_core::CommandResponse) -> usize {
    arr(r).len()
}

#[test]
fn slow_session_commands_reach_the_latency_monitor() {
    let e = engine();
    e.set_debug_mode("yes").unwrap();
    let mut s = e.new_session("127.0.0.1:1".into(), "127.0.0.1:6379".into());
    assert_ok(&run(
        &e,
        &["CONFIG", "SET", "latency-monitor-threshold", "1"],
    ));
    assert_ok(&run_s(&e, &mut s, &["DEBUG", "SLEEP", "0.005"]));
    let latest = run(&e, &["LATENCY", "LATEST"]);
    let ev = &arr(&latest)[0];
    assert_eq!(text(&arr(ev)[0]), "command");
    assert!(int(&arr(ev)[2]) >= 1);
}

#[test]
fn monitor_feed_shows_commands_with_secrets_hidden() {
    let s = Arc::new(Stats::default());
    // Nobody listening: nothing is formatted.
    s.feed_monitor(0, "1.2.3.4:5", "SET", &argv(&["k", "v"]));
    let mut feed = s.subscribe_monitor();
    assert!(s.monitoring());
    let weird = Bytes::from_static(b"a\"b\\\n\r\t\x07\x08\x01 z");
    s.feed_monitor(3, "1.2.3.4:5", "SET", &[Bytes::from("k"), weird]);
    s.feed_monitor(0, "1.2.3.4:5", "AUTH", &argv(&["pw"]));
    s.feed_monitor(0, "1.2.3.4:5", "CONFIG", &argv(&["GET", "x"]));
    s.feed_monitor(
        0,
        "1.2.3.4:5",
        "HELLO",
        &argv(&["3", "AUTH", "user", "pass"]),
    );
    let line = String::from_utf8(feed.rx.try_recv().unwrap().to_vec()).unwrap();
    assert!(line.starts_with('+'), "{line}");
    assert!(
        line.ends_with(" [3 1.2.3.4:5] \"set\" \"k\" \"a\\\"b\\\\\\n\\r\\t\\a\\b\\x01 z\"\r\n"),
        "{line}"
    );
    // AUTH and admin commands are not shown at all.
    let line = String::from_utf8(feed.rx.try_recv().unwrap().to_vec()).unwrap();
    assert!(
        line.ends_with("\"hello\" \"3\" \"AUTH\" \"(redacted)\" \"(redacted)\"\r\n"),
        "{line}"
    );
    assert!(feed.rx.try_recv().is_err());
    drop(feed);
    assert!(!s.monitoring());
}

#[test]
fn engine_feeds_monitors_from_sessions() {
    let e = engine();
    let mut feed = e.stats().subscribe_monitor();
    let mut s = e.new_session("127.0.0.1:777".into(), "127.0.0.1:6379".into());
    assert_ok(&run_s(&e, &mut s, &["SELECT", "1"]));
    assert_ok(&run_s(&e, &mut s, &["SET", "mk", "mv"]));
    let mut lines = Vec::new();
    while let Ok(l) = feed.rx.try_recv() {
        lines.push(String::from_utf8(l.to_vec()).unwrap());
    }
    assert!(
        lines
            .iter()
            .any(|l| l.ends_with("[1 127.0.0.1:777] \"set\" \"mk\" \"mv\"\r\n")),
        "{lines:?}"
    );
}

#[test]
fn redact_hides_migrate_and_config_secrets() {
    use solikv_engine::stats::redact;
    let shown = |name: &str, args: &[&str]| -> Vec<String> {
        redact(name, &argv(args))
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect()
    };
    assert_eq!(
        shown("MIGRATE", &["h", "1", "k", "0", "10", "AUTH", "pw"]),
        ["h", "1", "k", "0", "10", "AUTH", "(redacted)"]
    );
    assert_eq!(
        shown(
            "CONFIG",
            &["SET", "hz", "10", "requirepass", "x", "masterauth", "y"]
        ),
        [
            "SET",
            "hz",
            "10",
            "requirepass",
            "(redacted)",
            "masterauth",
            "(redacted)"
        ]
    );
    assert_eq!(
        shown("ACL", &["SETUSER", "u", "<old", "#abc", "!def", "~k"]),
        [
            "SETUSER",
            "u",
            "(redacted)",
            "(redacted)",
            "(redacted)",
            "~k"
        ]
    );
    // A trailing AUTH with no password: nothing past the end.
    assert_eq!(shown("HELLO", &["3", "AUTH"]), ["3", "AUTH"]);
    assert_eq!(shown("AUTH", &["a", "b"]), ["(redacted)", "(redacted)"]);
}

#[test]
fn throughput_samples_and_peak_memory() {
    let s = Stats::default();
    assert_eq!(s.ops_per_sec(), 0);
    s.sample(0, 1000);
    std::thread::sleep(std::time::Duration::from_millis(15));
    s.sample(300, 500);
    let ops = s.ops_per_sec();
    assert!(ops > 0 && ops <= 300 * 1000 / 15, "{ops}");
    assert_eq!(s.peak_memory(), 1000);
    for i in 0..20 {
        s.sample(300 + i, 2000);
    }
    assert_eq!(s.peak_memory(), 2000);

    // Counters reset.
    s.record_error("ERR boom");
    s.record_error("WRONGTYPE bad");
    assert_eq!(s.total_errors(), 2);
    let es = s.errorstats();
    assert!(es.contains("errorstat_ERR:count=1"), "{es}");
    assert!(es.contains("errorstat_WRONGTYPE:count=1"), "{es}");
    s.reset();
    assert_eq!(s.total_errors(), 0);
}
