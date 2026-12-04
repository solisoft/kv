//! `CONFIG`, `INFO`, `MEMORY` and `DEBUG`, driven through the engine.

mod cov_util;

use bytes::Bytes;
use cov_util::*;
use solikv_core::CommandResponse;
use std::sync::atomic::Ordering;

fn config_get(e: &solikv_engine::CommandEngine, name: &str) -> String {
    let r = run(e, &["CONFIG", "GET", name]);
    let items = strings(&r);
    assert_eq!(items.len(), 2, "{name}: {items:?}");
    assert_eq!(items[0], name);
    items[1].clone()
}

#[test]
fn config_get_matches_patterns_once_each() {
    let e = engine();
    assert!(err(&run(&e, &["CONFIG", "GET"])).contains("wrong number of arguments"));

    let r = strings(&run(&e, &["CONFIG", "GET", "maxmemory*"]));
    let names: Vec<&str> = r.iter().step_by(2).map(|s| s.as_str()).collect();
    assert_eq!(
        names,
        ["maxmemory", "maxmemory-policy", "maxmemory-samples"]
    );
    // A parameter named by two patterns is listed once.
    let r = strings(&run(&e, &["CONFIG", "GET", "hz", "h*", "HZ"]));
    assert_eq!(r, ["hz", "10"]);
    assert!(arr(&run(&e, &["CONFIG", "GET", "no-such-param"])).is_empty());

    // Values set from outside the engine are reported too, and cluster mode
    // shows in `INFO server`.
    e.set_static_config("cluster-enabled", "yes");
    assert_eq!(config_get(&e, "cluster-enabled"), "yes");
    let info = text(&run(&e, &["INFO", "server"]));
    assert!(info.contains("redis_mode:cluster"), "{info}");

    assert_eq!(config_get(&e, "enable-debug-command"), "no");
    e.set_debug_mode("local").unwrap();
    assert_eq!(config_get(&e, "enable-debug-command"), "local");
    assert!(e.set_debug_mode("sometimes").is_err());
    assert_eq!(config_get(&e, "appendfsync"), "everysec");
}

#[test]
fn config_set_applies_every_mutable_parameter() {
    let e = engine();
    let cases: &[(&str, &str, &str)] = &[
        ("notify-keyspace-events", "Kx", "Kx"),
        ("maxmemory-policy", "allkeys-lru", "allkeys-lru"),
        ("maxmemory-samples", "7", "7"),
        ("timeout", "30", "30"),
        ("maxclients", "50", "50"),
        ("slowlog-log-slower-than", "1234", "1234"),
        ("slowlog-max-len", "5", "5"),
        ("latency-monitor-threshold", "100", "100"),
        ("busy-reply-threshold", "777", "777"),
        ("tracking-table-max-keys", "10", "10"),
        ("hz", "20", "20"),
        ("save", "900 1 300 10", "900 1 300 10"),
        ("appendfsync", "always", "always"),
        ("auto-aof-rewrite-percentage", "50", "50"),
        ("auto-aof-rewrite-min-size", "32mb", "33554432"),
        ("min-replicas-max-lag", "20", "20"),
    ];
    for (name, value, shown) in cases {
        assert_ok(&run(&e, &["CONFIG", "SET", name, value]));
        assert_eq!(&config_get(&e, name), shown, "{name}");
    }
    // `lua-time-limit` is the old name of `busy-reply-threshold`.
    assert_ok(&run(&e, &["CONFIG", "SET", "lua-time-limit", "888"]));
    assert_eq!(config_get(&e, "busy-reply-threshold"), "888");
    assert_eq!(e.busy_threshold_ms(), 888);
    assert_eq!(e.idle_timeout(), 30);
    assert_eq!(e.maxclients(), 50);

    // Several at once, names case-insensitive.
    assert_ok(&run(
        &e,
        &["CONFIG", "SET", "MAXMEMORY", "1mb", "appendfsync", "no"],
    ));
    assert_eq!(config_get(&e, "maxmemory"), "1048576");
    assert_eq!(config_get(&e, "appendfsync"), "no");
    assert_ok(&run(&e, &["CONFIG", "SET", "maxmemory", "0"]));

    assert_ok(&run(
        &e,
        &[
            "CONFIG",
            "SET",
            "client-output-buffer-limit",
            "replica 100mb 50mb 30 pubsub 16mb 4mb 15",
        ],
    ));
    assert_eq!(
        config_get(&e, "client-output-buffer-limit"),
        "normal 0 0 0 slave 104857600 52428800 30 pubsub 16777216 4194304 15"
    );

    // `min-replicas-to-write` with no replica refuses writes.
    assert_ok(&run(&e, &["CONFIG", "SET", "min-replicas-to-write", "1"]));
    assert_eq!(config_get(&e, "min-replicas-to-write"), "1");
    let info = text(&run(&e, &["INFO", "replication"]));
    assert!(info.contains("min_slaves_good_slaves:0"), "{info}");
    assert!(err(&run(&e, &["SET", "k", "v"])).starts_with("NOREPLICAS"));
    assert_ok(&run(&e, &["CONFIG", "SET", "min-replicas-to-write", "0"]));
    assert_ok(&run(&e, &["SET", "k", "v"]));

    // `requirepass` is shown only as set or not, and sets the default
    // user's password.
    assert_eq!(config_get(&e, "requirepass"), "");
    assert_ok(&run(&e, &["CONFIG", "SET", "requirepass", "s3cret"]));
    assert_eq!(config_get(&e, "requirepass"), "********");
    assert!(!e.acl().default_auto_auth());
    assert!(e.acl().authenticate(None, b"s3cret").is_ok());
    assert!(e.acl().authenticate(None, b"wrong").is_err());
    assert_ok(&run(&e, &["CONFIG", "SET", "requirepass", ""]));
    assert_eq!(config_get(&e, "requirepass"), "");
    assert!(e.acl().default_auto_auth());
}

#[test]
fn config_set_rejects_bad_values_and_applies_nothing() {
    let e = engine();
    let bad: &[(&str, &str, &str)] = &[
        ("maxmemory", "lots", "couldn't be parsed into an integer"),
        ("maxmemory-policy", "random", "must be one of the following"),
        ("maxmemory-samples", "0", "out of range"),
        ("maxmemory-samples", "65", "out of range"),
        ("hz", "501", "out of range"),
        ("timeout", "-1", "out of range"),
        ("slowlog-log-slower-than", "-2", "out of range"),
        ("tracking-table-max-keys", "x", "out of range"),
        ("save", "900", "Invalid save parameters"),
        ("save", "a b", "Invalid save parameters"),
        ("appendonly", "maybe", "must be 'yes' or 'no'"),
        ("appendfsync", "sometimes", "always, everysec, no"),
        (
            "client-output-buffer-limit",
            "normal 1 2",
            "Wrong number of arguments",
        ),
        (
            "client-output-buffer-limit",
            "bogus 1 2 3",
            "Invalid client class",
        ),
        ("client-output-buffer-limit", "normal 1 2 x", "soft_seconds"),
        (
            "client-output-buffer-limit",
            "normal 1 lots 3",
            "soft_seconds",
        ),
        ("auto-aof-rewrite-min-size", "big", "couldn't be parsed"),
        ("min-replicas-to-write", "-1", "out of range"),
    ];
    for (name, value, msg) in bad {
        let r = run(&e, &["CONFIG", "SET", name, value]);
        let m = err(&r);
        assert!(m.contains(msg), "{name} {value}: {m}");
        assert!(m.contains(name), "{name}: {m}");
    }
    // A bad pair anywhere refuses the whole command.
    let r = run(&e, &["CONFIG", "SET", "hz", "40", "maxmemory", "lots"]);
    assert!(r.is_error());
    assert_eq!(config_get(&e, "hz"), "10");

    let m = err(&run(&e, &["CONFIG", "SET", "databases", "4"]));
    assert!(m.contains("can't set immutable config"), "{m}");
    let m = err(&run(&e, &["CONFIG", "SET", "no-such", "1"]));
    assert!(m.contains("Unknown option"), "{m}");
    assert!(err(&run(&e, &["CONFIG", "SET", "hz"])).contains("wrong number"));
    assert!(err(&run(&e, &["CONFIG", "SET", "hz", "1", "maxclients"])).contains("wrong number"));

    assert_eq!(arr(&run(&e, &["CONFIG", "HELP"])).len(), 5);
    assert!(err(&run(&e, &["CONFIG", "BOGUS"])).contains("Try CONFIG HELP"));
    assert_ok(&run(&e, &["CONFIG", "RESETSTAT"]));
}

#[test]
fn config_set_appendonly_turns_the_log_on_and_off() {
    let dir = TempDir::new("aof");
    let e = engine_in(&dir);
    assert_ok(&run(&e, &["SET", "before", "1"]));
    assert_ok(&run(&e, &["CONFIG", "SET", "appendonly", "yes"]));
    assert_eq!(config_get(&e, "appendonly"), "yes");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while e
        .persistence()
        .stats
        .aof_rewrite_in_progress
        .load(Ordering::Acquire)
    {
        assert!(std::time::Instant::now() < deadline, "rewrite never ended");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_ok(&run(&e, &["SET", "during", "2"]));
    assert!(dir.path().join("appendonlydir").exists());
    assert_ok(&run(&e, &["CONFIG", "SET", "appendonly", "no"]));
    assert_eq!(config_get(&e, "appendonly"), "no");
    assert_eq!(text(&run(&e, &["GET", "during"])), "2");
}

#[test]
fn config_rewrite_keeps_the_file_and_updates_values() {
    let e = engine();
    assert!(err(&run(&e, &["CONFIG", "REWRITE"])).contains("without a config file"));

    let dir = TempDir::new("conf");
    let path = dir.path().join("solikv.conf");
    std::fs::write(
        &path,
        "# my settings\nport 6379\nhz 10\nrequirepass hunter2\n\nhz 15\nnotify-keyspace-events KEA\n",
    )
    .unwrap();
    e.set_config_file(Some(path.clone()));
    assert_eq!(e.config_file(), Some(path.clone()));
    assert_ok(&run(
        &e,
        &[
            "CONFIG",
            "SET",
            "hz",
            "25",
            "maxmemory-policy",
            "allkeys-lfu",
            "client-output-buffer-limit",
            "normal 1mb 1mb 5",
        ],
    ));
    assert_ok(&run(&e, &["CONFIG", "REWRITE"]));
    let out = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = out.lines().collect();
    // Comments, immutable and secret lines kept; a repeated directive
    // written once with the runtime value; an empty value quoted.
    assert_eq!(
        &lines[..4],
        ["# my settings", "port 6379", "hz 25", "requirepass hunter2"]
    );
    assert_eq!(lines.iter().filter(|l| l.starts_with("hz ")).count(), 1);
    assert!(lines.contains(&"notify-keyspace-events \"\""), "{out}");
    // Changed parameters absent from the file are appended.
    let gen = lines
        .iter()
        .position(|l| *l == "# Generated by CONFIG REWRITE")
        .expect(&out);
    assert!(
        lines[gen..].contains(&"maxmemory-policy allkeys-lfu"),
        "{out}"
    );
    assert!(
        lines[gen..].contains(
            &"client-output-buffer-limit \"normal 1048576 1048576 5 slave 268435456 67108864 60 pubsub 33554432 8388608 60\""
        ),
        "{out}"
    );

    // A config file that does not exist yet is created.
    let fresh = dir.path().join("new.conf");
    e.set_config_file(Some(fresh.clone()));
    assert_ok(&run(&e, &["CONFIG", "REWRITE"]));
    let out = std::fs::read_to_string(&fresh).unwrap();
    assert!(out.starts_with("# Generated by CONFIG REWRITE\n"), "{out}");
    assert!(out.contains("hz 25\n"), "{out}");
}

#[test]
fn info_sections_by_name() {
    let e = engine();
    assert_ok(&run(&e, &["SET", "k", "v"]));
    let all = text(&run(&e, &["INFO", "everything"]));
    for h in [
        "# Server",
        "# Clients",
        "# Memory",
        "# Persistence",
        "# Stats",
        "# Replication",
        "# CPU",
        "# Keyspace",
        "# Commandstats",
    ] {
        assert!(all.contains(h), "{h} missing from INFO everything");
    }
    let default = text(&run(&e, &["INFO"]));
    assert!(!default.contains("# Commandstats"));
    let one = text(&run(&e, &["INFO", "KEYSPACE"]));
    assert!(one.starts_with("# Keyspace"), "{one}");
    assert!(one.contains("db0:keys=1"), "{one}");
    assert!(!one.contains("# Server"));
}

#[test]
fn memory_usage_estimates_every_type() {
    let e = engine();
    assert_ok(&run(&e, &["SET", "s", "hello"]));
    run(&e, &["RPUSH", "l", "a", "bb"]);
    run(&e, &["HSET", "h", "f", "v"]);
    run(&e, &["SADD", "S", "m"]);
    run(&e, &["ZADD", "z", "1", "m"]);
    run(&e, &["XADD", "x", "*", "f", "v"]);
    run(&e, &["PFADD", "p", "a", "b"]);
    run(&e, &["BF.ADD", "b", "a"]);
    let usage = |k: &str| int(&run(&e, &["MEMORY", "USAGE", k]));
    // key + 64 bytes of overhead + the value (elements cost 32 each).
    assert_eq!(usage("s"), 1 + 64 + 5);
    assert_eq!(usage("l"), 1 + 64 + (1 + 32) + (2 + 32));
    assert_eq!(usage("h"), 1 + 64 + (1 + 1 + 32));
    assert_eq!(usage("S"), 1 + 64 + (1 + 32));
    assert_eq!(usage("z"), 1 + 64 + 2 * (1 + 32));
    assert_eq!(usage("x"), 1 + 64 + 96);
    assert!(usage("p") > 65);
    assert!(usage("b") > 65);
    assert!(matches!(
        run(&e, &["MEMORY", "USAGE", "missing"]),
        CommandResponse::Nil
    ));

    // Sampling: SAMPLES 1 extrapolates the first element, 0 reads all.
    run(&e, &["RPUSH", "L", "a", "bbb", "cccccc"]);
    let samples = |n: &str| int(&run(&e, &["MEMORY", "USAGE", "L", "SAMPLES", n]));
    assert_eq!(samples("1"), 1 + 64 + 3 * 33);
    assert_eq!(samples("0"), 1 + 64 + 33 + 35 + 38);
    assert!(err(&run(&e, &["MEMORY", "USAGE", "L", "SAMPLES", "-1"])).contains("out of range"));
    assert!(err(&run(&e, &["MEMORY", "USAGE", "L", "BOGUS"])).contains("syntax"));
    assert!(err(&run(&e, &["MEMORY", "USAGE"])).contains("wrong number"));
}

#[test]
fn memory_subcommands() {
    let e = engine();
    run(&e, &["SET", "a", "1"]);
    run(&e, &["SET", "b", "2"]);
    let stats = run(&e, &["MEMORY", "STATS"]);
    assert_eq!(int(field(&stats, "keys.count")), 2);
    assert!(int(field(&stats, "peak.allocated")) >= int(field(&stats, "total.allocated")));
    assert!(text(field(&stats, "fragmentation")).parse::<f64>().is_ok());
    assert!(text(&run(&e, &["MEMORY", "DOCTOR"])).contains("memory issue"));
    assert!(text(&run(&e, &["MEMORY", "MALLOC-STATS"])).contains("not supported"));
    assert_ok(&run(&e, &["MEMORY", "PURGE"]));
    assert_eq!(arr(&run(&e, &["MEMORY", "HELP"])).len(), 6);
    assert!(err(&run(&e, &["MEMORY", "NOPE"])).contains("Try MEMORY HELP"));
}

#[test]
fn debug_is_gated_by_enable_debug_command() {
    let e = engine();
    let mut local = e.new_session("127.0.0.1:4000".into(), "127.0.0.1:6379".into());
    let mut v6 = e.new_session("[::1]:4000".into(), "[::1]:6379".into());
    let mut remote = e.new_session("10.1.2.3:4000".into(), "10.0.0.1:6379".into());
    let denied = |r: &CommandResponse| err(r).contains("DEBUG command not allowed");

    assert!(denied(&run_s(&e, &mut local, &["DEBUG", "SLEEP", "0"])));
    e.set_debug_mode("local").unwrap();
    assert_ok(&run_s(&e, &mut local, &["DEBUG", "SLEEP", "0"]));
    assert_ok(&run_s(&e, &mut v6, &["DEBUG", "SLEEP", "0"]));
    assert!(denied(&run_s(&e, &mut remote, &["DEBUG", "SLEEP", "0"])));
    e.set_debug_mode("yes").unwrap();
    assert_ok(&run_s(&e, &mut remote, &["DEBUG", "SLEEP", "0"]));
}

#[test]
fn debug_subcommands() {
    let e = engine();
    e.set_debug_mode("yes").unwrap();
    let mut s = e.new_session("10.0.0.2:1".into(), "10.0.0.1:6379".into());
    let t0 = std::time::Instant::now();
    assert_ok(&run_s(&e, &mut s, &["DEBUG", "SLEEP", "0.02"]));
    assert!(t0.elapsed() >= std::time::Duration::from_millis(20));
    assert_ok(&run_s(&e, &mut s, &["DEBUG", "SLEEP", "nonsense"]));

    assert_ok(&run_s(&e, &mut s, &["DEBUG", "SET-ACTIVE-EXPIRE", "0"]));
    assert_ok(&run_s(&e, &mut s, &["DEBUG", "SET-ACTIVE-EXPIRE", "1"]));
    assert!(err(&run_s(&e, &mut s, &["DEBUG", "SET-ACTIVE-EXPIRE", "2"])).contains("syntax"));

    assert!(err(&run_s(&e, &mut s, &["DEBUG", "OBJECT"])).contains("wrong number"));
    assert_eq!(
        err(&run_s(&e, &mut s, &["DEBUG", "OBJECT", "nokey"])),
        "ERR no such key"
    );
    // In the session's database.
    assert_ok(&run_s(&e, &mut s, &["SELECT", "2"]));
    assert_ok(&run_s(&e, &mut s, &["SET", "obj", "hello"]));
    let line = text(&run_s(&e, &mut s, &["DEBUG", "OBJECT", "obj"]));
    assert!(
        line.starts_with("Value at:0x0 refcount:1 encoding:"),
        "{line}"
    );
    assert!(line.contains("serializedlength:72"), "{line}");

    assert_ok(&run_s(&e, &mut s, &["DEBUG", "CHANGE-REPL-ID"]));
    for sub in ["JMAP", "SEGFAULT", "LOADAOF"] {
        let m = err(&run_s(&e, &mut s, &["DEBUG", sub]));
        assert!(m.contains("is not supported"), "{m}");
    }
    assert_eq!(arr(&run_s(&e, &mut s, &["DEBUG", "HELP"])).len(), 5);
    assert!(err(&run_s(&e, &mut s, &["DEBUG", "WHAT"])).contains("Try DEBUG HELP"));
}

#[test]
fn debug_reload_saves_and_loads_back_the_dataset() {
    let dir = TempDir::new("reload");
    let e = engine_in(&dir);
    e.set_debug_mode("yes").unwrap();
    let mut s = e.new_session("127.0.0.1:1".into(), "127.0.0.1:6379".into());
    assert_ok(&run_s(&e, &mut s, &["SET", "a", "1"]));
    run_s(&e, &mut s, &["RPUSH", "l", "x", "y"]);
    assert_ok(&run_s(&e, &mut s, &["SELECT", "3"]));
    assert_ok(&run_s(&e, &mut s, &["SET", "in3", "three"]));
    assert_ok(&run_s(&e, &mut s, &["DEBUG", "RELOAD"]));
    assert!(dir.path().join("dump.rdb").exists());
    assert_eq!(text(&run_s(&e, &mut s, &["GET", "in3"])), "three");
    assert_ok(&run_s(&e, &mut s, &["SELECT", "0"]));
    assert_eq!(text(&run_s(&e, &mut s, &["GET", "a"])), "1");
    assert_eq!(
        strings(&run_s(&e, &mut s, &["LRANGE", "l", "0", "-1"])),
        ["x", "y"]
    );

    // A snapshot that cannot be written fails the reload and keeps the data.
    let blocker = dir.path().join("file");
    std::fs::write(&blocker, "not a directory").unwrap();
    let e2 = solikv_engine::CommandEngine::new(
        std::sync::Arc::new(solikv_engine::ShardManager::new(2)),
        std::sync::Arc::new(solikv_pubsub::PubSubBroker::new()),
    )
    .with_rdb_path(blocker.join("sub"), "dump");
    e2.set_debug_mode("yes").unwrap();
    let mut s2 = e2.new_session("127.0.0.1:2".into(), "127.0.0.1:6379".into());
    e2.execute("SET", &[Bytes::from("k"), Bytes::from("v")]);
    let m = err(&run_s(&e2, &mut s2, &["DEBUG", "RELOAD"]));
    assert!(m.starts_with("ERR Error trying to save the DB"), "{m}");
    assert_eq!(text(&run_s(&e2, &mut s2, &["GET", "k"])), "v");
}
