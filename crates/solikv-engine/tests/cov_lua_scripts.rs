//! Scripting through the engine: the `redis.*` API, reply conversions,
//! script errors, `SCRIPT`/`FUNCTION KILL` and the busy gate, and the
//! function libraries (`FUNCTION LOAD/DELETE/DUMP/RESTORE`, `FCALL`).

mod cov_util;

use bytes::Bytes;
use cov_util::*;
use solikv_core::CommandResponse;
use solikv_engine::CommandEngine;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[track_caller]
fn fails(e: &CommandEngine, script: &str, msg: &str) {
    let r = eval(e, script, &[]);
    let m = err(&r);
    assert!(m.contains(msg), "{script}: {m}");
}

fn ints(e: &CommandEngine, script: &str) -> Vec<i64> {
    let r = eval(e, script, &[]);
    arr(&r).iter().map(int).collect()
}

fn load(e: &CommandEngine, code: &str) -> CommandResponse {
    e.execute(
        "FUNCTION",
        &[Bytes::from("LOAD"), Bytes::from(code.to_string())],
    )
}

fn load_replace(e: &CommandEngine, code: &str) -> CommandResponse {
    e.execute(
        "FUNCTION",
        &[
            Bytes::from("LOAD"),
            Bytes::from("REPLACE"),
            Bytes::from(code.to_string()),
        ],
    )
}

fn fcall(e: &CommandEngine, name: &str, args: &[&str]) -> CommandResponse {
    let mut v = vec![Bytes::from(name.to_string()), Bytes::from("0")];
    v.extend(argv(args));
    e.execute("FCALL", &v)
}

fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

// ---------------------------------------------------------------------------
// redis.* helpers
// ---------------------------------------------------------------------------

#[test]
fn redis_helpers() {
    let e = engine();
    assert_eq!(
        text(&eval(
            &e,
            "redis.log(redis.LOG_WARNING, 'warn', 1, 2.5, true) \
             redis.log(redis.LOG_DEBUG, 'debug') redis.log(redis.LOG_NOTICE, 'notice') \
             redis.log(redis.LOG_VERBOSE + 0.5, 'verbose') return 'logged'",
            &[]
        )),
        "logged"
    );
    fails(
        &e,
        "redis.log('x')",
        "First argument must be a number (log level).",
    );

    assert_eq!(
        ints(
            &e,
            "return {redis.replicate_commands() and 1 or 0, redis.breakpoint() and 1 or 0, \
             redis.debug('x') == nil and 1 or 0, redis.REDIS_VERSION_NUM, redis.REPL_SLAVE, \
             redis.LOG_VERBOSE, redis.REPL_AOF}"
        ),
        [1, 0, 1, 0x070200, 2, 1, 1]
    );
    assert_eq!(text(&eval(&e, "return redis.REDIS_VERSION", &[])), "7.2.0");
    assert_eq!(
        text(&eval(&e, "return redis.sha1hex('')", &[])),
        "da39a3ee5e6b4b0d3255bfef95601890afd80709"
    );
    assert_eq!(
        int(&eval(
            &e,
            "redis.set_repl(redis.REPL_ALL) redis.set_repl(redis.REPL_NONE) return 1",
            &[]
        )),
        1
    );
    fails(&e, "redis.set_repl(9)", "Invalid replication flags");

    // Status and error replies built by the script.
    assert_eq!(
        text(&eval(&e, "return redis.status_reply('FINE')", &[])),
        "FINE"
    );
    assert!(matches!(
        eval(&e, "return redis.status_reply('FINE')", &[]),
        CommandResponse::SimpleString(_)
    ));
    assert_eq!(
        err(&eval(&e, "return redis.error_reply('MYERR custom')", &[])),
        "MYERR custom"
    );
    assert_eq!(err(&eval(&e, "return {err='-DASH x'}", &[])), "DASH x");
}

#[test]
fn setresp_changes_how_replies_reach_the_script() {
    let e = engine();
    assert_eq!(
        ints(
            &e,
            "local a = redis.call('GET', 'nokey') \
             redis.setresp(3) local b = redis.call('GET', 'nokey') \
             redis.setresp(2) local c = redis.call('GET', 'nokey') \
             return {a == false and 1 or 0, b == nil and 1 or 0, c == false and 1 or 0}"
        ),
        [1, 1, 1]
    );
    fails(&e, "redis.setresp(4)", "RESP version must be 2 or 3.");
    // An OK status is a table with `ok`.
    assert_eq!(
        text(&eval(
            &e,
            "redis.setresp(3) return redis.call('SET', 'x', 'y').ok",
            &[]
        )),
        "OK"
    );
}

#[test]
fn redis_call_argument_errors() {
    let e = engine();
    fails(
        &e,
        "return redis.call()",
        "Please specify at least one argument for this redis lib call",
    );
    fails(
        &e,
        "return redis.call(1)",
        "Lua redis lib command arguments must be strings or integers",
    );
    fails(
        &e,
        "return redis.call('GET', {})",
        "Lua redis lib command arguments must be strings or integers",
    );
    fails(
        &e,
        "return redis.call('NOSUCH')",
        "Unknown Redis command called from script",
    );
    fails(
        &e,
        "return redis.call('CLIENT', 'ID')",
        "This Redis command is not allowed from script",
    );
    fails(
        &e,
        "return redis.call('GET')",
        "Wrong number of args calling Redis command from script",
    );
    // pcall hands the error back as a table.
    assert_eq!(
        text(&eval(&e, "return redis.pcall('NOSUCH').err", &[])),
        "ERR Unknown Redis command called from script"
    );
    // Read-only scripts cannot write.
    let r = e.execute(
        "EVAL_RO",
        &argv(&["return redis.call('SET', 'k', 'v')", "0"]),
    );
    assert!(err(&r).contains("Write commands are not allowed from read-only scripts"));
    fails(
        &e,
        "#!lua flags=no-writes\nreturn redis.call('SET', 'k', 'v')",
        "Write commands are not allowed from read-only scripts",
    );
}

#[test]
fn numbers_passed_to_redis_call_are_formatted_like_redis() {
    let e = engine();
    let r = eval(
        &e,
        "redis.call('SET', 'a', 1.5) redis.call('SET', 'b', 1e20) redis.call('SET', 'c', 0/0) \
         redis.call('SET', 'd', 1/0) redis.call('SET', 'f', -1/0) redis.call('SET', 'g', 7) \
         redis.call('SET', 'h', 2^53) \
         return redis.call('MGET', 'a', 'b', 'c', 'd', 'f', 'g', 'h')",
        &[],
    );
    let v = strings(&r);
    assert_eq!(v[0], "1.5");
    assert_eq!(v[1], "100000000000000000000");
    assert_eq!(v[2], "nan");
    assert_eq!(v[3], "inf");
    assert_eq!(v[4], "-inf");
    assert_eq!(v[5], "7");
    assert_eq!(v[6], "9007199254740992");
}

#[test]
fn script_return_values_become_replies() {
    let e = engine();
    assert!(matches!(
        eval(&e, "return {double=1.5}", &[]),
        CommandResponse::Double(d) if d == 1.5
    ));
    assert!(matches!(
        eval(&e, "return {double=2}", &[]),
        CommandResponse::Double(d) if d == 2.0
    ));
    match eval(&e, "return {map={a=1}}", &[]) {
        CommandResponse::Map(pairs) => {
            assert_eq!(pairs.len(), 1);
            assert_eq!(text(&pairs[0].0), "a");
            assert_eq!(int(&pairs[0].1), 1);
        }
        other => panic!("{other:?}"),
    }
    match eval(&e, "return {set={x=true}}", &[]) {
        CommandResponse::Set(items) => assert_eq!(strings(&CommandResponse::Array(items)), ["x"]),
        other => panic!("{other:?}"),
    }
    // An array stops at the first nil.
    assert_eq!(ints(&e, "return {1, 2, nil, 4}"), [1, 2]);
    assert_eq!(int(&eval(&e, "return true", &[])), 1);
    assert!(matches!(
        eval(&e, "return false", &[]),
        CommandResponse::Nil
    ));
    assert_eq!(int(&eval(&e, "return 3.7", &[])), 3);
    assert!(matches!(
        eval(&e, "return function() end", &[]),
        CommandResponse::Nil
    ));
}

#[test]
fn script_errors_and_the_sandbox() {
    let e = engine();
    fails(&e, "error({err='CUSTOM thing'})", "CUSTOM thing");
    assert_eq!(err(&eval(&e, "error({})", &[])), "ERR Unknown error");
    fails(&e, "error('boom')", "boom");
    fails(
        &e,
        "return undefined_name",
        "Script attempted to access nonexistent global variable 'undefined_name'",
    );
    fails(
        &e,
        "return _G[1]",
        "Script attempted to access nonexistent global variable",
    );
    fails(&e, "x = 1", "Attempt to modify a readonly table");
    fails(&e, "redis.foo = 1", "Attempt to modify a readonly table");
    fails(
        &e,
        "cjson.encode = nil",
        "Attempt to modify a readonly table",
    );
    fails(&e, "return (", "Error compiling script");

    // Shebangs.
    assert!(matches!(eval(&e, "#!lua", &[]), CommandResponse::Nil));
    fails(
        &e,
        "#!lua foo=bar\nreturn 1",
        "Unknown lua shebang option: foo=bar",
    );
    fails(
        &e,
        "#!lua flags=bogus\nreturn 1",
        "Unexpected flag in script shebang: bogus",
    );
    fails(&e, "#!python\nreturn 1", "Could not find engine 'python'");
    let (flags, body) = solikv_engine::lua::parse_script("#!lua").unwrap();
    assert!(flags.shebang && body.is_empty());
    assert!(solikv_engine::lua::parse_script(
        "#!lua flags=no-writes,allow-oom,allow-stale,no-cluster,allow-cross-slot-keys\nreturn 1"
    )
    .is_ok());
}

#[test]
fn many_distinct_scripts_on_one_thread() {
    let e = engine();
    // Past the per-VM cache of compiled scripts, which is then cleared.
    for i in 0..600 {
        assert_eq!(int(&eval(&e, &format!("return {i}"), &[])), i);
    }
    assert_eq!(int(&eval(&e, "return 5", &[])), 5);

    let c = solikv_engine::lua::ScriptCache::default();
    assert!(c.is_empty());
    let sha = c.load("return 1");
    assert!(!c.is_empty());
    assert_eq!(c.len(), 1);
    assert_eq!(c.get(&sha).as_deref(), Some("return 1"));
}

#[test]
fn a_script_over_its_memory_limit_fails_cleanly() {
    let shards = Arc::new(solikv_engine::ShardManager::new(2));
    let pubsub = Arc::new(solikv_pubsub::PubSubBroker::new());
    let e = Arc::new(CommandEngine::new(shards, pubsub).with_lua_memory_limit(1 << 20));
    e.init_self_ref(Arc::downgrade(&e));
    fails(
        &e,
        "local s = string.rep('x', 16 * 1024 * 1024) return #s",
        "memory",
    );
    // The next script still runs.
    assert_eq!(int(&eval(&e, "return 42", &[])), 42);
}

#[test]
fn acl_inside_scripts() {
    let e = engine();
    assert_ok(&run(
        &e,
        &[
            "ACL", "SETUSER", "r", "on", "nopass", "~app:*", "+@read", "+eval",
        ],
    ));
    let user = e.acl().user("r").unwrap();
    let as_r = |script: &str| e.execute_as(&user, "EVAL", &argv(&[script, "0"]));
    assert_eq!(
        int(&as_r(
            "return (redis.acl_check_cmd('GET', 'app:1') and 1 or 0) * 100 \
             + (redis.acl_check_cmd('SET', 'app:1', 'v') and 1 or 0) * 10 \
             + (redis.acl_check_cmd('GET', 'other') and 1 or 0)"
        )),
        100
    );
    assert_eq!(
        int(&eval(
            &e,
            "return redis.acl_check_cmd('SET', 'k', 'v') and 1 or 0",
            &[]
        )),
        1
    );
    assert!(err(&as_r("return redis.acl_check_cmd('NOSUCH')"))
        .contains("Invalid command passed to redis.acl_check_cmd()"));
    assert!(err(&as_r("return redis.acl_check_cmd()")).contains("Please specify at least one"));
    let m = err(&as_r("return redis.call('SET', 'app:1', 'v')"));
    assert_eq!(
        m,
        "NOPERM User r has no permissions to run the 'set' command"
    );
    let m = err(&as_r("return redis.call('GET', 'other')"));
    assert_eq!(m, "NOPERM No permissions to access a key");
    let log = run(&e, &["ACL", "LOG"]);
    assert!(arr(&log).iter().all(|x| text(field(x, "context")) == "lua"));
}

#[test]
fn monitors_see_what_scripts_run() {
    let e = engine();
    let mut feed = e.stats().subscribe_monitor();
    eval(&e, "return redis.call('SET', 'mk', '1')", &[]);
    let mut lines = Vec::new();
    while let Ok(l) = feed.rx.try_recv() {
        lines.push(String::from_utf8(l.to_vec()).unwrap());
    }
    assert!(
        lines
            .iter()
            .any(|l| l.ends_with("[0 lua] \"set\" \"mk\" \"1\"\r\n")),
        "{lines:?}"
    );
}

// ---------------------------------------------------------------------------
// Long-running scripts: KILL and the busy gate
// ---------------------------------------------------------------------------

#[test]
fn script_kill_and_the_busy_gate() {
    let e = engine();
    let e2 = e.clone();
    let runner =
        std::thread::spawn(move || eval(&e2, "local i = 0 while true do i = i + 1 end", &[]));
    wait_until("the script to start", || e.script_running());

    // Only SCRIPT KILL stops a script.
    let m = err(&run(&e, &["FUNCTION", "KILL"]));
    assert!(m.starts_with("BUSY Redis is busy running a script"), "{m}");
    let stats = run(&e, &["FUNCTION", "STATS"]);
    assert!(matches!(
        field(&stats, "running_script"),
        CommandResponse::Nil
    ));

    // Other commands wait for the script up to the threshold, then BUSY.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    e.set_busy_threshold_ms(e.script_state().elapsed_ms() + 40);
    let gate = rt.block_on(e.script_gate("GET", &argv(&["k"])));
    assert!(err(&gate.unwrap()).starts_with("BUSY Redis is busy running a script"));
    assert!(rt
        .block_on(e.script_gate("SCRIPT", &argv(&["KILL"])))
        .is_none());

    assert_ok(&run(&e, &["SCRIPT", "KILL"]));
    let r = runner.join().unwrap();
    assert!(
        err(&r).contains("Script killed by user with SCRIPT KILL"),
        "{r:?}"
    );
    assert!(!e.script_running());
    // With nothing running the gate opens at once.
    rt.block_on(e.script_state().wait_done(Duration::from_secs(5)));
    assert!(rt.block_on(e.script_gate("GET", &argv(&["k"]))).is_none());
    assert!(err(&run(&e, &["SCRIPT", "KILL"])).starts_with("NOTBUSY"));
}

#[test]
fn function_kill_stops_a_running_function() {
    let e = engine();
    assert_eq!(
        text(&load(
            &e,
            "#!lua name=spinlib\nredis.register_function('spin', function(keys, args) \
             local i = 0 while true do i = i + 1 end end)"
        )),
        "spinlib"
    );
    let e2 = e.clone();
    let runner = std::thread::spawn(move || fcall(&e2, "spin", &[]));
    wait_until("the function to start", || e.script_running());

    let m = err(&run(&e, &["SCRIPT", "KILL"]));
    assert!(
        m.starts_with("BUSY Redis is busy running a function"),
        "{m}"
    );
    let stats = run(&e, &["FUNCTION", "STATS"]);
    let running = field(&stats, "running_script");
    assert_eq!(text(field(running, "name")), "spin");
    assert!(int(field(running, "duration_ms")) >= 0);
    let (name, _) = e.script_state().describe();
    assert_eq!(name, "spin");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    e.set_busy_threshold_ms(0);
    let gate = rt.block_on(e.script_gate("GET", &argv(&["k"])));
    assert!(err(&gate.unwrap()).starts_with("BUSY Redis is busy running a function"));
    assert!(rt
        .block_on(e.script_gate("FUNCTION", &argv(&["STATS"])))
        .is_none());

    assert_ok(&run(&e, &["FUNCTION", "KILL"]));
    let r = runner.join().unwrap();
    assert!(
        err(&r).contains("Script killed by user with FUNCTION KILL"),
        "{r:?}"
    );
}

// ---------------------------------------------------------------------------
// Function libraries
// ---------------------------------------------------------------------------

#[test]
fn function_flags_and_descriptions_are_listed() {
    let e = engine();
    let code = "#!lua name=flagged\n\
        redis.register_function{function_name='f_all', callback=function(keys, args) return 1 end, \
          flags={'no-writes','allow-oom','allow-stale','no-cluster','allow-cross-slot-keys'}, \
          description='does all'}\n\
        redis.register_function('f_plain', function(keys, args) return args[1] end)";
    assert_eq!(text(&load(&e, code)), "flagged");
    assert_eq!(text(&fcall(&e, "f_plain", &["hello"])), "hello");
    assert_eq!(int(&e.execute("FCALL_RO", &argv(&["f_all", "0"]))), 1);
    let list = run(
        &e,
        &["FUNCTION", "LIST", "LIBRARYNAME", "flag*", "WITHCODE"],
    );
    let lib = &arr(&list)[0];
    assert_eq!(text(field(lib, "library_name")), "flagged");
    assert_eq!(text(field(lib, "library_code")), code);
    let fns = arr(field(lib, "functions"));
    let f_all = fns
        .iter()
        .find(|f| text(field(f, "name")) == "f_all")
        .unwrap();
    assert_eq!(text(field(f_all, "description")), "does all");
    assert_eq!(
        strings(field(f_all, "flags")),
        [
            "no-writes",
            "allow-oom",
            "allow-stale",
            "no-cluster",
            "allow-cross-slot-keys"
        ]
    );
    let f_plain = fns
        .iter()
        .find(|f| text(field(f, "name")) == "f_plain")
        .unwrap();
    assert!(matches!(
        field(f_plain, "description"),
        CommandResponse::Nil
    ));
    assert!(arr(field(f_plain, "flags")).is_empty());
    assert!(arr(&run(&e, &["FUNCTION", "LIST", "LIBRARYNAME", "zzz*"])).is_empty());
}

#[test]
fn function_registration_errors() {
    let e = engine();
    let lib = |body: &str| format!("#!lua name=bad\n{body}");
    let cases: &[(&str, &str)] = &[
        (
            "redis.register_function{[1]=function() end}",
            "named argument key given to redis.register_function is not a string",
        ),
        (
            "redis.register_function{function_name='x', callback=function() end, foo=1}",
            "unknown argument given to redis.register_function: foo",
        ),
        (
            "redis.register_function{callback=function() end}",
            "redis.register_function must get a function name argument",
        ),
        (
            "redis.register_function{function_name='x'}",
            "redis.register_function must get a callback argument",
        ),
        (
            "redis.register_function{function_name='x', callback=function() end, flags={'bogus'}}",
            "unknown flag given",
        ),
        (
            "redis.register_function(1)",
            "wrong number of arguments to redis.register_function",
        ),
        (
            "redis.register_function('a-b', function() end)",
            "Function names can only contain letters, numbers, or underscores",
        ),
        (
            "redis.register_function('d', function() end) redis.register_function('d', function() end)",
            "Function already exists in the library",
        ),
        (
            "redis.call('SET', 'a', 'b')",
            "redis.call can only be called inside a script invocation",
        ),
        ("this is not lua", "Error compiling function"),
        ("local x = 1", "No functions registered"),
    ];
    for (body, msg) in cases {
        let m = err(&load(&e, &lib(body)));
        assert!(m.contains(msg), "{body}: {m}");
    }
    let headers: &[(&str, &str)] = &[
        ("#!lua name=empty", "No functions registered"),
        ("#!js name=x\nreturn 1", "Engine 'js' not found"),
        (
            "#!lua name=x foo\nreturn 1",
            "Invalid metadata value given: foo",
        ),
        (
            "#!lua name=a-b\nreturn 1",
            "Library names can only contain letters",
        ),
        ("return 1", "Missing library metadata"),
    ];
    for (code, msg) in headers {
        let m = err(&load(&e, code));
        assert!(m.contains(msg), "{code}: {m}");
    }
    fails(
        &e,
        "redis.register_function('f', function() end)",
        "redis.register_function can only be called on FUNCTION LOAD command",
    );
    // Nothing was installed.
    assert!(arr(&run(&e, &["FUNCTION", "LIST"])).is_empty());
}

#[test]
fn function_load_that_never_ends_times_out() {
    let e = engine();
    let t0 = Instant::now();
    let m = err(&load(&e, "#!lua name=slow\nwhile true do end"));
    assert!(m.contains("FUNCTION LOAD timeout"), "{m}");
    assert!(t0.elapsed() < Duration::from_secs(15));
}

#[test]
fn function_libraries_install_replace_and_restore() {
    let e = engine();
    let lib1 = "#!lua name=lib1\nredis.register_function('f1', function() return 'one' end)";
    let lib1b = "#!lua name=lib1\nredis.register_function('f1b', function() return 'oneb' end)";
    let lib2 = "#!lua name=lib2\nredis.register_function('f1', function() return 'two' end)";
    assert_eq!(text(&load(&e, lib1)), "lib1");
    assert_eq!(err(&load(&e, lib2)), "ERR Function f1 already exists");
    assert_eq!(err(&load(&e, lib1)), "ERR Library 'lib1' already exists");
    assert_eq!(text(&load_replace(&e, lib1b)), "lib1");
    assert_eq!(text(&fcall(&e, "f1b", &[])), "oneb");
    assert!(err(&fcall(&e, "f1", &[])).contains("Function not found"));
    assert_eq!(
        err(&run(&e, &["FUNCTION", "DELETE", "nosuch"])),
        "ERR Library not found"
    );

    let dump = bulk(&run(&e, &["FUNCTION", "DUMP"]));
    let restore = |policy: Option<&str>| {
        let mut v = vec![Bytes::from("RESTORE"), Bytes::from(dump.clone())];
        if let Some(p) = policy {
            v.push(Bytes::from(p.to_string()));
        }
        e.execute("FUNCTION", &v)
    };
    // APPEND (the default) refuses a library that exists; REPLACE swaps it.
    assert_eq!(err(&restore(None)), "ERR Library lib1 already exists");
    assert_ok(&restore(Some("REPLACE")));
    assert_eq!(text(&fcall(&e, "f1b", &[])), "oneb");

    // A function of the dump now in another library.
    assert_ok(&run(&e, &["FUNCTION", "DELETE", "lib1"]));
    let other = "#!lua name=libx\nredis.register_function('f1b', function() return 'x' end)";
    assert_eq!(text(&load(&e, other)), "libx");
    assert_eq!(
        err(&restore(Some("APPEND"))),
        "ERR Function f1b already exists"
    );
    assert_eq!(
        err(&restore(Some("REPLACE"))),
        "ERR Function f1b already exists"
    );
    // FLUSH drops what was there first.
    assert_ok(&restore(Some("FLUSH")));
    let list = run(&e, &["FUNCTION", "LIST"]);
    assert_eq!(arr(&list).len(), 1);
    assert_eq!(text(field(&arr(&list)[0], "library_name")), "lib1");
    assert_eq!(text(&fcall(&e, "f1b", &[])), "oneb");

    assert!(err(&restore(Some("MERGE"))).contains("Wrong restore policy"));
    let bad =
        |payload: Vec<u8>| e.execute("FUNCTION", &[Bytes::from("RESTORE"), Bytes::from(payload)]);
    assert_eq!(
        err(&bad(b"x".to_vec())),
        "ERR payload version or checksum are wrong"
    );
    let mut corrupt = dump.clone();
    *corrupt.last_mut().unwrap() ^= 0xff;
    assert_eq!(
        err(&bad(corrupt)),
        "ERR payload version or checksum are wrong"
    );
    assert!(err(&e.execute("FUNCTION", &argv(&["RESTORE"]))).contains("wrong number"));
}
