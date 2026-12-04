//! `ACL`: rules, selectors, checks, the log, `DRYRUN` and the ACL file,
//! driven through the engine with connections running as ACL users.

mod cov_util;

use cov_util::*;
use solikv_core::CommandResponse;
use solikv_engine::acl::AuthFailure;
use solikv_engine::{CommandEngine, Session};

fn sha256_hex(s: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(s.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A connection authenticated as `user`.
fn session_as(e: &CommandEngine, user: &str) -> Session {
    let mut s = e.new_session("127.0.0.1:5000".into(), "127.0.0.1:6379".into());
    s.set_user(e.acl().user(user).unwrap(), e.acl().version());
    s
}

fn setuser(e: &CommandEngine, rules: &[&str]) -> CommandResponse {
    let mut v = vec!["ACL", "SETUSER"];
    v.extend_from_slice(rules);
    run(e, &v)
}

#[test]
fn setuser_rules_show_in_getuser_and_list() {
    let e = engine();
    let h3 = sha256_hex("pw3");
    let hash_rule = format!("#{h3}");
    assert_ok(&setuser(
        &e,
        &[
            "alice",
            "on",
            ">pw1",
            ">pw2",
            "<pw2",
            &hash_rule,
            "~app:*",
            "%R~ro:*",
            "%W~wo:*",
            "&news:*",
            "+@read",
            "-get",
            "+client|setname",
            "+publish",
            "(~sel:*",
            "+set)",
            "sanitize-payload",
        ],
    ));
    let u = run(&e, &["ACL", "GETUSER", "alice"]);
    assert_eq!(strings(field(&u, "flags")), ["on", "sanitize-payload"]);
    let pws = strings(field(&u, "passwords"));
    assert_eq!(pws, [sha256_hex("pw1"), h3.clone()]);
    assert_eq!(text(field(&u, "keys")), "~app:* %R~ro:* %W~wo:*");
    assert_eq!(text(field(&u, "channels")), "&news:*");
    let cmds = text(field(&u, "commands"));
    assert!(cmds.starts_with("-@all +@read -get"), "{cmds}");
    assert!(cmds.contains("+client|setname"), "{cmds}");
    assert!(cmds.contains("+publish"), "{cmds}");
    let sels = arr(field(&u, "selectors"));
    assert_eq!(sels.len(), 1);
    assert_eq!(text(field(&sels[0], "keys")), "~sel:*");
    assert_eq!(text(field(&sels[0], "commands")), "-@all +set");
    assert_eq!(text(field(&sels[0], "channels")), "");

    let list = strings(&run(&e, &["ACL", "LIST"]));
    let alice = list.iter().find(|l| l.starts_with("user alice ")).unwrap();
    assert!(alice.contains(&format!("#{h3}")), "{alice}");
    assert!(alice.contains("%R~ro:* %W~wo:*"), "{alice}");
    assert!(
        alice.ends_with("(~sel:* resetchannels -@all +set)"),
        "{alice}"
    );
    assert_eq!(strings(&run(&e, &["ACL", "USERS"])), ["alice", "default"]);

    // Removing by hash, then the reset rules.
    assert_ok(&setuser(&e, &["alice", &format!("!{h3}")]));
    let u = run(&e, &["ACL", "GETUSER", "alice"]);
    assert_eq!(strings(field(&u, "passwords")), [sha256_hex("pw1")]);
    assert_ok(&setuser(
        &e,
        &[
            "alice",
            "resetpass",
            "resetkeys",
            "resetchannels",
            "clearselectors",
            "off",
        ],
    ));
    let u = run(&e, &["ACL", "GETUSER", "alice"]);
    assert_eq!(strings(field(&u, "flags")), ["off", "sanitize-payload"]);
    assert!(arr(field(&u, "passwords")).is_empty());
    assert_eq!(text(field(&u, "keys")), "");
    assert_eq!(text(field(&u, "channels")), "");
    assert!(arr(field(&u, "selectors")).is_empty());
    let alice = strings(&run(&e, &["ACL", "LIST"]))
        .into_iter()
        .find(|l| l.starts_with("user alice "))
        .unwrap();
    assert!(alice.contains("resetkeys resetchannels"), "{alice}");

    assert_ok(&setuser(
        &e,
        &[
            "alice",
            "on",
            "nopass",
            "allkeys",
            "allchannels",
            "allcommands",
        ],
    ));
    assert!(e.acl().user("alice").unwrap().unrestricted());
    let u = run(&e, &["ACL", "GETUSER", "alice"]);
    assert_eq!(
        strings(field(&u, "flags")),
        ["on", "nopass", "sanitize-payload"]
    );
    assert_eq!(text(field(&u, "channels")), "&*");
    assert_ok(&setuser(&e, &["alice", "nocommands"]));
    assert!(!e.acl().user("alice").unwrap().unrestricted());
    assert_ok(&setuser(&e, &["alice", "reset"]));
    let u = run(&e, &["ACL", "GETUSER", "alice"]);
    assert_eq!(strings(field(&u, "flags")), ["off", "sanitize-payload"]);
    assert_eq!(text(field(&u, "commands")), "-@all");
}

#[test]
fn setuser_rejects_bad_rules() {
    let e = engine();
    let cases: &[(&str, &str)] = &[
        ("<nope", "no such password"),
        ("#abc", "password hash must be exactly 64"),
        ("!XYZ", "password hash must be exactly 64"),
        ("%X~k", "Syntax error"),
        ("%~k", "Syntax error"),
        ("%Rk", "Syntax error"),
        ("+nosuchcmd", "Unknown command"),
        ("-nosuchcmd", "Unknown command"),
        ("+nosuchcmd|x", "Unknown command"),
        ("+@nosuchcat", "Unknown command category"),
        ("bogus", "Syntax error"),
        ("(on)", "Syntax error in selector: 'on'"),
        (
            "(~a",
            "Unmatched parenthesis in acl selector starting at '(~a'",
        ),
    ];
    for (rule, msg) in cases {
        let m = err(&setuser(&e, &["bob", rule]));
        assert!(m.contains(msg), "{rule}: {m}");
    }
    // Nothing was created by the failed commands.
    assert!(matches!(
        run(&e, &["ACL", "GETUSER", "bob"]),
        CommandResponse::Nil
    ));
    assert!(err(&run(&e, &["ACL", "SETUSER"])).contains("wrong number"));
    assert!(err(&run(&e, &["ACL", "GETUSER"])).contains("wrong number"));
}

#[test]
fn restricted_connections_are_checked_and_logged() {
    let e = engine();
    assert_ok(&setuser(
        &e,
        &[
            "alice",
            "on",
            "nopass",
            "~app:*",
            "%R~ro:*",
            "%W~wo:*",
            "&news:*",
            "+@read",
            "+client|setname",
            "+publish",
            "+subscribe",
            "+psubscribe",
            "+multi",
            "+exec",
            "(~sel:*",
            "+set)",
        ],
    ));
    run(&e, &["SET", "app:1", "one"]);
    let mut s = session_as(&e, "alice");
    let noperm = |r: &CommandResponse| err(r).starts_with("NOPERM");

    assert_eq!(text(&run_s(&e, &mut s, &["GET", "app:1"])), "one");
    assert!(matches!(
        run_s(&e, &mut s, &["GET", "ro:1"]),
        CommandResponse::Nil
    ));
    // Command denied: the user's own message, as Redis words it.
    assert_eq!(
        err(&run_s(&e, &mut s, &["DEL", "app:1"])),
        "NOPERM User alice has no permissions to run the 'del' command"
    );
    assert_eq!(
        err(&run_s(&e, &mut s, &["GET", "other"])),
        "NOPERM No permissions to access a key"
    );
    // Write-only keys cannot be read; read-only ones not written.
    assert!(noperm(&run_s(&e, &mut s, &["GET", "wo:1"])));
    // A selector allows what the user itself does not.
    assert_ok(&run_s(&e, &mut s, &["SET", "sel:1", "v"]));
    assert!(noperm(&run_s(&e, &mut s, &["SET", "app:2", "v"])));
    // `+cmd|sub`.
    assert_ok(&run_s(&e, &mut s, &["CLIENT", "SETNAME", "al"]));
    assert_eq!(
        err(&run_s(&e, &mut s, &["CLIENT", "ID"])),
        "NOPERM User alice has no permissions to run the 'client|id' command"
    );
    // Channels.
    assert_eq!(int(&run_s(&e, &mut s, &["PUBLISH", "news:1", "hi"])), 0);
    assert_eq!(
        err(&run_s(&e, &mut s, &["PUBLISH", "sports", "hi"])),
        "NOPERM No permissions to access a channel"
    );
    assert!(e
        .acl_gate(&mut s, "SUBSCRIBE", &argv(&["news:a"]))
        .is_none());
    assert!(e.acl_gate(&mut s, "SUBSCRIBE", &argv(&["other"])).is_some());
    assert!(e
        .acl_gate(&mut s, "PSUBSCRIBE", &argv(&["news:*"]))
        .is_none());
    assert!(e
        .acl_gate(&mut s, "PSUBSCRIBE", &argv(&["news:a"]))
        .is_some());

    // The same denial twice is one log entry counted twice.
    run_s(&e, &mut s, &["GET", "other"]);
    let log = run(&e, &["ACL", "LOG"]);
    let entries = arr(&log);
    let key_entry = entries
        .iter()
        .find(|x| text(field(x, "reason")) == "key" && text(field(x, "object")) == "other")
        .unwrap();
    assert_eq!(int(field(key_entry, "count")), 2);
    assert_eq!(text(field(key_entry, "object")), "other");
    assert_eq!(text(field(key_entry, "username")), "alice");
    assert_eq!(text(field(key_entry, "context")), "toplevel");
    assert!(text(field(key_entry, "client-info")).contains("name=al"));
    assert!(entries
        .iter()
        .any(|x| text(field(x, "reason")) == "channel" && text(field(x, "object")) == "sports"));
    assert!(entries
        .iter()
        .any(|x| text(field(x, "reason")) == "command" && text(field(x, "object")) == "client|id"));
    assert_eq!(arr(&run(&e, &["ACL", "LOG", "1"])).len(), 1);
    assert!(err(&run(&e, &["ACL", "LOG", "x"])).contains("out of range"));

    // Inside MULTI: logged with that context, and EXEC fails.
    assert_ok(&run(&e, &["ACL", "LOG", "RESET"]));
    assert!(arr(&run(&e, &["ACL", "LOG"])).is_empty());
    assert_ok(&run_s(&e, &mut s, &["MULTI"]));
    assert!(noperm(&run_s(&e, &mut s, &["GET", "other"])));
    assert!(err(&run_s(&e, &mut s, &["EXEC"])).starts_with("EXECABORT"));
    let log = run(&e, &["ACL", "LOG"]);
    assert_eq!(text(field(&arr(&log)[0], "context")), "multi");

    // Rejections count in INFO commandstats and errorstats.
    let stats = text(&run(&e, &["INFO", "commandstats"]));
    assert!(stats.contains("cmdstat_del:calls=0,"), "{stats}");
    assert!(stats.contains("rejected_calls=1"), "{stats}");
    let errs = text(&run(&e, &["INFO", "errorstats"]));
    assert!(errs.contains("errorstat_NOPERM:count="), "{errs}");
    assert!(e
        .stats()
        .command_totals()
        .iter()
        .any(|t| t.0 == "DEL" && t.3 == 1));
}

#[test]
fn auth_failures_are_logged_and_users_authenticate() {
    let e = engine();
    assert_ok(&setuser(&e, &["carol", "on", ">secret", "~*", "+@all"]));
    assert!(matches!(
        e.acl().authenticate(None, b"anything"),
        Err(AuthFailure::NoPassword)
    ));
    assert!(e.acl().authenticate(Some(b"carol"), b"secret").is_ok());
    assert!(matches!(
        e.acl().authenticate(Some(b"carol"), b"nope"),
        Err(AuthFailure::Wrong)
    ));
    assert!(matches!(
        e.acl().authenticate(Some(b"ghost"), b"x"),
        Err(AuthFailure::Wrong)
    ));
    e.acl().log_auth_failure("carol", "id=1".into());
    e.acl().log_auth_failure("carol", "id=2".into());
    let log = run(&e, &["ACL", "LOG"]);
    let entry = &arr(&log)[0];
    assert_eq!(text(field(entry, "reason")), "auth");
    assert_eq!(text(field(entry, "object")), "AUTH");
    assert_eq!(int(field(entry, "count")), 2);
    assert!(text(field(entry, "age-seconds")).parse::<f64>().is_ok());
}

#[test]
fn dryrun_reports_what_would_be_denied() {
    let e = engine();
    assert_ok(&setuser(
        &e,
        &["dan", "on", "nopass", "~k*", "&ch", "+get", "+publish"],
    ));
    assert_ok(&run(&e, &["ACL", "DRYRUN", "dan", "get", "k1"]));
    assert_eq!(
        text(&run(&e, &["ACL", "DRYRUN", "dan", "set", "k1", "v"])),
        "User dan has no permissions to run the 'set' command"
    );
    assert_eq!(
        text(&run(&e, &["ACL", "DRYRUN", "dan", "get", "zz"])),
        "User dan has no permissions to access the 'zz' key"
    );
    assert_eq!(
        text(&run(&e, &["ACL", "DRYRUN", "dan", "publish", "other", "m"])),
        "User dan has no permissions to access the 'other' channel"
    );
    assert_eq!(
        err(&run(&e, &["ACL", "DRYRUN", "nobody", "get", "k"])),
        "ERR User 'nobody' not found"
    );
    assert_eq!(
        err(&run(&e, &["ACL", "DRYRUN", "dan", "nosuch", "k"])),
        "ERR Command 'nosuch' not found"
    );
    assert!(err(&run(&e, &["ACL", "DRYRUN", "dan", "get"])).contains("wrong number"));
    assert!(err(&run(&e, &["ACL", "DRYRUN", "dan"])).contains("wrong number"));
}

#[test]
fn acl_misc_subcommands() {
    let e = engine();
    let mut s = e.new_session("127.0.0.1:1".into(), "127.0.0.1:6379".into());
    assert_eq!(text(&run_s(&e, &mut s, &["ACL", "WHOAMI"])), "default");
    let cats = strings(&run(&e, &["ACL", "CAT"]));
    assert!(cats.contains(&"read".to_string()) && cats.contains(&"keyspace".to_string()));
    let read = strings(&run(&e, &["ACL", "CAT", "READ"]));
    assert!(read.contains(&"get".to_string()));
    assert!(!read.contains(&"set".to_string()));
    assert_eq!(
        err(&run(&e, &["ACL", "CAT", "nosuch"])),
        "ERR Unknown category 'nosuch'"
    );

    let p = text(&run(&e, &["ACL", "GENPASS"]));
    assert_eq!(p.len(), 64);
    assert!(p.bytes().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(p, text(&run(&e, &["ACL", "GENPASS"])));
    assert_eq!(text(&run(&e, &["ACL", "GENPASS", "5"])).len(), 2);
    for bad in ["0", "4097", "x"] {
        assert!(err(&run(&e, &["ACL", "GENPASS", bad])).contains("GENPASS argument"));
    }

    assert!(arr(&run(&e, &["ACL", "HELP"])).len() > 10);
    assert!(err(&run(&e, &["ACL", "NOPE"])).contains("Try ACL HELP"));

    // Deleting users: not the default one; connections of a deleted user
    // are closed.
    assert_ok(&setuser(&e, &["eve", "on", "nopass", "+@all", "~*"]));
    let mut eve = session_as(&e, "eve");
    assert_eq!(eve.info.user_name(), "eve");
    assert_eq!(
        err(&run(&e, &["ACL", "DELUSER", "default"])),
        "ERR The 'default' user cannot be removed"
    );
    assert_eq!(
        int(&run_s(&e, &mut s, &["ACL", "DELUSER", "eve", "ghost"])),
        1
    );
    assert!(eve.info.is_killed());
    // Its next command notices the change.
    let _ = run_s(&e, &mut eve, &["PING"]);
    assert!(e.acl().user("eve").is_none());
}

#[test]
fn acl_file_save_and_load() {
    let e = engine();
    let m = err(&run(&e, &["ACL", "SAVE"]));
    assert!(m.contains("not configured to use an ACL file"), "{m}");
    let m = err(&run(&e, &["ACL", "LOAD"]));
    assert!(m.contains("not configured to use an ACL file"), "{m}");

    let dir = TempDir::new("acl");
    let path = dir.path().join("users.acl");
    e.acl().set_file(Some(path.clone()));
    assert_ok(&setuser(
        &e,
        &[
            "frank", "on", ">pw", "%R~r:*", "&c1", "&c2", "+get", "(~s:*", "+set)",
        ],
    ));
    assert_ok(&run(&e, &["ACL", "SAVE"]));
    let saved = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = saved.lines().collect();
    assert_eq!(lines.len(), 2, "{saved}");
    assert!(lines[0].starts_with("user default on nopass"), "{saved}");
    assert!(lines[1].starts_with("user frank on #"), "{saved}");
    assert!(lines[1].contains("&c1 &c2"), "{saved}");

    // What was saved loads back the same.
    assert_ok(&setuser(&e, &["temp", "on"]));
    assert_ok(&run(&e, &["ACL", "LOAD"]));
    assert_eq!(strings(&run(&e, &["ACL", "USERS"])), ["default", "frank"]);
    assert!(e.acl().authenticate(Some(b"frank"), b"pw").is_ok());
    let mut f = session_as(&e, "frank");
    assert_ok(&run_s(&e, &mut f, &["SET", "s:1", "x"]));
    assert!(err(&run_s(&e, &mut f, &["SET", "r:1", "x"])).starts_with("NOPERM"));

    // A file without the default user gets one; comments are skipped.
    std::fs::write(
        &path,
        "# users\n\nuser bob on nopass ~* &* +@all\nuser carol on >secret ~c:* (~sel:* +get)\n",
    )
    .unwrap();
    assert_ok(&run(&e, &["ACL", "LOAD"]));
    assert_eq!(
        strings(&run(&e, &["ACL", "USERS"])),
        ["bob", "carol", "default"]
    );
    let carol = run(&e, &["ACL", "GETUSER", "carol"]);
    assert_eq!(arr(field(&carol, "selectors")).len(), 1);

    // Errors leave the users as they were.
    let bad: &[(&str, &str)] = &[
        ("nobody here\n", "should start with user keyword"),
        ("user\n", "missing user name"),
        ("user x on (~a +get\n", "Unmatched parenthesis"),
        ("user x on bogus\n", "Error in user declaration 'bogus'"),
    ];
    for (content, msg) in bad {
        std::fs::write(&path, content).unwrap();
        let m = err(&run(&e, &["ACL", "LOAD"]));
        assert!(m.contains(msg), "{content:?}: {m}");
    }
    std::fs::remove_file(&path).unwrap();
    assert!(err(&run(&e, &["ACL", "LOAD"])).starts_with("ERR "));
    assert_eq!(
        strings(&run(&e, &["ACL", "USERS"])),
        ["bob", "carol", "default"]
    );
}
