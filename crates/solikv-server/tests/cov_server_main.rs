//! The `solikv` binary: configuration files, every startup refusal (exit
//! status and message), the server variants flags select (solo, JSON logs,
//! secrets from files and the environment, ACL file, Redis RDB import,
//! `--replicaof`, automatic log rewrites), listeners that cannot bind, and
//! daemon mode with its pidfile.

mod common;

use common::{next_port, stop_child, wait_until, Client, TmpDir};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Variables that would change what the binary does.
const ENV: &[&str] = &[
    "SOLIKV_REQUIREPASS",
    "SOLIKV_REST_TOKEN",
    "SOLIKV_CLUSTER_PASSWORD",
    "SOLIKV_CLUSTER_BUS_SECRET",
    "RUST_LOG",
];

/// Extra arguments, environment, expected exit code, expected message.
type Case<'a> = (Vec<&'a str>, Vec<(&'a str, &'a str)>, i32, &'a str);

const BUS_SECRET: &str = "0123456789abcdef0123456789abcdef-bus";

fn command(envs: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_solikv"));
    for v in ENV {
        c.env_remove(v);
    }
    for (k, v) in envs {
        c.env(k, v);
    }
    c
}

fn spawn(dir: &Path, args: &[&str], envs: &[(&str, &str)]) -> (Child, PathBuf) {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let log = dir.join(format!(
        "out-{}.log",
        N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    let f = std::fs::File::create(&log).unwrap();
    let child = command(envs)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::from(f.try_clone().unwrap()))
        .stderr(Stdio::from(f))
        .spawn()
        .expect("spawn solikv");
    (child, log)
}

/// Run the binary until it exits by itself: its exit code and output.
fn run_to_exit(dir: &Path, args: &[&str], envs: &[(&str, &str)]) -> (Option<i32>, String) {
    let (mut child, log) = spawn(dir, args, envs);
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if Instant::now() > deadline {
            stop_child(&mut child);
            panic!(
                "solikv {args:?} did not exit; output:\n{}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    (status.code(), std::fs::read_to_string(&log).unwrap())
}

fn answers(port: u16) -> bool {
    let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
    if s.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
        return false;
    }
    let mut buf = [0u8; 7];
    s.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n"
}

/// A server process, stopped with SIGTERM (a graceful shutdown) on drop.
struct Proc {
    child: Child,
    port: u16,
    log: PathBuf,
}

impl Proc {
    fn start(dir: &Path, port: u16, args: &[&str], envs: &[(&str, &str)]) -> Self {
        let (mut child, log) = spawn(dir, args, envs);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !answers(port) {
            if let Some(s) = child.try_wait().unwrap() {
                panic!(
                    "solikv exited ({s}):\n{}",
                    std::fs::read_to_string(&log).unwrap_or_default()
                );
            }
            assert!(Instant::now() < deadline, "server did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        Self { child, port, log }
    }

    fn client(&self) -> Client {
        Client::connect(self.port)
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// SIGTERM, wait for the exit; the exit code.
    fn stop(mut self) -> Option<i32> {
        stop_child(&mut self.child);
        self.child.wait().unwrap().code()
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        stop_child(&mut self.child);
        if std::thread::panicking() {
            eprintln!("--- server :{} output ---\n{}", self.port, self.output());
        }
    }
}

fn secret_file(dir: &Path, name: &str, body: &str, mode: u32) -> PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, body).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
    p
}

/// A Redis RDB holding the string foo=bar.
fn redis_rdb(path: &Path) {
    let mut rdb = b"REDIS0009".to_vec();
    rdb.extend_from_slice(&[0xFE, 0x00, 0x00, 3]);
    rdb.extend_from_slice(b"foo");
    rdb.push(3);
    rdb.extend_from_slice(b"bar");
    rdb.push(0xFF);
    rdb.extend_from_slice(&[0; 8]);
    std::fs::write(path, rdb).unwrap();
}

/// A self-signed certificate and its key.
fn cert_and_key(dir: &Path) -> (PathBuf, PathBuf) {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let c = dir.join("cert.pem");
    let k = dir.join("key.pem");
    std::fs::write(&c, cert.pem()).unwrap();
    std::fs::write(&k, key.serialize_pem()).unwrap();
    (c, k)
}

/// An HTTP/1.1 request on 127.0.0.1:`port`; the whole response.
fn http(port: u16, path: &str, auth: Option<&str>) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let auth = auth
        .map(|a| format!("Authorization: {a}\r\n"))
        .unwrap_or_default();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}Connection: close\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    out
}

// ---------------------------------------------------------------- refusals

#[test]
fn startup_refusals_exit_with_a_message() {
    let tmp = TmpDir::new("cov-refuse");
    let d = tmp.0.clone();
    let ds = d.display().to_string();
    let (cert, key) = cert_and_key(&d);
    let (cert, key) = (cert.display().to_string(), key.display().to_string());
    let bad_conf = d.join("bad.conf");
    std::fs::write(&bad_conf, "port 7000\nnonsense-directive 1\n").unwrap();
    let bad_conf = bad_conf.display().to_string();
    let loose = secret_file(&d, "loose.pw", "pw", 0o644)
        .display()
        .to_string();
    let link = d.join("link.pw");
    std::os::unix::fs::symlink(d.join("loose.pw"), &link).unwrap();
    let link = link.display().to_string();
    let subdir = d.join("secret-dir");
    std::fs::create_dir(&subdir).unwrap();
    std::fs::set_permissions(&subdir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let subdir = subdir.display().to_string();
    let bad_acl = d.join("bad.acl");
    std::fs::write(&bad_acl, "user alice on >pw\nnot-a-user line\n").unwrap();
    let bad_acl = bad_acl.display().to_string();
    let corrupt = d.join("corrupt");
    std::fs::create_dir(&corrupt).unwrap();
    std::fs::write(corrupt.join("dump.rdb"), b"this is not a snapshot at all").unwrap();
    let corrupt = corrupt.display().to_string();
    let missing = d.join("missing").display().to_string();
    let dump_out = d.join("dump.jsonl").display().to_string();
    let dead = next_port().to_string();
    let config_eq = format!("--config={bad_conf}");
    let dead_addr = format!("127.0.0.1:{dead}");

    // Flags common to every run that gets as far as reading them; later
    // flags override earlier ones.
    let port = next_port().to_string();
    let base: Vec<&str> = vec![
        "--port",
        &port,
        "--rest-port",
        "0",
        "--bind",
        "127.0.0.1",
        "--dir",
        &ds,
        "--appendonly",
        "false",
    ];
    let cases: Vec<Case> = vec![
        (
            vec!["stray-word"],
            vec![],
            1,
            "unexpected argument 'stray-word' (not a configuration file)",
        ),
        (
            vec!["--config", &bad_conf],
            vec![],
            1,
            "Bad directive or wrong number of arguments",
        ),
        (vec![&config_eq], vec![], 1, "Bad directive"),
        (
            vec!["--solo", "--cluster-enabled"],
            vec![],
            1,
            "--solo is incompatible with --cluster-enabled",
        ),
        (
            vec!["--cluster-password-file", &missing],
            vec![],
            1,
            "failed to read cluster password file",
        ),
        (
            vec!["--cluster-dump", &dump_out, "--cluster-password", "pw"],
            vec![],
            1,
            "--cluster-connect required for cluster dump",
        ),
        (
            vec!["--cluster-restore", &dump_out],
            vec![],
            1,
            "--cluster-connect required for cluster restore",
        ),
        (
            vec!["--cluster-dump", &dump_out, "--tls-ca-cert", &cert],
            vec![],
            1,
            "--tls-ca-cert without --tls-cert/--tls-key",
        ),
        (
            vec!["--cluster-dump", &dump_out, "--tls-cert", &cert],
            vec![],
            1,
            "--tls-cert and --tls-key go together",
        ),
        (
            vec![
                "--cluster-dump",
                &dump_out,
                "--tls-cert",
                &cert,
                "--tls-key",
                &key,
            ],
            vec![],
            1,
            "cluster dump/restore over TLS needs --tls-ca-cert",
        ),
        (
            vec![
                "--cluster-dump",
                &dump_out,
                "--cluster-connect",
                &dead_addr,
                "--cluster-password",
                "pw",
                "--cluster-password-seed-only=false",
            ],
            vec![],
            1,
            "Cluster dump failed",
        ),
        (
            vec![
                "--cluster-restore",
                &missing,
                "--cluster-connect",
                &dead_addr,
                "--cluster-password-seed-only=false",
            ],
            vec![("SOLIKV_CLUSTER_PASSWORD", "envpw")],
            1,
            "Cluster restore failed",
        ),
        (
            vec!["--requirepass-file", &missing],
            vec![],
            1,
            "failed to read password file",
        ),
        (
            vec!["--requirepass-file", &loose],
            vec![],
            1,
            "permissions must be 0600",
        ),
        (
            vec!["--requirepass-file", &link],
            vec![],
            1,
            "failed to read password file",
        ),
        (
            vec!["--requirepass-file", &subdir],
            vec![],
            1,
            "must be a regular file",
        ),
        (
            vec!["--rest-token-file", &missing],
            vec![],
            1,
            "failed to read REST token file",
        ),
        (
            vec![
                "--tls-cert",
                &cert,
                "--tls-key",
                &key,
                "--tls-auth-clients",
                "sometimes",
            ],
            vec![],
            1,
            "--tls-auth-clients: expected yes, no or optional, got 'sometimes'",
        ),
        (
            vec!["--tls-cert", &cert],
            vec![],
            1,
            "--tls-cert and --tls-key go together",
        ),
        (
            vec!["--tls-auth-clients-user", "SAN"],
            vec![],
            1,
            "--tls-auth-clients-user: expected CN or off, got 'san'",
        ),
        (
            vec![
                "--cluster-enabled",
                "--bind",
                "127.0.0.2",
                "--cluster-bus-secret-file",
                &missing,
            ],
            vec![],
            1,
            "failed to read cluster bus secret file",
        ),
        (
            vec!["--cluster-enabled"],
            vec![("SOLIKV_CLUSTER_BUS_SECRET", "short")],
            1,
            "cluster mode needs a usable bus secret",
        ),
        (
            vec!["--cluster-enabled"],
            vec![],
            1,
            "--cluster-enabled requires a cluster bus secret",
        ),
        (
            vec![
                "--cluster-enabled",
                "--port",
                "60000",
                "--cluster-bus-secret",
                BUS_SECRET,
            ],
            vec![],
            1,
            "port + 10000 is not a valid bus port",
        ),
        (
            vec![
                "--cluster-enabled",
                "--bind",
                "localhost",
                "--cluster-bus-secret",
                BUS_SECRET,
            ],
            vec![],
            1,
            "cannot form a cluster bus address",
        ),
        (
            vec![
                "--cluster-enabled",
                "--bind",
                "0.0.0.0",
                "--cluster-bus-secret",
                BUS_SECRET,
            ],
            vec![],
            1,
            "running in protected mode because no password is set",
        ),
        (
            vec!["--save", "every now and then"],
            vec![],
            1,
            "ERROR: --save",
        ),
        (
            vec!["--enable-debug-command", "maybe"],
            vec![],
            1,
            "invalid enable-debug-command 'maybe'",
        ),
        (
            vec!["--client-output-buffer-limit", "bogus 1 2 3"],
            vec![],
            1,
            "ERROR: --client-output-buffer-limit",
        ),
        (
            vec!["--aclfile", &bad_acl],
            vec![],
            1,
            "should start with user keyword",
        ),
        (
            vec!["--import-redis-rdb", &missing],
            vec![],
            1,
            "Failed to import Redis RDB",
        ),
        (vec!["--dir", &corrupt], vec![], 1, "Refusing to start"),
        (
            vec!["--replicaof", "nohostport"],
            vec![],
            1,
            "--replicaof expects \"host port\" or host:port",
        ),
        (
            vec!["--tls-replication", "maybe"],
            vec![],
            2,
            "expected yes or no, got 'maybe'",
        ),
    ];
    for (args, envs, code, msg) in cases {
        let mut all = base.clone();
        all.extend(&args);
        let (got, out) = run_to_exit(&d, &all, &envs);
        assert_eq!(got, Some(code), "{args:?}:\n{out}");
        assert!(out.contains(msg), "{args:?}: wanted {msg:?} in:\n{out}");
    }
    // The cluster password from the command line comes with a warning.
    let (_, out) = run_to_exit(
        &d,
        &["--cluster-dump", &dump_out, "--cluster-password", "pw"],
        &[],
    );
    assert!(
        out.contains("WARNING: Cluster password via CLI flag"),
        "{out}"
    );
    // A configuration file as the first argument (that does not exist).
    let (got, out) = run_to_exit(&d, &[&missing], &[]);
    assert_eq!(got, Some(1));
    assert!(out.contains("Fatal error, can't open config file"), "{out}");
}

// ---------------------------------------------------------------- variants

/// Settings from a configuration file, overridden by the command line.
#[test]
fn a_configuration_file_sets_flags() {
    let tmp = TmpDir::new("cov-conf");
    let port = next_port();
    let conf = tmp.0.join("solikv.conf");
    std::fs::write(
        &conf,
        format!(
            "port 1\nbind 127.0.0.1\nrest-port 0\nappendonly no\n\
             maxmemory-policy allkeys-lru\nhz 20\ndir {}\n",
            tmp.0.display()
        ),
    )
    .unwrap();
    let p = Proc::start(
        &tmp.0,
        port,
        &[
            "--config",
            &conf.display().to_string(),
            "--port",
            &port.to_string(),
        ],
        &[],
    );
    let mut c = p.client();
    assert_eq!(
        c.cmd(&["CONFIG", "GET", "maxmemory-policy"]),
        "*2\r\n$16\r\nmaxmemory-policy\r\n$11\r\nallkeys-lru\r\n"
    );
    assert_eq!(p.stop(), Some(0));
}

/// Solo mode, JSON logs, keyspace events, the password from a 0600 file,
/// the REST token from the environment and `/metrics` behind it; and a
/// replica's full synchronization from the solo store.
#[test]
fn solo_server_with_secrets_from_files_and_environment() {
    let tmp = TmpDir::new("cov-solo");
    let d = tmp.0.display().to_string();
    let pw = secret_file(&tmp.0, "pw", "filepw\n", 0o600)
        .display()
        .to_string();
    let port = next_port();
    let rest = next_port();
    let p = Proc::start(
        &tmp.0,
        port,
        &[
            "--port",
            &port.to_string(),
            "--rest-port",
            &rest.to_string(),
            "--bind",
            "127.0.0.1",
            "--dir",
            &d,
            "--appendonly",
            "false",
            "--solo",
            "--log-format",
            "json",
            "--log-level",
            "info",
            "--notify-keyspace-events",
            "KEA",
            "--requirepass-file",
            &pw,
            "--metrics-auth",
            "yes",
            "--client-output-buffer-limit",
            "normal 0 0 0",
        ],
        &[("SOLIKV_REST_TOKEN", "envtok")],
    );
    let mut c = p.client();
    assert!(c.cmd(&["GET", "x"]).starts_with("-NOAUTH"));
    c.ok(&["AUTH", "filepw"]);
    // More keys than one snapshot step takes.
    let mut mset = vec!["MSET".to_string()];
    for i in 0..1500 {
        mset.push(format!("k{i}"));
        mset.push(i.to_string());
    }
    let args: Vec<&str> = mset.iter().map(String::as_str).collect();
    c.ok(&args);
    assert_eq!(c.get("k1499").as_deref(), Some("1499"));

    // PSYNC from the solo store.
    let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut w = s;
    w.write_all(
        b"*2\r\n$4\r\nAUTH\r\n$6\r\nfilepw\r\n*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n",
    )
    .unwrap();
    let mut line = String::new();
    r.read_line(&mut line).unwrap();
    assert_eq!(line, "+OK\r\n");
    line.clear();
    r.read_line(&mut line).unwrap();
    assert!(line.starts_with("+FULLRESYNC "), "{line}");
    line.clear();
    r.read_line(&mut line).unwrap();
    let len: usize = line.trim()[1..].parse().unwrap();
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).unwrap();
    let snap = tmp.0.join("from-solo.rdb");
    std::fs::write(&snap, &payload).unwrap();
    let mut n = 0;
    solikv_persist::rdb::load_snapshot_file(&snap, |_, _, _, _| {
        n += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(n, 1500);
    drop(w);

    // REST: the token from the environment; /metrics needs it.
    assert!(http(rest, "/dbsize", None).starts_with("HTTP/1.1 401"));
    let r = http(rest, "/dbsize", Some("Bearer envtok"));
    assert!(r.starts_with("HTTP/1.1 200") && r.ends_with("1500"), "{r}");
    assert!(http(rest, "/metrics", None).starts_with("HTTP/1.1 401"));
    let m = http(rest, "/metrics", Some("Bearer envtok"));
    assert!(
        m.starts_with("HTTP/1.1 200") && m.contains("solikv_up 1"),
        "{m}"
    );

    let out = p.output();
    assert!(out.contains("\"level\":\"INFO\""), "{out}");
    assert!(out.contains("Keyspace notifications enabled: KEA"), "{out}");
    assert!(out.contains("SOLO mode"), "{out}");
    assert_eq!(p.stop(), Some(0));
}

/// The password from the environment, a separate REST token, an exposed
/// bind (no Host allow-list), an ACL file, a Redis RDB imported at startup;
/// and a second server following it with `--replicaof "host port"`.
#[test]
fn imported_data_acl_file_and_a_replica() {
    let tmp = TmpDir::new("cov-imp");
    let d = tmp.0.join("master");
    std::fs::create_dir(&d).unwrap();
    let rdb = tmp.0.join("in.rdb");
    redis_rdb(&rdb);
    let acl = tmp.0.join("users.acl");
    std::fs::write(
        &acl,
        "user default on >envpw ~* &* +@all\nuser alice on >apw ~* &* +@all\n",
    )
    .unwrap();
    let port = next_port();
    let rest = next_port();
    let m = Proc::start(
        &tmp.0,
        port,
        &[
            "--port",
            &port.to_string(),
            "--rest-port",
            &rest.to_string(),
            "--bind",
            "0.0.0.0",
            "--dir",
            &d.display().to_string(),
            "--appendonly",
            "false",
            "--rest-token",
            "tok",
            "--aclfile",
            &acl.display().to_string(),
            "--import-redis-rdb",
            &rdb.display().to_string(),
        ],
        &[("SOLIKV_REQUIREPASS", "envpw")],
    );
    let mut c = m.client();
    c.ok(&["AUTH", "alice", "apw"]);
    assert_eq!(c.get("foo").as_deref(), Some("bar"));
    c.ok(&["AUTH", "envpw"]);
    // Any Host is accepted on a non-loopback bind without an allow-list.
    let mut s = TcpStream::connect(("127.0.0.1", rest)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(
        s,
        "GET /kv/foo HTTP/1.1\r\nHost: anything.example\r\nAuthorization: Bearer tok\r\n\
         Connection: close\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(
        out.starts_with("HTTP/1.1 200") && out.ends_with("\"bar\""),
        "{out}"
    );
    assert!(m.output().contains("Redis RDB import complete"));

    let rd = tmp.0.join("replica");
    std::fs::create_dir(&rd).unwrap();
    let rport = next_port();
    let r = Proc::start(
        &tmp.0,
        rport,
        &[
            "--port",
            &rport.to_string(),
            "--rest-port",
            "0",
            "--bind",
            "127.0.0.1",
            "--dir",
            &rd.display().to_string(),
            "--appendonly",
            "false",
            "--replicaof",
            &format!("127.0.0.1 {port}"),
            "--masterauth",
            "envpw",
        ],
        &[],
    );
    let mut rc = r.client();
    wait_until(Duration::from_secs(20), || {
        rc.get("foo").as_deref() == Some("bar")
    });
    assert!(rc.info("replication").contains("role:slave"));
    assert_eq!(r.stop(), Some(0));
    assert_eq!(m.stop(), Some(0));
}

/// The log is rewritten once it has grown past the configured share.
#[test]
fn the_append_only_log_is_rewritten_automatically() {
    let tmp = TmpDir::new("cov-aof");
    let port = next_port();
    let p = Proc::start(
        &tmp.0,
        port,
        &[
            "--port",
            &port.to_string(),
            "--rest-port",
            "0",
            "--bind",
            "127.0.0.1",
            "--dir",
            &tmp.0.display().to_string(),
            "--appendonly",
            "true",
            "--appendfsync",
            "always",
            "--auto-aof-rewrite-percentage",
            "1",
            "--auto-aof-rewrite-min-size",
            "1",
        ],
        &[],
    );
    let mut c = p.client();
    for i in 0..50 {
        c.ok(&["SET", &format!("key{i}"), &"v".repeat(100)]);
    }
    wait_until(Duration::from_secs(20), || {
        let info = c.info("persistence");
        info.lines()
            .find_map(|l| l.strip_prefix("aof_rewrites:"))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .is_some_and(|n| n >= 1)
    });
    assert!(p
        .output()
        .contains("Append-only log has grown; rewriting it"));
    assert_eq!(c.get("key49").as_deref(), Some(&*"v".repeat(100)));
    assert_eq!(p.stop(), Some(0));
}

/// A listener that cannot bind stops the server (gracefully) with the
/// reason logged.
#[test]
fn a_port_in_use_stops_the_server() {
    let tmp = TmpDir::new("cov-bind");
    let d = tmp.0.display().to_string();
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = taken.local_addr().unwrap().port().to_string();
    let free = next_port().to_string();

    let (code, out) = run_to_exit(
        &tmp.0,
        &[
            "--port",
            &busy,
            "--rest-port",
            "0",
            "--bind",
            "127.0.0.1",
            "--dir",
            &d,
            "--appendonly",
            "false",
        ],
        &[],
    );
    assert_eq!(code, Some(0), "{out}");
    assert!(out.contains("RESP server error"), "{out}");
    assert!(out.contains("Shutting down (RESP server stopped)"), "{out}");

    let (code, out) = run_to_exit(
        &tmp.0,
        &[
            "--port",
            &free,
            "--rest-port",
            &busy,
            "--bind",
            "127.0.0.1",
            "--dir",
            &d,
            "--appendonly",
            "false",
        ],
        &[],
    );
    assert_eq!(code, Some(0), "{out}");
    assert!(out.contains("REST server error"), "{out}");
    assert!(out.contains("Shutting down (REST server stopped)"), "{out}");
    drop(taken);
}

// ---------------------------------------------------------------- daemon

/// Daemons started by the test, stopped (SIGTERM) when it ends.
struct Daemons(Vec<i32>);

impl Daemons {
    fn alive(pid: i32) -> bool {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            // A zombie has exited (and written its coverage).
            Ok(stat) => !stat
                .rsplit_once(") ")
                .is_some_and(|(_, rest)| rest.starts_with('Z')),
            Err(_) => false,
        }
    }

    fn stop(pid: i32) {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGTERM,
        );
        let deadline = Instant::now() + Duration::from_secs(20);
        while Self::alive(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Daemons {
    fn drop(&mut self) {
        for &pid in &self.0 {
            Self::stop(pid);
        }
    }
}

fn read_pid(dir: &Path) -> i32 {
    let mut pid = None;
    wait_until(Duration::from_secs(10), || {
        pid = std::fs::read_to_string(dir.join("solikv.pid"))
            .ok()
            .and_then(|s| s.trim().parse().ok());
        pid.is_some()
    });
    pid.unwrap()
}

#[test]
fn daemon_mode_and_its_pidfile() {
    let tmp = TmpDir::new("cov-daemon");
    let dir = tmp.0.join("data");
    let ds = dir.display().to_string();
    let logfile = tmp.0.join("daemon.log").display().to_string();
    let mut daemons = Daemons(Vec::new());
    let start = |port: u16| {
        run_to_exit(
            &tmp.0,
            &[
                "--daemon",
                "--port",
                &port.to_string(),
                "--rest-port",
                "0",
                "--bind",
                "127.0.0.1",
                "--dir",
                &ds,
                "--appendonly",
                "false",
                "--logfile",
                &logfile,
            ],
            &[],
        )
    };

    // The parent starts the daemon, writes its pid and exits.
    let p1 = next_port();
    let (code, out) = start(p1);
    assert_eq!(code, Some(0), "{out}");
    assert!(out.contains("Started daemon, PID:"), "{out}");
    let pid1 = read_pid(&dir);
    daemons.0.push(pid1);
    wait_until(Duration::from_secs(20), || answers(p1));
    let mode = std::fs::metadata(dir.join("solikv.pid")).unwrap().mode() & 0o777;
    assert_eq!(mode, 0o600);

    // Again: the old daemon is stopped first.
    let p2 = next_port();
    let (code, out) = start(p2);
    assert_eq!(code, Some(0), "{out}");
    assert!(
        out.contains(&format!("Killing old solikv process (PID: {pid1})")),
        "{out}"
    );
    wait_until(Duration::from_secs(20), || !Daemons::alive(pid1));
    let pid2 = read_pid(&dir);
    assert_ne!(pid2, pid1);
    daemons.0.push(pid2);
    wait_until(Duration::from_secs(20), || answers(p2));
    assert!(!answers(p1));

    // A pidfile naming another program's process is left alone.
    std::fs::write(dir.join("solikv.pid"), std::process::id().to_string()).unwrap();
    let p3 = next_port();
    let (code, out) = start(p3);
    assert_eq!(code, Some(0), "{out}");
    assert!(
        out.contains("is not a solikv process, skipping kill"),
        "{out}"
    );
    let pid3 = read_pid(&dir);
    daemons.0.push(pid3);
    wait_until(Duration::from_secs(20), || answers(p3));
    assert!(answers(p2), "the other daemon was not touched");

    // A daemon removes its own pidfile when it stops.
    Daemons::stop(pid3);
    assert!(!dir.join("solikv.pid").exists());
    let log = std::fs::read_to_string(&logfile).unwrap();
    assert!(log.contains("Shutting down (SIGTERM)"), "{log}");
}
