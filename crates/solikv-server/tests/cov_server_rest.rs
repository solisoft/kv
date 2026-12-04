//! The REST API, route by route, and its listener: Bearer and Basic
//! credentials checked against the ACL, the token user, `/metrics` behind
//! the token, TLS with its handshake timeout and connection cap.

mod cov_server_util;

use bytes::Bytes;
use cov_server_util::*;
use serde_json::{json, Value};
use solikv_server::rest_server::RestConfig;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn config() -> RestConfig {
    RestConfig {
        handshake_timeout: Duration::from_secs(5),
        ..Default::default()
    }
}

struct Api {
    http: reqwest::Client,
    base: String,
}

impl Api {
    fn new(port: u16) -> Self {
        Self {
            http: reqwest::Client::new(),
            base: format!("http://127.0.0.1:{port}"),
        }
    }

    async fn call(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut req = self.http.request(method, format!("{}{}", self.base, path));
        if let Some(b) = body {
            req = req.json(&b);
        }
        let r = req.send().await.unwrap();
        let status = r.status().as_u16();
        let text = r.text().await.unwrap();
        let v = serde_json::from_str(&text).unwrap_or(Value::String(text));
        (status, v)
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        self.call(reqwest::Method::GET, path, None).await
    }

    async fn put(&self, path: &str, body: Value) -> (u16, Value) {
        self.call(reqwest::Method::PUT, path, Some(body)).await
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        self.call(reqwest::Method::POST, path, Some(body)).await
    }

    async fn delete(&self, path: &str) -> (u16, Value) {
        self.call(reqwest::Method::DELETE, path, None).await
    }
}

fn sorted(v: &Value) -> Vec<String> {
    let mut out: Vec<String> = v
        .as_array()
        .unwrap_or_else(|| panic!("not an array: {v}"))
        .iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect();
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_route_on_an_open_server() {
    let (engine, _) = engine();
    let port = start_rest(engine.clone(), config()).await;
    let api = Api::new(port);
    let ok = json!({"result": "OK"});

    // Strings, with EX and PX.
    assert_eq!(
        api.put("/kv/a", json!({"value": "1"})).await,
        (200, ok.clone())
    );
    assert_eq!(
        api.put("/kv/b", json!({"value": "2", "ex": 100})).await,
        (200, ok.clone())
    );
    assert_eq!(
        api.put("/kv/c", json!({"value": "3", "px": 100000})).await,
        (200, ok.clone())
    );
    let (_, ttl) = api
        .post("/cmd", json!({"command": "ttl", "args": ["b"]}))
        .await;
    assert!((1..=100).contains(&ttl.as_i64().unwrap()), "{ttl}");
    let (_, pttl) = api
        .post("/cmd", json!({"command": "pttl", "args": ["c"]}))
        .await;
    assert!((1..=100000).contains(&pttl.as_i64().unwrap()), "{pttl}");
    assert_eq!(api.get("/kv/a").await, (200, json!("1")));
    assert_eq!(api.get("/kv/missing").await, (404, Value::Null));
    assert_eq!(api.delete("/kv/a").await, (200, json!(1)));
    assert_eq!(api.get("/kv/a").await, (404, Value::Null));

    // Lists.
    assert_eq!(
        api.post("/list/l/rpush", json!({"values": ["a", "b"]}))
            .await,
        (200, json!(2))
    );
    assert_eq!(
        api.post("/list/l/lpush", json!({"values": ["z"]})).await,
        (200, json!(3))
    );
    assert_eq!(api.get("/list/l").await, (200, json!(["z", "a", "b"])));
    assert_eq!(api.get("/list/l?start=1&stop=1").await, (200, json!(["a"])));
    assert_eq!(api.post("/list/l/lpop", json!({})).await, (200, json!("z")));
    assert_eq!(api.post("/list/l/rpop", json!({})).await, (200, json!("b")));
    assert_eq!(api.get("/list/none").await, (200, json!([])));
    // A list command on a string: an error, 400.
    let (status, body) = api.get("/list/b").await;
    assert_eq!(status, 400);
    assert!(body["error"].as_str().unwrap().starts_with("WRONGTYPE"));

    // Hashes.
    assert_eq!(
        api.put("/hash/h", json!({"fields": {"f": "v"}})).await,
        (200, json!(1))
    );
    let (status, all) = api.get("/hash/h").await;
    assert_eq!(status, 200);
    assert!(
        all == json!(["f", "v"]) || all == json!({"f": "v"}),
        "{all}"
    );
    assert_eq!(api.get("/hash/h/f").await, (200, json!("v")));
    assert_eq!(api.delete("/hash/h/f").await, (200, json!(1)));
    assert_eq!(api.get("/hash/h/f").await, (404, Value::Null));

    // Sets.
    assert_eq!(
        api.put("/set/s", json!({"members": ["x", "y"]})).await,
        (200, json!(2))
    );
    let (status, members) = api.get("/set/s").await;
    assert_eq!(status, 200);
    assert_eq!(sorted(&members), vec!["x", "y"]);
    assert_eq!(api.delete("/set/s/x").await, (200, json!(1)));
    let (_, members) = api.get("/set/s").await;
    assert_eq!(sorted(&members), vec!["y"]);

    // Sorted sets.
    assert_eq!(
        api.put(
            "/zset/z",
            json!({"members": [{"score": 1.5, "member": "m"}, {"score": 2, "member": "n"}]})
        )
        .await,
        (200, json!(2))
    );
    let (status, range) = api.get("/zset/z").await;
    assert_eq!(status, 200);
    let text = range.to_string();
    assert!(
        text.contains("\"m\"") && text.contains("1.5") && text.contains("\"n\""),
        "{text}"
    );
    let (_, first) = api.get("/zset/z?start=0&stop=0").await;
    let text = first.to_string();
    assert!(text.contains("\"m\"") && !text.contains("\"n\""), "{text}");

    // HyperLogLog.
    assert_eq!(
        api.post("/pfadd/hll", json!({"elements": ["a", "b", "c"]}))
            .await,
        (200, json!(1))
    );
    assert_eq!(api.get("/pfcount/hll").await, (200, json!(3)));
    assert_eq!(
        api.post("/pfmerge/hll2", json!({"sources": ["hll"]})).await,
        (200, ok.clone())
    );
    assert_eq!(api.get("/pfcount/hll2").await, (200, json!(3)));

    // Bitmaps.
    assert_eq!(
        api.post("/bitmap/bm/setbit", json!({"offset": 7, "value": 1}))
            .await,
        (200, json!(0))
    );
    assert_eq!(api.get("/bitmap/bm/getbit/7").await, (200, json!(1)));
    assert_eq!(api.get("/bitmap/bm/getbit/6").await, (200, json!(0)));
    assert_eq!(api.get("/bitmap/bm/bitcount").await, (200, json!(1)));
    assert_eq!(
        api.get("/bitmap/bm/bitcount?start=0&end=0").await,
        (200, json!(1))
    );
    assert_eq!(
        api.get("/bitmap/bm/bitcount?start=1&end=1").await,
        (200, json!(0))
    );

    // Bloom filters.
    assert_eq!(
        api.post(
            "/bf/reserve/bf",
            json!({"error_rate": 0.01, "capacity": 100})
        )
        .await,
        (200, ok.clone())
    );
    assert_eq!(
        api.post("/bf/add/bf", json!({"item": "x"})).await,
        (200, json!(1))
    );
    assert_eq!(api.get("/bf/exists/bf/x").await, (200, json!(1)));
    assert_eq!(api.get("/bf/exists/bf/y").await, (200, json!(0)));
    let (status, info) = api.get("/bf/info/bf").await;
    assert_eq!(status, 200);
    assert!(info.to_string().contains("Capacity"), "{info}");

    // Geo.
    assert_eq!(
        api.post(
            "/geo/g/add",
            json!({"members": [
                {"longitude": 13.361389, "latitude": 38.115556, "member": "Palermo"},
                {"longitude": 15.087269, "latitude": 37.502669, "member": "Catania"}
            ]})
        )
        .await,
        (200, json!(2))
    );
    let (status, pos) = api.get("/geo/g/pos/Palermo").await;
    assert_eq!(status, 200);
    let lon: f64 = pos[0][0].as_str().unwrap().parse().unwrap();
    assert!((lon - 13.361389).abs() < 1e-4, "{pos}");
    let (_, km) = api.get("/geo/g/dist/Palermo/Catania?unit=km").await;
    let km: f64 = km.as_str().unwrap().parse().unwrap();
    assert!((km - 166.27).abs() < 0.1, "{km}");
    let (_, m) = api.get("/geo/g/dist/Palermo/Catania").await;
    let m: f64 = m.as_str().unwrap().parse().unwrap();
    assert!((m - 166_274.0).abs() < 100.0, "{m}");
    let (status, near) = api
        .post(
            "/geo/g/search",
            json!({"longitude": 15.0, "latitude": 37.0, "radius": 200, "unit": "km",
                   "sort": "asc", "count": 5, "withcoord": true, "withdist": true}),
        )
        .await;
    assert_eq!(status, 200);
    // Nearest first, each with its distance and coordinates.
    assert_eq!(near[0][0], json!("Catania"), "{near}");
    assert_eq!(near[1][0], json!("Palermo"), "{near}");
    assert_eq!(near[0].as_array().unwrap().len(), 3, "{near}");
    let (status, boxed) = api
        .post(
            "/geo/g/search",
            json!({"member": "Palermo", "width": 400, "height": 400, "unit": "km"}),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(sorted(&boxed), vec!["Catania", "Palermo"]);

    // The generic endpoint, and what it refuses.
    assert_eq!(
        api.post("/cmd", json!({"command": "incr", "args": ["n"]}))
            .await,
        (200, json!(1))
    );
    let (status, body) = api
        .post("/cmd", json!({"command": "flushall", "args": []}))
        .await;
    assert_eq!(status, 403);
    assert_eq!(
        body["error"],
        json!("ERR command 'FLUSHALL' is not allowed via REST API")
    );
    let (status, body) = api
        .post("/cmd", json!({"command": "nosuch", "args": []}))
        .await;
    assert_eq!(status, 400);
    assert!(body["error"].as_str().unwrap().contains("unknown command"));

    // Server routes.
    let (status, info) = api.get("/info").await;
    assert_eq!(status, 200);
    assert!(info.as_str().unwrap().contains("# Server"), "{info}");
    let (status, n) = api.get("/dbsize").await;
    assert_eq!(status, 200);
    assert_eq!(
        n.as_i64().unwrap() as usize,
        match engine.execute("DBSIZE", &[]) {
            solikv_core::CommandResponse::Integer(n) => n as usize,
            other => panic!("{other:?}"),
        }
    );
    assert_eq!(api.get("/health").await, (200, json!({"status": "ok"})));
    assert_eq!(api.get("/ready").await, (200, json!({"status": "ready"})));
    let (status, metrics) = api.get("/metrics").await;
    assert_eq!(status, 200);
    let metrics = metrics.as_str().unwrap().to_string();
    assert!(metrics.contains("solikv_up 1"), "{metrics}");
    assert!(
        metrics.contains("# TYPE solikv_command_calls_total counter"),
        "{metrics}"
    );
}

/// Basic credentials of an ACL user: a REST route is checked exactly as the
/// command it maps to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn basic_credentials_act_as_their_acl_user() {
    let (engine, _) = engine();
    let r = engine.execute(
        "ACL",
        &["SETUSER", "ro", "on", ">rpw", "~pub:*", "+@read"].map(Bytes::from),
    );
    assert!(matches!(r, solikv_core::CommandResponse::Ok), "{r:?}");
    engine.execute("SET", &[Bytes::from("pub:1"), Bytes::from("v")]);
    let port = start_rest(engine, config()).await;
    let http = reqwest::Client::new();
    let url = |p: &str| format!("http://127.0.0.1:{port}{p}");

    // Not base64, or no colon: refused (and not counted).
    for header in ["Basic !!!", "Basic bm9jb2xvbg=="] {
        let r = http
            .get(url("/kv/pub:1"))
            .header("Authorization", header)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 401);
    }
    let r = http
        .get(url("/kv/pub:1"))
        .basic_auth("ro", Some("wrong"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = http
        .get(url("/kv/pub:1"))
        .basic_auth("ro", Some("rpw"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap(), json!("v"));
    // Outside its keys, or a write: NOPERM, 403.
    let r = http
        .get(url("/kv/secret"))
        .basic_auth("ro", Some("rpw"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let r = http
        .put(url("/kv/pub:2"))
        .basic_auth("ro", Some("rpw"))
        .json(&json!({"value": "x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let body: Value = r.json().await.unwrap();
    assert!(body["error"].as_str().unwrap().starts_with("NOPERM"));
    // A restricted user's unknown command.
    let r = http
        .post(url("/cmd"))
        .basic_auth("ro", Some("rpw"))
        .json(&json!({"command": "frobnicate", "args": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["error"], json!("ERR unknown command 'frobnicate'"));
    // An open server lets requests without credentials through as default.
    let r = http.get(url("/kv/pub:1")).send().await.unwrap();
    assert_eq!(r.status(), 200);
}

/// A token whose user does not exist authorizes nothing; `/metrics` can be
/// put behind the token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_user_and_metrics_auth() {
    let (engine, _) = engine();
    let ghost = start_rest(
        engine.clone(),
        RestConfig {
            token: Some(Arc::new("tok".into())),
            token_user: Some("ghost".into()),
            ..config()
        },
    )
    .await;
    let http = reqwest::Client::new();
    let r = http
        .get(format!("http://127.0.0.1:{ghost}/dbsize"))
        .bearer_auth("tok")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    let guarded = start_rest(
        engine,
        RestConfig {
            token: Some(Arc::new("tok".into())),
            metrics_auth: true,
            ..config()
        },
    )
    .await;
    let metrics = format!("http://127.0.0.1:{guarded}/metrics");
    assert_eq!(http.get(&metrics).send().await.unwrap().status(), 401);
    let r = http.get(&metrics).bearer_auth("tok").send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(r.text().await.unwrap().contains("solikv_up 1"));
    // Probes stay open.
    let r = http
        .get(format!("http://127.0.0.1:{guarded}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

/// `run` takes the RESP password as the Bearer token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_uses_the_password_as_token() {
    let (engine, _) = engine();
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    tokio::spawn(async move {
        solikv_server::rest_server::run(&addr, engine, Some(Arc::new("secret".into())))
            .await
            .unwrap();
    });
    wait_listening(port).await;
    let http = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/dbsize");
    assert_eq!(http.get(&url).send().await.unwrap().status(), 401);
    let r = http.get(&url).bearer_auth("secret").send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap(), json!(0));
}

/// Everything the server sends until it closes the connection.
async fn exchange(mut s: solikv_server::tls::BoxStream, req: &str) -> String {
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), s.read_to_end(&mut out)).await;
    String::from_utf8_lossy(&out).to_string()
}

/// With a Host allow-list, an HTTP/1.0 request without any Host header
/// passes: DNS rebinding needs a browser, which always sends one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_without_host_header_passes_the_host_check() {
    let (engine, _) = engine();
    let port = start_rest(
        engine,
        RestConfig {
            allowed_hosts: Some(vec!["LocalHost".into()]),
            ..config()
        },
    )
    .await;
    let s = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let resp = exchange(Box::new(s), "GET /health HTTP/1.0\r\n\r\n").await;
    assert!(
        resp.starts_with("HTTP/1.0 200") || resp.starts_with("HTTP/1.1 200"),
        "{resp}"
    );
    assert!(resp.contains("{\"status\":\"ok\"}"), "{resp}");
    // The allow-list is case-insensitive.
    let r = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{port}/health"))
        .header("Host", format!("LOCALHOST:{port}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

fn tls_config(dir: &std::path::Path) -> (Pki, rustls::ServerConfig) {
    let p = pki(dir, "rest", "rest node");
    let tls = solikv_server::tls::Tls::load(&solikv_server::tls::TlsOptions {
        cert: p.cert.clone(),
        key: p.key.clone(),
        ca: None,
        auth_clients: None,
        replication: false,
        cluster: false,
    })
    .unwrap();
    let cfg = (*tls.server).clone();
    (p, cfg)
}

/// REST over TLS: requests work, a socket that never completes the
/// handshake is dropped after the timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_over_tls_and_its_handshake_timeout() {
    let tmp = Tmp::new("rest-tls");
    let (p, cfg) = tls_config(&tmp.0);
    let (engine, _) = engine();
    engine.execute("SET", &[Bytes::from("k"), Bytes::from("tls-value")]);
    let port = start_rest(
        engine,
        RestConfig {
            tls: Some(cfg),
            handshake_timeout: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .await;
    let s = tls_connect(port, p.client(false)).await.unwrap();
    let resp = exchange(
        s,
        "GET /kv/k HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
    assert!(resp.ends_with("\"tls-value\""), "{resp}");

    // Plain TCP that says nothing.
    let mut idle = Conn::connect(port).await;
    let started = Instant::now();
    assert!(idle.closed_within(Duration::from_secs(5)).await);
    assert!(started.elapsed() >= Duration::from_millis(200));
    // A handshake that fails (plain HTTP on the TLS port).
    let s = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let resp = exchange(Box::new(s), "GET /health HTTP/1.0\r\n\r\n").await;
    assert!(!resp.contains("\"ok\""), "{resp}");
}

/// Half-open TLS connections count against the connection cap: past it, a
/// new connection is closed at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_tls_connection_cap() {
    let tmp = Tmp::new("rest-cap");
    let (p, cfg) = tls_config(&tmp.0);
    let (engine, _) = engine();
    let port = start_rest(
        engine,
        RestConfig {
            tls: Some(cfg),
            max_connections: 1,
            handshake_timeout: Duration::from_secs(3),
            ..Default::default()
        },
    )
    .await;
    // wait_listening's probe gives its slot back once its handshake fails.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _holder = Conn::connect(port).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut refused = Conn::connect(port).await;
    assert!(refused.closed_within(Duration::from_secs(2)).await);
    drop(_holder);
    // Once the holder is gone (its handshake task sees EOF), TLS works.
    let mut ok = false;
    for _ in 0..50 {
        if let Ok(s) = tls_connect(port, p.client(false)).await {
            let resp = exchange(
                s,
                "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await;
            if resp.starts_with("HTTP/1.1 200") {
                ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "the slot was never released");
}
