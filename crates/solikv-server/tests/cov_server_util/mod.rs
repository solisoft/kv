//! Helpers shared by the `cov_server_*` tests: in-process RESP and REST
//! servers on a fresh port, and a raw RESP client that keeps replies as
//! their wire text (RESP2 and RESP3 alike).
#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use solikv_engine::CommandEngine;
use solikv_pubsub::PubSubBroker;
use solikv_server::resp_server::ConnLimits;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A port nothing listens on (the OS picks it).
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub fn engine_with(shards: usize) -> (Arc<CommandEngine>, Arc<PubSubBroker>) {
    let pubsub = Arc::new(PubSubBroker::new());
    let shards = Arc::new(solikv_engine::ShardManager::new(shards));
    let engine = Arc::new(CommandEngine::new(shards, pubsub.clone()));
    engine.init_self_ref(Arc::downgrade(&engine));
    (engine, pubsub)
}

pub fn engine() -> (Arc<CommandEngine>, Arc<PubSubBroker>) {
    engine_with(2)
}

/// Wait until something accepts connections on `port`.
pub async fn wait_listening(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "nothing listens on {port}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A RESP server for `engine` on a fresh port.
pub async fn start_resp(
    engine: Arc<CommandEngine>,
    pubsub: Arc<PubSubBroker>,
    password: Option<&str>,
    limits: ConnLimits,
    tls: Option<rustls::ServerConfig>,
) -> u16 {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let password = password.map(|p| Arc::new(p.to_string()));
    tokio::spawn(async move {
        solikv_server::resp_server::run_with_limits(
            &addr, engine, pubsub, password, None, tls, limits,
        )
        .await
        .unwrap();
    });
    wait_listening(port).await;
    port
}

/// An open RESP server (no password) on a new engine.
pub async fn open_server() -> (u16, Arc<CommandEngine>) {
    let (engine, pubsub) = engine();
    let port = start_resp(engine.clone(), pubsub, None, ConnLimits::default(), None).await;
    (port, engine)
}

/// A REST server for `engine` on a fresh port.
pub async fn start_rest(
    engine: Arc<CommandEngine>,
    config: solikv_server::rest_server::RestConfig,
) -> u16 {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    tokio::spawn(async move {
        solikv_server::rest_server::run_with(&addr, engine, config)
            .await
            .unwrap();
    });
    wait_listening(port).await;
    port
}

/// The length of the complete RESP value at the start of `b`, if it is
/// all there.
pub fn frame_len(b: &[u8]) -> Option<usize> {
    let nl = b.windows(2).position(|w| w == b"\r\n")?;
    let head = nl + 2;
    let first = *b.first()?;
    let num = || -> Option<i64> { std::str::from_utf8(&b[1..nl]).ok()?.parse().ok() };
    match first {
        b'$' | b'=' | b'!' => {
            let n = num()?;
            if n < 0 {
                return Some(head);
            }
            let end = head + n as usize + 2;
            (b.len() >= end).then_some(end)
        }
        b'*' | b'~' | b'>' | b'%' | b'|' => {
            let n = num()?;
            if n < 0 {
                return Some(head);
            }
            let n = if first == b'%' || first == b'|' {
                n * 2
            } else {
                n
            };
            let mut off = head;
            for _ in 0..n {
                off += frame_len(&b[off..])?;
            }
            Some(off)
        }
        _ => Some(head),
    }
}

/// Encode a command as a RESP array of bulk strings.
pub fn encode(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

pub fn encode_str(args: &[&str]) -> Vec<u8> {
    let v: Vec<&[u8]> = args.iter().map(|a| a.as_bytes()).collect();
    encode(&v)
}

/// A raw RESP client over TCP or TLS.
pub struct Conn {
    pub s: solikv_server::tls::BoxStream,
    pub buf: Vec<u8>,
}

impl Conn {
    pub async fn connect(port: u16) -> Self {
        let s = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        Self::over(Box::new(s))
    }

    pub fn over(s: solikv_server::tls::BoxStream) -> Self {
        Self { s, buf: Vec::new() }
    }

    pub async fn send_raw(&mut self, b: &[u8]) {
        self.s.write_all(b).await.unwrap();
    }

    pub async fn send(&mut self, args: &[&str]) {
        self.send_raw(&encode_str(args)).await;
    }

    /// The next reply, or `None` if none came within `wait` (or the
    /// connection closed).
    pub async fn try_reply(&mut self, wait: Duration) -> Option<String> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            if let Some(n) = frame_len(&self.buf) {
                let frame: Vec<u8> = self.buf.drain(..n).collect();
                return Some(String::from_utf8_lossy(&frame).to_string());
            }
            let mut chunk = vec![0u8; 65536];
            match tokio::time::timeout_at(deadline, self.s.read(&mut chunk)).await {
                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
                Ok(Ok(n)) => self.buf.extend_from_slice(&chunk[..n]),
            }
        }
    }

    pub async fn reply(&mut self) -> String {
        self.try_reply(Duration::from_secs(10))
            .await
            .expect("a reply within 10 s")
    }

    pub async fn cmd(&mut self, args: &[&str]) -> String {
        self.send(args).await;
        self.try_reply(std::time::Duration::from_secs(10))
            .await
            .unwrap_or_else(|| panic!("no reply to {args:?}"))
    }

    /// Whether the server closes the connection within `wait` (whatever it
    /// sends before is discarded).
    pub async fn closed_within(&mut self, wait: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + wait;
        let mut chunk = vec![0u8; 65536];
        loop {
            match tokio::time::timeout_at(deadline, self.s.read(&mut chunk)).await {
                Ok(Ok(0)) | Ok(Err(_)) => return true,
                Ok(Ok(_)) => {}
                Err(_) => return false,
            }
        }
    }

    /// Exactly `n` bytes (after anything already buffered).
    pub async fn read_exact_bytes(&mut self, n: usize) -> Vec<u8> {
        while self.buf.len() < n {
            let mut chunk = vec![0u8; 65536];
            let got = tokio::time::timeout(Duration::from_secs(10), self.s.read(&mut chunk))
                .await
                .expect("bytes within 10 s")
                .unwrap();
            assert!(got > 0, "connection closed");
            self.buf.extend_from_slice(&chunk[..got]);
        }
        self.buf.drain(..n).collect()
    }

    /// One `\r\n`-terminated line, without its ending.
    pub async fn line(&mut self) -> String {
        loop {
            if let Some(nl) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let l: Vec<u8> = self.buf.drain(..nl + 2).collect();
                return String::from_utf8_lossy(&l[..nl]).to_string();
            }
            let mut chunk = vec![0u8; 65536];
            let got = tokio::time::timeout(Duration::from_secs(10), self.s.read(&mut chunk))
                .await
                .expect("a line within 10 s")
                .unwrap();
            assert!(got > 0, "connection closed");
            self.buf.extend_from_slice(&chunk[..got]);
        }
    }
}

/// Poll `f` until it holds, or panic after `timeout`.
pub async fn eventually<F, Fut>(timeout: Duration, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if f().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not reached in {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A CA and a certificate it signed for localhost / 127.0.0.1, written to
/// `dir` as `<tag>-ca.pem`, `<tag>-cert.pem`, `<tag>-key.pem`.
pub struct Pki {
    pub ca: std::path::PathBuf,
    pub cert: std::path::PathBuf,
    pub key: std::path::PathBuf,
    pub ca_der: Vec<u8>,
    pub cert_pem: String,
    pub key_pem: String,
}

pub fn pki(dir: &std::path::Path, tag: &str, cn: &str) -> Pki {
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
        SanType,
    };
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, format!("cov CA {tag}"));
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params
        .subject_alt_names
        .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
    params.distinguished_name.push(DnType::CommonName, cn);
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, &ca_cert, &ca_key).unwrap();
    let write = |name: &str, body: &str| {
        let p = dir.join(format!("{tag}-{name}"));
        std::fs::write(&p, body).unwrap();
        p
    };
    Pki {
        ca: write("ca.pem", &ca_cert.pem()),
        cert: write("cert.pem", &cert.pem()),
        key: write("key.pem", &key.serialize_pem()),
        ca_der: ca_cert.der().to_vec(),
        cert_pem: cert.pem(),
        key_pem: key.serialize_pem(),
    }
}

impl Pki {
    /// A rustls client trusting this CA, presenting this certificate or not.
    pub fn client(&self, with_cert: bool) -> Arc<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.ca_der.clone().into()).unwrap();
        let b = rustls::ClientConfig::builder().with_root_certificates(roots);
        Arc::new(if with_cert {
            let certs = pem::parse_many(self.cert_pem.as_bytes())
                .unwrap()
                .into_iter()
                .map(|p| p.contents().to_vec().into())
                .collect();
            let key = pem::parse(self.key_pem.as_bytes()).unwrap();
            let key = rustls::pki_types::PrivateKeyDer::Pkcs8(key.contents().to_vec().into());
            b.with_client_auth_cert(certs, key).unwrap()
        } else {
            b.with_no_client_auth()
        })
    }
}

/// TLS to 127.0.0.1:`port` with `cfg`.
pub async fn tls_connect(
    port: u16,
    cfg: Arc<rustls::ClientConfig>,
) -> std::io::Result<solikv_server::tls::BoxStream> {
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
    let name = rustls::pki_types::ServerName::IpAddress(
        "127.0.0.1".parse::<std::net::IpAddr>().unwrap().into(),
    );
    let s = tokio_rustls::TlsConnector::from(cfg)
        .connect(name, tcp)
        .await?;
    Ok(Box::new(s))
}

/// A private temporary directory, removed on drop.
pub struct Tmp(pub std::path::PathBuf);

impl Tmp {
    pub fn new(tag: &str) -> Self {
        static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "solikv-cov-{}-{}-{}",
            tag,
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }

    pub fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
