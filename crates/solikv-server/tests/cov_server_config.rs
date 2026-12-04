//! `redis.conf` parsing (`config_file`) and the TLS material loader
//! (`tls`): quoting and escapes, directives and their errors, includes;
//! client-auth modes, key formats, the certificate CN reader, and the
//! outbound verifier that checks the CA and not the name.

mod cov_server_util;

use cov_server_util::*;
use solikv_server::config_file::{load, split_args};
use solikv_server::tls::{
    certificate_cn, load_certs, load_key, server_name, ClientAuth, Tls, TlsOptions,
};
use std::sync::Arc;

// ---------------------------------------------------------------- split_args

#[test]
fn double_quotes_take_c_escapes() {
    assert_eq!(
        split_args(r#"set "a\nb\rc\td\be\af" x"#).unwrap(),
        vec!["set", "a\nb\rc\td\u{8}e\u{7}f", "x"]
    );
    assert_eq!(split_args(r#""\x41\x7a""#).unwrap(), vec!["Az"]);
    // Not hex: kept as written.
    assert_eq!(split_args(r#""\xZZ""#).unwrap(), vec!["xZZ"]);
    // Any other escaped character is itself.
    assert_eq!(split_args(r#""\"\\\q""#).unwrap(), vec!["\"\\q"]);
    assert_eq!(
        split_args("\"abc\\").unwrap_err(),
        "unbalanced quotes".to_string()
    );
    assert_eq!(
        split_args(r#""abc"def"#).unwrap_err(),
        "closing quote must be followed by a space".to_string()
    );
}

#[test]
fn single_quotes_are_literal_but_for_an_escaped_quote() {
    assert_eq!(
        split_args(r"'it\'s' 'a\nb'").unwrap(),
        vec!["it's", "a\\nb"]
    );
    assert_eq!(split_args("'open").unwrap_err(), "unbalanced quotes");
    assert!(split_args("   ").unwrap().is_empty());
}

// ---------------------------------------------------------------- load

fn known(f: &str) -> bool {
    matches!(
        f,
        "port" | "rest-allowed-hosts" | "maxmemory" | "requirepass" | "dir"
    )
}

fn write(dir: &std::path::Path, name: &str, body: &str) -> std::path::PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, body).unwrap();
    p
}

#[test]
fn directives_become_flags() {
    let tmp = Tmp::new("conf");
    let inc_abs = write(&tmp.0, "abs.conf", "maxmemory 1mb\n");
    let main = write(
        &tmp.0,
        "main.conf",
        &format!(
            "port 7001\n\
             save 900 1\n\
             save \"\"\n\
             save 60 5\n\
             loglevel warning\n\
             daemonize no\n\
             cluster-enabled\n\
             solo yes\n\
             rest-allowed-hosts a.example b.example\n\
             include {}\n\
             requirepass \"p w\"\n",
            inc_abs.display()
        ),
    );
    assert_eq!(
        load(&main, &known).unwrap(),
        vec![
            "--port=7001",
            "--save=60 5",
            "--log-level=warn",
            "--cluster-enabled",
            "--solo",
            "--rest-allowed-hosts=a.example b.example",
            "--maxmemory=1mb",
            "--requirepass=p w",
        ]
    );

    for (level, flag) in [
        ("nothing", "--log-level=error"),
        ("verbose", "--log-level=debug"),
        ("trace", "--log-level=trace"),
    ] {
        let f = write(&tmp.0, "lvl.conf", &format!("loglevel {level}\n"));
        assert_eq!(load(&f, &known).unwrap(), vec![flag]);
    }
    let f = write(&tmp.0, "d.conf", "daemonize yes\n");
    assert_eq!(load(&f, &known).unwrap(), vec!["--daemon"]);
}

#[test]
fn bad_files_are_fatal_with_the_line() {
    let tmp = Tmp::new("conf-bad");
    let missing = tmp.0.join("nope.conf");
    let e = load(&missing, &known).unwrap_err();
    assert!(e.starts_with("Fatal error, can't open config file"), "{e}");

    for (body, why) in [
        (
            "appendonly maybe\n",
            "argument must be 'yes' or 'no', got 'maybe'",
        ),
        (
            "solo perhaps\n",
            "argument must be 'yes' or 'no', got 'perhaps'",
        ),
        ("client-output-buffer-limit\n", "wrong number of arguments"),
        ("port\n", "wrong number of arguments"),
        ("appendonly\n", "wrong number of arguments"),
        ("bind\n", "wrong number of arguments"),
        ("loglevel\n", "wrong number of arguments"),
        ("requirepass \"unterminated\n", "unbalanced quotes"),
    ] {
        let f = write(&tmp.0, "bad.conf", &format!("# leading comment\n\n{body}"));
        let e = load(&f, &known).unwrap_err();
        assert!(e.contains("*** FATAL CONFIG FILE ERROR ***"), "{e}");
        assert!(e.contains("at line 3 of"), "{e}");
        assert!(e.ends_with(why), "{body}: {e}");
    }
}

#[test]
fn includes_are_followed_once_and_not_too_deep() {
    let tmp = Tmp::new("conf-inc");
    // A cycle: each file once.
    write(&tmp.0, "a.conf", "port 1\ninclude b.conf\n");
    write(&tmp.0, "b.conf", "maxmemory 2\ninclude a.conf\n");
    assert_eq!(
        load(&tmp.0.join("a.conf"), &known).unwrap(),
        vec!["--port=1", "--maxmemory=2"]
    );
    // A chain of 20 distinct files.
    for i in 0..20 {
        write(
            &tmp.0,
            &format!("chain{i}.conf"),
            &format!("include chain{}.conf\n", i + 1),
        );
    }
    write(&tmp.0, "chain20.conf", "port 2\n");
    let e = load(&tmp.0.join("chain0.conf"), &known).unwrap_err();
    assert!(e.ends_with("includes nested too deeply"), "{e}");
    // A missing include is as fatal as a missing file.
    write(&tmp.0, "m.conf", "include missing.conf\n");
    let e = load(&tmp.0.join("m.conf"), &known).unwrap_err();
    assert!(e.contains("can't open config file"), "{e}");
}

// ---------------------------------------------------------------- tls

#[test]
fn client_auth_modes() {
    assert_eq!(ClientAuth::parse("YES").unwrap(), ClientAuth::Required);
    assert_eq!(ClientAuth::parse("optional").unwrap(), ClientAuth::Optional);
    assert_eq!(ClientAuth::parse("no").unwrap(), ClientAuth::No);
    assert_eq!(ClientAuth::parse("0").unwrap(), ClientAuth::No);
    assert_eq!(
        ClientAuth::parse("maybe").unwrap_err(),
        "expected yes, no or optional, got 'maybe'"
    );
}

fn opts(p: &Pki) -> TlsOptions {
    TlsOptions {
        cert: p.cert.clone(),
        key: p.key.clone(),
        ca: None,
        auth_clients: None,
        replication: false,
        cluster: false,
    }
}

#[test]
fn tls_options_that_cannot_work_are_refused() {
    let tmp = Tmp::new("tls-opts");
    let p = pki(&tmp.0, "o", "node");
    // Client certificates without a CA to check them against.
    let e = Tls::load(&TlsOptions {
        auth_clients: Some(ClientAuth::Required),
        ..opts(&p)
    })
    .err()
    .unwrap();
    assert!(
        e.starts_with("--tls-auth-clients needs --tls-ca-cert"),
        "{e}"
    );
    // TLS links without a CA.
    let e = Tls::load(&TlsOptions {
        replication: true,
        ..opts(&p)
    })
    .err()
    .unwrap();
    assert!(e.contains("need --tls-ca-cert"), "{e}");
    // Without a CA there is no outbound client.
    let t = Tls::load(&opts(&p)).unwrap();
    assert!(t.client.is_none() && t.replication_client().is_none());
    // With one, there is; and it says what it is without its contents.
    let t = Tls::load(&TlsOptions {
        ca: Some(p.ca.clone()),
        replication: true,
        ..opts(&p)
    })
    .unwrap();
    let out = t.replication_client().expect("an outbound client");
    assert_eq!(format!("{out:?}"), "Outbound(TLS)");
}

#[test]
fn pem_files_without_what_is_asked_for() {
    let tmp = Tmp::new("tls-pem");
    let p = pki(&tmp.0, "k", "node");
    // A key file read as certificates, and a certificate read as a key.
    let e = load_certs(&p.key).unwrap_err();
    assert!(e.starts_with("no certificate in"), "{e}");
    let e = load_key(&p.cert).unwrap_err();
    assert!(e.starts_with("no private key in"), "{e}");
    let e = load_certs(&tmp.0.join("absent.pem")).unwrap_err();
    assert!(e.starts_with("cannot read TLS certificate"), "{e}");
    // PKCS#1 and SEC1 keys are told apart by their PEM tag.
    for (tag, want) in [("RSA PRIVATE KEY", "pkcs1"), ("EC PRIVATE KEY", "sec1")] {
        let path = tmp.0.join("tagged.pem");
        let body = pem::encode(&pem::Pem::new(tag, vec![1u8, 2, 3]));
        std::fs::write(&path, body).unwrap();
        let key = load_key(&path).unwrap();
        let got = match key {
            rustls::pki_types::PrivateKeyDer::Pkcs1(k) => {
                assert_eq!(k.secret_pkcs1_der(), &[1, 2, 3]);
                "pkcs1"
            }
            rustls::pki_types::PrivateKeyDer::Sec1(k) => {
                assert_eq!(k.secret_sec1_der(), &[1, 2, 3]);
                "sec1"
            }
            _ => "other",
        };
        assert_eq!(got, want);
    }
}

#[test]
fn server_names_fall_back_to_a_placeholder() {
    use rustls::pki_types::ServerName;
    assert_eq!(
        server_name("[::1]"),
        ServerName::IpAddress("::1".parse::<std::net::IpAddr>().unwrap().into())
    );
    assert_eq!(
        server_name("node.example"),
        ServerName::try_from("node.example").unwrap()
    );
    assert_eq!(
        server_name("not a name!"),
        ServerName::try_from("solikv.invalid").unwrap()
    );
}

/// One DER element.
fn tlv(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    if body.len() < 0x80 {
        out.push(body.len() as u8);
    } else {
        out.push(0x82);
        out.extend_from_slice(&(body.len() as u16).to_be_bytes());
    }
    out.extend_from_slice(body);
    out
}

/// A certificate shell whose subject is `subject` (a DER element).
fn cert_with_subject(subject: Vec<u8>) -> Vec<u8> {
    let mut tbs = tlv(0xA0, &tlv(0x02, &[2])); // version
    tbs.extend(tlv(0x02, &[1])); // serial
    tbs.extend(tlv(0x30, &[])); // algorithm
    tbs.extend(tlv(0x30, &[])); // issuer
    tbs.extend(tlv(0x30, &[])); // validity
    tbs.extend(subject);
    tlv(0x30, &tlv(0x30, &tbs))
}

fn cn_attr(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut attr = tlv(0x06, &[0x55, 0x04, 0x03]);
    attr.extend(tlv(tag, value));
    tlv(0x30, &attr)
}

#[test]
fn the_common_name_reader_handles_odd_der() {
    let good = cert_with_subject(tlv(0x30, &tlv(0x31, &cn_attr(0x0C, b"alice"))));
    assert_eq!(certificate_cn(&good).as_deref(), Some("alice"));
    // A long-form length.
    let long = cert_with_subject(tlv(0x30, &tlv(0x31, &cn_attr(0x13, &[b'b'; 200]))));
    assert_eq!(certificate_cn(&long), Some("b".repeat(200)));
    // A BMPString CN is not read.
    let bmp = cert_with_subject(tlv(0x30, &tlv(0x31, &cn_attr(0x1E, b"\0a"))));
    assert_eq!(certificate_cn(&bmp), None);
    // Not a SEQUENCE outside, or inside.
    assert_eq!(certificate_cn(&tlv(0x31, &[])), None);
    assert_eq!(certificate_cn(&tlv(0x30, &tlv(0x31, &[]))), None);
    // A zero-length long form.
    assert_eq!(certificate_cn(&[0x30, 0x80]), None);
    // The subject is not a SEQUENCE.
    assert_eq!(certificate_cn(&cert_with_subject(tlv(0x31, &[]))), None);
    // A relative name that is not a SET.
    assert_eq!(
        certificate_cn(&cert_with_subject(tlv(0x30, &tlv(0x30, &[])))),
        None
    );
    // An attribute that is not a SEQUENCE.
    assert_eq!(
        certificate_cn(&cert_with_subject(tlv(0x30, &tlv(0x31, &tlv(0x04, b"x"))))),
        None
    );
    // An attribute that does not start with an OID.
    assert_eq!(
        certificate_cn(&cert_with_subject(tlv(
            0x30,
            &tlv(0x31, &tlv(0x30, &tlv(0x04, b"x")))
        ))),
        None
    );
    // No CN among the attributes.
    let mut org = tlv(0x06, &[0x55, 0x04, 0x0A]);
    org.extend(tlv(0x0C, b"Acme"));
    assert_eq!(
        certificate_cn(&cert_with_subject(tlv(0x30, &tlv(0x31, &tlv(0x30, &org))))),
        None
    );
}

/// The outbound verifier checks the chain against the CA and ignores the
/// name dialled; over TLS 1.2 too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_tls_checks_the_ca_not_the_name() {
    let tmp = Tmp::new("tls-out");
    let p = pki(&tmp.0, "srv", "srv");
    let t = Tls::load(&TlsOptions {
        ca: Some(p.ca.clone()),
        replication: true,
        ..opts(&p)
    })
    .unwrap();
    let out = t.replication_client().unwrap();

    // A TLS 1.2-only echo server with the same certificate.
    let certs = load_certs(&p.cert).unwrap();
    let key = load_key(&p.key).unwrap();
    let tls12 = rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS12])
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls12));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        while let Ok((s, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(mut tls) = acceptor.accept(s).await {
                    let mut b = [0u8; 4];
                    if tls.read_exact(&mut b).await.is_ok() {
                        let _ = tls.write_all(&b).await;
                    }
                }
            });
        }
    });

    // The certificate is for localhost / 127.0.0.1; the name dialled is
    // another one, which does not matter.
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let mut s = out.connect("elsewhere.example", tcp).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    s.write_all(b"ping").await.unwrap();
    let mut b = [0u8; 4];
    s.read_exact(&mut b).await.unwrap();
    assert_eq!(&b, b"ping");
    assert_eq!(
        s.get_ref().1.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_2)
    );

    // A certificate from another CA is refused.
    let other = pki(&tmp.0, "other", "other");
    let t2 = Tls::load(&TlsOptions {
        ca: Some(other.ca.clone()),
        replication: true,
        ..opts(&other)
    })
    .unwrap();
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    assert!(t2
        .replication_client()
        .unwrap()
        .connect("127.0.0.1", tcp)
        .await
        .is_err());
    // `connect` with TLS, through the shared helper.
    let mut s = solikv_server::tls::connect("127.0.0.1", port, Some(&out))
        .await
        .unwrap();
    s.write_all(b"pong").await.unwrap();
    s.read_exact(&mut b).await.unwrap();
    assert_eq!(&b, b"pong");
}
