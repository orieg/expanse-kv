//! Mutual TLS conformance tests (`docs/PRD.md` §4.1, optional mTLS).
//!
//! The table in [`CONFORMANCE`] is written against the policy seam
//! (`expanse_kv::tls::ClientAuthPolicy` and `client_cert_verifier`), not
//! against the `WebPkiClientVerifier` it currently selects: a replacement
//! verifier selected by the same seam must produce the same outcomes.
//!
//! Certificates are generated at test time with the `openssl` CLI into a
//! temporary directory, as the other TLS tests in this crate do; no key
//! material is committed.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use expanse_kv::config::ServerConfig;
use expanse_kv::server::RunningServer;
use expanse_kv::tls::{ClientAuthPolicy, client_cert_verifier};
use rustls::RootCertStore;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn openssl(args: &[&str]) {
    let status = Command::new("openssl")
        .args(args)
        .status()
        .expect("run openssl");
    assert!(status.success(), "openssl {args:?} failed");
}

fn path_str(p: &Path) -> &str {
    p.to_str().expect("utf-8 temp path")
}

/// A throwaway PKI: a trusted CA that signs the server and a client
/// certificate, and an unrelated CA that signs a second client certificate.
struct Pki {
    dir: PathBuf,
    ca: PathBuf,
    server_cert: PathBuf,
    server_key: PathBuf,
    client: (PathBuf, PathBuf),
    rogue_client: (PathBuf, PathBuf),
}

impl Pki {
    fn generate() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-mtls-{}-{}",
            std::process::id(),
            DIR_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let make_ca = |name: &str| -> (PathBuf, PathBuf) {
            let cert = dir.join(format!("{name}.pem"));
            let key = dir.join(format!("{name}.key"));
            openssl(&[
                "req",
                "-x509",
                "-newkey",
                "ed25519",
                "-nodes",
                "-keyout",
                path_str(&key),
                "-out",
                path_str(&cert),
                "-days",
                "1",
                "-subj",
                &format!("/CN=expanse-kv-test-{name}"),
            ]);
            (cert, key)
        };
        let make_leaf = |name: &str, cn: &str, ext: &str, ca: &(PathBuf, PathBuf)| {
            let cert = dir.join(format!("{name}.pem"));
            let key = dir.join(format!("{name}.key"));
            let csr = dir.join(format!("{name}.csr"));
            let ext_path = dir.join(format!("{name}.cnf"));
            std::fs::write(&ext_path, ext).unwrap();
            openssl(&[
                "req",
                "-newkey",
                "ed25519",
                "-nodes",
                "-keyout",
                path_str(&key),
                "-out",
                path_str(&csr),
                "-subj",
                &format!("/CN={cn}"),
            ]);
            openssl(&[
                "x509",
                "-req",
                "-in",
                path_str(&csr),
                "-CA",
                path_str(&ca.0),
                "-CAkey",
                path_str(&ca.1),
                "-CAcreateserial",
                "-out",
                path_str(&cert),
                "-days",
                "1",
                "-extfile",
                path_str(&ext_path),
            ]);
            (cert, key)
        };

        let ca = make_ca("ca");
        let rogue_ca = make_ca("rogue-ca");
        let server = make_leaf(
            "server",
            "localhost",
            "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
            &ca,
        );
        let client_ext =
            "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n";
        let client = make_leaf("client", "expanse-kv-test-client", client_ext, &ca);
        let rogue_client = make_leaf(
            "rogue-client",
            "expanse-kv-rogue-client",
            client_ext,
            &rogue_ca,
        );

        Self {
            dir,
            ca: ca.0,
            server_cert: server.0,
            server_key: server.1,
            client,
            rogue_client,
        }
    }

    fn server_config(&self, tls_client_auth: ClientAuthPolicy) -> ServerConfig {
        ServerConfig {
            port: 0,
            tls_cert: Some(self.server_cert.clone()),
            tls_key: Some(self.server_key.clone()),
            tls_client_auth,
            ..ServerConfig::default()
        }
    }

    fn client_identity(&self, which: Client) -> Option<&(PathBuf, PathBuf)> {
        match which {
            Client::Anonymous => None,
            Client::TrustedCert => Some(&self.client),
            Client::WrongCaCert => Some(&self.rogue_client),
        }
    }
}

impl Drop for Pki {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Which client identity a case presents.
#[derive(Debug, Clone, Copy)]
enum Client {
    /// No client certificate.
    Anonymous,
    /// A client certificate signed by the CA the server trusts.
    TrustedCert,
    /// A client certificate signed by an unrelated CA.
    WrongCaCert,
}

/// Which policy a case configures; resolved against a generated [`Pki`].
#[derive(Debug, Clone, Copy)]
enum Policy {
    Disabled,
    Required,
    Optional,
}

impl Policy {
    fn resolve(self, pki: &Pki) -> ClientAuthPolicy {
        match self {
            Self::Disabled => ClientAuthPolicy::Disabled,
            Self::Required => ClientAuthPolicy::Required { ca: pki.ca.clone() },
            Self::Optional => ClientAuthPolicy::Optional { ca: pki.ca.clone() },
        }
    }
}

/// Expected result of a TLS handshake followed by `PING`.
#[derive(Debug, Clone, Copy)]
enum Outcome {
    /// The server answers `+PONG`.
    Pong,
    /// The connection fails with a TLS alert whose description contains this text.
    Rejected(&'static str),
}

/// The conformance table every client-certificate policy must satisfy.
const CONFORMANCE: &[(Policy, Client, Outcome)] = &[
    (Policy::Disabled, Client::Anonymous, Outcome::Pong),
    (Policy::Disabled, Client::TrustedCert, Outcome::Pong),
    (Policy::Disabled, Client::WrongCaCert, Outcome::Pong),
    (Policy::Required, Client::TrustedCert, Outcome::Pong),
    (
        Policy::Required,
        Client::Anonymous,
        Outcome::Rejected("CertificateRequired"),
    ),
    (
        Policy::Required,
        Client::WrongCaCert,
        Outcome::Rejected("UnknownCA"),
    ),
    (Policy::Optional, Client::Anonymous, Outcome::Pong),
    (Policy::Optional, Client::TrustedCert, Outcome::Pong),
    (
        Policy::Optional,
        Client::WrongCaCert,
        Outcome::Rejected("UnknownCA"),
    ),
];

fn ping_cmd() -> Vec<u8> {
    b"*1\r\n$4\r\nPING\r\n".to_vec()
}

/// Connects over TLS 1.3, sends `PING` and returns the reply bytes, or the
/// error text of the first failing step. Under TLS 1.3 the server verifies the
/// client certificate after the client finishes its side of the handshake, so
/// a rejection can surface on the first read rather than on `connect`.
async fn tls_ping(
    addr: std::net::SocketAddr,
    ca: &Path,
    identity: Option<&(PathBuf, PathBuf)>,
) -> Result<Vec<u8>, String> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(ca).unwrap() {
        roots.add(cert.unwrap()).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots);
    let client_cfg = match identity {
        None => builder.with_no_client_auth(),
        Some((cert, key)) => {
            let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let key = PrivateKeyDer::from_pem_file(key).unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
    };
    let connector = TlsConnector::from(Arc::new(client_cfg));
    let tcp = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
    let exchange = async {
        let mut tls = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .map_err(|e| format!("connect: {e}"))?;
        tls.write_all(&ping_cmd())
            .await
            .map_err(|e| format!("write: {e}"))?;
        let mut buf = [0u8; 64];
        let n = tls.read(&mut buf).await.map_err(|e| format!("read: {e}"))?;
        if n == 0 {
            return Err("read: EOF".to_string());
        }
        Ok(buf[..n].to_vec())
    };
    tokio::time::timeout(Duration::from_secs(10), exchange)
        .await
        .map_err(|_| "timed out".to_string())?
}

async fn run_case(pki: &Pki, policy: Policy, client: Client) -> Result<Vec<u8>, String> {
    let server = RunningServer::bind(&pki.server_config(policy.resolve(pki)))
        .await
        .unwrap();
    let addr = server.local_addr();
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(async move { server.serve(rx).await });
    let res = tls_ping(addr, &pki.ca, pki.client_identity(client)).await;
    tx.send(true).unwrap();
    handle.await.unwrap().unwrap();
    res
}

fn build_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn client_auth_policies_satisfy_conformance_table() {
    let pki = Pki::generate();
    let rt = build_rt();
    rt.block_on(async {
        for &(policy, client, expected) in CONFORMANCE {
            let res = run_case(&pki, policy, client).await;
            match (expected, &res) {
                (Outcome::Pong, Ok(reply)) => assert_eq!(
                    reply.as_slice(),
                    b"+PONG\r\n",
                    "{policy:?}/{client:?}: wrong reply"
                ),
                (Outcome::Rejected(alert), Err(msg)) => assert!(
                    msg.contains(alert),
                    "{policy:?}/{client:?}: expected alert `{alert}`, got `{msg}`"
                ),
                _ => panic!("{policy:?}/{client:?}: expected {expected:?}, got {res:?}"),
            }
        }
    });
}

#[test]
fn verifier_seam_offers_and_mandates_per_policy() {
    let pki = Pki::generate();
    let provider = || Arc::new(rustls::crypto::ring::default_provider());
    let cases = [
        (Policy::Disabled, false, false),
        (Policy::Required, true, true),
        (Policy::Optional, true, false),
    ];
    for (policy, offers, mandatory) in cases {
        let v = client_cert_verifier(&policy.resolve(&pki), provider()).unwrap();
        assert_eq!(
            v.offer_client_auth(),
            offers,
            "{policy:?} offer_client_auth"
        );
        if offers {
            assert_eq!(
                v.client_auth_mandatory(),
                mandatory,
                "{policy:?} client_auth_mandatory"
            );
        }
    }
}

#[test]
fn bind_fails_on_unreadable_or_empty_client_ca() {
    let pki = Pki::generate();
    let empty_ca = pki.dir.join("empty-ca.pem");
    std::fs::write(&empty_ca, "").unwrap();
    let rt = build_rt();
    rt.block_on(async {
        let missing = pki.dir.join("does-not-exist.pem");
        let Err(err) =
            RunningServer::bind(&pki.server_config(ClientAuthPolicy::Required { ca: missing }))
                .await
        else {
            panic!("bind must fail for a missing client CA");
        };
        assert!(err.contains("failed to open TLS client CA"), "{err}");

        let Err(err) =
            RunningServer::bind(&pki.server_config(ClientAuthPolicy::Optional { ca: empty_ca }))
                .await
        else {
            panic!("bind must fail for an empty client CA");
        };
        assert!(err.contains("no PEM certificates found"), "{err}");

        let no_tls = ServerConfig {
            port: 0,
            tls_client_auth: ClientAuthPolicy::Required { ca: pki.ca.clone() },
            ..ServerConfig::default()
        };
        let Err(err) = RunningServer::bind(&no_tls).await else {
            panic!("bind must fail when mTLS is set without a server certificate");
        };
        assert_eq!(err, "tls_client_auth requires tls_cert and tls_key");
    });
}
