//! Drives cases against servers and records one transcript per side.
//!
//! Running and judging are separate: [`run_case`] executes a case on every
//! side, step by step and side by side, and returns transcripts; the pin
//! check and the differential comparison are pure functions over them.

use std::time::Duration;

use expanse_kv::config::ServerConfig;
use expanse_kv::server::RunningServer;
use expanse_kv_core::resp::{ParseStatus, encode_array_header, encode_bulk_string, parse_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::cases::{Case, Profile, Step};
use crate::reply::Reply;

/// Token replaced by the per-run key namespace in every argument.
pub const NS: &[u8] = b"{ns}";

/// The password of every `Profile::RequirePass` server, `expanse-kv` and
/// Valkey alike. It guards only a disposable test server.
pub const REQUIREPASS: &[u8] = b"ekv-diff-requirepass";

/// Upper bound on one reply; a server that stalls fails the run loudly.
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on `SCAN` iterations, so a cursor that never returns to `0`
/// fails instead of looping.
const MAX_SCAN_ITERATIONS: usize = 10_000;

/// Replaces every `{ns}` in `arg` with `ns`.
pub fn substitute(arg: &[u8], ns: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(arg.len() + ns.len());
    let mut i = 0;
    while i < arg.len() {
        if arg[i..].starts_with(NS) {
            out.extend_from_slice(ns);
            i += NS.len();
        } else {
            out.push(arg[i]);
            i += 1;
        }
    }
    out
}

pub fn encode_cmd(args: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_array_header(args.len(), &mut out);
    for a in args {
        encode_bulk_string(a, &mut out);
    }
    out
}

fn owned(args: &[&[u8]]) -> Vec<Vec<u8>> {
    args.iter().map(|a| a.to_vec()).collect()
}

fn label(args: &[Vec<u8>]) -> String {
    args.iter()
        .map(|a| String::from_utf8_lossy(a).into_owned())
        .collect::<Vec<_>>()
        .join(" ")
}

/// One client connection.
pub struct Client(TcpStream);

impl Client {
    pub async fn connect(addr: &str) -> Self {
        let stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|e| panic!("connect {addr}: {e}"));
        Self(stream)
    }

    pub async fn call(&mut self, args: &[Vec<u8>]) -> Vec<u8> {
        self.0.write_all(&encode_cmd(args)).await.expect("write");
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            if let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&buf) {
                assert_eq!(consumed, buf.len(), "server sent an unrequested reply");
                return buf;
            }
            let n = tokio::time::timeout(REPLY_TIMEOUT, self.0.read(&mut chunk))
                .await
                .expect("reply timed out")
                .expect("read");
            assert!(n > 0, "connection closed mid-reply");
            buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// Sends `QUIT`, reads its reply, and checks that the server then
    /// closes the connection. A connection left open is reported as a
    /// harness error reply, which never matches a server reply.
    async fn quit(&mut self) -> Vec<u8> {
        let reply = self.call(&[b"QUIT".to_vec()]).await;
        let mut probe = [0u8; 64];
        match tokio::time::timeout(Duration::from_secs(2), self.0.read(&mut probe)).await {
            Ok(Ok(0)) | Ok(Err(_)) => reply,
            _ => b"-HARNESS connection still open after QUIT\r\n".to_vec(),
        }
    }

    /// Iterates `<prefix> <cursor> <opts>` to cursor `0` and returns every
    /// collected element as one RESP array. Cursors are not returned: they
    /// are opaque and differ between implementations. An error reply is
    /// returned as is.
    pub async fn scan_all(&mut self, prefix: &[Vec<u8>], opts: &[Vec<u8>]) -> Vec<u8> {
        let mut items = Vec::new();
        let mut cursor = b"0".to_vec();
        for _ in 0..MAX_SCAN_ITERATIONS {
            let mut args = prefix.to_vec();
            args.push(cursor.clone());
            args.extend_from_slice(opts);
            let wire = self.call(&args).await;
            let Ok(Reply::Array(Some(parts))) = Reply::parse(&wire) else {
                return wire;
            };
            let [Reply::Bulk(Some(next)), Reply::Array(Some(batch))] = parts.as_slice() else {
                panic!("malformed SCAN reply {:?}", String::from_utf8_lossy(&wire));
            };
            for item in batch {
                let Reply::Bulk(Some(item)) = item else {
                    panic!("non-bulk SCAN element {item:?}");
                };
                items.push(item.clone());
            }
            if next.as_slice() == b"0" {
                return encode_cmd(&items);
            }
            cursor = next.clone();
        }
        panic!("SCAN did not return to cursor 0 in {MAX_SCAN_ITERATIONS} iterations");
    }
}

/// A server a case runs against.
#[derive(Debug, Clone)]
pub enum Side {
    /// In-process `expanse-kv` servers: one without a password and one
    /// started with `--requirepass` [`REQUIREPASS`].
    Expanse { default: String, pass: String },
    /// A Valkey server. `Profile::RequirePass` cases set and clear its
    /// `requirepass` with `CONFIG SET` around the case.
    Valkey { addr: String },
}

impl Side {
    fn addr(&self, profile: Profile) -> &str {
        match (self, profile) {
            (Self::Expanse { pass, .. }, Profile::RequirePass) => pass,
            (Self::Expanse { default, .. }, _) => default,
            (Self::Valkey { addr }, _) => addr,
        }
    }
}

/// One recorded reply.
#[derive(Debug, Clone)]
pub struct Record {
    /// Index into the case's steps; `None` for the `HELLO 3` that opens a
    /// RESP3 run.
    pub step: Option<usize>,
    pub label: String,
    pub wire: Vec<u8>,
    /// Whether the reply is in RESP3 encoding (an iterated scan never is:
    /// the harness collects it into a RESP2 array).
    pub resp3: bool,
}

/// One side's connection for one case.
struct Session {
    client: Client,
    addr: String,
    resp3: bool,
}

impl Session {
    async fn start(side: &Side, case: &Case, resp3: bool) -> (Self, Option<Vec<u8>>) {
        let addr = side.addr(case.profile).to_string();
        if let (Side::Valkey { .. }, Profile::RequirePass) = (side, case.profile) {
            let mut admin = Client::connect(&addr).await;
            let args = owned(&[b"CONFIG", b"SET", b"requirepass", REQUIREPASS]);
            let reply = admin.call(&args).await;
            assert_eq!(
                reply,
                b"+OK\r\n",
                "CONFIG SET requirepass failed: {}",
                String::from_utf8_lossy(&reply)
            );
        }
        let mut session = Self {
            client: Client::connect(&addr).await,
            addr,
            resp3: false,
        };
        let hello = if resp3 {
            let reply = session.client.call(&owned(&[b"HELLO", b"3"])).await;
            session.resp3 = !reply.starts_with(b"-");
            Some(reply)
        } else {
            None
        };
        (session, hello)
    }

    /// Runs one step; `None` for [`Step::Sleep`], which the caller performs
    /// once for every side.
    async fn step(&mut self, step: &Step, ns: &[u8]) -> Option<(String, Vec<u8>)> {
        match *step {
            Step::Cmd { args, .. } => {
                let args: Vec<Vec<u8>> = args.iter().map(|a| substitute(a, ns)).collect();
                let wire = self.client.call(&args).await;
                let is_hello = args[0].eq_ignore_ascii_case(b"HELLO");
                if is_hello && !wire.starts_with(b"-") {
                    match args.get(1).map(Vec::as_slice) {
                        Some(b"3") => self.resp3 = true,
                        Some(b"2") => self.resp3 = false,
                        _ => {}
                    }
                }
                Some((label(&args), wire))
            }
            Step::Scan { prefix, opts, .. } => {
                let prefix: Vec<Vec<u8>> = prefix.iter().map(|a| substitute(a, ns)).collect();
                let opts: Vec<Vec<u8>> = opts.iter().map(|a| substitute(a, ns)).collect();
                let wire = self.client.scan_all(&prefix, &opts).await;
                Some((
                    format!("{} <cursor> {} (iterated)", label(&prefix), label(&opts)),
                    wire,
                ))
            }
            Step::Quit => {
                let wire = self.client.quit().await;
                // Later steps run on a new connection in the same protocol.
                self.client = Client::connect(&self.addr).await;
                if self.resp3 {
                    let reply = self.client.call(&owned(&[b"HELLO", b"3"])).await;
                    assert!(!reply.starts_with(b"-"), "HELLO 3 after QUIT failed");
                }
                Some(("QUIT".into(), wire))
            }
            Step::Sleep(_) => None,
        }
    }

    /// Leaves no transaction open and no key under `ns` behind, and on
    /// Valkey clears the `requirepass` a `Profile::RequirePass` case set.
    async fn finish(mut self, side: &Side, case: &Case, ns: &[u8]) {
        let _ = self.client.call(&owned(&[b"DISCARD"])).await;
        let mut c = Client::connect(&self.addr).await;
        if case.profile == Profile::RequirePass {
            let reply = c.call(&owned(&[b"AUTH", REQUIREPASS])).await;
            assert_eq!(reply, b"+OK\r\n", "cleanup AUTH failed");
        }
        let mut pattern = ns.to_vec();
        pattern.push(b'*');
        let wire = c
            .scan_all(&owned(&[b"SCAN"]), &[b"MATCH".to_vec(), pattern])
            .await;
        if let Ok(Reply::Array(Some(keys))) = Reply::parse(&wire) {
            for k in keys {
                if let Reply::Bulk(Some(k)) = k {
                    let _ = c.call(&[b"DEL".to_vec(), k]).await;
                }
            }
        }
        if let (Side::Valkey { .. }, Profile::RequirePass) = (side, case.profile) {
            let reply = c
                .call(&owned(&[b"CONFIG", b"SET", b"requirepass", b""]))
                .await;
            assert_eq!(reply, b"+OK\r\n", "clearing requirepass failed");
        }
    }
}

/// Runs `case` under one protocol on every side in `sides`, step by step,
/// and returns one transcript per side, aligned record by record.
pub async fn run_case(case: &Case, resp3: bool, sides: &[&Side], ns: &[u8]) -> Vec<Vec<Record>> {
    let mut sessions = Vec::new();
    let mut transcripts = Vec::new();
    for side in sides {
        let (session, hello) = Session::start(side, case, resp3).await;
        let mut t = Vec::new();
        if let Some(wire) = hello {
            t.push(Record {
                step: None,
                label: "HELLO 3 (protocol setup)".into(),
                wire,
                resp3: session.resp3,
            });
        }
        sessions.push(session);
        transcripts.push(t);
    }
    for (i, step) in case.steps.iter().enumerate() {
        if let Step::Sleep(ms) = *step {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            continue;
        }
        for (s, t) in sessions.iter_mut().zip(&mut transcripts) {
            if let Some((label, wire)) = s.step(step, ns).await {
                // The harness re-encodes an iterated scan as a RESP2 array.
                let resp3 = s.resp3 && !matches!(step, Step::Scan { .. });
                t.push(Record {
                    step: Some(i),
                    label,
                    wire,
                    resp3,
                });
            }
        }
    }
    for (s, side) in sessions.into_iter().zip(sides) {
        s.finish(side, case, ns).await;
    }
    transcripts
}

/// A fresh namespace per run, so concurrent or repeated runs never share keys.
pub fn run_namespace() -> Vec<u8> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("ekv-diff:{}:{nanos}:", std::process::id()).into_bytes()
}

/// A running in-process `expanse-kv` server.
pub struct Server {
    pub addr: String,
    stop: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

impl Server {
    /// Starts a server on an ephemeral loopback port.
    pub async fn start(requirepass: Option<&[u8]>) -> Self {
        let cfg = ServerConfig {
            port: 0,
            requirepass: requirepass.map(|p| String::from_utf8(p.to_vec()).expect("utf8")),
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.expect("bind");
        let addr = server.local_addr().to_string();
        let (stop, rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            let _ = server.serve(rx).await;
        });
        Self { addr, stop, handle }
    }

    pub async fn stop(self) {
        self.stop.send(true).expect("stop");
        let _ = self.handle.await;
    }
}

/// An `expanse-kv` [`Side`]: a default and a `requirepass` server.
pub struct ExpansePair(Server, Server);

impl ExpansePair {
    pub async fn start() -> Self {
        Self(
            Server::start(None).await,
            Server::start(Some(REQUIREPASS)).await,
        )
    }

    pub fn side(&self) -> Side {
        Side::Expanse {
            default: self.0.addr.clone(),
            pass: self.1.addr.clone(),
        }
    }

    pub async fn stop(self) {
        self.0.stop().await;
        self.1.stop().await;
    }
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
}
