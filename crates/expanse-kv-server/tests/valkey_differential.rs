//! Differential harness against a running Valkey server (`AGENTS.md` §3.1).
//!
//! Skipped, with a printed notice, unless `VALKEY_URL` is set to the
//! `host:port` of a Valkey server the caller controls. When set, every
//! [`Case`] in [`CASES`] runs on one connection to a fresh in-process
//! `expanse-kv` server and on one connection to Valkey, and each reply pair
//! is compared under the step's [`Cmp`] mode.
//!
//! ```text
//! VALKEY_URL=127.0.0.1:6379 cargo test -p expanse-kv --test valkey_differential -- --nocapture
//! ```
//!
//! Every key a case touches carries the per-run namespace `{ns}`, so the
//! harness never reads or writes another key on the Valkey server and
//! deletes its own keys after each case. Glob metacharacters never appear in
//! the namespace, so a pattern's edge case is the part after `{ns}`.
//!
//! Adding a case is one [`CASES`] entry. Each entry's `note` records the
//! ambiguity it settles and, once a run against Valkey has passed, which
//! Valkey version settled it (`AGENTS.md` §3.1).

use std::time::{SystemTime, UNIX_EPOCH};

use expanse_kv::config::ServerConfig;
use expanse_kv::server::RunningServer;
use expanse_kv_core::resp::{
    ParseStatus, RespFrame, encode_array_header, encode_bulk_string, parse_frame,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

/// Environment variable naming the Valkey server (`host:port`).
const VALKEY_URL: &str = "VALKEY_URL";

/// Token replaced by the per-run key namespace in every argument.
const NS: &[u8] = b"{ns}";

/// How a reply pair is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cmp {
    /// Structurally equal, error text included.
    Exact,
    /// Structurally equal, except that two errors match when their first
    /// word (`ERR`, `WRONGTYPE`, `EXECABORT`, ...) matches, at any depth.
    /// Error text is not part of the compatibility contract.
    ErrorKind,
    /// Like [`Cmp::ErrorKind`], with top-level array elements compared as a
    /// multiset (`KEYS` and `SCAN` promise no order).
    Unordered,
}

/// One step of a case.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// Send a command; compare the replies.
    Cmd(&'static [&'static [u8]], Cmp),
    /// Iterate `SCAN 0 MATCH <pattern> COUNT 100` to cursor `0` and compare
    /// the collected keys as a multiset. Cursors are not compared: they are
    /// opaque and differ between implementations.
    ScanMatch(&'static [u8]),
}

/// A named command script.
#[derive(Debug, Clone, Copy)]
struct Case {
    name: &'static str,
    /// The ambiguity this case settles and its current status.
    note: &'static str,
    steps: &'static [Step],
}

use Cmp::{ErrorKind, Exact, Unordered};
use Step::{Cmd, ScanMatch};

/// The differential cases. One entry per behaviour.
const CASES: &[Case] = &[
    Case {
        name: "glob_close_bracket_first_in_class",
        note: "docs/PRD.md §4.2: `]` immediately after `[` or `[^` is a literal \
               class member in expanse-kv. Unverified against Valkey.",
        steps: &[
            Cmd(&[b"SET", b"{ns}]", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}a", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}b", b"1"], Exact),
            Cmd(&[b"KEYS", b"{ns}[]a]"], Unordered),
            Cmd(&[b"KEYS", b"{ns}[^]a]"], Unordered),
            Cmd(&[b"KEYS", b"{ns}[]]"], Unordered),
            ScanMatch(b"{ns}[]a]"),
            ScanMatch(b"{ns}[^]a]"),
        ],
    },
    Case {
        name: "glob_reversed_range",
        note: "docs/PRD.md §4.2: a reversed range `[z-a]` swaps its endpoints in \
               expanse-kv. Unverified against Valkey.",
        steps: &[
            Cmd(&[b"SET", b"{ns}a", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}m", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}z", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}-", b"1"], Exact),
            Cmd(&[b"KEYS", b"{ns}[z-a]"], Unordered),
            Cmd(&[b"KEYS", b"{ns}[^z-a]"], Unordered),
            ScanMatch(b"{ns}[z-a]"),
        ],
    },
    Case {
        name: "glob_unclosed_bracket",
        note: "docs/PRD.md §4.2: an unclosed `[` never matches in expanse-kv, not \
               even the key spelled like the pattern. Unverified against Valkey.",
        steps: &[
            Cmd(&[b"SET", b"{ns}bada", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}bad[abc", b"1"], Exact),
            Cmd(&[b"SET", b"{ns}bad", b"1"], Exact),
            Cmd(&[b"KEYS", b"{ns}bad[abc"], Unordered),
            Cmd(&[b"KEYS", b"{ns}bad["], Unordered),
            ScanMatch(b"{ns}bad[abc"),
        ],
    },
    Case {
        name: "set_option_validation",
        note: "docs/PRD.md §4.2: live SET rejects NX+XX, two TTL flags, KEEPTTL \
               with a TTL flag, and EXAT/PXAT <= 0. Unverified against Valkey; \
               error kinds compared, error text not.",
        steps: &[
            Cmd(&[b"SET", b"{ns}k", b"v", b"NX", b"XX"], ErrorKind),
            Cmd(
                &[b"SET", b"{ns}k", b"v", b"EX", b"10", b"PX", b"5000"],
                ErrorKind,
            ),
            Cmd(
                &[b"SET", b"{ns}k", b"v", b"EX", b"10", b"KEEPTTL"],
                ErrorKind,
            ),
            Cmd(&[b"SET", b"{ns}k", b"v", b"EXAT", b"0"], ErrorKind),
            Cmd(&[b"SET", b"{ns}k", b"v", b"PXAT", b"-5"], ErrorKind),
            Cmd(&[b"SET", b"{ns}k", b"v", b"EX", b"0"], ErrorKind),
            Cmd(&[b"EXISTS", b"{ns}k"], Exact),
            Cmd(&[b"SET", b"{ns}k", b"v1", b"NX", b"GET"], ErrorKind),
            Cmd(&[b"SET", b"{ns}k", b"v2", b"NX", b"GET"], ErrorKind),
            Cmd(
                &[b"SET", b"{ns}k", b"v3", b"XX", b"KEEPTTL", b"GET"],
                ErrorKind,
            ),
            Cmd(&[b"GET", b"{ns}k"], Exact),
        ],
    },
    Case {
        name: "incr_on_signed_decimal_strings",
        note: "The engine parses INCR operands with Rust's i64 parser, which \
               accepts a leading `+`. Unverified against Valkey.",
        steps: &[
            Cmd(&[b"SET", b"{ns}n", b"+5"], Exact),
            Cmd(&[b"INCR", b"{ns}n"], ErrorKind),
            Cmd(&[b"SET", b"{ns}m", b"-0"], Exact),
            Cmd(&[b"INCR", b"{ns}m"], ErrorKind),
            Cmd(&[b"SET", b"{ns}w", b" 1"], Exact),
            Cmd(&[b"INCR", b"{ns}w"], ErrorKind),
        ],
    },
    Case {
        name: "multi_queue_time_errors",
        note: "docs/PRD.md §4.2: an unknown or wrong-arity command queued in MULTI \
               makes EXEC return EXECABORT and discards the queue. Unverified \
               against Valkey; error kinds compared, error text not.",
        steps: &[
            Cmd(&[b"MULTI"], Exact),
            Cmd(&[b"SET", b"{ns}a", b"1"], Exact),
            Cmd(&[b"NO_SUCH_CMD", b"x"], ErrorKind),
            Cmd(&[b"EXEC"], ErrorKind),
            Cmd(&[b"GET", b"{ns}a"], Exact),
            Cmd(&[b"MULTI"], Exact),
            Cmd(&[b"SET", b"{ns}b", b"2"], Exact),
            Cmd(&[b"SET", b"{ns}only_key"], ErrorKind),
            Cmd(&[b"EXEC"], ErrorKind),
            Cmd(&[b"GET", b"{ns}b"], Exact),
        ],
    },
    Case {
        name: "multi_exec_time_error_does_not_abort",
        note: "A command that fails only when executed (INCR on a non-integer) \
               does not abort the transaction: EXEC returns its error in place \
               and the other commands apply. Unverified against Valkey.",
        steps: &[
            Cmd(&[b"SET", b"{ns}s", b"text"], Exact),
            Cmd(&[b"MULTI"], Exact),
            Cmd(&[b"INCR", b"{ns}s"], Exact),
            Cmd(&[b"SET", b"{ns}t", b"1"], Exact),
            Cmd(&[b"EXEC"], ErrorKind),
            Cmd(&[b"GET", b"{ns}t"], Exact),
        ],
    },
];

/// An owned, comparable RESP reply.
#[derive(Debug, Clone, PartialEq)]
enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
    /// RESP3 and other frames, kept as their re-encoded bytes.
    Other(Vec<u8>),
}

impl Reply {
    fn from_frame(frame: &RespFrame<'_>) -> Self {
        match frame {
            RespFrame::SimpleString(s) => Self::Simple(s.to_vec()),
            RespFrame::SimpleError(e) | RespFrame::BulkError(e) => Self::Error(e.to_vec()),
            RespFrame::Integer(n) => Self::Int(*n),
            RespFrame::BulkString(b) => Self::Bulk(Some(b.to_vec())),
            RespFrame::NullBulkString | RespFrame::Null => Self::Bulk(None),
            RespFrame::NullArray => Self::Array(None),
            RespFrame::Array(items) => {
                Self::Array(Some(items.iter().map(Self::from_frame).collect()))
            }
            other => {
                let mut out = Vec::new();
                expanse_kv_core::resp::encode_frame(other, &mut out);
                Self::Other(out)
            }
        }
    }

    /// Parses exactly one reply from `wire`.
    fn parse(wire: &[u8]) -> Result<Self, String> {
        match parse_frame(wire) {
            Ok(ParseStatus::Complete { frame, consumed }) if consumed == wire.len() => {
                Ok(Self::from_frame(&frame))
            }
            Ok(ParseStatus::Complete { consumed, .. }) => Err(format!(
                "{} trailing bytes after one reply",
                wire.len() - consumed
            )),
            Ok(ParseStatus::Incomplete) => Err("incomplete reply".into()),
            Err(e) => Err(format!("malformed reply: {e}")),
        }
    }

    /// The first word of an error (`ERR`, `WRONGTYPE`, ...).
    fn error_kind(msg: &[u8]) -> &[u8] {
        msg.split(|b| *b == b' ').next().unwrap_or_default()
    }
}

fn loose_eq(a: &Reply, b: &Reply) -> bool {
    match (a, b) {
        (Reply::Error(x), Reply::Error(y)) => Reply::error_kind(x) == Reply::error_kind(y),
        (Reply::Array(Some(x)), Reply::Array(Some(y))) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| loose_eq(p, q))
        }
        _ => a == b,
    }
}

fn sort_key(r: &Reply) -> String {
    format!("{r:?}")
}

/// Compares one reply pair. `Ok(())` when they agree under `cmp`; otherwise
/// a description of the disagreement.
fn compare(cmp: Cmp, ours: &[u8], theirs: &[u8]) -> Result<(), String> {
    let a = Reply::parse(ours).map_err(|e| format!("expanse-kv: {e}"))?;
    let b = Reply::parse(theirs).map_err(|e| format!("valkey: {e}"))?;
    let agree = match cmp {
        Cmp::Exact => a == b,
        Cmp::ErrorKind => loose_eq(&a, &b),
        Cmp::Unordered => match (&a, &b) {
            (Reply::Array(Some(x)), Reply::Array(Some(y))) => {
                let mut x = x.clone();
                let mut y = y.clone();
                x.sort_by_key(sort_key);
                y.sort_by_key(sort_key);
                x.len() == y.len() && x.iter().zip(&y).all(|(p, q)| loose_eq(p, q))
            }
            _ => loose_eq(&a, &b),
        },
    };
    if agree {
        Ok(())
    } else {
        Err(format!(
            "expanse-kv {:?} != valkey {:?}",
            String::from_utf8_lossy(ours),
            String::from_utf8_lossy(theirs)
        ))
    }
}

/// Replaces every `{ns}` in `arg` with `ns`.
fn substitute(arg: &[u8], ns: &[u8]) -> Vec<u8> {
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

/// Reads `VALKEY_URL`: `Ok(None)` when unset or empty (skip), the address
/// when it is `host:port`, and an error for anything else, so a typo fails
/// loudly instead of skipping (`AGENTS.md` §8.1).
fn valkey_addr(raw: Option<String>) -> Result<Option<String>, String> {
    let Some(raw) = raw else { return Ok(None) };
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let addr = raw.strip_prefix("redis://").unwrap_or(raw);
    match addr.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.parse::<u16>().is_ok() => {
            Ok(Some(addr.to_string()))
        }
        _ => Err(format!("{VALKEY_URL}={raw:?} is not host:port")),
    }
}

fn encode_cmd(args: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_array_header(args.len(), &mut out);
    for a in args {
        encode_bulk_string(a, &mut out);
    }
    out
}

/// One RESP2 client connection.
struct Client(TcpStream);

impl Client {
    async fn connect(addr: &str) -> Self {
        let stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|e| panic!("connect {addr}: {e}"));
        Self(stream)
    }

    async fn call(&mut self, args: &[Vec<u8>]) -> Vec<u8> {
        self.0.write_all(&encode_cmd(args)).await.expect("write");
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            if let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&buf) {
                assert_eq!(consumed, buf.len(), "server sent an unrequested reply");
                return buf;
            }
            let n = self.0.read(&mut chunk).await.expect("read");
            assert!(n > 0, "connection closed mid-reply");
            buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// All keys matching `pattern`, via `SCAN` to cursor `0`, as a RESP array.
    async fn scan_all(&mut self, pattern: &[u8]) -> Vec<u8> {
        let mut keys = Vec::new();
        let mut cursor = b"0".to_vec();
        loop {
            let args = [
                b"SCAN".to_vec(),
                cursor.clone(),
                b"MATCH".to_vec(),
                pattern.to_vec(),
                b"COUNT".to_vec(),
                b"100".to_vec(),
            ];
            let wire = self.call(&args).await;
            let Ok(Reply::Array(Some(parts))) = Reply::parse(&wire) else {
                // An error reply is the comparison's result.
                return wire;
            };
            let [Reply::Bulk(Some(next)), Reply::Array(Some(batch))] = parts.as_slice() else {
                panic!("malformed SCAN reply {:?}", String::from_utf8_lossy(&wire));
            };
            for k in batch {
                let Reply::Bulk(Some(k)) = k else {
                    panic!("non-bulk SCAN key {k:?}");
                };
                keys.push(k.clone());
            }
            if next.as_slice() == b"0" {
                break;
            }
            cursor = next.clone();
        }
        encode_cmd(&keys)
    }

    /// Deletes every key under `ns`.
    async fn cleanup(&mut self, ns: &[u8]) {
        let mut pattern = ns.to_vec();
        pattern.push(b'*');
        let wire = self.scan_all(&pattern).await;
        if let Ok(Reply::Array(Some(keys))) = Reply::parse(&wire) {
            for k in keys {
                if let Reply::Bulk(Some(k)) = k {
                    let _ = self.call(&[b"DEL".to_vec(), k]).await;
                }
            }
        }
    }
}

/// Runs `case` on both servers and returns every disagreement.
async fn run_case(case: &Case, ours: &str, theirs: &str, ns: &[u8]) -> Vec<String> {
    let mut a = Client::connect(ours).await;
    let mut b = Client::connect(theirs).await;
    let mut failures = Vec::new();
    for (i, step) in case.steps.iter().enumerate() {
        let (label, cmp, ra, rb) = match *step {
            Step::Cmd(args, cmp) => {
                let args: Vec<Vec<u8>> = args.iter().map(|a| substitute(a, ns)).collect();
                let label = args
                    .iter()
                    .map(|a| String::from_utf8_lossy(a).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ");
                (label, cmp, a.call(&args).await, b.call(&args).await)
            }
            Step::ScanMatch(pattern) => {
                let p = substitute(pattern, ns);
                let label = format!("SCAN MATCH {}", String::from_utf8_lossy(&p));
                (
                    label,
                    Cmp::Unordered,
                    a.scan_all(&p).await,
                    b.scan_all(&p).await,
                )
            }
        };
        if let Err(why) = compare(cmp, &ra, &rb) {
            failures.push(format!("{} step {i} `{label}`: {why}", case.name));
        }
    }
    // A failed case may leave a MULTI open; DISCARD's own reply is ignored.
    let _ = a.call(&[b"DISCARD".to_vec()]).await;
    let _ = b.call(&[b"DISCARD".to_vec()]).await;
    a.cleanup(ns).await;
    b.cleanup(ns).await;
    failures
}

/// A fresh namespace per run, so concurrent or repeated runs never share keys.
fn run_namespace() -> Vec<u8> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("ekv-diff:{}:{nanos}:", std::process::id()).into_bytes()
}

/// Starts an in-process `expanse-kv` server on an ephemeral port.
async fn start_expanse() -> (String, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let cfg = ServerConfig {
        port: 0,
        ..ServerConfig::default()
    };
    let server = RunningServer::bind(&cfg).await.expect("bind");
    let addr = server.local_addr().to_string();
    let (stop, rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = server.serve(rx).await;
    });
    (addr, stop, handle)
}

/// Runs every case against a fresh `expanse-kv` server and the reference
/// server at `reference`, printing one line per case. Returns every
/// disagreement.
fn run_all(reference: Option<String>, ns: &[u8]) -> Vec<String> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let (ours, stop, handle) = start_expanse().await;
        // With no reference, a second expanse-kv server stands in for it.
        let (theirs, second) = match reference {
            Some(addr) => (addr, None),
            None => {
                let (addr, stop2, handle2) = start_expanse().await;
                (addr, Some((stop2, handle2)))
            }
        };
        let mut failures = Vec::new();
        for case in CASES {
            let f = run_case(case, &ours, &theirs, ns).await;
            println!(
                "{} {}: {}",
                if f.is_empty() { "AGREE" } else { "DIFFER" },
                case.name,
                case.note
            );
            failures.extend(f);
        }
        stop.send(true).expect("stop");
        let _ = handle.await;
        if let Some((stop2, handle2)) = second {
            stop2.send(true).expect("stop");
            let _ = handle2.await;
        }
        failures
    })
}

#[test]
fn differential_against_valkey() {
    let valkey = match valkey_addr(std::env::var(VALKEY_URL).ok()) {
        Ok(Some(addr)) => addr,
        Ok(None) => {
            println!(
                "SKIPPED differential_against_valkey: {VALKEY_URL} is not set. \
                 Set it to the host:port of a Valkey server to run {} cases.",
                CASES.len()
            );
            return;
        }
        Err(e) => panic!("{e}"),
    };
    let failures = run_all(Some(valkey), &run_namespace());
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with Valkey:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Exercises the runner end to end with a second `expanse-kv` server as the
/// reference: every case must agree with itself, which catches scripts that
/// hang, leak keys or parse replies wrongly before a Valkey run depends on
/// them. It says nothing about Valkey compatibility.
#[test]
fn runner_agrees_with_itself_when_both_sides_are_expanse_kv() {
    let failures = run_all(None, &run_namespace());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn compare_accepts_equal_replies() {
    assert_eq!(compare(Exact, b"+OK\r\n", b"+OK\r\n"), Ok(()));
    assert_eq!(compare(Exact, b"$-1\r\n", b"$-1\r\n"), Ok(()));
    assert_eq!(
        compare(
            Exact,
            b"*2\r\n:1\r\n$1\r\na\r\n",
            b"*2\r\n:1\r\n$1\r\na\r\n"
        ),
        Ok(())
    );
}

#[test]
fn compare_rejects_differing_replies() {
    assert!(compare(Exact, b"+OK\r\n", b"$-1\r\n").is_err());
    assert!(compare(Exact, b":1\r\n", b":0\r\n").is_err());
    assert!(compare(Exact, b"$1\r\na\r\n", b"$1\r\nb\r\n").is_err());
    // A nil bulk and a nil array are different replies.
    assert!(compare(Exact, b"$-1\r\n", b"*-1\r\n").is_err());
    // Under ErrorKind, non-error values must still match exactly.
    assert!(compare(ErrorKind, b":1\r\n", b":2\r\n").is_err());
    // Order matters unless the step says otherwise.
    let ab = b"*2\r\n$1\r\na\r\n$1\r\nb\r\n";
    let ba = b"*2\r\n$1\r\nb\r\n$1\r\na\r\n";
    assert!(compare(Exact, ab, ba).is_err());
    assert_eq!(compare(Unordered, ab, ba), Ok(()));
    assert!(compare(Unordered, ab, b"*1\r\n$1\r\na\r\n").is_err());
}

#[test]
fn compare_matches_errors_by_kind_not_text() {
    let ours = b"-ERR unknown command 'NO_SUCH_CMD'\r\n";
    let theirs = b"-ERR unknown command 'NO_SUCH_CMD', with args beginning with: 'x' \r\n";
    assert!(compare(Exact, ours, theirs).is_err());
    assert_eq!(compare(ErrorKind, ours, theirs), Ok(()));
    // Different kinds never match.
    assert!(compare(ErrorKind, b"-ERR syntax error\r\n", b"-WRONGTYPE x\r\n").is_err());
    assert!(compare(ErrorKind, b"-EXECABORT a\r\n", b"-ERR a\r\n").is_err());
    // An error never matches a value.
    assert!(compare(ErrorKind, b"-ERR x\r\n", b"+OK\r\n").is_err());
    // Errors nested in an EXEC reply are matched by kind too.
    assert_eq!(
        compare(
            ErrorKind,
            b"*2\r\n-ERR not an integer\r\n+OK\r\n",
            b"*2\r\n-ERR value is not an integer or out of range\r\n+OK\r\n"
        ),
        Ok(())
    );
}

#[test]
fn compare_reports_malformed_replies_by_side() {
    let e = compare(Exact, b"+OK", b"+OK\r\n").expect_err("incomplete");
    assert!(e.starts_with("expanse-kv:"), "{e}");
    let e = compare(Exact, b"+OK\r\n", b"+OK\r\n+OK\r\n").expect_err("trailing");
    assert!(e.starts_with("valkey:"), "{e}");
}

#[test]
fn namespace_substitution_and_env_parsing() {
    assert_eq!(substitute(b"{ns}[]a]", b"x:1:"), b"x:1:[]a]");
    assert_eq!(substitute(b"{ns}a{ns}", b"p:"), b"p:ap:");
    assert_eq!(substitute(b"plain", b"p:"), b"plain");

    assert_eq!(valkey_addr(None), Ok(None));
    assert_eq!(valkey_addr(Some("  ".into())), Ok(None));
    assert_eq!(
        valkey_addr(Some("127.0.0.1:6379".into())),
        Ok(Some("127.0.0.1:6379".into()))
    );
    assert_eq!(
        valkey_addr(Some("redis://valkey:6380".into())),
        Ok(Some("valkey:6380".into()))
    );
    assert!(valkey_addr(Some("6379".into())).is_err());
    assert!(valkey_addr(Some("host:port".into())).is_err());
}

#[test]
fn every_case_is_namespaced_and_documented() {
    let mut names = std::collections::BTreeSet::new();
    for case in CASES {
        assert!(names.insert(case.name), "duplicate case {}", case.name);
        assert!(!case.note.is_empty(), "{} has no note", case.name);
        for step in case.steps {
            let keyed = match step {
                Step::Cmd(args, _) => {
                    // Argument 1 is the key for every command used here except
                    // MULTI/EXEC/DISCARD and the unknown-command probe.
                    let cmd = args[0];
                    matches!(cmd, b"MULTI" | b"EXEC" | b"DISCARD" | b"NO_SUCH_CMD")
                        || args.get(1).is_some_and(|k| k.starts_with(NS))
                }
                Step::ScanMatch(p) => p.starts_with(NS),
            };
            assert!(keyed, "{}: step {step:?} escapes the namespace", case.name);
        }
    }
}
