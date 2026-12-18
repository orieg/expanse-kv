//! Owned RESP2/RESP3 replies and the per-step comparators.
//!
//! Every comparator except [`Cmp::Exact`] normalises one documented source of
//! legitimate difference and nothing else. None of them ignores a reply: each
//! still requires both replies to have the same shape, and an error to match
//! an error of the same kind.

use expanse_kv_core::resp::{ParseStatus, RespFrame, parse_frame};

/// An owned, comparable RESP reply.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    /// `+...`
    Simple(Vec<u8>),
    /// `-...` or RESP3 `!...`
    Error(Vec<u8>),
    /// `:...`
    Int(i64),
    /// `$...`; `None` is the RESP2 nil bulk string `$-1`.
    Bulk(Option<Vec<u8>>),
    /// `*...`; `None` is the RESP2 nil array `*-1`.
    Array(Option<Vec<Reply>>),
    /// RESP3 null `_`.
    Null,
    /// RESP3 boolean `#t` / `#f`.
    Bool(bool),
    /// RESP3 double `,...`.
    Double(f64),
    /// RESP3 big number `(...`.
    BigNumber(Vec<u8>),
    /// RESP3 verbatim string `=...`: format tag and payload.
    Verbatim([u8; 3], Vec<u8>),
    /// RESP3 map `%...`, in wire order.
    Map(Vec<(Reply, Reply)>),
    /// RESP3 set `~...`, in wire order.
    Set(Vec<Reply>),
    /// RESP3 push `>...`.
    Push(Vec<Reply>),
}

impl Reply {
    fn from_frame(frame: &RespFrame<'_>) -> Self {
        match frame {
            RespFrame::SimpleString(s) => Self::Simple(s.to_vec()),
            RespFrame::SimpleError(e) | RespFrame::BulkError(e) => Self::Error(e.to_vec()),
            RespFrame::Integer(n) => Self::Int(*n),
            RespFrame::BulkString(b) => Self::Bulk(Some(b.to_vec())),
            RespFrame::NullBulkString => Self::Bulk(None),
            RespFrame::NullArray => Self::Array(None),
            RespFrame::Null => Self::Null,
            RespFrame::Boolean(b) => Self::Bool(*b),
            RespFrame::Double(d) => Self::Double(*d),
            RespFrame::BigNumber(n) => Self::BigNumber(n.to_vec()),
            RespFrame::VerbatimString { format, data } => Self::Verbatim(*format, data.to_vec()),
            RespFrame::Array(items) => {
                Self::Array(Some(items.iter().map(Self::from_frame).collect()))
            }
            RespFrame::Map(pairs) => Self::Map(
                pairs
                    .iter()
                    .map(|(k, v)| (Self::from_frame(k), Self::from_frame(v)))
                    .collect(),
            ),
            RespFrame::Set(items) => Self::Set(items.iter().map(Self::from_frame).collect()),
            RespFrame::Push(items) => Self::Push(items.iter().map(Self::from_frame).collect()),
        }
    }

    /// Parses exactly one reply from `wire`.
    pub fn parse(wire: &[u8]) -> Result<Self, String> {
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
    pub fn error_kind(msg: &[u8]) -> &[u8] {
        msg.split(|b| *b == b' ').next().unwrap_or_default()
    }

    /// The payload of a bulk or verbatim string.
    pub fn text(&self) -> Option<&[u8]> {
        match self {
            Self::Bulk(Some(b)) | Self::Verbatim(_, b) => Some(b),
            _ => None,
        }
    }

    /// The field/value pairs of a RESP3 map or of a RESP2 flat array of
    /// even length, tagged with which of the two it was.
    pub fn pairs(&self) -> Option<(bool, Vec<(&Reply, &Reply)>)> {
        match self {
            Self::Map(p) => Some((true, p.iter().map(|(k, v)| (k, v)).collect())),
            Self::Array(Some(flat)) if flat.len() % 2 == 0 => {
                Some((false, flat.chunks(2).map(|c| (&c[0], &c[1])).collect()))
            }
            _ => None,
        }
    }

    /// The value of the map or flat-array field named `key`.
    pub fn field(&self, key: &[u8]) -> Option<&Reply> {
        self.pairs()?.1.into_iter().find_map(|(k, v)| match k {
            Self::Bulk(Some(name)) | Self::Simple(name) if name == key => Some(v),
            _ => None,
        })
    }
}

/// How a reply pair is compared. Every mode other than `Exact` normalises
/// exactly one documented source of difference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmp {
    /// Structurally equal, error text included.
    Exact,
    /// Structurally equal, except that two errors match when their first
    /// word (`ERR`, `WRONGTYPE`, `EXECABORT`, ...) matches, at any depth.
    /// Error text is not part of the compatibility contract.
    ErrorKind,
    /// Like [`Cmp::ErrorKind`], with top-level array or set elements compared
    /// as a multiset (`KEYS` and `SCAN` promise no order).
    Unordered,
    /// Field/value pairs compared as a multiset: a RESP2 flat array of even
    /// length, or a RESP3 map (`HGETALL` and `HSCAN` promise no order). Both
    /// replies must use the same container.
    Pairs,
    /// Integers equal within the stated tolerance (`TTL` in seconds, `PTTL`
    /// in milliseconds: the two servers read the clock at different
    /// instants). Negative sentinels (`-1` no TTL, `-2` no key) are exact.
    Within(i64),
    /// `INFO` bodies are implementation-specific: both replies must be
    /// well-formed `INFO` text (bulk or RESP3 verbatim) carrying every listed
    /// field. Field values and other fields are not compared.
    Info(&'static [&'static str]),
    /// `HELLO` carries server identity (name, version, connection id, mode,
    /// role, modules) that differs by design: same container type and the
    /// same `proto` value are required; identity fields are not compared.
    Hello,
    /// `MEMORY USAGE` byte counts depend on each server's allocator and
    /// encoding: both positive integers, or both the same nil or error kind.
    MemoryBytes,
}

pub fn loose_eq(a: &Reply, b: &Reply) -> bool {
    fn all(x: &[Reply], y: &[Reply]) -> bool {
        x.len() == y.len() && x.iter().zip(y).all(|(p, q)| loose_eq(p, q))
    }
    match (a, b) {
        (Reply::Error(x), Reply::Error(y)) => Reply::error_kind(x) == Reply::error_kind(y),
        (Reply::Array(Some(x)), Reply::Array(Some(y)))
        | (Reply::Set(x), Reply::Set(y))
        | (Reply::Push(x), Reply::Push(y)) => all(x, y),
        (Reply::Map(x), Reply::Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|((k1, v1), (k2, v2))| loose_eq(k1, k2) && loose_eq(v1, v2))
        }
        _ => a == b,
    }
}

fn sort_key(r: &Reply) -> String {
    format!("{r:?}")
}

fn same_multiset(x: &[Reply], y: &[Reply]) -> bool {
    let mut x = x.to_vec();
    let mut y = y.to_vec();
    x.sort_by_key(sort_key);
    y.sort_by_key(sort_key);
    x.len() == y.len() && x.iter().zip(&y).all(|(p, q)| loose_eq(p, q))
}

/// `true` when `body` is `INFO` text: `# Section` headers, `field:value`
/// lines and blank lines, CRLF- or LF-separated.
fn is_info_body(body: &[u8]) -> bool {
    body.split(|b| *b == b'\n').all(|line| {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        line.is_empty() || line.starts_with(b"#") || line.contains(&b':')
    })
}

/// `true` when the `INFO` text `body` has a `field:` line.
pub fn info_has_field(body: &[u8], field: &str) -> bool {
    body.split(|b| *b == b'\n')
        .any(|line| line.starts_with(field.as_bytes()) && line.get(field.len()) == Some(&b':'))
}

/// Compares one parsed reply pair under `cmp`.
pub fn agree(cmp: Cmp, a: &Reply, b: &Reply) -> bool {
    match cmp {
        Cmp::Exact => a == b,
        Cmp::ErrorKind => loose_eq(a, b),
        Cmp::Unordered => match (a, b) {
            (Reply::Array(Some(x)), Reply::Array(Some(y))) | (Reply::Set(x), Reply::Set(y)) => {
                same_multiset(x, y)
            }
            _ => loose_eq(a, b),
        },
        Cmp::Pairs => match (a.pairs(), b.pairs()) {
            (Some((map_a, x)), Some((map_b, y))) if map_a == map_b => {
                let flat = |p: Vec<(&Reply, &Reply)>| {
                    p.into_iter()
                        .map(|(k, v)| Reply::Array(Some(vec![k.clone(), v.clone()])))
                        .collect::<Vec<_>>()
                };
                same_multiset(&flat(x), &flat(y))
            }
            _ => loose_eq(a, b),
        },
        Cmp::Within(tol) => match (a, b) {
            (Reply::Int(x), Reply::Int(y)) if *x >= 0 && *y >= 0 => (x - y).abs() <= tol,
            _ => loose_eq(a, b),
        },
        Cmp::Info(fields) => match (a.text(), b.text()) {
            (Some(x), Some(y)) => {
                is_info_body(x)
                    && is_info_body(y)
                    && fields
                        .iter()
                        .all(|f| info_has_field(x, f) && info_has_field(y, f))
            }
            _ => loose_eq(a, b),
        },
        Cmp::Hello => match (a.pairs(), b.pairs()) {
            (Some((map_a, _)), Some((map_b, _))) => {
                map_a == map_b
                    && a.field(b"proto").is_some()
                    && a.field(b"proto") == b.field(b"proto")
            }
            _ => loose_eq(a, b),
        },
        Cmp::MemoryBytes => match (a, b) {
            (Reply::Int(x), Reply::Int(y)) => *x > 0 && *y > 0,
            _ => loose_eq(a, b),
        },
    }
}

/// Compares one wire reply pair. `Ok(())` when they agree under `cmp`;
/// otherwise a description of the disagreement.
pub fn compare(cmp: Cmp, ours: &[u8], theirs: &[u8]) -> Result<(), String> {
    let a = Reply::parse(ours).map_err(|e| format!("expanse-kv: {e}"))?;
    let b = Reply::parse(theirs).map_err(|e| format!("valkey: {e}"))?;
    if agree(cmp, &a, &b) {
        Ok(())
    } else {
        Err(format!(
            "expanse-kv {:?} != valkey {:?} (under {cmp:?})",
            String::from_utf8_lossy(ours),
            String::from_utf8_lossy(theirs)
        ))
    }
}
