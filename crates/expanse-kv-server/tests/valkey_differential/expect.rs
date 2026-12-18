//! Pins: the reply `expanse-kv` must give to a step, checked without Valkey.
//!
//! A pin is protocol-aware where RESP2 and RESP3 encode the same value
//! differently ([`Expect::Nil`], [`Expect::Pairs`], [`Expect::Score`],
//! [`Expect::Scored`]), so one pin serves a case run under either protocol.

use crate::reply::{Reply, info_has_field};
use crate::runner::substitute;

/// The pinned `expanse-kv` reply to one step.
#[derive(Debug, Clone, Copy)]
pub enum Expect {
    /// `+OK`.
    Ok,
    /// A simple string.
    Simple(&'static [u8]),
    /// An integer.
    Int(i64),
    /// An integer in `lo..=hi` (a TTL read at an unknown instant).
    IntIn(i64, i64),
    /// A bulk string; `{ns}` is replaced by the run namespace.
    Bulk(&'static [u8]),
    /// The protocol's nil: `$-1` under RESP2, `_` under RESP3.
    Nil,
    /// An error whose text starts with the given prefix.
    Err(&'static [u8]),
    /// An array, element by element.
    Arr(&'static [Expect]),
    /// An array whose elements match in any order.
    Bag(&'static [Expect]),
    /// Field/value pairs in any order: a flat array under RESP2, a map
    /// under RESP3.
    Pairs(&'static [(Expect, Expect)]),
    /// A score: a bulk string under RESP2, a double under RESP3.
    Score(&'static str),
    /// `ZRANGE ... WITHSCORES`, in order: a flat member/score array under
    /// RESP2, an array of `[member, double]` pairs under RESP3.
    Scored(&'static [(&'static [u8], &'static str)]),
    /// A predicate over the reply, with what it checks.
    Check(fn(&Reply) -> bool, &'static str),
    /// Not pinned. The reason says why: the PRD does not specify the reply
    /// and `expanse-kv`'s reply is not known to match Redis, so only a
    /// Valkey run settles it.
    Unpinned(&'static str),
}

fn score_value(s: &str) -> f64 {
    match s {
        "inf" | "+inf" => f64::INFINITY,
        "-inf" => f64::NEG_INFINITY,
        _ => s.parse().unwrap_or_else(|_| panic!("bad pinned score {s}")),
    }
}

/// Matches `items` against `n` pins in any order: `one(i, item)` says
/// whether pin `i` matches `item`. Greedy; the pins in a case are distinct
/// values, so greedy matching is exact.
fn bag<T>(items: &[T], n: usize, one: impl Fn(usize, &T) -> bool) -> bool {
    if items.len() != n {
        return false;
    }
    let mut used = vec![false; items.len()];
    (0..n).all(|p| {
        let hit = items
            .iter()
            .enumerate()
            .find(|(i, it)| !used[*i] && one(p, it));
        hit.map(|(i, _)| used[i] = true).is_some()
    })
}

impl Expect {
    /// A readable form of the pin for failure messages.
    pub fn describe(&self) -> String {
        match self {
            Self::Check(_, what) => format!("Check({what})"),
            Self::Err(p) => format!("Err({:?}...)", String::from_utf8_lossy(p)),
            Self::Bulk(b) => format!("Bulk({:?})", String::from_utf8_lossy(b)),
            Self::Simple(b) => format!("Simple({:?})", String::from_utf8_lossy(b)),
            other => format!("{other:?}"),
        }
    }

    /// `true` when `r` matches this pin under the given protocol.
    pub fn matches(&self, r: &Reply, resp3: bool, ns: &[u8]) -> bool {
        match *self {
            Self::Ok => *r == Reply::Simple(b"OK".to_vec()),
            Self::Simple(s) => *r == Reply::Simple(s.to_vec()),
            Self::Int(n) => *r == Reply::Int(n),
            Self::IntIn(lo, hi) => matches!(r, Reply::Int(v) if (lo..=hi).contains(v)),
            Self::Bulk(b) => *r == Reply::Bulk(Some(substitute(b, ns))),
            Self::Nil => {
                *r == if resp3 {
                    Reply::Null
                } else {
                    Reply::Bulk(None)
                }
            }
            Self::Err(p) => matches!(r, Reply::Error(m) if m.starts_with(p)),
            Self::Arr(pins) => match r {
                Reply::Array(Some(v)) => {
                    v.len() == pins.len()
                        && v.iter().zip(pins).all(|(x, p)| p.matches(x, resp3, ns))
                }
                _ => false,
            },
            Self::Bag(pins) => match r {
                Reply::Array(Some(v)) => bag(v, pins.len(), |i, x| pins[i].matches(x, resp3, ns)),
                _ => false,
            },
            Self::Pairs(pins) => match r.pairs() {
                Some((is_map, pairs)) if is_map == resp3 => bag(&pairs, pins.len(), |i, (k, v)| {
                    pins[i].0.matches(k, resp3, ns) && pins[i].1.matches(v, resp3, ns)
                }),
                _ => false,
            },
            Self::Score(s) => {
                if resp3 {
                    matches!(r, Reply::Double(d) if *d == score_value(s))
                } else {
                    *r == Reply::Bulk(Some(s.as_bytes().to_vec()))
                }
            }
            Self::Scored(pins) => match r {
                Reply::Array(Some(v)) if resp3 => {
                    v.len() == pins.len()
                        && v.iter().zip(pins).all(|(x, (m, s))| {
                            matches!(x, Reply::Array(Some(p)) if p.len() == 2
                                && p[0] == Reply::Bulk(Some(substitute(m, ns)))
                                && p[1] == Reply::Double(score_value(s)))
                        })
                }
                Reply::Array(Some(v)) => {
                    v.len() == pins.len() * 2
                        && v.chunks(2).zip(pins).all(|(c, (m, s))| {
                            c[0] == Reply::Bulk(Some(substitute(m, ns)))
                                && c[1] == Reply::Bulk(Some(s.as_bytes().to_vec()))
                        })
                }
                _ => false,
            },
            Self::Check(f, _) => f(r),
            Self::Unpinned(_) => true,
        }
    }
}

// --- Named predicates used by `Expect::Check` pins. ---

/// `HELLO` under RESP2: a flat array with `proto` 2.
pub fn hello_resp2(r: &Reply) -> bool {
    matches!(r, Reply::Array(Some(_))) && r.field(b"proto") == Some(&Reply::Int(2))
}

/// `HELLO` under RESP3: a map with `proto` 3.
pub fn hello_resp3(r: &Reply) -> bool {
    matches!(r, Reply::Map(_)) && r.field(b"proto") == Some(&Reply::Int(3))
}

/// A positive integer (`MEMORY USAGE` of an existing key).
pub fn positive_int(r: &Reply) -> bool {
    matches!(r, Reply::Int(n) if *n > 0)
}

/// `INFO` with a `redis_version` field.
pub fn info_server(r: &Reply) -> bool {
    r.text().is_some_and(|b| info_has_field(b, "redis_version"))
}

/// `INFO` carrying every persistence field `docs/PRD.md` §4.2 (`SAVE`,
/// `BGSAVE`, and `BGREWRITEAOF` execution) lists.
pub fn info_persistence(r: &Reply) -> bool {
    r.text().is_some_and(|b| {
        [
            "rdb_bgsave_in_progress",
            "rdb_last_save_time",
            "rdb_last_bgsave_status",
            "aof_rewrite_in_progress",
            "aof_last_bgrewrite_status",
            "bgsave_mode",
            "bgrewriteaof_mode",
        ]
        .iter()
        .all(|f| info_has_field(b, f))
    })
}
