//! The case catalogue: hand-written [`CASES`], the generated `SET` option
//! matrix ([`set_matrix`]), and the registry of deliberate differences
//! ([`DIVERGENCES`]).
//!
//! Adding a case is one [`CASES`] entry. Each step carries a comparator
//! (how the `expanse-kv` and Valkey replies are compared) and a pin (the
//! reply `expanse-kv` must give, checked in CI without Valkey).

use crate::expect::{
    Expect, hello_resp2, hello_resp3, info_persistence, info_server, positive_int,
};
use crate::reply::Cmp;

use Cmp::{ErrorKind, Exact, Unordered};
use Expect as E;

/// Which servers a case may run against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    /// Touches only keys under the run namespace; safe on any Valkey.
    Shared,
    /// Reads or clears the whole keyspace (`DBSIZE`, `FLUSHDB`). Runs
    /// against Valkey only when `VALKEY_DISPOSABLE=1`.
    Disposable,
    /// Needs a server with `requirepass` set: the in-process `expanse-kv`
    /// started with `--requirepass`, and on Valkey a `CONFIG SET
    /// requirepass` set before the case and cleared after it. Runs against
    /// Valkey only when `VALKEY_DISPOSABLE=1`.
    RequirePass,
}

/// The protocols a case runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protos {
    /// Once under RESP2 and once after `HELLO 3`.
    Both,
    /// RESP2 only: the case switches protocol itself, or authenticates
    /// before any `HELLO 3` could succeed.
    Resp2,
}

/// One step of a case.
#[derive(Debug, Clone, Copy)]
pub enum Step {
    /// Send a command; compare the replies under `cmp`; pin ours to `pin`.
    Cmd {
        args: &'static [&'static [u8]],
        cmp: Cmp,
        pin: Expect,
    },
    /// Iterate `<prefix> <cursor> <opts>` to cursor `0` and compare the
    /// collected elements as a multiset ([`Cmp::Unordered`]), or as
    /// field/value pairs ([`Cmp::Pairs`]) when `pairs` is set. Cursor values
    /// are never compared: they are opaque and differ by implementation.
    Scan {
        prefix: &'static [&'static [u8]],
        opts: &'static [&'static [u8]],
        pairs: bool,
        pin: Expect,
    },
    /// Send `QUIT`, require `+OK` and a closed connection, then reconnect
    /// in the same protocol for the remaining steps.
    Quit,
    /// Sleep this many milliseconds (once, for every side).
    Sleep(u64),
}

impl Step {
    /// The comparator for this step's reply pair.
    pub fn cmp(&self) -> Cmp {
        match *self {
            Self::Cmd { cmp, .. } => cmp,
            Self::Scan { pairs: true, .. } => Cmp::Pairs,
            Self::Scan { .. } => Cmp::Unordered,
            Self::Quit | Self::Sleep(_) => Cmp::Exact,
        }
    }

    /// The pin for this step's `expanse-kv` reply.
    pub fn pin(&self) -> Expect {
        match *self {
            Self::Cmd { pin, .. } | Self::Scan { pin, .. } => pin,
            Self::Quit => E::Ok,
            Self::Sleep(_) => E::Unpinned("a sleep has no reply"),
        }
    }

    /// The command words and arguments this step sends.
    pub fn words(&self) -> Vec<&'static [u8]> {
        match *self {
            Self::Cmd { args, .. } => args.to_vec(),
            Self::Scan { prefix, opts, .. } => prefix.iter().chain(opts).copied().collect(),
            Self::Quit => vec![b"QUIT"],
            Self::Sleep(_) => Vec::new(),
        }
    }
}

/// A named command script.
#[derive(Debug, Clone, Copy)]
pub struct Case {
    pub name: &'static str,
    /// The behaviour this case settles and where it is specified.
    pub note: &'static str,
    pub profile: Profile,
    pub protos: Protos,
    /// The id of the [`DIVERGENCES`] entry this case exercises. A
    /// disagreement in a marked case is reported as an expected divergence,
    /// not a failure.
    pub divergence: Option<&'static str>,
    pub steps: &'static [Step],
}

impl Case {
    const fn new(name: &'static str, note: &'static str, steps: &'static [Step]) -> Self {
        Self {
            name,
            note,
            profile: Profile::Shared,
            protos: Protos::Both,
            divergence: None,
            steps,
        }
    }

    const fn profile(mut self, profile: Profile) -> Self {
        self.profile = profile;
        self
    }

    const fn resp2_only(mut self) -> Self {
        self.protos = Protos::Resp2;
        self
    }

    const fn diverges(mut self, id: &'static str) -> Self {
        self.divergence = Some(id);
        self
    }
}

/// How a documented difference is exercised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exercise {
    /// By the cases whose `divergence` names this entry.
    Cases,
    /// By a step comparator that normalises it; the reason names which.
    Normalised(&'static str),
    /// Not observable over the wire against a default Valkey; the reason
    /// says why.
    NotOverTheWire(&'static str),
}

/// A deliberate or not-yet-verified difference from Redis behaviour that
/// `docs/PRD.md` documents.
#[derive(Debug, Clone, Copy)]
pub struct Divergence {
    pub id: &'static str,
    /// The `docs/PRD.md` section that documents it.
    pub prd: &'static str,
    pub what: &'static str,
    pub exercise: Exercise,
}

/// Every difference from Redis behaviour that `docs/PRD.md` §4.2 and §4.3
/// document, and how this harness treats it.
pub const DIVERGENCES: &[Divergence] = &[
    Divergence {
        id: "command-docs-minimal",
        prd: "docs/PRD.md §4.2 Connection / Server: `COMMAND DOCS` (minimal)",
        what: "`COMMAND DOCS` returns an empty array (RESP2) or map (RESP3)",
        exercise: Exercise::Cases,
    },
    Divergence {
        id: "info-persistence-fields",
        prd: "docs/PRD.md §4.2 `SAVE`, `BGSAVE`, and `BGREWRITEAOF` execution",
        what: "`INFO` carries `bgsave_mode` and `bgrewriteaof_mode`",
        exercise: Exercise::Normalised(
            "Cmp::Info compares only the listed fields; the extra fields are \
             pinned on expanse-kv by the info_sections case",
        ),
    },
    Divergence {
        id: "save-bgsave-overlap-rejected",
        prd: "docs/PRD.md §4.2 `SAVE`, `BGSAVE`, and `BGREWRITEAOF` execution",
        what: "concurrent `SAVE`/`SAVE`, `SAVE`/`BGSAVE` and overlapping \
               `BGREWRITEAOF` are rejected with `-ERR ... already in progress`",
        exercise: Exercise::NotOverTheWire(
            "needs two requests that overlap in time, which one scripted \
             connection cannot produce deterministically, and SAVE writes the \
             Valkey server's own dump file; pinned by the server crate's \
             persistence tests",
        ),
    },
    Divergence {
        id: "aof-fault-err-not-misconf",
        prd: "docs/PRD.md §4.3 item 3",
        what: "a failed AOF write returns `-ERR AOF append failed` and later \
               writes `-ERR AOF is in error state`, where Redis returns `-MISCONF`",
        exercise: Exercise::NotOverTheWire(
            "needs an injected AOF I/O failure; neither server can be driven \
             into it over the wire",
        ),
    },
    Divergence {
        id: "multi-deferred-persistence-commands",
        prd: "docs/PRD.md §4.3 item 5",
        what: "`BGREWRITEAOF`, `SAVE` and `BGSAVE` queued in `MULTI` are deferred \
               until the transaction commits",
        exercise: Exercise::NotOverTheWire(
            "the difference is in when the file is written, not in any reply, \
             and the commands write the Valkey server's own files",
        ),
    },
    Divergence {
        id: "aof-user-space-buffering",
        prd: "docs/PRD.md §4.3 item 2",
        what: "under `everysec` and `no`, acknowledged writes can be lost on a \
               process crash",
        exercise: Exercise::NotOverTheWire("crash durability has no reply to compare"),
    },
];

// --- Pin and step shorthands. ---

const OK: Expect = E::Ok;
const NIL: Expect = E::Nil;
const QUEUED: Expect = E::Simple(b"QUEUED");
const EMPTY: Expect = E::Arr(&[]);

const fn int(n: i64) -> Expect {
    E::Int(n)
}
const fn bulk(b: &'static [u8]) -> Expect {
    E::Bulk(b)
}
const fn err(prefix: &'static [u8]) -> Expect {
    E::Err(prefix)
}

/// Error-text prefixes. Redis documents the kind (first word); the rest of
/// each prefix is pinned on `expanse-kv` only.
const WRONGTYPE: &[u8] = b"WRONGTYPE Operation against a key holding the wrong kind of value";
const ARITY: &[u8] = b"ERR wrong number of arguments";
const SYNTAX: &[u8] = b"ERR syntax error";
const NOT_INT: &[u8] = b"ERR value is not an integer or out of range";
/// The `ERR` kind alone, where `expanse-kv`'s error text differs from the
/// Redis text (invalid scores and ranges, non-integer `EX` and `COUNT`):
/// the kind is the compatibility contract, the text is not.
const ERR: &[u8] = b"ERR ";
const OVERFLOW: &[u8] = b"ERR increment or decrement would overflow";
const BIT_OFFSET: &[u8] = b"ERR bit offset is not an integer or out of range";
const BIT_VALUE: &[u8] = b"ERR bit is not an integer or out of range";
const UNKNOWN: &[u8] = b"ERR unknown command";
const EXECABORT: &[u8] = b"EXECABORT Transaction discarded because of previous errors.";
const EXECABORT_ARITY: &[u8] =
    b"EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command";
const WRONGPASS: &[u8] = b"WRONGPASS invalid password";
const NOAUTH: &[u8] = b"NOAUTH";
const INVALID_EXPIRE: &[u8] = b"ERR invalid expire time in 'set' command";
/// The command name that follows varies.
const INVALID_EXPIRE_ANY: &[u8] = b"ERR invalid expire time in '";
const I64_MAX: &[u8] = b"9223372036854775807";
const I64_MIN: &[u8] = b"-9223372036854775808";
const INVALID_CURSOR: &[u8] = b"ERR invalid cursor";
const NOPROTO: &[u8] = b"NOPROTO";
const HELLO_NOT_INT: &[u8] = b"ERR Protocol version is not an integer or out of range";
const AUTH_NO_PASSWORD: &[u8] = b"ERR AUTH <password> called without any password configured";

/// `INFO persistence` fields Valkey and `expanse-kv` both carry.
const PERSISTENCE_FIELDS: &[&str] = &[
    "rdb_bgsave_in_progress",
    "rdb_last_save_time",
    "rdb_last_bgsave_status",
    "aof_rewrite_in_progress",
    "aof_last_bgrewrite_status",
];

/// Exact comparison.
const fn x(args: &'static [&'static [u8]], pin: Expect) -> Step {
    Step::Cmd {
        args,
        cmp: Exact,
        pin,
    }
}

/// Error-kind comparison (error text is not compared).
const fn k(args: &'static [&'static [u8]], pin: Expect) -> Step {
    Step::Cmd {
        args,
        cmp: ErrorKind,
        pin,
    }
}

/// Explicit comparator.
const fn c(args: &'static [&'static [u8]], cmp: Cmp, pin: Expect) -> Step {
    Step::Cmd { args, cmp, pin }
}

/// `SCAN`/`KEYS`-style iteration compared as a multiset of keys.
const fn scan(opts: &'static [&'static [u8]], pin: Expect) -> Step {
    Step::Scan {
        prefix: &[b"SCAN"],
        opts,
        pairs: false,
        pin,
    }
}

/// `HSCAN` iteration compared as field/value pairs.
const fn hscan(
    prefix: &'static [&'static [u8]],
    opts: &'static [&'static [u8]],
    pin: Expect,
) -> Step {
    Step::Scan {
        prefix,
        opts,
        pairs: true,
        pin,
    }
}

/// The hand-written differential cases. One entry per behaviour.
pub const CASES: &[Case] = &[
    // --- Connection / server ---
    Case::new(
        "ping_echo",
        "docs/PRD.md §4.2 PING, ECHO: replies and arity.",
        &[
            x(&[b"PING"], E::Simple(b"PONG")),
            x(&[b"PING", b"hello"], bulk(b"hello")),
            x(&[b"ECHO", b"a b\r\nc"], bulk(b"a b\r\nc")),
            k(&[b"ECHO"], err(ARITY)),
            k(&[b"ECHO", b"a", b"b"], err(ARITY)),
            k(&[b"PING", b"a", b"b"], err(ARITY)),
        ],
    ),
    Case::new(
        "hello_protocol_switch",
        "docs/PRD.md §4.1, §4.2 HELLO: switching between RESP2 and RESP3 \
         changes the nil and map encodings on the same connection.",
        &[
            c(
                &[b"HELLO"],
                Cmp::Hello,
                E::Check(hello_resp2, "RESP2 HELLO, proto 2"),
            ),
            x(&[b"GET", b"{ns}missing"], NIL),
            c(
                &[b"HELLO", b"3"],
                Cmp::Hello,
                E::Check(hello_resp3, "RESP3 HELLO, proto 3"),
            ),
            x(&[b"GET", b"{ns}missing"], NIL),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            c(
                &[b"HGETALL", b"{ns}h"],
                Cmp::Pairs,
                E::Pairs(&[(bulk(b"f"), bulk(b"v"))]),
            ),
            c(
                &[b"HELLO", b"2"],
                Cmp::Hello,
                E::Check(hello_resp2, "RESP2 HELLO, proto 2"),
            ),
            c(
                &[b"HGETALL", b"{ns}h"],
                Cmp::Pairs,
                E::Pairs(&[(bulk(b"f"), bulk(b"v"))]),
            ),
            k(&[b"HELLO", b"4"], err(b"NOPROTO")),
            c(
                &[b"HELLO", b"3", b"SETNAME", b"ekv-diff"],
                Cmp::Hello,
                E::Check(hello_resp3, "RESP3 HELLO, proto 3"),
            ),
            c(
                &[b"HELLO", b"3", b"AUTH", b"default", b"any"],
                Cmp::Hello,
                E::Check(hello_resp3, "RESP3 HELLO, proto 3"),
            ),
        ],
    )
    .resp2_only(),
    Case::new(
        "hello_non_integer_protocol",
        "HELLO with a non-numeric protocol version is an ERR; an integer \
         other than 2 or 3 is NOPROTO (pinned against Valkey 8.1).",
        &[
            k(&[b"HELLO", b"two"], err(HELLO_NOT_INT)),
            k(&[b"HELLO", b"+3"], err(HELLO_NOT_INT)),
            k(&[b"HELLO", b"4"], err(NOPROTO)),
        ],
    )
    .resp2_only(),
    Case::new(
        "quit_closes_connection",
        "docs/PRD.md §4.2 QUIT: +OK, then the server closes the connection; \
         state written before QUIT stays.",
        &[
            x(&[b"SET", b"{ns}a", b"1"], OK),
            Step::Quit,
            x(&[b"GET", b"{ns}a"], bulk(b"1")),
        ],
    ),
    Case::new(
        "auth_default_user_without_requirepass",
        "docs/PRD.md §4.2 AUTH: with no password configured, the default \
         user authenticates with any password.",
        &[
            x(&[b"AUTH", b"default", b"anything"], OK),
            k(&[b"AUTH", b"a", b"b", b"c"], err(b"ERR")),
        ],
    ),
    Case::new(
        "auth_password_without_requirepass",
        "AUTH <password> when no password is configured is an ERR (pinned \
         against Valkey 8.1).",
        &[k(&[b"AUTH", b"anything"], err(AUTH_NO_PASSWORD))],
    ),
    Case::new(
        "auth_non_default_username_without_requirepass",
        "docs/PRD.md §4.2 AUTH: a user other than `default` is rejected \
         (agrees with Valkey 8.1).",
        &[k(&[b"AUTH", b"alice", b"anything"], err(WRONGPASS))],
    ),
    Case::new(
        "requirepass_gates_commands",
        "docs/PRD.md §4.2 AUTH: with requirepass set, data commands are \
         rejected until AUTH succeeds, and a reconnect starts unauthenticated.",
        &[
            k(&[b"GET", b"{ns}a"], err(NOAUTH)),
            k(&[b"SET", b"{ns}a", b"1"], err(NOAUTH)),
            k(&[b"AUTH", b"wrong"], err(WRONGPASS)),
            k(&[b"AUTH", b"default", b"wrong"], err(WRONGPASS)),
            x(&[b"AUTH", b"ekv-diff-requirepass"], OK),
            x(&[b"SET", b"{ns}a", b"1"], OK),
            x(&[b"AUTH", b"default", b"ekv-diff-requirepass"], OK),
            x(&[b"GET", b"{ns}a"], bulk(b"1")),
            Step::Quit,
            k(&[b"GET", b"{ns}a"], err(NOAUTH)),
        ],
    )
    .profile(Profile::RequirePass)
    .resp2_only(),
    Case::new(
        "requirepass_ping_before_auth",
        "PING before AUTH on a server with requirepass is rejected with \
         NOAUTH (pinned against Valkey 8.1).",
        &[k(&[b"PING"], err(NOAUTH))],
    )
    .profile(Profile::RequirePass)
    .resp2_only(),
    Case::new(
        "requirepass_hello_auth",
        "docs/PRD.md §4.2 AUTH: HELLO without AUTH is rejected on a \
         requirepass server; HELLO 3 AUTH default <pass> authenticates and \
         switches protocol in one command.",
        &[
            k(&[b"HELLO", b"3"], err(NOAUTH)),
            k(
                &[b"HELLO", b"3", b"AUTH", b"default", b"wrong"],
                err(WRONGPASS),
            ),
            c(
                &[b"HELLO", b"3", b"AUTH", b"default", b"ekv-diff-requirepass"],
                Cmp::Hello,
                E::Check(hello_resp3, "RESP3 HELLO, proto 3"),
            ),
            x(&[b"GET", b"{ns}missing"], NIL),
        ],
    )
    .profile(Profile::RequirePass)
    .resp2_only(),
    Case::new(
        "requirepass_non_default_username",
        "docs/PRD.md §4.2 AUTH: a user other than `default` is rejected even \
         with the right password, by AUTH and by HELLO ... AUTH (agrees with \
         Valkey 8.1).",
        &[
            k(
                &[b"AUTH", b"alice", b"ekv-diff-requirepass"],
                err(WRONGPASS),
            ),
            k(
                &[b"HELLO", b"2", b"AUTH", b"alice", b"ekv-diff-requirepass"],
                err(WRONGPASS),
            ),
            k(&[b"GET", b"{ns}a"], err(NOAUTH)),
        ],
    )
    .profile(Profile::RequirePass)
    .resp2_only(),
    Case::new(
        "info_sections",
        "docs/PRD.md §4.2 INFO: bodies are compared only for well-formedness \
         and the listed fields; the persistence fields of §4.2 are pinned.",
        &[
            c(
                &[b"INFO"],
                Cmp::Info(&["redis_version"]),
                E::Check(info_server, "INFO with redis_version"),
            ),
            c(
                &[b"INFO", b"persistence"],
                Cmp::Info(PERSISTENCE_FIELDS),
                E::Check(info_persistence, "INFO with the §4.2 persistence fields"),
            ),
        ],
    ),
    Case::new(
        "dbsize_flushdb",
        "docs/PRD.md §4.2 DBSIZE, FLUSHDB: counts every key type; FLUSHDB \
         empties the database.",
        &[
            x(&[b"FLUSHDB"], OK),
            x(&[b"DBSIZE"], int(0)),
            x(&[b"SET", b"{ns}s", b"v"], OK),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            x(&[b"ZADD", b"{ns}z", b"1", b"m"], int(1)),
            x(&[b"SETBIT", b"{ns}b", b"3", b"1"], int(0)),
            x(&[b"DBSIZE"], int(4)),
            x(&[b"FLUSHDB"], OK),
            x(&[b"DBSIZE"], int(0)),
            x(&[b"GET", b"{ns}s"], NIL),
            x(&[b"FLUSHDB", b"ASYNC"], OK),
        ],
    )
    .profile(Profile::Disposable),
    Case::new(
        "dbsize_flushdb_argument_validation",
        "DBSIZE takes no argument; FLUSHDB takes only ASYNC or SYNC (pinned \
         against Valkey 8.1).",
        &[
            k(&[b"DBSIZE", b"extra"], err(ARITY)),
            k(&[b"FLUSHDB", b"BOGUS"], err(SYNTAX)),
            k(&[b"FLUSHDB", b"ASYNC", b"SYNC"], err(SYNTAX)),
            k(&[b"FLUSHDB", b"sync"], OK),
        ],
    )
    .profile(Profile::Disposable),
    Case::new(
        "memory_usage",
        "docs/PRD.md §4.2 MEMORY USAGE: a positive byte count for an existing \
         key of any type, nil for a missing key. Byte counts are \
         implementation-specific (Cmp::MemoryBytes).",
        &[
            x(&[b"SET", b"{ns}s", b"hello"], OK),
            c(
                &[b"MEMORY", b"USAGE", b"{ns}s"],
                Cmp::MemoryBytes,
                E::Check(positive_int, "positive byte count"),
            ),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            c(
                &[b"MEMORY", b"USAGE", b"{ns}h"],
                Cmp::MemoryBytes,
                E::Check(positive_int, "positive byte count"),
            ),
            x(&[b"ZADD", b"{ns}z", b"1", b"m"], int(1)),
            c(
                &[b"MEMORY", b"USAGE", b"{ns}z"],
                Cmp::MemoryBytes,
                E::Check(positive_int, "positive byte count"),
            ),
            c(
                &[b"MEMORY", b"USAGE", b"{ns}missing"],
                Cmp::MemoryBytes,
                NIL,
            ),
        ],
    ),
    Case::new(
        "command_docs_minimal",
        "docs/PRD.md §4.2 COMMAND DOCS (minimal): an empty reply.",
        &[x(&[b"COMMAND", b"DOCS", b"GET"], E::Pairs(&[]))],
    )
    .diverges("command-docs-minimal"),
    // --- Strings ---
    Case::new(
        "get_set_basic",
        "docs/PRD.md §4.2 GET, SET: missing key, overwrite, empty and binary \
         values.",
        &[
            x(&[b"GET", b"{ns}k"], NIL),
            x(&[b"SET", b"{ns}k", b"v1"], OK),
            x(&[b"GET", b"{ns}k"], bulk(b"v1")),
            x(&[b"SET", b"{ns}k", b"v2"], OK),
            x(&[b"GET", b"{ns}k"], bulk(b"v2")),
            x(&[b"SET", b"{ns}empty", b""], OK),
            x(&[b"GET", b"{ns}empty"], bulk(b"")),
            x(&[b"SET", b"{ns}bin", b"a\r\nb\x00c"], OK),
            x(&[b"GET", b"{ns}bin"], bulk(b"a\r\nb\x00c")),
        ],
    ),
    Case::new(
        "set_option_validation",
        "docs/PRD.md §4.2 SET option validation: live SET rejects NX+XX, two \
         different TTL flags, KEEPTTL with a TTL flag, and EXAT/PXAT <= 0; a rejected \
         SET writes nothing.",
        &[
            k(&[b"SET", b"{ns}k", b"v", b"NX", b"XX"], err(SYNTAX)),
            k(&[b"SET", b"{ns}k", b"v", b"XX", b"NX"], err(SYNTAX)),
            k(
                &[b"SET", b"{ns}k", b"v", b"EX", b"10", b"PX", b"5000"],
                err(SYNTAX),
            ),
            k(
                &[b"SET", b"{ns}k", b"v", b"EX", b"10", b"EXAT", b"4102444800"],
                err(SYNTAX),
            ),
            k(
                &[
                    b"SET",
                    b"{ns}k",
                    b"v",
                    b"EXAT",
                    b"4102444800",
                    b"PXAT",
                    b"4102444800000",
                ],
                err(SYNTAX),
            ),
            k(
                &[
                    b"SET", b"{ns}k", b"v", b"EX", b"10", b"EX", b"10", b"PX", b"10",
                ],
                err(SYNTAX),
            ),
            k(
                &[b"SET", b"{ns}k", b"v", b"EX", b"100", b"EX", b"0"],
                err(INVALID_EXPIRE),
            ),
            k(
                &[b"SET", b"{ns}k", b"v", b"EX", b"100", b"EX", b"ten"],
                err(ERR),
            ),
            k(&[b"SET", b"{ns}k", b"v", b"EX", b"100", b"EX"], err(SYNTAX)),
            k(
                &[b"SET", b"{ns}k", b"v", b"EX", b"10", b"KEEPTTL"],
                err(SYNTAX),
            ),
            k(
                &[b"SET", b"{ns}k", b"v", b"KEEPTTL", b"PX", b"10"],
                err(SYNTAX),
            ),
            k(
                &[b"SET", b"{ns}k", b"v", b"EXAT", b"0"],
                err(INVALID_EXPIRE),
            ),
            k(
                &[b"SET", b"{ns}k", b"v", b"PXAT", b"-5"],
                err(INVALID_EXPIRE),
            ),
            k(&[b"SET", b"{ns}k", b"v", b"EX", b"0"], err(INVALID_EXPIRE)),
            k(&[b"SET", b"{ns}k", b"v", b"PX", b"-1"], err(INVALID_EXPIRE)),
            k(&[b"SET", b"{ns}k", b"v", b"EX", b"ten"], err(ERR)),
            k(&[b"SET", b"{ns}k", b"v", b"EX"], err(SYNTAX)),
            k(&[b"SET", b"{ns}k", b"v", b"BOGUS"], err(SYNTAX)),
            x(&[b"EXISTS", b"{ns}k"], int(0)),
        ],
    ),
    Case::new(
        "set_repeated_option_flags",
        "docs/PRD.md §4.2 SET option validation: a repeated option is accepted; \
         for a TTL flag the last value wins and earlier ones are not validated.",
        &[
            x(&[b"SET", b"{ns}k", b"v", b"NX", b"NX"], OK),
            x(&[b"SET", b"{ns}k", b"w", b"GET", b"GET"], bulk(b"v")),
            x(&[b"SET", b"{ns}k", b"v", b"XX", b"XX"], OK),
            x(&[b"SET", b"{ns}k", b"v", b"KEEPTTL", b"KEEPTTL"], OK),
            x(&[b"TTL", b"{ns}k"], int(-1)),
            x(&[b"SET", b"{ns}up", b"v", b"EX", b"10", b"EX", b"5000"], OK),
            c(&[b"TTL", b"{ns}up"], Cmp::Within(2), E::IntIn(4998, 5000)),
            x(
                &[
                    b"SET",
                    b"{ns}junk",
                    b"v",
                    b"EX",
                    b"ten",
                    b"NX",
                    b"EX",
                    b"5000",
                ],
                OK,
            ),
            x(
                &[
                    b"SET",
                    b"{ns}zero",
                    b"v",
                    b"EXAT",
                    b"0",
                    b"EXAT",
                    b"4102444800",
                ],
                OK,
            ),
            x(
                &[b"MGET", b"{ns}up", b"{ns}junk", b"{ns}zero"],
                E::Arr(&[bulk(b"v"), bulk(b"v"), bulk(b"v")]),
            ),
        ],
    ),
    Case::new(
        "set_absolute_expiry_in_the_past",
        "docs/PRD.md §4.2 SET EXAT/PXAT: a positive timestamp in the past is \
         accepted and the key is gone at once.",
        &[
            x(&[b"SET", b"{ns}a", b"v", b"EXAT", b"1"], OK),
            x(&[b"GET", b"{ns}a"], NIL),
            x(&[b"SET", b"{ns}b", b"v", b"PXAT", b"1"], OK),
            x(&[b"EXISTS", b"{ns}b"], int(0)),
        ],
    ),
    Case::new(
        "set_wrongtype_with_get",
        "docs/PRD.md §4.2 SET GET: the old value must be a string; on a hash \
         the SET is rejected and the hash is untouched.",
        &[
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            k(&[b"SET", b"{ns}h", b"v", b"GET"], err(WRONGTYPE)),
            x(&[b"TYPE", b"{ns}h"], E::Simple(b"hash")),
            x(&[b"SET", b"{ns}h", b"v"], OK),
            x(&[b"TYPE", b"{ns}h"], E::Simple(b"string")),
        ],
    ),
    Case::new(
        "mget_mset",
        "docs/PRD.md §4.2 MGET, MSET: MGET returns nil for missing and \
         non-string keys; MSET needs key/value pairs.",
        &[
            x(&[b"MSET", b"{ns}a", b"1", b"{ns}b", b"2"], OK),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            x(
                &[b"MGET", b"{ns}a", b"{ns}b", b"{ns}missing", b"{ns}h"],
                E::Arr(&[bulk(b"1"), bulk(b"2"), NIL, NIL]),
            ),
            x(&[b"MSET", b"{ns}a", b"3", b"{ns}a", b"4"], OK),
            x(&[b"GET", b"{ns}a"], bulk(b"4")),
            k(&[b"MSET", b"{ns}a", b"1", b"{ns}b"], err(ARITY)),
            k(&[b"MSET"], err(ARITY)),
            k(&[b"MGET"], err(ARITY)),
        ],
    ),
    Case::new(
        "incr_decr",
        "docs/PRD.md §4.2 INCR, DECR, INCRBY: missing keys start at 0; the \
         result is stored as a decimal string.",
        &[
            x(&[b"INCR", b"{ns}n"], int(1)),
            x(&[b"INCR", b"{ns}n"], int(2)),
            x(&[b"DECR", b"{ns}n"], int(1)),
            x(&[b"INCRBY", b"{ns}n", b"10"], int(11)),
            x(&[b"INCRBY", b"{ns}n", b"-20"], int(-9)),
            x(&[b"GET", b"{ns}n"], bulk(b"-9")),
            x(&[b"DECR", b"{ns}m"], int(-1)),
            x(&[b"SET", b"{ns}p", b"41"], OK),
            x(&[b"INCR", b"{ns}p"], int(42)),
        ],
    ),
    Case::new(
        "incr_errors",
        "docs/PRD.md §4.2 INCR, DECR, INCRBY error paths: non-integer value, \
         non-integer increment, overflow, wrong type, arity.",
        &[
            x(&[b"SET", b"{ns}s", b"text"], OK),
            k(&[b"INCR", b"{ns}s"], err(NOT_INT)),
            k(&[b"DECR", b"{ns}s"], err(NOT_INT)),
            k(&[b"INCRBY", b"{ns}n", b"abc"], err(NOT_INT)),
            k(&[b"INCRBY", b"{ns}n", b"1.5"], err(NOT_INT)),
            x(&[b"SET", b"{ns}f", b"1.5"], OK),
            k(&[b"INCR", b"{ns}f"], err(NOT_INT)),
            x(&[b"SET", b"{ns}max", b"9223372036854775807"], OK),
            k(&[b"INCR", b"{ns}max"], err(OVERFLOW)),
            x(&[b"SET", b"{ns}min", b"-9223372036854775808"], OK),
            k(&[b"DECR", b"{ns}min"], err(OVERFLOW)),
            x(&[b"GET", b"{ns}max"], bulk(b"9223372036854775807")),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            k(&[b"INCR", b"{ns}h"], err(WRONGTYPE)),
            k(&[b"INCR"], err(ARITY)),
            k(&[b"INCRBY", b"{ns}n"], err(ARITY)),
            x(&[b"EXISTS", b"{ns}n"], int(0)),
        ],
    ),
    Case::new(
        "incr_on_signed_decimal_strings",
        "INCR and INCRBY accept only canonical decimal integers: `+5`, `-0`, \
         `05` and ` 1` are rejected (pinned against Valkey 8.1).",
        &[
            x(&[b"SET", b"{ns}n", b"+5"], OK),
            k(&[b"INCR", b"{ns}n"], err(NOT_INT)),
            x(&[b"SET", b"{ns}m", b"-0"], OK),
            k(&[b"INCR", b"{ns}m"], err(NOT_INT)),
            x(&[b"SET", b"{ns}z", b"05"], OK),
            k(&[b"INCR", b"{ns}z"], err(NOT_INT)),
            x(&[b"SET", b"{ns}w", b" 1"], OK),
            k(&[b"INCR", b"{ns}w"], err(NOT_INT)),
            k(&[b"INCRBY", b"{ns}c", b"+1"], err(NOT_INT)),
            k(&[b"DECRBY", b"{ns}c", b"-0"], err(NOT_INT)),
            x(&[b"INCRBY", b"{ns}c", b"-7"], int(-7)),
        ],
    ),
    Case::new(
        "del_unlink_exists",
        "docs/PRD.md §4.2 DEL, UNLINK, EXISTS: counts, repeated keys, \
         missing keys, arity.",
        &[
            x(
                &[b"MSET", b"{ns}a", b"1", b"{ns}b", b"2", b"{ns}c", b"3"],
                OK,
            ),
            x(&[b"EXISTS", b"{ns}a", b"{ns}b", b"{ns}missing"], int(2)),
            x(&[b"EXISTS", b"{ns}a", b"{ns}a"], int(2)),
            x(&[b"DEL", b"{ns}a", b"{ns}missing"], int(1)),
            x(&[b"UNLINK", b"{ns}b", b"{ns}c", b"{ns}missing"], int(2)),
            x(&[b"EXISTS", b"{ns}a", b"{ns}b", b"{ns}c"], int(0)),
            x(&[b"DEL", b"{ns}a"], int(0)),
            k(&[b"DEL"], err(ARITY)),
            k(&[b"UNLINK"], err(ARITY)),
            k(&[b"EXISTS"], err(ARITY)),
        ],
    ),
    Case::new(
        "expire_ttl_persist",
        "docs/PRD.md §4.2 EXPIRE, PEXPIRE, TTL, PTTL, PERSIST: TTLs compared \
         within 2 s / 2000 ms (Cmp::Within), sentinels -1 and -2 exactly.",
        &[
            x(&[b"SET", b"{ns}k", b"v"], OK),
            x(&[b"TTL", b"{ns}k"], int(-1)),
            x(&[b"PTTL", b"{ns}k"], int(-1)),
            x(&[b"EXPIRE", b"{ns}k", b"100"], int(1)),
            c(&[b"TTL", b"{ns}k"], Cmp::Within(2), E::IntIn(98, 100)),
            c(
                &[b"PTTL", b"{ns}k"],
                Cmp::Within(2000),
                E::IntIn(98_000, 100_000),
            ),
            x(&[b"PERSIST", b"{ns}k"], int(1)),
            x(&[b"TTL", b"{ns}k"], int(-1)),
            x(&[b"PERSIST", b"{ns}k"], int(0)),
            x(&[b"PEXPIRE", b"{ns}k", b"100000"], int(1)),
            c(&[b"TTL", b"{ns}k"], Cmp::Within(2), E::IntIn(98, 100)),
            x(&[b"SET", b"{ns}k", b"v2"], OK),
            x(&[b"TTL", b"{ns}k"], int(-1)),
            x(&[b"EXPIRE", b"{ns}missing", b"10"], int(0)),
            x(&[b"PEXPIRE", b"{ns}missing", b"10"], int(0)),
            x(&[b"TTL", b"{ns}missing"], int(-2)),
            x(&[b"PTTL", b"{ns}missing"], int(-2)),
            x(&[b"PERSIST", b"{ns}missing"], int(0)),
            k(&[b"EXPIRE", b"{ns}k", b"soon"], err(NOT_INT)),
            k(&[b"PEXPIRE", b"{ns}k", b"1.5"], err(NOT_INT)),
            k(&[b"TTL"], err(ARITY)),
            k(&[b"EXPIRE", b"{ns}k"], err(ARITY)),
        ],
    ),
    Case::new(
        "expire_deadline_overflow",
        "docs/PRD.md §4.2 Expiry range: a deadline that does not fit a signed \
         64-bit millisecond timestamp is an error and changes nothing.",
        &[
            x(&[b"SET", b"{ns}k", b"v"], OK),
            k(&[b"EXPIRE", b"{ns}k", I64_MAX], err(INVALID_EXPIRE_ANY)),
            k(
                &[b"EXPIRE", b"{ns}k", b"9223372036854775"],
                err(INVALID_EXPIRE_ANY),
            ),
            k(&[b"EXPIRE", b"{ns}k", I64_MIN], err(INVALID_EXPIRE_ANY)),
            k(&[b"PEXPIRE", b"{ns}k", I64_MAX], err(INVALID_EXPIRE_ANY)),
            k(&[b"EXPIREAT", b"{ns}k", I64_MAX], err(INVALID_EXPIRE_ANY)),
            k(
                &[b"EXPIREAT", b"{ns}k", b"9223372036854776"],
                err(INVALID_EXPIRE_ANY),
            ),
            k(
                &[b"EXPIRE", b"{ns}missing", I64_MAX],
                err(INVALID_EXPIRE_ANY),
            ),
            k(
                &[b"SET", b"{ns}k", b"w", b"EX", I64_MAX],
                err(INVALID_EXPIRE),
            ),
            k(
                &[b"SET", b"{ns}k", b"w", b"PX", I64_MAX],
                err(INVALID_EXPIRE),
            ),
            k(
                &[b"SET", b"{ns}k", b"w", b"EXAT", I64_MAX],
                err(INVALID_EXPIRE),
            ),
            x(&[b"GET", b"{ns}k"], bulk(b"v")),
            x(&[b"TTL", b"{ns}k"], int(-1)),
            x(&[b"EXPIREAT", b"{ns}k", b"9223372036854775"], int(1)),
            x(&[b"PEXPIREAT", b"{ns}k", I64_MAX], int(1)),
            x(&[b"SET", b"{ns}k", b"w", b"PXAT", I64_MAX], OK),
            x(&[b"PEXPIRE", b"{ns}k", I64_MIN], int(1)),
            x(&[b"EXISTS", b"{ns}k"], int(0)),
        ],
    ),
    Case::new(
        "expire_non_positive_deletes",
        "docs/PRD.md §4.2 EXPIRE, PEXPIRE: a non-positive timeout deletes the \
         key and replies 1.",
        &[
            x(&[b"SET", b"{ns}a", b"v"], OK),
            x(&[b"EXPIRE", b"{ns}a", b"-1"], int(1)),
            x(&[b"EXISTS", b"{ns}a"], int(0)),
            x(&[b"SET", b"{ns}b", b"v"], OK),
            x(&[b"PEXPIRE", b"{ns}b", b"0"], int(1)),
            x(&[b"GET", b"{ns}b"], NIL),
        ],
    ),
    Case::new(
        "expiry_elapses",
        "docs/PRD.md §4.2 SET PX, EXPIRE: a key is gone once its TTL elapses.",
        &[
            x(&[b"SET", b"{ns}a", b"v", b"PX", b"100"], OK),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            x(&[b"PEXPIRE", b"{ns}h", b"100"], int(1)),
            Step::Sleep(300),
            x(&[b"GET", b"{ns}a"], NIL),
            x(&[b"TTL", b"{ns}a"], int(-2)),
            x(&[b"EXISTS", b"{ns}a", b"{ns}h"], int(0)),
            x(&[b"HGET", b"{ns}h", b"f"], NIL),
        ],
    ),
    Case::new(
        "type_of_each_kind",
        "docs/PRD.md §4.2 TYPE: string, hash, zset, none.",
        &[
            x(&[b"SET", b"{ns}s", b"v"], OK),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            x(&[b"ZADD", b"{ns}z", b"1", b"m"], int(1)),
            x(&[b"TYPE", b"{ns}s"], E::Simple(b"string")),
            x(&[b"TYPE", b"{ns}h"], E::Simple(b"hash")),
            x(&[b"TYPE", b"{ns}z"], E::Simple(b"zset")),
            x(&[b"TYPE", b"{ns}missing"], E::Simple(b"none")),
            k(&[b"TYPE"], err(ARITY)),
        ],
    ),
    // --- Ordered / prefix scans ---
    Case::new(
        "scan_and_keys_match_prefix",
        "docs/PRD.md §4.2 SCAN MATCH prefix*, COUNT, KEYS: iterated SCAN and \
         KEYS return the same key sets; order is not compared (Cmp::Unordered).",
        &[
            x(
                &[
                    b"MSET",
                    b"{ns}user:1",
                    b"a",
                    b"{ns}user:2",
                    b"b",
                    b"{ns}user:3",
                    b"c",
                    b"{ns}user:10",
                    b"d",
                    b"{ns}order:1",
                    b"e",
                    b"{ns}order:2",
                    b"f",
                ],
                OK,
            ),
            x(&[b"HSET", b"{ns}user:h", b"f", b"v"], int(1)),
            scan(
                &[b"MATCH", b"{ns}user:*", b"COUNT", b"2"],
                E::Bag(&[
                    bulk(b"{ns}user:1"),
                    bulk(b"{ns}user:2"),
                    bulk(b"{ns}user:3"),
                    bulk(b"{ns}user:10"),
                    bulk(b"{ns}user:h"),
                ]),
            ),
            scan(
                &[b"COUNT", b"1000", b"MATCH", b"{ns}order:*"],
                E::Bag(&[bulk(b"{ns}order:1"), bulk(b"{ns}order:2")]),
            ),
            scan(&[b"MATCH", b"{ns}nothing:*"], EMPTY),
            scan(
                &[b"MATCH", b"{ns}user:?"],
                E::Bag(&[
                    bulk(b"{ns}user:1"),
                    bulk(b"{ns}user:2"),
                    bulk(b"{ns}user:3"),
                    bulk(b"{ns}user:h"),
                ]),
            ),
            c(
                &[b"KEYS", b"{ns}user:*"],
                Unordered,
                E::Bag(&[
                    bulk(b"{ns}user:1"),
                    bulk(b"{ns}user:2"),
                    bulk(b"{ns}user:3"),
                    bulk(b"{ns}user:10"),
                    bulk(b"{ns}user:h"),
                ]),
            ),
            c(
                &[b"KEYS", b"{ns}*:1"],
                Unordered,
                E::Bag(&[bulk(b"{ns}user:1"), bulk(b"{ns}order:1")]),
            ),
            c(&[b"KEYS", b"{ns}nothing"], Unordered, EMPTY),
            k(&[b"KEYS"], err(ARITY)),
        ],
    ),
    Case::new(
        "glob_classes_and_escapes",
        "docs/PRD.md §4.2 KEYS/SCAN glob: `?`, `*`, `[ae]`, `[^e]`, `[a-b]` \
         and a backslash escape, away from the bracket edge cases.",
        &[
            x(
                &[
                    b"MSET",
                    b"{ns}hello",
                    b"1",
                    b"{ns}hallo",
                    b"1",
                    b"{ns}hxllo",
                    b"1",
                    b"{ns}hllo",
                    b"1",
                    b"{ns}heeeello",
                    b"1",
                    b"{ns}a*b",
                    b"1",
                    b"{ns}axb",
                    b"1",
                ],
                OK,
            ),
            c(
                &[b"KEYS", b"{ns}h?llo"],
                Unordered,
                E::Bag(&[bulk(b"{ns}hello"), bulk(b"{ns}hallo"), bulk(b"{ns}hxllo")]),
            ),
            c(
                &[b"KEYS", b"{ns}h*llo"],
                Unordered,
                E::Bag(&[
                    bulk(b"{ns}hello"),
                    bulk(b"{ns}hallo"),
                    bulk(b"{ns}hxllo"),
                    bulk(b"{ns}hllo"),
                    bulk(b"{ns}heeeello"),
                ]),
            ),
            c(
                &[b"KEYS", b"{ns}h[ae]llo"],
                Unordered,
                E::Bag(&[bulk(b"{ns}hello"), bulk(b"{ns}hallo")]),
            ),
            c(
                &[b"KEYS", b"{ns}h[^e]llo"],
                Unordered,
                E::Bag(&[bulk(b"{ns}hallo"), bulk(b"{ns}hxllo")]),
            ),
            c(
                &[b"KEYS", b"{ns}h[a-b]llo"],
                Unordered,
                E::Bag(&[bulk(b"{ns}hallo")]),
            ),
            c(
                &[b"KEYS", b"{ns}a\\*b"],
                Unordered,
                E::Bag(&[bulk(b"{ns}a*b")]),
            ),
            scan(
                &[b"MATCH", b"{ns}h[ae]llo", b"COUNT", b"3"],
                E::Bag(&[bulk(b"{ns}hello"), bulk(b"{ns}hallo")]),
            ),
        ],
    ),
    Case::new(
        "scan_argument_errors",
        "docs/PRD.md §4.2 SCAN error paths: non-numeric cursor, COUNT 0, \
         non-integer COUNT, unknown option.",
        &[
            k(&[b"SCAN", b"abc", b"MATCH", b"{ns}*"], err(INVALID_CURSOR)),
            k(
                &[b"SCAN", b"0", b"MATCH", b"{ns}*", b"COUNT", b"0"],
                err(SYNTAX),
            ),
            k(
                &[b"SCAN", b"0", b"MATCH", b"{ns}*", b"COUNT", b"many"],
                err(ERR),
            ),
            k(
                &[b"SCAN", b"0", b"MATCH", b"{ns}*", b"BOGUS", b"1"],
                err(SYNTAX),
            ),
            k(&[b"SCAN"], err(ARITY)),
        ],
    ),
    Case::new(
        "glob_close_bracket_first_in_class",
        "docs/PRD.md §4.2: `]` immediately after `[` or `[^` closes an empty \
         class, so `[]a]` matches nothing and `[^]a]` needs `a]` after one \
         byte (pinned against Valkey 8.1).",
        &[
            x(&[b"SET", b"{ns}]", b"1"], OK),
            x(&[b"SET", b"{ns}a", b"1"], OK),
            x(&[b"SET", b"{ns}b", b"1"], OK),
            x(&[b"SET", b"{ns}xa]", b"1"], OK),
            c(&[b"KEYS", b"{ns}[]a]"], Unordered, EMPTY),
            c(
                &[b"KEYS", b"{ns}[^]a]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}xa]")]),
            ),
            c(&[b"KEYS", b"{ns}[]]"], Unordered, EMPTY),
            scan(&[b"MATCH", b"{ns}[]a]"], EMPTY),
            scan(&[b"MATCH", b"{ns}[^]a]"], E::Bag(&[bulk(b"{ns}xa]")])),
        ],
    ),
    Case::new(
        "glob_reversed_range",
        "docs/PRD.md §4.2: a reversed range `[z-a]` swaps its endpoints \
         (agrees with Valkey 8.1).",
        &[
            x(&[b"SET", b"{ns}a", b"1"], OK),
            x(&[b"SET", b"{ns}m", b"1"], OK),
            x(&[b"SET", b"{ns}z", b"1"], OK),
            x(&[b"SET", b"{ns}-", b"1"], OK),
            c(
                &[b"KEYS", b"{ns}[z-a]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}a"), bulk(b"{ns}m"), bulk(b"{ns}z")]),
            ),
            c(
                &[b"KEYS", b"{ns}[^z-a]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}-")]),
            ),
            scan(
                &[b"MATCH", b"{ns}[z-a]"],
                E::Bag(&[bulk(b"{ns}a"), bulk(b"{ns}m"), bulk(b"{ns}z")]),
            ),
        ],
    ),
    Case::new(
        "glob_unclosed_bracket",
        "docs/PRD.md §4.2: an unclosed `[` takes the rest of the pattern as \
         the class, so `bad[abc` matches `bada` but not the key spelled like \
         the pattern, and `bad[` matches nothing (pinned against Valkey 8.1).",
        &[
            x(&[b"SET", b"{ns}bada", b"1"], OK),
            x(&[b"SET", b"{ns}bad[abc", b"1"], OK),
            x(&[b"SET", b"{ns}bad", b"1"], OK),
            c(
                &[b"KEYS", b"{ns}bad[abc"],
                Unordered,
                E::Bag(&[bulk(b"{ns}bada")]),
            ),
            c(&[b"KEYS", b"{ns}bad["], Unordered, EMPTY),
            scan(&[b"MATCH", b"{ns}bad[abc"], E::Bag(&[bulk(b"{ns}bada")])),
        ],
    ),
    Case::new(
        "glob_range_end_is_literal",
        "docs/PRD.md §4.2: the byte after `x-` in a class is the range end \
         even when it is `]` or a backslash, so `[a-]` is the unclosed range \
         `]` to `a` (pinned against Valkey 8.1).",
        &[
            x(&[b"SET", b"{ns}a", b"1"], OK),
            x(&[b"SET", b"{ns}-", b"1"], OK),
            x(&[b"SET", b"{ns}]", b"1"], OK),
            x(&[b"SET", b"{ns}b", b"1"], OK),
            x(&[b"SET", b"{ns}a]", b"1"], OK),
            c(
                &[b"KEYS", b"{ns}[a-]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}a"), bulk(b"{ns}]")]),
            ),
            c(
                &[b"KEYS", b"{ns}[^a-]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}-"), bulk(b"{ns}b")]),
            ),
            c(
                &[b"KEYS", b"{ns}[a-\\]]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}a]")]),
            ),
            scan(
                &[b"MATCH", b"{ns}[a-]"],
                E::Bag(&[bulk(b"{ns}a"), bulk(b"{ns}]")]),
            ),
        ],
    ),
    Case::new(
        "glob_escape_edge_cases",
        "docs/PRD.md §4.2: an escaped byte in a class never starts a range, \
         and a lone trailing backslash matches itself (pinned against Valkey \
         8.1).",
        &[
            x(&[b"SET", b"{ns}a", b"1"], OK),
            x(&[b"SET", b"{ns}b", b"1"], OK),
            x(&[b"SET", b"{ns}c", b"1"], OK),
            x(&[b"SET", b"{ns}-", b"1"], OK),
            x(&[b"SET", b"{ns}a\\", b"1"], OK),
            c(
                &[b"KEYS", b"{ns}[\\a-c]"],
                Unordered,
                E::Bag(&[bulk(b"{ns}a"), bulk(b"{ns}-"), bulk(b"{ns}c")]),
            ),
            c(
                &[b"KEYS", b"{ns}a\\"],
                Unordered,
                E::Bag(&[bulk(b"{ns}a\\")]),
            ),
            scan(&[b"MATCH", b"{ns}a\\"], E::Bag(&[bulk(b"{ns}a\\")])),
        ],
    ),
    // --- Hashes ---
    Case::new(
        "hash_basic",
        "docs/PRD.md §4.2 HSET, HGET, HMGET, HDEL, HEXISTS, HLEN, HGETALL: \
         counts of new fields, nils, and deletion of an emptied hash. HGETALL \
         order is not compared (Cmp::Pairs).",
        &[
            x(&[b"HSET", b"{ns}h", b"f1", b"v1", b"f2", b"v2"], int(2)),
            x(&[b"HSET", b"{ns}h", b"f1", b"v1b", b"f3", b"v3"], int(1)),
            x(&[b"HGET", b"{ns}h", b"f1"], bulk(b"v1b")),
            x(&[b"HGET", b"{ns}h", b"nope"], NIL),
            x(&[b"HGET", b"{ns}missing", b"f1"], NIL),
            x(
                &[b"HMGET", b"{ns}h", b"f1", b"nope", b"f2"],
                E::Arr(&[bulk(b"v1b"), NIL, bulk(b"v2")]),
            ),
            x(&[b"HMGET", b"{ns}missing", b"f1"], E::Arr(&[NIL])),
            x(&[b"HEXISTS", b"{ns}h", b"f1"], int(1)),
            x(&[b"HEXISTS", b"{ns}h", b"nope"], int(0)),
            x(&[b"HLEN", b"{ns}h"], int(3)),
            c(
                &[b"HGETALL", b"{ns}h"],
                Cmp::Pairs,
                E::Pairs(&[
                    (bulk(b"f1"), bulk(b"v1b")),
                    (bulk(b"f2"), bulk(b"v2")),
                    (bulk(b"f3"), bulk(b"v3")),
                ]),
            ),
            x(&[b"HDEL", b"{ns}h", b"f1", b"nope"], int(1)),
            x(&[b"HDEL", b"{ns}h", b"f2", b"f3"], int(2)),
            x(&[b"EXISTS", b"{ns}h"], int(0)),
            x(&[b"HLEN", b"{ns}h"], int(0)),
            c(&[b"HGETALL", b"{ns}missing"], Cmp::Pairs, E::Pairs(&[])),
            x(&[b"HDEL", b"{ns}missing", b"f"], int(0)),
        ],
    ),
    Case::new(
        "hash_errors",
        "docs/PRD.md §4.2 hash error paths: odd HSET arguments, wrong type, \
         arity.",
        &[
            x(&[b"SET", b"{ns}s", b"v"], OK),
            k(&[b"HSET", b"{ns}h", b"f"], err(ARITY)),
            k(&[b"HSET", b"{ns}h", b"f", b"v", b"g"], err(ARITY)),
            k(&[b"HSET", b"{ns}s", b"f", b"v"], err(WRONGTYPE)),
            k(&[b"HGET", b"{ns}s", b"f"], err(WRONGTYPE)),
            k(&[b"HMGET", b"{ns}s", b"f"], err(WRONGTYPE)),
            k(&[b"HGETALL", b"{ns}s"], err(WRONGTYPE)),
            k(&[b"HLEN", b"{ns}s"], err(WRONGTYPE)),
            k(&[b"HDEL", b"{ns}s", b"f"], err(WRONGTYPE)),
            k(&[b"HEXISTS", b"{ns}s", b"f"], err(WRONGTYPE)),
            k(&[b"HSCAN", b"{ns}s", b"0"], err(WRONGTYPE)),
            k(&[b"HGET", b"{ns}h"], err(ARITY)),
            k(&[b"HMGET", b"{ns}h"], err(ARITY)),
            k(&[b"HDEL", b"{ns}h"], err(ARITY)),
            k(&[b"HEXISTS", b"{ns}h"], err(ARITY)),
            k(&[b"HLEN"], err(ARITY)),
            k(&[b"HGETALL"], err(ARITY)),
            k(&[b"HSCAN", b"{ns}h"], err(ARITY)),
        ],
    ),
    Case::new(
        "hscan_iterates_all_fields",
        "docs/PRD.md §4.2 HSCAN: iterated to cursor 0, returns every field \
         (optionally filtered by MATCH) once; pairs compared unordered.",
        &[
            x(
                &[
                    b"HSET", b"{ns}h", b"f1", b"a", b"f2", b"b", b"f3", b"c", b"g1", b"d", b"g2",
                    b"e",
                ],
                int(5),
            ),
            hscan(
                &[b"HSCAN", b"{ns}h"],
                &[b"COUNT", b"2"],
                E::Pairs(&[
                    (bulk(b"f1"), bulk(b"a")),
                    (bulk(b"f2"), bulk(b"b")),
                    (bulk(b"f3"), bulk(b"c")),
                    (bulk(b"g1"), bulk(b"d")),
                    (bulk(b"g2"), bulk(b"e")),
                ]),
            ),
            hscan(
                &[b"HSCAN", b"{ns}h"],
                &[b"MATCH", b"f*"],
                E::Pairs(&[
                    (bulk(b"f1"), bulk(b"a")),
                    (bulk(b"f2"), bulk(b"b")),
                    (bulk(b"f3"), bulk(b"c")),
                ]),
            ),
            hscan(&[b"HSCAN", b"{ns}missing"], &[], E::Pairs(&[])),
        ],
    ),
    // --- Sorted sets ---
    Case::new(
        "zset_basic",
        "docs/PRD.md §4.2 ZADD, ZREM, ZSCORE, ZCARD: new-member counts, score \
         updates, infinite scores, removal of an emptied set.",
        &[
            x(
                &[b"ZADD", b"{ns}z", b"1", b"a", b"2", b"b", b"3", b"c"],
                int(3),
            ),
            x(&[b"ZADD", b"{ns}z", b"1.5", b"a", b"4", b"d"], int(1)),
            x(&[b"ZSCORE", b"{ns}z", b"a"], E::Score("1.5")),
            x(&[b"ZSCORE", b"{ns}z", b"nope"], NIL),
            x(&[b"ZSCORE", b"{ns}missing", b"a"], NIL),
            x(&[b"ZCARD", b"{ns}z"], int(4)),
            x(&[b"ZCARD", b"{ns}missing"], int(0)),
            x(&[b"ZREM", b"{ns}z", b"a", b"nope"], int(1)),
            x(&[b"ZADD", b"{ns}z", b"-inf", b"lo", b"+inf", b"hi"], int(2)),
            x(&[b"ZSCORE", b"{ns}z", b"lo"], E::Score("-inf")),
            x(&[b"ZSCORE", b"{ns}z", b"hi"], E::Score("inf")),
            x(
                &[b"ZRANGE", b"{ns}z", b"0", b"-1", b"WITHSCORES"],
                E::Scored(&[
                    (b"lo", "-inf"),
                    (b"b", "2"),
                    (b"c", "3"),
                    (b"d", "4"),
                    (b"hi", "inf"),
                ]),
            ),
            x(&[b"ZREM", b"{ns}z", b"lo", b"b", b"c", b"d", b"hi"], int(5)),
            x(&[b"EXISTS", b"{ns}z"], int(0)),
        ],
    ),
    Case::new(
        "zrange_by_index",
        "docs/PRD.md §4.2 ZRANGE by rank: negative indexes, out-of-range \
         slices, REV, WITHSCORES.",
        &[
            x(
                &[
                    b"ZADD", b"{ns}z", b"1", b"a", b"2", b"b", b"3", b"c", b"4", b"d", b"5", b"e",
                ],
                int(5),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"0", b"-1"],
                E::Arr(&[bulk(b"a"), bulk(b"b"), bulk(b"c"), bulk(b"d"), bulk(b"e")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"1", b"2"],
                E::Arr(&[bulk(b"b"), bulk(b"c")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"-2", b"-1"],
                E::Arr(&[bulk(b"d"), bulk(b"e")]),
            ),
            x(&[b"ZRANGE", b"{ns}z", b"5", b"10"], EMPTY),
            x(&[b"ZRANGE", b"{ns}z", b"3", b"1"], EMPTY),
            x(
                &[b"ZRANGE", b"{ns}z", b"0", b"1", b"WITHSCORES"],
                E::Scored(&[(b"a", "1"), (b"b", "2")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"0", b"-1", b"REV"],
                E::Arr(&[bulk(b"e"), bulk(b"d"), bulk(b"c"), bulk(b"b"), bulk(b"a")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"0", b"1", b"REV", b"WITHSCORES"],
                E::Scored(&[(b"e", "5"), (b"d", "4")]),
            ),
            x(&[b"ZRANGE", b"{ns}missing", b"0", b"-1"], EMPTY),
        ],
    ),
    Case::new(
        "zrange_byscore",
        "docs/PRD.md §4.2 ZRANGE BYSCORE: inclusive and exclusive bounds, \
         infinities, LIMIT (negative count = all), REV with reversed bounds, \
         WITHSCORES.",
        &[
            x(
                &[
                    b"ZADD", b"{ns}z", b"1", b"a", b"2", b"b", b"3", b"c", b"4", b"d", b"5", b"e",
                ],
                int(5),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"2", b"4", b"BYSCORE"],
                E::Arr(&[bulk(b"b"), bulk(b"c"), bulk(b"d")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"(2", b"4", b"BYSCORE"],
                E::Arr(&[bulk(b"c"), bulk(b"d")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"2", b"(4", b"BYSCORE"],
                E::Arr(&[bulk(b"b"), bulk(b"c")]),
            ),
            x(
                &[
                    b"ZRANGE", b"{ns}z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"1", b"2",
                ],
                E::Arr(&[bulk(b"b"), bulk(b"c")]),
            ),
            x(
                &[
                    b"ZRANGE", b"{ns}z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"2", b"-1",
                ],
                E::Arr(&[bulk(b"c"), bulk(b"d"), bulk(b"e")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"4", b"2", b"BYSCORE", b"REV"],
                E::Arr(&[bulk(b"d"), bulk(b"c"), bulk(b"b")]),
            ),
            x(
                &[
                    b"ZRANGE", b"{ns}z", b"+inf", b"-inf", b"BYSCORE", b"REV", b"LIMIT", b"0", b"1",
                ],
                E::Arr(&[bulk(b"e")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}z", b"2", b"3", b"BYSCORE", b"WITHSCORES"],
                E::Scored(&[(b"b", "2"), (b"c", "3")]),
            ),
            x(&[b"ZRANGE", b"{ns}z", b"4", b"2", b"BYSCORE"], EMPTY),
            k(&[b"ZRANGE", b"{ns}z", b"x", b"2", b"BYSCORE"], err(ERR)),
        ],
    ),
    Case::new(
        "zrange_bylex",
        "docs/PRD.md §4.2 ZRANGE BYLEX: `[`/`(` bounds, `-`/`+`, LIMIT, REV \
         with reversed bounds; invalid range items and WITHSCORES are errors.",
        &[
            x(
                &[
                    b"ZADD", b"{ns}l", b"0", b"a", b"0", b"b", b"0", b"c", b"0", b"d", b"0", b"e",
                ],
                int(5),
            ),
            x(
                &[b"ZRANGE", b"{ns}l", b"[b", b"[d", b"BYLEX"],
                E::Arr(&[bulk(b"b"), bulk(b"c"), bulk(b"d")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}l", b"(b", b"(d", b"BYLEX"],
                E::Arr(&[bulk(b"c")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}l", b"-", b"+", b"BYLEX"],
                E::Arr(&[bulk(b"a"), bulk(b"b"), bulk(b"c"), bulk(b"d"), bulk(b"e")]),
            ),
            x(
                &[
                    b"ZRANGE", b"{ns}l", b"[b", b"+", b"BYLEX", b"LIMIT", b"1", b"2",
                ],
                E::Arr(&[bulk(b"c"), bulk(b"d")]),
            ),
            x(
                &[b"ZRANGE", b"{ns}l", b"[d", b"[b", b"BYLEX", b"REV"],
                E::Arr(&[bulk(b"d"), bulk(b"c"), bulk(b"b")]),
            ),
            x(
                &[
                    b"ZRANGE", b"{ns}l", b"+", b"-", b"BYLEX", b"REV", b"LIMIT", b"0", b"2",
                ],
                E::Arr(&[bulk(b"e"), bulk(b"d")]),
            ),
            k(&[b"ZRANGE", b"{ns}l", b"b", b"[d", b"BYLEX"], err(ERR)),
            k(
                &[b"ZRANGE", b"{ns}l", b"[a", b"[c", b"BYLEX", b"WITHSCORES"],
                err(SYNTAX),
            ),
        ],
    ),
    Case::new(
        "zrange_option_errors",
        "docs/PRD.md §4.2 ZRANGE error paths: LIMIT without BYSCORE/BYLEX, \
         both BYSCORE and BYLEX, non-integer rank, arity, wrong type.",
        &[
            x(&[b"ZADD", b"{ns}z", b"1", b"a"], int(1)),
            x(&[b"SET", b"{ns}s", b"v"], OK),
            k(
                &[b"ZRANGE", b"{ns}z", b"0", b"-1", b"LIMIT", b"0", b"1"],
                err(SYNTAX),
            ),
            k(
                &[b"ZRANGE", b"{ns}z", b"0", b"1", b"BYSCORE", b"BYLEX"],
                err(SYNTAX),
            ),
            k(&[b"ZRANGE", b"{ns}z", b"a", b"b"], err(NOT_INT)),
            k(&[b"ZRANGE", b"{ns}z", b"0", b"1", b"BOGUS"], err(SYNTAX)),
            k(&[b"ZRANGE", b"{ns}z", b"0"], err(ARITY)),
            k(&[b"ZRANGE", b"{ns}s", b"0", b"-1"], err(WRONGTYPE)),
        ],
    ),
    Case::new(
        "zset_errors",
        "docs/PRD.md §4.2 sorted-set error paths: invalid scores, odd ZADD \
         arguments, wrong type, arity.",
        &[
            x(&[b"SET", b"{ns}s", b"v"], OK),
            k(&[b"ZADD", b"{ns}z", b"notafloat", b"m"], err(ERR)),
            k(&[b"ZADD", b"{ns}z", b"nan", b"m"], err(ERR)),
            k(&[b"ZADD", b"{ns}z", b"1"], err(ARITY)),
            k(&[b"ZADD", b"{ns}z", b"1", b"a", b"2"], err(ARITY)),
            k(&[b"ZADD", b"{ns}s", b"1", b"m"], err(WRONGTYPE)),
            k(&[b"ZSCORE", b"{ns}s", b"m"], err(WRONGTYPE)),
            k(&[b"ZCARD", b"{ns}s"], err(WRONGTYPE)),
            k(&[b"ZREM", b"{ns}s", b"m"], err(WRONGTYPE)),
            k(&[b"ZREMRANGEBYSCORE", b"{ns}s", b"0", b"1"], err(WRONGTYPE)),
            k(&[b"ZSCORE", b"{ns}z"], err(ARITY)),
            k(&[b"ZREM", b"{ns}z"], err(ARITY)),
            k(&[b"ZCARD"], err(ARITY)),
            x(&[b"EXISTS", b"{ns}z"], int(0)),
        ],
    ),
    Case::new(
        "zremrangebyscore",
        "docs/PRD.md §4.2 ZREMRANGEBYSCORE: inclusive and exclusive bounds, \
         infinities, removal of an emptied set, invalid bounds.",
        &[
            x(
                &[
                    b"ZADD", b"{ns}z", b"1", b"a", b"2", b"b", b"3", b"c", b"4", b"d", b"5", b"e",
                ],
                int(5),
            ),
            x(&[b"ZREMRANGEBYSCORE", b"{ns}z", b"2", b"3"], int(2)),
            x(
                &[b"ZRANGE", b"{ns}z", b"0", b"-1"],
                E::Arr(&[bulk(b"a"), bulk(b"d"), bulk(b"e")]),
            ),
            x(&[b"ZREMRANGEBYSCORE", b"{ns}z", b"(1", b"(5"], int(1)),
            x(&[b"ZREMRANGEBYSCORE", b"{ns}z", b"-inf", b"+inf"], int(2)),
            x(&[b"EXISTS", b"{ns}z"], int(0)),
            x(&[b"ZREMRANGEBYSCORE", b"{ns}missing", b"0", b"1"], int(0)),
            k(&[b"ZREMRANGEBYSCORE", b"{ns}z", b"x", b"1"], err(ERR)),
            k(&[b"ZREMRANGEBYSCORE", b"{ns}z", b"1"], err(ARITY)),
        ],
    ),
    // --- Bitmaps ---
    Case::new(
        "bitmap_basic",
        "docs/PRD.md §4.2 SETBIT, GETBIT, BITCOUNT: previous-bit replies, \
         unset and far offsets read 0, counts follow sets and clears.",
        &[
            x(&[b"SETBIT", b"{ns}b", b"7", b"1"], int(0)),
            x(&[b"SETBIT", b"{ns}b", b"7", b"1"], int(1)),
            x(&[b"GETBIT", b"{ns}b", b"7"], int(1)),
            x(&[b"GETBIT", b"{ns}b", b"6"], int(0)),
            x(&[b"GETBIT", b"{ns}b", b"100000"], int(0)),
            x(&[b"GETBIT", b"{ns}missing", b"0"], int(0)),
            x(&[b"SETBIT", b"{ns}b", b"100", b"1"], int(0)),
            x(&[b"BITCOUNT", b"{ns}b"], int(2)),
            x(&[b"SETBIT", b"{ns}b", b"7", b"0"], int(1)),
            x(&[b"BITCOUNT", b"{ns}b"], int(1)),
            x(&[b"BITCOUNT", b"{ns}missing"], int(0)),
        ],
    ),
    Case::new(
        "bitmap_errors",
        "docs/PRD.md §4.2 bitmap error paths: negative and >= 2^32 offsets, \
         bit values other than 0/1, non-integer offsets, wrong type, arity.",
        &[
            k(&[b"SETBIT", b"{ns}b", b"-1", b"1"], err(BIT_OFFSET)),
            k(&[b"SETBIT", b"{ns}b", b"4294967296", b"1"], err(BIT_OFFSET)),
            k(&[b"SETBIT", b"{ns}b", b"abc", b"1"], err(BIT_OFFSET)),
            k(&[b"SETBIT", b"{ns}b", b"0", b"2"], err(BIT_VALUE)),
            k(&[b"SETBIT", b"{ns}b", b"0", b"x"], err(BIT_VALUE)),
            k(&[b"GETBIT", b"{ns}b", b"-1"], err(BIT_OFFSET)),
            k(&[b"GETBIT", b"{ns}b", b"4294967296"], err(BIT_OFFSET)),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            k(&[b"SETBIT", b"{ns}h", b"0", b"1"], err(WRONGTYPE)),
            k(&[b"GETBIT", b"{ns}h", b"0"], err(WRONGTYPE)),
            k(&[b"BITCOUNT", b"{ns}h"], err(WRONGTYPE)),
            k(&[b"SETBIT", b"{ns}b", b"1"], err(ARITY)),
            k(&[b"GETBIT", b"{ns}b"], err(ARITY)),
            k(&[b"BITCOUNT"], err(ARITY)),
            x(&[b"EXISTS", b"{ns}b"], int(0)),
        ],
    ),
    Case::new(
        "bitmap_string_interop",
        "In Redis a bitmap is a string: GETBIT reads a SET value, TYPE says \
         string, GET returns the bytes. docs/PRD.md §4.2 backs bitmaps with \
         a separate set but does not document a difference.",
        &[
            x(&[b"SET", b"{ns}s", b"a"], OK),
            k(
                &[b"GETBIT", b"{ns}s", b"1"],
                E::Unpinned("expanse-kv bitmaps are a separate type"),
            ),
            k(
                &[b"BITCOUNT", b"{ns}s"],
                E::Unpinned("expanse-kv bitmaps are a separate type"),
            ),
            x(&[b"SETBIT", b"{ns}b", b"1", b"1"], int(0)),
            x(&[b"TYPE", b"{ns}b"], E::Simple(b"string")),
            k(
                &[b"GET", b"{ns}b"],
                E::Unpinned("expanse-kv bitmaps are a separate type"),
            ),
        ],
    ),
    // --- Transactions ---
    Case::new(
        "multi_exec_basic",
        "docs/PRD.md §4.2 MULTI/EXEC: commands are QUEUED and EXEC returns \
         their replies in order; an empty transaction returns an empty array.",
        &[
            x(&[b"MULTI"], OK),
            x(&[b"SET", b"{ns}a", b"1"], QUEUED),
            x(&[b"INCR", b"{ns}a"], QUEUED),
            x(&[b"GET", b"{ns}a"], QUEUED),
            x(&[b"GET", b"{ns}missing"], QUEUED),
            x(&[b"EXEC"], E::Arr(&[OK, int(2), bulk(b"2"), NIL])),
            x(&[b"MULTI"], OK),
            x(&[b"EXEC"], EMPTY),
        ],
    ),
    Case::new(
        "multi_discard_and_misuse",
        "docs/PRD.md §4.2 DISCARD: drops the queue; EXEC and DISCARD outside \
         MULTI and a nested MULTI are errors; a nested MULTI makes EXEC \
         return EXECABORT.",
        &[
            x(&[b"MULTI"], OK),
            x(&[b"SET", b"{ns}a", b"1"], QUEUED),
            x(&[b"DISCARD"], OK),
            x(&[b"GET", b"{ns}a"], NIL),
            k(&[b"DISCARD"], err(b"ERR DISCARD without MULTI")),
            k(&[b"EXEC"], err(b"ERR EXEC without MULTI")),
            x(&[b"MULTI"], OK),
            k(&[b"MULTI"], err(b"ERR MULTI calls can not be nested")),
            x(&[b"SET", b"{ns}b", b"1"], QUEUED),
            k(&[b"EXEC"], err(EXECABORT)),
            x(&[b"GET", b"{ns}b"], NIL),
        ],
    ),
    Case::new(
        "multi_control_arity",
        "docs/PRD.md §4.2 MULTI queue-time errors: MULTI, DISCARD and EXEC take \
         no arguments. MULTI and DISCARD with one abort the open transaction \
         without ending it; EXEC with one ends it.",
        &[
            k(&[b"MULTI", b"x"], err(ARITY)),
            k(&[b"DISCARD", b"x"], err(ARITY)),
            k(&[b"EXEC", b"x"], err(EXECABORT_ARITY)),
            x(&[b"SET", b"{ns}a", b"0"], OK),
            x(&[b"MULTI"], OK),
            x(&[b"SET", b"{ns}a", b"1"], QUEUED),
            k(&[b"DISCARD", b"x"], err(ARITY)),
            x(&[b"SET", b"{ns}a", b"2"], QUEUED),
            k(&[b"EXEC"], err(EXECABORT)),
            x(&[b"MULTI"], OK),
            k(&[b"MULTI", b"x"], err(ARITY)),
            k(&[b"EXEC"], err(EXECABORT)),
            x(&[b"MULTI"], OK),
            x(&[b"SET", b"{ns}a", b"3"], QUEUED),
            k(&[b"EXEC", b"x"], err(EXECABORT_ARITY)),
            k(&[b"EXEC"], err(b"ERR EXEC without MULTI")),
            x(&[b"GET", b"{ns}a"], bulk(b"0")),
        ],
    ),
    Case::new(
        "multi_queue_time_errors",
        "docs/PRD.md §4.2 MULTI queue-time errors: an unknown or wrong-arity \
         command queued in MULTI makes EXEC return EXECABORT and discards the \
         queue.",
        &[
            x(&[b"MULTI"], OK),
            x(&[b"SET", b"{ns}a", b"1"], QUEUED),
            k(&[b"NO_SUCH_CMD", b"x"], err(UNKNOWN)),
            k(&[b"EXEC"], err(EXECABORT)),
            x(&[b"GET", b"{ns}a"], NIL),
            x(&[b"MULTI"], OK),
            x(&[b"SET", b"{ns}b", b"2"], QUEUED),
            k(&[b"SET", b"{ns}only_key"], err(ARITY)),
            k(&[b"EXEC"], err(EXECABORT)),
            x(&[b"GET", b"{ns}b"], NIL),
        ],
    ),
    Case::new(
        "multi_exec_time_error_does_not_abort",
        "docs/PRD.md §4.2 MULTI/EXEC: a command that fails only when executed \
         (INCR on a non-integer, HSET on a string) returns its error in place \
         and the other commands apply.",
        &[
            x(&[b"SET", b"{ns}s", b"text"], OK),
            x(&[b"MULTI"], OK),
            x(&[b"INCR", b"{ns}s"], QUEUED),
            x(&[b"HSET", b"{ns}s", b"f", b"v"], QUEUED),
            x(&[b"SET", b"{ns}t", b"1"], QUEUED),
            k(&[b"EXEC"], E::Arr(&[err(NOT_INT), err(WRONGTYPE), OK])),
            x(&[b"GET", b"{ns}t"], bulk(b"1")),
            x(&[b"GET", b"{ns}s"], bulk(b"text")),
        ],
    ),
    // --- Cross-command error paths ---
    Case::new(
        "wrongtype_across_kinds",
        "docs/PRD.md §4.2: every typed command on a key of another kind \
         replies WRONGTYPE and changes nothing.",
        &[
            x(&[b"SET", b"{ns}s", b"v"], OK),
            x(&[b"HSET", b"{ns}h", b"f", b"v"], int(1)),
            x(&[b"ZADD", b"{ns}z", b"1", b"m"], int(1)),
            k(&[b"GET", b"{ns}h"], err(WRONGTYPE)),
            k(&[b"GET", b"{ns}z"], err(WRONGTYPE)),
            k(&[b"HGET", b"{ns}z", b"f"], err(WRONGTYPE)),
            k(&[b"ZSCORE", b"{ns}h", b"m"], err(WRONGTYPE)),
            k(&[b"ZRANGE", b"{ns}h", b"0", b"-1"], err(WRONGTYPE)),
            k(&[b"HLEN", b"{ns}z"], err(WRONGTYPE)),
            k(&[b"INCR", b"{ns}z"], err(WRONGTYPE)),
            k(&[b"INCRBY", b"{ns}h", b"1"], err(WRONGTYPE)),
            k(&[b"DECR", b"{ns}h"], err(WRONGTYPE)),
            x(&[b"GET", b"{ns}s"], bulk(b"v")),
            x(&[b"HGET", b"{ns}h", b"f"], bulk(b"v")),
            x(&[b"ZSCORE", b"{ns}z", b"m"], E::Score("1")),
        ],
    ),
    Case::new(
        "unknown_command_and_case_insensitivity",
        "docs/PRD.md §4.2: an unknown command is an ERR; command names are \
         case-insensitive.",
        &[
            k(&[b"NO_SUCH_CMD", b"x"], err(UNKNOWN)),
            x(&[b"set", b"{ns}a", b"1"], OK),
            x(&[b"GeT", b"{ns}a"], bulk(b"1")),
            x(&[b"hset", b"{ns}h", b"f", b"v"], int(1)),
            x(&[b"zAdD", b"{ns}z", b"1", b"m"], int(1)),
        ],
    ),
    Case::new(
        "wrong_arity_strings",
        "docs/PRD.md §4.2 string and key commands with too few or too many \
         arguments.",
        &[
            k(&[b"GET"], err(ARITY)),
            k(&[b"GET", b"{ns}a", b"{ns}b"], err(ARITY)),
            k(&[b"SET", b"{ns}a"], err(ARITY)),
            k(&[b"SET"], err(ARITY)),
            k(&[b"DECR"], err(ARITY)),
            k(&[b"INCRBY", b"{ns}a", b"1", b"2"], err(ARITY)),
            k(&[b"PTTL"], err(ARITY)),
            k(&[b"PERSIST"], err(ARITY)),
            k(&[b"PEXPIRE", b"{ns}a"], err(ARITY)),
            k(&[b"TTL", b"{ns}a", b"{ns}b"], err(ARITY)),
            x(&[b"EXISTS", b"{ns}a"], int(0)),
        ],
    ),
];

fn leak<T>(v: Vec<T>) -> &'static [T] {
    Box::leak(v.into_boxed_slice())
}

/// The `SET` option matrix of docs/PRD.md §4.2: every TTL option (none,
/// `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`) × every condition (none, `NX`,
/// `XX`) × with and without `GET`, each on a missing key and on an existing
/// key that has a TTL. Each combination is one case whose reply, resulting
/// value and resulting TTL are pinned to Redis `SET` semantics.
pub fn set_matrix() -> Vec<Case> {
    const TTLS: &[(&str, &[&[u8]])] = &[
        ("plain", &[]),
        ("ex", &[b"EX", b"100"]),
        ("px", &[b"PX", b"100000"]),
        ("exat", &[b"EXAT", b"4102444800"]),
        ("pxat", &[b"PXAT", b"4102444800000"]),
        ("keepttl", &[b"KEEPTTL"]),
    ];
    const CONDS: &[(&str, Option<&[u8]>)] =
        &[("any", None), ("nx", Some(b"NX")), ("xx", Some(b"XX"))];
    let mut cases = Vec::new();
    for &(ttl_name, ttl_args) in TTLS {
        for &(cond_name, cond) in CONDS {
            for get in [false, true] {
                for existing in [false, true] {
                    let applies = match cond {
                        None => true,
                        Some(c) if c == b"NX" => !existing,
                        Some(_) => existing,
                    };
                    let mut args: Vec<&'static [u8]> = vec![b"SET", b"{ns}k", b"new"];
                    args.extend_from_slice(ttl_args);
                    args.extend(cond);
                    if get {
                        args.push(b"GET");
                    }
                    let reply = match (get, existing, applies) {
                        (true, true, _) => bulk(b"old"),
                        (true, false, _) | (false, _, false) => NIL,
                        (false, _, true) => OK,
                    };
                    let value = match (applies, existing) {
                        (true, _) => bulk(b"new"),
                        (false, true) => bulk(b"old"),
                        (false, false) => NIL,
                    };
                    const OLD_TTL: Expect = E::IntIn(498, 500);
                    let ttl = match (applies, existing, ttl_name) {
                        (false, false, _) => int(-2),
                        (false, true, _) => OLD_TTL,
                        (true, _, "plain") => int(-1),
                        (true, _, "ex" | "px") => E::IntIn(98, 100),
                        (true, _, "exat" | "pxat") => E::IntIn(1, 4_102_444_800),
                        (true, true, _) => OLD_TTL,
                        (true, false, _) => int(-1),
                    };
                    let mut steps = Vec::new();
                    if existing {
                        steps.push(x(&[b"SET", b"{ns}k", b"old", b"EX", b"500"], OK));
                    }
                    steps.push(x(leak(args.clone()), reply));
                    steps.push(x(&[b"GET", b"{ns}k"], value));
                    steps.push(c(&[b"TTL", b"{ns}k"], Cmp::Within(2), ttl));
                    let state = if existing { "existing" } else { "missing" };
                    let shown: Vec<String> = args[3..]
                        .iter()
                        .map(|a| String::from_utf8_lossy(a).into_owned())
                        .collect();
                    cases.push(Case {
                        name: Box::leak(
                            format!(
                                "set_matrix_{ttl_name}_{cond_name}{}_on_{state}",
                                if get { "_get" } else { "" }
                            )
                            .into_boxed_str(),
                        ),
                        note: Box::leak(
                            format!(
                                "docs/PRD.md §4.2 SET options: `SET k new {}` on a {state} key \
                                 (an existing key has TTL 500 s); reply, value and TTL pinned to \
                                 Redis SET semantics, TTL compared within 2 s.",
                                shown.join(" ")
                            )
                            .into_boxed_str(),
                        ),
                        profile: Profile::Shared,
                        protos: Protos::Both,
                        divergence: None,
                        steps: leak(steps),
                    });
                }
            }
        }
    }
    cases
}

/// Every case: the hand-written ones, then the `SET` matrix.
pub fn all_cases() -> Vec<Case> {
    let mut cases = CASES.to_vec();
    cases.extend(set_matrix());
    cases
}
