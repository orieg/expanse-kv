//! Differential harness against a running Valkey server (`AGENTS.md` §3.1).
//!
//! The case catalogue ([`cases`]) covers the `docs/PRD.md` §4.2 command
//! matrix: every command and listed option, under RESP2 and RESP3, with
//! their error paths. Each case is a command script; each step carries a
//! comparator (how the `expanse-kv` and Valkey replies are compared) and a
//! pin (the reply `expanse-kv` must give).
//!
//! # Without Valkey (CI)
//!
//! `differential_against_valkey` skips with a printed notice. The self-tests
//! still run every case against in-process `expanse-kv` servers:
//! `every_case_matches_its_pins` checks every pinned reply, and
//! `runner_agrees_with_itself_when_both_sides_are_expanse_kv` runs the full
//! differential path with a second `expanse-kv` as the reference.
//! `every_prd_matrix_command_has_a_case` parses §4.2 from `docs/PRD.md` and
//! fails when a command or option there has no case.
//!
//! # Against Valkey
//!
//! Point `VALKEY_URL` at the `host:port` of a Valkey server you control:
//!
//! ```text
//! VALKEY_URL=$VALKEY_URL cargo test -p expanse-kv --test valkey_differential \
//!     differential_against_valkey -- --nocapture
//! ```
//!
//! Every key a `Profile::Shared` case touches carries the per-run namespace
//! `{ns}`, so those cases never read or write another key and delete their
//! own afterwards. Cases that read or clear the whole keyspace (`DBSIZE`,
//! `FLUSHDB`) or set `requirepass` with `CONFIG SET` run only when
//! `VALKEY_DISPOSABLE=1` declares the server disposable; otherwise they are
//! reported `SKIPPED`.
//!
//! # Reading the report
//!
//! One line per case and protocol:
//!
//! - `AGREE` — every reply pair agreed under its comparator.
//! - `DIFFER` — an unexpected disagreement; the test fails and lists it.
//! - `EXPECTED-DIVERGENCE` — the case carries a [`cases::DIVERGENCES`]
//!   marker (a difference `docs/PRD.md` documents) and disagreed. Listed
//!   separately; not a failure.
//! - `DIVERGENCE-ABSENT` — a marked case agreed: the PRD note is stale or,
//!   for an "unverified" note, now verified against that Valkey version.
//! - `SKIPPED` — a disposable-server case without `VALKEY_DISPOSABLE=1`.
//!
//! Steps pinned `Expect::Unpinned` are behaviours where `expanse-kv` is not
//! known to match Redis and the PRD is silent; a Valkey run settles them.

mod cases;
mod coverage;
mod expect;
mod reply;
mod runner;

use cases::{Case, DIVERGENCES, Exercise, Profile, Protos, Step, all_cases};
use reply::{Cmp, Reply, compare};
use runner::{ExpansePair, NS, Record, Side, run_case, run_namespace, runtime, substitute};

/// Environment variable naming the Valkey server (`host:port`).
const VALKEY_URL: &str = "VALKEY_URL";

/// Environment variable that declares the Valkey server disposable (`1`).
const VALKEY_DISPOSABLE: &str = "VALKEY_DISPOSABLE";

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

/// Reads `VALKEY_DISPOSABLE`: unset, empty or `0` is `false`, `1` is
/// `true`, anything else is an error.
fn disposable(raw: Option<String>) -> Result<bool, String> {
    match raw.as_deref().map(str::trim) {
        None | Some("") | Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(other) => Err(format!("{VALKEY_DISPOSABLE}={other:?} is not 0 or 1")),
    }
}

/// The protocols `case` runs under (`false` = RESP2, `true` = RESP3).
fn protocols(case: &Case) -> &'static [bool] {
    match case.protos {
        Protos::Both => &[false, true],
        Protos::Resp2 => &[false],
    }
}

fn proto_name(resp3: bool) -> &'static str {
    if resp3 { "RESP3" } else { "RESP2" }
}

/// Every pinned reply in `transcript` that does not match its pin.
fn pin_failures(case: &Case, transcript: &[Record], ns: &[u8]) -> Vec<String> {
    let mut failures = Vec::new();
    for r in transcript {
        let (pin, what) = match r.step {
            Some(i) => (case.steps[i].pin(), format!("step {i}")),
            None => (
                expect::Expect::Check(expect::hello_resp3, "RESP3 HELLO, proto 3"),
                "setup".into(),
            ),
        };
        if let expect::Expect::Unpinned(why) = pin {
            println!(
                "UNPINNED {} {} {what} `{}`: expanse-kv replies {:?} ({why})",
                case.name,
                proto_name(r.resp3),
                r.label,
                String::from_utf8_lossy(&r.wire)
            );
        }
        let ok = Reply::parse(&r.wire).is_ok_and(|reply| pin.matches(&reply, r.resp3, ns));
        if !ok {
            failures.push(format!(
                "{} {} {what} `{}`: got {:?}, pinned {}",
                case.name,
                proto_name(r.resp3),
                r.label,
                String::from_utf8_lossy(&r.wire),
                pin.describe()
            ));
        }
    }
    failures
}

/// Every reply pair in two aligned transcripts that disagrees.
fn disagreements(case: &Case, ours: &[Record], theirs: &[Record]) -> Vec<String> {
    assert_eq!(
        ours.len(),
        theirs.len(),
        "{}: transcripts misaligned",
        case.name
    );
    let mut out = Vec::new();
    for (a, b) in ours.iter().zip(theirs) {
        let cmp = a.step.map_or(Cmp::Hello, |i| case.steps[i].cmp());
        if let Err(why) = compare(cmp, &a.wire, &b.wire) {
            let at = a.step.map_or("setup".into(), |i| format!("step {i}"));
            out.push(format!("{at} `{}`: {why}", a.label));
        }
    }
    out
}

/// The outcome of one case under one protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Verdict {
    Agree,
    Differ(Vec<String>),
    Expected(&'static str, Vec<String>),
    DivergenceAbsent(&'static str),
    Skipped(&'static str),
}

/// Classifies a case's disagreements against Valkey: a disagreement in a
/// case with a divergence marker is expected; one in any other case is not.
fn classify(case: &Case, diffs: Vec<String>) -> Verdict {
    match (case.divergence, diffs.is_empty()) {
        (None, true) => Verdict::Agree,
        (None, false) => Verdict::Differ(diffs),
        (Some(id), false) => Verdict::Expected(id, diffs),
        (Some(id), true) => Verdict::DivergenceAbsent(id),
    }
}

/// The result of a differential run.
struct Outcome {
    /// Unexpected disagreements, one line each.
    failures: Vec<String>,
    /// Case-protocol runs per verdict word (`AGREE`, `SKIPPED`, ...).
    counts: std::collections::BTreeMap<&'static str, usize>,
}

/// Runs every case on a fresh `expanse-kv` pair and on `reference`
/// (`host:port`, disposable), prints one line per case and protocol, and
/// returns the unexpected disagreements. With no reference, a second
/// `expanse-kv` pair stands in and every disagreement is unexpected,
/// markers included.
fn run_differential(reference: Option<(String, bool)>, ns: &[u8]) -> Outcome {
    let rt = runtime();
    rt.block_on(async {
        let ours = ExpansePair::start().await;
        let (theirs, second, disposable) = match &reference {
            Some((addr, disposable)) => (Side::Valkey { addr: addr.clone() }, None, *disposable),
            None => {
                let pair = ExpansePair::start().await;
                (pair.side(), Some(pair), true)
            }
        };
        let against_valkey = reference.is_some();
        let ours_side = ours.side();
        let mut failures = Vec::new();
        let mut expected = Vec::new();
        let mut counts = std::collections::BTreeMap::<&'static str, usize>::new();
        for case in all_cases() {
            for &resp3 in protocols(&case) {
                let verdict = if case.profile != Profile::Shared && !disposable {
                    Verdict::Skipped("needs VALKEY_DISPOSABLE=1")
                } else {
                    let t = run_case(&case, resp3, &[&ours_side, &theirs], ns).await;
                    let diffs = disagreements(&case, &t[0], &t[1]);
                    if against_valkey {
                        classify(&case, diffs)
                    } else if diffs.is_empty() {
                        Verdict::Agree
                    } else {
                        Verdict::Differ(diffs)
                    }
                };
                let tag = format!("{} [{}]", case.name, proto_name(resp3));
                let word = match &verdict {
                    Verdict::Agree => "AGREE",
                    Verdict::Differ(d) => {
                        failures.extend(d.iter().map(|d| format!("{tag} {d}")));
                        "DIFFER"
                    }
                    Verdict::Expected(id, d) => {
                        expected.extend(d.iter().map(|d| format!("{tag} ({id}) {d}")));
                        "EXPECTED-DIVERGENCE"
                    }
                    Verdict::DivergenceAbsent(_) => "DIVERGENCE-ABSENT",
                    Verdict::Skipped(_) => "SKIPPED",
                };
                *counts.entry(word).or_default() += 1;
                let detail = match &verdict {
                    Verdict::Expected(id, _) | Verdict::DivergenceAbsent(id) => {
                        format!(" [marker {id}]")
                    }
                    Verdict::Skipped(why) => format!(" ({why})"),
                    _ => String::new(),
                };
                println!("{word} {tag}{detail}: {}", case.note);
            }
        }
        println!("\nSummary: {counts:?}");
        if !expected.is_empty() {
            println!("\nExpected divergences (documented in docs/PRD.md, not failures):");
            for d in DIVERGENCES {
                println!("  {}: {} ({})", d.id, d.what, d.prd);
            }
            for e in &expected {
                println!("  {e}");
            }
        }
        ours.stop().await;
        if let Some(pair) = second {
            pair.stop().await;
        }
        Outcome { failures, counts }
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
                all_cases().len()
            );
            return;
        }
        Err(e) => panic!("{e}"),
    };
    let disposable =
        disposable(std::env::var(VALKEY_DISPOSABLE).ok()).unwrap_or_else(|e| panic!("{e}"));
    let failures = run_differential(Some((valkey, disposable)), &run_namespace()).failures;
    assert!(
        failures.is_empty(),
        "{} unexpected disagreement(s) with Valkey:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Exercises the differential path end to end with a second `expanse-kv`
/// as the reference: every case, marked or not, must agree with itself,
/// which catches scripts that hang, leak keys, depend on timing or parse
/// replies wrongly before a Valkey run depends on them. It says nothing
/// about Valkey compatibility.
#[test]
fn runner_agrees_with_itself_when_both_sides_are_expanse_kv() {
    let out = run_differential(None, &run_namespace());
    assert!(out.failures.is_empty(), "{}", out.failures.join("\n"));
    let runs: usize = all_cases().iter().map(|c| protocols(c).len()).sum();
    assert_eq!(out.counts.get("AGREE"), Some(&runs), "{:?}", out.counts);
}

/// Drives the Valkey code path with an `expanse-kv` server standing in for
/// Valkey and `VALKEY_DISPOSABLE` unset: disposable-server cases are
/// skipped, marked cases report their divergence as absent, and the rest
/// agree. It checks the classification and skipping, not compatibility.
#[test]
fn valkey_path_skips_disposable_cases_and_classifies_markers() {
    let rt = runtime();
    let stand_in = rt.block_on(runner::Server::start(None));
    let out = run_differential(Some((stand_in.addr.clone(), false)), &run_namespace());
    rt.block_on(stand_in.stop());
    assert!(out.failures.is_empty(), "{}", out.failures.join("\n"));
    let cases = all_cases();
    let runs = |pred: &dyn Fn(&Case) -> bool| -> usize {
        cases
            .iter()
            .filter(|c| pred(c))
            .map(|c| protocols(c).len())
            .sum()
    };
    let skipped = runs(&|c| c.profile != Profile::Shared);
    let absent = runs(&|c| c.profile == Profile::Shared && c.divergence.is_some());
    let agree = runs(&|c| c.profile == Profile::Shared && c.divergence.is_none());
    assert!(skipped > 0 && absent > 0 && agree > 0);
    assert_eq!(
        out.counts.get("SKIPPED"),
        Some(&skipped),
        "{:?}",
        out.counts
    );
    assert_eq!(
        out.counts.get("DIVERGENCE-ABSENT"),
        Some(&absent),
        "{:?}",
        out.counts
    );
    assert_eq!(out.counts.get("AGREE"), Some(&agree), "{:?}", out.counts);
    assert_eq!(out.counts.len(), 3, "{:?}", out.counts);
}

/// Every case, under every protocol it runs in, against `expanse-kv` alone:
/// each reply must match its pin. A regression in `expanse-kv` fails here
/// without Valkey.
#[test]
fn every_case_matches_its_pins() {
    let ns = run_namespace();
    let failures = runtime().block_on(async {
        let pair = ExpansePair::start().await;
        let side = pair.side();
        let mut failures = Vec::new();
        for case in all_cases() {
            for &resp3 in protocols(&case) {
                let t = run_case(&case, resp3, &[&side], &ns).await;
                failures.extend(pin_failures(&case, &t[0], &ns));
            }
        }
        pair.stop().await;
        failures
    });
    assert!(
        failures.is_empty(),
        "{} pin failure(s):\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn every_prd_matrix_command_has_a_case() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/PRD.md");
    let prd = std::fs::read_to_string(path).expect("read docs/PRD.md");
    let matrix = coverage::parse_matrix(&prd).expect("parse §4.2");
    // A reformatted §4.2 that the parser no longer reads fails here rather
    // than passing with nothing to cover.
    assert!(matrix.len() >= 45, "parsed only {} commands", matrix.len());
    let set = matrix.iter().find(|c| c.words == ["SET"]).expect("SET");
    assert_eq!(
        set.options,
        ["EX", "PX", "EXAT", "PXAT", "NX", "XX", "KEEPTTL", "GET"]
    );
    let zrange = matrix
        .iter()
        .find(|c| c.words == ["ZRANGE"])
        .expect("ZRANGE");
    assert_eq!(zrange.options, ["BYSCORE", "BYLEX", "REV", "LIMIT"]);
    assert!(matrix.iter().any(|c| c.words == ["MEMORY", "USAGE"]));
    let missing = coverage::uncovered(&matrix, &all_cases());
    assert!(
        missing.is_empty(),
        "§4.2 without a case:\n{}",
        missing.join("\n")
    );
}

#[test]
fn coverage_check_flags_an_uncovered_command_or_option() {
    let prd = "# PRD\n### 4.2 Command Matrix (MVP)\n\
               - **Strings:** `GET`, `SET` (`EX`, `NOPE`), `MEMORY USAGE`, `FROB`.\n\
               - **Scans:** `SCAN` (with `MATCH prefix*` accelerated), backed by `SyncExpanseSet`.\n\
               #### Next\n- **Later:** `IGNORED`\n";
    let matrix = coverage::parse_matrix(prd).expect("parse");
    let names: Vec<String> = matrix.iter().map(|c| c.words.join(" ")).collect();
    assert_eq!(names, ["GET", "SET", "MEMORY USAGE", "FROB", "SCAN"]);
    assert_eq!(matrix[1].options, ["EX", "NOPE"]);
    assert_eq!(matrix[4].options, ["MATCH"]);
    let missing = coverage::uncovered(&matrix, &all_cases());
    assert_eq!(
        missing,
        [
            "SET NOPE: no case uses the option",
            "FROB: no case sends it",
        ]
    );
    assert!(coverage::parse_matrix("no heading").is_err());
}

#[test]
fn divergence_markers_and_profiles_are_consistent() {
    let cases = all_cases();
    let mut ids = std::collections::BTreeSet::new();
    for d in DIVERGENCES {
        assert!(ids.insert(d.id), "duplicate divergence {}", d.id);
        assert!(d.prd.starts_with("docs/PRD.md §4."), "{}: {}", d.id, d.prd);
        let marked = cases.iter().filter(|c| c.divergence == Some(d.id)).count();
        match d.exercise {
            Exercise::Cases => assert!(marked > 0, "{} has no case", d.id),
            Exercise::Normalised(why) | Exercise::NotOverTheWire(why) => {
                assert_eq!(marked, 0, "{} is not exercised by cases", d.id);
                assert!(!why.is_empty(), "{} has no reason", d.id);
            }
        }
    }
    // The three unverified glob edge cases each have their own case.
    for id in [
        "glob-close-bracket-first",
        "glob-reversed-range",
        "glob-unclosed-bracket",
    ] {
        assert_eq!(
            cases.iter().filter(|c| c.divergence == Some(id)).count(),
            1,
            "{id}"
        );
    }
    for case in &cases {
        if let Some(id) = case.divergence {
            assert!(ids.contains(id), "{}: unknown marker {id}", case.name);
        }
        if case.profile == Profile::RequirePass {
            assert_eq!(
                case.protos,
                Protos::Resp2,
                "{}: HELLO 3 precedes AUTH",
                case.name
            );
        }
        for step in case.steps {
            let w = step.words();
            let whole_server = w.first().is_some_and(|c| {
                c.eq_ignore_ascii_case(b"FLUSHDB")
                    || c.eq_ignore_ascii_case(b"DBSIZE")
                    || c.eq_ignore_ascii_case(b"CONFIG")
            });
            assert!(
                !whole_server || case.profile != Profile::Shared,
                "{}: {step:?} needs a disposable profile",
                case.name
            );
            if let expect::Expect::Unpinned(why) = step.pin() {
                assert!(
                    why.len() > 10,
                    "{}: unpinned step without a reason",
                    case.name
                );
            }
        }
    }
}

#[test]
fn every_case_is_namespaced_and_documented() {
    let mut names = std::collections::BTreeSet::new();
    for case in all_cases() {
        assert!(names.insert(case.name), "duplicate case {}", case.name);
        assert!(case.note.len() > 20, "{} has no note", case.name);
        for step in case.steps {
            let keyed = match step {
                Step::Cmd { args, .. } => {
                    let cmd = args[0].to_ascii_uppercase();
                    let keys: &[&[u8]] = match cmd.as_slice() {
                        // No key arguments.
                        b"PING" | b"ECHO" | b"HELLO" | b"AUTH" | b"QUIT" | b"INFO" | b"DBSIZE"
                        | b"FLUSHDB" | b"COMMAND" | b"MULTI" | b"EXEC" | b"DISCARD"
                        | b"NO_SUCH_CMD" => &[],
                        b"MEMORY" => args.get(2..).unwrap_or_default(),
                        // Every argument is a key.
                        b"MGET" | b"DEL" | b"UNLINK" | b"EXISTS" => &args[1..],
                        b"MSET" => &args[1..],
                        // The pattern after MATCH is the only key-like argument.
                        b"SCAN" => {
                            let m = args.iter().position(|a| a.eq_ignore_ascii_case(b"MATCH"));
                            assert!(
                                args.len() <= 1 || m.is_some(),
                                "{}: SCAN without MATCH would list foreign keys",
                                case.name
                            );
                            m.map_or(&[][..], |i| &args[i + 1..i + 2])
                        }
                        _ => args.get(1..2).unwrap_or_default(),
                    };
                    let keys: Vec<&[u8]> = if cmd.as_slice() == b"MSET" {
                        keys.iter().step_by(2).copied().collect()
                    } else {
                        keys.to_vec()
                    };
                    keys.iter().all(|k| k.starts_with(NS))
                }
                Step::Scan { prefix, opts, .. } => {
                    let m = opts.iter().position(|a| *a == b"MATCH");
                    let pattern_ok = m.is_some_and(|i| opts[i + 1].starts_with(NS));
                    // HSCAN scans one namespaced key; SCAN must MATCH within it.
                    prefix.get(1).is_some_and(|k| k.starts_with(NS)) || pattern_ok
                }
                Step::Quit | Step::Sleep(_) => true,
            };
            assert!(keyed, "{}: step {step:?} escapes the namespace", case.name);
        }
    }
}

#[test]
fn compare_accepts_equal_replies() {
    assert_eq!(compare(Cmp::Exact, b"+OK\r\n", b"+OK\r\n"), Ok(()));
    assert_eq!(compare(Cmp::Exact, b"$-1\r\n", b"$-1\r\n"), Ok(()));
    assert_eq!(
        compare(
            Cmp::Exact,
            b"*2\r\n:1\r\n$1\r\na\r\n",
            b"*2\r\n:1\r\n$1\r\na\r\n"
        ),
        Ok(())
    );
}

#[test]
fn compare_rejects_differing_replies() {
    use Cmp::{ErrorKind, Exact, Unordered};
    assert!(compare(Exact, b"+OK\r\n", b"$-1\r\n").is_err());
    assert!(compare(Exact, b":1\r\n", b":0\r\n").is_err());
    assert!(compare(Exact, b"$1\r\na\r\n", b"$1\r\nb\r\n").is_err());
    // A nil bulk, a nil array and the RESP3 null are different replies.
    assert!(compare(Exact, b"$-1\r\n", b"*-1\r\n").is_err());
    assert!(compare(Exact, b"$-1\r\n", b"_\r\n").is_err());
    // Under ErrorKind, non-error values must still match exactly.
    assert!(compare(ErrorKind, b":1\r\n", b":2\r\n").is_err());
    // Order matters unless the step says otherwise.
    let ab = b"*2\r\n$1\r\na\r\n$1\r\nb\r\n";
    let ba = b"*2\r\n$1\r\nb\r\n$1\r\na\r\n";
    assert!(compare(Exact, ab, ba).is_err());
    assert_eq!(compare(Unordered, ab, ba), Ok(()));
    assert!(compare(Unordered, ab, b"*1\r\n$1\r\na\r\n").is_err());
    // An array and a RESP3 set are different containers.
    assert!(compare(Unordered, ab, b"~2\r\n$1\r\na\r\n$1\r\nb\r\n").is_err());
}

#[test]
fn compare_matches_errors_by_kind_not_text() {
    use Cmp::{ErrorKind, Exact};
    let ours = b"-ERR unknown command 'NO_SUCH_CMD'\r\n";
    let theirs = b"-ERR unknown command 'NO_SUCH_CMD', with args beginning with: 'x' \r\n";
    assert!(compare(Exact, ours, theirs).is_err());
    assert_eq!(compare(ErrorKind, ours, theirs), Ok(()));
    assert!(compare(ErrorKind, b"-ERR syntax error\r\n", b"-WRONGTYPE x\r\n").is_err());
    assert!(compare(ErrorKind, b"-EXECABORT a\r\n", b"-ERR a\r\n").is_err());
    assert!(compare(ErrorKind, b"-ERR x\r\n", b"+OK\r\n").is_err());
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
fn normalising_comparators_ignore_only_their_documented_difference() {
    // Pairs: order-free, but the pairing and the container must match.
    let p1 = b"*4\r\n$1\r\nf\r\n$1\r\n1\r\n$1\r\ng\r\n$1\r\n2\r\n";
    let p2 = b"*4\r\n$1\r\ng\r\n$1\r\n2\r\n$1\r\nf\r\n$1\r\n1\r\n";
    let swapped = b"*4\r\n$1\r\nf\r\n$1\r\n2\r\n$1\r\ng\r\n$1\r\n1\r\n";
    let map = b"%2\r\n$1\r\ng\r\n$1\r\n2\r\n$1\r\nf\r\n$1\r\n1\r\n";
    assert_eq!(compare(Cmp::Pairs, p1, p2), Ok(()));
    assert!(compare(Cmp::Pairs, p1, swapped).is_err());
    assert!(compare(Cmp::Pairs, p1, map).is_err());
    assert_eq!(
        compare(
            Cmp::Pairs,
            map,
            b"%2\r\n$1\r\nf\r\n$1\r\n1\r\n$1\r\ng\r\n$1\r\n2\r\n"
        ),
        Ok(())
    );
    // Within: tolerance on non-negative values, sentinels exact.
    assert_eq!(compare(Cmp::Within(2), b":100\r\n", b":98\r\n"), Ok(()));
    assert!(compare(Cmp::Within(2), b":100\r\n", b":97\r\n").is_err());
    assert!(compare(Cmp::Within(2), b":-1\r\n", b":0\r\n").is_err());
    assert!(compare(Cmp::Within(2), b":-1\r\n", b":-2\r\n").is_err());
    // Info: values free, listed fields required in both, body well-formed.
    let a = b"$27\r\n# S\r\nredis_version:1\r\nx:1\r\n\r\n";
    let b = b"=31\r\ntxt:# S\r\nredis_version:9\r\ny:2\r\n\r\n";
    assert_eq!(compare(Cmp::Info(&["redis_version"]), a, b), Ok(()));
    assert!(compare(Cmp::Info(&["x"]), a, b).is_err());
    assert!(compare(Cmp::Info(&[]), a, b"$7\r\nno info\r\n").is_err());
    // Hello: identity free; container and proto must match.
    let h2 = b"*4\r\n$6\r\nserver\r\n$1\r\na\r\n$5\r\nproto\r\n:2\r\n";
    let h2b = b"*4\r\n$5\r\nproto\r\n:2\r\n$6\r\nserver\r\n$1\r\nb\r\n";
    let h3 = b"%2\r\n$6\r\nserver\r\n$1\r\na\r\n$5\r\nproto\r\n:3\r\n";
    assert_eq!(compare(Cmp::Hello, h2, h2b), Ok(()));
    assert!(compare(Cmp::Hello, h2, h3).is_err());
    assert!(
        compare(
            Cmp::Hello,
            h2,
            b"*4\r\n$6\r\nserver\r\n$1\r\na\r\n$5\r\nproto\r\n:3\r\n"
        )
        .is_err()
    );
    // MemoryBytes: any positive counts; nil only matches nil.
    assert_eq!(compare(Cmp::MemoryBytes, b":56\r\n", b":72\r\n"), Ok(()));
    assert!(compare(Cmp::MemoryBytes, b":0\r\n", b":72\r\n").is_err());
    assert!(compare(Cmp::MemoryBytes, b":56\r\n", b"$-1\r\n").is_err());
}

#[test]
fn pins_follow_the_protocol() {
    use expect::Expect as E;
    let parse = |w: &[u8]| Reply::parse(w).expect("parse");
    let ns = b"p:";
    assert!(E::Nil.matches(&parse(b"$-1\r\n"), false, ns));
    assert!(!E::Nil.matches(&parse(b"$-1\r\n"), true, ns));
    assert!(E::Nil.matches(&parse(b"_\r\n"), true, ns));
    assert!(E::Score("1.5").matches(&parse(b"$3\r\n1.5\r\n"), false, ns));
    assert!(E::Score("1.5").matches(&parse(b",1.5\r\n"), true, ns));
    assert!(!E::Score("1.5").matches(&parse(b"$3\r\n1.5\r\n"), true, ns));
    assert!(E::Score("-inf").matches(&parse(b",-inf\r\n"), true, ns));
    let pairs = E::Pairs(&[
        (E::Bulk(b"f"), E::Bulk(b"1")),
        (E::Bulk(b"g"), E::Bulk(b"2")),
    ]);
    assert!(pairs.matches(
        &parse(b"*4\r\n$1\r\ng\r\n$1\r\n2\r\n$1\r\nf\r\n$1\r\n1\r\n"),
        false,
        ns
    ));
    assert!(pairs.matches(
        &parse(b"%2\r\n$1\r\nf\r\n$1\r\n1\r\n$1\r\ng\r\n$1\r\n2\r\n"),
        true,
        ns
    ));
    assert!(!pairs.matches(
        &parse(b"*4\r\n$1\r\nf\r\n$1\r\n2\r\n$1\r\ng\r\n$1\r\n1\r\n"),
        false,
        ns
    ));
    let scored = E::Scored(&[(b"a", "1"), (b"b", "2.5")]);
    assert!(scored.matches(
        &parse(b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$3\r\n2.5\r\n"),
        false,
        ns
    ));
    assert!(scored.matches(
        &parse(b"*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,2.5\r\n"),
        true,
        ns
    ));
    assert!(!scored.matches(
        &parse(b"*4\r\n$1\r\nb\r\n$3\r\n2.5\r\n$1\r\na\r\n$1\r\n1\r\n"),
        false,
        ns
    ));
    // `{ns}` in a pinned bulk string is the run namespace.
    assert!(E::Bulk(b"{ns}k").matches(&parse(b"$3\r\np:k\r\n"), false, ns));
    let bag = E::Bag(&[E::Bulk(b"{ns}a"), E::Bulk(b"{ns}b")]);
    assert!(bag.matches(&parse(b"*2\r\n$3\r\np:b\r\n$3\r\np:a\r\n"), false, ns));
    assert!(!bag.matches(&parse(b"*2\r\n$3\r\np:a\r\n$3\r\np:a\r\n"), false, ns));
    assert!(E::Err(b"ERR syntax").matches(&parse(b"-ERR syntax error\r\n"), false, ns));
    assert!(!E::Err(b"ERR syntax").matches(&parse(b"-WRONGTYPE x\r\n"), false, ns));
}

#[test]
fn classification_separates_expected_from_unexpected() {
    let plain = cases::CASES
        .iter()
        .find(|c| c.divergence.is_none())
        .expect("plain");
    let marked = cases::CASES
        .iter()
        .find(|c| c.divergence == Some("glob-reversed-range"))
        .expect("marked");
    let d = vec!["step 1: x".to_string()];
    assert_eq!(classify(plain, Vec::new()), Verdict::Agree);
    assert_eq!(classify(plain, d.clone()), Verdict::Differ(d.clone()));
    assert_eq!(
        classify(marked, d.clone()),
        Verdict::Expected("glob-reversed-range", d)
    );
    assert_eq!(
        classify(marked, Vec::new()),
        Verdict::DivergenceAbsent("glob-reversed-range")
    );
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

    assert_eq!(disposable(None), Ok(false));
    assert_eq!(disposable(Some("0".into())), Ok(false));
    assert_eq!(disposable(Some("1".into())), Ok(true));
    assert!(disposable(Some("yes".into())).is_err());
}
