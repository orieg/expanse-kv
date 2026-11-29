//! Fixture tests for `scripts/verify_bench_reply_lengths.py`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn write_raw(dir: &Path, arm: &str, block: usize, cell: &str, json: &str) {
    let p = dir.join(arm).join(format!("block_{block}"));
    fs::create_dir_all(&p).unwrap();
    fs::write(p.join(format!("{cell}.json")), json).unwrap();
}

fn run_checker_with_arms(workdir: &Path, arms: &str, blocks: usize) -> (bool, String) {
    let script = repo_root()
        .join("scripts")
        .join("verify_bench_reply_lengths.py");
    let out = Command::new("python3")
        .arg(&script)
        .arg("--workdir")
        .arg(workdir)
        .arg("--arms")
        .arg(arms)
        .arg("--cells")
        .arg("read100_c32_p64,rw95_c32_p16,rw95_zipf_c32_p16")
        .arg("--blocks")
        .arg(blocks.to_string())
        .output()
        .expect("invoke python3 verify_bench_reply_lengths.py");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    (out.status.success(), stdout)
}

fn run_checker(workdir: &Path, blocks: usize) -> (bool, String) {
    run_checker_with_arms(workdir, "expanse,valkey,dragonfly", blocks)
}

#[test]
fn reply_length_checker_allows_per_block_seed_diff_and_catches_mismatch() {
    let tmp = std::env::temp_dir().join(format!("expanse-kv-rls-fixture-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();

    // Legitimate fixture:
    // - read100 constant across blocks and arms.
    // - rw95 differs legitimately between block_0 (seed-offset 0 -> 7819120)
    //   and block_1 (seed-offset 5 -> 7808736), while matching across all arms
    //   within each block.
    // - rw95_zipf: expanse & dragonfly use 1-port direct (7814636 / 7817527),
    //   while valkey uses 4-port routed (7814931 / 7818000) -> NOT_COMPARABLE
    //   across drivers, PASS within the (direct, 1) group.
    for arm in ["expanse", "valkey", "dragonfly"] {
        let shards = if arm == "valkey" { 4 } else { 1 };
        write_raw(
            &tmp,
            arm,
            0,
            "read100_c32_p64",
            &format!(r#"{{"workload":"read100","shards":{shards},"checksum":6400000}}"#),
        );
        write_raw(
            &tmp,
            arm,
            1,
            "read100_c32_p64",
            &format!(r#"{{"workload":"read100","shards":{shards},"checksum":6400000}}"#),
        );
        write_raw(
            &tmp,
            arm,
            0,
            "rw95_c32_p16",
            &format!(r#"{{"workload":"rw95","shards":{shards},"checksum":7819120}}"#),
        );
        write_raw(
            &tmp,
            arm,
            1,
            "rw95_c32_p16",
            &format!(r#"{{"workload":"rw95","shards":{shards},"checksum":7808736}}"#),
        );
        let zipf0 = if arm == "valkey" { 7814931 } else { 7814636 };
        let zipf1 = if arm == "valkey" { 7818000 } else { 7817527 };
        write_raw(
            &tmp,
            arm,
            0,
            "rw95_zipf_c32_p16",
            &format!(r#"{{"workload":"rw95_zipf","shards":{shards},"checksum":{zipf0}}}"#),
        );
        write_raw(
            &tmp,
            arm,
            1,
            "rw95_zipf_c32_p16",
            &format!(r#"{{"workload":"rw95_zipf","shards":{shards},"checksum":{zipf1}}}"#),
        );
    }

    let (ok, stdout) = run_checker(&tmp, 2);
    assert!(ok, "legitimate fixture should PASS, got:\n{stdout}");
    assert!(
        stdout.contains(r#""status": "PASS""#),
        "expected overall PASS:\n{stdout}"
    );
    assert!(
        stdout.contains(r#""status": "NOT_COMPARABLE""#),
        "expected Zipf cross-driver NOT_COMPARABLE status:\n{stdout}"
    );
    assert!(
        stdout.contains("not payload contents"),
        "expected explicit scope note:\n{stdout}"
    );

    // Mutate one arm in block_1 for rw95 -> must FAIL.
    write_raw(
        &tmp,
        "valkey",
        1,
        "rw95_c32_p16",
        r#"{"workload":"rw95","shards":4,"checksum":7808700}"#,
    );
    let (ok_bad, stdout_bad) = run_checker(&tmp, 2);
    assert!(!ok_bad, "wrong rw95 reply_length_sum must exit non-zero");
    assert!(
        stdout_bad.contains("rw95_c32_p16 block_1"),
        "failure must name cell and block:\n{stdout_bad}"
    );

    // Restore rw95 block_1, then mutate dragonfly (direct/1-port) on rw95_zipf -> must FAIL.
    write_raw(
        &tmp,
        "valkey",
        1,
        "rw95_c32_p16",
        r#"{"workload":"rw95","shards":4,"checksum":7808736}"#,
    );
    write_raw(
        &tmp,
        "dragonfly",
        0,
        "rw95_zipf_c32_p16",
        r#"{"workload":"rw95_zipf","shards":1,"checksum":7814000}"#,
    );
    let (ok_zipf_bad, stdout_zipf_bad) = run_checker(&tmp, 2);
    assert!(
        !ok_zipf_bad,
        "same-driver Zipf mismatch between expanse and dragonfly must fail"
    );
    assert!(
        stdout_zipf_bad.contains("rw95_zipf_c32_p16 block_0 (direct/1-port)"),
        "failure must name Zipf block and driver group:\n{stdout_zipf_bad}"
    );

    // Zero reply_length_sum must also fail.
    write_raw(
        &tmp,
        "dragonfly",
        0,
        "rw95_zipf_c32_p16",
        r#"{"workload":"rw95_zipf","shards":1,"checksum":7814636}"#,
    );
    write_raw(
        &tmp,
        "expanse",
        0,
        "read100_c32_p64",
        r#"{"workload":"read100","shards":1,"checksum":0}"#,
    );
    let (ok_zero, stdout_zero) = run_checker(&tmp, 2);
    assert!(!ok_zero, "zero reply_length_sum must fail");
    assert!(
        stdout_zero.contains("missing or zero reply_length_sum"),
        "expected zero-sum diagnostic:\n{stdout_zero}"
    );

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn reply_length_checker_reports_unrun_and_exits_nonzero_on_missing_or_single_arm_data() {
    let base = std::env::temp_dir().join(format!("expanse-kv-rls-unrun-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).unwrap();

    // 1. No files at all -> UNRUN, exit non-zero.
    let empty = base.join("empty");
    fs::create_dir_all(&empty).unwrap();
    let (ok_empty, out_empty) = run_checker(&empty, 2);
    assert!(!ok_empty, "no files at all must exit non-zero");
    assert!(
        out_empty.contains(r#""status": "UNRUN""#),
        "no files at all must report UNRUN:\n{out_empty}"
    );

    // 2. Only expanse present (--arms expanse) -> UNRUN (nothing compared), exit non-zero.
    let single = base.join("single_arm");
    for b in 0..2 {
        write_raw(
            &single,
            "expanse",
            b,
            "read100_c32_p64",
            r#"{"workload":"read100","shards":1,"checksum":6400000}"#,
        );
        write_raw(
            &single,
            "expanse",
            b,
            "rw95_c32_p16",
            r#"{"workload":"rw95","shards":1,"checksum":7819120}"#,
        );
        write_raw(
            &single,
            "expanse",
            b,
            "rw95_zipf_c32_p16",
            r#"{"workload":"rw95_zipf","shards":1,"checksum":7814636}"#,
        );
    }
    let (ok_single, out_single) = run_checker_with_arms(&single, "expanse", 2);
    assert!(
        !ok_single,
        "single-arm run with nothing compared must exit non-zero"
    );
    assert!(
        out_single.contains(r#""status": "UNRUN""#),
        "single-arm run must report UNRUN:\n{out_single}"
    );

    // 3. Valkey files absent when all 3 arms requested -> UNRUN, exit non-zero.
    let no_valkey = base.join("no_valkey");
    for arm in ["expanse", "dragonfly"] {
        for b in 0..2 {
            write_raw(
                &no_valkey,
                arm,
                b,
                "read100_c32_p64",
                r#"{"workload":"read100","shards":1,"checksum":6400000}"#,
            );
            write_raw(
                &no_valkey,
                arm,
                b,
                "rw95_c32_p16",
                r#"{"workload":"rw95","shards":1,"checksum":7819120}"#,
            );
            write_raw(
                &no_valkey,
                arm,
                b,
                "rw95_zipf_c32_p16",
                r#"{"workload":"rw95_zipf","shards":1,"checksum":7814636}"#,
            );
        }
    }
    let (ok_nv, out_nv) = run_checker(&no_valkey, 2);
    assert!(!ok_nv, "missing valkey arm must exit non-zero");
    assert!(
        out_nv.contains(r#""status": "UNRUN""#) && out_nv.contains("valkey"),
        "missing valkey arm must report UNRUN naming valkey:\n{out_nv}"
    );

    // 4. Block 1 absent for every arm when blocks=2 -> UNRUN, exit non-zero.
    let no_b1 = base.join("no_block1");
    for arm in ["expanse", "valkey", "dragonfly"] {
        let shards = if arm == "valkey" { 4 } else { 1 };
        write_raw(
            &no_b1,
            arm,
            0,
            "read100_c32_p64",
            &format!(r#"{{"workload":"read100","shards":{shards},"checksum":6400000}}"#),
        );
        write_raw(
            &no_b1,
            arm,
            0,
            "rw95_c32_p16",
            &format!(r#"{{"workload":"rw95","shards":{shards},"checksum":7819120}}"#),
        );
        let zipf0 = if arm == "valkey" { 7814931 } else { 7814636 };
        write_raw(
            &no_b1,
            arm,
            0,
            "rw95_zipf_c32_p16",
            &format!(r#"{{"workload":"rw95_zipf","shards":{shards},"checksum":{zipf0}}}"#),
        );
    }
    let (ok_nb1, out_nb1) = run_checker(&no_b1, 2);
    assert!(!ok_nb1, "missing block_1 must exit non-zero");
    assert!(
        out_nb1.contains(r#""status": "UNRUN""#) && out_nb1.contains("block_1"),
        "missing block_1 must report UNRUN naming block_1:\n{out_nb1}"
    );

    // 5. Unparsable JSON file -> UNRUN, exit non-zero.
    write_raw(&no_b1, "expanse", 0, "read100_c32_p64", "{not valid json");
    let (ok_bad_json, out_bad_json) = run_checker(&no_b1, 1);
    assert!(!ok_bad_json, "corrupt JSON file must exit non-zero");
    assert!(
        out_bad_json.contains(r#""status": "UNRUN""#) && out_bad_json.contains("unparsable"),
        "corrupt JSON must report UNRUN with unparsable diagnostic:\n{out_bad_json}"
    );

    let _ = fs::remove_dir_all(&base);
}
