//! Execution conformance subset adapted from partiql/partiql-tests.
//!
//! Upstream fixtures are Ion environments and cannot be consumed directly by
//! logq's file-table interface. The JSON manifest therefore hand-ports supported
//! cases onto one JSONL environment and records the upstream area each case came
//! from. Unsupported upstream areas live in an explicit, reasoned skip list.

use serde_json::Value;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("conformance")
        .join(name)
}

#[test]
fn supported_partiql_subset_matches_expected_results() {
    let manifest: Value = serde_json::from_slice(&std::fs::read(fixture_path("cases.json")).unwrap()).unwrap();
    let cases = manifest["cases"].as_array().unwrap();
    assert!(cases.len() >= 50, "the conformance subset unexpectedly shrank");

    let input_path = fixture_path("input.jsonl");
    let input_bytes = std::fs::read(&input_path).unwrap();
    let file_table = format!("it:jsonl={}", input_path.display());

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let source = case["source"].as_str().unwrap();
        let query = case["query"].as_str().unwrap();
        assert!(!source.is_empty(), "{name} has no upstream source attribution");

        for (pipeline, threads, use_stdin) in [("row", "1", true), ("batch1", "1", false), ("parallel4", "4", false)] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args(["query", query, "--output", "json", "--threads", threads]);
            let output = if use_stdin {
                cmd.args(["--table", "it:jsonl=stdin"])
                    .env("LOGQ_STDIN_ROW_READER", "1")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());
                let mut child = cmd.spawn().unwrap();
                child.stdin.take().unwrap().write_all(&input_bytes).unwrap();
                child.wait_with_output().unwrap()
            } else {
                cmd.args(["--table", &file_table])
                    .env_remove("LOGQ_STDIN_ROW_READER")
                    .output()
                    .unwrap()
            };
            assert!(
                output.status.success(),
                "{name} ({pipeline}) failed for `{query}`:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let actual: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
                panic!(
                    "{name} ({pipeline}) returned invalid JSON ({error}): {}",
                    String::from_utf8_lossy(&output.stdout)
                )
            });
            assert_eq!(actual, case["expected"], "{name} ({pipeline}) failed for `{query}`");
        }
    }
}

#[test]
fn unsupported_partiql_areas_have_explicit_reasons() {
    let skips: Value = serde_json::from_slice(&std::fs::read(fixture_path("skips.json")).unwrap()).unwrap();
    let skipped_areas = skips["skipped_areas"].as_array().unwrap();
    assert!(!skipped_areas.is_empty());
    for skipped in skipped_areas {
        assert!(!skipped["upstream_path"].as_str().unwrap().is_empty());
        assert!(!skipped["reason"].as_str().unwrap().is_empty());
    }
}
