//! Queries with one event that fails: each event of a small query for each operator that spills, and
//! events of a parallel scan. What a refused charge has to lead to, function by function, is in
//! `scripts/fault_boundary_model.py`, with many more queries.

use super::run_case;
use crate::execution::pipeline::test_support::within_patience;
use serde_json::{Value, json};
use std::fmt::Write;
use std::path::Path;

const BUDGET: usize = crate::execution::spill::MIN_HASH_SPILL_BUDGET;
const ROWS: usize = 24;

/// Text of 9,000 bytes that no compression helps with: a few rows are more than the budget holds.
fn wide(id: usize) -> String {
    let mut state = id as u32 + 1;
    let mut text = String::new();
    while text.len() < 9_000 {
        state = state.wrapping_mul(48_271) % 0x7fff_ffff;
        write!(text, "{state:08x}").unwrap();
    }
    text
}

/// `a` has the rows 0 to 23 and `b` the rows 12 to 35, each with a wide text of its own.
fn write_tables(directory: &Path) {
    for (table, first) in [("a", 0), ("b", ROWS / 2)] {
        let lines: String = (first..first + ROWS)
            .map(|id| format!("{{\"id\":{id},\"s\":\"{}\"}}\n", wide(id)))
            .collect();
        std::fs::write(directory.join(table), lines).unwrap();
    }
}

fn case(directory: &Path, sql: &str, threads: usize, budget: usize, steps: Value) -> Value {
    json!({
        "sql": sql,
        "tables": {"a": directory.join("a"), "b": directory.join("b")},
        "threads": threads,
        "budget": budget,
        "steps": steps,
    })
}

/// The reports of a case, without the line about the process: other tests start threads too.
fn reports(case: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    run_case(&case.to_string(), &mut out).unwrap();
    let mut lines: Vec<Value> = out
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert!(lines.pop().unwrap().get("os_threads").is_some());
    lines
}

/// Whatever became of the query, nothing of it is left.
fn assert_nothing_is_left(report: &Value) {
    let left = &report["left"];
    for what in ["charged", "trackers", "waiting_for_memory", "released_too_much"] {
        assert_eq!(left[what], 0, "{what}: {report}");
    }
    let tallies = [&left["files"], &left["threads"]];
    for tally in tallies.into_iter().chain(left["waits"].as_object().unwrap().values()) {
        assert_eq!(tally["begun"], tally["ended"], "{report}");
    }
}

/// The first `rows` lines of `text`.
fn lines(text: &str, rows: u64) -> &str {
    let end = match rows {
        0 => 0,
        rows => text
            .match_indices('\n')
            .nth(rows as usize - 1)
            .map_or(text.len(), |(at, _)| at + 1),
    };
    &text[..end]
}

const QUERIES: [&str; 5] = [
    "select id, s from a order by s, id",
    "select s, count(*) as n from a group by s",
    "select distinct s from a",
    "select a.id as x, b.s as y from a join b on a.s = b.s",
    "select s from a except select s from b",
];

/// `scripts/fault_boundary_fuzz.py` has the writes and reads one by one.
fn events_can_fail(sql: &str) {
    let directory = tempfile::tempdir().unwrap();
    write_tables(directory.path());
    let faults = [
        ("create", "fail", "injected create failure"),
        ("write", "fail", "injected write failure"),
        ("write", "zero", "failed to write whole buffer"),
        ("read", "fail", "injected read failure"),
        ("read", "truncate", "failed to fill whole buffer"),
        ("write", "short", ""),
        ("read", "interrupt", ""),
        ("reserve", "refuse", "query exceeded memory budget (--max-memory)"),
    ];
    let mut steps = vec![json!({"name": "clean"})];
    for (kind, action, _) in faults {
        let positions: &[&str] = match kind {
            "create" | "reserve" => &["each"],
            _ => &["first", "middle", "last", "beyond"],
        };
        steps.extend(
            positions
                .iter()
                .map(|at| json!({"name": action, "fault": {"kind": kind, "action": action, "at": at}})),
        );
    }
    steps.push(json!({"name": "clean"}));
    let reports = reports(&case(directory.path(), sql, 1, BUDGET, Value::Array(steps)));
    let clean = &reports[0];
    assert_eq!(clean["error"], Value::Null, "{sql}");
    assert!(clean["created"].as_u64() > Some(0), "{sql} did not spill");
    let (mut survived, mut refused) = (0, 0);
    for report in &reports {
        assert_nothing_is_left(report);
        let hits = report["hits"].as_array().unwrap();
        let fault = &report["fault"];
        if fault.is_null() || fault["nth"].as_u64() > report["reachable"].as_u64() {
            assert!(hits.is_empty() && report["is_same_work"] == true, "{sql}: {report}");
            assert_eq!(report["stdout"], clean["stdout"], "{sql}");
            continue;
        }
        assert_eq!(hits.len(), 1, "{sql}: {report}");
        let mut expected = faults
            .iter()
            .filter(|(kind, action, _)| fault["kind"] == *kind && fault["action"] == *action);
        let (kind, _, expected) = expected.next().unwrap();
        let is_refusal = *kind == "reserve";
        match report["error"].as_str() {
            None => {
                assert!(expected.is_empty() || is_refusal, "{sql} hides an error: {report}");
                assert_eq!(report["stdout"], clean["stdout"], "{sql}: {report}");
                survived += usize::from(is_refusal);
            }
            Some(error) => {
                assert!(!expected.is_empty() && error.contains(expected), "{sql}: {error}");
                // What was handed out before the event, and nothing after it.
                let before = lines(clean["stdout"].as_str().unwrap(), hits[0]["rows"].as_u64().unwrap());
                assert_eq!(report["stdout"], before, "{sql}: {error}");
                refused += usize::from(is_refusal);
            }
        }
    }
    assert!(survived > 0 && refused > 0, "{sql}: {survived} and {refused}");
}

#[test]
fn events_of_a_sort_can_fail() {
    events_can_fail(QUERIES[0]);
}

#[test]
fn events_of_a_grouping_can_fail() {
    events_can_fail(QUERIES[1]);
}

#[test]
fn events_of_distinct_can_fail() {
    events_can_fail(QUERIES[2]);
}

#[test]
fn events_of_a_join_can_fail() {
    events_can_fail(QUERIES[3]);
}

#[test]
fn events_of_a_set_operation_can_fail() {
    events_can_fail(QUERIES[4]);
}

/// Queries whose decoders take zeros for values: text of no length, no groups, no matches.
const TAKES_ZEROS: [&str; 11] = [
    "select id, s from a order by s, id",
    "select id, s from a order by s, id limit 20",
    "select s, count(*) as n from a group by s",
    "select id > 11 as k, count(distinct s) as n, sum(id) as t from a group by id > 11",
    "select distinct * from a",
    "select * from a except select * from b",
    "select a.id as x, b.s as y from a left join b on a.s = b.s",
    "select a.id as x, b.s as y from a full join b on a.s = b.s",
    "select count(distinct s) as n from a",
    "select percentile_disc(0.5) within group (order by s asc) as m from a",
    "select s, approx_count_distinct(id) as n from a group by s",
];

/// Each read of a query finds zeros, as where a write was lost.
fn holes_are_reported(queries: &[&str]) {
    let directory = tempfile::tempdir().unwrap();
    write_tables(directory.path());
    let hole = json!({"name": "hole", "fault": {"kind": "read", "action": "hole", "at": "each"}});
    for sql in queries {
        let steps = json!([{"name": "clean"}, hole]);
        let reports = reports(&case(directory.path(), sql, 1, BUDGET, steps));
        assert_eq!(reports[0]["error"], Value::Null, "{sql}");
        // One for each read, and one after the last.
        let reads = reports[0]["read"].as_u64().unwrap() as usize;
        assert!(reads > 0 && reports.len() == reads + 2, "{sql}: {reads} reads");
        for report in &reports[1..=reads] {
            assert_nothing_is_left(report);
            let error = report["error"].as_str().unwrap_or("no error");
            assert!(
                error.contains("corrupt spill data"),
                "{sql}: {error}: {}",
                report["fault"]
            );
            // A set operation hands on the rows that it had found, and then the error.
            let rows = report["rows"].as_u64().unwrap();
            assert!(rows >= report["hits"][0]["rows"].as_u64().unwrap(), "{report}");
            let before = lines(reports[0]["stdout"].as_str().unwrap(), rows);
            assert_eq!(report["stdout"], before, "{sql}: {}", report["fault"]);
        }
    }
}

#[test]
fn a_hole_in_the_file_of_a_sort_or_a_grouping_is_no_value() {
    holes_are_reported(&TAKES_ZEROS[..4]);
}

#[test]
fn a_hole_in_the_file_of_a_set_operation_or_a_join_is_no_value() {
    holes_are_reported(&TAKES_ZEROS[4..8]);
}

#[test]
fn a_hole_in_the_file_of_an_aggregate_is_no_value() {
    holes_are_reported(&TAKES_ZEROS[8..]);
}

#[test]
fn a_reader_that_goes_away_leaves_nothing_behind() {
    let directory = tempfile::tempdir().unwrap();
    write_tables(directory.path());
    let steps = json!([
        {"name": "clean"},
        {"name": "limit", "ending": {"rows": 1}},
        {"name": "closed pipe", "ending": {"bytes": 100}},
        {"name": "clean"},
    ]);
    for sql in QUERIES {
        let reports = reports(&case(directory.path(), sql, 1, BUDGET, steps.clone()));
        reports.iter().for_each(assert_nothing_is_left);
        let output = |step: usize| reports[step]["stdout"].as_str().unwrap();
        assert!(output(0).starts_with(output(1)) && !output(1).is_empty(), "{sql}");
        assert_eq!(output(2), &output(0)[..100]);
        assert!(reports[2]["error"].as_str().unwrap().contains("broken pipe"), "{sql}");
        assert_eq!(output(3), output(0));
    }
}

/// Small inputs are read in parallel if they are compressed.
#[test]
fn a_parallel_scan_goes_on_after_a_refusal() {
    within_patience(|| {
        let directory = tempfile::tempdir().unwrap();
        let lines: String = (0..30_000)
            .map(|id| format!("{{\"id\":{id},\"s\":\"s{id}\"}}\n"))
            .collect();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut encoder, lines.as_bytes()).unwrap();
        std::fs::write(directory.path().join("a"), encoder.finish().unwrap()).unwrap();
        std::fs::write(directory.path().join("b"), "").unwrap();
        let refuse = |lane: Value| json!({"name": "refused", "fault": {"kind": "reserve", "action": "refuse", "at": {"nth": 1}, "lane": lane}});
        let steps = json!([
            {"name": "clean"},
            refuse(json!({"morsel": 0})),
            refuse(json!({"morsel": 2})),
            refuse(json!({"chunk": 0})),
            refuse(json!({"chunk": 2})),
            refuse(json!({"morsel": 1_000_000})),
            {"name": "limit", "ending": {"rows": 1}},
            {"name": "clean"},
        ]);
        let sql = "select id, s from a where id >= 0";
        let reports = reports(&case(directory.path(), sql, 3, 3 << 20, steps));
        assert!(reports[0]["operators"].to_string().contains("MorselStreamingStream"));
        for (step, report) in reports.iter().enumerate() {
            assert_nothing_is_left(report);
            assert_eq!(report["left"]["threads"]["begun"], 3, "two workers and the framer");
            assert_eq!(report["error"], Value::Null);
            assert_eq!(
                report["hits"].as_array().unwrap().len(),
                usize::from((1..5).contains(&step))
            );
            if step != 6 {
                assert_eq!(report["stdout"], reports[0]["stdout"], "{step}");
            }
        }
    });
}

#[test]
fn a_fault_in_one_query_does_not_reach_another() {
    let directory = tempfile::tempdir().unwrap();
    write_tables(directory.path());
    let fail = json!({"name": "write", "fault": {"kind": "write", "action": "fail", "at": "each"}});
    std::thread::scope(|scope| {
        let failing = scope.spawn(|| {
            let steps = json!([{"name": "clean"}, fail]);
            reports(&case(directory.path(), QUERIES[1], 1, BUDGET, steps))
        });
        let clean = vec![json!({"name": "clean"}); 40];
        for report in reports(&case(directory.path(), QUERIES[1], 1, BUDGET, Value::Array(clean))) {
            assert!(report["error"].is_null() && report["is_same_work"] == true, "{report}");
        }
        let failed = failing.join().unwrap();
        assert!(failed.iter().filter(|report| !report["error"].is_null()).count() > 10);
    });
}

#[test]
fn a_case_says_nothing_but_what_the_runner_knows() {
    let directory = tempfile::tempdir().unwrap();
    write_tables(directory.path());
    let refused = |steps: Value| {
        let case = case(directory.path(), QUERIES[0], 1, BUDGET, steps);
        run_case(&case.to_string(), &mut Vec::new()).unwrap_err().to_string()
    };
    let fault = |kind: &str, action: &str| json!({"kind": kind, "action": action, "at": "first"});
    let clean = json!({"name": "clean"});
    assert!(refused(json!([{"name": "x", "fault": fault("read", "fail")}])).contains("first step"));
    assert!(refused(json!([clean, {"name": "x", "fault": fault("create", "short")}])).contains("Create cannot Short"));
    assert!(refused(json!([clean, {"name": "x", "fault": fault("merge", "fail")}])).contains("Merge cannot Fail"));
    assert!(refused(json!([{"name": "x", "command": "rm"}])).contains("unknown field"));
}

/// A pipe that stays open is the one thing that a query cannot leave alone: nobody but its writer
/// ends a read that waits for it. The thread of that read stays, and it holds the way to the memory
/// tracker, but no memory, no file, and nobody waits for it. It is over when the writer is.
#[cfg(unix)]
#[test]
fn a_silent_pipe_keeps_the_thread_that_reads_it() {
    within_patience(|| {
        let directory = tempfile::tempdir().unwrap();
        let pipe = directory.path().join("a");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&pipe)
                .status()
                .unwrap()
                .success()
        );
        std::fs::write(directory.path().join("b"), "").unwrap();
        let writer = {
            let pipe = pipe.clone();
            std::thread::spawn(move || {
                let mut file = std::fs::OpenOptions::new().write(true).open(pipe).unwrap();
                let lines: String = (0..100_000).map(|id| format!("{{\"id\":{id}}}\n")).collect();
                // The reader may be gone before all is written.
                let _ = std::io::Write::write_all(&mut file, lines.as_bytes());
                file
            })
        };
        let steps = json!([{"name": "limit", "ending": {"rows": 1}}]);
        let sql = "select id from a where id >= 0";
        let reports = reports(&case(directory.path(), sql, 3, 3 << 20, steps));
        let left = &reports[0]["left"];
        assert!(!reports[0]["stdout"].as_str().unwrap().is_empty());
        assert_eq!([&left["charged"], &left["waiting_for_memory"]], [0, 0], "{left}");
        assert_eq!(left["files"]["begun"], left["files"]["ended"]);
        drop(writer.join().unwrap());
    });
}
