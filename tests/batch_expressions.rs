use serde_json::{Value, json};
use std::process::{Command, Output, Stdio};

fn run(input: &str, sql: &str, threads: usize, row: bool) -> Output {
    run_format(input, sql, threads, row, "jsonl")
}

fn run_format(input: &str, sql: &str, threads: usize, row: bool, format: &str) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.jsonl");
    std::fs::write(&path, input).unwrap();
    let source = if row {
        "stdin".into()
    } else {
        path.display().to_string()
    };
    let input = if row {
        Stdio::from(std::fs::File::open(&path).unwrap())
    } else {
        Stdio::null()
    };
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            &threads.to_string(),
            "--table",
        ])
        .arg(format!("it:{format}={source}"))
        .arg(sql)
        .stdin(input)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap()
}

fn values(output: Output) -> Vec<Value> {
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn assert_batch(sql: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["explain", "--table", "it:jsonl=input.jsonl", sql])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let plan = String::from_utf8(output.stdout).unwrap();
    assert!(plan.contains("Execution pipeline: batch"), "{sql}: {plan}");
}

#[test]
fn arithmetic_cast_coalesce_and_string_projections_stay_batch() {
    let input = "{\"x\":2,\"label\":\"Alpha\"}\n{\"x\":null,\"label\":null}\n{}\n";
    let sql = "select x + 1 as n, cast(x as float) as f, coalesce(x, 7) as c, upper(label) as label from it";
    assert_batch(sql);
    let expected = vec![
        json!({"n":3,"f":2.0,"c":2,"label":"ALPHA"}),
        json!({"n":null,"f":null,"c":7,"label":null}),
        json!({"n":null,"f":null,"c":7,"label":null}),
    ];
    assert_eq!(values(run(input, sql, 1, true)), expected);
    for threads in [1, 4] {
        assert_eq!(values(run(input, sql, threads, false)), expected);
    }
}

#[test]
fn float_plus_chains_match_rows_across_masks_aliases_and_batch_type_changes() {
    // Decimal spelling makes the first complete batch Float64, including 2^53
    // where sixteen rounded +0.5 steps differ from one folded +8 operation.
    let mut input = String::new();
    for row in 0..2200 {
        input.push_str(match row % 6 {
            0 => "{\"v\":9007199254740992.0,\"keep\":true}\n",
            1 => "{\"v\":1.25,\"keep\":true}\n",
            2 => "{\"v\":null,\"keep\":true}\n",
            3 => "{\"keep\":true}\n",
            4 => "{\"v\":-2.5,\"keep\":false}\n",
            _ => "{\"v\":-0.0,\"keep\":true}\n",
        });
    }
    // Later batches can change to Mixed/Int64 and must conservatively use the
    // scalar evaluator without stale runtime type assumptions.
    input.push_str("{\"v\":3,\"keep\":true}\n{\"v\":\"bad\",\"keep\":false}\n");
    let chain = format!("v{}", " + 0.5".repeat(16));
    for sql in [
        format!("select {chain} as n, v + 1.25 as other from it where keep = true"),
        format!("select v as n, v + 1.25 as other, {chain} as n from it where keep = true"),
        format!("select sum({chain}) as n, count({chain}) as c from it where keep = true"),
        format!("select {chain} as n from it where keep = true order by n asc limit 8"),
    ] {
        assert_batch(&sql);
        let expected = run(&input, &sql, 1, true);
        assert!(
            expected.status.success(),
            "{}",
            String::from_utf8_lossy(&expected.stderr)
        );
        for threads in [1, 4] {
            let actual = run(&input, &sql, threads, false);
            assert!(actual.status.success(), "{}", String::from_utf8_lossy(&actual.stderr));
            assert_eq!(actual.stdout, expected.stdout, "{sql}, threads={threads}");
        }
    }
    let first = values(run(
        "{\"v\":9007199254740992.0}\n",
        &format!("select {chain} as n from it"),
        1,
        false,
    ));
    assert_eq!(first, vec![json!({"n":9007199254740992.0})]);
}

#[test]
fn float_column_add_and_constant_multiply_match_row_pipeline() {
    let mut input = String::new();
    for row in 0..2200 {
        input.push_str(match row % 8 {
            0 => "{\"x\":16777216.0,\"y\":0.5,\"keep\":true}\n",
            1 => "{\"x\":1.25,\"y\":2.5,\"keep\":true}\n",
            2 => "{\"x\":null,\"y\":1.0,\"keep\":true}\n",
            3 => "{\"y\":null,\"keep\":true}\n",
            4 => "{\"x\":null,\"keep\":true}\n",
            5 => "{\"x\":3.0,\"y\":null,\"keep\":true}\n",
            6 => "{\"x\":-2.5,\"y\":1.5,\"keep\":false}\n",
            _ => "{\"x\":-0.0,\"y\":-0.0,\"keep\":true}\n",
        });
    }
    // Runtime types can change in later batches; checked integer and mixed
    // evaluation must continue using scalar semantics.
    input.push_str("{\"x\":2,\"y\":3,\"keep\":true}\n{\"x\":\"bad\",\"y\":2.5,\"keep\":false}\n");
    for sql in [
        "select x + y as added, x * 1.25 as scaled, (x + y) * 0.5 + 0.25 as combined from it where keep = true",
        "select x + y as n, x * 1.25 as other, (x + y) * 0.5 as n from it where keep = true",
        "select sum(x + y) as added, sum(x * 1.25) as scaled from it where keep = true",
        "select (x + y) * 0.5 as n from it where keep = true order by n asc limit 8",
    ] {
        assert_batch(sql);
        let expected = run(&input, sql, 1, true);
        assert!(
            expected.status.success(),
            "{}",
            String::from_utf8_lossy(&expected.stderr)
        );
        for threads in [1, 4] {
            let actual = run(&input, sql, threads, false);
            assert!(actual.status.success(), "{}", String::from_utf8_lossy(&actual.stderr));
            assert_eq!(actual.stdout, expected.stdout, "{sql}, threads={threads}");
        }
    }
    for sql in [
        "select x + y as n, cast(bad as int) as bad from it limit 1",
        "select x * 1.25 as n, cast(bad as int) as bad from it limit 1",
        "select cast(bad as int) as n, x + y as n from it",
        "select cast(bad as int) as n, x * 1.25 as n from it",
    ] {
        let input = "{\"x\":1.25,\"y\":2.5,\"bad\":\"12\"}\n{\"x\":2.5,\"y\":1.0,\"bad\":\"bad\"}\n";
        let expected = run(input, sql, 1, true);
        for threads in [1, 4] {
            let actual = run(input, sql, threads, false);
            assert_eq!(actual.status.success(), expected.status.success(), "{sql}");
            if expected.status.success() {
                assert_eq!(actual.stdout, expected.stdout, "{sql}");
            } else {
                assert_eq!(actual.stderr, expected.stderr, "{sql}");
            }
        }
    }
}

#[test]
fn float_plus_chains_preserve_prefix_limit_and_overwritten_errors() {
    let input = "{\"v\":1.25,\"x\":\"12\",\"keep\":true}\n{\"v\":2.5,\"x\":\"bad\",\"keep\":true}\n";
    for sql in [
        "select v + 0.5 as n, cast(x as int) as x from it limit 1",
        "select v + 0.5 as n, cast(x as int) as x from it where keep = true limit 1",
        "select cast(x as int) as n, v + 0.5 as n from it",
        "select v + 0.5 as n, cast(x as int) as n from it",
    ] {
        let expected = run(input, sql, 1, true);
        for threads in [1, 4] {
            let actual = run(input, sql, threads, false);
            assert_eq!(actual.status.success(), expected.status.success(), "{sql}");
            if expected.status.success() {
                assert_eq!(actual.stdout, expected.stdout, "{sql}");
            } else {
                assert_eq!(actual.stderr, expected.stderr, "{sql}");
            }
        }
    }
}

/// Rows that cycle through a low-cardinality string column (dictionary-encoded by the scan),
/// a high-cardinality one, NULL, MISSING, an empty string and text beyond ASCII.
fn string_rows(rows: usize) -> String {
    let mut input = String::new();
    for row in 0..rows {
        // "GET", "get" and "Get" become one string under `lower` and `upper`: the kernel's
        // dictionary then holds equal entries under different codes.
        let method = ["GET", "post", "get", "DELETE", "Get"][row % 5];
        match row % 11 {
            3 => input.push_str(&format!("{{\"method\":null,\"path\":\"/api/v1/resource/{row}\",\"keep\":true}}\n")),
            5 => input.push_str(&format!("{{\"path\":\"/a//{row}\",\"keep\":true}}\n")),
            7 => input.push_str("{\"method\":\"\",\"path\":\"\",\"keep\":false}\n"),
            9 => input.push_str(&format!(
                "{{\"method\":\"Stra\u{df}e \u{3a3}\u{391}\u{3a3}\",\"path\":\"/\u{130}i/{row}/\u{e9}\",\"keep\":true}}\n"
            )),
            _ => input.push_str(&format!(
                "{{\"method\":\"{method}\",\"path\":\"/api/v1/resource/{row}\",\"keep\":true}}\n"
            )),
        }
    }
    input
}

fn assert_row_parity(input: &str, sql: &str) {
    let expected = run(input, sql, 1, true);
    for threads in [1, 4] {
        let actual = run(input, sql, threads, false);
        assert_eq!(
            (
                actual.status.code(),
                String::from_utf8_lossy(&actual.stdout),
                String::from_utf8_lossy(&actual.stderr)
            ),
            (
                expected.status.code(),
                String::from_utf8_lossy(&expected.stdout),
                String::from_utf8_lossy(&expected.stderr)
            ),
            "threads={threads}: {sql}"
        );
    }
}

#[test]
fn string_kernels_match_rows_on_dictionary_and_plain_columns() {
    let input = string_rows(2600);
    for sql in [
        "select lower(method) as m, upper(method) as u, upper(path) as p from it",
        "select split_part(path, '/', 5) as id, split_part(path, '//', 2) as rest, split_part(method, 'e', 1) as head from it",
        "select split_part(path, '/', 0) as none, split_part(path, '', 2) as first, split_part(path, '/', 99) as far from it",
        "select lower(upper(method)) as m, upper(split_part(path, '/', 2)) as api, method from it where keep = true",
        "select upper(method) as method, lower(method) as method, method as original from it",
        "select lower(method) as m, count(*) as c from it group by m order by m asc",
        "select distinct upper(method) as m from it order by m asc",
        "select upper(path) as p from it order by p desc limit 5",
    ] {
        assert_batch(sql);
        assert_row_parity(&input, sql);
    }
    // A value that is not a string fails on its own row, after the rows before it.
    for bad_row in [0, 5, 1023, 1024, 2500] {
        let mut lines: Vec<&str> = input.lines().collect();
        lines[bad_row] = "{\"method\":7,\"path\":[1],\"keep\":true}";
        let input = lines.join("\n");
        for sql in [
            "select lower(method) as m from it",
            "select upper(path) as p, lower(method) as m from it",
            "select split_part(path, '/', 2) as p from it where keep = true",
        ] {
            assert_row_parity(&input, sql);
        }
    }
}

#[test]
fn formula_projections_match_rows_for_like_and_comparisons() {
    let mut input = String::new();
    for row in 0..2600 {
        let agent = ["Mozilla/5.0 Firefox/126.0", "curl/8.7.1", "Googlebot/2.1"][row % 3];
        match row % 13 {
            4 => input.push_str(&format!(
                "{{\"agent\":null,\"status\":{},\"path\":\"/p/{row}\"}}\n",
                200 + row % 400
            )),
            8 => input.push_str(&format!("{{\"status\":null,\"path\":\"/q/{row}\"}}\n")),
            11 => input.push_str(&format!("{{\"agent\":\"{agent}\",\"path\":\"/r/{row}\"}}\n")),
            _ => input.push_str(&format!(
                "{{\"agent\":\"{agent}\",\"status\":{},\"path\":\"/api/{row}\"}}\n",
                200 + row % 400
            )),
        }
    }
    for sql in [
        "select agent like '%Firefox%' as firefox, agent not like 'curl%' as other, path like '/api/%7' as seven from it",
        "select status >= 500 as failed, status = 200 as ok, agent = 'curl/8.7.1' as curl from it",
        "select status >= 500 and agent like '%bot%' as a, status < 300 or agent is null as b, not (status >= 500) as c from it",
        "select status is null as n, status is missing as m, agent is not null as present, status in (200, 404, 503) as listed from it",
        "select distinct agent like '%Firefox%' as firefox, status >= 500 as failed from it",
        "select path, agent like '%Firefox%' as firefox from it where status >= 590 order by path asc limit 7",
    ] {
        assert_batch(sql);
        assert_row_parity(&input, sql);
    }
    // A comparison of an integer with a string fails on the first row where both are present.
    for bad_row in [0, 9, 1024, 2599] {
        let mut lines: Vec<&str> = input.lines().collect();
        lines[bad_row] = "{\"agent\":17,\"status\":\"up\",\"path\":\"/bad\"}";
        let input = lines.join("\n");
        for sql in [
            "select status >= 500 as failed from it",
            "select agent like '%Firefox%' as firefox from it",
            "select path like '/api/%' as api, status >= 500 and agent like '%bot%' as a from it",
        ] {
            assert_row_parity(&input, sql);
        }
    }
}

#[test]
fn cast_kernels_match_rows_for_every_scalar_type() {
    let mut input = String::new();
    for row in 0..2600i64 {
        let code = ["200", "404", "503"][(row % 3) as usize];
        match row % 9 {
            2 => input.push_str(&format!(
                "{{\"n\":null,\"f\":{row}.25,\"code\":\"{code}\",\"flag\":true,\"text\":\"{row}\"}}\n"
            )),
            5 => input.push_str(&format!(
                "{{\"n\":{row},\"code\":null,\"flag\":null,\"text\":\"-{row}\"}}\n"
            )),
            7 => input.push_str(&format!("{{\"f\":-0.5,\"code\":\"{code}\",\"text\":\"{row}\"}}\n")),
            _ => input.push_str(&format!(
                "{{\"n\":{},\"f\":{}.5,\"code\":\"{code}\",\"flag\":{},\"text\":\"{row}\"}}\n",
                row * 7919 - 9000,
                row - 1300,
                row % 2 == 0
            )),
        }
    }
    for sql in [
        "select cast(n as varchar) as s, cast(n as float) as f, cast(n as int) as i from it",
        "select cast(f as int) as i, cast(f as varchar) as s, cast(f as float) as same from it",
        "select cast(code as int) as i, cast(code as float) as f, cast(code as varchar) as s from it",
        "select cast(flag as int) as i, cast(flag as varchar) as s, cast(flag as boolean) as b from it",
        "select cast(text as int) as i, cast(text as float) as f from it",
        "select cast(cast(n as varchar) as int) + 1 as n, upper(cast(f as varchar)) as f from it",
        "select sum(cast(code as int)) as total, max(cast(n as float)) as high from it",
    ] {
        assert_batch(sql);
        assert_row_parity(&input, sql);
    }
    // A string that does not parse, a float that does not fit and a pair of types that never
    // converts each fail on their own row, after the rows before it.
    for bad_row in [0, 6, 1023, 1024, 2590] {
        let mut lines: Vec<&str> = input.lines().collect();
        lines[bad_row] = "{\"n\":3,\"f\":1e19,\"code\":\"20x\",\"flag\":true,\"text\":\"1.5\"}";
        let input = lines.join("\n");
        for sql in [
            "select cast(code as int) as i from it",
            "select cast(f as int) as i from it",
            "select cast(text as int) as i from it",
            "select cast(n as boolean) as b from it",
            "select cast(code as varchar) as s, cast(f as int) as i, cast(code as int) as c from it",
            "select cast(code as int) as i from it where flag = true",
        ] {
            assert_row_parity(&input, sql);
        }
    }
}

#[test]
fn arithmetic_kernels_match_rows_with_checked_integers_and_error_order() {
    let mut input = String::new();
    for row in 0..2600i64 {
        match row % 10 {
            3 => input.push_str(&format!("{{\"a\":null,\"b\":{row},\"f\":0.5,\"t\":\"{row}\"}}\n")),
            6 => input.push_str(&format!("{{\"a\":{row},\"f\":{row}.125,\"t\":\"7\"}}\n")),
            8 => input.push_str(&format!("{{\"a\":{row},\"b\":0,\"f\":null,\"t\":\"8\"}}\n")),
            _ => input.push_str(&format!(
                "{{\"a\":{},\"b\":{},\"f\":{}.75,\"t\":\"{row}\"}}\n",
                row * 7919 % 2_000_000 + 128,
                row % 17 - 8,
                row - 1300
            )),
        }
    }
    for sql in [
        "select a * 8 / 1024 as kbit, a + b as sum, a - b as difference, a * b as product, a / b as ratio from it",
        "select a + f as x, f * a as y, a / f as z, f - 1 as w, 10 / a as inverse from it",
        "select (a + b) * (a - b) / 3 + f as mixed, a / 0 as none, a / -1 as negated from it",
        "select a * 8 / 1024 as kbit, upper(t) as t, cast(t as int) + a as n from it where b > 0",
        "select sum(a * 8) as bits, max(a / b) as high, count(a + b) as counted from it",
        "select b + 1 as b, count(*) as c, sum(a * 2) as total from it group by b order by b asc",
        "select a * b as product from it order by product desc limit 9",
    ] {
        assert_batch(sql);
        assert_row_parity(&input, sql);
    }
    // An overflow and a failing cast in different rows and SELECT-list positions: the first
    // row that fails ends the query, with the error of its first failing expression.
    let overflow = format!("{{\"a\":{},\"b\":2,\"f\":1.5,\"t\":\"1\"}}", i64::MAX);
    let bad_cast = "{\"a\":1,\"b\":2,\"f\":1.5,\"t\":\"one\"}".to_string();
    let both = format!("{{\"a\":{},\"b\":-1,\"f\":1.5,\"t\":\"one\"}}", i64::MIN);
    for (first, second) in [(700, 1500), (1500, 700), (1023, 1024), (5, 5)] {
        for swap in [false, true] {
            let mut lines: Vec<String> = input.lines().map(str::to_string).collect();
            if first == second {
                lines[first] = both.clone();
            } else {
                lines[first] = if swap { bad_cast.clone() } else { overflow.clone() };
                lines[second] = if swap { overflow.clone() } else { bad_cast.clone() };
            }
            let input = lines.join("\n");
            for sql in [
                "select a * b as product, cast(t as int) as n from it",
                "select cast(t as int) as n, a * b as product from it",
                "select a + 1 as next, a / b as ratio, cast(t as int) as n, a - b as difference from it",
                "select cast(t as int) + a * b as n from it",
                "select a * b as n, cast(t as int) as n from it",
                "select a * b as product, cast(t as int) as n from it where f > 0.0",
                "select sum(a * b) as product, max(cast(t as int)) as n from it",
            ] {
                assert_row_parity(&input, sql);
            }
        }
    }
}

#[test]
fn case_kernel_matches_rows_and_fails_only_where_a_branch_is_taken() {
    let mut input = String::new();
    for row in 0..2600i64 {
        let status = [200, 200, 404, 500, 503, 301][(row % 6) as usize];
        match row % 11 {
            4 => input.push_str(&format!(
                "{{\"status\":null,\"bytes\":{row},\"text\":\"n{row}\",\"method\":\"GET\"}}\n"
            )),
            9 => input.push_str(&format!("{{\"bytes\":{row},\"text\":\"{row}\"}}\n")),
            _ => input.push_str(&format!(
                "{{\"status\":{status},\"bytes\":{},\"text\":\"{}\",\"method\":\"{}\",\"ratio\":{}.5}}\n",
                row * 7919 % 2_000_000,
                // Parses as an integer exactly when the status is below 500.
                if status >= 500 {
                    format!("x{row}")
                } else {
                    row.to_string()
                },
                ["GET", "POST", "PUT"][(row % 3) as usize],
                row % 7
            )),
        }
    }
    for sql in [
        "select bytes * 8 / 1024 as kbit, case when status >= 500 then 'err' else 'ok' end as c from it",
        "select case when status >= 500 then 'server' when status >= 400 then 'client' when status >= 300 then 'redirect' end as class from it",
        "select case when status >= 500 then 0 else cast(text as int) end as n, case when status < 500 then bytes * 2 else bytes end as b from it",
        "select case when status >= 500 then upper(method) when status is null then 'unknown' else lower(method) end as m, case when ratio > 3.0 then ratio * 2.0 else ratio end as r from it",
        "select case when status >= 500 then status >= 503 else bytes > 1000000 end as flag, upper(case when bytes > 1000000 then method else 'small' end) as m from it",
        "select distinct case when status >= 500 then 'err' else 'ok' end as c, case when bytes > 1000000 then method end as m from it order by c asc, m asc",
        "select sum(case when status >= 500 then bytes else 0 end) as failed, count(case when status = 404 then 1 end) as not_found from it",
        "select case when status >= 500 then 'err' else 'ok' end as c from it where bytes > 1500000 order by c desc limit 6",
    ] {
        assert_batch(sql);
        assert_row_parity(&input, sql);
    }
    // The cast fails for a row that takes its branch — a 200 whose text does not parse — and
    // for no other; a condition that compares an integer with a string fails where it is
    // reached.
    for bad_row in [1, 1022, 1024, 2400] {
        let mut lines: Vec<&str> = input.lines().collect();
        lines[bad_row] = "{\"status\":200,\"bytes\":1,\"text\":\"oops\",\"method\":7}";
        let input = lines.join("\n");
        for sql in [
            "select case when status >= 500 then 0 else cast(text as int) end as n from it",
            "select case when status >= 500 then cast(text as int) else 1 end as n from it",
            "select case when status >= 500 then 'err' when method > 'A' then 'named' else 'ok' end as c from it",
            "select bytes * 2 as b, case when status < 500 then cast(text as int) end as n, upper(method) as m from it",
        ] {
            assert_row_parity(&input, sql);
        }
    }
}

#[test]
fn case_and_coalesce_only_evaluate_selected_branches() {
    let input = "{\"x\":4,\"keep\":true}\n{\"x\":9,\"keep\":false}\n{\"x\":null}\n";
    for sql in [
        "select case when keep then x else 0 end as n from it",
        "select case when x > 5 then 1 when x is null then 2 else 3 end as n from it",
        "select coalesce(x, cast(\"bad\" as int)) as n from it where x is not null",
    ] {
        assert_batch(sql);
        let expected = values(run(input, sql, 1, true));
        for threads in [1, 4] {
            assert_eq!(values(run(input, sql, threads, false)), expected, "{sql}");
        }
    }
}

#[test]
fn bound_predicate_logic_preserves_null_missing_and_short_circuit() {
    let input = "{\"x\":1,\"flag\":true}\n{\"x\":null,\"flag\":false}\n{}\n";
    for sql in [
        "select case when flag and x > 0 then 1 else 0 end as n from it",
        "select case when flag or x is missing then 1 else 0 end as n from it",
        "select case when x in (1, null) then 1 else 0 end as n from it",
        "select case when x not in (2, null) then 1 else 0 end as n from it",
    ] {
        assert_batch(sql);
        let expected = values(run(input, sql, 1, true));
        assert_eq!(values(run(input, sql, 4, false)), expected, "{sql}");
    }
}

#[test]
fn projected_nested_objects_arrays_and_duplicate_alias_order_match_rows() {
    let input = "{\"obj\":{\"name\":\"a\"},\"arr\":[4],\"x\":2}\n{\"obj\":null,\"arr\":[],\"x\":3}\n";
    for sql in [
        "select upper(obj.name) as name, arr[0] + 1 as first, obj as obj from it",
        "select x + 1 as a, x + 2 as b, x + 3 as a from it",
        "select x + 1 as x, x + 2 as other from it",
    ] {
        assert_batch(sql);
        let expected = run(input, sql, 1, true);
        assert!(
            expected.status.success(),
            "{}",
            String::from_utf8_lossy(&expected.stderr)
        );
        let actual = run(input, sql, 4, false);
        assert!(actual.status.success(), "{}", String::from_utf8_lossy(&actual.stderr));
        assert_eq!(actual.stdout, expected.stdout, "{sql}");
    }
}

#[test]
fn projection_errors_are_not_evaluated_for_filtered_rows_or_erased_by_aliases() {
    let input = "{\"x\":\"12\",\"keep\":true}\n{\"x\":\"bad\",\"keep\":false}\n";
    let sql = "select cast(x as int) as n from it where keep = true";
    assert_batch(sql);
    assert_eq!(values(run(input, sql, 4, false)), vec![json!({"n":12})]);
    for sql in [
        "select cast(x as int) as n from it",
        "select cast(x as int) as n, 1 as n from it",
        "select x + 1 as n from it",
    ] {
        let expected = run(input, sql, 1, true);
        assert!(!expected.status.success(), "{sql}");
        for threads in [1, 4] {
            let actual = run(input, sql, threads, false);
            assert!(!actual.status.success(), "{sql}");
            assert_eq!(actual.stderr, expected.stderr, "{sql}");
        }
    }
}

#[test]
fn aggregate_expressions_consume_materialized_projection_once() {
    let input = "{\"x\":1,\"g\":\"a\"}\n{\"x\":2,\"g\":\"a\"}\n{\"x\":4,\"g\":\"b\"}\n{\"x\":null,\"g\":\"b\"}\n";
    for (sql, expected) in [
        (
            "select sum(x + 1) as n, avg(x + 1) as a, count(x + 1) as c from it",
            vec![json!({"n":10,"a":10.0_f64 / 3.0_f64,"c":3})],
        ),
        (
            "select g, sum(x + 1) as n, count(*) as c from it group by g order by g asc",
            vec![json!({"g":"a","n":5,"c":2}), json!({"g":"b","n":5,"c":2})],
        ),
    ] {
        assert_batch(sql);
        for row in [true, false] {
            for threads in [1, 4] {
                let actual = values(run(input, sql, threads, row));
                assert_eq!(actual, expected, "{sql}, row={row}, threads={threads}");
            }
        }
    }
}

#[test]
fn batch_expressions_preserve_values_across_multiple_batches() {
    let input: String = (0..2500).map(|x| format!("{{\"x\":{x}}}\n")).collect();
    let sql = "select x + 1 as n from it where x > 1000";
    assert_batch(sql);
    let expected = values(run(&input, sql, 1, true));
    assert_eq!(values(run(&input, sql, 4, false)), expected);
}

#[test]
fn limit_masks_projection_errors_after_the_last_requested_active_row() {
    let input = "{\"x\":\"skip\",\"keep\":false}\n{\"x\":\"12\",\"keep\":true}\n{\"x\":\"bad\",\"keep\":true}\n";
    for sql in [
        "select cast(x as int) as n from it where keep = true limit 1",
        "select cast(x as int) as n from it limit 0",
    ] {
        let expected = values(run(input, sql, 1, true));
        for threads in [1, 4] {
            assert_eq!(values(run(input, sql, threads, false)), expected, "{sql}");
        }
    }
    // Blocking operators still require every input expression to be evaluated.
    for sql in [
        "select cast(x as int) as n from it where keep = true order by n asc limit 1",
        "select sum(cast(x as int)) as n from it where keep = true limit 1",
    ] {
        assert!(!run(input, sql, 4, false).status.success(), "{sql}");
    }
}

/// Runs `sql` over `input` in `format`: from stdin (always the row pipeline) or from a file,
/// returning both the process output and the source label (`"stdin"` or the temp file path).
fn run_bytes_with_source(input: &[u8], sql: &str, threads: usize, row: bool, format: &str) -> (Output, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.log");
    std::fs::write(&path, input).unwrap();
    let (source, stdin) = if row {
        ("stdin".to_string(), Stdio::from(std::fs::File::open(&path).unwrap()))
    } else {
        (path.display().to_string(), Stdio::null())
    };
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            &threads.to_string(),
            "--table",
        ])
        .arg(format!("it:{format}={source}"))
        .arg(sql)
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    (output, source)
}

/// Runs `sql` over `input` in `format`: from stdin (always the row pipeline) or from a file.
fn run_bytes(input: &[u8], sql: &str, threads: usize, row: bool, format: &str) -> Output {
    run_bytes_with_source(input, sql, threads, row, format).0
}

fn explain_format(sql: &str, format: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["explain", "--table", &format!("it:{format}=input.log"), sql])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap()
}

/// A computed projection that reads a fixed-format file directly runs on the batch pipeline and
/// gives exactly what the row reader gives for the same bytes: the same rows before a failing
/// line, the same error after them (with the file path in place of `stdin`), and the same exit
/// status, sequentially and in parallel.
fn assert_fixed_row_parity(format: &str, input: &[u8], sql: &str) {
    let plan = explain_format(sql, format);
    assert!(plan.contains("Execution pipeline: batch"), "{format}: {sql}: {plan}");
    let expected = run_bytes(input, sql, 1, true, format);
    let expected_stderr = String::from_utf8_lossy(&expected.stderr);
    for threads in [1, 4] {
        let (actual, source) = run_bytes_with_source(input, sql, threads, false, format);
        let actual_stderr = String::from_utf8_lossy(&actual.stderr).replace(&source, "stdin");
        assert_eq!(
            (
                actual.status.code(),
                String::from_utf8_lossy(&actual.stdout),
                actual_stderr.as_str()
            ),
            (
                expected.status.code(),
                String::from_utf8_lossy(&expected.stdout),
                expected_stderr.as_ref()
            ),
            "{format}, threads={threads}: {sql}"
        );
    }
}

const ELB_OK: &str = "2019-06-07T18:45:31.000001Z elb1 1.1.1.1:1 2.2.2.2:2 0.5 0.25 0.125 200 200 7 12 \"GET https://example.com:443/a?b=1 HTTP/1.1\" \"Mozilla/5.0 (X11) Agent\" cipher TLSv1.2\n";

#[test]
fn fixed_format_computed_projections_run_in_batches_with_row_reader_values() {
    let sql = "select date_part(\"minute\", timestamp) as minute, time_bucket(\"5m\", timestamp) as bucket, upper(user_agent) as agent from it";
    let elb = std::fs::read("data/AWSELB.log").unwrap();
    assert_fixed_row_parity("elb", &elb, sql);
    // Quoted strings strip one pair of surrounding quotes consistently across file, stdin,
    // plain projections, and computed projections.
    let first = values(run_bytes(
        ELB_OK.as_bytes(),
        "select upper(user_agent) as agent from it",
        4,
        false,
        "elb",
    ));
    assert_eq!(first, vec![json!({"agent":"MOZILLA/5.0 (X11) AGENT"})]);
    for sql in [
        "select sent_bytes * 8 / 1024 as kbit, received_bytes + sent_bytes as total from it",
        "select elb_status_code, backend_processing_time * 1000.0 + 0.5 as ms, lower(ssl_protocol) as tls from it",
        "select case when sent_bytes >= 1000 then 'big' else 'small' end as size, cast(elb_status_code as int) + 1 as next from it",
        "select sent_bytes + 1 as n, user_agent, request, client_and_port, backend_and_port, timestamp from it",
        "select t.sent_bytes + 1 as n, upper(t.user_agent) as agent from it as t where t.elb_status_code = '200'",
        "select sum(sent_bytes * 8) as bits, count(*) as n, min(backend_processing_time + 1.0) as low from it",
        "select elb_status_code, sum(sent_bytes + 1) as n, count(*) as c from it group by elb_status_code order by elb_status_code asc",
        "select distinct lower(elb_status_code) as code from it order by code asc",
        "select sent_bytes + 1 as n, elbname from it order by n desc limit 7",
        "select sent_bytes + received_bytes as n from it limit 3",
        "select url_path(request) as path, host_name(client_and_port) as host, sent_bytes / 2 as half from it",
    ] {
        assert_fixed_row_parity("elb", &elb, sql);
    }
    let alb = std::fs::read("data/AWSALB.log").unwrap();
    for sql in [
        "select type, sent_bytes * 2 as doubled, upper(elb) as elb, target_processing_time + 1.0 as t from it",
        "select lower(trace_id) as trace, cast(matched_rule_priority as int) + 1 as priority from it",
    ] {
        assert_fixed_row_parity("alb", &alb, sql);
    }
    let s3 = std::fs::read("data/S3.log").unwrap();
    for sql in [
        "select upper(operation) as operation, time, request_uri, http_status + 1 as status, coalesce(bytes_sent, 0) as bytes_sent from it",
        "select lower(bucket) as bucket, date_part('hour', time) as hour, time_bucket('1 minute', time) as bucket_min, total_time, turn_around_time, user_agent from it",
    ] {
        assert_fixed_row_parity("s3", &s3, sql);
    }
    let squid = std::fs::read("data/Squid.log").unwrap();
    for sql in [
        "select bytes * 2 as doubled, upper(method) as method, remote_host, timestamp from it",
        "select split_part(code_and_status, '/', 2) as status, elapsed + 1 as elapsed, time_bucket('1 minute', timestamp) as bucket from it",
    ] {
        assert_fixed_row_parity("squid", &squid, sql);
    }
}

#[test]
fn fixed_format_batches_fail_like_the_row_reader_on_every_kind_of_bad_line() {
    let ok = ELB_OK;
    // Each case is three good lines around one line the row reader handles in its own way.
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("bad integer", ok.replace(" 7 12 ", " 7 bad ").into_bytes()),
        (
            "integer out of range",
            ok.replace(" 7 12 ", " 99999999999999999999 12 ").into_bytes(),
        ),
        ("signed integers", ok.replace(" 7 12 ", " +7 -12 ").into_bytes()),
        ("bad float", ok.replace(" 0.5 ", " x.5 ").into_bytes()),
        ("non-finite float", ok.replace(" 0.25 ", " inf ").into_bytes()),
        ("nan float", ok.replace(" 0.125 ", " NaN ").into_bytes()),
        ("bad timestamp", ok.replace("2019-06-07T", "2019-13-07T").into_bytes()),
        (
            "timestamp with offset",
            ok.replace("31.000001Z", "31+02:00").into_bytes(),
        ),
        ("bad host", ok.replace("1.1.1.1:1", "1.1.1.1").into_bytes()),
        ("bad port", ok.replace("2.2.2.2:2", "2.2.2.2:99999").into_bytes()),
        ("absent host", ok.replace("2.2.2.2:2", "-").into_bytes()),
        (
            "bad request",
            ok.replace("\"GET https://example.com:443/a?b=1 HTTP/1.1\"", "\"- - -\"")
                .into_bytes(),
        ),
        (
            "unquoted request",
            ok.replace("\"GET https://example.com:443/a?b=1 HTTP/1.1\"", "GET")
                .into_bytes(),
        ),
        ("short line", b"2019-06-07T18:45:31Z elb1 1.1.1.1:1\n".to_vec()),
        ("blank line", b"\n".to_vec()),
        ("whitespace line", b" \t \r\n".to_vec()),
        ("form feed", ok.replace(" elb1 ", " \x0c elb\x0c1 ").into_bytes()),
        ("inner quote", ok.replace("(X11) Agent", "(X11) \" Agent").into_bytes()),
        (
            "apostrophes",
            ok.replace("elb1", "'elb 1'").replace("cipher", "ci'pher").into_bytes(),
        ),
        (
            "brackets",
            ok.replace("elb1", "[elb 1]").replace("cipher", "ci[ph]er").into_bytes(),
        ),
        ("stray closing bracket", ok.replace("cipher", "ci]pher").into_bytes()),
        (
            "unterminated quote",
            ok.replace("Agent\" cipher", "Agent cipher").into_bytes(),
        ),
        (
            "carriage return",
            ok.replace('\n', "\r\n").replace(" elb1 ", " elb\r1 ").into_bytes(),
        ),
        ("extra fields", ok.replace('\n', " a b c d e f\n").into_bytes()),
        (
            "invalid utf-8",
            [&ok.as_bytes()[..30], &[0xff, 0xfe], &ok.as_bytes()[30..]].concat(),
        ),
    ];
    let queries = [
        "select sent_bytes + 1 as n from it",
        "select sent_bytes + 1 as n, received_bytes, elbname, user_agent, ssl_cipher, ssl_protocol, request, backend_and_port, timestamp, backend_processing_time * 2.0 as t from it",
        "select upper(t.elbname) as name from it as t where t.sent_bytes > 0",
        "select count(*) as c, sum(sent_bytes + 1) as n from it",
        "select elbname, count(*) as c, sum(received_bytes * 2) as n from it group by elbname order by elbname asc",
        "select lower(ssl_cipher) as c from it limit 2",
        "select sent_bytes + 1 as n from it order by n asc limit 2",
    ];
    for (name, bad) in &cases {
        for position in 0..3 {
            let mut input = Vec::new();
            for line in 0..3 {
                input.extend_from_slice(if line == position { bad } else { ok.as_bytes() });
            }
            // Also without a final newline.
            let trimmed = input.strip_suffix(b"\n").unwrap_or(&input).to_vec();
            for input in [input, trimmed] {
                for sql in queries {
                    let plan = explain_format(sql, "elb");
                    assert!(plan.contains("Execution pipeline: batch"), "{sql}: {plan}");
                    let expected = run_bytes(&input, sql, 1, true, "elb");
                    let (actual, source) = run_bytes_with_source(&input, sql, 1, false, "elb");
                    let actual_stderr = String::from_utf8_lossy(&actual.stderr).replace(&source, "stdin");
                    assert_eq!(
                        (
                            actual.status.code(),
                            String::from_utf8_lossy(&actual.stdout),
                            actual_stderr.as_str()
                        ),
                        (
                            expected.status.code(),
                            String::from_utf8_lossy(&expected.stdout),
                            String::from_utf8_lossy(&expected.stderr).as_ref()
                        ),
                        "{name} at line {position}: {sql}"
                    );
                }
            }
        }
    }
}

#[test]
fn fixed_format_parallel_batches_keep_row_order_errors_and_prefix_limits() {
    // Above the parallel-scan threshold (16 MiB): the workers read newline-aligned morsels.
    let line_count = 17 * 1024 * 1024 / ELB_OK.len() + 1;
    let mut input = String::with_capacity(line_count * (ELB_OK.len() + 8));
    for row in 0..line_count {
        input.push_str(&ELB_OK.replace(" 7 12 ", &format!(" {} {} ", row % 13, row)));
    }
    let good = input.clone().into_bytes();
    for sql in [
        "select sum(sent_bytes * 2) as n, count(*) as c, max(received_bytes + sent_bytes) as m from it",
        "select received_bytes, count(*) as c, sum(sent_bytes + 1) as n from it group by received_bytes order by received_bytes asc",
        "select sent_bytes + 1 as n, upper(elbname) as name from it order by n desc limit 5",
        "select t.sent_bytes * 2 as n from it as t where t.sent_bytes > 100 and t.received_bytes = 12",
        "select distinct received_bytes + 1 as n from it order by n asc",
    ] {
        assert_fixed_row_parity("elb", &good, sql);
    }
    // A bad token in a READ field late in the file, and an expression error (overflow) before
    // or after it: the error of the first failing row in input order is the one raised, after
    // the rows before it, and a prefix LIMIT that is satisfied earlier never sees either.
    let bad_token = line_count * 3 / 4;
    for overflow_at in [bad_token - 5000, bad_token + 5000] {
        let mut lines: Vec<String> = input.lines().map(str::to_string).collect();
        let bad_target = format!(" {} {} ", bad_token % 13, bad_token);
        lines[bad_token] = lines[bad_token].replace(&bad_target, " 1 bad ");
        lines[overflow_at] = ELB_OK.trim_end().replace(" 7 12 ", &format!(" 1 {} ", i64::MAX));
        let mut bad = lines.join("\n").into_bytes();
        bad.push(b'\n');
        for sql in [
            "select t.sent_bytes + 1 as n from it as t where t.received_bytes = 1",
            "select sum(sent_bytes + 1) as n from it",
            "select received_bytes, max(sent_bytes + 1) as n from it group by received_bytes",
            "select t.sent_bytes + 1 as n from it as t where t.received_bytes = 1 limit 5",
            "select sent_bytes + 1 as n from it limit 5",
            "select sent_bytes + 1 as n from it order by n desc limit 5",
        ] {
            assert_fixed_row_parity("elb", &bad, sql);
        }
        // A bad token in an UNREAD field (`request_processing_time`) is skipped by column
        // pruning, so only the overflow fails, after the rows before it.
        let mut unread_lines: Vec<String> = input.lines().map(str::to_string).collect();
        unread_lines[bad_token] = unread_lines[bad_token].replace(" 0.5 ", " half ");
        unread_lines[overflow_at] = ELB_OK.trim_end().replace(" 7 12 ", &format!(" 1 {} ", i64::MAX));
        let mut bad_unread = unread_lines.join("\n").into_bytes();
        bad_unread.push(b'\n');
        let sql = "select sent_bytes + 1 as n from it where received_bytes = 1";
        let plain = values(run_bytes(
            &bad_unread,
            "select sent_bytes from it where received_bytes = 1 and sent_bytes < 9000000000000000000",
            1,
            false,
            "elb",
        ));
        let expected: String = plain
            .iter()
            .map(|row| row["sent_bytes"].as_i64().unwrap())
            .take_while(|&sent| (sent as usize) < overflow_at)
            .map(|sent| format!("{{\"n\":{}}}\n", sent + 1))
            .collect();
        for threads in [1, 4] {
            let actual = run_bytes(&bad_unread, sql, threads, false, "elb");
            assert!(!actual.status.success());
            let error = String::from_utf8_lossy(&actual.stderr);
            assert!(error.contains("exceeds the 64-bit integer range"), "{error}");
            assert_eq!(String::from_utf8_lossy(&actual.stdout), expected, "threads={threads}");
        }
    }
}

#[test]
fn fixed_format_projections_over_a_filter_keep_the_field_scan_and_see_every_column() {
    // A computed projection over a filter never read the row reader's records: the filter
    // ran on the batch scan of the fields it reads, and the projection on its rows. It still
    // does — quotes stripped, blank lines skipped, fields the query does not read not looked
    // at — and now sees the columns the filter does not read as well (they were absent, so
    // every expression over them was NULL). A token that does not parse in a field the query
    // does read is that scan's Reader Error at its row, after the rows before it.
    let other = ELB_OK.replace(" 200 200 ", " 404 404 ");
    let unread = format!("{ELB_OK}\n{}{other}", ELB_OK.replace(" 0.5 ", " x.5 "));
    let read = format!("{ELB_OK}\n{}{other}", ELB_OK.replace(" 7 12 ", " 7 bad "));
    for threads in [1, 4] {
        for (sql, expected, before_the_bad_row) in [
            (
                "select upper(user_agent) as agent, sent_bytes + 1 as n, received_bytes * 2 as r from it where elb_status_code = '200'",
                vec![json!({"agent":"MOZILLA/5.0 (X11) AGENT","n":13,"r":14}); 2],
                vec![json!({"agent":"MOZILLA/5.0 (X11) AGENT","n":13,"r":14})],
            ),
            (
                "select lower(ssl_protocol) as tls, elb_status_code from it where user_agent = 'Mozilla/5.0 (X11) Agent' and sent_bytes > 0",
                vec![
                    json!({"tls":"tlsv1.2","elb_status_code":"200"}),
                    json!({"tls":"tlsv1.2","elb_status_code":"200"}),
                    json!({"tls":"tlsv1.2","elb_status_code":"404"}),
                ],
                vec![json!({"tls":"tlsv1.2","elb_status_code":"200"})],
            ),
            (
                "select elb_status_code, sum(sent_bytes * 2) as n, count(*) as c from it where received_bytes = 7 group by elb_status_code order by elb_status_code asc",
                vec![
                    json!({"elb_status_code":"200","n":48,"c":2}),
                    json!({"elb_status_code":"404","n":24,"c":1}),
                ],
                vec![],
            ),
        ] {
            let plan = explain_format(sql, "elb");
            assert!(plan.contains("Execution pipeline: batch"), "{sql}: {plan}");
            // The bad token is in a field the query does not read.
            let rows = values(run_bytes(unread.as_bytes(), sql, threads, false, "elb"));
            assert_eq!(rows, expected, "threads={threads}: {sql}");
            // The bad token is in a field the query reads.
            let failed = run_bytes(read.as_bytes(), sql, threads, false, "elb");
            assert!(!failed.status.success(), "threads={threads}: {sql}");
            assert!(String::from_utf8_lossy(&failed.stderr).contains("Reader Error"));
            let printed: Vec<Value> = String::from_utf8(failed.stdout)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(printed, before_the_bad_row, "threads={threads}: {sql}");
        }
        // A join under a computed projection also strips quotes uniformly and fails on bad read fields.
        let sql = "select a.sent_bytes + b.sent_bytes as n, upper(a.user_agent) as agent from it as a join it as b on a.elb_status_code = b.elb_status_code where a.elb_status_code = '404'";
        assert!(explain_format(sql, "elb").contains("Execution pipeline: batch"));
        let failed = run_bytes(read.as_bytes(), sql, threads, false, "elb");
        assert!(String::from_utf8_lossy(&failed.stderr).contains("Reader Error"));
        let clean = format!("{ELB_OK}{other}");
        let rows = values(run_bytes(clean.as_bytes(), sql, threads, false, "elb"));
        assert_eq!(rows, vec![json!({"n":24,"agent":"MOZILLA/5.0 (X11) AGENT"})]);
    }
}

#[test]
fn fixed_format_plain_projections_keep_the_field_scan() {
    // Queries that ran on the batch pipeline before keep its scan: quotes stripped, blank
    // lines skipped, and only the fields a query reads looked at — where a token that does
    // not parse is a Reader Error at its row.
    let input = format!("{ELB_OK}\n{}", ELB_OK.replace(" 7 12 ", " 7 bad "));
    for threads in [1, 4] {
        let rows = values(run_bytes(
            input.as_bytes(),
            "select received_bytes, user_agent from it",
            threads,
            false,
            "elb",
        ));
        assert_eq!(
            rows,
            vec![json!({"received_bytes":7,"user_agent":"Mozilla/5.0 (X11) Agent"}); 2]
        );
        let failed = run_bytes(
            input.as_bytes(),
            "select sent_bytes, user_agent from it",
            threads,
            false,
            "elb",
        );
        assert!(!failed.status.success());
        assert!(String::from_utf8_lossy(&failed.stderr).contains("Reader Error"));
        assert_eq!(
            String::from_utf8_lossy(&failed.stdout),
            "{\"sent_bytes\":12,\"user_agent\":\"Mozilla/5.0 (X11) Agent\"}\n"
        );
        // The time-bucket grouping resolves the SELECT alias `t` to `time_bucket("5m", timestamp)`,
        // reads only `timestamp` (skipping the unreferenced bad `sent_bytes` token), fails on a
        // bad `timestamp`, and returns the real bucket timestamp rather than NULL.
        let grouped = "select time_bucket(\"5m\", timestamp) as t, count(*) as c from it group by t";
        let rows = values(run_bytes(input.as_bytes(), grouped, threads, false, "elb"));
        assert_eq!(rows, vec![json!({"t": "2019-06-07 18:45:00 +00:00", "c": 2})]);
        let bad_ts = format!(
            "{ELB_OK}\n{}",
            ELB_OK.replace("2019-06-07T18:45:31.000001Z", "not-a-ts")
        );
        let failed = run_bytes(bad_ts.as_bytes(), grouped, threads, false, "elb");
        assert!(!failed.status.success());
        assert!(String::from_utf8_lossy(&failed.stderr).contains("Reader Error"));
        let rows = values(run_bytes(
            input.as_bytes(),
            "select count(*) as c from it",
            threads,
            false,
            "elb",
        ));
        assert_eq!(rows, vec![json!({"c":2})]);
    }
}

#[test]
fn json_time_functions_run_in_bound_batches() {
    let input = "{\"ts\":0}\n{\"ts\":301}\n{\"ts\":null}\n{}\n";
    let sql = "select date_part(\"minute\", from_unixtime(ts)) as minute, time_bucket(\"5m\", from_unixtime(ts)) as bucket from it";
    assert_batch(sql);
    let expected = values(run(input, sql, 1, true));
    assert_eq!(expected[0], json!({"minute":0.0,"bucket":"1970-01-01 00:00:00 +00:00"}));
    for threads in [1, 4] {
        assert_eq!(values(run(input, sql, threads, false)), expected);
    }
}

#[test]
fn expression_prefix_limit_does_not_parse_unrequested_json_suffix() {
    for (input, sql) in [
        ("{\"x\":1}\n{bad}\n", "select x + 1 as n from it limit 1"),
        (
            "{\"x\":0}\n{\"x\":1}\n{bad}\n",
            "select x + 1 as n from it where x > 0 limit 1",
        ),
        ("{\"x\":1}\n{bad}\n", "select distinct x + 1 as n from it limit 1"),
    ] {
        let explain = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["explain", "--table", "it:jsonl=input.jsonl", sql])
            .output()
            .unwrap();
        let plan = String::from_utf8(explain.stdout).unwrap();
        assert!(plan.contains("Execution pipeline: row"), "{sql}: {plan}");
        assert!(plan.contains("prefix LIMIT"), "{sql}: {plan}");
        for threads in [1, 4] {
            assert_eq!(values(run(input, sql, threads, false)), vec![json!({"n":2})], "{sql}");
        }
    }
    let sql = "select x + 1 as n from it order by n asc limit 1";
    assert_batch(sql);
    assert!(!run("{\"x\":1}\n{bad}\n", sql, 4, false).status.success());
}

#[test]
fn bare_column_shadowed_by_matching_derived_table_alias_matches_row_in_batch() {
    let input = "{\"id\":1,\"x\":5}\n{\"id\":2,\"x\":3}\n";
    let sql = "select * from (select id, x as a from it) as a where a.id > 0 order by id asc";
    let row_out = values(run(input, sql, 1, true));
    assert_eq!(row_out, vec![json!({"id": 1, "a": 5}), json!({"id": 2, "a": 3})]);
    for threads in [1, 4] {
        let batch_out = values(run(input, sql, threads, false));
        assert_eq!(batch_out, row_out, "threads={threads}");
    }
}

#[test]
fn constant_folding_preserves_left_evaluation_errors_before_false_or_true() {
    let input = "{\"id\":1}\n";
    for sql in [
        "select id from it where cast('bad' as int) = 1 and false",
        "select id from it where cast('bad' as int) = 1 or true",
    ] {
        for (threads, force_row) in [(1, true), (1, false), (4, false)] {
            let out = run(input, sql, threads, force_row);
            assert!(
                !out.status.success(),
                "`{sql}` (threads={threads}, row={force_row}) unexpectedly succeeded: {}",
                String::from_utf8_lossy(&out.stdout)
            );
        }
    }
}

#[test]
fn bracketed_string_attrs_simple_case_full_query_scalar_subquery_and_log_functions() {
    let input = concat!(
        r#"{"@timestamp":"2026-01-01T00:00:00Z","x-forwarded-for":"10.0.0.5","from":"edge","nested":{"a.b":{"c":10}},"status":200,"url":"/api/v1/items?id=42&mode=fast","host":"192.168.1.9:8080"}"#,
        "\n",
        r#"{"@timestamp":"2026-01-01T00:01:00Z","x-forwarded-for":"8.8.8.8","from":"core","nested":{"a.b":{"c":20}},"status":404,"url":"https://shop.example.com:8443/checkout?coupon=SAVE10","host":"api.example.com"}"#,
        "\n",
        r#"{"@timestamp":"2026-01-01T00:02:00Z","x-forwarded-for":null,"from":"edge","nested":{"a.b":{"c":30}},"status":null,"url":"/health","host":"[::1]:9000"}"#,
        "\n",
    );

    let queries = [
        // 1. Bracketed string attributes with `@`, `-`, reserved keyword `from`, and dotted nested keys.
        (
            "select it['@timestamp'] as ts, it['x-forwarded-for'] as xff, it['from'] as src, it.nested['a.b']['c'] as leaf from it order by ts asc",
            vec![
                json!({"ts": "2026-01-01T00:00:00Z", "xff": "10.0.0.5", "src": "edge", "leaf": 10}),
                json!({"ts": "2026-01-01T00:01:00Z", "xff": "8.8.8.8", "src": "core", "leaf": 20}),
                json!({"ts": "2026-01-01T00:02:00Z", "xff": null, "src": "edge", "leaf": 30}),
            ],
        ),
        // 2. Simple CASE expr WHEN (including NULL != NULL SQL semantics).
        (
            "select case status when 200 then 'ok' when 404 then 'missing' when null then 'wrong' else 'other' end as label from it order by it['@timestamp'] asc",
            vec![
                json!({"label": "ok"}),
                json!({"label": "missing"}),
                json!({"label": "other"}),
            ],
        ),
        // 3. Full Query in scalar subquery (WITH CTE + UNION + ORDER BY + LIMIT).
        (
            "select (with s as (select status as v from it where status is not null) select v from s union select 500 as v from it order by v desc limit 1) as top_code from it limit 1",
            vec![json!({"top_code": 500})],
        ),
        // 4. URL string functions, url_extract_parameter, host_* on strings, cidr_match, is_private_ip.
        (
            "select url_path(url) as p, url_extract_parameter(url, 'id') as qid, host_name(host) as hn, host_port(host) as hp, cidr_match(it['x-forwarded-for'], '10.0.0.0/8') as in10, is_private_ip(it['x-forwarded-for']) as priv from it order by it['@timestamp'] asc",
            vec![
                json!({"p": "/api/v1/items", "qid": "42", "hn": "192.168.1.9", "hp": 8080, "in10": true, "priv": true}),
                json!({"p": "/checkout", "qid": null, "hn": "api.example.com", "hp": null, "in10": false, "priv": false}),
                json!({"p": "/health", "qid": null, "hn": "::1", "hp": 9000, "in10": null, "priv": null}),
            ],
        ),
    ];

    for (sql, expected) in queries {
        for (threads, force_row) in [(1, true), (1, false), (4, false)] {
            let out = run(input, sql, threads, force_row);
            assert!(
                out.status.success(),
                "`{sql}` (threads={threads}, row={force_row}) failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(values(out), expected, "`{sql}` (threads={threads}, row={force_row})");
        }
    }
}

#[test]
fn http2_http3_and_options_connect_trace_parse_in_elb_logs() {
    let line = "2015-11-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 \"OPTIONS https://example.com:443/cors?k=v HTTP/2\" \"Agent\" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2\n\
2015-11-07T18:45:34.559871Z elb1 10.0.0.1:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 \"TRACE https://example.com:443/ping HTTP/3\" \"Agent\" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h23.elb");
    std::fs::write(&path, line).unwrap();
    let table = format!("it:elb={}", path.display());
    let sql = "select url_path(request) as p, url_extract_parameter(request, 'k') as k, is_private_ip(client_and_port) as priv from it order by timestamp asc";
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &table, sql])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        actual,
        json!([
            {"p": "/cors", "k": "v", "priv": false},
            {"p": "/ping", "k": null, "priv": true}
        ])
    );
}

#[test]
fn stage4a_vectorized_kernels_and_regex_prefilter_match_row_oracle() {
    // 1. Vectorized batch kernels: datetime (date_trunc, date_add, date_diff, year..second),
    //    string (starts_with, ends_with, position/strpos, replace, regexp_like),
    //    math (abs, floor, ceil, round 1-arg & 2-arg), CASE DateTime, and NullIf.
    let mut rows = String::new();
    for i in 0..300 {
        let s = match i % 5 {
            0 => "GET /api/v1/items",
            1 => "POST /api/v2/orders",
            2 => "GET /healthz",
            3 => "DELETE /café/über",
            _ => "-",
        };
        let n = (i as i64) - 150;
        let f = (i as f64) * 0.37 - 50.5;
        let ts = format!(
            "2026-06-{:02}T{:02}:{:02}:{:02}Z",
            (i % 28) + 1,
            i % 24,
            i % 60,
            (i * 7) % 60
        );
        if i % 11 == 0 {
            rows.push_str(&format!(
                "{{\"s\":null,\"n\":null,\"f\":null,\"ts\":null,\"ts2\":\"{ts}\"}}\n"
            ));
        } else if i % 13 == 0 {
            rows.push_str(&format!("{{\"ts\":\"{ts}\"}}\n"));
        } else {
            rows.push_str(&format!(
                "{{\"s\":\"{s}\",\"n\":{n},\"f\":{f},\"ts\":\"{ts}\",\"ts2\":\"2026-06-15T12:00:00Z\"}}\n"
            ));
        }
    }

    let queries = [
        "select year(ts) as y, month(ts) as mo, day(ts) as d, hour(ts) as h, minute(ts) as mi, second(ts) as sec from it",
        "select date_trunc('hour', ts) as th, date_trunc('week', ts) as tw, date_add('day', 3, ts) as da, date_diff('hour', ts, ts2) as dd from it",
        "select starts_with(s, 'GET') as sw, ends_with(s, 'items') as ew, position(s, 'v') as p1, strpos(s, 'ü') as p2, replace(s, '/', '_') as rep, regexp_like(s, 'v[12]') as rx from it",
        "select abs(n) as ai, abs(f) as af, floor(f) as fl, ceil(f) as ce, ceiling(f) as ce2, round(f) as r1, round(f, 1) as r2, round(n, 2) as r3 from it",
        "select case when n >= 0 then cast(ts as timestamp) else cast(ts2 as timestamp) end as dt from it",
        "select nullif(s, '-') as ns, nullif(n, 0) as nn, nullif(f, 0) as nf, nullif(n, f) as nmix from it",
    ];
    for sql in queries {
        assert_batch(sql);
        let expected = run(&rows, sql, 1, true);
        assert!(
            expected.status.success(),
            "`{sql}` row failed: {}",
            String::from_utf8_lossy(&expected.stderr)
        );
        for threads in [1, 4] {
            let actual = run(&rows, sql, threads, false);
            assert!(
                actual.status.success(),
                "`{sql}` batch threads={threads} failed: {}",
                String::from_utf8_lossy(&actual.stderr)
            );
            assert_eq!(actual.stdout, expected.stdout, "`{sql}` threads={threads}");
        }
    }

    // 2. Expanded RegexPrefilter (IN, NOT IN, IS NULL, IS NOT NULL, prefix/suffix LIKE, ILIKE,
    //    DateTime range) + DictUtf8 on CLF logs must match row oracle identically.
    let dir = tempfile::tempdir().unwrap();
    let clf = dir.path().join("access.clf");
    let mut clf_buf = String::new();
    for i in 0..400 {
        let method = if i % 3 == 0 {
            "GET"
        } else if i % 3 == 1 {
            "POST"
        } else {
            "DELETE"
        };
        let path = if i % 4 == 0 { "/api/items" } else { "/static/app.js" };
        let status = match i % 4 {
            0 => 200,
            1 => 404,
            2 => 500,
            _ => 302,
        };
        let bytes = if i % 7 == 0 {
            "-".to_string()
        } else {
            (i * 100).to_string()
        };
        let day = (i % 20) + 1;
        clf_buf.push_str(&format!(
            "10.0.0.{} - - [{day:02}/Oct/2026:12:00:00 +0000] \"{method} {path} HTTP/1.1\" {status} {bytes}\n",
            i % 4
        ));
    }
    std::fs::write(&clf, &clf_buf).unwrap();

    for sql in [
        "select host, request, status, bytes from it where status in (200, 500) and request like 'GET%'",
        "select host, request, status from it where status not in (302, 404) and request ilike '%items%'",
        "select host, bytes from it where bytes is null",
        "select host, bytes from it where bytes is not null and request like '%.js%'",
        "select timestamp, status from it where timestamp >= cast('2026-10-10T00:00:00Z' as timestamp) and status = 500",
    ] {
        let mut row_cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        row_cmd
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                "it:clf=stdin",
                sql,
            ])
            .env("LOGQ_STDIN_ROW_READER", "1")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = row_cmd.spawn().unwrap();
        use std::io::Write;
        child.stdin.take().unwrap().write_all(clf_buf.as_bytes()).unwrap();
        let row_out = child.wait_with_output().unwrap();
        assert!(row_out.status.success(), "{}", String::from_utf8_lossy(&row_out.stderr));

        for threads in [1, 4] {
            let batch_out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    &threads.to_string(),
                    "--table",
                    &format!("it:clf={}", clf.display()),
                    sql,
                ])
                .output()
                .unwrap();
            assert!(
                batch_out.status.success(),
                "`{sql}` threads={threads} failed: {}",
                String::from_utf8_lossy(&batch_out.stderr)
            );
            assert_eq!(
                batch_out.stdout, row_out.stdout,
                "RegexPrefilter mismatch for `{sql}` (threads={threads})"
            );
        }
    }
}
