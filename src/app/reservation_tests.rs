//! What a query charges to `--max-memory` comes back when its stream is dropped, however it ends.
//!
//! Each operator owns its `MemoryReservation`s, and nothing but this checks all of them together:
//! a charge that an operator or a scan thread forgets is room that the rest of the query never
//! gets back.

use super::{parse_query_input, plan_query};
use crate::common::types::{DataSource, DataSourceRegistry, empty_variables};
use crate::execution::datasource::ErrorTracker;
use crate::execution::memory::MemoryTracker;
use crate::execution::plan_trace::{PlanChild, render};
use crate::execution::types::{ExecutionStream, StreamResult};
use crate::functions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

const ROWS: usize = 16_000;

/// How a query ends.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Ending {
    /// It is read to its end.
    Complete,
    /// Its reader goes away after the first rows, as below a `LIMIT` or a closed pipe.
    Abandoned,
    /// A line of the input is not JSON.
    Failed,
}

/// `ROWS` lines, of which one is broken if `is_broken`.
fn lines(is_broken: bool) -> Vec<u8> {
    let mut data = Vec::new();
    for id in 0..ROWS {
        if is_broken && id == ROWS * 7 / 10 {
            data.extend_from_slice(b"{\"id\":, \"k\":1}\n");
            continue;
        }
        let (k, v) = (id * 7919 % 500, id * 31 % 1000);
        writeln!(
            data,
            "{{\"id\":{id},\"k\":{k},\"v\":{v},\"s\":\"s{:06}\",\"pad\":\"{:0>40}\"}}",
            id * 7 % 20_000,
            id
        )
        .unwrap();
    }
    data
}

fn write_tables(directory: &Path) -> DataSourceRegistry {
    let gzip = |data: &[u8]| {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    };
    let small: Vec<u8> = (0..500).step_by(2).fold(Vec::new(), |mut data, k| {
        writeln!(data, "{{\"k\":{k},\"w\":\"name{k}\"}}").unwrap();
        data
    });
    let tables = [
        ("t", "t.jsonl", lines(false)),
        ("t_broken", "t_broken.jsonl", lines(true)),
        // Compressed input is cut into chunks by a framer, and read by workers.
        ("z", "z.jsonl.gz", gzip(&lines(false))),
        ("z_broken", "z_broken.jsonl.gz", gzip(&lines(true))),
        ("u", "u.jsonl", small),
    ];
    let mut sources = DataSourceRegistry::new();
    for (table, file, data) in tables {
        let path = directory.join(file);
        std::fs::write(&path, data).unwrap();
        sources.insert(
            table.to_string(),
            DataSource::File(path, "jsonl".to_string(), table.to_string()),
        );
    }
    sources
}

/// Run `query` to `ending`. Returns the operators that ran, and how the query ended.
fn run(
    query: &str,
    sources: &DataSourceRegistry,
    threads: usize,
    memory: &MemoryTracker,
    ending: Ending,
) -> (String, StreamResult<()>) {
    let registry = Arc::new(functions::register_all().unwrap());
    let parsed = parse_query_input(query).unwrap();
    let plan = plan_query(query, parsed, sources.clone(), registry.clone())
        .unwrap()
        .physical();
    let stream = plan.get_execution_stream_with_memory_and_error_tracker(
        empty_variables(),
        registry,
        threads,
        memory.clone(),
        ErrorTracker::default(),
    );
    let stream = match stream {
        Ok(stream) => stream,
        // A blocking operator reads its input where it is built.
        Err(crate::execution::types::CreateStreamError::Stream(error)) => return (String::new(), Err(*error)),
        Err(error) => panic!("{query}: {error:?}"),
    };
    let reads_all = ending != Ending::Abandoned;
    match stream {
        ExecutionStream::Rows(mut rows) => {
            let operators = render(PlanChild::Row(rows.as_ref())).join("\n");
            let result = loop {
                match rows.next() {
                    Ok(Some(_)) if reads_all => {}
                    Ok(_) => break Ok(()),
                    Err(error) => break Err(error),
                }
            };
            (operators, result)
        }
        ExecutionStream::Batches(mut batches) | ExecutionStream::StarLines(mut batches) => {
            let operators = render(PlanChild::Batch(batches.as_ref())).join("\n");
            let result = loop {
                match batches.next_batch() {
                    Ok(Some(_)) if reads_all => {}
                    Ok(_) => break Ok(()),
                    Err(error) => break Err(error),
                }
            };
            (operators, result)
        }
    }
}

#[test]
fn a_query_gives_back_what_it_charged_however_it_ends() {
    // One query for each operator that keeps state or hands batches between threads.
    const QUERIES: [&str; 11] = [
        "select id, s from T where v > 10",
        "select k, count(*) as n, sum(v) as total from T group by k",
        "select s, count(*) as n, min(pad) as low from T group by s",
        "select id, v from T order by v desc, id limit 20",
        "select id, s from T order by s, id",
        "select distinct s from T",
        "select count(distinct s) as n from T",
        "select T.id, u.w from T join u on T.k = u.k where T.v < 500",
        "select k from T except select k from u",
        "select id from T where v < 5 union select id from T where v < 9",
        "select k, n from (select k, count(*) as n from T group by k) as d where n > 1 order by n desc, k",
    ];
    // Accounting without a limit that matters, then a budget under which the operators spill:
    // on one thread, and above a parallel scan, which needs `MIN_CHUNKED_STREAM_BUDGET`.
    const SETTINGS: [(usize, usize); 4] = [(1, 1 << 40), (1, 256 << 10), (4, 1 << 40), (4, 3 << 20)];
    let directory = tempfile::tempdir().unwrap();
    let sources = write_tables(directory.path());
    let mut parallel = Vec::new();
    for query in QUERIES {
        for (table, ending) in [
            ("t", Ending::Complete),
            ("t", Ending::Abandoned),
            ("t_broken", Ending::Failed),
            ("z", Ending::Complete),
            ("z", Ending::Abandoned),
            ("z_broken", Ending::Failed),
        ] {
            let query = query.replace('T', table);
            {
                for (threads, budget) in SETTINGS {
                    let memory = MemoryTracker::new(Some(budget));
                    let (operators, result) = run(&query, &sources, threads, &memory, ending);
                    let case = format!("{query}, {threads} threads, {budget} bytes, {ending:?}");
                    assert_eq!(memory.used(), 0, "{case}: {result:?}\n{operators}");
                    match (ending, &result) {
                        (Ending::Failed, Ok(())) => panic!("{case}: the broken line was not read\n{operators}"),
                        (Ending::Failed, Err(_)) | (_, Ok(())) => {}
                        (_, Err(error)) => {
                            assert!(
                                matches!(error, crate::execution::types::StreamError::MemoryBudgetExceeded),
                                "{case}: {error:?}"
                            );
                        }
                    }
                    for sink in ["MorselStreamingStream", "MorselAggregateStream", "MorselTopNStream"] {
                        if operators.contains(sink) && !parallel.contains(&sink) {
                            parallel.push(sink);
                        }
                    }
                }
            }
        }
    }
    // Otherwise this would be a test of one thread only.
    assert_eq!(parallel.len(), 3, "sinks of a parallel scan that ran: {parallel:?}");
}
