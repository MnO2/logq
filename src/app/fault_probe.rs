//! Runs one query several times in one process, as the program does, and has a chosen event of a run
//! fail. After each run it says what is left of it while the process is still there: an engine that
//! leaves its cleaning to the end of the process shows here. For the fuzzer of
//! `scripts/fault_boundary_fuzz.py`, through `examples/fault_probe.rs`.
//!
//! A run without a fault comes first. The events that it notes say which ones can fail at all, and a
//! fault is aimed at one of those. Which event was in fact made to fail is in the report of the run:
//! that a fault was set up says nothing.
//!
//! This only reports. What is right is decided by the caller, who has the answer from elsewhere.

use super::{AppError, AppResult, parse_query_input, plan_query, render_runtime_error, write_json_stream_threaded};
use crate::common::types::{DataSource, DataSourceRegistry, empty_variables};
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope};
use crate::execution::datasource::ErrorTracker;
use crate::execution::memory::MemoryTracker;
use crate::execution::plan_trace::{PlanChild, render};
use crate::execution::probe::{Action, End, Event, Fault, Kind, Lane, Part, Place, Recorder, Tally, Wait, What, Work};
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{CreateStreamError, ExecutionStream, StreamResult};
use crate::functions;
use crate::logical::types::Node;
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;

/// Events of a report that follow the one that failed.
const EVENTS_AFTER: usize = 6;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    sql: String,
    /// JSONL files by table.
    tables: BTreeMap<String, PathBuf>,
    threads: usize,
    /// `--max-memory`.
    budget: usize,
    /// The first one has no fault. The others are compared with it.
    steps: Vec<Step>,
    /// Report every event.
    #[serde(default)]
    trace: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    name: String,
    #[serde(default)]
    fault: Option<Aim>,
    #[serde(default)]
    ending: Ending,
}

/// How the reader of the result ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Ending {
    /// It reads everything.
    #[default]
    Complete,
    /// It asks for no more once it has so many rows, as `LIMIT` does.
    Rows(usize),
    /// Its pipe is closed after so many bytes.
    Bytes(usize),
}

/// Which event is to fail.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Aim {
    kind: Kind,
    action: Action,
    at: At,
    #[serde(default)]
    lane: Option<Lane>,
    #[serde(default)]
    place: Option<Place>,
    #[serde(default)]
    part: Option<Part>,
    /// Only charges that this function asks for (`Site::name`).
    #[serde(default)]
    site: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
enum At {
    /// From 1, whether the first run had one or not: with a number that it did not have, nothing
    /// fails.
    Nth(usize),
    First,
    Middle,
    Last,
    /// One after the last, so that nothing fails.
    Beyond,
    /// Each one in a run of its own, and one after the last.
    Each,
}

impl Aim {
    /// The faults that this means in a query that does what `events` say. The number counts events
    /// that have the kind, lane, place and part, whoever asked, since that is what can be counted
    /// while the query runs.
    fn faults(&self, events: &[Event]) -> Vec<Fault> {
        let fault = Fault {
            lane: self.lane,
            place: self.place,
            part: self.part,
            ..Fault::new(self.kind, 0, self.action)
        };
        let is_meant = |event: &Event| match (&self.site, &event.what) {
            (None, _) => true,
            (Some(site), What::Charge(charge)) => charge.site.name() == *site,
            (Some(_), _) => false,
        };
        let counted: Vec<&Event> = events.iter().filter(|event| fault.counts(event)).collect();
        let meant: Vec<usize> = (1..)
            .zip(&counted)
            .filter(|(_, event)| is_meant(event))
            .map(|(nth, _)| nth)
            .collect();
        let beyond = counted.len() + 1;
        let chosen = match self.at {
            At::Nth(nth) => vec![nth],
            At::First => meant.first().copied().into_iter().collect(),
            At::Middle => meant.get(meant.len() / 2).copied().into_iter().collect(),
            At::Last => meant.last().copied().into_iter().collect(),
            At::Beyond => vec![beyond],
            At::Each => meant.into_iter().chain([beyond]).collect(),
        };
        chosen.into_iter().map(|nth: usize| Fault { nth, ..fault }).collect()
    }
}

/// What a run did, and what is left of it.
#[derive(Debug, Serialize)]
struct Report<'a> {
    step: &'a str,
    threads: usize,
    budget: usize,
    /// How many events of the first run the fault could have been aimed at.
    #[serde(skip_serializing_if = "Option::is_none")]
    reachable: Option<usize>,
    /// As it was counted in this run. None if there was nothing to aim at; then nothing was run.
    #[serde(skip_serializing_if = "Option::is_none")]
    fault: Option<Fault>,
    #[serde(flatten)]
    run: Option<Run>,
}

#[derive(Debug, Serialize)]
struct Run {
    /// None if the query ended without one.
    error: Option<String>,
    stdout: String,
    /// Rows that the engine handed out.
    rows: usize,
    /// The operators, unless the query failed while they were built.
    operators: Vec<String>,
    /// Events that were made to fail.
    hits: Vec<Event>,
    /// Those that came next where it failed: in its lane, or in the query if it has none.
    after: Vec<Event>,
    /// For a refused charge.
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<Owner>,
    /// Whether it did what the first run did ([`Work`]).
    is_same_work: bool,
    created: usize,
    written: usize,
    read: usize,
    /// Charges that were made and that were not.
    charged: usize,
    refused: usize,
    /// The most that was charged at a time.
    peak: usize,
    /// Of a refusal that nobody injected: used, asked for and the limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    first_refusal: Option<Event>,
    merges: Vec<Event>,
    passed_uncharged: usize,
    left: Left,
    #[serde(skip_serializing_if = "Option::is_none")]
    events: Option<Vec<Event>>,
}

/// Where a refused charge stands among those that the first run made for the same reservation.
#[derive(Debug, Default, PartialEq, Serialize)]
struct Owner {
    /// Which of the reservations that the function charges this is, from 1.
    rank: usize,
    /// Charges before it by function, since the reservation last gave something back: the operator
    /// holds these, and may put them aside.
    before: BTreeMap<String, usize>,
    /// Charges after it by the same function, until the reservation gives something back.
    after: usize,
}

impl Owner {
    fn of(events: &[Event], fault: &Fault) -> Option<Self> {
        let mut counted = (0..events.len()).filter(|index| fault.counts(&events[*index]));
        let index = counted.nth(fault.nth.checked_sub(1)?)?;
        let refused = events[index].charge()?;
        let function = refused.site.name();
        let charges = events.iter().filter_map(Event::charge);
        let mut others: Vec<usize> = Vec::new();
        for charge in charges.filter(|charge| charge.site.name() == function) {
            if !others.contains(&charge.owner) {
                others.push(charge.owner);
            }
        }
        let mut found = Owner {
            rank: 1 + others.iter().position(|owner| *owner == refused.owner)?,
            ..Owner::default()
        };
        let mut held = 0;
        for (at, event) in events.iter().enumerate() {
            let Some(charge) = event.charge().filter(|charge| charge.owner == refused.owner) else {
                continue;
            };
            if charge.held < held {
                if at > index {
                    break;
                }
                found.before.clear();
            }
            let is_accepted = event.end == End::Done;
            held = charge.held + if is_accepted { charge.bytes } else { 0 };
            if at < index && is_accepted {
                *found.before.entry(charge.site.name()).or_default() += 1;
            } else if at > index && charge.site.name() == function {
                found.after += 1;
            }
        }
        Some(found)
    }
}

/// What is left when the query is over and its stream is dropped. Nothing here holds any of it.
#[derive(Debug, Serialize)]
struct Left {
    /// Bytes still charged.
    charged: usize,
    /// Clones of the query's memory tracker: what of the query is still there has one.
    trackers: usize,
    /// Threads in `MemoryTracker::wait_until`.
    waiting_for_memory: usize,
    /// More was given back than was charged, so many times.
    released_too_much: usize,
    files: Tally,
    threads: Tally,
    waits: BTreeMap<Wait, Tally>,
    /// Open file descriptors of the process, before and after. None where they cannot be counted.
    descriptors: Option<[usize; 2]>,
}

/// The last line of the output.
#[derive(Serialize)]
struct Whole {
    /// Threads of the process as the system counts them, before the first run and after the last.
    os_threads: Option<[usize; 2]>,
}

/// Run the steps of a case, given as JSON, and write one line of JSON for each run. A run that never
/// ends is for the caller to stop; the lines before it are out by then.
pub fn run_case(case: &str, out: &mut impl Write) -> AppResult<()> {
    let case: Case = serde_json::from_str(case)?;
    let before = os_threads();
    let registry = Arc::new(functions::register_all()?);
    let sources: DataSourceRegistry = case
        .tables
        .iter()
        .map(|(name, path)| {
            let source = DataSource::File(path.clone(), "jsonl".into(), name.clone());
            (name.clone(), source)
        })
        .collect();
    let syntax = parse_query_input(&case.sql)?;
    let plan = plan_query(&case.sql, syntax, sources, registry.clone())?;
    let mut first: Option<Vec<Event>> = None;
    for step in &case.steps {
        let events = first.as_deref().unwrap_or_default();
        let faults: Vec<Option<Fault>> = match &step.fault {
            None => vec![None],
            Some(_) if first.is_none() => {
                return Err(AppError::Runtime("the first step cannot have a fault".into()));
            }
            Some(aim) if !aim.action.fits(aim.kind) => {
                return Err(AppError::Runtime(format!("{:?} cannot {:?}", aim.kind, aim.action)));
            }
            Some(aim) => aim.faults(events).into_iter().map(Some).collect(),
        };
        let reachable = step.fault.as_ref().map(|aim| {
            let any = Aim {
                at: At::Each,
                ..aim.clone()
            };
            any.faults(events).len() - 1
        });
        let mut report = |fault: Option<Fault>, run: Option<Run>| -> AppResult<()> {
            let report = Report {
                step: &step.name,
                threads: case.threads,
                budget: case.budget,
                reachable,
                fault,
                run,
            };
            serde_json::to_writer(&mut *out, &report)?;
            out.write_all(b"\n")?;
            Ok(out.flush()?)
        };
        if faults.is_empty() {
            report(None, None)?;
        }
        for fault in faults {
            let (mut run, seen) = run_once(&case, &plan, &registry, fault, step.ending);
            run.owner = first
                .as_ref()
                .zip(fault)
                .and_then(|(events, fault)| Owner::of(events, &fault));
            if let Some(events) = &first {
                run.is_same_work = Work::of(events) == Work::of(&seen);
            }
            if first.is_none() {
                first = Some(seen);
            }
            report(fault, Some(run))?;
        }
    }
    let os_threads = before.and_then(settled_threads);
    serde_json::to_writer(&mut *out, &Whole { os_threads })?;
    out.write_all(b"\n")?;
    Ok(out.flush()?)
}

/// Run the query once, let go of it, and look at what is left.
fn run_once(
    case: &Case,
    plan: &Node,
    registry: &Arc<functions::FunctionRegistry>,
    fault: Option<Fault>,
    ending: Ending,
) -> (Run, Vec<Event>) {
    let descriptors = open_descriptors();
    let recorder = Recorder::new(fault);
    let memory = MemoryTracker::watched(case.budget, &recorder);
    let mut stdout = Pipe {
        bytes: Vec::new(),
        closes_after: match ending {
            Ending::Bytes(bytes) => bytes,
            _ => usize::MAX,
        },
    };
    let mut operators = Vec::new();
    let result = run_query(
        case,
        plan,
        registry,
        &memory,
        &recorder,
        ending,
        &mut stdout,
        &mut operators,
    );
    let error = result.err().map(|error| error.to_string());

    // The query is gone. Look before anything else can happen.
    let (trackers, waiting_for_memory) = memory.holders_and_waiters();
    let left = Left {
        charged: memory.used(),
        trackers: trackers - 1,
        waiting_for_memory,
        released_too_much: recorder.released_too_much(),
        files: recorder.files(),
        threads: recorder.threads(),
        waits: recorder.waits(),
        descriptors: descriptors
            .zip(open_descriptors())
            .map(|(before, after)| [before, after]),
    };
    let events = recorder.events();
    let count = |kind| events.iter().filter(|event| event.kind == kind).count();
    let refused = |event: &&Event| event.end == End::Refused && event.injected.is_none();
    let hit = events.iter().position(|event| event.injected.is_some());
    let run = Run {
        error,
        stdout: String::from_utf8_lossy(&stdout.bytes).into_owned(),
        rows: recorder.rows(),
        operators,
        hits: events
            .iter()
            .filter(|event| event.injected.is_some())
            .cloned()
            .collect(),
        after: hit.map_or_else(Vec::new, |hit| {
            let same_lane = events[hit + 1..].iter().filter(|event| event.lane == events[hit].lane);
            same_lane.take(EVENTS_AFTER).cloned().collect()
        }),
        owner: None,
        is_same_work: true,
        created: count(Kind::Create),
        written: count(Kind::Write),
        read: count(Kind::Read),
        charged: count(Kind::Reserve) - events.iter().filter(|event| event.end == End::Refused).count(),
        refused: events.iter().filter(refused).count(),
        peak: events.iter().filter_map(charged_with).max().unwrap_or(0),
        first_refusal: events.iter().find(refused).cloned(),
        merges: events
            .iter()
            .filter(|event| event.kind == Kind::Merge)
            .cloned()
            .collect(),
        passed_uncharged: recorder.passed_uncharged(),
        left,
        events: case.trace.then(|| events.clone()),
    };
    (run, events)
}

/// What the query had charged once this charge was made.
fn charged_with(event: &Event) -> Option<usize> {
    let charge = event.charge().filter(|_| event.end == End::Done)?;
    Some(charge.used + charge.bytes)
}

/// [`super::write_result`] for `logq query --output ndjson --threads 1`, with the operators on the
/// case's threads: formatting on one thread keeps what was written in step with what was read.
#[allow(clippy::too_many_arguments)]
fn run_query(
    case: &Case,
    plan: &Node,
    registry: &Arc<functions::FunctionRegistry>,
    memory: &MemoryTracker,
    recorder: &Arc<Recorder>,
    ending: Ending,
    stdout: &mut Pipe,
    operators: &mut Vec<String>,
) -> AppResult<()> {
    let stream = plan
        .physical()
        .get_execution_stream_with_memory_and_error_tracker(
            empty_variables(),
            registry.clone(),
            case.threads,
            memory.clone(),
            ErrorTracker::default(),
        )
        .map_err(|error| match error {
            CreateStreamError::Stream(error) => render_runtime_error(&case.sql, *error),
            error => AppError::CreateStream(error),
        })?;
    let stream = match stream {
        ExecutionStream::Rows(rows) => {
            *operators = render(PlanChild::Row(rows.as_ref()));
            ExecutionStream::Rows(Box::new(Reader::new(rows, recorder, ending)))
        }
        ExecutionStream::Batches(batches) => {
            *operators = render(PlanChild::Batch(batches.as_ref()));
            ExecutionStream::Batches(Box::new(Reader::new(batches, recorder, ending)))
        }
        ExecutionStream::StarLines(batches) => {
            *operators = render(PlanChild::Batch(batches.as_ref()));
            ExecutionStream::StarLines(Box::new(Reader::new(batches, recorder, ending)))
        }
    };
    write_json_stream_threaded(io::BufWriter::new(stdout), stream, false, &case.sql, 1)
}

/// Stands between the engine and the writer: counts what is handed out, and may stop asking.
struct Reader<S: ?Sized> {
    recorder: Arc<Recorder>,
    rows_left: Cell<usize>,
    stream: Box<S>,
}

impl<S: ?Sized> Reader<S> {
    fn new(stream: Box<S>, recorder: &Arc<Recorder>, ending: Ending) -> Self {
        Reader {
            recorder: recorder.clone(),
            rows_left: Cell::new(match ending {
                Ending::Rows(rows) => rows,
                Ending::Complete | Ending::Bytes(_) => usize::MAX,
            }),
            stream,
        }
    }

    fn wants_more(&self) -> bool {
        self.rows_left.get() > 0
    }

    fn take(&self, rows: usize) {
        self.recorder.delivered(rows);
        self.rows_left.set(self.rows_left.get().saturating_sub(rows));
    }
}

impl RecordStream for Reader<dyn RecordStream> {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        if !self.wants_more() {
            return Ok(None);
        }
        let row = self.stream.next()?;
        self.take(usize::from(row.is_some()));
        Ok(row)
    }

    fn close(&self) {
        self.stream.close();
    }

    fn has_buffered_input(&self) -> bool {
        self.stream.has_buffered_input()
    }
}

impl BatchStream for Reader<dyn BatchStream> {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.wants_more() {
            return Ok(None);
        }
        let batch = self.stream.next_batch()?;
        if let Some(batch) = &batch {
            self.take(batch.selection.count_active(batch.len));
        }
        Ok(batch)
    }

    fn schema(&self) -> &BatchSchema {
        self.stream.schema()
    }

    fn scopes(&self) -> &[ColumnScope] {
        self.stream.scopes()
    }

    fn close(&self) {
        self.stream.close();
    }
}

/// The program's standard output.
struct Pipe {
    bytes: Vec<u8>,
    closes_after: usize,
}

impl Write for Pipe {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let room = self.closes_after - self.bytes.len();
        if room == 0 && !bytes.is_empty() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let count = room.min(bytes.len());
        self.bytes.extend_from_slice(&bytes[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn open_descriptors() -> Option<usize> {
    // The directory itself is open while it is read, each time.
    std::fs::read_dir("/dev/fd").ok().map(Iterator::count)
}

/// Not from this program's own books, so that a thread which these miss is seen.
fn os_threads() -> Option<usize> {
    if let Ok(threads) = std::fs::read_dir("/proc/self/task") {
        return Some(threads.count());
    }
    if !cfg!(target_os = "macos") {
        return None;
    }
    let id = std::process::id().to_string();
    let listed = std::process::Command::new("ps").args(["-M", "-p", &id]).output().ok()?;
    let lines = listed
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty());
    lines.count().checked_sub(1).filter(|threads| *threads > 0)
}

/// The threads that there were `before`, and those that are there now. Linux lists a thread for a
/// moment after it was joined, so the count has a little time to go back. One that a query has left
/// running stays, and is in the report of that query too.
fn settled_threads(before: usize) -> Option<[usize; 2]> {
    let mut after = os_threads()?;
    for _ in 0..20 {
        if after == before {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        after = os_threads()?;
    }
    Some([before, after])
}

#[cfg(test)]
#[path = "fault_probe_tests.rs"]
mod tests;
