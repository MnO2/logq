//! The probe of tests: a [`Recorder`] that notes what a query does, and the [`Fault`] that it puts in.

use super::site::Site;
use super::{Lane, Part, Place, Wait};
use crate::execution::spill::{read_exact_at_offset, write_all_at_offset};
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io;
use std::panic::Location;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::ThreadId;

/// What can happen. Each kind but the last can also fail on purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    /// A temporary file is made.
    Create,
    Write,
    Read,
    /// `--max-memory` is charged. Giving back is no event, because it cannot fail.
    Reserve,
    /// Sorted runs are merged.
    Merge,
}

/// How an event fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Action {
    /// The system returns an error.
    Fail,
    /// The system call is interrupted once, before it moves a byte.
    Interrupt,
    /// The first system call moves half of the bytes.
    Short,
    /// The system call moves nothing and reports no error.
    Zero,
    /// The file ends in the middle of this read, and is that short from then on.
    Truncate,
    /// The file has a hole where this read looks, as after a write that was lost: the call works, and
    /// the bytes are zeros.
    Hole,
    /// The budget has no room, once.
    Refuse,
}

impl Action {
    pub(crate) fn fits(self, kind: Kind) -> bool {
        match kind {
            Kind::Create => self == Action::Fail,
            Kind::Write => matches!(self, Action::Fail | Action::Interrupt | Action::Short | Action::Zero),
            Kind::Read => !matches!(self, Action::Refuse),
            Kind::Reserve => self == Action::Refuse,
            Kind::Merge => false,
        }
    }
}

/// The one event that is to fail: the `nth` of its kind, from 1, among those that fit the rest.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fault {
    pub(crate) kind: Kind,
    pub(crate) nth: usize,
    pub(crate) action: Action,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) lane: Option<Lane>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) place: Option<Place>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) part: Option<Part>,
}

impl Fault {
    pub(crate) fn new(kind: Kind, nth: usize, action: Action) -> Self {
        Fault {
            kind,
            nth,
            action,
            lane: None,
            place: None,
            part: None,
        }
    }

    /// Whether `event` counts towards `nth`.
    pub(crate) fn counts(&self, event: &Event) -> bool {
        let (place, part) = match event.what {
            What::Transfer { place, part, .. } => (Some(place), Some(part)),
            _ => (None, None),
        };
        self.kind == event.kind
            && (self.lane.is_none() || self.lane == event.lane)
            && (self.place.is_none() || self.place == place)
            && (self.part.is_none() || self.part == part)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum What {
    /// Files are numbered from 1 in the order in which they are made.
    File {
        file: usize,
    },
    Transfer {
        file: usize,
        part: Part,
        place: Place,
        offset: u64,
        bytes: usize,
        /// The system calls that it took.
        calls: usize,
    },
    Charge(Charge),
    Merge {
        runs: usize,
        fan_in: usize,
    },
}

/// How an event ended.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum End {
    /// Not yet, or never: the thread is gone.
    Open,
    Done,
    /// The budget had no room, or was told so.
    Refused,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct Event {
    pub(crate) kind: Kind,
    /// Of its kind, from 1.
    pub(crate) nth: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) lane: Option<Lane>,
    /// Rows that the reader of the query had by then.
    pub(crate) rows: usize,
    #[serde(flatten)]
    pub(crate) what: What,
    pub(crate) end: End,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) injected: Option<Action>,
}

/// A charge that was asked for.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct Charge {
    /// Who asked.
    pub(crate) site: Site,
    /// The reservation that is to grow, from 1, or 0 if a tracker was asked without one.
    pub(crate) owner: usize,
    /// What that reservation had charged before.
    pub(crate) held: usize,
    /// What the query had charged before.
    pub(crate) used: usize,
    /// Asked for.
    pub(crate) bytes: usize,
    pub(crate) limit: usize,
}

impl Event {
    pub(crate) fn charge(&self) -> Option<&Charge> {
        match &self.what {
            What::Charge(charge) => Some(charge),
            _ => None,
        }
    }
}

/// How often a query did each thing: transferred a part of a partition or a run, charged memory in one
/// place of the source, merged so many runs. Two runs of a query do the same work, but not always in
/// the same order: `DISTINCT` and the set operations write the keys that they hold in the order of a
/// hash table with a seed of its own.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Work(HashMap<Deed, usize>);

#[derive(Debug, PartialEq, Eq, Hash)]
enum Deed {
    Created,
    Transferred(Kind, usize, Place, Part),
    Charged(&'static Location<'static>),
    Merged(usize, usize),
}

impl Work {
    pub(crate) fn of(events: &[Event]) -> Self {
        let mut work = Work::default();
        for event in events {
            let deed = match &event.what {
                What::File { .. } => Deed::Created,
                What::Transfer { file, place, part, .. } => Deed::Transferred(event.kind, *file, *place, *part),
                What::Charge(charge) => Deed::Charged(charge.site.0),
                What::Merge { runs, fan_in } => Deed::Merged(*runs, *fan_in),
            };
            *work.0.entry(deed).or_default() += 1;
        }
        work
    }
}

/// How often something began and how often it ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Tally {
    pub(crate) begun: usize,
    pub(crate) ended: usize,
}

#[derive(Debug, Default)]
struct Seen {
    fault: Option<Fault>,
    /// Events so far that count towards the fault.
    counted: usize,
    events: Vec<Event>,
    nth: BTreeMap<Kind, usize>,
    lanes: HashMap<ThreadId, Lane>,
    files: Tally,
    /// File and offset from which on there is nothing to read.
    cut: Option<(usize, u64)>,
    /// Whose bytes a file has from an offset on.
    places: BTreeMap<(usize, u64), Place>,
    threads: Tally,
    waits: BTreeMap<Wait, Tally>,
    passed_uncharged: usize,
    owners: usize,
    released_too_much: usize,
    rows: usize,
}

/// What a query did. It holds nothing of the query: files and threads hold the recorder, not the
/// other way round, so that watching a query keeps none of its resources alive.
#[derive(Debug, Default)]
pub(crate) struct Recorder {
    seen: Mutex<Seen>,
}

impl Recorder {
    pub(crate) fn new(fault: Option<Fault>) -> Arc<Self> {
        let recorder = Recorder::default();
        recorder.lock().fault = fault;
        Arc::new(recorder)
    }

    fn lock(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Note an event that begins now. Returns its index, and how it is to fail if it is the one.
    fn begin(&self, kind: Kind, what: What) -> (usize, Option<Action>) {
        let mut seen = self.lock();
        let lane = seen.lanes.get(&std::thread::current().id()).copied();
        let nth = seen.nth.entry(kind).or_default();
        *nth += 1;
        let nth = *nth;
        let mut event = Event {
            kind,
            nth,
            lane,
            rows: seen.rows,
            what: if kind == Kind::Create {
                What::File { file: nth }
            } else {
                what
            },
            end: End::Open,
            injected: None,
        };
        if let Some(fault) = seen.fault.filter(|fault| fault.counts(&event)) {
            seen.counted += 1;
            event.injected = (seen.counted == fault.nth).then_some(fault.action);
        }
        let injected = event.injected;
        seen.events.push(event);
        (seen.events.len() - 1, injected)
    }

    fn end(&self, index: usize, end: End) {
        self.lock().events[index].end = end;
    }

    /// The error of an event that fails on purpose. It names the event, so that no other error of the
    /// query can be taken for it.
    fn injected_error(&self, index: usize) -> io::Error {
        let seen = self.lock();
        let Event { kind, nth, .. } = &seen.events[index];
        let (class, what) = match kind {
            Kind::Create => (io::ErrorKind::PermissionDenied, "create"),
            Kind::Write => (io::ErrorKind::StorageFull, "write"),
            _ => (io::ErrorKind::Other, "read"),
        };
        io::Error::new(class, format!("injected {what} failure {nth}"))
    }

    /// The reader of the query got `rows` more.
    pub(crate) fn delivered(&self, rows: usize) {
        self.lock().rows += rows;
    }

    pub(crate) fn rows(&self) -> usize {
        self.lock().rows
    }

    pub(crate) fn events(&self) -> Vec<Event> {
        self.lock().events.clone()
    }

    pub(crate) fn files(&self) -> Tally {
        self.lock().files
    }

    pub(crate) fn threads(&self) -> Tally {
        self.lock().threads
    }

    pub(crate) fn waits(&self) -> BTreeMap<Wait, Tally> {
        self.lock().waits.clone()
    }

    /// Batches and chunks that went on without a charge, because their reader waited for them.
    pub(crate) fn passed_uncharged(&self) -> usize {
        self.lock().passed_uncharged
    }

    /// Times that more was given back than was charged, which the tracker hides.
    pub(crate) fn released_too_much(&self) -> usize {
        self.lock().released_too_much
    }
}

/// See the module.
#[derive(Clone, Debug, Default)]
pub(crate) struct QueryProbe {
    recorder: Option<Arc<Recorder>>,
    /// The reservation that this probe belongs to, from 1, or 0 for none.
    owner: usize,
}

impl QueryProbe {
    pub(crate) fn of(recorder: &Arc<Recorder>) -> Self {
        QueryProbe {
            recorder: Some(recorder.clone()),
            owner: 0,
        }
    }

    /// For a reservation of its own.
    pub(crate) fn of_a_new_owner(&self) -> Self {
        let owner = self.recorder.as_ref().map_or(0, |recorder| {
            let mut state = recorder.lock();
            state.owners += 1;
            state.owners
        });
        QueryProbe {
            recorder: self.recorder.clone(),
            owner,
        }
    }

    /// `bytes` are to be added to the `used` ones, of which `held` are the owner's.
    #[track_caller]
    #[inline]
    pub(crate) fn charge(&self, limit: usize, used: usize, held: usize, bytes: usize) -> ChargeProbe<'_> {
        let site = Site(Location::caller());
        let begun = self.recorder.as_deref().map(|recorder| {
            let what = What::Charge(Charge {
                site,
                owner: self.owner,
                held,
                used,
                bytes,
                limit,
            });
            let (index, injected) = recorder.begin(Kind::Reserve, what);
            (recorder, index, injected.is_some())
        });
        ChargeProbe { begun }
    }

    /// An item in flight goes on though it has no charge.
    pub(crate) fn passed_uncharged(&self) {
        if let Some(recorder) = &self.recorder {
            recorder.lock().passed_uncharged += 1;
        }
    }

    /// More was given back than was charged.
    pub(crate) fn released_too_much(&self) {
        if let Some(recorder) = &self.recorder {
            recorder.lock().released_too_much += 1;
        }
    }

    /// `runs` sorted runs are to be merged, `fan_in` at a time. More runs than that take a pass that
    /// writes longer ones first.
    pub(crate) fn merge(&self, runs: usize, fan_in: usize) {
        if let Some(recorder) = &self.recorder {
            let (index, _) = recorder.begin(Kind::Merge, What::Merge { runs, fan_in });
            recorder.end(index, End::Done);
        }
    }

    /// This thread works on `lane` until the guard is dropped.
    pub(crate) fn enter(&self, lane: Lane) -> LaneProbe {
        let recorder = self.recorder.clone();
        let thread = std::thread::current().id();
        if let Some(recorder) = &recorder {
            recorder.lock().lanes.insert(thread, lane);
        }
        LaneProbe { recorder, thread }
    }

    /// This thread waits until the guard is dropped.
    pub(crate) fn wait(&self, wait: Wait) -> WaitProbe {
        let recorder = self.recorder.clone();
        if let Some(recorder) = &recorder {
            recorder.lock().waits.entry(wait).or_default().begun += 1;
        }
        WaitProbe { recorder, wait }
    }

    /// A thread is started, and is over when it drops the guard.
    pub(crate) fn thread(&self) -> ThreadProbe {
        let recorder = self.recorder.clone();
        if let Some(recorder) = &recorder {
            recorder.lock().threads.begun += 1;
        }
        ThreadProbe { recorder }
    }

    pub(crate) fn make_file(&self, make: impl FnOnce() -> io::Result<File>) -> io::Result<(File, FileProbe)> {
        let Some(recorder) = &self.recorder else {
            return Ok((make()?, FileProbe { watched: None }));
        };
        let (index, injected) = recorder.begin(Kind::Create, What::File { file: 0 });
        let made = match injected {
            Some(_) => Err(recorder.injected_error(index)),
            None => make(),
        };
        match made {
            Ok(file) => {
                let mut seen = recorder.lock();
                let id = seen.events[index].nth;
                seen.events[index].end = End::Done;
                seen.files.begun += 1;
                drop(seen);
                let watched = Some((recorder.clone(), id));
                Ok((file, FileProbe { watched }))
            }
            Err(error) => {
                recorder.end(index, End::Failed(error.to_string()));
                Err(error)
            }
        }
    }
}

/// A charge that the tracker is about to make.
pub(crate) struct ChargeProbe<'a> {
    begun: Option<(&'a Recorder, usize, bool)>,
}

impl ChargeProbe<'_> {
    /// Whether the tracker has to refuse it, though there may be room.
    pub(crate) fn is_refused(&self) -> bool {
        self.begun.is_some_and(|(_, _, is_refused)| is_refused)
    }

    /// The tracker's answer, and what it had charged when it gave it.
    pub(crate) fn end(self, used: usize, is_accepted: bool) {
        let Some((recorder, index, _)) = self.begun else {
            return;
        };
        let mut seen = recorder.lock();
        let event = &mut seen.events[index];
        event.end = if is_accepted { End::Done } else { End::Refused };
        if let What::Charge(charge) = &mut event.what {
            charge.used = used;
        }
    }
}

pub(crate) struct LaneProbe {
    recorder: Option<Arc<Recorder>>,
    thread: ThreadId,
}

impl Drop for LaneProbe {
    fn drop(&mut self) {
        if let Some(recorder) = &self.recorder {
            recorder.lock().lanes.remove(&self.thread);
        }
    }
}

pub(crate) struct WaitProbe {
    recorder: Option<Arc<Recorder>>,
    wait: Wait,
}

impl Drop for WaitProbe {
    fn drop(&mut self) {
        if let Some(recorder) = &self.recorder {
            recorder.lock().waits.entry(self.wait).or_default().ended += 1;
        }
    }
}

pub(crate) struct ThreadProbe {
    recorder: Option<Arc<Recorder>>,
}

impl Drop for ThreadProbe {
    fn drop(&mut self) {
        if let Some(recorder) = &self.recorder {
            recorder.lock().threads.ended += 1;
        }
    }
}

/// Goes with a temporary file, and notes when it is closed.
#[derive(Debug)]
pub(crate) struct FileProbe {
    watched: Option<(Arc<Recorder>, usize)>,
}

impl Drop for FileProbe {
    fn drop(&mut self) {
        if let Some((recorder, _)) = &self.watched {
            recorder.lock().files.ended += 1;
        }
    }
}

impl FileProbe {
    pub(crate) fn read(&self, file: &File, offset: u64, buffer: &mut [u8], part: Part) -> io::Result<()> {
        let Some((recorder, id)) = &self.watched else {
            return read_exact_at_offset(file, offset, buffer);
        };
        let (place, cut) = {
            let seen = recorder.lock();
            let written = seen.places.range(..=(*id, offset)).next_back();
            let place = written
                .filter(|((held, _), _)| held == id)
                .map_or(Place::Whole, |(_, place)| *place);
            (place, seen.cut)
        };
        let what = What::Transfer {
            file: *id,
            part,
            place,
            offset,
            bytes: buffer.len(),
            calls: 0,
        };
        let (index, injected) = recorder.begin(Kind::Read, what);
        let mut end = cut.filter(|(held, _)| held == id).map(|(_, end)| end);
        if injected == Some(Action::Truncate) {
            let middle = offset + buffer.len() as u64 / 2;
            recorder.lock().cut = Some((*id, middle));
            end = Some(middle);
        }
        self.transfer(file, index, injected, end, |file| {
            read_exact_at_offset(file, offset, buffer)?;
            if injected == Some(Action::Hole) {
                buffer.fill(0);
            }
            Ok(())
        })
    }

    pub(crate) fn write(&self, file: &File, offset: u64, bytes: &[u8], part: Part, place: Place) -> io::Result<()> {
        let Some((recorder, id)) = &self.watched else {
            return write_all_at_offset(file, offset, bytes);
        };
        recorder.lock().places.insert((*id, offset), place);
        let what = What::Transfer {
            file: *id,
            part,
            place,
            offset,
            bytes: bytes.len(),
            calls: 0,
        };
        let (index, injected) = recorder.begin(Kind::Write, what);
        self.transfer(file, index, injected, None, |file| {
            write_all_at_offset(file, offset, bytes)
        })
    }

    fn transfer(
        &self,
        file: &File,
        index: usize,
        injected: Option<Action>,
        end: Option<u64>,
        whole: impl FnOnce(&SystemCalls<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        let (recorder, _) = self.watched.as_ref().expect("only a watched file gets here");
        let calls = SystemCalls {
            file,
            action: Cell::new(injected),
            failure: Cell::new((injected == Some(Action::Fail)).then(|| recorder.injected_error(index))),
            end,
            count: Cell::new(0),
        };
        let result = whole(&calls);
        let mut seen = recorder.lock();
        let event = &mut seen.events[index];
        if let What::Transfer { calls: count, .. } = &mut event.what {
            *count = calls.count.get();
        }
        event.end = match &result {
            Ok(()) => End::Done,
            Err(error) => End::Failed(error.to_string()),
        };
        result
    }
}

/// The system calls of one transfer, the first of which may go wrong. The loop that makes them is
/// not here: it is the one of a normal build.
struct SystemCalls<'a> {
    file: &'a File,
    /// What the next call does. The calls after it work.
    action: Cell<Option<Action>>,
    failure: Cell<Option<io::Error>>,
    /// Where the file ends, if it was cut.
    end: Option<u64>,
    count: Cell<usize>,
}

impl SystemCalls<'_> {
    /// How many of `bytes` the next call may move; `Err` for how it ends without moving any.
    fn next(&self, bytes: usize, offset: u64) -> Result<usize, io::Result<usize>> {
        self.count.set(self.count.get() + 1);
        let there = match self.end {
            Some(end) => bytes.min(usize::try_from(end.saturating_sub(offset)).unwrap_or(usize::MAX)),
            None => bytes,
        };
        match self.action.take() {
            Some(Action::Fail | Action::Refuse) => {
                Err(Err(self.failure.take().unwrap_or_else(|| io::ErrorKind::Other.into())))
            }
            Some(Action::Interrupt) => Err(Err(io::ErrorKind::Interrupted.into())),
            Some(Action::Short) => Ok(there.div_ceil(2)),
            Some(Action::Zero) => Err(Ok(0)),
            Some(Action::Truncate | Action::Hole) | None if there == 0 && bytes > 0 => Err(Ok(0)),
            Some(Action::Truncate | Action::Hole) | None => Ok(there),
        }
    }
}

#[cfg(unix)]
impl std::os::unix::fs::FileExt for SystemCalls<'_> {
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        match self.next(buffer.len(), offset) {
            Ok(bytes) => std::os::unix::fs::FileExt::read_at(self.file, &mut buffer[..bytes], offset),
            Err(end) => end,
        }
    }

    fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<usize> {
        match self.next(bytes.len(), offset) {
            Ok(count) => std::os::unix::fs::FileExt::write_at(self.file, &bytes[..count], offset),
            Err(end) => end,
        }
    }
}

#[cfg(windows)]
impl std::os::windows::fs::FileExt for SystemCalls<'_> {
    fn seek_read(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        match self.next(buffer.len(), offset) {
            Ok(bytes) => std::os::windows::fs::FileExt::seek_read(self.file, &mut buffer[..bytes], offset),
            Err(end) => end,
        }
    }

    fn seek_write(&self, bytes: &[u8], offset: u64) -> io::Result<usize> {
        match self.next(bytes.len(), offset) {
            Ok(count) => std::os::windows::fs::FileExt::seek_write(self.file, &bytes[..count], offset),
            Err(end) => end,
        }
    }
}
