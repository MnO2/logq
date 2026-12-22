//! What one failed event does to the code that asked for it, without a query around it.
//!
//! Queries with faults are in `app/fault_probe.rs` and in `scripts/fault_boundary_fuzz.py`.

use super::*;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::pipeline::test_support::within_patience;
use crate::execution::spill::{PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter};
use crate::execution::types::{StreamError, StreamResult};
use std::sync::Arc;

const BUDGET: usize = 1 << 20;

fn watched(fault: Option<Fault>) -> (MemoryTracker, Arc<Recorder>) {
    let recorder = Recorder::new(fault);
    (MemoryTracker::watched(BUDGET, &recorder), recorder)
}

/// Bytes that LZ4 cannot make shorter, which take three flushes of the smallest size.
fn some_bytes() -> Vec<u8> {
    let mut state = 1u32;
    let next = move || {
        state = state.wrapping_mul(48_271) % 0x7fff_ffff;
        (state >> 8) as u8
    };
    std::iter::repeat_with(next).take(11_000).collect()
}

/// Write bytes to a temporary file and read them back.
fn there_and_back(memory: &MemoryTracker) -> StreamResult<Vec<u8>> {
    let mut writer = SpillBlockWriter::create(memory, 4096)?;
    for piece in some_bytes().chunks(1_000) {
        writer.buf().extend_from_slice(piece);
        writer.maybe_flush()?;
    }
    let segment = writer.finish()?.expect("there are bytes");
    let mut bytes = vec![0; 11_000];
    SpillBlockReader::open(segment)
        .fill(&mut bytes)
        .map_err(crate::execution::spill::spill_io_error)?;
    Ok(bytes)
}

fn count(events: &[Event], kind: Kind) -> usize {
    events.iter().filter(|event| event.kind == kind).count()
}

/// Whether the same was done here, however many system calls it took.
fn is_like(event: &Event, other: &Event) -> bool {
    let what = |event: &Event| {
        let mut what = event.what.clone();
        if let What::Transfer { calls, .. } = &mut what {
            *calls = 0;
        }
        what
    };
    (event.kind, event.nth, &event.end) == (other.kind, other.nth, &other.end) && what(event) == what(other)
}

/// The events that were made to fail.
fn hit(events: &[Event]) -> Vec<&Event> {
    events.iter().filter(|event| event.injected.is_some()).collect()
}

fn calls(event: &Event) -> usize {
    match event.what {
        What::Transfer { calls, .. } => calls,
        _ => panic!("{event:?} is no transfer"),
    }
}

#[test]
fn a_clean_run_notes_each_transfer_and_gives_the_file_back() {
    let (memory, recorder) = watched(None);
    assert_eq!(there_and_back(&memory).unwrap(), some_bytes());
    let events = recorder.events();
    // Three flushes, each with a header and a payload.
    assert_eq!(count(&events, Kind::Create), 1);
    assert_eq!((count(&events, Kind::Write), count(&events, Kind::Read)), (6, 6));
    assert!(
        events
            .iter()
            .all(|event| event.end == End::Done && event.injected.is_none())
    );
    assert_eq!(recorder.files(), Tally { begun: 1, ended: 1 });
}

#[test]
fn a_short_or_an_interrupted_transfer_goes_on_where_it_stopped() {
    let (memory, clean) = watched(None);
    there_and_back(&memory).unwrap();
    let clean = clean.events();
    for kind in [Kind::Write, Kind::Read] {
        for action in [Action::Short, Action::Interrupt] {
            for nth in 1..=count(&clean, kind) {
                let (memory, recorder) = watched(Some(Fault::new(kind, nth, action)));
                assert_eq!(
                    there_and_back(&memory).unwrap(),
                    some_bytes(),
                    "{kind:?} {action:?} {nth}"
                );
                let events = recorder.events();
                let hit = hit(&events);
                assert_eq!(hit.len(), 1, "{kind:?} {action:?} {nth}");
                assert_eq!((hit[0].kind, hit[0].nth, calls(hit[0])), (kind, nth, 2));
                assert!(events.len() == clean.len() && events.iter().zip(&clean).all(|(a, b)| is_like(a, b)));
            }
        }
    }
}

#[test]
fn a_transfer_that_cannot_go_on_is_an_error_and_ends_the_work() {
    let (memory, clean) = watched(None);
    there_and_back(&memory).unwrap();
    let clean = clean.events();
    let faults = [
        (Kind::Create, Action::Fail, "injected create failure"),
        (Kind::Write, Action::Fail, "injected write failure"),
        (Kind::Write, Action::Zero, "failed to write whole buffer"),
        (Kind::Read, Action::Fail, "injected read failure"),
        (Kind::Read, Action::Zero, "failed to fill whole buffer"),
        (Kind::Read, Action::Truncate, "failed to fill whole buffer"),
        (Kind::Read, Action::Hole, "corrupt spill data"),
    ];
    for (kind, action, expected) in faults {
        for nth in 1..=count(&clean, kind) {
            let (memory, recorder) = watched(Some(Fault::new(kind, nth, action)));
            let error = there_and_back(&memory).unwrap_err().to_string();
            let expected = match action {
                Action::Fail => format!("temporary spill file: {expected} {nth}"),
                _ => format!("temporary spill file: {expected}"),
            };
            // The call that looks into a hole works. Whoever reads the bytes finds out.
            let is_silent = action == Action::Hole;
            assert!(
                error == expected || is_silent && error.starts_with(&expected),
                "{error}"
            );
            let events = recorder.events();
            let last = events.last().unwrap();
            assert_eq!((last.kind, last.nth, last.injected), (kind, nth, Some(action)));
            assert_eq!(matches!(&last.end, End::Failed(_)), !is_silent);
            // Only the first call was made to fail, and none came after it.
            match action {
                Action::Fail if kind == Kind::Create => {}
                Action::Truncate => assert!(calls(last) <= 2),
                _ => assert_eq!(calls(last), 1),
            }
            let files = recorder.files();
            assert_eq!(files.begun, files.ended, "{kind:?} {action:?} {nth}");
        }
    }
}

#[test]
fn a_file_that_was_cut_stays_short_and_others_do_not() {
    let (memory, recorder) = watched(Some(Fault::new(Kind::Read, 1, Action::Truncate)));
    let write = || {
        let mut writer = SpillBlockWriter::create(&memory, 4096).unwrap();
        writer.buf().extend_from_slice(&some_bytes());
        writer.finish().unwrap().unwrap()
    };
    let (cut, whole) = (write(), write());
    let read = |segment: &_| SpillBlockReader::open(Clone::clone(segment)).fill(&mut [0; 11_000]);
    for _ in 0..2 {
        assert_eq!(read(&cut).unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        read(&whole).unwrap();
    }
    assert_eq!(hit(&recorder.events()).len(), 1);
}

#[test]
fn a_fault_after_the_last_event_changes_nothing() {
    let (memory, clean) = watched(None);
    there_and_back(&memory).unwrap();
    let clean = clean.events();
    for (kind, action) in [
        (Kind::Create, Action::Fail),
        (Kind::Write, Action::Short),
        (Kind::Write, Action::Fail),
        (Kind::Read, Action::Truncate),
        (Kind::Reserve, Action::Refuse),
    ] {
        let (memory, recorder) = watched(Some(Fault::new(kind, count(&clean, kind) + 1, action)));
        assert_eq!(there_and_back(&memory).unwrap(), some_bytes());
        assert_eq!(recorder.events(), clean);
    }
}

#[test]
fn a_fault_can_be_aimed_at_the_bytes_of_one_partition() {
    let write = |memory: &MemoryTracker| -> StreamResult<()> {
        let mut writer = PartitionedSpillWriter::create(memory, 3, 4096)?;
        for part in [2, 0, 1, 0] {
            writer.buf(part).extend_from_slice(&some_bytes()[..100]);
            writer.flush_part(part)?;
        }
        writer.finish().map(drop)
    };
    let fault = Fault {
        place: Some(Place::Partition(0)),
        part: Some(Part::Payload),
        ..Fault::new(Kind::Write, 2, Action::Fail)
    };
    let (memory, recorder) = watched(Some(fault));
    // The last of four flushes, so the eighth write.
    assert_eq!(
        write(&memory).unwrap_err().to_string(),
        "temporary spill file: injected write failure 8"
    );
    let events = recorder.events();
    assert_eq!(hit(&events).len(), 1);
    assert!(matches!(
        events.last().unwrap().what,
        What::Transfer {
            part: Part::Payload,
            place: Place::Partition(0),
            ..
        }
    ));
}

#[test]
fn queries_that_run_at_the_same_time_do_not_see_each_other() {
    let threads: Vec<_> = (1..=6)
        .map(|nth| {
            std::thread::spawn(move || {
                let (memory, recorder) = watched(Some(Fault::new(Kind::Write, nth, Action::Fail)));
                // The error arises on a thread that is not the one that started the query.
                let error = std::thread::scope(|scope| {
                    scope
                        .spawn(|| there_and_back(&memory).unwrap_err().to_string())
                        .join()
                        .unwrap()
                });
                assert_eq!(error, format!("temporary spill file: injected write failure {nth}"));
                assert_eq!(count(&recorder.events(), Kind::Write), nth);
            })
        })
        .collect();
    threads.into_iter().for_each(|thread| thread.join().unwrap());
}

/// The charges of the events: before, asked for, and how it ended.
fn charges(recorder: &Recorder) -> Vec<(usize, usize, End)> {
    let charges = recorder.events().into_iter().map(|event| {
        let charge = event.charge().unwrap();
        assert_eq!(charge.limit, BUDGET);
        (charge.used, charge.bytes, event.end)
    });
    charges.collect()
}

#[test]
fn a_charge_fits_up_to_the_last_byte() {
    for (missing, end) in [(1, End::Refused), (0, End::Done)] {
        let (memory, recorder) = watched(None);
        memory.add(1_000 + missing).unwrap();
        assert_eq!(memory.add(BUDGET - 1_000).is_ok(), end == End::Done);
        assert_eq!(
            charges(&recorder),
            [(0, 1_000 + missing, End::Done), (1_000 + missing, BUDGET - 1_000, end)]
        );
    }
}

#[test]
fn an_injected_refusal_leaves_every_charge_as_it_was() {
    let refuse_second = || watched(Some(Fault::new(Kind::Reserve, 2, Action::Refuse)));
    let is_refused = |result: StreamResult<()>| matches!(result, Err(StreamError::MemoryBudgetExceeded));

    let (memory, recorder) = refuse_second();
    memory.add(100).unwrap();
    assert!(is_refused(memory.add(1)));
    assert_eq!(memory.used(), 100);
    memory.add(1).unwrap();
    assert_eq!(
        charges(&recorder),
        [(0, 100, End::Done), (100, 1, End::Refused), (100, 1, End::Done)]
    );

    let (memory, recorder) = refuse_second();
    memory.add(100).unwrap();
    assert!(is_refused(memory.replace(100, 150)));
    assert_eq!((memory.used(), hit(&recorder.events()).len()), (100, 1));

    let (memory, recorder) = refuse_second();
    let mut reservation = MemoryReservation::new(memory.clone());
    reservation.resize(100).unwrap();
    assert!(is_refused(reservation.resize(150)));
    assert_eq!((reservation.bytes(), memory.used()), (100, 100));
    reservation.resize(150).unwrap();
    drop(reservation);
    assert_eq!((memory.used(), hit(&recorder.events()).len()), (0, 1));
    assert_eq!(recorder.released_too_much(), 0);
}

#[test]
fn a_refused_chunk_of_headroom_is_asked_for_again_as_what_is_needed() {
    let (memory, recorder) = watched(Some(Fault::new(Kind::Reserve, 1, Action::Refuse)));
    let mut reservation = MemoryReservation::new(memory.clone());
    reservation.add_buffered(10).unwrap();
    assert_eq!((reservation.bytes(), memory.used()), (10, 10));
    assert_eq!(
        charges(&recorder),
        [(0, BUDGET / 256, End::Refused), (0, 10, End::Done)]
    );
}

/// Giving back is no event, so there is nothing to refuse: the refusal meets the third charge.
#[test]
fn memory_is_given_back_whatever_is_refused() {
    let (memory, recorder) = watched(Some(Fault::new(Kind::Reserve, 3, Action::Refuse)));
    let mut first = MemoryReservation::new(memory.clone());
    let mut second = MemoryReservation::new(memory.clone());
    first.add_buffered(100).unwrap();
    second.resize(500).unwrap();
    first.flush_headroom();
    assert_eq!(memory.used(), 600);
    second.resize(400).unwrap();
    memory.replace(100, 50).unwrap();
    memory.replace(50, 100).unwrap_err();
    assert_eq!(memory.used(), 450);
    memory.replace(50, 100).unwrap();
    first.absorb(second);
    first.resize(10).unwrap();
    assert_eq!(memory.used(), 10);
    drop(first);
    assert_eq!((memory.used(), recorder.released_too_much()), (0, 0));
    assert_eq!(charges(&recorder).len(), 4, "only what was added is an event");
    // More than there is, which the tracker takes as all of it.
    memory.add(5).unwrap();
    memory.release(6);
    assert_eq!((memory.used(), recorder.released_too_much()), (0, 1));
}

#[test]
fn a_release_ends_the_wait_of_whoever_was_refused() {
    within_patience(|| {
        let (memory, recorder) = watched(Some(Fault::new(Kind::Reserve, 2, Action::Refuse)));
        let mut held = MemoryReservation::new(memory.clone());
        held.resize(1).unwrap();
        let waiter = {
            let memory = memory.clone();
            std::thread::spawn(move || {
                let mut reservation = MemoryReservation::new(memory.clone());
                memory.wait_until(|| reservation.resize(10).is_ok());
            })
        };
        while memory.holders_and_waiters().1 == 0 {
            std::thread::yield_now();
        }
        drop(held);
        waiter.join().unwrap();
        assert_eq!((memory.used(), memory.holders_and_waiters().1), (0, 0));
        assert_eq!(charges(&recorder).len(), 3);
        let waits = recorder.waits()[&Wait::Memory];
        assert!(waits.begun == waits.ended && waits.begun >= 1);
    });
}

#[test]
fn a_file_is_open_until_its_last_segment_is_gone() {
    let (memory, recorder) = watched(None);
    let mut writer = PartitionedSpillWriter::create(&memory, 2, 4096).unwrap();
    for part in 0..2 {
        writer.buf(part).push(1);
    }
    let mut segments = writer.finish().unwrap();
    let open = |recorder: &Recorder| recorder.files().begun - recorder.files().ended;
    segments.pop();
    assert_eq!(open(&recorder), 1);
    let reader = SpillBlockReader::open(segments.pop().unwrap().unwrap());
    assert_eq!(open(&recorder), 1);
    drop(reader);
    assert_eq!(open(&recorder), 0);
}

#[test]
fn a_charge_names_the_function_that_asked() {
    let (memory, recorder) = watched(None);
    memory.add(1).unwrap();
    let events = recorder.events();
    let site = events[0].charge().unwrap().site;
    // This file is not one of the engine, so there is no function to look up.
    assert!(site.name().starts_with("probe/tests.rs:"), "{}", site.name());
}

#[test]
fn a_charge_says_what_its_reservation_held() {
    let (memory, recorder) = watched(None);
    let mut first = MemoryReservation::new(memory.clone());
    let mut second = MemoryReservation::new(memory.clone());
    first.add(30).unwrap();
    second.add(5).unwrap();
    first.add_buffered(7).unwrap();
    first.resize(0).unwrap();
    first.add(1).unwrap();
    memory.add(2).unwrap();
    let seen = recorder.events();
    let seen = seen.iter().map(|event| event.charge().unwrap());
    let seen: Vec<_> = seen.map(|charge| (charge.owner, charge.held, charge.bytes)).collect();
    // With this budget the 7 bytes are taken from a chunk, and the chunk is what is charged.
    let chunk = BUDGET / 256;
    assert_eq!(seen, [(1, 0, 30), (2, 0, 5), (1, 30, chunk), (1, 0, 1), (0, 0, 2)]);
}
