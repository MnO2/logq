//! The probe of a normal build: nothing.

use super::{Lane, Part, Place, Wait};
use crate::execution::spill::{read_exact_at_offset, write_all_at_offset};
use std::fs::File;
use std::io;

#[derive(Clone, Debug, Default)]
pub(crate) struct QueryProbe;

#[derive(Clone, Copy, Debug)]
pub(crate) struct FileProbe;

#[derive(Clone, Copy, Debug)]
pub(crate) struct ThreadProbe;

/// Stands in for the guards of a lane and of a wait, and for a charge that has begun.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Nothing;

impl QueryProbe {
    #[inline(always)]
    pub(crate) fn of_a_new_owner(&self) -> Self {
        QueryProbe
    }

    #[inline(always)]
    pub(crate) fn charge(&self, _limit: usize, _used: usize, _held: usize, _bytes: usize) -> Nothing {
        Nothing
    }

    #[inline(always)]
    pub(crate) fn passed_uncharged(&self) {}

    #[inline(always)]
    pub(crate) fn released_too_much(&self) {}

    #[inline(always)]
    pub(crate) fn merge(&self, _runs: usize, _fan_in: usize) {}

    #[inline(always)]
    pub(crate) fn enter(&self, _lane: Lane) -> Nothing {
        Nothing
    }

    #[inline(always)]
    pub(crate) fn wait(&self, _wait: Wait) -> Nothing {
        Nothing
    }

    #[inline(always)]
    pub(crate) fn thread(&self) -> ThreadProbe {
        ThreadProbe
    }

    #[inline(always)]
    pub(crate) fn make_file(&self, make: impl FnOnce() -> io::Result<File>) -> io::Result<(File, FileProbe)> {
        Ok((make()?, FileProbe))
    }
}

impl Nothing {
    #[inline(always)]
    pub(crate) fn is_refused(&self) -> bool {
        false
    }

    #[inline(always)]
    pub(crate) fn end(self, _used: usize, _is_accepted: bool) {}
}

impl FileProbe {
    #[inline(always)]
    pub(crate) fn read(&self, file: &File, offset: u64, buffer: &mut [u8], _part: Part) -> io::Result<()> {
        read_exact_at_offset(file, offset, buffer)
    }

    #[inline(always)]
    pub(crate) fn write(&self, file: &File, offset: u64, bytes: &[u8], _part: Part, _place: Place) -> io::Result<()> {
        write_all_at_offset(file, offset, bytes)
    }
}
