//! Row-oriented set operations (`UNION`, `INTERSECT`, `EXCEPT`) and `DISTINCT`.

use super::{Record, RecordStream};
use crate::common::types::{Value, VariableName};
use crate::execution::types::StreamResult;

type RowRightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn RecordStream>>>;

pub(crate) struct UnionStream {
    left: Box<dyn RecordStream>,
    right_factory: Option<RowRightStreamFactory>,
    right: Option<Box<dyn RecordStream>>,
    left_exhausted: bool,
}

impl UnionStream {
    pub(crate) fn new_lazy(left: Box<dyn RecordStream>, make_right: RowRightStreamFactory) -> Self {
        UnionStream {
            left,
            right_factory: Some(make_right),
            right: None,
            left_exhausted: false,
        }
    }
}

impl RecordStream for UnionStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        std::iter::once(crate::execution::plan_trace::PlanChild::Row(self.left.as_ref()))
            .chain(self.right.as_deref().map(crate::execution::plan_trace::PlanChild::Row))
            .collect()
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if !self.left_exhausted {
            if let Some(record) = self.left.next()? {
                return Ok(Some(record));
            }
            self.left.close();
            self.left_exhausted = true;
        }
        if self.right.is_none() {
            if let Some(factory) = self.right_factory.take() {
                self.right = Some(factory()?);
            } else {
                return Ok(None);
            }
        }
        self.right.as_mut().expect("right stream initialized").next()
    }

    fn close(&self) {
        self.left.close();
        if let Some(right) = &self.right {
            right.close();
        }
    }
}

pub(crate) type SetOpRightBag = std::collections::HashMap<Vec<(VariableName, Value)>, usize>;

pub(crate) fn build_setop_right_set(
    mut right: Box<dyn RecordStream>,
    memory: &crate::execution::memory::MemoryTracker,
) -> StreamResult<SetOpRightBag> {
    let mut right_set = std::collections::HashMap::new();
    while let Some(record) = right.next()? {
        let key = record.to_tuples();
        if !right_set.contains_key(&key) {
            memory.add(crate::execution::memory::estimate_record(&record).saturating_add(32))?;
        }
        *right_set.entry(key).or_insert(0) += 1;
    }
    right.close();
    Ok(right_set)
}

pub(crate) struct IntersectStream {
    left: Box<dyn RecordStream>,
    right_set: SetOpRightBag,
    all: bool,
}

impl IntersectStream {
    pub(crate) fn from_right_set(left: Box<dyn RecordStream>, right_set: SetOpRightBag, all: bool) -> Self {
        IntersectStream { left, right_set, all }
    }
}

impl RecordStream for IntersectStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.left.next()? {
            let key = record.to_tuples();
            if let Some(count) = self.right_set.get_mut(&key) {
                if *count > 0 {
                    if self.all {
                        *count -= 1;
                    } else {
                        self.right_set.remove(&key);
                    }
                    return Ok(Some(record));
                }
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct ExceptStream {
    left: Box<dyn RecordStream>,
    right_set: SetOpRightBag,
    all: bool,
}

impl ExceptStream {
    pub(crate) fn from_right_set(left: Box<dyn RecordStream>, right_set: SetOpRightBag, all: bool) -> Self {
        ExceptStream { left, right_set, all }
    }
}

impl RecordStream for ExceptStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.left.next()? {
            let key = record.to_tuples();
            if self.all {
                if let Some(count) = self.right_set.get_mut(&key) {
                    if *count > 0 {
                        *count -= 1;
                        continue;
                    }
                }
                return Ok(Some(record));
            } else if !self.right_set.contains_key(&key) {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct DistinctStream {
    source: Box<dyn RecordStream>,
    seen: std::collections::HashSet<Vec<(VariableName, Value)>>,
    memory: crate::execution::memory::MemoryTracker,
}

impl DistinctStream {
    #[cfg(test)]
    pub(crate) fn new(source: Box<dyn RecordStream>, max_memory: Option<usize>) -> Self {
        Self::new_with_memory_tracker(source, crate::execution::memory::MemoryTracker::new(max_memory))
    }

    pub(crate) fn new_with_memory_tracker(
        source: Box<dyn RecordStream>,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        DistinctStream {
            source,
            seen: std::collections::HashSet::new(),
            memory,
        }
    }
}

impl RecordStream for DistinctStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.source.next()? {
            let key = record.to_tuples();
            if self.seen.insert(key) {
                self.memory
                    .add(crate::execution::memory::estimate_record(&record).saturating_add(32))?;
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.source.close();
    }
}
