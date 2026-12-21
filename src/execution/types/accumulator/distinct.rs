//! Deduplication sets for `COUNT(DISTINCT)` (flat string arena, integer table, generic keys)
//! with parallel radix-partitioned merge.

use crate::common;
use crate::common::types::Value;

/// Canonical deduplication key matching `group_key::encode_value` and `Logq.gkey`:
/// integral floats (including `-0.0` and `0.0`) share `Int(i64)` with exact integers,
/// non-integral floats use canonical NaN bits, and complex types use `group_key` bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DistinctKey {
    Int(i64),
    Float(u64),
    Bool(bool),
    Str(Box<str>),
    Bytes(Box<[u8]>),
}

impl DistinctKey {
    fn from_value(val: &Value) -> Self {
        match val {
            Value::Int(i) => Self::Int(*i),
            Value::Float(f) => match common::types::f64_to_exact_i64(f.0) {
                Some(i) => Self::Int(i),
                None => Self::Float(common::types::canonical_f64_bits(f.0)),
            },
            Value::Boolean(b) => Self::Bool(*b),
            Value::String(s) => Self::Str(s.as_str().into()),
            _ => {
                let mut buf = Vec::new();
                crate::execution::group_key::encode_value(val, &mut buf);
                Self::Bytes(buf.into_boxed_slice())
            }
        }
    }

    fn extra_bytes(&self) -> usize {
        match self {
            Self::Str(s) => s.len(),
            Self::Bytes(b) => b.len(),
            Self::Int(_) | Self::Float(_) | Self::Bool(_) => 0,
        }
    }
}

const DISTINCT_LOW_HALF: u64 = 0xffff_ffff;

/// One process-wide seeded hasher for distinct string/generic sets so worker-local sets share
/// identical key hashes and can be radix-partitioned without re-hashing.
#[inline]
pub(super) fn distinct_hasher() -> &'static hashbrown::DefaultHashBuilder {
    use std::sync::OnceLock;
    static HASHER: OnceLock<hashbrown::DefaultHashBuilder> = OnceLock::new();
    HASHER.get_or_init(Default::default)
}

#[inline]
fn distinct_hash_bytes(bytes: &[u8]) -> u64 {
    use std::hash::BuildHasher;
    distinct_hasher().hash_one(bytes)
}

/// Fast 64-bit integer mixer (SplitMix64 finalizer): uniform across both low bits (for
/// hash-table partitioning) and high bits (for hashbrown control tags).
#[inline]
pub(crate) fn distinct_mix_i64(k: i64) -> u64 {
    let mut x = k as u64;
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn distinct_table_hash(hash: u64) -> u64 {
    (hash & !DISTINCT_LOW_HALF) | (hash >> 32)
}

#[inline]
pub(super) fn distinct_partition_of(hash: u64, partitions: usize) -> usize {
    (((hash & DISTINCT_LOW_HALF) * partitions as u64) >> 32) as usize
}

/// Flat byte-arena deduplication set for strings inside `COUNT(DISTINCT)`.
///
/// Eliminates per-string `Box<str>` heap allocations, hashes each string once on insertion,
/// and retains each unique string's 64-bit hash so table resizes and parallel radix-partitioned
/// merges never re-hash or scan string bytes unless 32 bits of the hash match.
#[derive(Debug, Clone)]
pub(crate) struct StrDistinctSet {
    arena: Vec<u8>,
    /// `offsets.len() == hashes.len() + 1`, starting at `0`. String `i` is
    /// `&arena[offsets[i]..offsets[i + 1]]`.
    offsets: Vec<u32>,
    hashes: Vec<u64>,
    /// Each slot stores `(hash & !DISTINCT_LOW_HALF) | (index as u64)`.
    table: hashbrown::HashTable<u64>,
}

impl StrDistinctSet {
    fn new() -> Self {
        Self {
            arena: Vec::new(),
            offsets: vec![0],
            hashes: Vec::new(),
            table: hashbrown::HashTable::new(),
        }
    }

    fn with_capacity(n: usize) -> Self {
        let mut offsets = Vec::with_capacity(n.saturating_add(1));
        offsets.push(0);
        Self {
            arena: Vec::new(),
            offsets,
            hashes: Vec::with_capacity(n),
            table: hashbrown::HashTable::with_capacity(n),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.hashes.len()
    }

    #[inline]
    fn bytes_at(&self, index: usize) -> &[u8] {
        let start = self.offsets[index] as usize;
        let end = self.offsets[index + 1] as usize;
        &self.arena[start..end]
    }

    /// Insert `bytes` with precomputed `hash`. Returns `Ok(true)` if newly inserted, `Ok(false)`
    /// if already present, or `Err(())` if appending would overflow `u32` offsets/indices.
    #[inline]
    fn insert_with_hash(&mut self, bytes: &[u8], hash: u64) -> Result<bool, ()> {
        let hi = hash & !DISTINCT_LOW_HALF;
        let th = distinct_table_hash(hash);
        let arena = &self.arena;
        let offsets = &self.offsets;
        if self
            .table
            .find(th, |&slot| {
                if (slot & !DISTINCT_LOW_HALF) != hi {
                    return false;
                }
                let idx = (slot & DISTINCT_LOW_HALF) as usize;
                &arena[offsets[idx] as usize..offsets[idx + 1] as usize] == bytes
            })
            .is_some()
        {
            return Ok(false);
        }
        let idx = self.hashes.len();
        let Some(new_end) = self.arena.len().checked_add(bytes.len()) else {
            return Err(());
        };
        if idx >= u32::MAX as usize || new_end > u32::MAX as usize {
            return Err(());
        }
        self.arena.extend_from_slice(bytes);
        self.offsets.push(new_end as u32);
        self.hashes.push(hash);
        let slot = hi | (idx as u64);
        self.table.insert_unique(th, slot, |&s| distinct_table_hash(s));
        Ok(true)
    }

    #[inline]
    fn insert_str(&mut self, s: &str) -> Result<bool, ()> {
        let bytes = s.as_bytes();
        let hash = distinct_hash_bytes(bytes);
        self.insert_with_hash(bytes, hash)
    }

    #[inline]
    fn estimated_bytes(&self) -> usize {
        use std::mem::size_of;
        self.arena.capacity()
            + self.offsets.capacity() * size_of::<u32>()
            + self.hashes.capacity() * size_of::<u64>()
            + self.table.capacity() * (size_of::<u64>() + 1)
    }

    fn iter_bytes(&self) -> impl Iterator<Item = &[u8]> {
        (0..self.len()).map(|i| self.bytes_at(i))
    }
}

/// Fast `i64` deduplication set using 1-cycle multiplicative hashing.
#[derive(Debug, Clone)]
pub(crate) struct IntDistinctSet {
    table: hashbrown::HashTable<i64>,
}

impl IntDistinctSet {
    fn new() -> Self {
        Self {
            table: hashbrown::HashTable::new(),
        }
    }

    fn with_capacity(n: usize) -> Self {
        Self {
            table: hashbrown::HashTable::with_capacity(n),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.table.len()
    }

    #[inline]
    fn insert(&mut self, k: i64) -> bool {
        let h = distinct_mix_i64(k);
        if self.table.find(h, |&x| x == k).is_some() {
            return false;
        }
        self.table.insert_unique(h, k, |&x| distinct_mix_i64(x));
        true
    }

    #[inline]
    fn estimated_bytes(&self) -> usize {
        self.table.capacity() * (std::mem::size_of::<i64>() + 1)
    }

    fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        self.table.iter().copied()
    }
}

#[derive(Debug, Clone)]
enum DistinctKeySetInner {
    Empty,
    Int(IntDistinctSet),
    Str(StrDistinctSet),
    Generic(hashbrown::HashSet<DistinctKey>),
    /// Finalized exact distinct count produced by parallel radix-partitioned merge
    /// (`countDistinct_partitioned_merge` in `lean/Logq/Aggregate.lean`).
    Counted(u64),
}

/// Exact deduplication set for `COUNT(DISTINCT expr)` (`Acc.countDistinct` in
/// `lean/Logq/Aggregate.lean`). Homogeneous integer and string columns stay in
/// specialized `IntDistinctSet` / flat-arena `StrDistinctSet` (zero per-string heap
/// allocation, single hash on insert), promoting transparently to `Generic` on mixed types.
#[derive(Debug, Clone)]
pub(crate) struct DistinctKeySet {
    inner: DistinctKeySetInner,
    extra_bytes: usize,
}

impl DistinctKeySet {
    pub(crate) fn new() -> Self {
        Self {
            inner: DistinctKeySetInner::Empty,
            extra_bytes: 0,
        }
    }

    pub(crate) fn from_count(count: u64) -> Self {
        Self {
            inner: DistinctKeySetInner::Counted(count),
            extra_bytes: 0,
        }
    }

    fn promote_to_generic(&mut self) {
        let prev = std::mem::replace(&mut self.inner, DistinctKeySetInner::Empty);
        let mut extra_bytes = 0usize;
        let set: hashbrown::HashSet<DistinctKey> = match prev {
            DistinctKeySetInner::Empty => hashbrown::HashSet::new(),
            DistinctKeySetInner::Int(s) => s.iter().map(DistinctKey::Int).collect(),
            DistinctKeySetInner::Str(s) => {
                let mut out = hashbrown::HashSet::with_capacity(s.len());
                for b in s.iter_bytes() {
                    let st: Box<str> = String::from_utf8_lossy(b).into_owned().into_boxed_str();
                    extra_bytes = extra_bytes.saturating_add(st.len());
                    out.insert(DistinctKey::Str(st));
                }
                out
            }
            DistinctKeySetInner::Generic(s) => {
                extra_bytes = self.extra_bytes;
                s
            }
            DistinctKeySetInner::Counted(_) => unreachable!("Counted DistinctKeySet is finalized"),
        };
        self.extra_bytes = extra_bytes;
        self.inner = DistinctKeySetInner::Generic(set);
    }

    #[inline]
    pub(crate) fn insert_i64(&mut self, i: i64) {
        match &mut self.inner {
            DistinctKeySetInner::Empty => {
                let mut set = IntDistinctSet::new();
                set.insert(i);
                self.inner = DistinctKeySetInner::Int(set);
            }
            DistinctKeySetInner::Int(set) => {
                set.insert(i);
            }
            DistinctKeySetInner::Str(_) => {
                self.promote_to_generic();
                if let DistinctKeySetInner::Generic(set) = &mut self.inner {
                    set.insert(DistinctKey::Int(i));
                }
            }
            DistinctKeySetInner::Generic(set) => {
                set.insert(DistinctKey::Int(i));
            }
            DistinctKeySetInner::Counted(_) => unreachable!("cannot insert into finalized DistinctKeySet"),
        }
    }

    #[inline]
    pub(crate) fn insert_f64(&mut self, f: f64) {
        if let Some(i) = common::types::f64_to_exact_i64(f) {
            self.insert_i64(i);
            return;
        }
        let bits = common::types::canonical_f64_bits(f);
        if !matches!(self.inner, DistinctKeySetInner::Generic(_)) {
            self.promote_to_generic();
        }
        if let DistinctKeySetInner::Generic(set) = &mut self.inner {
            set.insert(DistinctKey::Float(bits));
        }
    }

    #[inline]
    pub(crate) fn insert_str(&mut self, s: &str) {
        match &mut self.inner {
            DistinctKeySetInner::Empty => {
                let mut set = StrDistinctSet::new();
                if set.insert_str(s).is_ok() {
                    self.inner = DistinctKeySetInner::Str(set);
                } else {
                    self.insert_generic(DistinctKey::Str(s.into()));
                }
            }
            DistinctKeySetInner::Str(set) => {
                if set.insert_str(s).is_err() {
                    self.promote_to_generic();
                    self.insert_generic(DistinctKey::Str(s.into()));
                }
            }
            DistinctKeySetInner::Int(_) => {
                self.promote_to_generic();
                self.insert_generic(DistinctKey::Str(s.into()));
            }
            DistinctKeySetInner::Generic(_) => {
                self.insert_generic(DistinctKey::Str(s.into()));
            }
            DistinctKeySetInner::Counted(_) => unreachable!("cannot insert into finalized DistinctKeySet"),
        }
    }

    fn insert_generic(&mut self, key: DistinctKey) {
        if !matches!(self.inner, DistinctKeySetInner::Generic(_)) {
            self.promote_to_generic();
        }
        if let DistinctKeySetInner::Generic(set) = &mut self.inner {
            let extra = key.extra_bytes();
            if set.insert(key) {
                self.extra_bytes = self.extra_bytes.saturating_add(extra);
            }
        }
    }

    pub(crate) fn insert_value(&mut self, val: &Value) {
        match val {
            Value::Int(i) => self.insert_i64(*i),
            Value::Float(f) => self.insert_f64(f.0),
            Value::String(s) => self.insert_str(s.as_str()),
            _ => self.insert_generic(DistinctKey::from_value(val)),
        }
    }

    pub(crate) fn merge_from(&mut self, other: Self) {
        if matches!(other.inner, DistinctKeySetInner::Empty) {
            return;
        }
        if matches!(self.inner, DistinctKeySetInner::Empty) {
            *self = other;
            return;
        }
        match (&mut self.inner, other.inner) {
            (DistinctKeySetInner::Int(a), DistinctKeySetInner::Int(mut b)) => {
                if b.len() > a.len() {
                    std::mem::swap(a, &mut b);
                }
                for k in b.iter() {
                    a.insert(k);
                }
            }
            (DistinctKeySetInner::Str(a), DistinctKeySetInner::Str(mut b)) => {
                if b.len() > a.len() {
                    std::mem::swap(a, &mut b);
                }
                let mut overflowed_at = None;
                for i in 0..b.len() {
                    let bytes = b.bytes_at(i);
                    let hash = b.hashes[i];
                    if a.insert_with_hash(bytes, hash).is_err() {
                        overflowed_at = Some(i);
                        break;
                    }
                }
                if let Some(start) = overflowed_at {
                    self.promote_to_generic();
                    let DistinctKeySetInner::Generic(ga) = &mut self.inner else {
                        unreachable!();
                    };
                    for i in start..b.len() {
                        let st: Box<str> = String::from_utf8_lossy(b.bytes_at(i)).into_owned().into_boxed_str();
                        let len = st.len();
                        if ga.insert(DistinctKey::Str(st)) {
                            self.extra_bytes = self.extra_bytes.saturating_add(len);
                        }
                    }
                }
            }
            (_, other_inner) => {
                self.promote_to_generic();
                let DistinctKeySetInner::Generic(a) = &mut self.inner else {
                    unreachable!();
                };
                match other_inner {
                    DistinctKeySetInner::Empty => {}
                    DistinctKeySetInner::Int(b) => {
                        for i in b.iter() {
                            a.insert(DistinctKey::Int(i));
                        }
                    }
                    DistinctKeySetInner::Str(b) => {
                        for bytes in b.iter_bytes() {
                            let st: Box<str> = String::from_utf8_lossy(bytes).into_owned().into_boxed_str();
                            let len = st.len();
                            if a.insert(DistinctKey::Str(st)) {
                                self.extra_bytes = self.extra_bytes.saturating_add(len);
                            }
                        }
                    }
                    DistinctKeySetInner::Generic(mut b) => {
                        if b.len() > a.len() {
                            std::mem::swap(a, &mut b);
                            self.extra_bytes = other.extra_bytes;
                        }
                        for key in b {
                            let extra = key.extra_bytes();
                            if a.insert(key) {
                                self.extra_bytes = self.extra_bytes.saturating_add(extra);
                            }
                        }
                    }
                    DistinctKeySetInner::Counted(_) => unreachable!("cannot merge finalized DistinctKeySet"),
                }
            }
        }
    }

    /// Visit a 64-bit hash for every key stored in this set (used for cardinality-growth sampling).
    pub(crate) fn for_each_hash(&self, mut f: impl FnMut(u64)) {
        use std::hash::BuildHasher;
        match &self.inner {
            DistinctKeySetInner::Empty | DistinctKeySetInner::Counted(_) => {}
            DistinctKeySetInner::Int(s) => {
                for k in s.iter() {
                    f(distinct_mix_i64(k));
                }
            }
            DistinctKeySetInner::Str(s) => {
                for &h in &s.hashes {
                    f(h);
                }
            }
            DistinctKeySetInner::Generic(s) => {
                let hasher = distinct_hasher();
                for k in s {
                    f(hasher.hash_one(k));
                }
            }
        }
    }

    /// Exact cardinality of the union of worker-local `sets` computed in parallel by radix
    /// partitioning (`countDistinct_partitioned_merge` in `lean/Logq/Aggregate.lean`).
    pub(crate) fn parallel_count_union(sets: Vec<Self>, threads: usize) -> u64 {
        use std::hash::BuildHasher;
        let non_empty: Vec<Self> = sets
            .into_iter()
            .filter(|s| !matches!(s.inner, DistinctKeySetInner::Empty))
            .collect();
        if non_empty.is_empty() {
            return 0;
        }
        if non_empty.len() == 1 {
            return non_empty[0].len_u64();
        }
        let workers = threads.max(1);
        if workers <= 1 {
            let mut iter = non_empty.into_iter();
            let mut acc = iter.next().unwrap();
            for s in iter {
                acc.merge_from(s);
            }
            return acc.len_u64();
        }

        let partitions = workers.saturating_mul(4).max(8);

        // Fast path 1: all non-empty worker sets are flat-arena `StrDistinctSet` (zero re-hashing).
        if non_empty.iter().all(|s| matches!(s.inner, DistinctKeySetInner::Str(_))) {
            let str_sets: Vec<StrDistinctSet> = non_empty
                .into_iter()
                .map(|s| match s.inner {
                    DistinctKeySetInner::Str(st) => st,
                    _ => unreachable!(),
                })
                .collect();
            let str_sets_ref = &str_sets;
            let per_set_indexes: Vec<(Vec<u32>, Vec<u32>)> = std::thread::scope(|scope| {
                let n_sets = str_sets_ref.len();
                let chunk_len = n_sets.div_ceil(workers);
                let mut handles = Vec::new();
                for base in (0..n_sets).step_by(chunk_len) {
                    let end = (base + chunk_len).min(n_sets);
                    handles.push(scope.spawn(move || {
                        let mut out = Vec::with_capacity(end - base);
                        for set in &str_sets_ref[base..end] {
                            let mut starts = vec![0u32; partitions + 1];
                            for &h in &set.hashes {
                                starts[distinct_partition_of(h, partitions) + 1] += 1;
                            }
                            for p in 0..partitions {
                                starts[p + 1] += starts[p];
                            }
                            let mut next = starts.clone();
                            let mut order = vec![0u32; set.hashes.len()];
                            for (idx, &h) in set.hashes.iter().enumerate() {
                                let p = distinct_partition_of(h, partitions);
                                order[next[p] as usize] = idx as u32;
                                next[p] += 1;
                            }
                            out.push((starts, order));
                        }
                        out
                    }));
                }
                let mut all = Vec::with_capacity(n_sets);
                for h in handles {
                    all.extend(h.join().expect("distinct partition index worker panicked"));
                }
                all
            });

            let idx_ref = &per_set_indexes;
            let next_part = std::sync::atomic::AtomicUsize::new(0);
            let next_ref = &next_part;
            let counts: Vec<u64> = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for _ in 0..workers.min(partitions) {
                    handles.push(scope.spawn(move || {
                        let mut local_total = 0u64;
                        let mut table: hashbrown::HashTable<(u32, u32, u32)> = hashbrown::HashTable::new();
                        loop {
                            let p = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if p >= partitions {
                                break;
                            }
                            let est: usize = idx_ref
                                .iter()
                                .map(|(starts, _)| (starts[p + 1] - starts[p]) as usize)
                                .sum();
                            table.clear();
                            if table.capacity() < est {
                                table.reserve(est - table.len(), |&(hi, _, _)| {
                                    let h = (hi as u64) << 32;
                                    h | (hi as u64)
                                });
                            }
                            for (set_idx, (starts, order)) in idx_ref.iter().enumerate() {
                                let set = &str_sets_ref[set_idx];
                                let slice = &order[starts[p] as usize..starts[p + 1] as usize];
                                for &entry_idx in slice {
                                    let h = set.hashes[entry_idx as usize];
                                    let hi = (h >> 32) as u32;
                                    let th = distinct_table_hash(h);
                                    let bytes = set.bytes_at(entry_idx as usize);
                                    let found = table
                                        .find(th, |&(ehi, esi, eei)| {
                                            ehi == hi && str_sets_ref[esi as usize].bytes_at(eei as usize) == bytes
                                        })
                                        .is_some();
                                    if !found {
                                        table.insert_unique(th, (hi, set_idx as u32, entry_idx), |&(ehi, _, _)| {
                                            let eh = (ehi as u64) << 32;
                                            eh | (ehi as u64)
                                        });
                                    }
                                }
                            }
                            local_total += table.len() as u64;
                        }
                        local_total
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().expect("distinct partition count worker panicked"))
                    .collect()
            });
            return counts.into_iter().sum();
        }

        // Fast path 2: all non-empty worker sets are `IntDistinctSet`.
        if non_empty.iter().all(|s| matches!(s.inner, DistinctKeySetInner::Int(_))) {
            let int_sets: Vec<IntDistinctSet> = non_empty
                .into_iter()
                .map(|s| match s.inner {
                    DistinctKeySetInner::Int(st) => st,
                    _ => unreachable!(),
                })
                .collect();
            let int_sets_ref = &int_sets;
            let scattered: Vec<Vec<Vec<i64>>> = std::thread::scope(|scope| {
                let n_sets = int_sets_ref.len();
                let chunk_len = n_sets.div_ceil(workers);
                let mut handles = Vec::new();
                for base in (0..n_sets).step_by(chunk_len) {
                    let end = (base + chunk_len).min(n_sets);
                    handles.push(scope.spawn(move || {
                        let mut out = Vec::with_capacity(end - base);
                        for set in &int_sets_ref[base..end] {
                            let per_p = (set.len() / partitions).max(4);
                            let mut buckets: Vec<Vec<i64>> =
                                (0..partitions).map(|_| Vec::with_capacity(per_p)).collect();
                            for k in set.iter() {
                                buckets[distinct_partition_of(distinct_mix_i64(k), partitions)].push(k);
                            }
                            out.push(buckets);
                        }
                        out
                    }));
                }
                let mut all = Vec::with_capacity(n_sets);
                for h in handles {
                    all.extend(h.join().expect("distinct int scatter worker panicked"));
                }
                all
            });
            let scat_ref = &scattered;
            let next_part = std::sync::atomic::AtomicUsize::new(0);
            let next_ref = &next_part;
            let counts: Vec<u64> = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for _ in 0..workers.min(partitions) {
                    handles.push(scope.spawn(move || {
                        let mut local_total = 0u64;
                        let mut table: hashbrown::HashTable<i64> = hashbrown::HashTable::new();
                        loop {
                            let p = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if p >= partitions {
                                break;
                            }
                            table.clear();
                            for buckets in scat_ref {
                                for &k in &buckets[p] {
                                    let h = distinct_mix_i64(k);
                                    if table.find(h, |&x| x == k).is_none() {
                                        table.insert_unique(h, k, |&x| distinct_mix_i64(x));
                                    }
                                }
                            }
                            local_total += table.len() as u64;
                        }
                        local_total
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().expect("distinct int merge worker panicked"))
                    .collect()
            });
            return counts.into_iter().sum();
        }

        // Mixed variants across workers: promote all to `Generic` and partition-merge in parallel.
        let mut generic_sets: Vec<hashbrown::HashSet<DistinctKey>> = non_empty
            .into_iter()
            .map(|mut s| {
                s.promote_to_generic();
                match s.inner {
                    DistinctKeySetInner::Generic(g) => g,
                    _ => unreachable!(),
                }
            })
            .collect();
        let hasher = distinct_hasher();
        let mut buckets: Vec<Vec<DistinctKey>> = (0..partitions).map(|_| Vec::new()).collect();
        for set in generic_sets.drain(..) {
            for key in set {
                let p = distinct_partition_of(hasher.hash_one(&key), partitions);
                buckets[p].push(key);
            }
        }
        let buckets_ref = &buckets;
        let next_part = std::sync::atomic::AtomicUsize::new(0);
        let next_ref = &next_part;
        let counts: Vec<u64> = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..workers.min(partitions) {
                handles.push(scope.spawn(move || {
                    let mut local_total = 0u64;
                    let mut seen: hashbrown::HashSet<&DistinctKey> = hashbrown::HashSet::new();
                    loop {
                        let p = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if p >= partitions {
                            break;
                        }
                        seen.clear();
                        for key in &buckets_ref[p] {
                            seen.insert(key);
                        }
                        local_total += seen.len() as u64;
                    }
                    local_total
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("distinct generic merge worker panicked"))
                .collect()
        });
        counts.into_iter().sum()
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len_u64() as usize
    }

    #[inline]
    pub(crate) fn len_u64(&self) -> u64 {
        match &self.inner {
            DistinctKeySetInner::Empty => 0,
            DistinctKeySetInner::Int(s) => s.len() as u64,
            DistinctKeySetInner::Str(s) => s.len() as u64,
            DistinctKeySetInner::Generic(s) => s.len() as u64,
            DistinctKeySetInner::Counted(c) => *c,
        }
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        use std::mem::size_of;
        let table_bytes = match &self.inner {
            DistinctKeySetInner::Empty | DistinctKeySetInner::Counted(_) => 0,
            DistinctKeySetInner::Int(s) => s.estimated_bytes(),
            DistinctKeySetInner::Str(s) => s.estimated_bytes(),
            DistinctKeySetInner::Generic(s) => s.capacity() * (size_of::<DistinctKey>() + 1),
        };
        size_of::<Self>() + table_bytes + self.extra_bytes
    }

    /// Visit each unique key encoded in the canonical `group_key::encode_value` byte format.
    pub(crate) fn for_each_canonical_bytes(&self, mut f: impl FnMut(&[u8])) {
        let mut buf = Vec::new();
        match &self.inner {
            DistinctKeySetInner::Empty | DistinctKeySetInner::Counted(_) => {}
            DistinctKeySetInner::Int(s) => {
                for i in s.iter() {
                    buf.clear();
                    crate::execution::group_key::encode_value(&Value::Int(i), &mut buf);
                    f(&buf);
                }
            }
            DistinctKeySetInner::Str(s) => {
                for bytes in s.iter_bytes() {
                    buf.clear();
                    let text = String::from_utf8_lossy(bytes);
                    crate::execution::group_key::encode_value(&Value::String(text.into_owned().into()), &mut buf);
                    f(&buf);
                }
            }
            DistinctKeySetInner::Generic(s) => {
                for key in s {
                    buf.clear();
                    match key {
                        DistinctKey::Int(i) => {
                            crate::execution::group_key::encode_value(&Value::Int(*i), &mut buf);
                        }
                        DistinctKey::Float(bits) => {
                            crate::execution::group_key::encode_value(
                                &Value::Float(ordered_float::OrderedFloat(f64::from_bits(*bits))),
                                &mut buf,
                            );
                        }
                        DistinctKey::Bool(b) => {
                            crate::execution::group_key::encode_value(&Value::Boolean(*b), &mut buf);
                        }
                        DistinctKey::Str(st) => {
                            crate::execution::group_key::encode_value(&Value::String(st.as_ref().into()), &mut buf);
                        }
                        DistinctKey::Bytes(raw) => {
                            buf.extend_from_slice(raw);
                        }
                    }
                    f(&buf);
                }
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.inner = DistinctKeySetInner::Empty;
        self.extra_bytes = 0;
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::{put_bytes, put_len};
        match &self.inner {
            DistinctKeySetInner::Empty => out.push(0),
            DistinctKeySetInner::Int(s) => {
                out.push(1);
                put_len(out, s.len());
                for i in s.iter() {
                    out.extend_from_slice(&i.to_le_bytes());
                }
            }
            DistinctKeySetInner::Str(s) => {
                out.push(2);
                put_len(out, s.len());
                for bytes in s.iter_bytes() {
                    put_bytes(out, bytes);
                }
            }
            DistinctKeySetInner::Generic(s) => {
                out.push(3);
                put_len(out, s.len());
                for key in s {
                    match key {
                        DistinctKey::Int(i) => {
                            out.push(0);
                            out.extend_from_slice(&i.to_le_bytes());
                        }
                        DistinctKey::Float(bits) => {
                            out.push(1);
                            out.extend_from_slice(&bits.to_le_bytes());
                        }
                        DistinctKey::Bool(b) => {
                            out.push(2);
                            out.push(u8::from(*b));
                        }
                        DistinctKey::Str(st) => {
                            out.push(3);
                            put_bytes(out, st.as_bytes());
                        }
                        DistinctKey::Bytes(bytes) => {
                            out.push(4);
                            put_bytes(out, bytes);
                        }
                    }
                }
            }
            DistinctKeySetInner::Counted(c) => {
                out.push(4);
                out.extend_from_slice(&c.to_le_bytes());
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        match reader.byte()? {
            0 => Ok(Self::new()),
            1 => {
                let n = reader.len()?;
                let mut set = IntDistinctSet::with_capacity(n);
                for _ in 0..n {
                    set.insert(i64::from_le_bytes(reader.fixed()?));
                }
                Ok(Self {
                    inner: DistinctKeySetInner::Int(set),
                    extra_bytes: 0,
                })
            }
            2 => {
                let n = reader.len()?;
                let mut out = Self {
                    inner: DistinctKeySetInner::Str(StrDistinctSet::with_capacity(n)),
                    extra_bytes: 0,
                };
                for _ in 0..n {
                    let s = reader.string()?;
                    out.insert_str(&s);
                }
                Ok(out)
            }
            3 => {
                let n = reader.len()?;
                let mut set = hashbrown::HashSet::with_capacity(n);
                let mut extra_bytes: usize = 0;
                for _ in 0..n {
                    let key = match reader.byte()? {
                        0 => DistinctKey::Int(i64::from_le_bytes(reader.fixed()?)),
                        1 => DistinctKey::Float(u64::from_le_bytes(reader.fixed()?)),
                        2 => DistinctKey::Bool(reader.byte()? != 0),
                        3 => DistinctKey::Str(reader.string()?.into_boxed_str()),
                        4 => DistinctKey::Bytes(reader.bytes()?.into_boxed_slice()),
                        _ => return Err(corrupt("DistinctKey tag")),
                    };
                    extra_bytes = extra_bytes.saturating_add(key.extra_bytes());
                    set.insert(key);
                }
                Ok(Self {
                    inner: DistinctKeySetInner::Generic(set),
                    extra_bytes,
                })
            }
            4 => Ok(Self::from_count(u64::from_le_bytes(reader.fixed()?))),
            _ => Err(corrupt("DistinctKeySet tag")),
        }
    }
}
