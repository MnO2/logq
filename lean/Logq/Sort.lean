/-!
# Sorting, bounded top-N, prefix sort (`src/execution/prefix_sort.rs`) and external merge sort

This module models the ordering machinery of `logq`'s `ORDER BY` execution and proves that its
three strategies agree:

* `direct_sort` — Rust's stable `slice::sort_by` with `compare_records`;
* `BoundedTopN` — a bounded max-heap of `RankedRecord`s (`try_push`, `try_push_lazy`, `finish`),
  used for `ORDER BY … LIMIT k`;
* `PrefixSortEncoder::sort` — byte-encoded key prefixes, sorted with `sort_unstable_by` and a
  comparator that falls back to `compare_records` on prefix collisions and finally to the row
  index.

It also models the external (spill-to-disk) merge sort of a full `ORDER BY` whose input exceeds
the memory budget — consecutive input chunks sorted into runs by `(key, sequence number)`, the
runs merged k ways with the lowest run index winning ties, in one or several passes — and proves
that it returns the same stable sort.

The value comparator `compare_values` is a hypothesis here (any `Lawful` comparator); its
lawfulness is proved in another module. Records are an arbitrary type `α`; a sort key is a
projection `α → β` into an arbitrary value type `β`.

Headline results:

* `Lawful.desc`, `Lawful.then`, `Lawful.lex`, `Lawful.ranked`, `compareRecords_lawful`:
  lawfulness survives `DESC`, lexicographic composition and the ordinal tie-break.
* `rankedCmp_eq_iff`, `rankedCmp_lt_or_gt`: `compare_ranked` ties only on equal ordinals.
* `stableSort_perm`, `stableSort_sorted`, `stableSort_filter_tied`: the stable sort is a sorted
  permutation that keeps every class of tied rows in input order.
* `stableSort_eq_map_ranked`, `map_fst_eq_stableSort`: stable sorting equals sorting the
  `(row, input index)` pairs by `compare_ranked`, and *every* sorted permutation of the indexed
  input projects to the stable sort (uniqueness, `eq_of_perm_of_sorted`).
* `topN_eq_take`: the bounded heap returns exactly the first `k` rows of the stable sort.
* `map_fst_stableSort_of_tie_monotone`, `topN_merge`, `topN_idem`, `topN_flatten`: running a
  bounded heap per task and merging the tasks' candidates in task order through one more
  bounded heap returns exactly the sequential run over the whole input — order-exact with
  duplicate keys, the arrival ordinal standing in for the `(task, row)` tie-break.
* `topN_worker_heaps`: one heap per worker over any share of the input, comparing by
  `(keys, position)`, and a merge of the candidates by `(keys, position)` return the same.
* `rankedCmp_lt_iff_of_lt`, `topNAcceptsLazy_eq`, `topNLazy_eq_take`: the lazy admission test
  without ordinals decides exactly as `try_push` does.
* `popMax_unique`: the list abstraction of the heap picks the same root as any correct
  max-heap.
* `phase2Cmp_eq`, `prefixSort_eq_stableSort`, `prefixSort_eq_directSort`: under the encoding
  hypotheses (H1)/(H2) the phase-2 comparator *is* `compare_ranked`, so the prefix sort returns
  the stable sort for every threshold and every correct (even unstable) sorting algorithm.
  `bytesCmp_complement` / `PrefixKey.Sound.desc`: the `DESC` byte flip preserves (H1)/(H2) on
  fixed-width slots.
* `strategies_agree`: prefix sort, `direct_sort`, eager and lazy bounded top-N all agree.
* `kWayMerge_eq_stableSort_of_sorted`, `kWayMerge_eq_stableSort`: the k-way merge of sorted runs
  with the lowest-run-index tie-break is the stable sort of the runs' concatenation, so sorting
  consecutive input chunks into runs and merging them is the stable sort of the whole input, for
  every chunking.
* `kWayMerge_pass`, `kWayMerge_multiPass`, `kWayMerge_passes`: first merging consecutive groups
  of runs into longer runs — once, or in any number of passes with any grouping (merge fan-in) —
  does not change the output.
* `sortedRun_eq_stableSort`, `externalSort_eq_stableSort`, `externalSort_passes`: the whole
  external sort, with every correct (even unstable) run sorter over `(row, sequence number)`
  entries, returns the stable sort.
* `kWayMerge_heap_unique`: the list-based selection `selectMin` pops the unique minimum of the
  `(head key, run index)` heap entries, the root of any correct min-heap.

Not modelled: the binary-heap sift procedures (abstracted by `popMax` and `selectMin`), memory
accounting and its errors, the concrete byte encodings (only (H1)/(H2) are assumed), and the
32-bit row index of phase 3 (exact here; it would wrap beyond `2^32` rows). For the external
sort, a run is the list of rows written and read back: the on-disk value codec, memory
accounting (when a chunk is cut) and I/O errors are not modelled.
-/

namespace Logq.Sort

universe u v

/-! ## Lawful comparators -/

/-- A lawful three-way comparator: reflexive, `swap`-antisymmetric, and transitive for `≤`
and for `<` followed by `≤`. `compare_values` is proved lawful in another module; here it is a
hypothesis. -/
structure Lawful {α : Type u} (cmp : α → α → Ordering) : Prop where
  refl : ∀ a, cmp a a = .eq
  swap : ∀ a b, cmp b a = (cmp a b).swap
  le_trans : ∀ a b c, cmp a b ≠ .gt → cmp b c ≠ .gt → cmp a c ≠ .gt
  lt_of_lt_of_le : ∀ a b c, cmp a b = .lt → cmp b c ≠ .gt → cmp a c = .lt

namespace Lawful

variable {α : Type u} {cmp : α → α → Ordering}

theorem gt_iff_lt (h : Lawful cmp) {a b : α} : cmp a b = .gt ↔ cmp b a = .lt := by
  rw [h.swap a b]; cases cmp a b <;> simp [Ordering.swap]

theorem ne_gt_iff (h : Lawful cmp) {a b : α} : cmp a b ≠ .gt ↔ cmp b a ≠ .lt := by
  rw [h.swap a b]; cases cmp a b <;> simp [Ordering.swap]

theorem eq_symm (h : Lawful cmp) {a b : α} (hab : cmp a b = .eq) : cmp b a = .eq := by
  rw [h.swap, hab]; rfl

theorem total (h : Lawful cmp) (a b : α) : cmp a b ≠ .gt ∨ cmp b a ≠ .gt := by
  rw [h.swap a b]; cases cmp a b <;> simp [Ordering.swap]

theorem eq_of_le_of_le (h : Lawful cmp) {a b : α} (hab : cmp a b ≠ .gt) (hba : cmp b a ≠ .gt) :
    cmp a b = .eq := by
  rw [h.swap a b] at hba; cases hc : cmp a b <;> simp_all [Ordering.swap]

theorem lt_of_le_of_lt (h : Lawful cmp) {a b c : α} (hab : cmp a b ≠ .gt) (hbc : cmp b c = .lt) :
    cmp a c = .lt := by
  have hac := h.le_trans a b c hab (by rw [hbc]; decide)
  cases hac' : cmp a c with
  | lt => rfl
  | gt => exact absurd hac' hac
  | eq =>
    exfalso
    have hca : cmp c a ≠ .gt := by rw [h.swap, hac']; decide
    have hcb := h.le_trans c a b hca hab
    apply hcb; rw [h.swap, hbc]; rfl

theorem lt_trans (h : Lawful cmp) {a b c : α} (hab : cmp a b = .lt) (hbc : cmp b c = .lt) :
    cmp a c = .lt :=
  h.lt_of_lt_of_le a b c hab (by rw [hbc]; decide)

theorem eq_trans (h : Lawful cmp) {a b c : α} (hab : cmp a b = .eq) (hbc : cmp b c = .eq) :
    cmp a c = .eq :=
  h.eq_of_le_of_le (h.le_trans a b c (by rw [hab]; decide) (by rw [hbc]; decide))
    (h.le_trans c b a (by rw [h.eq_symm hbc]; decide) (by rw [h.eq_symm hab]; decide))

/-- Pulling a lawful comparator back along a projection keeps it lawful. -/
theorem comap {β : Type v} (h : Lawful cmp) (f : β → α) : Lawful (fun a b => cmp (f a) (f b)) where
  refl a := h.refl (f a)
  swap a b := h.swap (f a) (f b)
  le_trans a b c := h.le_trans (f a) (f b) (f c)
  lt_of_lt_of_le a b c := h.lt_of_lt_of_le (f a) (f b) (f c)

/-- `DESC`: reversing a lawful comparator (`Ordering::reverse`, i.e. `Ordering.swap`) keeps it
lawful. -/
theorem desc (h : Lawful cmp) : Lawful (fun a b => (cmp a b).swap) := by
  have e : ∀ a b, (cmp a b).swap = cmp b a := fun a b => (h.swap a b).symm
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro a; rw [e]; exact h.refl a
  · intro a b; rw [e, e, h.swap b a]
  · intro a b c hab hbc; rw [e] at hab hbc ⊢; exact h.le_trans c b a hbc hab
  · intro a b c hab hbc; rw [e] at hab hbc ⊢; exact h.lt_of_le_of_lt hbc hab

theorem then_ne_gt {o₁ o₂ : Ordering} : o₁.then o₂ ≠ .gt ↔ o₁ = .lt ∨ (o₁ = .eq ∧ o₂ ≠ .gt) := by
  cases o₁ <;> cases o₂ <;> decide

/-- Lexicographic composition (`Ordering::then`) of lawful comparators is lawful. -/
theorem «then» {c₁ c₂ : α → α → Ordering} (h₁ : Lawful c₁) (h₂ : Lawful c₂) :
    Lawful (fun a b => (c₁ a b).then (c₂ a b)) where
  refl a := by rw [h₁.refl, h₂.refl]; rfl
  swap a b := by rw [h₁.swap a b, h₂.swap a b, Ordering.swap_then]
  le_trans a b c hab hbc := by
    rw [then_ne_gt] at hab hbc ⊢
    rcases hab with hab | ⟨hab, hab'⟩
    · exact .inl (h₁.lt_of_lt_of_le a b c hab (by rcases hbc with h | ⟨h, _⟩ <;> rw [h] <;> decide))
    · rcases hbc with hbc | ⟨hbc, hbc'⟩
      · exact .inl (h₁.lt_of_le_of_lt (by rw [hab]; decide) hbc)
      · exact .inr ⟨h₁.eq_trans hab hbc, h₂.le_trans a b c hab' hbc'⟩
  lt_of_lt_of_le a b c hab hbc := by
    rw [then_ne_gt] at hbc
    rw [Ordering.then_eq_lt] at hab ⊢
    rcases hab with hab | ⟨hab, hab'⟩
    · exact .inl (h₁.lt_of_lt_of_le a b c hab (by rcases hbc with h | ⟨h, _⟩ <;> rw [h] <;> decide))
    · rcases hbc with hbc | ⟨hbc, hbc'⟩
      · exact .inl (h₁.lt_of_le_of_lt (by rw [hab]; decide) hbc)
      · exact .inr ⟨h₁.eq_trans hab hbc, h₂.lt_of_lt_of_le a b c hab' hbc'⟩

/-- The constant `Equal` comparator (no sort keys) is lawful. -/
theorem const_eq : Lawful (fun (_ _ : α) => Ordering.eq) where
  refl _ := rfl
  swap _ _ := rfl
  le_trans _ _ _ _ _ := by decide
  lt_of_lt_of_le _ _ _ h _ := by cases h

/-- `usize::cmp` on ordinals is lawful. -/
theorem nat : Lawful (compare : Nat → Nat → Ordering) where
  refl a := Nat.compare_eq_eq.mpr rfl
  swap a b := (Nat.compare_swap a b).symm
  le_trans a b c hab hbc := by
    rw [Nat.compare_ne_gt] at hab hbc ⊢; omega
  lt_of_lt_of_le a b c hab hbc := by
    rw [Nat.compare_eq_lt] at hab ⊢; rw [Nat.compare_ne_gt] at hbc; omega

end Lawful

/-! ## Directions, `compare_records` and `compare_ranked` -/

/-- The SQL sort direction `crate::execution::types::Ordering` (`Asc`/`Desc`). -/
inductive Dir where
  | asc
  | desc
  deriving DecidableEq, Repr

/-- Apply a direction to an ascending comparison result (`Desc` is `.reverse()`). -/
def Dir.apply : Dir → Ordering → Ordering
  | .asc, o => o
  | .desc, o => o.swap

/-- `compare_records` over an explicit list of per-key comparators: the first non-`Equal` result
decides (`if result != Equal { return result }`), and an exhausted key list means `Equal`. -/
def lexCmp {α : Type u} : List (α → α → Ordering) → α → α → Ordering
  | [], _, _ => .eq
  | c :: cs, a, b => (c a b).then (lexCmp cs a b)

/-- One sort key of `compare_records`: read the key value (`record.get(key)`), compare with
`cmpV` (`compare_values`), then apply the direction. -/
def keyCmp {α : Type u} {β : Type v} (cmpV : β → β → Ordering) (key : α → β) (d : Dir)
    (a b : α) : Ordering :=
  d.apply (cmpV (key a) (key b))

/-- The per-key comparators of `compare_records`: key `i` uses `orderings.get(i)`, defaulting to
`Asc` when the orderings run out (`unwrap_or(Ordering::Asc)`). -/
def keyCmps {α : Type u} {β : Type v} (cmpV : β → β → Ordering) :
    List (α → β) → List Dir → List (α → α → Ordering)
  | [], _ => []
  | k :: ks, ds => keyCmp cmpV k (ds.headD .asc) :: keyCmps cmpV ks ds.tail

/-- `compare_records(a, b, sort_keys, orderings)`. -/
def compareRecords {α : Type u} {β : Type v} (cmpV : β → β → Ordering) (keys : List (α → β))
    (dirs : List Dir) : α → α → Ordering :=
  lexCmp (keyCmps cmpV keys dirs)

/-- `compare_ranked`: compare the records, then break ties by the input ordinal. The ordinal
tie-break is ascending regardless of the key directions. -/
def rankedCmp {α : Type u} (cmp : α → α → Ordering) (a b : α × Nat) : Ordering :=
  (cmp a.1 b.1).then (compare a.2 b.2)

section Comparators

variable {α : Type u} {β : Type v}

theorem lexCmp_cons (c : α → α → Ordering) (cs : List (α → α → Ordering)) :
    lexCmp (c :: cs) = fun a b => (c a b).then (lexCmp cs a b) := rfl

/-- Lexicographic composition of lawful per-key comparators is lawful. -/
theorem Lawful.lex : ∀ {cs : List (α → α → Ordering)}, (∀ c ∈ cs, Lawful c) → Lawful (lexCmp cs)
  | [], _ => Lawful.const_eq
  | c :: cs, h => by
    rw [lexCmp_cons]
    exact Lawful.then (h c List.mem_cons_self)
      (Lawful.lex fun c' hc' => h c' (List.mem_cons_of_mem _ hc'))

/-- One `ASC` or `DESC` key over a lawful value comparator is lawful. -/
theorem Lawful.keyCmp {cmpV : β → β → Ordering} (h : Lawful cmpV) (key : α → β) :
    ∀ d, Lawful (Logq.Sort.keyCmp cmpV key d)
  | .asc => h.comap key
  | .desc => (h.comap key).desc

theorem keyCmps_lawful {cmpV : β → β → Ordering} (h : Lawful cmpV) :
    ∀ (keys : List (α → β)) (dirs : List Dir), ∀ c ∈ keyCmps cmpV keys dirs, Lawful c
  | [], _, c, hc => by simp [keyCmps] at hc
  | k :: ks, ds, c, hc => by
    simp only [keyCmps, List.mem_cons] at hc
    rcases hc with rfl | hc
    · exact h.keyCmp k _
    · exact keyCmps_lawful h ks ds.tail c hc

/-- `compare_records` is lawful whenever `compare_values` is, for any keys and directions. -/
theorem compareRecords_lawful {cmpV : β → β → Ordering} (h : Lawful cmpV)
    (keys : List (α → β)) (dirs : List Dir) : Lawful (compareRecords cmpV keys dirs) :=
  Lawful.lex (keyCmps_lawful h keys dirs)

/-- `compare_ranked` is lawful whenever `compare_records` is. -/
theorem Lawful.ranked {cmp : α → α → Ordering} (h : Lawful cmp) : Lawful (rankedCmp cmp) :=
  Lawful.then (h.comap Prod.fst) (Lawful.nat.comap Prod.snd)

/-- `compare_ranked` reports `Equal` exactly when the records tie and the ordinals coincide. -/
theorem rankedCmp_eq_iff {cmp : α → α → Ordering} {a b : α × Nat} :
    rankedCmp cmp a b = .eq ↔ cmp a.1 b.1 = .eq ∧ a.2 = b.2 := by
  simp [rankedCmp, Ordering.then_eq_eq]

theorem rankedCmp_eq_ordinal {cmp : α → α → Ordering} {a b : α × Nat}
    (h : rankedCmp cmp a b = .eq) : a.2 = b.2 :=
  (rankedCmp_eq_iff.mp h).2

/-- On rows with distinct ordinals `compare_ranked` is a strict total order: it never reports a
tie, and the two directions of comparison are opposite. -/
theorem rankedCmp_lt_or_gt {cmp : α → α → Ordering} (hc : Lawful cmp) {a b : α × Nat}
    (hne : a.2 ≠ b.2) :
    (rankedCmp cmp a b = .lt ∧ rankedCmp cmp b a = .gt) ∨
      (rankedCmp cmp a b = .gt ∧ rankedCmp cmp b a = .lt) := by
  have hr := hc.ranked
  cases h : rankedCmp cmp a b with
  | lt => exact .inl ⟨rfl, hr.gt_iff_lt.mpr h⟩
  | gt => exact .inr ⟨rfl, hr.gt_iff_lt.mp h⟩
  | eq => exact absurd (rankedCmp_eq_ordinal h) hne

end Comparators

/-! ## Stable sort (`direct_sort`, `finish`) -/

section StableSort

variable {α : Type u} {β : Type v}

/-- Rust's stable `slice::sort_by(cmp)` (used by `direct_sort` and `BoundedTopN::finish`),
modelled by core's stable merge sort with `a ≤ b :↔ cmp a b != Greater`. -/
def stableSort (cmp : α → α → Ordering) (xs : List α) : List α :=
  xs.mergeSort (fun a b => cmp a b != .gt)

/-- `direct_sort`: `records.sort_by(|a, b| compare_records(a, b, sort_keys, orderings))`. -/
def directSort (cmpV : β → β → Ordering) (keys : List (α → β)) (dirs : List Dir)
    (records : List α) : List α :=
  stableSort (compareRecords cmpV keys dirs) records

theorem bne_gt_iff {o : Ordering} : (o != .gt) = true ↔ o ≠ .gt := bne_iff_ne

theorem Lawful.le_trans_bool {cmp : α → α → Ordering} (h : Lawful cmp) :
    ∀ a b c, (cmp a b != .gt) = true → (cmp b c != .gt) = true → (cmp a c != .gt) = true := by
  intro a b c hab hbc
  rw [bne_gt_iff] at *
  exact h.le_trans a b c hab hbc

theorem Lawful.total_bool {cmp : α → α → Ordering} (h : Lawful cmp) :
    ∀ a b, ((cmp a b != .gt) || (cmp b a != .gt)) = true := by
  intro a b
  rw [Bool.or_eq_true, bne_gt_iff, bne_gt_iff]
  exact h.total a b

/-- The stable sort is a permutation of its input. -/
theorem stableSort_perm (cmp : α → α → Ordering) (xs : List α) : (stableSort cmp xs).Perm xs :=
  List.mergeSort_perm xs _

theorem stableSort_length (cmp : α → α → Ordering) (xs : List α) :
    (stableSort cmp xs).length = xs.length :=
  List.length_mergeSort xs

/-- The stable sort is sorted: no element compares `Greater` than a later one. -/
theorem stableSort_sorted {cmp : α → α → Ordering} (hc : Lawful cmp) (xs : List α) :
    (stableSort cmp xs).Pairwise (fun a b => cmp a b ≠ .gt) :=
  (List.pairwise_mergeSort hc.le_trans_bool hc.total_bool xs).imp bne_gt_iff.mp

/-- Stability, sublist form: every sorted subsequence of the input survives in the output. -/
theorem stableSort_sublist {cmp : α → α → Ordering} (hc : Lawful cmp) {xs ys : List α}
    (hs : ys.Pairwise (fun a b => cmp a b ≠ .gt)) (hsub : ys.Sublist xs) :
    ys.Sublist (stableSort cmp xs) :=
  List.sublist_mergeSort hc.le_trans_bool hc.total_bool (hs.imp bne_gt_iff.mpr) hsub

/-- **Stability.** For any pivot `x`, the rows tied with `x` appear in the output in exactly
their input order. -/
theorem stableSort_filter_tied {cmp : α → α → Ordering} (hc : Lawful cmp) (x : α)
    (xs : List α) :
    (stableSort cmp xs).filter (fun y => cmp y x == .eq) =
      xs.filter (fun y => cmp y x == .eq) := by
  have hmem : ∀ y ∈ xs.filter (fun y => cmp y x == .eq), cmp y x = .eq := by
    intro y hy
    simpa using (List.mem_filter.mp hy).2
  have hs : (xs.filter (fun y => cmp y x == .eq)).Pairwise (fun a b => cmp a b ≠ .gt) :=
    (List.pairwise_of_forall (R := fun _ _ => True) (fun _ _ => trivial)).imp_of_mem
      (fun ha hb _ => by rw [hc.eq_trans (hmem _ ha) (hc.eq_symm (hmem _ hb))]; decide)
  have hsub := (stableSort_sublist hc hs List.filter_sublist).filter (fun y => cmp y x == .eq)
  rw [List.filter_eq_self.mpr (fun y hy => by simpa using hmem y hy)] at hsub
  exact (hsub.eq_of_length ((stableSort_perm cmp xs).filter _).length_eq.symm).symm

/-- Core's index tie-break `List.zipIdxLE` is exactly the `≤` of `compare_ranked`. -/
theorem rankedLe_eq_zipIdxLE {cmp : α → α → Ordering} (hc : Lawful cmp) :
    (fun a b => rankedCmp cmp a b != .gt) = List.zipIdxLE (fun a b => cmp a b != .gt) := by
  funext a b
  simp only [List.zipIdxLE, rankedCmp]
  cases h : cmp a.1 b.1 with
  | lt =>
    have h' : cmp b.1 a.1 = .gt := by rw [hc.swap, h]; rfl
    simp [h', Ordering.then]
  | eq =>
    have h' : cmp b.1 a.1 = .eq := hc.eq_symm h
    simp [h', Ordering.then]
    rw [Bool.eq_iff_iff, bne_gt_iff, Nat.compare_ne_gt, decide_eq_true_iff]
  | gt => simp [Ordering.then]

/-- **Stable sort = sort by `(key, input index)`.** The stable sort is the projection of sorting
the `(row, input index)` pairs by `compare_ranked`. -/
theorem stableSort_eq_map_ranked {cmp : α → α → Ordering} (hc : Lawful cmp) (xs : List α) :
    stableSort cmp xs = (stableSort (rankedCmp cmp) xs.zipIdx).map Prod.fst := by
  unfold stableSort
  rw [rankedLe_eq_zipIdxLE hc]
  exact List.mergeSort_zipIdx.symm

/-- **Uniqueness of sorted permutations.** Two permutations of each other that are both sorted
by a lawful comparator coincide, provided the comparator never ties two distinct elements. -/
theorem eq_of_perm_of_sorted {r : β → β → Ordering} (hr : Lawful r) {l₁ l₂ : List β}
    (hinj : ∀ a ∈ l₁, ∀ b ∈ l₂, r a b = .eq → a = b) (hp : l₁.Perm l₂)
    (h₁ : l₁.Pairwise (fun a b => r a b ≠ .gt)) (h₂ : l₂.Pairwise (fun a b => r a b ≠ .gt)) :
    l₁ = l₂ :=
  hp.eq_of_pairwise (fun a b ha hb hab hba => hinj a ha b hb (hr.eq_of_le_of_le hab hba)) h₁ h₂

/-- In an indexed list the index determines the entry. -/
theorem zipIdx_ext {xs : List α} {k : Nat} {a b : α × Nat} (ha : a ∈ xs.zipIdx k)
    (hb : b ∈ xs.zipIdx k) (h : a.2 = b.2) : a = b := by
  obtain ⟨x, i⟩ := a
  obtain ⟨y, j⟩ := b
  simp only at h
  subst h
  rw [(List.mem_zipIdx ha).2.2, (List.mem_zipIdx hb).2.2]

theorem nodup_zipIdx_snd (xs : List α) (k : Nat) : ((xs.zipIdx k).map Prod.snd).Nodup := by
  rw [List.zipIdx_map_snd]
  exact List.nodup_range'

/-- **Workhorse.** Any permutation of the indexed input that is sorted by `compare_ranked`
projects to the stable sort. So every correct sorting algorithm — stable or not — applied to
`(row, index)` pairs with the index tie-break produces `stableSort`. -/
theorem map_fst_eq_stableSort {cmp : α → α → Ordering} (hc : Lawful cmp) {xs : List α}
    {ys : List (α × Nat)} (hp : ys.Perm xs.zipIdx)
    (hs : ys.Pairwise (fun a b => rankedCmp cmp a b ≠ .gt)) :
    ys.map Prod.fst = stableSort cmp xs := by
  rw [stableSort_eq_map_ranked hc]
  congr 1
  apply eq_of_perm_of_sorted hc.ranked _ (hp.trans (stableSort_perm _ _).symm) hs
    (stableSort_sorted hc.ranked _)
  intro a ha b hb hab
  have ha' : a ∈ xs.zipIdx := hp.mem_iff.mp ha
  have hb' : b ∈ xs.zipIdx := (stableSort_perm _ _).mem_iff.mp hb
  exact zipIdx_ext ha' hb' (rankedCmp_eq_ordinal hab)

/-- **Selection under `compare_ranked`** (`select_discrete_percentile`): the element at position
`k` of any permutation of the indexed input that is sorted by `compare_ranked` — the element
`select_nth_unstable_by` places at `k` — is the stable sort's element at `k`. So selecting
`PERCENTILE_DISC`'s rank under (value, input position) returns what sorting returned, in
linear rather than `n log n` time. -/
theorem stableSort_get_eq_ranked {cmp : α → α → Ordering} (hc : Lawful cmp) {xs : List α}
    {ys : List (α × Nat)} (hp : ys.Perm xs.zipIdx)
    (hs : ys.Pairwise (fun a b => rankedCmp cmp a b ≠ .gt)) (k : Nat) :
    (ys[k]?).map Prod.fst = (stableSort cmp xs)[k]? := by
  rw [← map_fst_eq_stableSort hc hp hs, List.getElem?_map]

end StableSort

/-! ## Bounded top-N (`BoundedTopN`)

The binary max-heap `BoundedTopN::heap` is abstracted as a list whose order is irrelevant
(`finish` sorts it). Its root `heap[0]` is modelled by `popMax`, which returns a maximum under
`compare_ranked` together with the other elements: the Rust heap property (kept by `sift_up` /
`sift_down` with the lawful `compare_ranked`) makes `heap[0]` a maximum, and because retained
ordinals are distinct the maximum is unique, so the model's choice is the Rust one. The
sift procedures themselves, memory accounting and allocation are not modelled.
-/

section TopN

variable {α : Type u} {β : Type v}

/-- The heap root `heap[0]`: a maximum under `r`, split off from the remaining elements. -/
def popMax (r : β → β → Ordering) : List β → Option (β × List β)
  | [] => none
  | x :: xs =>
    match popMax r xs with
    | none => some (x, [])
    | some (m, rest) => if r x m = .gt then some (x, xs) else some (m, x :: rest)

theorem popMax_cons_ne_none (r : β → β → Ordering) (x : β) (xs : List β) :
    popMax r (x :: xs) ≠ none := by
  simp only [popMax]
  split
  · simp
  · split <;> simp

theorem popMax_eq_none {r : β → β → Ordering} {l : List β} : popMax r l = none ↔ l = [] := by
  cases l with
  | nil => simp [popMax]
  | cons x xs => simpa using popMax_cons_ne_none r x xs

/-- The root and the remaining heap elements form a permutation of the heap. -/
theorem popMax_perm {r : β → β → Ordering} :
    ∀ {l : List β} {m : β} {rest : List β}, popMax r l = some (m, rest) → l.Perm (m :: rest)
  | [], _, _, h => by simp [popMax] at h
  | x :: xs, m, rest, h => by
    simp only [popMax] at h
    split at h
    · rename_i hxs
      have hxs' : xs = [] := popMax_eq_none.mp hxs
      subst hxs'
      simp only [Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      exact List.Perm.refl _
    · rename_i m' rest' hxs
      have ih := popMax_perm hxs
      split at h
      · simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        exact List.Perm.refl _
      · simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        exact (ih.cons x).trans (List.Perm.swap _ _ _)

/-- The root is a maximum of the heap. -/
theorem popMax_max {r : β → β → Ordering} (hr : Lawful r) :
    ∀ {l : List β} {m : β} {rest : List β}, popMax r l = some (m, rest) → ∀ y ∈ l, r y m ≠ .gt
  | [], _, _, h => by simp [popMax] at h
  | x :: xs, m, rest, h => by
    simp only [popMax] at h
    split at h
    · rename_i hxs
      have hxs' : xs = [] := popMax_eq_none.mp hxs
      subst hxs'
      simp only [Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      intro y hy
      rw [List.mem_singleton.mp hy, hr.refl]
      decide
    · rename_i m' rest' hxs
      have ih := popMax_max hr hxs
      split at h
      · rename_i hgt
        simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        intro y hy
        rcases List.mem_cons.mp hy with hy | hy
        · rw [hy, hr.refl]; decide
        · rw [hr.lt_of_le_of_lt (ih y hy) (hr.gt_iff_lt.mp hgt)]; decide
      · rename_i hngt
        simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        intro y hy
        rcases List.mem_cons.mp hy with hy | hy
        · rw [hy]; exact hngt
        · exact ih y hy

/-- In a list of ranked rows with distinct ordinals, the ordinal determines the row. -/
theorem eq_of_mem_of_snd_eq : ∀ {l : List (α × Nat)}, (l.map Prod.snd).Nodup →
    ∀ {a b : α × Nat}, a ∈ l → b ∈ l → a.2 = b.2 → a = b
  | [], _, _, _, ha, _, _ => absurd ha List.not_mem_nil
  | x :: l, hnd, a, b, ha, hb, h => by
    rw [List.map_cons, List.nodup_cons] at hnd
    rcases List.mem_cons.mp ha with ha | ha <;> rcases List.mem_cons.mp hb with hb | hb
    · rw [ha, hb]
    · exfalso
      apply hnd.1
      rw [← ha, h]
      exact List.mem_map_of_mem hb
    · exfalso
      apply hnd.1
      rw [← hb, ← h]
      exact List.mem_map_of_mem ha
    · exact eq_of_mem_of_snd_eq hnd.2 ha hb h

/-- **The heap abstraction is faithful.** With distinct ordinals the maximum under
`compare_ranked` is unique: any retained row that no other retained row exceeds — such as the
root `heap[0]` of a correct max-heap — is the row `popMax` returns. -/
theorem popMax_unique {cmp : α → α → Ordering} (hc : Lawful cmp) {heap : List (α × Nat)}
    (hnd : (heap.map Prod.snd).Nodup) {w : α × Nat} {rest : List (α × Nat)}
    (hpm : popMax (rankedCmp cmp) heap = some (w, rest)) {m : α × Nat} (hm : m ∈ heap)
    (hmax : ∀ y ∈ heap, rankedCmp cmp y m ≠ .gt) : m = w := by
  have hw : w ∈ heap := (popMax_perm hpm).mem_iff.mpr List.mem_cons_self
  have heq := hc.ranked.eq_of_le_of_le (popMax_max hc.ranked hpm m hm) (hmax w hw)
  exact eq_of_mem_of_snd_eq hnd hm hw (rankedCmp_eq_ordinal heq)

/-- `BoundedTopN::try_push` on the abstract heap, for a row `x` already tagged with its ordinal:
with capacity `0` nothing is kept; below capacity the row is inserted; otherwise it replaces the
root (the worst retained row) iff it compares `Less` to it under `compare_ranked`. -/
def topNPush (cmp : α → α → Ordering) (k : Nat) (heap : List (α × Nat)) (x : α × Nat) :
    List (α × Nat) :=
  if k = 0 then heap
  else if heap.length < k then x :: heap
  else
    match popMax (rankedCmp cmp) heap with
    | none => heap
    | some (w, rest) => if rankedCmp cmp x w = .lt then x :: rest else heap

/-- `BoundedTopN::finish`: sort the retained rows by `compare_ranked`, drop the ordinals. -/
def topNFinish (cmp : α → α → Ordering) (heap : List (α × Nat)) : List α :=
  (stableSort (rankedCmp cmp) heap).map Prod.fst

/-- A complete `BoundedTopN` run with capacity `k`: row `i` of the input gets ordinal `i`
(`next_ordinal`), rows are pushed in input order, then `finish`. -/
def topN (cmp : α → α → Ordering) (k : Nat) (xs : List α) : List α :=
  topNFinish cmp (xs.zipIdx.foldl (topNPush cmp k) [])

/-- Invariant of a top-`k` run after the rows `seen`: the heap and the rows dropped so far
partition `seen`, the heap holds `min k |seen|` rows, and every retained row is strictly better
than every dropped row. -/
def TopNInv (cmp : α → α → Ordering) (k : Nat) (seen heap : List (α × Nat)) : Prop :=
  ∃ dropped : List (α × Nat), (heap ++ dropped).Perm seen ∧ heap.length = min k seen.length ∧
    ∀ a ∈ heap, ∀ b ∈ dropped, rankedCmp cmp a b = .lt

theorem topNInv_nil (cmp : α → α → Ordering) (k : Nat) : TopNInv cmp k [] [] :=
  ⟨[], List.Perm.refl _, by simp, by simp⟩

/-- One `try_push` preserves the invariant, for a row whose ordinal is new. -/
theorem topNPush_inv {cmp : α → α → Ordering} (hc : Lawful cmp) {k : Nat}
    {seen heap : List (α × Nat)} {x : α × Nat} (hnd : (seen.map Prod.snd).Nodup)
    (hx : x.2 ∉ seen.map Prod.snd) (h : TopNInv cmp k seen heap) :
    TopNInv cmp k (seen ++ [x]) (topNPush cmp k heap x) := by
  obtain ⟨dropped, hp, hlen, hcross⟩ := h
  have hr := hc.ranked
  have hplen := hp.length_eq
  rw [List.length_append] at hplen
  have hsub : ∀ y ∈ heap, y ∈ seen := fun y hy => hp.mem_iff.mp (List.mem_append_left _ hy)
  have hndh : (heap.map Prod.snd).Nodup := by
    have := (hp.map Prod.snd).nodup_iff.mpr hnd
    rw [List.map_append, List.nodup_append] at this
    exact this.1
  unfold topNPush
  by_cases hk : k = 0
  · subst hk
    rw [ite_eq_left rfl]
    rw [Nat.zero_min, List.length_eq_zero_iff] at hlen
    subst hlen
    refine ⟨dropped ++ [x], ?_, by simp, by simp⟩
    exact hp.append_right [x]
  · rw [ite_eq_right hk]
    by_cases hl : heap.length < k
    · rw [ite_eq_left hl]
      have hd : dropped = [] := List.length_eq_zero_iff.mp (by omega)
      subst hd
      refine ⟨[], ?_, ?_, by simp⟩
      · rw [List.append_nil] at hp ⊢
        exact (hp.cons x).trans (List.perm_append_singleton x seen).symm
      · simp only [List.length_cons, List.length_append]
        omega
    · rw [ite_eq_right hl]
      have hlk : heap.length = k := by omega
      cases hpm : popMax (rankedCmp cmp) heap with
      | none =>
        exfalso
        rw [popMax_eq_none.mp hpm] at hlk
        simp at hlk
        omega
      | some wr =>
        obtain ⟨w, rest⟩ := wr
        have hperm := popMax_perm hpm
        have hmax := popMax_max hr hpm
        have hw : w ∈ heap := hperm.mem_iff.mpr List.mem_cons_self
        have hxw : x.2 ≠ w.2 := fun e => hx (e ▸ List.mem_map_of_mem (hsub w hw))
        have hrestlen := hperm.length_eq
        rw [List.length_cons] at hrestlen
        simp only
        by_cases hlt : rankedCmp cmp x w = .lt
        · rw [ite_eq_left hlt]
          refine ⟨w :: dropped, ?_, ?_, ?_⟩
          · have h1 : (rest ++ w :: dropped).Perm seen :=
              List.perm_middle.trans ((hperm.symm.append_right dropped).trans hp)
            exact (h1.cons x).trans (List.perm_append_singleton x seen).symm
          · simp only [List.length_cons, List.length_append]
            omega
          · have hndw : w.2 ∉ rest.map Prod.snd := by
              have := (hperm.map Prod.snd).nodup_iff.mp hndh
              rw [List.map_cons, List.nodup_cons] at this
              exact this.1
            intro a ha b hb
            rcases List.mem_cons.mp ha with ha | ha
            · rw [ha]
              rcases List.mem_cons.mp hb with hb | hb
              · rw [hb]; exact hlt
              · exact hr.lt_trans hlt (hcross w hw b hb)
            · have ha' : a ∈ heap := hperm.mem_iff.mpr (List.mem_cons_of_mem _ ha)
              rcases List.mem_cons.mp hb with hb | hb
              · rw [hb]
                have hne : a.2 ≠ w.2 := fun e => hndw (e ▸ List.mem_map_of_mem ha)
                rcases rankedCmp_lt_or_gt hc hne with ⟨h1, _⟩ | ⟨h1, _⟩
                · exact h1
                · exact absurd h1 (hmax a ha')
              · exact hcross a ha' b hb
        · rw [ite_eq_right hlt]
          have hwx : rankedCmp cmp w x = .lt := by
            rcases rankedCmp_lt_or_gt hc hxw with ⟨h1, _⟩ | ⟨_, h2⟩
            · exact absurd h1 hlt
            · exact h2
          refine ⟨x :: dropped, ?_, ?_, ?_⟩
          · exact List.perm_middle.trans
              ((hp.cons x).trans (List.perm_append_singleton x seen).symm)
          · simp only [List.length_append, List.length_singleton]
            omega
          · intro a ha b hb
            rcases List.mem_cons.mp hb with hb | hb
            · rw [hb]; exact hr.lt_of_le_of_lt (hmax a ha) hwx
            · exact hcross a ha b hb

/-- The invariant holds along a whole run over rows with distinct ordinals. -/
theorem topN_fold_inv {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) :
    ∀ (l seen heap : List (α × Nat)), ((seen ++ l).map Prod.snd).Nodup →
      TopNInv cmp k seen heap → TopNInv cmp k (seen ++ l) (l.foldl (topNPush cmp k) heap)
  | [], seen, heap, _, h => by simpa using h
  | x :: l, seen, heap, hnd, h => by
    rw [List.foldl_cons]
    have e : seen ++ x :: l = (seen ++ [x]) ++ l := by simp
    rw [e] at hnd ⊢
    apply topN_fold_inv hc k l (seen ++ [x]) _ hnd
    rw [List.map_append, List.nodup_append] at hnd
    have hnd1 := hnd.1
    rw [List.map_append, List.nodup_append] at hnd1
    apply topNPush_inv hc hnd1.1 _ h
    intro hmem
    exact hnd1.2.2 _ hmem _ (by simp) rfl

/-- `finish` of a heap satisfying the invariant for the whole indexed input is the first `k`
rows of the stable sort. -/
theorem topNFinish_of_inv {cmp : α → α → Ordering} (hc : Lawful cmp) {k : Nat} {xs : List α}
    {heap : List (α × Nat)} (h : TopNInv cmp k xs.zipIdx heap) :
    topNFinish cmp heap = (stableSort cmp xs).take k := by
  obtain ⟨dropped, hp, hlen, hcross⟩ := h
  have hr := hc.ranked
  have hAB : (stableSort (rankedCmp cmp) heap ++ stableSort (rankedCmp cmp) dropped).map
      Prod.fst = stableSort cmp xs := by
    apply map_fst_eq_stableSort hc
    · exact ((stableSort_perm _ heap).append (stableSort_perm _ dropped)).trans hp
    · rw [List.pairwise_append]
      refine ⟨stableSort_sorted hr heap, stableSort_sorted hr dropped, ?_⟩
      intro a ha b hb
      rw [hcross a ((stableSort_perm _ _).mem_iff.mp ha) b ((stableSort_perm _ _).mem_iff.mp hb)]
      decide
  have hpl := hp.length_eq
  rw [List.length_append, List.length_zipIdx] at hpl
  rw [List.length_zipIdx] at hlen
  rw [← hAB, List.map_append]
  unfold topNFinish
  by_cases hkx : k ≤ xs.length
  · rw [List.take_left']
    rw [List.length_map, stableSort_length]
    omega
  · have hd : dropped = [] := List.length_eq_zero_iff.mp (by omega)
    subst hd
    have hnil : stableSort (rankedCmp cmp) ([] : List (α × Nat)) = [] := List.mergeSort_nil
    rw [hnil, List.map_nil, List.append_nil, List.take_of_length_le]
    rw [List.length_map, stableSort_length]
    omega

/-- **Bounded top-N is a prefix of the stable sort.** For a lawful comparator and every
capacity `k` (including `0`), pushing the rows through `BoundedTopN::try_push` in input order and
calling `finish` yields exactly the first `k` rows of the stable sort of the whole input. -/
theorem topN_eq_take {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) (xs : List α) :
    topN cmp k xs = (stableSort cmp xs).take k := by
  apply topNFinish_of_inv hc
  have := topN_fold_inv hc k xs.zipIdx [] [] (by simpa using nodup_zipIdx_snd xs 0)
    (topNInv_nil cmp k)
  simpa using this

end TopN

/-! ## Merging per-task top-N runs (parallel `ORDER BY … LIMIT k`)

Each parallel scan task runs its own `BoundedTopN` over its rows and emits the `finish`ed
candidates; the consumer concatenates the candidate lists in task order and runs one more
`BoundedTopN` over them. `topN_merge` (two tasks) and `topN_flatten` (any number of tasks)
prove the result equals the sequential run over the whole input, duplicate sort keys included.

A candidate's rank in the merge is its `(task index, row index in task)` pair: `finish` keeps
tied rows in task-local input order (`row index`), and the consumer sees the tasks' candidate
lists in task order (`task index`), so the consumer's arrival ordinal orders tied candidates
exactly as the pair — and exactly as the sequential run's global input ordinal. The ordinal
translation is `map_fst_stableSort_of_tie_monotone`: any distinct, tie-monotone tags sort to
the stable sort.
-/

section Merge

variable {α : Type u}

/-- A list whose `snd` projections are distinct is itself distinct. -/
theorem nodup_of_nodup_map_snd {l : List (α × Nat)} (h : (l.map Prod.snd).Nodup) :
    l.Nodup :=
  (List.pairwise_map.mp h).imp fun hne e => hne (congrArg Prod.snd e)

/-- Two sorted permutations of each other with every class of tied rows in the same order are
equal: sortedness fixes everything except ties, and the tied filters fix the ties. -/
theorem eq_of_perm_of_sorted_of_filter_tied {cmp : α → α → Ordering} (hc : Lawful cmp)
    {l₁ l₂ : List α} (hp : l₁.Perm l₂)
    (h₁ : l₁.Pairwise (fun a b => cmp a b ≠ .gt)) (h₂ : l₂.Pairwise (fun a b => cmp a b ≠ .gt))
    (hf : ∀ x, l₁.filter (fun y => cmp y x == .eq) = l₂.filter (fun y => cmp y x == .eq)) :
    l₁ = l₂ := by
  induction l₁ generalizing l₂ with
  | nil => exact hp.nil_eq
  | cons a t₁ ih =>
    cases l₂ with
    | nil => exact absurd hp.eq_nil (by simp)
    | cons b t₂ =>
      have hab : cmp a b = .eq := by
        have hab_le : cmp a b ≠ .gt := by
          rcases List.mem_cons.mp (hp.symm.mem_iff.mp List.mem_cons_self) with h | h
          · rw [← h, hc.refl]; decide
          · exact (List.pairwise_cons.mp h₁).1 b h
        have hba_le : cmp b a ≠ .gt := by
          rcases List.mem_cons.mp (hp.mem_iff.mp List.mem_cons_self) with h | h
          · rw [h, hc.refl]; decide
          · exact (List.pairwise_cons.mp h₂).1 a h
        exact hc.eq_of_le_of_le hab_le hba_le
      have hfa := hf a
      rw [List.filter_cons, List.filter_cons, ite_eq_left (by rw [hc.refl]; rfl),
        ite_eq_left (by rw [hc.eq_symm hab]; rfl)] at hfa
      injection hfa with hhead _
      subst hhead
      have ht : t₁ = t₂ := by
        refine ih hp.cons_inv (List.pairwise_cons.mp h₁).2 (List.pairwise_cons.mp h₂).2 ?_
        intro x
        have hfx := hf x
        rw [List.filter_cons, List.filter_cons] at hfx
        by_cases hax : (cmp a x == .eq) = true
        · rw [ite_eq_left hax, ite_eq_left hax] at hfx
          injection hfx
        · rwa [ite_eq_right hax, ite_eq_right hax] at hfx
      rw [ht]

/-- A `compare_ranked`-sorted list with distinct ordinals has strictly increasing ordinals on
every tie. -/
theorem tie_monotone_of_sorted_ranked {cmp : α → α → Ordering} {L : List (α × Nat)}
    (hnd : (L.map Prod.snd).Nodup) (hs : L.Pairwise (fun a b => rankedCmp cmp a b ≠ .gt)) :
    L.Pairwise (fun a b => cmp a.1 b.1 = .eq → a.2 < b.2) := by
  refine (hs.and (List.pairwise_map.mp hnd)).imp ?_
  rintro a b ⟨hle, hne⟩ htie
  have hcle : compare a.2 b.2 ≠ .gt := by
    intro hgt
    apply hle
    rw [rankedCmp, htie, hgt]
    rfl
  exact Nat.lt_of_le_of_ne (Nat.compare_ne_gt.mp hcle) hne

/-- **Tags that only break ties sort like input positions.** Sorting rows tagged with *any*
distinct ordinals that increase along every tie, then dropping the tags, is the stable sort of
the untagged rows. `stableSort_eq_map_ranked` is the special case where the tags are the input
positions; here they may be arbitrary — such as `(task index, row index in task)` pairs
flattened into global ordinals. -/
theorem map_fst_stableSort_of_tie_monotone {cmp : α → α → Ordering} (hc : Lawful cmp)
    {p : List (α × Nat)} (hnd : (p.map Prod.snd).Nodup)
    (hmono : p.Pairwise (fun a b => cmp a.1 b.1 = .eq → a.2 < b.2)) :
    (stableSort (rankedCmp cmp) p).map Prod.fst = stableSort cmp (p.map Prod.fst) := by
  have hr := hc.ranked
  have hpairs : ∀ x : α, (stableSort (rankedCmp cmp) p).filter (fun q => cmp q.1 x == .eq)
      = p.filter (fun q => cmp q.1 x == .eq) := by
    intro x
    have hs₂ : (p.filter (fun q => cmp q.1 x == .eq)).Pairwise
        (fun a b => rankedCmp cmp a b ≠ .gt) := by
      refine ((hmono.filter _).and ((List.pairwise_map.mp hnd).filter _)).imp_of_mem ?_
      rintro a b ha hb ⟨hmab, hneab⟩
      have hax : cmp a.1 x = .eq := by simpa using (List.mem_filter.mp ha).2
      have hbx : cmp b.1 x = .eq := by simpa using (List.mem_filter.mp hb).2
      have htie : cmp a.1 b.1 = .eq := hc.eq_trans hax (hc.eq_symm hbx)
      have hlt : rankedCmp cmp a b = .lt := by
        rw [rankedCmp, htie]
        exact Nat.compare_eq_lt.mpr (hmab htie)
      rw [hlt]
      decide
    refine eq_of_perm_of_sorted hr ?_ ((stableSort_perm _ p).filter _)
      ((stableSort_sorted hr p).filter _) hs₂
    intro a ha b hb he
    exact eq_of_mem_of_snd_eq hnd
      ((stableSort_perm _ p).mem_iff.mp (List.mem_filter.mp ha).1)
      (List.mem_filter.mp hb).1 (rankedCmp_eq_ordinal he)
  refine eq_of_perm_of_sorted_of_filter_tied hc
    (((stableSort_perm _ p).map Prod.fst).trans (stableSort_perm cmp (p.map Prod.fst)).symm)
    ?_ (stableSort_sorted hc _) ?_
  · refine List.pairwise_map.mpr ((stableSort_sorted hr p).imp ?_)
    intro a b hab hgt
    apply hab
    rw [rankedCmp, hgt]
    rfl
  · intro x
    rw [stableSort_filter_tied hc x (p.map Prod.fst), List.filter_map, List.filter_map]
    exact congrArg (List.map Prod.fst) (hpairs x)

/-- In a `compare_ranked`-sorted list with distinct ordinals, a row is among the first `k`
exactly when fewer than `k` rows of the list compare strictly below it. The count is over the
row multiset, so permutations preserve it — the bridge between a task-local run and the run
over the whole input. -/
theorem mem_take_ranked_iff {cmp : α → α → Ordering} (hc : Lawful cmp)
    {L : List (α × Nat)} (hnd : (L.map Prod.snd).Nodup)
    (hs : L.Pairwise (fun a b => rankedCmp cmp a b ≠ .gt))
    {e : α × Nat} (he : e ∈ L) {k : Nat} :
    e ∈ L.take k ↔ L.countP (fun f => rankedCmp cmp f e == .lt) < k := by
  have hr := hc.ranked
  obtain ⟨L₁, L₂, rfl⟩ := List.append_of_mem he
  have hinj : ∀ a ∈ L₁ ++ e :: L₂, ∀ b ∈ L₁ ++ e :: L₂, rankedCmp cmp a b = .eq → a = b :=
    fun a ha b hb hab => eq_of_mem_of_snd_eq hnd ha hb (rankedCmp_eq_ordinal hab)
  have hndl := nodup_of_nodup_map_snd hnd
  have hem : e ∉ L₁ := fun hmem =>
    (List.nodup_append.mp hndl).2.2 e hmem e List.mem_cons_self rfl
  have hem₂ : e ∉ L₂ := (List.nodup_cons.mp (List.nodup_append.mp hndl).2.1).1
  have hcross := (List.pairwise_append.mp hs).2.2
  have hcount : (L₁ ++ e :: L₂).countP (fun f => rankedCmp cmp f e == .lt) = L₁.length := by
    rw [List.countP_append, List.countP_cons]
    have h₁ : L₁.countP (fun f => rankedCmp cmp f e == .lt) = L₁.length := by
      have hall : ∀ f ∈ L₁, (rankedCmp cmp f e == .lt) = true := by
        intro f hf
        have hne : f ≠ e := fun h => hem (h ▸ hf)
        have hle : rankedCmp cmp f e ≠ .gt := hcross f hf e List.mem_cons_self
        cases hfe : rankedCmp cmp f e with
        | lt => rfl
        | eq => exact absurd (hinj f (List.mem_append_left _ hf) e
            (List.mem_append_right _ List.mem_cons_self) hfe) hne
        | gt => exact absurd hfe hle
      rw [List.countP_eq_length_filter, List.filter_eq_self.mpr hall]
    have h₂ : L₂.countP (fun f => rankedCmp cmp f e == .lt) = 0 := by
      rw [List.countP_eq_zero]
      intro f hf
      have hne : f ≠ e := fun h => hem₂ (h ▸ hf)
      have hle : rankedCmp cmp e f ≠ .gt :=
        (List.pairwise_cons.mp (List.pairwise_append.mp hs).2.1).1 f hf
      have hlt : rankedCmp cmp e f = .lt := by
        cases hef : rankedCmp cmp e f with
        | lt => rfl
        | eq => exact absurd (hinj e (List.mem_append_right _ List.mem_cons_self) f
            (List.mem_append_right _ (List.mem_cons_of_mem _ hf)) hef).symm hne
        | gt => exact absurd hef hle
      have hgt : rankedCmp cmp f e = .gt := by rw [hr.swap, hlt]; rfl
      simp [hgt]
    have h₃ : (rankedCmp cmp e e == .lt) = false := by
      rw [hr.refl]
      rfl
    rw [h₁, h₂]
    simp [h₃]
  rw [hcount]
  constructor
  · intro hmem
    rcases Nat.lt_or_ge L₁.length k with hk | hk
    · exact hk
    · exfalso
      rw [List.take_append_of_le_length hk] at hmem
      exact hem (List.mem_of_mem_take hmem)
  · intro hk
    rw [List.take_append, List.take_of_length_le (by omega)]
    obtain ⟨n, hn⟩ := Nat.exists_eq_add_of_lt hk
    have hsub : k - L₁.length = n + 1 := by omega
    rw [hsub, List.take_succ_cons]
    exact List.mem_append_right _ List.mem_cons_self

/-- The per-part top-`k` prefixes of a concatenation keep distinct ordinals. -/
theorem prune_map_snd_nodup {cmp : α → α → Ordering} {I₁ I₂ : List (α × Nat)}
    (hnd : ((I₁ ++ I₂).map Prod.snd).Nodup) (k : Nat) :
    (((stableSort (rankedCmp cmp) I₁).take k
        ++ (stableSort (rankedCmp cmp) I₂).take k).map Prod.snd).Nodup := by
  rw [List.map_append] at hnd ⊢
  obtain ⟨hnd₁, hnd₂, hdisj⟩ := List.nodup_append.mp hnd
  have hsub₁ : (((stableSort (rankedCmp cmp) I₁).take k).map Prod.snd).Sublist
      ((stableSort (rankedCmp cmp) I₁).map Prod.snd) :=
    (List.take_sublist k _).map Prod.snd
  have hsub₂ : (((stableSort (rankedCmp cmp) I₂).take k).map Prod.snd).Sublist
      ((stableSort (rankedCmp cmp) I₂).map Prod.snd) :=
    (List.take_sublist k _).map Prod.snd
  have hperm₁ := (stableSort_perm (rankedCmp cmp) I₁).map Prod.snd
  have hperm₂ := (stableSort_perm (rankedCmp cmp) I₂).map Prod.snd
  refine List.nodup_append.mpr ⟨hsub₁.nodup (hperm₁.nodup_iff.mpr hnd₁),
    hsub₂.nodup (hperm₂.nodup_iff.mpr hnd₂), ?_⟩
  intro a ha b hb
  exact hdisj a (hperm₁.mem_iff.mp (hsub₁.subset ha)) b (hperm₂.mem_iff.mp (hsub₂.subset hb))

/-- If a part's top-`k` prefix misses one of the part's rows below `e`, the prefix is full and
every prefix row is below `e`. -/
theorem countP_take_eq_of_lt_countP {cmp : α → α → Ordering} (hc : Lawful cmp)
    {P : List (α × Nat)} (hnd : (P.map Prod.snd).Nodup)
    (hs : P.Pairwise (fun a b => rankedCmp cmp a b ≠ .gt)) {e : α × Nat} {k : Nat}
    (hlt : (P.take k).countP (fun f => rankedCmp cmp f e == .lt)
        < P.countP (fun f => rankedCmp cmp f e == .lt)) :
    (P.take k).countP (fun f => rankedCmp cmp f e == .lt) = k := by
  have hr := hc.ranked
  have hsplit : P.take k ++ P.drop k = P := List.take_append_drop k P
  have hsum : (P.take k ++ P.drop k).countP (fun f => rankedCmp cmp f e == .lt)
      = (P.take k).countP (fun f => rankedCmp cmp f e == .lt)
        + (P.drop k).countP (fun f => rankedCmp cmp f e == .lt) := List.countP_append
  rw [hsplit] at hsum
  have hdrop : 0 < (P.drop k).countP (fun f => rankedCmp cmp f e == .lt) := by omega
  obtain ⟨f, hf, hfe⟩ := List.countP_pos_iff.mp hdrop
  have hklen : k < P.length := by
    rcases Nat.lt_or_ge k P.length with h | h
    · exact h
    · exfalso
      rw [List.drop_eq_nil_iff.mpr h] at hf
      exact absurd hf List.not_mem_nil
  have hs' : (P.take k ++ P.drop k).Pairwise (fun a b => rankedCmp cmp a b ≠ .gt) :=
    hsplit.symm ▸ hs
  have hnd' : (P.take k ++ P.drop k).Nodup := hsplit.symm ▸ nodup_of_nodup_map_snd hnd
  have hcross := (List.pairwise_append.mp hs').2.2
  have hdisj := (List.nodup_append.mp hnd').2.2
  have hall : ∀ g ∈ P.take k, (rankedCmp cmp g e == .lt) = true := by
    intro g hg
    have hne : g ≠ f := hdisj g hg f hf
    have hle : rankedCmp cmp g f ≠ .gt := hcross g hg f hf
    have hgf : rankedCmp cmp g f = .lt := by
      cases h : rankedCmp cmp g f with
      | lt => rfl
      | eq => exact absurd (eq_of_mem_of_snd_eq hnd ((List.take_sublist k P).subset hg)
          ((List.drop_sublist k P).subset hf) (rankedCmp_eq_ordinal h)) hne
      | gt => exact absurd h hle
    have hge : rankedCmp cmp g e = .lt := hr.lt_trans hgf (by simpa using hfe)
    simp [hge]
  rw [List.countP_eq_length_filter, List.filter_eq_self.mpr hall, List.length_take,
    Nat.min_eq_left (by omega)]

/-- **Pruning each part to its top `k` keeps the first `k` of the merge.** For ranked rows with
distinct ordinals — the `(task index, row index in task)` tags — the first `k` rows of the
ranked sort of `I₁ ++ I₂` are exactly the first `k` of the ranked sort of the concatenated
per-part top-`k` prefixes. -/
theorem take_stableSort_ranked_prune {cmp : α → α → Ordering} (hc : Lawful cmp)
    {I₁ I₂ : List (α × Nat)} (hnd : ((I₁ ++ I₂).map Prod.snd).Nodup) (k : Nat) :
    (stableSort (rankedCmp cmp) ((stableSort (rankedCmp cmp) I₁).take k
        ++ (stableSort (rankedCmp cmp) I₂).take k)).take k
      = (stableSort (rankedCmp cmp) (I₁ ++ I₂)).take k := by
  have hr := hc.ranked
  have hperm₁ : (stableSort (rankedCmp cmp) I₁).Perm I₁ := stableSort_perm _ I₁
  have hperm₂ : (stableSort (rankedCmp cmp) I₂).Perm I₂ := stableSort_perm _ I₂
  have hpermL : (stableSort (rankedCmp cmp) (I₁ ++ I₂)).Perm (I₁ ++ I₂) := stableSort_perm _ _
  have hpermM : (stableSort (rankedCmp cmp) ((stableSort (rankedCmp cmp) I₁).take k
      ++ (stableSort (rankedCmp cmp) I₂).take k)).Perm
      ((stableSort (rankedCmp cmp) I₁).take k ++ (stableSort (rankedCmp cmp) I₂).take k) :=
    stableSort_perm _ _
  have hndL := (hpermL.map Prod.snd).nodup_iff.mpr hnd
  have hndp := prune_map_snd_nodup (cmp := cmp) hnd k
  have hndM := (hpermM.map Prod.snd).nodup_iff.mpr hndp
  have hnd₁ : ((stableSort (rankedCmp cmp) I₁).map Prod.snd).Nodup :=
    (hperm₁.map Prod.snd).nodup_iff.mpr
      (by rw [List.map_append] at hnd; exact (List.nodup_append.mp hnd).1)
  have hnd₂ : ((stableSort (rankedCmp cmp) I₂).map Prod.snd).Nodup :=
    (hperm₂.map Prod.snd).nodup_iff.mpr
      (by rw [List.map_append] at hnd; exact (List.nodup_append.mp hnd).2.1)
  have hsL := stableSort_sorted hr (I₁ ++ I₂)
  have hsM := stableSort_sorted hr ((stableSort (rankedCmp cmp) I₁).take k
      ++ (stableSort (rankedCmp cmp) I₂).take k)
  have hs₁ := stableSort_sorted hr I₁
  have hs₂ := stableSort_sorted hr I₂
  have hsubp : ∀ e ∈ (stableSort (rankedCmp cmp) I₁).take k
      ++ (stableSort (rankedCmp cmp) I₂).take k, e ∈ I₁ ++ I₂ := by
    intro e hep
    rcases List.mem_append.mp hep with h | h
    · exact List.mem_append_left _ (hperm₁.mem_iff.mp (List.mem_of_mem_take h))
    · exact List.mem_append_right _ (hperm₂.mem_iff.mp (List.mem_of_mem_take h))
  have hcount_le : ∀ e : α × Nat,
      ((stableSort (rankedCmp cmp) I₁).take k ++ (stableSort (rankedCmp cmp) I₂).take k).countP
          (fun f => rankedCmp cmp f e == .lt)
        ≤ (I₁ ++ I₂).countP (fun f => rankedCmp cmp f e == .lt) := by
    intro e
    rw [List.countP_append, List.countP_append]
    have h₁ := (List.take_sublist k (stableSort (rankedCmp cmp) I₁)).countP_le
      (p := fun f => rankedCmp cmp f e == .lt)
    have h₂ := (List.take_sublist k (stableSort (rankedCmp cmp) I₂)).countP_le
      (p := fun f => rankedCmp cmp f e == .lt)
    rw [hperm₁.countP_eq] at h₁
    rw [hperm₂.countP_eq] at h₂
    omega
  -- the first k of the full merge all survive pruning, with fewer than k rows below them
  have hLM : ∀ e ∈ (stableSort (rankedCmp cmp) (I₁ ++ I₂)).take k,
      e ∈ (stableSort (rankedCmp cmp) ((stableSort (rankedCmp cmp) I₁).take k
        ++ (stableSort (rankedCmp cmp) I₂).take k)).take k := by
    intro e he
    have heL := List.mem_of_mem_take he
    have hcnt : (I₁ ++ I₂).countP (fun f => rankedCmp cmp f e == .lt) < k := by
      have := (mem_take_ranked_iff hc hndL hsL heL).mp he
      rwa [hpermL.countP_eq] at this
    have hcnt' : I₁.countP (fun f => rankedCmp cmp f e == .lt)
        + I₂.countP (fun f => rankedCmp cmp f e == .lt) < k := by
      rwa [List.countP_append] at hcnt
    have hep : e ∈ (stableSort (rankedCmp cmp) I₁).take k
        ++ (stableSort (rankedCmp cmp) I₂).take k := by
      rcases List.mem_append.mp (hpermL.mem_iff.mp heL) with h | h
      · refine List.mem_append_left _ ((mem_take_ranked_iff hc hnd₁ hs₁
          (hperm₁.mem_iff.mpr h)).mpr ?_)
        rw [hperm₁.countP_eq]
        omega
      · refine List.mem_append_right _ ((mem_take_ranked_iff hc hnd₂ hs₂
          (hperm₂.mem_iff.mpr h)).mpr ?_)
        rw [hperm₂.countP_eq]
        omega
    refine (mem_take_ranked_iff hc hndM hsM (hpermM.mem_iff.mpr hep)).mpr ?_
    rw [hpermM.countP_eq]
    exact Nat.lt_of_le_of_lt (hcount_le e) hcnt
  -- conversely: were k rows of the input below a pruned survivor, k of them would survive too
  have hML : ∀ e ∈ (stableSort (rankedCmp cmp) ((stableSort (rankedCmp cmp) I₁).take k
        ++ (stableSort (rankedCmp cmp) I₂).take k)).take k,
      e ∈ (stableSort (rankedCmp cmp) (I₁ ++ I₂)).take k := by
    intro e he
    have heM := List.mem_of_mem_take he
    have hep := hpermM.mem_iff.mp heM
    have hcntp : ((stableSort (rankedCmp cmp) I₁).take k
        ++ (stableSort (rankedCmp cmp) I₂).take k).countP
        (fun f => rankedCmp cmp f e == .lt) < k := by
      have := (mem_take_ranked_iff hc hndM hsM heM).mp he
      rwa [hpermM.countP_eq] at this
    rw [List.countP_append] at hcntp
    refine (mem_take_ranked_iff hc hndL hsL (hpermL.mem_iff.mpr (hsubp e hep))).mpr ?_
    rw [hpermL.countP_eq]
    rcases Nat.lt_or_ge ((I₁ ++ I₂).countP (fun f => rankedCmp cmp f e == .lt)) k
      with hlt | hge
    · exact hlt
    exfalso
    rw [List.countP_append] at hge
    have h₁ := (List.take_sublist k (stableSort (rankedCmp cmp) I₁)).countP_le
      (p := fun f => rankedCmp cmp f e == .lt)
    have h₂ := (List.take_sublist k (stableSort (rankedCmp cmp) I₂)).countP_le
      (p := fun f => rankedCmp cmp f e == .lt)
    rw [hperm₁.countP_eq] at h₁
    rw [hperm₂.countP_eq] at h₂
    rcases Nat.lt_or_ge (((stableSort (rankedCmp cmp) I₁).take k).countP
        (fun f => rankedCmp cmp f e == .lt)) (I₁.countP (fun f => rankedCmp cmp f e == .lt))
      with hside | hside
    · have hlt₁ : ((stableSort (rankedCmp cmp) I₁).take k).countP
          (fun f => rankedCmp cmp f e == .lt)
          < (stableSort (rankedCmp cmp) I₁).countP (fun f => rankedCmp cmp f e == .lt) := by
        rw [hperm₁.countP_eq]
        omega
      have := countP_take_eq_of_lt_countP hc hnd₁ hs₁ hlt₁
      omega
    · have hlt₂ : ((stableSort (rankedCmp cmp) I₂).take k).countP
          (fun f => rankedCmp cmp f e == .lt)
          < (stableSort (rankedCmp cmp) I₂).countP (fun f => rankedCmp cmp f e == .lt) := by
        rw [hperm₂.countP_eq]
        omega
      have := countP_take_eq_of_lt_countP hc hnd₂ hs₂ hlt₂
      omega
  -- mutual membership plus distinct ordinals pin both sorted prefixes to the same list
  have hndLk := (List.take_sublist k _).nodup (nodup_of_nodup_map_snd hndL)
  have hndMk := (List.take_sublist k _).nodup (nodup_of_nodup_map_snd hndM)
  refine eq_of_perm_of_sorted hr ?_
    ((List.perm_ext_iff_of_nodup hndMk hndLk).mpr fun e => ⟨hML e, hLM e⟩)
    (hsM.sublist (List.take_sublist k _)) (hsL.sublist (List.take_sublist k _))
  intro a ha b hb hab
  exact eq_of_mem_of_snd_eq hnd
    (hsubp a (hpermM.mem_iff.mp (List.mem_of_mem_take ha)))
    (hpermL.mem_iff.mp (List.mem_of_mem_take hb)) (rankedCmp_eq_ordinal hab)

/-- Ordinals strictly increase along `zipIdx`. -/
theorem zipIdx_pairwise_snd_lt : ∀ (l : List α) (k : Nat),
    (l.zipIdx k).Pairwise (fun a b => a.2 < b.2)
  | [], _ => List.Pairwise.nil
  | a :: l, k => by
    rw [List.zipIdx_cons]
    exact List.pairwise_cons.mpr
      ⟨fun b hb => Nat.lt_of_succ_le (List.le_snd_of_mem_zipIdx hb),
        zipIdx_pairwise_snd_lt l (k + 1)⟩

/-- **Merging two per-task top-N runs.** The top `k` of `xs ++ ys` is the top `k` of the two
parts' top-`k` candidate lists, concatenated in part order — order-exact, including duplicate
sort keys, because tied candidates reach the merge in input order. This is the consumer heap of
the parallel `ORDER BY … LIMIT k` scan: each worker task sends its `BoundedTopN::finish`
output, and the consumer's own `BoundedTopN` ranks a candidate by its arrival ordinal, which
orders tied rows exactly like the `(task index, row index in task)` pair. -/
theorem topN_merge {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) (xs ys : List α) :
    topN cmp k (topN cmp k xs ++ topN cmp k ys) = topN cmp k (xs ++ ys) := by
  have hr := hc.ranked
  simp only [topN_eq_take hc]
  have hzip : (xs ++ ys).zipIdx 0 = xs.zipIdx 0 ++ ys.zipIdx xs.length := by
    rw [List.zipIdx_append, Nat.zero_add]
  have hndI : ((xs.zipIdx 0 ++ ys.zipIdx xs.length).map Prod.snd).Nodup := by
    rw [← hzip]
    exact nodup_zipIdx_snd (xs ++ ys) 0
  have hmonox : (xs.zipIdx 0).Pairwise
      (fun a b : α × Nat => cmp a.1 b.1 = .eq → a.2 < b.2) :=
    (zipIdx_pairwise_snd_lt xs 0).imp fun {a b} h (_ : cmp a.1 b.1 = .eq) => h
  have hmonoy : (ys.zipIdx xs.length).Pairwise
      (fun a b : α × Nat => cmp a.1 b.1 = .eq → a.2 < b.2) :=
    (zipIdx_pairwise_snd_lt ys xs.length).imp fun {a b} h (_ : cmp a.1 b.1 = .eq) => h
  have hmonoxy : ((xs ++ ys).zipIdx 0).Pairwise
      (fun a b : α × Nat => cmp a.1 b.1 = .eq → a.2 < b.2) :=
    (zipIdx_pairwise_snd_lt (xs ++ ys) 0).imp fun {a b} h (_ : cmp a.1 b.1 = .eq) => h
  have hsx : stableSort cmp xs = (stableSort (rankedCmp cmp) (xs.zipIdx 0)).map Prod.fst := by
    rw [map_fst_stableSort_of_tie_monotone hc (nodup_zipIdx_snd xs 0) hmonox,
      List.zipIdx_map_fst]
  have hsy : stableSort cmp ys
      = (stableSort (rankedCmp cmp) (ys.zipIdx xs.length)).map Prod.fst := by
    rw [map_fst_stableSort_of_tie_monotone hc (nodup_zipIdx_snd ys xs.length) hmonoy,
      List.zipIdx_map_fst]
  have hsxy : stableSort cmp (xs ++ ys)
      = (stableSort (rankedCmp cmp) (xs.zipIdx 0 ++ ys.zipIdx xs.length)).map Prod.fst := by
    rw [← hzip, map_fst_stableSort_of_tie_monotone hc (nodup_zipIdx_snd (xs ++ ys) 0) hmonoxy,
      List.zipIdx_map_fst]
  have hbound₁ : ∀ e ∈ (stableSort (rankedCmp cmp) (xs.zipIdx 0)).take k, e.2 < xs.length := by
    intro e he
    have := List.snd_lt_of_mem_zipIdx ((stableSort_perm _ _).mem_iff.mp
      (List.mem_of_mem_take he))
    omega
  have hbound₂ : ∀ e ∈ (stableSort (rankedCmp cmp) (ys.zipIdx xs.length)).take k,
      xs.length ≤ e.2 := fun e he =>
    List.le_snd_of_mem_zipIdx ((stableSort_perm _ _).mem_iff.mp (List.mem_of_mem_take he))
  have hmono : ((stableSort (rankedCmp cmp) (xs.zipIdx 0)).take k
      ++ (stableSort (rankedCmp cmp) (ys.zipIdx xs.length)).take k).Pairwise
      (fun a b => cmp a.1 b.1 = .eq → a.2 < b.2) := by
    rw [List.pairwise_append]
    refine ⟨(tie_monotone_of_sorted_ranked (((stableSort_perm _ _).map Prod.snd).nodup_iff.mpr
        (nodup_zipIdx_snd xs 0)) (stableSort_sorted hr _)).sublist (List.take_sublist k _),
      (tie_monotone_of_sorted_ranked (((stableSort_perm _ _).map Prod.snd).nodup_iff.mpr
        (nodup_zipIdx_snd ys xs.length)) (stableSort_sorted hr _)).sublist
        (List.take_sublist k _), ?_⟩
    intro a ha b hb _
    exact Nat.lt_of_lt_of_le (hbound₁ a ha) (hbound₂ b hb)
  calc (stableSort cmp ((stableSort cmp xs).take k ++ (stableSort cmp ys).take k)).take k
      = ((stableSort (rankedCmp cmp) ((stableSort (rankedCmp cmp) (xs.zipIdx 0)).take k
          ++ (stableSort (rankedCmp cmp) (ys.zipIdx xs.length)).take k)).take k).map
          Prod.fst := by
        rw [hsx, hsy, ← List.map_take, ← List.map_take, ← List.map_append,
          ← map_fst_stableSort_of_tie_monotone hc (prune_map_snd_nodup hndI k) hmono,
          ← List.map_take]
    _ = ((stableSort (rankedCmp cmp) (xs.zipIdx 0 ++ ys.zipIdx xs.length)).take k).map
          Prod.fst := by
        rw [take_stableSort_ranked_prune hc hndI k]
    _ = (stableSort cmp (xs ++ ys)).take k := by
        rw [hsxy, ← List.map_take]

/-- A top-`k` run over its own output is the identity: the output is sorted, so re-sorting and
re-taking change nothing. -/
theorem topN_idem {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) (xs : List α) :
    topN cmp k (topN cmp k xs) = topN cmp k xs := by
  rw [topN_eq_take hc, topN_eq_take hc]
  have hs : ((stableSort cmp xs).take k).Pairwise (fun a b => cmp a b ≠ .gt) :=
    (stableSort_sorted hc xs).sublist (List.take_sublist k _)
  rw [stableSort, List.mergeSort_of_pairwise (hs.imp bne_gt_iff.mpr), List.take_take,
    Nat.min_self]

/-- **Merging any number of per-task top-N runs.** Pruning every task's rows to that task's
top `k` and merging the candidate lists in task order yields the top `k` of the whole input:
the parallel plan with one bounded heap per task equals the sequential plan at every task
count and every task split. -/
theorem topN_flatten {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat)
    (parts : List (List α)) :
    topN cmp k (parts.map (topN cmp k)).flatten = topN cmp k parts.flatten := by
  induction parts with
  | nil => rfl
  | cons p ps ih =>
    rw [List.map_cons, List.flatten_cons, List.flatten_cons]
    calc topN cmp k (topN cmp k p ++ (ps.map (topN cmp k)).flatten)
        = topN cmp k (topN cmp k (topN cmp k p)
            ++ topN cmp k (ps.map (topN cmp k)).flatten) := (topN_merge hc k _ _).symm
      _ = topN cmp k (topN cmp k p ++ topN cmp k (ps.map (topN cmp k)).flatten) := by
            rw [topN_idem hc]
      _ = topN cmp k (topN cmp k p ++ topN cmp k ps.flatten) := by rw [ih]
      _ = topN cmp k (p ++ ps.flatten) := topN_merge hc k p ps.flatten

/-- Two permutations with distinct ordinals produce the exact same `rankedCmp`-sorted list. -/
theorem stableSort_ranked_eq_of_perm {cmp : α → α → Ordering} (hc : Lawful cmp)
    {I₁ I₂ : List (α × Nat)} (hperm : I₁.Perm I₂) (hnd : (I₁.map Prod.snd).Nodup) :
    stableSort (rankedCmp cmp) I₁ = stableSort (rankedCmp cmp) I₂ := by
  have hr := hc.ranked
  have hnd₁ := ((stableSort_perm (rankedCmp cmp) I₁).map Prod.snd).nodup_iff.mpr hnd
  refine eq_of_perm_of_sorted hr ?_
    ((stableSort_perm _ I₁).trans (hperm.trans (stableSort_perm _ I₂).symm))
    (stableSort_sorted hr I₁) (stableSort_sorted hr I₂)
  intro a ha b hb hab
  have ha' : a ∈ stableSort (rankedCmp cmp) I₁ := ha
  have hb' : b ∈ stableSort (rankedCmp cmp) I₁ :=
    ((stableSort_perm _ I₁).trans (hperm.trans (stableSort_perm _ I₂).symm)).mem_iff.mpr hb
  exact eq_of_mem_of_snd_eq hnd₁ ha' hb' (rankedCmp_eq_ordinal hab)

/-- When a tagged list already has strictly increasing ordinals, stable-sorting by the payload
alone equals sorting by `rankedCmp` (payload then ordinal). -/
theorem stableSort_comap_fst_eq_ranked {cmp : α → α → Ordering} (hc : Lawful cmp)
    {b : List (α × Nat)} (hb : b.Pairwise (fun x y => x.2 < y.2)) :
    stableSort (fun x y => cmp x.1 y.1) b = stableSort (rankedCmp cmp) b := by
  have hcf : Lawful (fun x y : α × Nat => cmp x.1 y.1) := hc.comap Prod.fst
  have hr := hc.ranked
  have hnd : (b.map Prod.snd).Nodup := List.pairwise_map.mpr (hb.imp fun h => Nat.ne_of_lt h)
  have hperm := (stableSort_perm (fun x y => cmp x.1 y.1) b).trans (stableSort_perm (rankedCmp cmp) b).symm
  have hs : (stableSort (fun x y => cmp x.1 y.1) b).Pairwise (fun x y => rankedCmp cmp x y ≠ .gt) := by
    have hs1 := stableSort_sorted hcf b
    have htie : ∀ (x : α × Nat), ((stableSort (fun u v => cmp u.1 v.1) b).filter
        (fun q => cmp q.1 x.1 == .eq)).Pairwise (fun u v => u.2 < v.2) := by
      intro x
      rw [stableSort_filter_tied hcf x b]
      exact hb.sublist (List.filter_sublist)
    rw [List.pairwise_iff_getElem] at hs1 ⊢
    intro i j hi hj hij
    have hle := hs1 i j hi hj hij
    cases hcmp : cmp (stableSort (fun x y => cmp x.1 y.1) b)[i].1
        (stableSort (fun x y => cmp x.1 y.1) b)[j].1 with
    | lt => simp [rankedCmp, hcmp]
    | gt => exact absurd hcmp hle
    | eq =>
      have hlt : (stableSort (fun x y => cmp x.1 y.1) b)[i].2 <
          (stableSort (fun x y => cmp x.1 y.1) b)[j].2 := by
        let L := stableSort (fun u v => cmp u.1 v.1) b
        let x := L[i]
        have hfx : (L.filter (fun q => cmp q.1 x.1 == .eq)).Pairwise (fun u v => u.2 < v.2) := htie x
        have hdrop : L = L.take i ++ L[i] :: (L.drop (i + 1)) := by
          simp [List.take_append_drop]
        have hj' : j < L.length := hj
        have hjmem : L[j] ∈ L.drop (i + 1) := by
          have : j - (i + 1) < (L.drop (i + 1)).length := by simp; omega
          have hget : (L.drop (i + 1))[j - (i + 1)] = L[j] := by
            rw [List.getElem_drop]; congr 1; omega
          rw [← hget]
          exact List.getElem_mem this
        rw [hdrop, List.filter_append, List.filter_cons] at hfx
        have hxi : (cmp L[i].1 x.1 == .eq) = true := by simp [x, hc.refl]
        simp only [hxi, ↓reduceIte] at hfx
        have hcons := (List.pairwise_append.mp hfx).2.1
        have hxj : L[j] ∈ (L.drop (i + 1)).filter (fun q => cmp q.1 x.1 == .eq) := by
          refine List.mem_filter.mpr ⟨hjmem, ?_⟩
          have hsym := hc.eq_symm hcmp
          simpa [x] using hsym
        exact (List.pairwise_cons.mp hcons).1 L[j] hxj
      simp [rankedCmp, hcmp, Nat.compare_eq_lt.mpr hlt]
  refine eq_of_perm_of_sorted hr ?_ hperm hs (stableSort_sorted hr b)
  intro u hu v hv huv
  exact eq_of_mem_of_snd_eq hnd
    ((stableSort_perm _ b).mem_iff.mp hu)
    ((stableSort_perm _ b).mem_iff.mp hv)
    (rankedCmp_eq_ordinal huv)

private theorem pruned_flatten_map_snd_nodup {cmp : α → α → Ordering} (k : Nat) :
    ∀ (bs : List (List (α × Nat))),
      (bs.flatten.map Prod.snd).Nodup →
      ((bs.map fun b => (stableSort (rankedCmp cmp) b).take k).flatten.map Prod.snd).Nodup
  | [], _ => by simp
  | c :: cs, hnd => by
    simp only [List.flatten_cons, List.map_append] at hnd
    have ⟨hnd_c, hnd_cs, hdisj⟩ := List.nodup_append.mp hnd
    simp only [List.map_cons, List.flatten_cons, List.map_append]
    refine List.nodup_append.mpr ⟨?_, pruned_flatten_map_snd_nodup k cs hnd_cs, ?_⟩
    · exact ((List.take_sublist k _).map Prod.snd).nodup
        (((stableSort_perm _ c).map Prod.snd).nodup_iff.mpr hnd_c)
    · intro a ha b hb
      obtain ⟨e₁, he₁, rfl⟩ := List.mem_map.mp ha
      obtain ⟨e₂, he₂, rfl⟩ := List.mem_map.mp hb
      have hm₁ : e₁.2 ∈ c.map Prod.snd :=
        List.mem_map.mpr ⟨e₁, (stableSort_perm _ c).mem_iff.mp (List.mem_of_mem_take he₁), rfl⟩
      have hm₂ : e₂ ∈ cs.flatten := by
        rw [List.mem_flatten] at he₂
        obtain ⟨l, hl, hel⟩ := he₂
        rw [List.mem_map] at hl
        obtain ⟨d, hd, rfl⟩ := hl
        exact List.mem_flatten.mpr ⟨d, hd, (stableSort_perm _ d).mem_iff.mp (List.mem_of_mem_take hel)⟩
      exact hdisj e₁.2 hm₁ e₂.2 (List.mem_map.mpr ⟨e₂, hm₂, rfl⟩)

/-- Pruning any list of ordinal-disjoint buckets to each bucket's top `k` under `rankedCmp`,
flattening, and taking the top `k` equals taking the top `k` of the unpruned flattened buckets. -/
theorem take_stableSort_ranked_prune_flatten {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) :
    ∀ (buckets : List (List (α × Nat))),
      (buckets.flatten.map Prod.snd).Nodup →
      (stableSort (rankedCmp cmp)
          (buckets.map fun b => (stableSort (rankedCmp cmp) b).take k).flatten).take k =
        (stableSort (rankedCmp cmp) buckets.flatten).take k
  | [], _ => rfl
  | b :: bs, hnd => by
    have hr := hc.ranked
    rw [List.flatten_cons, List.map_append] at hnd
    have ⟨hnd_b, hnd_bs, hdisj⟩ := List.nodup_append.mp hnd
    have ih := take_stableSort_ranked_prune_flatten hc k bs hnd_bs
    let B := (stableSort (rankedCmp cmp) b).take k
    let Bs := (bs.map fun c => (stableSort (rankedCmp cmp) c).take k).flatten
    have hsub_Bs : ∀ x ∈ Bs, x ∈ bs.flatten := by
      intro x hx
      rw [List.mem_flatten] at hx
      obtain ⟨l, hl, hxl⟩ := hx
      rw [List.mem_map] at hl
      obtain ⟨c, hc_mem, rfl⟩ := hl
      exact List.mem_flatten.mpr ⟨c, hc_mem, (stableSort_perm _ c).mem_iff.mp (List.mem_of_mem_take hxl)⟩
    have hnd_Bs : (Bs.map Prod.snd).Nodup := pruned_flatten_map_snd_nodup k bs hnd_bs
    have hnd_BBs : ((B ++ Bs).map Prod.snd).Nodup := by
      rw [List.map_append]
      refine List.nodup_append.mpr ⟨?_, hnd_Bs, ?_⟩
      · exact ((List.take_sublist k _).map Prod.snd).nodup
          (((stableSort_perm _ b).map Prod.snd).nodup_iff.mpr hnd_b)
      · intro x hx y hy
        obtain ⟨e₁, he₁, rfl⟩ := List.mem_map.mp hx
        obtain ⟨e₂, he₂, rfl⟩ := List.mem_map.mp hy
        exact hdisj e₁.2
          (List.mem_map.mpr ⟨e₁, (stableSort_perm _ b).mem_iff.mp (List.mem_of_mem_take he₁), rfl⟩)
          e₂.2 (List.mem_map.mpr ⟨e₂, hsub_Bs e₂ he₂, rfl⟩)
    have hB_idem : (stableSort (rankedCmp cmp) B).take k = B := by
      have hsB : B.Pairwise (fun x y => rankedCmp cmp x y ≠ .gt) :=
        (stableSort_sorted hr b).sublist (List.take_sublist k _)
      rw [stableSort, List.mergeSort_of_pairwise (hsB.imp bne_gt_iff.mpr), List.take_take, Nat.min_self]
    rw [List.map_cons, List.flatten_cons, List.flatten_cons]
    calc (stableSort (rankedCmp cmp) (B ++ Bs)).take k
        = (stableSort (rankedCmp cmp) ((stableSort (rankedCmp cmp) B).take k
            ++ (stableSort (rankedCmp cmp) Bs).take k)).take k :=
            (take_stableSort_ranked_prune hc hnd_BBs k).symm
      _ = (stableSort (rankedCmp cmp) (B ++ (stableSort (rankedCmp cmp) bs.flatten).take k)).take k := by
            rw [hB_idem, ih]
      _ = (stableSort (rankedCmp cmp) (b ++ bs.flatten)).take k := by
            rw [← List.map_append] at hnd
            exact take_stableSort_ranked_prune hc hnd k

/-- **Hash-partitioned per-partition top-N with ordinal restoration (`merge_partition_top_n`).**
Splitting an indexed input into any disjoint order-preserving buckets (such as hash partitions
in `merge_partition`), pruning each bucket independently to its top `k`, restoring the global
ordinal order on the `≤ P · k` surviving candidates, and taking the final top `k` produces
exactly `topN cmp k xs`, including exact tie-break order. -/
theorem topN_partition_prune {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat)
    (xs : List α) (buckets : List (List (α × Nat)))
    (hperm : buckets.flatten.Perm (xs.zipIdx 0))
    (hmono : ∀ b ∈ buckets, b.Pairwise (fun x y => x.2 < y.2)) :
    let pruned := (buckets.map (topN (fun x y => cmp x.1 y.1) k)).flatten
    let restored := stableSort (fun x y => compare x.2 y.2) pruned
    topN cmp k (restored.map Prod.fst) = topN cmp k xs := by
  have hcf : Lawful (fun x y : α × Nat => cmp x.1 y.1) := hc.comap Prod.fst
  have hcn : Lawful (fun x y : α × Nat => compare x.2 y.2) := Lawful.nat.comap Prod.snd
  have hnd_zip : ((xs.zipIdx 0).map Prod.snd).Nodup := nodup_zipIdx_snd xs 0
  have hnd_flat : (buckets.flatten.map Prod.snd).Nodup :=
    (hperm.map Prod.snd).nodup_iff.mpr hnd_zip
  have hpruned_eq : (buckets.map (topN (fun x y => cmp x.1 y.1) k)).flatten =
      (buckets.map fun b => (stableSort (rankedCmp cmp) b).take k).flatten := by
    congr 1
    apply List.map_congr_left
    intro b hb
    rw [topN_eq_take hcf, stableSort_comap_fst_eq_ranked hc (hmono b hb)]
  dsimp only
  rw [hpruned_eq]
  let P := (buckets.map fun b => (stableSort (rankedCmp cmp) b).take k).flatten
  let Q := stableSort (fun x y => compare x.2 y.2) P
  have hnd_P : (P.map Prod.snd).Nodup := pruned_flatten_map_snd_nodup k buckets hnd_flat
  have hperm_QP : Q.Perm P := stableSort_perm _ P
  have hnd_Q : (Q.map Prod.snd).Nodup := (hperm_QP.map Prod.snd).nodup_iff.mpr hnd_P
  have hmono_Q : Q.Pairwise (fun a b => cmp a.1 b.1 = .eq → a.2 < b.2) := by
    have hsQ := stableSort_sorted hcn P
    refine (hsQ.and (List.pairwise_map.mp hnd_Q)).imp ?_
    rintro a b ⟨hle, hne⟩ _
    exact Nat.lt_of_le_of_ne (Nat.compare_ne_gt.mp hle) hne
  change topN cmp k (Q.map Prod.fst) = topN cmp k xs
  rw [topN_eq_take hc, topN_eq_take hc]
  rw [← map_fst_stableSort_of_tie_monotone hc hnd_Q hmono_Q, ← List.map_take]
  rw [stableSort_ranked_eq_of_perm hc hperm_QP hnd_Q]
  rw [take_stableSort_ranked_prune_flatten hc k buckets hnd_flat]
  rw [stableSort_ranked_eq_of_perm hc hperm hnd_flat]
  rw [List.map_take, ← stableSort_eq_map_ranked hc xs]

/-- **One heap per worker across its morsels (`MorselTopNStream`, `ColumnTopN`).** Each scan
worker keeps one bounded heap for all the morsels it claims — an arbitrary, not necessarily
contiguous, share of the input — and compares rows by `(keys, position)` (`rankedCmp`), the
position being the row's place in the input. The consumer sorts the workers' candidates by
`(keys, position)` and takes `k`. That is exactly `topN cmp k xs`, ties included, for every way
of dealing rows to workers: the workers' shares are any buckets whose union is the indexed
input. (Rust's `(morsel, row in morsel)` positions order rows as their input indices do, so
they compare exactly as the indices here.) With two contiguous shares this is `topN_merge`. -/
theorem topN_worker_heaps {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat)
    (xs : List α) (buckets : List (List (α × Nat)))
    (hperm : buckets.flatten.Perm (xs.zipIdx 0)) :
    ((stableSort (rankedCmp cmp)
        (buckets.map (topN (rankedCmp cmp) k)).flatten).take k).map Prod.fst = topN cmp k xs := by
  have hnd_flat : (buckets.flatten.map Prod.snd).Nodup :=
    (hperm.map Prod.snd).nodup_iff.mpr (nodup_zipIdx_snd xs 0)
  have heq : buckets.map (topN (rankedCmp cmp) k) =
      buckets.map fun b => (stableSort (rankedCmp cmp) b).take k :=
    List.map_congr_left fun b _ => topN_eq_take hc.ranked k b
  rw [heq, take_stableSort_ranked_prune_flatten hc k buckets hnd_flat,
    stableSort_ranked_eq_of_perm hc hperm hnd_flat, List.map_take, ← stableSort_eq_map_ranked hc xs,
    topN_eq_take hc]

end Merge

/-! ## Lazy admission (`BoundedTopN::try_push_lazy`) -/

section Lazy

variable {α : Type u}

/-- Whether `BoundedTopN::try_push` changes the heap when offered the ranked row `x`. -/
def topNAccepts (cmp : α → α → Ordering) (k : Nat) (heap : List (α × Nat)) (x : α × Nat) :
    Bool :=
  k != 0 && (decide (heap.length < k) ||
    match popMax (rankedCmp cmp) heap with
    | none => false
    | some (w, _) => rankedCmp cmp x w == .lt)

/-- The admission test of `BoundedTopN::try_push_lazy`: the candidate's keys are compared with
the worst retained row (`heap[0]`) by `compare_records` alone, without ordinals. The Rust caller
must pass keys describing the record that `materialize` returns; the model uses the record. -/
def topNAcceptsLazy (cmp : α → α → Ordering) (k : Nat) (heap : List (α × Nat)) (x : α) : Bool :=
  k != 0 && (decide (heap.length < k) ||
    match popMax (rankedCmp cmp) heap with
    | none => false
    | some (w, _) => cmp x w.1 == .lt)

/-- `BoundedTopN::try_push_lazy`: a row failing the key-only test is skipped without being
materialized (only `next_ordinal` advances); an accepted row goes through `try_push`. -/
def topNPushLazy (cmp : α → α → Ordering) (k : Nat) (heap : List (α × Nat)) (x : α × Nat) :
    List (α × Nat) :=
  if topNAcceptsLazy cmp k heap x.1 then topNPush cmp k heap x else heap

/-- A complete lazy `BoundedTopN` run (every row offered through `try_push_lazy`). -/
def topNLazy (cmp : α → α → Ordering) (k : Nat) (xs : List α) : List α :=
  topNFinish cmp (xs.zipIdx.foldl (topNPushLazy cmp k) [])

/-- **The ordinal can be dropped from the admission test.** If the worst retained row has a
smaller ordinal than the newcomer, `compare_ranked` says `Less` exactly when `compare_records`
does. -/
theorem rankedCmp_lt_iff_of_lt {cmp : α → α → Ordering} {x : α} {n : Nat} {w : α × Nat}
    (h : w.2 < n) : rankedCmp cmp (x, n) w = .lt ↔ cmp x w.1 = .lt := by
  simp only [rankedCmp, Ordering.then_eq_lt, Nat.compare_eq_lt]
  constructor
  · rintro (h1 | ⟨_, h2⟩)
    · exact h1
    · exact absurd h2 (Nat.lt_asymm h)
  · intro h1
    exact .inl h1

/-- **`try_push_lazy` decides acceptance exactly as `try_push`.** When every retained ordinal
is smaller than the newcomer's (always the case: ordinals are input positions), the key-only test
agrees with `try_push`'s ordinal-aware test. -/
theorem topNAcceptsLazy_eq {cmp : α → α → Ordering} {k : Nat} {heap : List (α × Nat)} {x : α}
    {n : Nat} (h : ∀ y ∈ heap, y.2 < n) :
    topNAcceptsLazy cmp k heap x = topNAccepts cmp k heap (x, n) := by
  unfold topNAcceptsLazy topNAccepts
  cases hpm : popMax (rankedCmp cmp) heap with
  | none => rfl
  | some wr =>
    obtain ⟨w, rest⟩ := wr
    have hw : w ∈ heap := (popMax_perm hpm).mem_iff.mpr List.mem_cons_self
    have e : (cmp x w.1 == .lt) = (rankedCmp cmp (x, n) w == .lt) := by
      rw [Bool.eq_iff_iff, beq_iff_eq, beq_iff_eq, rankedCmp_lt_iff_of_lt (h w hw)]
    simp only [e]

/-- A rejected row leaves the heap unchanged. -/
theorem topNPush_eq_self_of_not_accepts {cmp : α → α → Ordering} {k : Nat}
    {heap : List (α × Nat)} {x : α × Nat} (h : topNAccepts cmp k heap x = false) :
    topNPush cmp k heap x = heap := by
  unfold topNAccepts at h
  unfold topNPush
  by_cases hk : k = 0
  · rw [ite_eq_left hk]
  · rw [ite_eq_right hk]
    have hk' : (k != 0) = true := bne_iff_ne.mpr hk
    rw [hk', Bool.true_and, Bool.or_eq_false_iff] at h
    obtain ⟨hl, hm⟩ := h
    have hl' : ¬ heap.length < k := by simpa using hl
    rw [ite_eq_right hl']
    cases hpm : popMax (rankedCmp cmp) heap with
    | none => rfl
    | some wr =>
      obtain ⟨w, rest⟩ := wr
      rw [hpm] at hm
      have hm' : ¬ rankedCmp cmp x w = .lt := by simpa using hm
      simp only
      rw [ite_eq_right hm']

/-- Every row of the heap after `try_push` was in the heap before or is the new row. -/
theorem mem_topNPush {cmp : α → α → Ordering} {k : Nat} {heap : List (α × Nat)}
    {x y : α × Nat} (hy : y ∈ topNPush cmp k heap x) : y ∈ heap ∨ y = x := by
  unfold topNPush at hy
  by_cases hk : k = 0
  · rw [ite_eq_left hk] at hy; exact .inl hy
  · rw [ite_eq_right hk] at hy
    by_cases hl : heap.length < k
    · rw [ite_eq_left hl] at hy
      rcases List.mem_cons.mp hy with hy | hy
      · exact .inr hy
      · exact .inl hy
    · rw [ite_eq_right hl] at hy
      cases hpm : popMax (rankedCmp cmp) heap with
      | none => rw [hpm] at hy; exact .inl hy
      | some wr =>
        obtain ⟨w, rest⟩ := wr
        rw [hpm] at hy
        simp only at hy
        by_cases hlt : rankedCmp cmp x w = .lt
        · rw [ite_eq_left hlt] at hy
          rcases List.mem_cons.mp hy with hy | hy
          · exact .inr hy
          · exact .inl ((popMax_perm hpm).mem_iff.mpr (List.mem_cons_of_mem _ hy))
        · rw [ite_eq_right hlt] at hy
          exact .inl hy

/-- With ordinals from the input position, `try_push_lazy` and `try_push` take the same step. -/
theorem topNPushLazy_eq {cmp : α → α → Ordering} {k : Nat} {heap : List (α × Nat)}
    {x : α × Nat} (h : ∀ y ∈ heap, y.2 < x.2) :
    topNPushLazy cmp k heap x = topNPush cmp k heap x := by
  unfold topNPushLazy
  rw [topNAcceptsLazy_eq (n := x.2) h]
  by_cases ha : topNAccepts cmp k heap (x.1, x.2) = true
  · rw [ite_eq_left ha]
  · rw [ite_eq_right ha]
    exact (topNPush_eq_self_of_not_accepts (by simpa using ha)).symm

theorem foldl_topNPushLazy {cmp : α → α → Ordering} {k : Nat} :
    ∀ (xs : List α) (n : Nat) (heap : List (α × Nat)), (∀ y ∈ heap, y.2 < n) →
      (xs.zipIdx n).foldl (topNPushLazy cmp k) heap = (xs.zipIdx n).foldl (topNPush cmp k) heap
  | [], _, _, _ => rfl
  | x :: xs, n, heap, h => by
    rw [List.zipIdx_cons, List.foldl_cons, List.foldl_cons, topNPushLazy_eq (x := (x, n)) h]
    apply foldl_topNPushLazy xs (n + 1)
    intro y hy
    rcases mem_topNPush hy with hy | hy
    · exact Nat.lt_succ_of_lt (h y hy)
    · rw [hy]; exact Nat.lt_succ_self n

/-- **The lazy run equals the eager run**, hence it too returns the first `k` rows of the
stable sort. -/
theorem topNLazy_eq_take {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) (xs : List α) :
    topNLazy cmp k xs = (stableSort cmp xs).take k := by
  unfold topNLazy
  rw [foldl_topNPushLazy xs 0 [] (by simp)]
  exact topN_eq_take hc k xs

end Lazy

/-! ## Prefix sort (`PrefixSortEncoder::sort`)

Phase 1 (`encode_value`) is abstracted: each sort key contributes an encoded slot, a
completeness flag for its type tag and the full one-key comparison used on collisions. The
encoding is related to the comparison only through the hypotheses (H1)/(H2) of
`PrefixKey.Sound`. Phase 2 sorts row indices; the model sorts the `(record, row index)` pairs
`records.zipIdx` instead, and phase 3 (`opt_records[row_idx].take()`) is the projection
`map Prod.fst`, since entry `i` of the buffer stores row index `i`.
-/

section Prefix

variable {α : Type u} {β : Type v}

/-- `<[u8] as Ord>::cmp`: lexicographic byte order, a proper prefix sorts first. -/
def bytesCmp : List UInt8 → List UInt8 → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | a :: as, b :: bs => (compare a b).then (bytesCmp as bs)

theorem uint8_compare_eq (a b : UInt8) : compare a b = compare a.toNat b.toNat := by
  simp only [compare, compareOfLessAndEq, UInt8.lt_iff_toNat_lt, ← UInt8.toNat_inj]

theorem bytesCmp_self : ∀ s : List UInt8, bytesCmp s s = .eq
  | [] => rfl
  | a :: as => by
    rw [bytesCmp, uint8_compare_eq, Nat.compare_eq_eq.mpr rfl, bytesCmp_self as]
    rfl

theorem nat_compare_sub {m x y : Nat} (hx : x ≤ m) (hy : y ≤ m) :
    compare (m - x) (m - y) = compare y x := by
  rcases Nat.lt_trichotomy x y with h | h | h
  · rw [Nat.compare_eq_gt.mpr (by omega), Nat.compare_eq_gt.mpr h]
  · subst h; rw [Nat.compare_eq_eq.mpr rfl, Nat.compare_eq_eq.mpr rfl]
  · rw [Nat.compare_eq_lt.mpr (by omega), Nat.compare_eq_lt.mpr h]

/-- Complementing a byte (`!byte`) reverses the byte order. -/
theorem uint8_compare_not (a b : UInt8) : compare (~~~a) (~~~b) = compare b a := by
  have hs : UInt8.size = 256 := rfl
  have ha := a.toNat_lt
  have hb := b.toNat_lt
  rw [uint8_compare_eq, uint8_compare_eq, UInt8.toNat_not, UInt8.toNat_not]
  exact nat_compare_sub (by omega) (by omega)

theorem uint8_compare_swap (a b : UInt8) : (compare a b).swap = compare b a := by
  rw [uint8_compare_eq, uint8_compare_eq, Nat.compare_swap]

/-- **The `DESC` byte flip is sound on fixed-width slots.** Complementing every byte of two
equal-length slots reverses their lexicographic order. (Without equal lengths it fails:
`[] < [0]` but also `[] < [255]`.) -/
theorem bytesCmp_complement : ∀ (as bs : List UInt8), as.length = bs.length →
    bytesCmp (as.map (~~~·)) (bs.map (~~~·)) = (bytesCmp as bs).swap
  | [], [], _ => rfl
  | [], _ :: _, h => by simp at h
  | _ :: _, [], h => by simp at h
  | a :: as, b :: bs, h => by
    simp only [List.map_cons, bytesCmp]
    rw [bytesCmp_complement as bs (by simpa using h), Ordering.swap_then, uint8_compare_not,
      uint8_compare_swap]

/-- One sort key as seen by the prefix sort (phase 1 abstracted): the encoded key slot
(`encode_value`, already complemented for `DESC`), whether the slot's type tag is *complete*
(anything but string, datetime, host and HTTP request), and the full one-key comparison
`compare_records(a, b, [key], [direction])` used on collisions. -/
structure PrefixKey (α : Type u) where
  enc : α → List UInt8
  complete : α → Bool
  full : α → α → Ordering

/-- The encoding hypotheses for one key: (H1) distinct slots compare as the full key comparison
does; (H2) equal slots with a complete type tag mean the keys tie. -/
structure PrefixKey.Sound (pk : PrefixKey α) : Prop where
  h1 : ∀ a b, pk.enc a ≠ pk.enc b → bytesCmp (pk.enc a) (pk.enc b) = pk.full a b
  h2 : ∀ a b, pk.enc a = pk.enc b → pk.complete a = true → pk.full a b = .eq

/-- `encode_value(.., descending = true)`: every slot byte is complemented and the comparison is
reversed; the phase-2 tag test un-flips the tag, so completeness is unchanged. -/
def PrefixKey.desc (pk : PrefixKey α) : PrefixKey α where
  enc a := (pk.enc a).map (~~~·)
  complete := pk.complete
  full a b := (pk.full a b).swap

/-- (H1)/(H2) for an ascending key with fixed-width slots give (H1)/(H2) for its `DESC`
version. -/
theorem PrefixKey.Sound.desc {pk : PrefixKey α} (h : pk.Sound)
    (hw : ∀ a b, (pk.enc a).length = (pk.enc b).length) : pk.desc.Sound where
  h1 a b hne := by
    have hne' : pk.enc a ≠ pk.enc b := fun e => hne (by simp [PrefixKey.desc, e])
    simp only [PrefixKey.desc]
    rw [bytesCmp_complement _ _ (hw a b), h.h1 a b hne']
  h2 a b heq hcomp := by
    have heq' : pk.enc a = pk.enc b := by
      have := congrArg (List.map (~~~·)) heq
      simpa [PrefixKey.desc, List.map_map, Function.comp_def, UInt8.not_not] using this
    simp only [PrefixKey.desc] at hcomp ⊢
    rw [h.h2 a b heq' hcomp]
    rfl

/-- The per-key loop of the phase-2 index comparator in `PrefixSortEncoder::sort`: compare the
encoded slots and return a difference; on equal slots a complete tag moves on to the next key,
otherwise the full one-key `compare_records` decides unless it ties. -/
def phase2Keys : List (PrefixKey α) → α → α → Ordering
  | [], _, _ => .eq
  | pk :: pks, a, b =>
    let encoded := bytesCmp (pk.enc a) (pk.enc b)
    if encoded ≠ .eq then encoded
    else if pk.complete a then phase2Keys pks a b
    else
      let full := pk.full a b
      if full ≠ .eq then full else phase2Keys pks a b

/-- The phase-2 comparator on `(record, row index)` pairs: the keys, then `a.cmp(&b)` on the
row indices. -/
def phase2Cmp (pks : List (PrefixKey α)) (a b : α × Nat) : Ordering :=
  (phase2Keys pks a.1 b.1).then (compare a.2 b.2)

/-- Under (H1)/(H2) one step of the phase-2 loop is one step of `compare_records`. -/
theorem phase2Keys_cons {pk : PrefixKey α} (hpk : pk.Sound) (pks : List (PrefixKey α))
    (a b : α) : phase2Keys (pk :: pks) a b = (pk.full a b).then (phase2Keys pks a b) := by
  simp only [phase2Keys]
  generalize phase2Keys pks a b = r
  by_cases he : pk.enc a = pk.enc b
  · have hself : bytesCmp (pk.enc a) (pk.enc b) = .eq := by rw [he, bytesCmp_self]
    rw [hself]
    by_cases hcomp : pk.complete a = true
    · rw [hpk.h2 a b he hcomp]
      simp [hcomp, Ordering.then]
    · cases pk.full a b <;> simp [hcomp, Ordering.then]
  · rw [hpk.h1 a b he]
    by_cases hcomp : pk.complete a = true
    · cases pk.full a b <;> simp [hcomp, Ordering.then]
    · cases pk.full a b <;> simp [hcomp, Ordering.then]

theorem phase2Keys_eq {pks : List (PrefixKey α)} (hs : ∀ pk ∈ pks, pk.Sound) (a b : α) :
    phase2Keys pks a b = lexCmp (pks.map PrefixKey.full) a b := by
  induction pks with
  | nil => rfl
  | cons pk pks ih =>
    rw [phase2Keys_cons (hs pk List.mem_cons_self),
      ih (fun q hq => hs q (List.mem_cons_of_mem _ hq))]
    rfl

/-- **The phase-2 comparator is `compare_ranked`.** Under (H1)/(H2) for every key, comparing
`(record, row index)` pairs by encoded slots, collision fallbacks and the index tie-break is
exactly `compare_ranked` of `compare_records`. -/
theorem phase2Cmp_eq {pks : List (PrefixKey α)} (hs : ∀ pk ∈ pks, pk.Sound) :
    phase2Cmp pks = rankedCmp (lexCmp (pks.map PrefixKey.full)) := by
  funext a b
  simp only [phase2Cmp, rankedCmp, phase2Keys_eq hs]

/-- What `slice::sort_unstable_by` guarantees for a lawful comparator: a permutation sorted by
the comparator, in an unspecified order among ties. -/
structure SortSpec {γ : Type u} (sortU : (γ → γ → Ordering) → List γ → List γ) : Prop where
  perm : ∀ r l, (sortU r l).Perm l
  sorted : ∀ r l, Lawful r → (sortU r l).Pairwise (fun a b => r a b ≠ .gt)

theorem stableSort_sortSpec {γ : Type u} : SortSpec (stableSort (α := γ)) :=
  ⟨stableSort_perm, fun _ l hr => stableSort_sorted hr l⟩

/-- `PrefixSortEncoder::sort` with a given `threshold`, keys `pks` and phase-2 sorting
algorithm `sortU` (`sort_unstable_by`): at most one row is returned as is, fewer than
`threshold` rows take `direct_sort`, otherwise phases 1–3 run. -/
def prefixSort (sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat))
    (threshold : Nat) (pks : List (PrefixKey α)) (records : List α) : List α :=
  if records.length ≤ 1 then records
  else if records.length < threshold then stableSort (lexCmp (pks.map PrefixKey.full)) records
  else (sortU (phase2Cmp pks) records.zipIdx).map Prod.fst

/-- **The prefix sort is the stable sort.** If every key satisfies (H1)/(H2) and has a lawful
full comparison, then for every threshold and every correct — possibly unstable — phase-2
sorting algorithm, `PrefixSortEncoder::sort` returns the stable sort by `compare_records`. -/
theorem prefixSort_eq_stableSort
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {pks : List (PrefixKey α)} (hs : ∀ pk ∈ pks, pk.Sound)
    (hl : ∀ pk ∈ pks, Lawful pk.full) (threshold : Nat) (records : List α) :
    prefixSort sortU threshold pks records =
      stableSort (lexCmp (pks.map PrefixKey.full)) records := by
  have hlex : Lawful (lexCmp (pks.map PrefixKey.full)) := Lawful.lex (by
    intro c hc
    obtain ⟨pk, hpk, rfl⟩ := List.mem_map.mp hc
    exact hl pk hpk)
  unfold prefixSort
  by_cases h1 : records.length ≤ 1
  · rw [ite_eq_left h1]
    match records, h1 with
    | [], _ => exact List.mergeSort_nil.symm
    | [a], _ => exact (List.mergeSort_singleton a).symm
    | _ :: _ :: _, h => simp at h
  · rw [ite_eq_right h1]
    by_cases h2 : records.length < threshold
    · rw [ite_eq_left h2]
    · rw [ite_eq_right h2, phase2Cmp_eq hs]
      exact map_fst_eq_stableSort hlex (hU.perm _ _) (hU.sorted _ _ hlex.ranked)

/-- The collision fallback `compare_records(a, b, from_ref(key), &[direction])` is the one-key
comparator. -/
theorem compareRecords_single (cmpV : β → β → Ordering) (key : α → β) (d : Dir) :
    compareRecords cmpV [key] [d] = keyCmp cmpV key d := by
  funext a b
  simp only [compareRecords, keyCmps, lexCmp, List.headD_cons]
  cases keyCmp cmpV key d a b <;> rfl

/-- **Prefix sort = `direct_sort`.** If the collision fallbacks are the per-key
`compare_records` comparators of `sort_keys`/`orderings` (as in the Rust code) and
`compare_values` is lawful, then for every threshold and every correct phase-2 sorting algorithm
the prefix sort returns exactly what `direct_sort` returns. -/
theorem prefixSort_eq_directSort
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {cmpV : β → β → Ordering} (hV : Lawful cmpV) {keys : List (α → β)}
    {dirs : List Dir} {pks : List (PrefixKey α)}
    (hfull : pks.map PrefixKey.full = keyCmps cmpV keys dirs) (hs : ∀ pk ∈ pks, pk.Sound)
    (threshold : Nat) (records : List α) :
    prefixSort sortU threshold pks records = directSort cmpV keys dirs records := by
  have hl : ∀ pk ∈ pks, Lawful pk.full := fun pk hpk =>
    keyCmps_lawful hV keys dirs pk.full (hfull ▸ List.mem_map_of_mem (f := PrefixKey.full) hpk)
  rw [prefixSort_eq_stableSort hU hs hl, hfull]
  rfl

/-- **All three strategies agree.** For a lawful `compare_values`, keys with sound encodings
whose collision fallbacks are the per-key `compare_records`, every threshold, every correct
phase-2 sorting algorithm and every `LIMIT k`: the prefix sort returns `direct_sort`'s result,
and the eager and the lazy bounded heaps both return its first `k` rows. -/
theorem strategies_agree
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {cmpV : β → β → Ordering} (hV : Lawful cmpV) {keys : List (α → β)}
    {dirs : List Dir} {pks : List (PrefixKey α)}
    (hfull : pks.map PrefixKey.full = keyCmps cmpV keys dirs) (hs : ∀ pk ∈ pks, pk.Sound)
    (threshold k : Nat) (records : List α) :
    prefixSort sortU threshold pks records = directSort cmpV keys dirs records ∧
      topN (compareRecords cmpV keys dirs) k records =
        (directSort cmpV keys dirs records).take k ∧
      topNLazy (compareRecords cmpV keys dirs) k records =
        (directSort cmpV keys dirs records).take k :=
  ⟨prefixSort_eq_directSort hU hV hfull hs threshold records,
    topN_eq_take (compareRecords_lawful hV keys dirs) k records,
    topNLazy_eq_take (compareRecords_lawful hV keys dirs) k records⟩

end Prefix

/-! ## External merge sort (spill-to-disk `ORDER BY`, `src/execution/sort_spill.rs`)

A full `ORDER BY` whose input exceeds the memory budget (`BatchOrderByOperator::consume_and_sort`
on the batch pipeline, `sort_records` on the row pipeline) buffers consecutive input rows until
the budget is hit, sorts the buffered *chunk* into a *run* and writes it to disk, and finally
merges the runs k ways. The chunks are consecutive segments of the input, so `chunks.flatten` is the
whole input and run `i` holds the rows of chunk `i`.

* A run is produced by an unstable sort (`RowStore::sorted_order` in `columnar_sort.rs`, or
  `PrefixSortEncoder::sort`) over `(row, sequence number)` entries under the total order
  "compare the keys, then the sequence numbers" (`rankedCmp`); for any correct sorting
  algorithm (`SortSpec`) it is the stable sort of its chunk (`sortedRun_eq_stableSort`).
* The merge repeatedly emits the least head among the non-empty runs, the lowest run index
  winning ties, and advances that run (`selectMin`, `kWayMerge`). The binary heap of `Merger`,
  ordered by `(head row, run index)` (`Merger::before`), is abstracted by the list of runs: its entries are `runHeads`, and by
  `kWayMerge_heap_unique` the root of any correct min-heap is the entry `selectMin` returns.
* With more runs than the merge fan-in, consecutive groups of runs are first merged into one
  longer run each, group order preserved, and the pass repeats until one final merge emits the
  output (the loop of `SpilledRuns::into_merge`; `kWayMerge_pass`, `kWayMerge_multiPass`,
  `MergePasses`).

`externalSort_eq_stableSort` and `externalSort_passes` conclude that the output is exactly the
stable sort of the whole input. A run is modelled as the list of rows written and read back:
the on-disk value codec, memory accounting and I/O errors are not modelled.
-/

section ExternalSort

variable {α : Type u}

/-- **Emitting the least row first.** If `x` compares strictly below every row before it and not
above any row after it, the stable sort emits `x` first and sorts the remaining rows as if `x`
were absent. One step of the k-way merge has this shape: `x` is the head of the selected run,
`pre` the rows of the lower-indexed runs, `post` the rest. -/
theorem stableSort_cons_min {cmp : α → α → Ordering} (hc : Lawful cmp) {x : α}
    {pre post : List α} (hpre : ∀ a ∈ pre, cmp x a = .lt) (hpost : ∀ a ∈ post, cmp x a ≠ .gt) :
    stableSort cmp (pre ++ x :: post) = x :: stableSort cmp (pre ++ post) := by
  have hle : ∀ a ∈ pre ++ post, cmp x a ≠ .gt := by
    intro a ha
    rcases List.mem_append.mp ha with h | h
    · rw [hpre a h]; decide
    · exact hpost a h
  refine eq_of_perm_of_sorted_of_filter_tied hc ?_ (stableSort_sorted hc _) ?_ ?_
  · exact (stableSort_perm cmp _).trans
      (List.perm_middle.trans ((stableSort_perm cmp _).symm.cons x))
  · exact List.pairwise_cons.mpr
      ⟨fun b hb => hle b ((stableSort_perm cmp _).mem_iff.mp hb), stableSort_sorted hc _⟩
  · intro y
    rw [stableSort_filter_tied hc y, List.filter_cons, stableSort_filter_tied hc y]
    simp only [List.filter_append, List.filter_cons]
    by_cases hxy : (cmp x y == .eq) = true
    · have hnil : pre.filter (fun z => cmp z y == .eq) = [] := by
        rw [List.filter_eq_nil_iff]
        intro a ha hay
        have hxa := hc.eq_trans (by simpa using hxy) (hc.eq_symm (by simpa using hay))
        rw [hpre a ha] at hxa
        cases hxa
      simp only [hxy, ↓reduceIte, hnil, List.nil_append]
    · simp only [hxy, Bool.false_eq_true, ↓reduceIte]

/-- Stable-sorting consecutive segments of the input first does not change the stable sort of
the whole: every class of tied rows keeps its input order inside each segment, and the segments
stay in order. So the sorted runs of the chunks carry everything the final order needs. -/
theorem stableSort_flatten_map_stableSort {cmp : α → α → Ordering} (hc : Lawful cmp)
    (chunks : List (List α)) :
    stableSort cmp (chunks.map (stableSort cmp)).flatten = stableSort cmp chunks.flatten := by
  have hperm : ∀ cs : List (List α), ((cs.map (stableSort cmp)).flatten).Perm cs.flatten := by
    intro cs
    induction cs with
    | nil => exact List.Perm.refl _
    | cons c cs ih =>
      simp only [List.map_cons, List.flatten_cons]
      exact (stableSort_perm cmp c).append ih
  have hfilter : ∀ (y : α) (cs : List (List α)),
      (cs.map (stableSort cmp)).flatten.filter (fun z => cmp z y == .eq)
        = cs.flatten.filter (fun z => cmp z y == .eq) := by
    intro y cs
    induction cs with
    | nil => rfl
    | cons c cs ih =>
      simp only [List.map_cons, List.flatten_cons, List.filter_append]
      rw [stableSort_filter_tied hc y c, ih]
  refine eq_of_perm_of_sorted_of_filter_tied hc ?_ (stableSort_sorted hc _)
    (stableSort_sorted hc _) ?_
  · exact (stableSort_perm cmp _).trans ((hperm chunks).trans (stableSort_perm cmp _).symm)
  · intro y
    rw [stableSort_filter_tied hc y, stableSort_filter_tied hc y, hfilter y chunks]

/-- The root of the merge heap, computed on the list of runs: the head of the run to read next,
paired with that run's index. Among the non-empty runs it is the one whose head is least under
`cmp`; a run is displaced only by a strictly smaller head (`cmp x m = Greater`), so the lowest
run index wins every tie. `none` when every run is exhausted. -/
def selectMin (cmp : α → α → Ordering) : List (List α) → Option (α × Nat)
  | [] => none
  | [] :: rs => (selectMin cmp rs).map fun m => (m.1, m.2 + 1)
  | (x :: _) :: rs =>
    match selectMin cmp rs with
    | none => some (x, 0)
    | some m => if cmp x m.1 = .gt then some (m.1, m.2 + 1) else some (x, 0)

/-- The k-way merge loop with an explicit step bound: pop the selected head, emit it, advance
its run in place (`modify i tail`, so every run keeps its index), and repeat until no run has a
row left. -/
def kWayMergeFuel (cmp : α → α → Ordering) : Nat → List (List α) → List α
  | 0, _ => []
  | fuel + 1, runs =>
    match selectMin cmp runs with
    | none => []
    | some (x, i) => x :: kWayMergeFuel cmp fuel (runs.modify i List.tail)

/-- The k-way merge of the external `ORDER BY`: repeatedly emit the least head among the
non-empty runs, lowest run index on ties, until every run is exhausted. Every step emits one
row, so the total number of rows bounds the number of steps. -/
def kWayMerge (cmp : α → α → Ordering) (runs : List (List α)) : List α :=
  kWayMergeFuel cmp runs.flatten.length runs

/-- No run is selected exactly when every run is exhausted. -/
theorem selectMin_eq_none {cmp : α → α → Ordering} :
    ∀ {runs : List (List α)}, selectMin cmp runs = none ↔ ∀ r ∈ runs, r = []
  | [] => by simp [selectMin]
  | [] :: rs => by
    simp only [selectMin, Option.map_eq_none_iff, List.mem_cons, forall_eq_or_imp, true_and]
    exact selectMin_eq_none
  | (x :: t) :: rs => by
    simp only [selectMin]
    split
    · simp
    · split <;> simp

/-- **What `selectMin` selects.** Run `i` starts with the selected head `x`, which is strictly
below the head of every earlier run and not above the head of any later run. -/
theorem selectMin_spec {cmp : α → α → Ordering} (hc : Lawful cmp) :
    ∀ {runs : List (List α)} {x : α} {i : Nat}, selectMin cmp runs = some (x, i) →
      ∃ pre t post, runs = pre ++ (x :: t) :: post ∧ pre.length = i ∧
        (∀ r ∈ pre, ∀ a ∈ r.head?, cmp x a = .lt) ∧ (∀ r ∈ post, ∀ a ∈ r.head?, cmp x a ≠ .gt)
  | [], _, _, h => by simp [selectMin] at h
  | [] :: rs, x, i, h => by
    simp only [selectMin, Option.map_eq_some_iff] at h
    obtain ⟨⟨y, j⟩, hm, heq⟩ := h
    simp only [Prod.mk.injEq] at heq
    obtain ⟨rfl, rfl⟩ := heq
    obtain ⟨pre, t, post, rfl, rfl, hpre, hpost⟩ := selectMin_spec hc hm
    refine ⟨[] :: pre, t, post, rfl, rfl, ?_, hpost⟩
    intro r hr a ha
    rcases List.mem_cons.mp hr with rfl | hr
    · simp at ha
    · exact hpre r hr a ha
  | (y :: t) :: rs, x, i, h => by
    simp only [selectMin] at h
    split at h
    · rename_i hnone
      simp only [Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      refine ⟨[], t, rs, rfl, rfl, by simp, ?_⟩
      intro r hr a ha
      rw [selectMin_eq_none.mp hnone r hr] at ha
      simp at ha
    · rename_i m hm
      obtain ⟨z, j⟩ := m
      obtain ⟨pre, t', post, hrs, hlen, hpre, hpost⟩ := selectMin_spec hc hm
      split at h
      · rename_i hgt
        simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        refine ⟨(y :: t) :: pre, t', post, by rw [hrs]; rfl, by simp [hlen], ?_, hpost⟩
        intro r hr a ha
        rcases List.mem_cons.mp hr with rfl | hr
        · simp only [List.head?_cons, Option.mem_def, Option.some.injEq] at ha
          subst ha
          exact hc.gt_iff_lt.mp hgt
        · exact hpre r hr a ha
      · rename_i hngt
        simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        refine ⟨[], t, rs, rfl, rfl, by simp, ?_⟩
        intro r hr a ha
        rw [hrs] at hr
        rcases List.mem_append.mp hr with hr | hr
        · exact hc.le_trans _ _ _ hngt (by rw [hpre r hr a ha]; decide)
        · rcases List.mem_cons.mp hr with rfl | hr
          · simp only [List.head?_cons, Option.mem_def, Option.some.injEq] at ha
            subst ha
            exact hngt
          · exact hc.le_trans _ _ _ hngt (hpost r hr a ha)

/-- Advancing the selected run drops its head and leaves every other run in place. -/
theorem modify_tail_append (pre : List (List α)) (x : α) (t : List α) (post : List (List α)) :
    (pre ++ (x :: t) :: post).modify pre.length List.tail = pre ++ t :: post := by
  induction pre with
  | nil => rfl
  | cons p pre ih =>
    rw [List.cons_append, List.length_cons, List.modify_succ_cons, ih]
    rfl

/-- Every row of a sorted run is at or above the run's head. -/
theorem head_le_of_mem_sorted {cmp : α → α → Ordering} (hc : Lawful cmp) {r : List α}
    (hs : r.Pairwise (fun a b => cmp a b ≠ .gt)) {a : α} (ha : a ∈ r) :
    ∃ b, b ∈ r.head? ∧ cmp b a ≠ .gt := by
  cases r with
  | nil => exact absurd ha List.not_mem_nil
  | cons b t =>
    refine ⟨b, rfl, ?_⟩
    rcases List.mem_cons.mp ha with rfl | ha
    · rw [hc.refl]; decide
    · exact (List.pairwise_cons.mp hs).1 a ha

/-- The merge loop over sorted runs, given at least one step per row, is the stable sort of the
runs' concatenation: the step bound never cuts the merge short. -/
theorem kWayMergeFuel_eq_stableSort {cmp : α → α → Ordering} (hc : Lawful cmp) :
    ∀ (fuel : Nat) (runs : List (List α)), runs.flatten.length ≤ fuel →
      (∀ r ∈ runs, r.Pairwise (fun a b => cmp a b ≠ .gt)) →
      kWayMergeFuel cmp fuel runs = stableSort cmp runs.flatten
  | 0, runs, hlen, _ => by
    rw [List.eq_nil_of_length_eq_zero (Nat.le_zero.mp hlen)]
    exact List.mergeSort_nil.symm
  | fuel + 1, runs, hlen, hs => by
    rw [kWayMergeFuel]
    cases hsel : selectMin cmp runs with
    | none =>
      rw [List.flatten_eq_nil_iff.mpr (selectMin_eq_none.mp hsel)]
      exact List.mergeSort_nil.symm
    | some w =>
      obtain ⟨x, i⟩ := w
      obtain ⟨pre, t, post, rfl, rfl, hpre, hpost⟩ := selectMin_spec hc hsel
      have hrun : (x :: t).Pairwise (fun a b => cmp a b ≠ .gt) := hs _ (by simp)
      have hs' : ∀ r ∈ pre ++ t :: post, r.Pairwise (fun a b => cmp a b ≠ .gt) := by
        intro r hr
        rcases List.mem_append.mp hr with h | h
        · exact hs r (List.mem_append_left _ h)
        · rcases List.mem_cons.mp h with rfl | h
          · exact (List.pairwise_cons.mp hrun).2
          · exact hs r (List.mem_append_right _ (List.mem_cons_of_mem _ h))
      have hlen' : (pre ++ t :: post).flatten.length ≤ fuel := by
        simp only [List.flatten_append, List.flatten_cons, List.length_append,
          List.length_cons] at hlen ⊢
        omega
      have e₁ : (pre ++ (x :: t) :: post).flatten = pre.flatten ++ x :: (t ++ post.flatten) := by
        simp
      have e₂ : (pre ++ t :: post).flatten = pre.flatten ++ (t ++ post.flatten) := by simp
      simp only
      rw [modify_tail_append, kWayMergeFuel_eq_stableSort hc fuel _ hlen' hs', e₁, e₂]
      symm
      apply stableSort_cons_min hc
      · intro a ha
        obtain ⟨r, hr, har⟩ := List.mem_flatten.mp ha
        obtain ⟨b, hb, hba⟩ := head_le_of_mem_sorted hc (hs r (List.mem_append_left _ hr)) har
        exact hc.lt_of_lt_of_le x b a (hpre r hr b hb) hba
      · intro a ha
        rcases List.mem_append.mp ha with ha | ha
        · exact (List.pairwise_cons.mp hrun).1 a ha
        · obtain ⟨r, hr, har⟩ := List.mem_flatten.mp ha
          obtain ⟨b, hb, hba⟩ := head_le_of_mem_sorted hc
            (hs r (List.mem_append_right _ (List.mem_cons_of_mem _ hr))) har
          exact hc.le_trans x b a (hpost r hr b hb) hba

/-- **Workhorse: merging sorted runs is the stable sort.** For a lawful comparator and runs that
are each sorted, the k-way merge with the lowest-run-index tie-break returns the stable sort of
the runs' concatenation: a sorted permutation in which every class of tied rows keeps the order
of `runs.flatten` — run order first, then position inside the run. -/
theorem kWayMerge_eq_stableSort_of_sorted {cmp : α → α → Ordering} (hc : Lawful cmp)
    {runs : List (List α)} (hs : ∀ r ∈ runs, r.Pairwise (fun a b => cmp a b ≠ .gt)) :
    kWayMerge cmp runs = stableSort cmp runs.flatten :=
  kWayMergeFuel_eq_stableSort hc _ runs (Nat.le_refl _) hs

/-- The merge of sorted runs is sorted, so a merged run can feed a later merge pass. -/
theorem kWayMerge_sorted {cmp : α → α → Ordering} (hc : Lawful cmp) {runs : List (List α)}
    (hs : ∀ r ∈ runs, r.Pairwise (fun a b => cmp a b ≠ .gt)) :
    (kWayMerge cmp runs).Pairwise (fun a b => cmp a b ≠ .gt) := by
  rw [kWayMerge_eq_stableSort_of_sorted hc hs]
  exact stableSort_sorted hc _

/-- A single sorted run merges to itself: carrying a lone run over to the next pass unmerged is
the same as merging a group of one. -/
theorem kWayMerge_singleton {cmp : α → α → Ordering} (hc : Lawful cmp) {r : List α}
    (hs : r.Pairwise (fun a b => cmp a b ≠ .gt)) : kWayMerge cmp [r] = r := by
  rw [kWayMerge_eq_stableSort_of_sorted hc (by simpa using hs), List.flatten_singleton,
    stableSort, List.mergeSort_of_pairwise (hs.imp bne_gt_iff.mpr)]

/-- **External merge sort is the stable sort.** Cut the input into consecutive chunks, sort
every chunk into a run with ties in input order, and k-way merge the runs with the
lowest-run-index tie-break: the output is exactly the stable sort of the whole input, for every
chunking (every memory budget) and any number of runs. -/
theorem kWayMerge_eq_stableSort {cmp : α → α → Ordering} (hc : Lawful cmp)
    (chunks : List (List α)) :
    kWayMerge cmp (chunks.map (stableSort cmp)) = stableSort cmp chunks.flatten := by
  rw [kWayMerge_eq_stableSort_of_sorted hc, stableSort_flatten_map_stableSort hc]
  intro r hr
  obtain ⟨c, _, rfl⟩ := List.mem_map.mp hr
  exact stableSort_sorted hc c

/-- **One intermediate merge pass changes nothing.** Splitting sorted runs into consecutive
groups (of any sizes — the merge fan-in), merging each group into one longer run and merging
those runs in group order gives the same output as merging all the runs at once. -/
theorem kWayMerge_pass {cmp : α → α → Ordering} (hc : Lawful cmp)
    {groups : List (List (List α))}
    (hs : ∀ g ∈ groups, ∀ r ∈ g, r.Pairwise (fun a b => cmp a b ≠ .gt)) :
    kWayMerge cmp (groups.map (kWayMerge cmp)) = kWayMerge cmp groups.flatten := by
  have hmap : groups.map (kWayMerge cmp) = (groups.map List.flatten).map (stableSort cmp) := by
    rw [List.map_map]
    exact List.map_congr_left fun g hg => kWayMerge_eq_stableSort_of_sorted hc (hs g hg)
  rw [hmap, kWayMerge_eq_stableSort hc, ← List.flatten_flatten,
    kWayMerge_eq_stableSort_of_sorted hc]
  intro r hr
  obtain ⟨g, hg, hrg⟩ := List.mem_flatten.mp hr
  exact hs g hg r hrg

/-- **Multi-pass merging is the stable sort.** With more runs than the merge fan-in, consecutive
groups of runs are merged into one run each and the merged runs are merged again; the output is
still the stable sort of the whole input, for every grouping of the chunks. -/
theorem kWayMerge_multiPass {cmp : α → α → Ordering} (hc : Lawful cmp)
    (groups : List (List (List α))) :
    kWayMerge cmp (groups.map fun g => kWayMerge cmp (g.map (stableSort cmp)))
      = stableSort cmp groups.flatten.flatten := by
  have hmap : (groups.map fun g => kWayMerge cmp (g.map (stableSort cmp)))
      = (groups.map List.flatten).map (stableSort cmp) := by
    rw [List.map_map]
    exact List.map_congr_left fun g _ => kWayMerge_eq_stableSort hc g
  rw [hmap, kWayMerge_eq_stableSort hc, List.flatten_flatten]

/-- Any number of intermediate merge passes: `MergePasses cmp runs final` holds when `final` is
reached from `runs` by repeatedly splitting the current runs into consecutive groups (of any
sizes) and replacing every group by its merge, group order preserved. `final` is what the last
merge reads. -/
inductive MergePasses (cmp : α → α → Ordering) : List (List α) → List (List α) → Prop where
  | done (runs : List (List α)) : MergePasses cmp runs runs
  | pass (groups : List (List (List α))) {final : List (List α)} :
      MergePasses cmp (groups.map (kWayMerge cmp)) final → MergePasses cmp groups.flatten final

/-- **Any number of merge passes is the stable sort.** However many intermediate passes reduce
the sorted runs, and however each pass groups them, the final merge emits the stable sort of
the runs' concatenation. -/
theorem kWayMerge_passes {cmp : α → α → Ordering} (hc : Lawful cmp) {runs final : List (List α)}
    (hp : MergePasses cmp runs final)
    (hs : ∀ r ∈ runs, r.Pairwise (fun a b => cmp a b ≠ .gt)) :
    kWayMerge cmp final = stableSort cmp runs.flatten := by
  induction hp with
  | done runs => exact kWayMerge_eq_stableSort_of_sorted hc hs
  | pass groups _ ih =>
    have hg : ∀ g ∈ groups, ∀ r ∈ g, r.Pairwise (fun a b => cmp a b ≠ .gt) :=
      fun g hg r hr => hs r (List.mem_flatten.mpr ⟨g, hg, hr⟩)
    have hs' : ∀ r ∈ groups.map (kWayMerge cmp), r.Pairwise (fun a b => cmp a b ≠ .gt) := by
      intro r hr
      obtain ⟨g, hgm, rfl⟩ := List.mem_map.mp hr
      exact kWayMerge_sorted hc (hg g hgm)
    rw [ih hs', ← kWayMerge_eq_stableSort_of_sorted hc hs', kWayMerge_pass hc hg,
      kWayMerge_eq_stableSort_of_sorted hc hs]

/-- **A run sorted by `(key, sequence number)` is the stable sort of its chunk.** Any correct —
possibly unstable — sorting algorithm (`sort_unstable_by`) applied to a chunk's
`(row, sequence number)` entries under "compare the keys, then the sequence numbers" yields,
once the sequence numbers are dropped, the stable sort of the chunk — whatever number `k` the
chunk's first row carries (numbering per chunk or across the whole input). -/
theorem sortedRun_eq_stableSort
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {cmp : α → α → Ordering} (hc : Lawful cmp) (c : List α) (k : Nat) :
    (sortU (rankedCmp cmp) (c.zipIdx k)).map Prod.fst = stableSort cmp c := by
  have hr := hc.ranked
  have heq : sortU (rankedCmp cmp) (c.zipIdx k) = stableSort (rankedCmp cmp) (c.zipIdx k) := by
    refine eq_of_perm_of_sorted hr ?_ ((hU.perm _ _).trans (stableSort_perm _ _).symm)
      (hU.sorted _ _ hr) (stableSort_sorted hr _)
    intro a ha b hb hab
    exact zipIdx_ext ((hU.perm _ _).mem_iff.mp ha) ((stableSort_perm _ _).mem_iff.mp hb)
      (rankedCmp_eq_ordinal hab)
  have hmono : (c.zipIdx k).Pairwise (fun a b : α × Nat => cmp a.1 b.1 = .eq → a.2 < b.2) :=
    (zipIdx_pairwise_snd_lt c k).imp fun {a b} h (_ : cmp a.1 b.1 = .eq) => h
  rw [heq, map_fst_stableSort_of_tie_monotone hc (nodup_zipIdx_snd c k) hmono,
    List.zipIdx_map_fst]

/-- The external `ORDER BY` end to end: every chunk's rows are tagged with their sequence
numbers, sorted with the run sorter `sortU` (`sort_unstable_by`) under "compare the keys, then
the sequence numbers" and written as a run without the tags; the runs are then k-way merged in
chunk order. -/
def externalSort (cmp : α → α → Ordering)
    (sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat))
    (chunks : List (List α)) : List α :=
  kWayMerge cmp (chunks.map fun c => (sortU (rankedCmp cmp) c.zipIdx).map Prod.fst)

/-- The runs written by `externalSort` are the stable sorts of the chunks. -/
theorem externalSort_runs
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {cmp : α → α → Ordering} (hc : Lawful cmp) (chunks : List (List α)) :
    (chunks.map fun c => (sortU (rankedCmp cmp) c.zipIdx).map Prod.fst)
      = chunks.map (stableSort cmp) :=
  List.map_congr_left fun c _ => sortedRun_eq_stableSort hU hc c 0

/-- **The external sort is the stable sort.** For a lawful comparator, every correct — possibly
unstable — run sorter and every chunking of the input (every memory budget), sorting the chunks
into runs and k-way merging the runs returns exactly the stable sort of the whole input: what
`direct_sort` returns when everything fits in memory. -/
theorem externalSort_eq_stableSort
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {cmp : α → α → Ordering} (hc : Lawful cmp) (chunks : List (List α)) :
    externalSort cmp sortU chunks = stableSort cmp chunks.flatten := by
  rw [externalSort, externalSort_runs hU hc, kWayMerge_eq_stableSort hc]

/-- **The external sort with any number of merge passes is the stable sort.** Whatever
intermediate passes (`MergePasses`) reduce the runs of `externalSort` before the final merge,
the output is the stable sort of the whole input. -/
theorem externalSort_passes
    {sortU : ((α × Nat) → (α × Nat) → Ordering) → List (α × Nat) → List (α × Nat)}
    (hU : SortSpec sortU) {cmp : α → α → Ordering} (hc : Lawful cmp) {chunks : List (List α)}
    {final : List (List α)}
    (hp : MergePasses cmp
      (chunks.map fun c => (sortU (rankedCmp cmp) c.zipIdx).map Prod.fst) final) :
    kWayMerge cmp final = stableSort cmp chunks.flatten := by
  rw [externalSort_runs hU hc] at hp
  rw [kWayMerge_passes hc hp, stableSort_flatten_map_stableSort hc]
  intro r hr
  obtain ⟨c, _, rfl⟩ := List.mem_map.mp hr
  exact stableSort_sorted hc c

/-- The output of `topN` is sorted under `cmp`. -/
theorem topN_sorted {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat) (xs : List α) :
    (topN cmp k xs).Pairwise (fun a b => cmp a b ≠ .gt) := by
  rw [topN_eq_take hc]
  exact (stableSort_sorted hc xs).sublist (List.take_sublist k _)

/-- **Mid-stream `ColumnTopN` spill to external runs is exact.** When `BatchOrderByOperator`
exceeds its memory budget mid-stream under `LIMIT k` (`ColumnTopN::into_sorted_run` ->
`SpilledRuns`), flushing the bounded top-`k` heap's prefix `topN cmp k xs` as run 0, sorting
every subsequent chunk `suffixChunks` into a sorted run, k-way merging all runs with the
lowest-run-index tie-break, and taking the first `k` rows produces the exact same top `k` rows
(including tie order) as sorting the entire input `xs ++ suffixChunks.flatten` in memory. -/
theorem topNSpillToRuns_eq_take {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat)
    (xs : List α) (suffixChunks : List (List α)) :
    (kWayMerge cmp (topN cmp k xs :: suffixChunks.map (stableSort cmp))).take k =
      (stableSort cmp (xs ++ suffixChunks.flatten)).take k := by
  have hsorted_top : (topN cmp k xs).Pairwise (fun a b => cmp a b ≠ .gt) := topN_sorted hc k xs
  have htop_fixed : stableSort cmp (topN cmp k xs) = topN cmp k xs := by
    rw [stableSort, List.mergeSort_of_pairwise (hsorted_top.imp bne_gt_iff.mpr)]
  have hruns : topN cmp k xs :: suffixChunks.map (stableSort cmp) =
      (topN cmp k xs :: suffixChunks).map (stableSort cmp) := by
    simp [htop_fixed]
  rw [hruns, kWayMerge_eq_stableSort hc, List.flatten_cons, ← topN_eq_take hc,
    ← topN_merge hc k (topN cmp k xs) suffixChunks.flatten, topN_idem hc k xs,
    topN_merge hc k xs suffixChunks.flatten, topN_eq_take hc]

/-- **Multi-pass k-way merge after mid-stream `ColumnTopN` spill is exact.** Whatever
intermediate merge passes (`MergePasses`) reduce `topN cmp k xs :: suffixChunks.map (stableSort cmp)`
into `final`, taking the first `k` rows of `kWayMerge cmp final` yields the exact top `k` of
`xs ++ suffixChunks.flatten`. -/
theorem topNSpillToRuns_passes {cmp : α → α → Ordering} (hc : Lawful cmp) (k : Nat)
    (xs : List α) (suffixChunks : List (List α)) {final : List (List α)}
    (hp : MergePasses cmp (topN cmp k xs :: suffixChunks.map (stableSort cmp)) final) :
    (kWayMerge cmp final).take k =
      (stableSort cmp (xs ++ suffixChunks.flatten)).take k := by
  have hs : ∀ r ∈ topN cmp k xs :: suffixChunks.map (stableSort cmp),
      r.Pairwise (fun a b => cmp a b ≠ .gt) := by
    intro r hr
    rcases List.mem_cons.mp hr with rfl | hr
    · exact topN_sorted hc k xs
    · obtain ⟨c, _, rfl⟩ := List.mem_map.mp hr
      exact stableSort_sorted hc c
  rw [kWayMerge_passes hc hp hs, ← kWayMerge_eq_stableSort_of_sorted hc hs]
  exact topNSpillToRuns_eq_take hc k xs suffixChunks

/-- The entries of the merge heap: the head of every non-empty run, tagged with its run
index. -/
def runHeads : List (List α) → List (α × Nat)
  | [] => []
  | [] :: rs => (runHeads rs).map fun e => (e.1, e.2 + 1)
  | (x :: _) :: rs => (x, 0) :: (runHeads rs).map fun e => (e.1, e.2 + 1)

/-- `(x, i)` is a heap entry exactly when run `i` is non-empty with head `x`. -/
theorem mem_runHeads : ∀ {runs : List (List α)} {x : α} {i : Nat},
    (x, i) ∈ runHeads runs ↔ ∃ t, runs[i]? = some (x :: t)
  | [], x, i => by simp [runHeads]
  | [] :: rs, x, 0 => by simp [runHeads]
  | [] :: rs, x, i + 1 => by
    simp [runHeads, mem_runHeads (runs := rs) (x := x) (i := i)]
  | (y :: t) :: rs, x, 0 => by simp [runHeads, eq_comm]
  | (y :: t) :: rs, x, i + 1 => by
    simp [runHeads, mem_runHeads (runs := rs) (x := x) (i := i)]

/-- Heap entries carry strictly increasing run indices. -/
theorem runHeads_pairwise_snd_lt : ∀ runs : List (List α),
    (runHeads runs).Pairwise (fun a b => a.2 < b.2)
  | [] => List.Pairwise.nil
  | [] :: rs => by
    rw [runHeads, List.pairwise_map]
    exact (runHeads_pairwise_snd_lt rs).imp fun h => Nat.succ_lt_succ h
  | (x :: _) :: rs => by
    rw [runHeads, List.pairwise_cons, List.pairwise_map]
    refine ⟨?_, (runHeads_pairwise_snd_lt rs).imp fun h => Nat.succ_lt_succ h⟩
    intro b hb
    obtain ⟨e, _, rfl⟩ := List.mem_map.mp hb
    exact Nat.succ_pos _

/-- The run indices of the heap entries are distinct: each run has at most one entry. -/
theorem runHeads_nodup (runs : List (List α)) : ((runHeads runs).map Prod.snd).Nodup :=
  List.pairwise_map.mpr ((runHeads_pairwise_snd_lt runs).imp fun h => Nat.ne_of_lt h)

/-- The selected `(head, run index)` pair is a heap entry. -/
theorem selectMin_mem {cmp : α → α → Ordering} (hc : Lawful cmp) {runs : List (List α)}
    {w : α × Nat} (h : selectMin cmp runs = some w) : w ∈ runHeads runs := by
  obtain ⟨x, i⟩ := w
  obtain ⟨pre, t, post, rfl, rfl, -, -⟩ := selectMin_spec hc h
  exact mem_runHeads.mpr ⟨t, by simp⟩

/-- The selected pair is a minimum of the heap entries under the heap's order — head key, then
run index (`rankedCmp`). -/
theorem selectMin_min {cmp : α → α → Ordering} (hc : Lawful cmp) {runs : List (List α)}
    {w : α × Nat} (h : selectMin cmp runs = some w) :
    ∀ y ∈ runHeads runs, rankedCmp cmp w y ≠ .gt := by
  obtain ⟨x, i⟩ := w
  obtain ⟨pre, t, post, rfl, rfl, hpre, hpost⟩ := selectMin_spec hc h
  rintro ⟨a, j⟩ hy
  obtain ⟨t', ht'⟩ := mem_runHeads.mp hy
  rw [rankedCmp, Lawful.then_ne_gt]
  rcases Nat.lt_trichotomy j pre.length with hj | hj | hj
  · rw [List.getElem?_append_left hj] at ht'
    exact .inl (hpre _ (List.mem_of_getElem? ht') a rfl)
  · subst hj
    simp only [List.getElem?_append_right (Nat.le_refl _), Nat.sub_self, List.getElem?_cons_zero,
      Option.some.injEq, List.cons.injEq] at ht'
    obtain ⟨rfl, -⟩ := ht'
    exact .inr ⟨hc.refl _, by rw [Nat.compare_eq_eq.mpr rfl]; decide⟩
  · rw [List.getElem?_append_right (Nat.le_of_lt hj)] at ht'
    obtain ⟨n, hn⟩ : ∃ n, j - pre.length = n + 1 := ⟨j - pre.length - 1, by omega⟩
    rw [hn, List.getElem?_cons_succ] at ht'
    have hle := hpost _ (List.mem_of_getElem? ht') a rfl
    have hij : compare pre.length j ≠ .gt := by rw [Nat.compare_ne_gt]; omega
    cases hxa : cmp x a with
    | lt => exact .inl rfl
    | eq => exact .inr ⟨rfl, hij⟩
    | gt => exact absurd hxa hle

/-- **The merge heap is faithful.** Run indices are distinct, so the heap entries have a unique
minimum under "head key, then run index" (`rankedCmp`): any entry that no other entry is below —
such as the root of a correct binary min-heap keyed by `(head key, run index)` — is exactly the
`(head, run)` pair that the list-based selection `selectMin` pops. -/
theorem kWayMerge_heap_unique {cmp : α → α → Ordering} (hc : Lawful cmp) {runs : List (List α)}
    {m : α × Nat} (hm : m ∈ runHeads runs)
    (hmin : ∀ y ∈ runHeads runs, rankedCmp cmp m y ≠ .gt) : selectMin cmp runs = some m := by
  cases hsel : selectMin cmp runs with
  | none =>
    exfalso
    obtain ⟨x, i⟩ := m
    obtain ⟨t, ht⟩ := mem_runHeads.mp hm
    exact absurd (selectMin_eq_none.mp hsel _ (List.mem_of_getElem? ht)) (by simp)
  | some w =>
    have hw := selectMin_mem hc hsel
    have heq := hc.ranked.eq_of_le_of_le (hmin w hw) (selectMin_min hc hsel m hm)
    rw [eq_of_mem_of_snd_eq (runHeads_nodup runs) hm hw (rankedCmp_eq_ordinal heq)]

end ExternalSort

/-! ## Late materialization (`SELECT *`, `src/execution/star_scan.rs`)

A `SELECT *` over JSONL does not decode a record for every line before its WHERE looks at it.
The scan yields one *scanned row* per line: the columns the WHERE and the ORDER BY read, and the
line itself (`JsonProjection::with_line`). The filter, the sort and the bounded top-N are the
batch operators on those columns; the record is decoded from its line only for the rows that
are returned (`star_scan::decode_row`, with the row reader's decoder).

Here `α` is the scanned rows, `β` the records and `decode : α → β`. The hypotheses say that the
batch predicate `q` and the batch comparator `c`, which see only the scanned columns, decide as
the row pipeline's predicate `p` and comparator `cmp` decide on the decoded record — which holds
because the scanned columns are the record's fields of those names, decoded by the same rules.
The theorems then say that decoding last is decoding first: `lateFilter`, `lateSort`, `lateTopN`,
and the two plans `lateFilterSort` and `lateFilterTopN`.

Not modelled: that the scan's columns agree with the decoded record (tested: the batch scan and
the row reader are compared field by field, and `tests/star_execution.rs` compares whole
queries), and errors — both pipelines validate every line they read and report the first failing
row, and a LIMIT without ORDER BY stays on the row reader.
-/

section LateMaterialization

variable {α : Type u} {β : Type v}

/-- **Filter, then decode.** Filtering the scanned rows and decoding the survivors gives the
rows the row pipeline keeps: decode every line, then filter the records. -/
theorem lateFilter (decode : α → β) {p : β → Bool} {q : α → Bool}
    (hq : ∀ a, q a = p (decode a)) (xs : List α) :
    (xs.filter q).map decode = (xs.map decode).filter p := by
  rw [List.filter_map]
  congr 1
  exact List.filter_congr fun a _ => hq a

/-- **Sort, then decode.** The stable sort of the scanned rows by the batch comparator, decoded,
is the stable sort of the decoded records: the same rows in the same order, ties included. -/
theorem lateSort (decode : α → β) {cmp : β → β → Ordering} {c : α → α → Ordering}
    (hc : ∀ a b, c a b = cmp (decode a) (decode b)) (xs : List α) :
    (stableSort c xs).map decode = stableSort cmp (xs.map decode) := by
  unfold stableSort
  exact List.map_mergeSort fun a _ b _ => by rw [hc]

/-- **Top-N, then decode.** The bounded heap over the scanned rows keeps exactly the rows whose
records the row pipeline's heap keeps, in the same order — so only `k` records are ever decoded. -/
theorem lateTopN (decode : α → β) {cmp : β → β → Ordering} (hcmp : Lawful cmp)
    {c : α → α → Ordering} (hc : ∀ a b, c a b = cmp (decode a) (decode b)) (k : Nat)
    (xs : List α) :
    (topN c k xs).map decode = topN cmp k (xs.map decode) := by
  have hlaw : Lawful c := by
    have : c = fun a b => cmp (decode a) (decode b) := funext fun a => funext fun b => hc a b
    rw [this]
    exact hcmp.comap decode
  rw [topN_eq_take hlaw, topN_eq_take hcmp, List.map_take, lateSort decode hc]

/-- `SELECT * … WHERE p ORDER BY keys`: filter and sort the scanned rows, decode at the end. -/
theorem lateFilterSort (decode : α → β) {p : β → Bool} {q : α → Bool}
    (hq : ∀ a, q a = p (decode a)) {cmp : β → β → Ordering} {c : α → α → Ordering}
    (hc : ∀ a b, c a b = cmp (decode a) (decode b)) (xs : List α) :
    (stableSort c (xs.filter q)).map decode = stableSort cmp ((xs.map decode).filter p) := by
  rw [lateSort decode hc, lateFilter decode hq]

/-- `SELECT * … WHERE p ORDER BY keys LIMIT k`: filter the scanned rows, keep the top `k`,
decode those. -/
theorem lateFilterTopN (decode : α → β) {p : β → Bool} {q : α → Bool}
    (hq : ∀ a, q a = p (decode a)) {cmp : β → β → Ordering} (hcmp : Lawful cmp)
    {c : α → α → Ordering} (hc : ∀ a b, c a b = cmp (decode a) (decode b)) (k : Nat)
    (xs : List α) :
    (topN c k (xs.filter q)).map decode = topN cmp k ((xs.map decode).filter p) := by
  rw [lateTopN decode hcmp hc, lateFilter decode hq]

end LateMaterialization

/-! ## OFFSET with Top-N -/

private theorem drop_take_add {α : Type u} :
    ∀ (m k : Nat) (l : List α), (l.take (m + k)).drop m = (l.drop m).take k
  | 0, k, l => by simp
  | m + 1, k, [] => by simp
  | m + 1, k, _ :: xs => by
    simp only [Nat.succ_add, List.take_succ_cons, List.drop_succ_cons]
    exact drop_take_add m k xs

/-- `ORDER BY … LIMIT k OFFSET m` computed via a bounded top-`(m + k)` heap followed by dropping
`m` rows equals sorting stably, dropping `m`, and taking `k` (keeping exact tie-break order). -/
theorem topN_offset_eq {α : Type u} {cmp : α → α → Ordering} (h : Lawful cmp)
    (offset k : Nat) (xs : List α) :
    (topN cmp (offset + k) xs).drop offset = ((stableSort cmp xs).drop offset).take k := by
  rw [topN_eq_take h]
  exact drop_take_add offset k (stableSort cmp xs)

/-- `ORDER BY … LIMIT 0 OFFSET m` returns no rows for any `m`. -/
theorem topN_offset_zero {α : Type u} (cmp : α → α → Ordering) (offset : Nat) (xs : List α) :
    ((stableSort cmp xs).drop offset).take 0 = [] := by
  simp

/-! ## Examples -/

namespace Examples

/-- Rows `(key, label)` compared on the key alone, so equal keys are ties. -/
def byKey : Nat × String → Nat × String → Ordering := fun a b => compare a.1 b.1

def rows : List (Nat × String) :=
  [(2, "a"), (1, "b"), (2, "c"), (1, "d"), (0, "e"), (2, "f")]

-- Ties keep input order: `b` before `d`; `a`, `c`, `f` in that order.
-- [(0, "e"), (1, "b"), (1, "d"), (2, "a"), (2, "c"), (2, "f")]
#eval stableSort byKey rows

-- `DESC` reverses the keys but not the ties (the ordinal tie-break is always ascending).
-- [(2, "a"), (2, "c"), (2, "f"), (1, "b"), (1, "d"), (0, "e")]
#eval stableSort (keyCmp compare Prod.fst .desc) rows

-- Bounded top-N is the first `k` rows of the stable sort, also for `k = 0`.
-- ([(0, "e"), (1, "b"), (1, "d")], true, [])
#eval (topN byKey 3 rows, topN byKey 3 rows == (stableSort byKey rows).take 3, topN byKey 0 rows)

/-- The admission decisions of `try_push_lazy` along a run (`true` = payload materialized). -/
def lazyAdmissions {α : Type u} (cmp : α → α → Ordering) (k : Nat) (xs : List α) : List Bool :=
  (xs.zipIdx.foldl (fun (st : List (α × Nat) × List Bool) x =>
    (topNPushLazy cmp k st.1 x, st.2 ++ [topNAcceptsLazy cmp k st.1 x.1])) ([], [])).2

/-- The rows of the Rust test
`lazy_top_n_materializes_only_admitted_payloads_and_keeps_stable_ties`. -/
def lazyRows : List (Nat × String) :=
  [(1, "first"), (1, "second"), (2, "worse"), (0, "best"), (1, "late tie")]

-- Capacity 2: three payloads are materialized, and the late tie loses to the earlier `first`.
-- ([(0, "best"), (1, "first")], [true, true, false, true, false])
#eval (topNLazy byKey 2 lazyRows, lazyAdmissions byKey 2 lazyRows)

/-- Example string key with a `width`-byte zero-padded prefix slot: an incomplete tag, so equal
prefixes fall back to the full string comparison. -/
def strKey {α : Type u} (width : Nat) (key : α → String) : PrefixKey α where
  enc a :=
    let bs := (key a).toUTF8.toList.take width
    bs ++ List.replicate (width - bs.length) 0
  complete _ := false
  full a b := compare (key a) (key b)

/-- Example numeric key: values below 256 in one byte, a complete tag. -/
def smallNatKey {α : Type u} (key : α → Nat) : PrefixKey α where
  enc a := [UInt8.ofNat (key a)]
  complete _ := true
  full a b := compare (key a) (key b)

def strRows : List (Nat × String) :=
  [(0, "same-prefix-b"), (1, "same-prefix-a"), (2, "sa"), (3, "b"), (4, "sa")]

-- Threshold 0 forces phases 1–3. Even with an unstable phase-2 algorithm (sorting the reversed
-- input), 2-byte prefix collisions are resolved by the full comparison and the row index keeps
-- the tied `"sa"` rows 2 and 4 in input order — the same result as the stable sort.
-- ([(3, "b"), (2, "sa"), (4, "sa"), (1, "same-prefix-a"), (0, "same-prefix-b")], true)
#eval (prefixSort (fun r l => stableSort r l.reverse) 0 [strKey 2 Prod.snd] strRows,
  prefixSort (fun r l => stableSort r l.reverse) 0 [strKey 2 Prod.snd] strRows ==
    stableSort (lexCmp [(strKey 2 Prod.snd).full]) strRows)

-- Two keys, `ORDER BY key ASC, label DESC`, through the prefix sort and through `lexCmp`.
-- ([(0, "e"), (1, "d"), (1, "b"), (2, "f"), (2, "c"), (2, "a")], true)
#eval (prefixSort stableSort 0 [smallNatKey Prod.fst, (strKey 2 Prod.snd).desc] rows,
  prefixSort stableSort 0 [smallNatKey Prod.fst, (strKey 2 Prod.snd).desc] rows ==
    stableSort (lexCmp [(smallNatKey Prod.fst).full, (strKey 2 Prod.snd).desc.full]) rows)

/-- `rows` cut into three chunks of two rows, as a memory budget of two rows would cut them. -/
def spillChunks : List (List (Nat × String)) :=
  [[(2, "a"), (1, "b")], [(2, "c"), (1, "d")], [(0, "e"), (2, "f")]]

example : spillChunks.flatten = rows := by decide

-- Two runs whose heads tie on key `1`: the heap root is the head of the lower run index, so
-- the merge keeps the tied rows in run order, as the stable sort requires.
example : selectMin byKey [[(1, "a"), (2, "b")], [(1, "c")]] = some ((1, "a"), 0) := by decide

example : kWayMerge byKey [[(1, "a"), (2, "b")], [(1, "c")]] = [(1, "a"), (1, "c"), (2, "b")] := by
  decide

-- Fan-in 2 over the three sorted runs of `spillChunks`: runs 0 and 1 are merged first, the lone
-- run 2 is carried over, and the final merge emits the stable sort of `rows`.
example :
    kWayMerge byKey [kWayMerge byKey [[(1, "b"), (2, "a")], [(1, "d"), (2, "c")]],
      kWayMerge byKey [[(0, "e"), (2, "f")]]]
      = [(0, "e"), (1, "b"), (1, "d"), (2, "a"), (2, "c"), (2, "f")] := by
  decide

-- The whole pipeline with an unstable run sorter (sorting the reversed chunk): the sequence
-- numbers restore input order inside every run and the run index restores it across runs.
-- ([(0, "e"), (1, "b"), (1, "d"), (2, "a"), (2, "c"), (2, "f")], true)
#eval (externalSort byKey (fun r l => stableSort r l.reverse) spillChunks,
  externalSort byKey (fun r l => stableSort r l.reverse) spillChunks == stableSort byKey rows)

end Examples

end Logq.Sort
