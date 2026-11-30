/-!
# Sorting, bounded top-N and prefix sort (`src/execution/prefix_sort.rs`)

This module models the ordering machinery of `logq`'s `ORDER BY` execution and proves that its
three strategies agree:

* `direct_sort` — Rust's stable `slice::sort_by` with `compare_records`;
* `BoundedTopN` — a bounded max-heap of `RankedRecord`s (`try_push`, `try_push_lazy`, `finish`),
  used for `ORDER BY … LIMIT k`;
* `PrefixSortEncoder::sort` — byte-encoded key prefixes, sorted with `sort_unstable_by` and a
  comparator that falls back to `compare_records` on prefix collisions and finally to the row
  index.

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

Not modelled: the binary-heap sift procedures (abstracted by `popMax`), memory accounting and
its errors, the concrete byte encodings (only (H1)/(H2) are assumed), and the 32-bit row index of
phase 3 (exact here; it would wrap beyond `2^32` rows).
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

end Examples

end Logq.Sort
