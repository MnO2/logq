import Logq.Query
import Logq.Distinct

/-!
# Set operations: UNION, INTERSECT, and EXCEPT (bag and set semantics)

A Lean 4 model of `BatchUnionOperator`, `BatchIntersectOperator`, and `BatchExceptOperator`
(`src/execution/batch_setop.rs`), together with the row-pipeline operators (`UnionStream`,
`IntersectStream`, `ExceptStream`, `DistinctStream` in `src/execution/stream/setop.rs`).

## Model

Each row is a list of `(columnName, Value)` pairs (`Row`), keyed by
`namedRowKey r = r.map fun (n, v) => (n, gkey v)`, matching `Record::to_tuples()` equality
(`Value` equality per column in column order, including column names).

* `unionAll left right = left ++ right`
* `unionDistinct left right`: first occurrence of every distinct row in `left ++ right`
* `intersect all left right`: builds a multiplicity map from `right` and streams `left`:
  - `all = true` (`INTERSECT ALL`): emits `r` while its remaining count in `right` is `> 0`,
    decrementing by 1 each time.
  - `all = false` (`INTERSECT`): emits `r` the first time it matches a key present in `right`,
    then removes that key from the map.
* `except all left right`: builds a multiplicity map from `right` and streams `left`:
  - `all = true` (`EXCEPT ALL`): drops `r` while its remaining count in `right` is `> 0`
    (decrementing by 1), otherwise emits `r`.
  - `all = false` (`EXCEPT`): emits the first occurrence of each distinct row `r` whose key
    is absent from `right` (matching SQL / DuckDB set difference, implemented as
    `Distinct(ExceptAntiFilter(left, right))`).

## Results

* `unionAll_chunks`: streaming chunked batches from `left` then `right` equals `unionAll`.
* `intersect_batch_chunks`, `except_batch_chunks`: streaming `left` in arbitrary batches
  against the materialized `right` multiplicity state produces the exact same output list as
  row-by-row execution.
* `intersect_all_count`: for every key `k`, the number of rows with key `k` emitted by
  `INTERSECT ALL` equals `min (countKey k left) (countKey k right)`.
* `except_all_count`: for every key `k`, the number of rows with key `k` emitted by
  `EXCEPT ALL` equals `countKey k left - countKey k right`.
* `intersect_distinct_count`: for every key `k`, `INTERSECT` emits `1` row with key `k` if
  `k` occurs in both `left` and `right`, and `0` otherwise.
* `except_distinct_count`: for every key `k`, `EXCEPT` emits `1` row with key `k` if `k`
  occurs in `left` and does not occur in `right`, and `0` otherwise.
* `except_distinct_spec`: `EXCEPT` (`all = false`) equals deduplicating `left` filtered to
  rows whose key does not appear in `right`.
-/

namespace Logq.SetOp

open Logq Value

/-- Canonical key of a named row, matching `Record::to_tuples()` with `Value` equality. -/
abbrev NamedKey := List (String × GKey)

/-- Extract the canonical key of a row. -/
def namedRowKey (r : Row) : NamedKey :=
  r.map fun (n, v) => (n, gkey v)

/-- Multiplicity of key `k` in a list of rows. -/
def countKey (k : NamedKey) (rows : List Row) : Nat :=
  (rows.filter fun r => namedRowKey r == k).length

theorem countKey_nil (k : NamedKey) : countKey k [] = 0 := rfl

theorem countKey_cons (k : NamedKey) (r : Row) (rs : List Row) :
    countKey k (r :: rs) = (if namedRowKey r = k then 1 else 0) + countKey k rs := by
  unfold countKey
  simp only [List.filter_cons]
  by_cases h : namedRowKey r = k
  · simp [h, Nat.add_comm]
  · have hb : (namedRowKey r == k) = false := by simpa using h
    simp [h, hb]

theorem countKey_append (k : NamedKey) (xs ys : List Row) :
    countKey k (xs ++ ys) = countKey k xs + countKey k ys := by
  unfold countKey
  rw [List.filter_append, List.length_append]

/-! ## Multiset state (abstracting `HashMap<Key, usize>`) -/

/-- Right-side multiplicity map: total function `NamedKey → Nat`. -/
abbrev Bag := NamedKey → Nat

/-- Build the right-side bag from `right`. -/
def buildBag (right : List Row) : Bag :=
  fun k => countKey k right

/-- Decrement key `k` by 1 in `bag`. -/
def decBag (bag : Bag) (k : NamedKey) : Bag :=
  fun k' => if k' = k then bag k - 1 else bag k'

/-- Clear key `k` to 0 in `bag` (used by `INTERSECT` without `ALL`). -/
def clearBag (bag : Bag) (k : NamedKey) : Bag :=
  fun k' => if k' = k then 0 else bag k'

/-- Mark key `k` as already emitted (`1`) in `bag` (used by `EXCEPT` without `ALL`). -/
def markBag (bag : Bag) (k : NamedKey) : Bag :=
  fun k' => if k' = k then 1 else bag k'

/-! ## UNION -/

/-- `UNION ALL`: left rows followed by right rows. -/
def unionAll (left right : List Row) : List Row :=
  left ++ right

/-- Chunked `UNION ALL`: flattening chunked left batches then chunked right batches equals
`unionAll` on the flattened inputs. -/
theorem unionAll_chunks (leftChunks rightChunks : List (List Row)) :
    (leftChunks ++ rightChunks).flatten = unionAll leftChunks.flatten rightChunks.flatten := by
  simp [unionAll, List.flatten_append]

/-- **Verified `LIMIT` pushdown into `UNION ALL`** (`push_limit_into_union_all` in
`src/logical/optimizer.rs`): capping both branches of `UNION ALL` at `k` before the outer
`LIMIT k` produces the exact same rows in the exact same order. -/
theorem unionAll_take_pushdown (k : Nat) (l r : List Row) :
    (unionAll l r).take k = (unionAll (l.take k) (r.take k)).take k := by
  unfold unionAll
  rw [List.take_append, List.take_append]
  rw [List.take_take, Nat.min_self, List.take_take, List.length_take]
  by_cases h : k ≤ l.length
  · have hmin : min k l.length = k := Nat.min_eq_left h
    have hsub1 : k - l.length = 0 := by omega
    have hsub2 : k - k = 0 := by omega
    simp [hmin, hsub1, hsub2]
  · have hmin : min k l.length = l.length := Nat.min_eq_right (by omega)
    have hmin2 : min (k - l.length) k = k - l.length := Nat.min_eq_left (by omega)
    simp [hmin, hmin2]

/-- **Verified `LIMIT k OFFSET m` pushdown into `UNION ALL`**: capping both branches at `m + k`
before applying `OFFSET m` and `LIMIT k` produces the exact same rows. -/
theorem unionAll_offset_limit_pushdown (m k : Nat) (l r : List Row) :
    ((unionAll l r).drop m).take k =
      ((unionAll (l.take (m + k)) (r.take (m + k))).drop m).take k := by
  have hdropTake : ∀ (xs : List Row), (xs.drop m).take k = (xs.take (m + k)).drop m := by
    intro xs
    rw [List.drop_take]
    simp
  rw [hdropTake, hdropTake, unionAll_take_pushdown (m + k) l r]

/-- Deduplicate named rows by `namedRowKey`, keeping first occurrence (models `UNION` distinct). -/
def dedupNamed (rows : List Row) : List Row :=
  (rows.foldl (fun (acc : List Row × List NamedKey) r =>
    let k := namedRowKey r
    if acc.2.contains k then acc else (acc.1 ++ [r], acc.2 ++ [k])) ([], [])).1

/-- **Counterexample: `LIMIT` pushdown is unsound for `UNION` (distinct).**
When `l = [a, a, b]` and `r = []`, `(UNION l r) LIMIT 2` yields `[a, b]`, whereas capping `l`
to `LIMIT 2` before deduplication yields `[a]`. -/
theorem union_distinct_take_pushdown_unsound :
    let rA : Row := [("x", .str "a")]
    let rB : Row := [("x", .str "b")]
    let l : List Row := [rA, rA, rB]
    let r : List Row := []
    (dedupNamed (unionAll l r)).take 2 ≠
      (dedupNamed (unionAll (l.take 2) (r.take 2))).take 2 := by
  intro rA rB l r h
  have h1 : (dedupNamed (unionAll l r)).take 2 = [rA, rB] := by
    simp [l, r, rA, rB, unionAll, dedupNamed, namedRowKey, gkey]
  have h2 : (dedupNamed (unionAll (l.take 2) (r.take 2))).take 2 = [rA] := by
    simp [l, r, rA, rB, unionAll, dedupNamed, namedRowKey, gkey]
  rw [h1, h2] at h
  cases h

/-! ## Stateful streaming for INTERSECT and EXCEPT -/

/-- Process one left batch through `INTERSECT` (`all = true` or `false`), threading the right
bag state across batches. -/
def intersectLoop (all : Bool) (bag : Bag) : List Row → List Row × Bag
  | [] => ([], bag)
  | r :: rs =>
    let k := namedRowKey r
    if bag k > 0 then
      let bag' := if all then decBag bag k else clearBag bag k
      let (out, bag'') := intersectLoop all bag' rs
      (r :: out, bag'')
    else
      intersectLoop all bag rs

/-- `INTERSECT` / `INTERSECT ALL`. -/
def intersect (all : Bool) (left right : List Row) : List Row :=
  (intersectLoop all (buildBag right) left).1

/-- Process one left batch through `EXCEPT` (`all = true` or `false`), threading the right
bag state across batches. -/
def exceptLoop (all : Bool) (bag : Bag) : List Row → List Row × Bag
  | [] => ([], bag)
  | r :: rs =>
    let k := namedRowKey r
    if all then
      if bag k > 0 then
        exceptLoop all (decBag bag k) rs
      else
        let (out, bag') := exceptLoop all bag rs
        (r :: out, bag')
    else
      if bag k > 0 then
        exceptLoop all bag rs
      else
        let (out, bag') := exceptLoop all (markBag bag k) rs
        (r :: out, bag')

/-- `EXCEPT` / `EXCEPT ALL`. -/
def except (all : Bool) (left right : List Row) : List Row :=
  (exceptLoop all (buildBag right) left).1

/-- Generic batch driver: run a stateful batch operator over consecutive chunks of `left`. -/
def runBatches (step : Bag → List Row → List Row × Bag) (bag : Bag) : List (List Row) → List Row × Bag
  | [] => ([], bag)
  | c :: cs =>
    let (out, bag') := step bag c
    let (rest, bag'') := runBatches step bag' cs
    (out ++ rest, bag'')

theorem intersectLoop_append (all : Bool) (bag : Bag) (xs ys : List Row) :
    intersectLoop all bag (xs ++ ys) =
      let (o1, b1) := intersectLoop all bag xs
      let (o2, b2) := intersectLoop all b1 ys
      (o1 ++ o2, b2) := by
  induction xs generalizing bag with
  | nil => simp [intersectLoop]
  | cons r rs ih =>
    simp only [List.cons_append, intersectLoop]
    split
    · rw [ih]
      simp
    · exact ih bag

theorem exceptLoop_append (all : Bool) (bag : Bag) (xs ys : List Row) :
    exceptLoop all bag (xs ++ ys) =
      let (o1, b1) := exceptLoop all bag xs
      let (o2, b2) := exceptLoop all b1 ys
      (o1 ++ o2, b2) := by
  cases all with
  | true =>
    induction xs generalizing bag with
    | nil => simp [exceptLoop]
    | cons r rs ih =>
      simp only [List.cons_append, exceptLoop, ite_true]
      split
      · exact ih (decBag bag (namedRowKey r))
      · rw [ih]; simp
  | false =>
    induction xs generalizing bag with
    | nil => simp [exceptLoop]
    | cons r rs ih =>
      simp only [List.cons_append, exceptLoop, Bool.false_eq_true, ite_false]
      split
      · exact ih bag
      · rw [ih]; simp

/-- **Batch streaming `INTERSECT` equals sequential `INTERSECT`.** Splitting `left` into
arbitrary batches and streaming them against the materialized right bag produces the exact same
rows in the exact same order. -/
theorem intersect_batch_chunks (all : Bool) (chunks : List (List Row)) (right : List Row) :
    (runBatches (intersectLoop all) (buildBag right) chunks).1 = intersect all chunks.flatten right := by
  unfold intersect
  suffices ∀ bag, runBatches (intersectLoop all) bag chunks = intersectLoop all bag chunks.flatten from
    congrArg Prod.fst (this (buildBag right))
  intro bag
  induction chunks generalizing bag with
  | nil => rfl
  | cons c cs ih =>
    simp only [runBatches, List.flatten_cons, intersectLoop_append]
    rw [ih]

/-- **Batch streaming `EXCEPT` equals sequential `EXCEPT`.** Splitting `left` into arbitrary
batches and streaming them against the materialized right bag produces the exact same rows in
the exact same order. -/
theorem except_batch_chunks (all : Bool) (chunks : List (List Row)) (right : List Row) :
    (runBatches (exceptLoop all) (buildBag right) chunks).1 = except all chunks.flatten right := by
  unfold except
  suffices ∀ bag, runBatches (exceptLoop all) bag chunks = exceptLoop all bag chunks.flatten from
    congrArg Prod.fst (this (buildBag right))
  intro bag
  induction chunks generalizing bag with
  | nil => rfl
  | cons c cs ih =>
    simp only [runBatches, List.flatten_cons, exceptLoop_append]
    rw [ih]

/-! ## Multiplicity and membership specifications -/

theorem countKey_intersectLoop_all (k : NamedKey) (bag : Bag) (left : List Row) :
    countKey k (intersectLoop true bag left).1 = min (countKey k left) (bag k) := by
  induction left generalizing bag with
  | nil => simp [intersectLoop, countKey]
  | cons r rs ih =>
    simp only [intersectLoop, ite_true]
    rw [countKey_cons]
    by_cases hkr : namedRowKey r = k
    · subst hkr
      by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true, countKey_cons]
        rw [ih (decBag bag (namedRowKey r))]
        simp only [decBag, ite_true]
        omega
      · simp only [hpos, ite_false]
        rw [ih bag]
        omega
    · by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true, countKey_cons, hkr, ite_false, Nat.zero_add]
        rw [ih (decBag bag (namedRowKey r))]
        have hne : k ≠ namedRowKey r := fun h => hkr h.symm
        simp [decBag, hne]
      · simp only [hpos, ite_false, hkr, Nat.zero_add]
        exact ih bag

/-- **`INTERSECT ALL` bag multiplicity:** each key appears `min(count_L(k), count_R(k))` times. -/
theorem intersect_all_count (k : NamedKey) (left right : List Row) :
    countKey k (intersect true left right) = min (countKey k left) (countKey k right) :=
  countKey_intersectLoop_all k (buildBag right) left

theorem countKey_intersectLoop_distinct (k : NamedKey) (bag : Bag) (left : List Row) :
    countKey k (intersectLoop false bag left).1 =
      if countKey k left > 0 ∧ bag k > 0 then 1 else 0 := by
  induction left generalizing bag with
  | nil => simp [intersectLoop, countKey]
  | cons r rs ih =>
    simp only [intersectLoop, Bool.false_eq_true, ite_false]
    rw [countKey_cons]
    by_cases hkr : namedRowKey r = k
    · subst hkr
      by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true, countKey_cons]
        rw [ih (clearBag bag (namedRowKey r))]
        simp [clearBag]
      · simp only [hpos, ite_false]
        rw [ih bag]
        simp [hpos]
    · by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true, countKey_cons, hkr, ite_false, Nat.zero_add]
        rw [ih (clearBag bag (namedRowKey r))]
        have hne : k ≠ namedRowKey r := fun h => hkr h.symm
        simp [clearBag, hne]
      · simp only [hpos, ite_false, hkr, Nat.zero_add]
        exact ih bag

/-- **`INTERSECT` (distinct) multiplicity:** each key appears once iff present in both sides. -/
theorem intersect_distinct_count (k : NamedKey) (left right : List Row) :
    countKey k (intersect false left right) =
      if countKey k left > 0 ∧ countKey k right > 0 then 1 else 0 :=
  countKey_intersectLoop_distinct k (buildBag right) left

theorem countKey_exceptLoop_all (k : NamedKey) (bag : Bag) (left : List Row) :
    countKey k (exceptLoop true bag left).1 = countKey k left - bag k := by
  induction left generalizing bag with
  | nil => simp [exceptLoop, countKey]
  | cons r rs ih =>
    simp only [exceptLoop, ite_true]
    rw [countKey_cons]
    by_cases hkr : namedRowKey r = k
    · subst hkr
      by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true]
        rw [ih (decBag bag (namedRowKey r))]
        simp only [decBag, ite_true]
        omega
      · simp only [hpos, ite_false, countKey_cons, ite_true]
        rw [ih bag]
        omega
    · by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true, hkr, ite_false, Nat.zero_add]
        rw [ih (decBag bag (namedRowKey r))]
        have hne : k ≠ namedRowKey r := fun h => hkr h.symm
        simp [decBag, hne]
      · simp only [hpos, ite_false, countKey_cons, hkr, Nat.zero_add]
        exact ih bag

/-- **`EXCEPT ALL` bag multiplicity:** each key appears `count_L(k) - count_R(k)` times. -/
theorem except_all_count (k : NamedKey) (left right : List Row) :
    countKey k (except true left right) = countKey k left - countKey k right :=
  countKey_exceptLoop_all k (buildBag right) left

theorem countKey_exceptLoop_distinct (k : NamedKey) (bag : Bag) (left : List Row) :
    countKey k (exceptLoop false bag left).1 =
      if countKey k left > 0 ∧ bag k = 0 then 1 else 0 := by
  induction left generalizing bag with
  | nil => simp [exceptLoop, countKey]
  | cons r rs ih =>
    simp only [exceptLoop, Bool.false_eq_true, ite_false]
    rw [countKey_cons]
    by_cases hkr : namedRowKey r = k
    · subst hkr
      by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true]
        rw [ih bag]
        have hnz : bag (namedRowKey r) ≠ 0 := by omega
        simp [hnz]
      · have hz : bag (namedRowKey r) = 0 := by omega
        simp only [hpos, ite_false, countKey_cons, ite_true]
        rw [ih (markBag bag (namedRowKey r))]
        simp [markBag, hz]
    · by_cases hpos : bag (namedRowKey r) > 0
      · simp only [hpos, ite_true, hkr, ite_false, Nat.zero_add]
        exact ih bag
      · simp only [hpos, ite_false, countKey_cons, hkr, Nat.zero_add]
        rw [ih (markBag bag (namedRowKey r))]
        have hne : k ≠ namedRowKey r := fun h => hkr h.symm
        simp [markBag, hne]

/-- **`EXCEPT` (distinct) multiplicity:** each key appears once iff present in `left` and absent from `right`. -/
theorem except_distinct_count (k : NamedKey) (left right : List Row) :
    countKey k (except false left right) =
      if countKey k left > 0 ∧ countKey k right = 0 then 1 else 0 :=
  countKey_exceptLoop_distinct k (buildBag right) left

private theorem dedup_filter_eq_exceptLoop (bag₀ : Bag) :
    ∀ (left : List Row) (acc : List Row) (seen : List NamedKey),
      ((left.filter fun r => bag₀ (namedRowKey r) == 0).foldl
        (fun (st : List Row × List NamedKey) r =>
          let k := namedRowKey r
          if st.2.contains k then st else (st.1 ++ [r], st.2 ++ [k]))
        (acc, seen)).1 =
      acc ++ (exceptLoop false (fun k => if seen.contains k then 1 else bag₀ k) left).1
  | [], acc, _ => by simp [exceptLoop]
  | r :: rs, acc, seen => by
    simp only [List.filter_cons, exceptLoop, Bool.false_eq_true, ite_false]
    by_cases hzero : bag₀ (namedRowKey r) = 0
    · simp only [hzero, beq_self_eq_true, ↓reduceIte, List.foldl_cons]
      cases hseen : seen.contains (namedRowKey r) with
      | true =>
        simp only [↓reduceIte, Nat.one_pos]
        exact dedup_filter_eq_exceptLoop bag₀ rs acc seen
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte, Nat.not_lt_zero]
        have hmark :
            markBag (fun k => if seen.contains k = true then 1 else bag₀ k) (namedRowKey r) =
            (fun k => if (seen ++ [namedRowKey r]).contains k = true then 1 else bag₀ k) := by
          funext k
          simp only [markBag, List.contains_append, List.contains_cons, List.contains_nil,
            Bool.or_false, Bool.or_eq_true, beq_iff_eq]
          by_cases hk : k = namedRowKey r
          · subst hk; simp
          · simp [hk]
        rw [hmark]
        rw [dedup_filter_eq_exceptLoop bag₀ rs (acc ++ [r]) (seen ++ [namedRowKey r])]
        simp [List.append_assoc]
    · have hbeq : (bag₀ (namedRowKey r) == 0) = false := by
        cases h : bag₀ (namedRowKey r) <;> simp_all
      have hpos : (if seen.contains (namedRowKey r) = true then 1 else bag₀ (namedRowKey r)) > 0 := by
        cases seen.contains (namedRowKey r) <;> simp <;> omega
      simp only [hbeq, Bool.false_eq_true, ↓reduceIte, hpos]
      exact dedup_filter_eq_exceptLoop bag₀ rs acc seen

/-- **`EXCEPT` (distinct) specification:** `except false left right` equals deduplicating
`left` filtered to rows whose key does not appear in `right` (`Distinct(ExceptAntiFilter)`). -/
theorem except_distinct_spec (left right : List Row) :
    except false left right = dedupNamed (left.filter (fun r => countKey (namedRowKey r) right == 0)) := by
  unfold except dedupNamed
  have h := dedup_filter_eq_exceptLoop (buildBag right) left [] []
  simp only [List.nil_append, List.contains_nil, Bool.false_eq_true, ↓reduceIte] at h
  exact h.symm

/-! ## Partitioned hash spill for INTERSECT and EXCEPT -/

/-- Sequence-tagged `INTERSECT [ALL]` over a partition of left rows. -/
def intersectTaggedLoop (all : Bool) (bag : Bag) : List (Row × Nat) → List (Row × Nat) × Bag
  | [] => ([], bag)
  | e :: es =>
    let k := namedRowKey e.1
    if bag k > 0 then
      let bag' := if all then decBag bag k else clearBag bag k
      let (out, bag'') := intersectTaggedLoop all bag' es
      (e :: out, bag'')
    else
      intersectTaggedLoop all bag es

/-- Sequence-tagged `EXCEPT [ALL]` over a partition of left rows. -/
def exceptTaggedLoop (all : Bool) (bag : Bag) : List (Row × Nat) → List (Row × Nat) × Bag
  | [] => ([], bag)
  | e :: es =>
    let k := namedRowKey e.1
    if all then
      if bag k > 0 then
        exceptTaggedLoop all (decBag bag k) es
      else
        let (out, bag') := exceptTaggedLoop all bag es
        (e :: out, bag')
    else
      if bag k > 0 then
        exceptTaggedLoop all bag es
      else
        let (out, bag') := exceptTaggedLoop all (markBag bag k) es
        (e :: out, bag')

private theorem intersectTaggedLoop_map_fst (all : Bool) (bag : Bag) (tagged : List (Row × Nat)) :
    (intersectTaggedLoop all bag tagged).1.map Prod.fst =
      (intersectLoop all bag (tagged.map Prod.fst)).1 := by
  induction tagged generalizing bag with
  | nil => rfl
  | cons e es ih =>
    simp only [intersectTaggedLoop, intersectLoop, List.map_cons]
    split
    · simp only [List.map_cons]
      exact congrArg (e.1 :: ·) (ih _)
    · exact ih bag

private theorem exceptTaggedLoop_map_fst (all : Bool) (bag : Bag) (tagged : List (Row × Nat)) :
    (exceptTaggedLoop all bag tagged).1.map Prod.fst =
      (exceptLoop all bag (tagged.map Prod.fst)).1 := by
  cases all with
  | true =>
    induction tagged generalizing bag with
    | nil => rfl
    | cons e es ih =>
      simp only [exceptTaggedLoop, exceptLoop, List.map_cons, ite_true]
      split
      · exact ih _
      · simp only [List.map_cons]
        exact congrArg (e.1 :: ·) (ih bag)
  | false =>
    induction tagged generalizing bag with
    | nil => rfl
    | cons e es ih =>
      simp only [exceptTaggedLoop, exceptLoop, List.map_cons, Bool.false_eq_true, ite_false]
      split
      · exact ih bag
      · simp only [List.map_cons]
        exact congrArg (e.1 :: ·) (ih (markBag bag (namedRowKey e.1)))

private theorem intersectTaggedLoop_sublist (all : Bool) (bag : Bag) (tagged : List (Row × Nat)) :
    (intersectTaggedLoop all bag tagged).1.Sublist tagged := by
  induction tagged generalizing bag with
  | nil => exact List.Sublist.slnil
  | cons e es ih =>
    simp only [intersectTaggedLoop]
    split
    · exact List.Sublist.cons_cons e (ih _)
    · exact List.Sublist.cons e (ih bag)

private theorem exceptTaggedLoop_sublist (all : Bool) (bag : Bag) (tagged : List (Row × Nat)) :
    (exceptTaggedLoop all bag tagged).1.Sublist tagged := by
  cases all with
  | true =>
    induction tagged generalizing bag with
    | nil => exact List.Sublist.slnil
    | cons e es ih =>
      simp only [exceptTaggedLoop, ite_true]
      split
      · exact List.Sublist.cons e (ih _)
      · exact List.Sublist.cons_cons e (ih bag)
  | false =>
    induction tagged generalizing bag with
    | nil => exact List.Sublist.slnil
    | cons e es ih =>
      simp only [exceptTaggedLoop, Bool.false_eq_true, ite_false]
      split
      · exact List.Sublist.cons e (ih bag)
      · exact List.Sublist.cons_cons e (ih (markBag bag (namedRowKey e.1)))

private theorem buildBag_filter_eq (q : NamedKey → Bool) (right : List Row) (k : NamedKey)
    (hq : q k = true) :
    buildBag (right.filter fun r => q (namedRowKey r)) k = buildBag right k := by
  unfold buildBag countKey
  rw [List.filter_filter]
  congr 1
  apply List.filter_congr
  intro r _
  cases hkr : (namedRowKey r == k) with
  | false => simp
  | true =>
    have heq : namedRowKey r = k := by simpa using hkr
    simp [heq, hq]

private theorem intersectTaggedLoop_filter_comm (all : Bool) (q : NamedKey → Bool) :
    ∀ (tagged : List (Row × Nat)) (bag₁ bag₂ : Bag),
      (∀ k, q k = true → bag₁ k = bag₂ k) →
      (intersectTaggedLoop all bag₁ (tagged.filter fun e => q (namedRowKey e.1))).1 =
        (intersectTaggedLoop all bag₂ tagged).1.filter fun e => q (namedRowKey e.1)
  | [], _, _, _ => rfl
  | e :: es, bag₁, bag₂, hbag => by
    simp only [List.filter_cons, intersectTaggedLoop]
    cases hqe : q (namedRowKey e.1) with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      split
      · simp only [List.filter_cons, hqe, Bool.false_eq_true, ↓reduceIte]
        apply intersectTaggedLoop_filter_comm all q es bag₁ _
        intro k hqk
        have hne : k ≠ namedRowKey e.1 := fun h => by rw [h, hqe] at hqk; cases hqk
        cases all <;> simp [decBag, clearBag, hne, hbag k hqk]
      · exact intersectTaggedLoop_filter_comm all q es bag₁ bag₂ hbag
    | true =>
      simp only [↓reduceIte, intersectTaggedLoop, hbag (namedRowKey e.1) hqe]
      split
      · simp only [List.filter_cons, hqe, ↓reduceIte]
        congr 1
        apply intersectTaggedLoop_filter_comm all q es _ _
        intro k hqk
        by_cases hk : k = namedRowKey e.1
        · subst hk; cases all <;> simp [decBag, clearBag, hbag _ hqk]
        · cases all <;> simp [decBag, clearBag, hk, hbag k hqk]
      · exact intersectTaggedLoop_filter_comm all q es bag₁ bag₂ hbag

private theorem exceptTaggedLoop_filter_comm (all : Bool) (q : NamedKey → Bool) :
    ∀ (tagged : List (Row × Nat)) (bag₁ bag₂ : Bag),
      (∀ k, q k = true → bag₁ k = bag₂ k) →
      (exceptTaggedLoop all bag₁ (tagged.filter fun e => q (namedRowKey e.1))).1 =
        (exceptTaggedLoop all bag₂ tagged).1.filter fun e => q (namedRowKey e.1)
  | [], _, _, _ => rfl
  | e :: es, bag₁, bag₂, hbag => by
    cases all with
    | true =>
      simp only [List.filter_cons, exceptTaggedLoop, ite_true]
      cases hqe : q (namedRowKey e.1) with
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        split
        · apply exceptTaggedLoop_filter_comm true q es bag₁ _
          intro k hqk
          have hne : k ≠ namedRowKey e.1 := fun h => by rw [h, hqe] at hqk; cases hqk
          simp [decBag, hne, hbag k hqk]
        · simp only [List.filter_cons, hqe, Bool.false_eq_true, ↓reduceIte]
          exact exceptTaggedLoop_filter_comm true q es bag₁ bag₂ hbag
      | true =>
        simp only [↓reduceIte, exceptTaggedLoop, hbag (namedRowKey e.1) hqe]
        split
        · apply exceptTaggedLoop_filter_comm true q es _ _
          intro k hqk
          by_cases hk : k = namedRowKey e.1
          · subst hk; simp [decBag, hbag _ hqk]
          · simp [decBag, hk, hbag k hqk]
        · simp only [List.filter_cons, hqe, ↓reduceIte]
          congr 1
          exact exceptTaggedLoop_filter_comm true q es bag₁ bag₂ hbag
    | false =>
      simp only [List.filter_cons, exceptTaggedLoop, Bool.false_eq_true, ite_false]
      cases hqe : q (namedRowKey e.1) with
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        split
        · exact exceptTaggedLoop_filter_comm false q es bag₁ bag₂ hbag
        · simp only [List.filter_cons, hqe, Bool.false_eq_true, ↓reduceIte]
          apply exceptTaggedLoop_filter_comm false q es bag₁ _
          intro k hqk
          have hne : k ≠ namedRowKey e.1 := fun h => by rw [h, hqe] at hqk; cases hqk
          simp [markBag, hne, hbag k hqk]
      | true =>
        simp only [↓reduceIte, exceptTaggedLoop, Bool.false_eq_true,
          hbag (namedRowKey e.1) hqe]
        split
        · exact exceptTaggedLoop_filter_comm false q es bag₁ bag₂ hbag
        · simp only [List.filter_cons, hqe, ↓reduceIte]
          congr 1
          apply exceptTaggedLoop_filter_comm false q es _ _
          intro k hqk
          by_cases hk : k = namedRowKey e.1
          · subst hk; simp [markBag]
          · simp [markBag, hk, hbag k hqk]

/-- **Partitioned hash spill for `INTERSECT [ALL]` equals sequential `INTERSECT [ALL]`.**
Hash-partitioning `right` and sequence-tagged `left` (`left.zipIdx 0`) into `numParts` buckets
via `part`, evaluating `INTERSECT [ALL]` independently inside each partition, and restoring
left arrival order by `seq` yields exact `SetOp.intersect all left right`. -/
theorem partitionedIntersect_eq_intersect (all : Bool) (numParts : Nat) (part : NamedKey → Nat)
    (hpart : ∀ k, part k < numParts) (left right : List Row) :
    (Sort.stableSort (fun a b => compare a.2 b.2)
      (((List.range numParts).map fun p =>
        let rightP := right.filter fun r => part (namedRowKey r) == p
        let leftP := (left.zipIdx 0).filter fun e => part (namedRowKey e.1) == p
        (intersectTaggedLoop all (buildBag rightP) leftP).1).flatten)).map Prod.fst
      = intersect all left right := by
  let target := (intersectTaggedLoop all (buildBag right) (left.zipIdx 0)).1
  have hmap :
      ((List.range numParts).map fun p =>
        (intersectTaggedLoop all (buildBag (right.filter fun r => part (namedRowKey r) == p))
          ((left.zipIdx 0).filter fun e => part (namedRowKey e.1) == p)).1) =
      ((List.range numParts).map fun p => target.filter fun e => part (namedRowKey e.1) == p) := by
    apply List.map_congr_left
    intro p _
    exact intersectTaggedLoop_filter_comm all (fun k => part k == p) (left.zipIdx 0)
      (buildBag (right.filter fun r => part (namedRowKey r) == p)) (buildBag right)
      (fun k hqk => buildBag_filter_eq (fun k => part k == p) right k hqk)
  rw [hmap]
  have hperm := range_filter_flatten_perm (fun e : Row × Nat => part (namedRowKey e.1))
    numParts target (fun e _ => hpart (namedRowKey e.1))
  have hstrict : target.Pairwise (fun a b => a.2 < b.2) :=
    (Sort.zipIdx_pairwise_snd_lt left 0).sublist (intersectTaggedLoop_sublist all _ _)
  rw [sortBySeq_eq_of_perm_strict hperm hstrict]
  rw [intersectTaggedLoop_map_fst, List.zipIdx_map_fst]
  rfl

/-- **Partitioned hash spill for `EXCEPT [ALL]` equals sequential `EXCEPT [ALL]`.**
Hash-partitioning `right` and sequence-tagged `left` (`left.zipIdx 0`) into `numParts` buckets
via `part`, evaluating `EXCEPT [ALL]` independently inside each partition, and restoring
left arrival order by `seq` yields exact `SetOp.except all left right`. -/
theorem partitionedExcept_eq_except (all : Bool) (numParts : Nat) (part : NamedKey → Nat)
    (hpart : ∀ k, part k < numParts) (left right : List Row) :
    (Sort.stableSort (fun a b => compare a.2 b.2)
      (((List.range numParts).map fun p =>
        let rightP := right.filter fun r => part (namedRowKey r) == p
        let leftP := (left.zipIdx 0).filter fun e => part (namedRowKey e.1) == p
        (exceptTaggedLoop all (buildBag rightP) leftP).1).flatten)).map Prod.fst
      = except all left right := by
  let target := (exceptTaggedLoop all (buildBag right) (left.zipIdx 0)).1
  have hmap :
      ((List.range numParts).map fun p =>
        (exceptTaggedLoop all (buildBag (right.filter fun r => part (namedRowKey r) == p))
          ((left.zipIdx 0).filter fun e => part (namedRowKey e.1) == p)).1) =
      ((List.range numParts).map fun p => target.filter fun e => part (namedRowKey e.1) == p) := by
    apply List.map_congr_left
    intro p _
    exact exceptTaggedLoop_filter_comm all (fun k => part k == p) (left.zipIdx 0)
      (buildBag (right.filter fun r => part (namedRowKey r) == p)) (buildBag right)
      (fun k hqk => buildBag_filter_eq (fun k => part k == p) right k hqk)
  rw [hmap]
  have hperm := range_filter_flatten_perm (fun e : Row × Nat => part (namedRowKey e.1))
    numParts target (fun e _ => hpart (namedRowKey e.1))
  have hstrict : target.Pairwise (fun a b => a.2 < b.2) :=
    (Sort.zipIdx_pairwise_snd_lt left 0).sublist (exceptTaggedLoop_sublist all _ _)
  rw [sortBySeq_eq_of_perm_strict hperm hstrict]
  rw [exceptTaggedLoop_map_fst, List.zipIdx_map_fst]
  rfl

/-! ## Set-operation outer clauses and SQL operator precedence -/

/-- Counterexample: attaching a trailing `LIMIT k` only to the rightmost branch of `UNION ALL`
(as parsing `select_query` greedily inside the set-op loop used to do) does not equal applying
`LIMIT k` to the whole `UNION ALL`. -/
theorem unionAll_take_rightOnly_ne_outer :
    ∃ (l r : List Row) (k : Nat),
      unionAll l (r.take k) ≠ (unionAll l r).take k := by
  refine ⟨[[("v", .int 10)], [("v", .int 30)]], [[("v", .int 20)]], 1, ?_⟩
  simp [unionAll]

/-- Counterexample: SQL gives `INTERSECT` higher precedence than `UNION` (`a ∪ (b ∩ c)`), which
disagrees with left-to-right parsing (`(a ∪ b) ∩ c`). -/
theorem union_intersect_precedence_differs :
    ∃ (a b c : List Row),
      dedupNamed (unionAll a (intersect false b c)) ≠
        intersect false (dedupNamed (unionAll a b)) c := by
  let r1 : Row := [("v", .str "a")]
  let r2 : Row := [("v", .str "b")]
  refine ⟨[r1], [r2], [r2], ?_⟩
  intro h
  have h1 : dedupNamed (unionAll [r1] (intersect false [r2] [r2])) = [r1, r2] := by
    simp [r1, r2, unionAll, intersect, intersectLoop, buildBag, countKey, dedupNamed, namedRowKey, gkey]
  have h2 : intersect false (dedupNamed (unionAll [r1] [r2])) [r2] = [r2] := by
    simp [r1, r2, unionAll, intersect, intersectLoop, buildBag, countKey, dedupNamed, namedRowKey, gkey]
  rw [h1, h2] at h
  have hlen := congrArg List.length h
  simp at hlen

/-- Outer `LIMIT 0` over any set-operation output always yields the empty list regardless of
offset or ordering. -/
theorem orderedSetOp_limit_zero (off : Option Nat) (rows : List (List Value)) :
    applyOffsetLimit off (some 0) rows = [] := by
  cases off <;> simp [applyOffsetLimit]

end Logq.SetOp
