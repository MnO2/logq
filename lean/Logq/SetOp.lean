import Logq.Query
import Logq.Distinct

/-!
# Set operations: UNION, INTERSECT, and EXCEPT (bag and set semantics)

A Lean 4 model of `BatchUnionOperator`, `BatchIntersectOperator`, and `BatchExceptOperator`
(`src/execution/batch_setop.rs`), together with the row-pipeline operators (`UnionStream`,
`IntersectStream`, `ExceptStream`, `DistinctStream` in `src/execution/stream.rs`).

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
  - `all = false` (`EXCEPT`): emits `r` iff its key is absent from `right` (matching
    `ExceptStream`'s exact behaviour, which does not deduplicate left rows).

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
* `except_distinct_spec`: `EXCEPT` (`all = false`) equals filtering `left` to rows whose key
  does not appear in `right`.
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

/-! ## UNION -/

/-- `UNION ALL`: left rows followed by right rows. -/
def unionAll (left right : List Row) : List Row :=
  left ++ right

/-- Chunked `UNION ALL`: flattening chunked left batches then chunked right batches equals
`unionAll` on the flattened inputs. -/
theorem unionAll_chunks (leftChunks rightChunks : List (List Row)) :
    (leftChunks ++ rightChunks).flatten = unionAll leftChunks.flatten rightChunks.flatten := by
  simp [unionAll, List.flatten_append]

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
        let (out, bag') := exceptLoop all bag rs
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

theorem exceptLoop_false_eq_filter (bag : Bag) (left : List Row) :
    (exceptLoop false bag left).1 = left.filter (fun r => bag (namedRowKey r) == 0) := by
  induction left with
  | nil => rfl
  | cons r rs ih =>
    simp only [exceptLoop, Bool.false_eq_true, ite_false, List.filter_cons]
    by_cases hpos : bag (namedRowKey r) > 0
    · have hnz : (bag (namedRowKey r) == 0) = false := by
        cases h : bag (namedRowKey r) <;> simp_all
      simp [hpos, hnz, ih]
    · have hz : bag (namedRowKey r) = 0 := by omega
      simp [hz, ih]

/-- **`EXCEPT` (distinct-right anti-filter):** matches `ExceptStream`'s exact filter semantics. -/
theorem except_distinct_spec (left right : List Row) :
    except false left right = left.filter (fun r => countKey (namedRowKey r) right == 0) :=
  exceptLoop_false_eq_filter (buildBag right) left

end Logq.SetOp
