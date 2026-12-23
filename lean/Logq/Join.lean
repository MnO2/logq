import Logq.Query
import Logq.Aggregate
import Logq.GroupMerge

/-!
# Hash join and morsel-parallel probing

A Lean 4 model of `BatchHashJoinOperator` and `HashJoinProbeOp`
(`src/execution/batch_hash_join/`, `src/execution/pipeline/`), together with
the reference nested-loop join semantics (`HashJoinStream`, `src/execution/stream/join.rs`).

## Model

* Rows are parameterized over arbitrary left/right row types `α` and `β`, with key extractors
  `leftKey : α → List Value`, `rightKey : β → List Value`, a row combiner `merge : α → β → γ`,
  a NULL-padded combiner for unmatched `LEFT JOIN` rows `nullPad : α → γ`, and an optional
  residual predicate `residual : α → β → Except ε Truth` (which may fail on a candidate match).
* Equi-key matching uses `Value` equality (`eqv`: unified `Int`/`Float` equality where `1 = 1.0`,
  `-0.0 = 0.0`, and `NaN = NaN`), modelled via canonical keys `gkey` (`gkey_eq_iff`). Any row with `NULL` or
  `MISSING` in any equi-key never matches (`hasAbsent`).
* The hash table indexes non-absent right rows by `List GKey`, keeping matching right rows in
  build input order (matching `HashJoinStream`'s insertion-ordered index chains).

## Results

* `hashJoin_eq_joinSpec`: building the hash index on `right` and probing each row of `left`
  produces the exact same result — same rows, same order, and same first error — as the
  nested-loop reference join, for both `INNER` and `LEFT` joins and arbitrary residual
  predicates.
* `hashJoin_chunks`: **morsel-parallel probing** — splitting `left` into consecutive morsels,
  probing each morsel independently against the shared immutable hash table, and concatenating
  the morsel outputs in morsel order equals sequential `hashJoin` (exact row order and exact
  first-failing-row error).
* `hashJoin_null_key_inner`, `hashJoin_null_key_left`: a left row with a `NULL` or `MISSING`
  equi-key never matches any right row (skipped in `INNER`, NULL-padded in `LEFT`).
* `hashJoin_inner_empty_right`: `INNER JOIN` with an empty right table yields `[]`.
* `join_push_left_filter`: pushing an error-free left-only filter below `INNER JOIN` produces
  the exact same result as filtering after the join.
* `joinSpec_no_keys`, `cross_push_filters`, `cross_push_semifilters`: a filter above a cross join is
  an inner join without keys, so its pairs can be tested before they are merged and its one-sided
  conditions can filter the inputs.
-/

namespace Logq.Join

open Logq Value Truth

/-- Join variants supported by the hash-join operator (`RIGHT JOIN` is planned as swapped `LEFT`). -/
inductive JoinType where
  | inner
  | left
  deriving DecidableEq, Repr, Inhabited

/-- Whether any value in a join-key tuple is `NULL` or `MISSING`. -/
def hasAbsent (vs : List Value) : Bool :=
  vs.any Value.isAbsent

/-- Canonical key for hash indexing, matching `Value` equality (`gkey_eq_iff`). -/
def joinKey (vs : List Value) : List GKey :=
  vs.map gkey

/-- Pointwise `Value` equality on equi-key tuples. -/
def keysMatch (xs ys : List Value) : Bool :=
  !hasAbsent xs && !hasAbsent ys && joinKey xs == joinKey ys

theorem keysMatch_iff (xs ys : List Value) :
    keysMatch xs ys = true ↔ hasAbsent xs = false ∧ hasAbsent ys = false ∧ joinKey xs = joinKey ys := by
  simp [keysMatch, and_assoc]

/-! ## Candidate probing for one left row -/

section Probe

variable {α β γ ε : Type}
variable (merge : α → β → γ) (nullPad : α → γ)
variable (residual : α → β → Except ε Truth)

/-- Evaluate `residual` across candidate right rows for one left row `l`, returning the
matching merged rows and whether at least one candidate matched. Fails at the first failing
candidate in right-input order. -/
def probeCandidates (l : α) : List β → Except ε (List γ × Bool)
  | [] => .ok ([], false)
  | r :: rs =>
    match residual l r with
    | .error e => .error e
    | .ok t =>
      match probeCandidates l rs with
      | .error e => .error e
      | .ok (rest, matched) =>
        if passes t then .ok (merge l r :: rest, true)
        else .ok (rest, matched)

/-- Emit the join output for a single left row `l` against its equi-matched candidates `cs`. -/
def finishRow (jt : JoinType) (l : α) (cs : List β) : Except ε (List γ) :=
  match probeCandidates merge residual l cs with
  | .error e => .error e
  | .ok (rows, matched) =>
    match jt with
    | .inner => .ok rows
    | .left => if matched then .ok rows else .ok [nullPad l]

/-- Probe a list of left rows in order, stopping at the first error. -/
def joinRows (step : α → Except ε (List γ)) : List α → Except ε (List γ)
  | [] => .ok []
  | l :: ls =>
    match step l with
    | .error e => .error e
    | .ok out =>
      match joinRows step ls with
      | .error e => .error e
      | .ok rest => .ok (out ++ rest)

theorem joinRows_append (step : α → Except ε (List γ)) (xs ys : List α) :
    joinRows step (xs ++ ys) =
      match joinRows step xs with
      | .error e => .error e
      | .ok a => (joinRows step ys).map (a ++ ·) := by
  induction xs with
  | nil =>
    simp only [List.nil_append, joinRows]
    cases joinRows step ys <;> rfl
  | cons x xs ih =>
    simp only [List.cons_append, joinRows, ih]
    cases step x with
    | error e => rfl
    | ok out =>
      cases joinRows step xs with
      | error e => rfl
      | ok a =>
        cases joinRows step ys with
        | error e => rfl
        | ok b => simp [Except.map, List.append_assoc]

/-- **Chunked / morsel-parallel probing**: running `joinRows` on each consecutive morsel in
`chunks` and concatenating the resulting lists in morsel order equals running `joinRows` over
`chunks.flatten`, including the exact first error. -/
theorem joinRows_chunks (step : α → Except ε (List γ)) (chunks : List (List α)) :
    (chunks.mapM (joinRows step)).map List.flatten = joinRows step chunks.flatten := by
  induction chunks with
  | nil => rfl
  | cons c cs ih =>
    simp only [List.mapM_cons, List.flatten_cons, joinRows_append]
    rw [← ih]
    cases joinRows step c with
    | error e => rfl
    | ok a =>
      simp only [bind, Except.bind]
      cases cs.mapM (joinRows step) with
      | error e => rfl
      | ok bs => rfl

end Probe

/-! ## Reference nested-loop join vs hash-indexed join -/

section HashJoin

variable {α β γ ε : Type}
variable (leftKey : α → List Value) (rightKey : β → List Value)
variable (merge : α → β → γ) (nullPad : α → γ)
variable (residual : α → β → Except ε Truth)

/-- Reference nested-loop equi-join: for each left row, filter `right` by `keysMatch`, then
evaluate `residual` and emit `LEFT` NULL-padding if nothing matched. -/
def joinRowSpec (jt : JoinType) (right : List β) (l : α) : Except ε (List γ) :=
  let cs := right.filter fun r => keysMatch (leftKey l) (rightKey r)
  finishRow merge nullPad residual jt l cs

/-- Reference nested-loop join over all rows of `left`. -/
def joinSpec (jt : JoinType) (left : List α) (right : List β) : Except ε (List γ) :=
  joinRows (joinRowSpec leftKey rightKey merge nullPad residual jt right) left

/-- A hash-table bucket: a canonical key and its matching right rows in build insertion order. -/
abbrev Bucket (β : Type) := List GKey × List β

/-- An immutable hash table built from the non-absent rows of `right`. -/
abbrev HashTable (β : Type) := List (Bucket β)

/-- Insert one right row with canonical key `k` at the end of its bucket (preserving right input order). -/
def insertBucket (k : List GKey) (r : β) : HashTable β → HashTable β
  | [] => [(k, [r])]
  | (k', rs) :: rest =>
    if k' = k then (k', rs ++ [r]) :: rest
    else (k', rs) :: insertBucket k r rest

/-- Build the hash table from `right`, skipping rows with any `NULL`/`MISSING` equi-key. -/
def buildTable (right : List β) : HashTable β :=
  right.foldl (fun tbl r =>
    let rv := rightKey r
    if hasAbsent rv then tbl else insertBucket (joinKey rv) r tbl) []

/-- Probe the hash table for canonical key `k`. -/
def lookupTable (k : List GKey) : HashTable β → List β
  | [] => []
  | (k', rs) :: rest => if k' = k then rs else lookupTable k rest

/-- Hash-join probe of one left row against a prebuilt `HashTable`. -/
def probeRow (jt : JoinType) (tbl : HashTable β) (l : α) : Except ε (List γ) :=
  let lv := leftKey l
  if hasAbsent lv then
    match jt with
    | .inner => .ok []
    | .left => .ok [nullPad l]
  else
    finishRow merge nullPad residual jt l (lookupTable (joinKey lv) tbl)

/-- Hash join: build the immutable table from `right`, then probe `left` row by row. -/
def hashJoin (jt : JoinType) (left : List α) (right : List β) : Except ε (List γ) :=
  let tbl := buildTable rightKey right
  joinRows (probeRow leftKey merge nullPad residual jt tbl) left

theorem lookupTable_insertBucket (k k0 : List GKey) (r : β) (tbl : HashTable β) :
    lookupTable k0 (insertBucket k r tbl) =
      if k = k0 then lookupTable k0 tbl ++ [r] else lookupTable k0 tbl := by
  induction tbl with
  | nil =>
    by_cases h : k = k0 <;> simp [insertBucket, lookupTable, h]
  | cons b rest ih =>
    rcases b with ⟨k', rs⟩
    by_cases h1 : k' = k
    · subst h1
      by_cases h2 : k' = k0
      · subst h2; simp [insertBucket, lookupTable]
      · simp [insertBucket, lookupTable, h2]
    · by_cases h2 : k' = k0
      · subst h2
        have hne : k ≠ k' := fun h => h1 h.symm
        simp [insertBucket, lookupTable, h1, hne]
      · simp [insertBucket, lookupTable, h1, h2, ih]

private theorem lookupTable_foldl_build (k : List GKey) (right : List β) (tbl : HashTable β) :
    lookupTable k (right.foldl (fun t r =>
      let rv := rightKey r
      if hasAbsent rv then t else insertBucket (joinKey rv) r t) tbl) =
    lookupTable k tbl ++ right.filter (fun r => !hasAbsent (rightKey r) && joinKey (rightKey r) == k) := by
  induction right generalizing tbl with
  | nil => simp
  | cons r rs ih =>
    simp only [List.foldl_cons, List.filter_cons]
    by_cases ha : hasAbsent (rightKey r) = true
    · simp only [ha, ite_true, Bool.not_true, Bool.false_and, Bool.false_eq_true, ite_false]
      exact ih tbl
    · have ha' : hasAbsent (rightKey r) = false := by cases h : hasAbsent (rightKey r) <;> simp_all
      simp only [ha', Bool.false_eq_true, ite_false, Bool.not_false, Bool.true_and]
      rw [ih, lookupTable_insertBucket]
      by_cases hk : joinKey (rightKey r) = k
      · simp [hk, List.append_assoc]
      · have hkb : (joinKey (rightKey r) == k) = false := by simpa using hk
        simp [hk, hkb]

/-- Looking up key `k` in `buildTable right` returns exactly the non-absent rows of `right`
whose key equals `k`, in build input order. -/
theorem lookupTable_buildTable (k : List GKey) (right : List β) :
    lookupTable k (buildTable rightKey right) =
      right.filter (fun r => !hasAbsent (rightKey r) && joinKey (rightKey r) == k) := by
  unfold buildTable
  rw [lookupTable_foldl_build]
  rfl

/-- Probing one left row in the hash table equals the nested-loop specification for that row. -/
theorem probeRow_eq_joinRowSpec (jt : JoinType) (right : List β) (l : α) :
    probeRow leftKey merge nullPad residual jt (buildTable rightKey right) l =
      joinRowSpec leftKey rightKey merge nullPad residual jt right l := by
  unfold probeRow joinRowSpec
  by_cases ha : hasAbsent (leftKey l) = true
  · have hnil : right.filter (fun r => keysMatch (leftKey l) (rightKey r)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro r _
      simp [keysMatch, ha]
    simp only [ha, ite_true, hnil, finishRow, probeCandidates]
    cases jt <;> rfl
  · have ha' : hasAbsent (leftKey l) = false := by cases h : hasAbsent (leftKey l) <;> simp_all
    simp only [ha', Bool.false_eq_true, ite_false]
    rw [lookupTable_buildTable]
    congr 1
    apply List.filter_congr
    intro r _
    simp only [keysMatch, ha', Bool.not_false, Bool.true_and]
    by_cases hr : hasAbsent (rightKey r) = true
    · simp [hr]
    · have hr' : hasAbsent (rightKey r) = false := by cases h : hasAbsent (rightKey r) <;> simp_all
      simp only [hr', Bool.not_false, Bool.true_and]
      by_cases h : joinKey (leftKey l) = joinKey (rightKey r)
      · simp [h]
      · have h1 : (joinKey (leftKey l) == joinKey (rightKey r)) = false := by simpa using h
        have h2 : (joinKey (rightKey r) == joinKey (leftKey l)) = false := by
          simpa using (Ne.symm h)
        rw [h1, h2]

/-- **Hash join equals nested-loop join.** For both `INNER` and `LEFT` joins, every residual
predicate, and every input (including NULL/MISSING keys, duplicates, and errors), `hashJoin`
returns the exact same result as `joinSpec`. -/
theorem hashJoin_eq_joinSpec (jt : JoinType) (left : List α) (right : List β) :
    hashJoin leftKey rightKey merge nullPad residual jt left right =
      joinSpec leftKey rightKey merge nullPad residual jt left right := by
  unfold hashJoin joinSpec
  dsimp only
  have h : probeRow leftKey merge nullPad residual jt (buildTable rightKey right) =
      joinRowSpec leftKey rightKey merge nullPad residual jt right := by
    funext l
    exact probeRow_eq_joinRowSpec leftKey rightKey merge nullPad residual jt right l
  rw [h]

/-- **Morsel-parallel hash-join probing equals sequential hash join.** Splitting `left` into
arbitrary consecutive morsels, probing each morsel independently against the shared immutable
`buildTable right`, and concatenating outputs in morsel order yields `hashJoin` on the full
input, with the same row order and the same first error. -/
theorem hashJoin_chunks (jt : JoinType) (chunks : List (List α)) (right : List β) :
    let tbl := buildTable rightKey right
    (chunks.mapM (joinRows (probeRow leftKey merge nullPad residual jt tbl))).map List.flatten =
      hashJoin leftKey rightKey merge nullPad residual jt chunks.flatten right := by
  exact joinRows_chunks (probeRow leftKey merge nullPad residual jt (buildTable rightKey right)) chunks

/-- A left row with an absent (`NULL`/`MISSING`) equi-key yields no rows under `INNER JOIN`. -/
theorem probeRow_absent_inner (tbl : HashTable β) (l : α) (h : hasAbsent (leftKey l) = true) :
    probeRow leftKey merge nullPad residual .inner tbl l = .ok [] := by
  simp [probeRow, h]

/-- A left row with an absent (`NULL`/`MISSING`) equi-key yields one NULL-padded row under `LEFT JOIN`. -/
theorem probeRow_absent_left (tbl : HashTable β) (l : α) (h : hasAbsent (leftKey l) = true) :
    probeRow leftKey merge nullPad residual .left tbl l = .ok [nullPad l] := by
  simp [probeRow, h]

/-- `INNER JOIN` against an empty right table produces no rows (and never calls `residual`). -/
theorem hashJoin_inner_empty_right (left : List α) :
    hashJoin leftKey rightKey merge nullPad residual .inner left ([] : List β) = .ok [] := by
  unfold hashJoin
  dsimp only
  induction left with
  | nil => rfl
  | cons l ls ih =>
    have hstep : probeRow leftKey merge nullPad residual .inner (buildTable rightKey []) l = .ok [] := by
      unfold probeRow buildTable
      dsimp only
      cases hasAbsent (leftKey l) <;> rfl
    simp [joinRows, hstep, ih]

/-- **Safe left-side filter pushdown across `INNER JOIN`.** If `pred : α → Bool` is a total
(error-free) predicate on left rows and `predOut : γ → Bool` agrees with `pred` on every merged
row `merge l r`, then filtering `left` before `INNER JOIN` produces the exact same rows (and
never invents an error; note that pushing a filter can skip residual errors on filtered-out
left rows, so when `residual` is also error-free the two sides are strictly equal). -/
theorem join_push_left_filter_pure
    (pred : α → Bool) (predOut : γ → Bool)
    (hpred : ∀ l r, predOut (merge l r) = pred l)
    (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner (left.filter pred) right =
      (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner left right).map (List.filter predOut) := by
  have hprobe : ∀ l cs,
      ∃ rows matched,
        probeCandidates merge (fun l r => (Except.ok (resPure l r) : Except ε Truth)) l cs = .ok (rows, matched) ∧
        rows.filter predOut = if pred l then rows else [] := by
    intro l cs
    induction cs with
    | nil => exact ⟨[], false, rfl, by cases pred l <;> rfl⟩
    | cons r rs ih =>
      obtain ⟨rows, matched, hp, hf⟩ := ih
      simp only [probeCandidates, hp]
      by_cases ht : passes (resPure l r) = true
      · refine ⟨merge l r :: rows, true, by simp [ht], ?_⟩
        simp only [List.filter_cons, hpred l r, hf]
        cases pred l <;> simp
      · exact ⟨rows, matched, by simp [ht], hf⟩
  unfold joinSpec
  induction left with
  | nil => rfl
  | cons l ls ih =>
    obtain ⟨rows, matched, hp, hf⟩ := hprobe l (right.filter fun r => keysMatch (leftKey l) (rightKey r))
    have hrow : joinRowSpec leftKey rightKey merge nullPad
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner right l = .ok rows := by
      simp [joinRowSpec, finishRow, hp]
    simp only [List.filter_cons]
    by_cases pl : pred l = true
    · simp only [pl, ite_true, joinRows, hrow, ih]
      cases joinRows (joinRowSpec leftKey rightKey merge nullPad
          (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner right) ls with
      | error e => rfl
      | ok rest =>
        simp only [Except.map, List.filter_append, hf, pl, ite_true]
    · have pl' : pred l = false := by cases h : pred l <;> simp_all
      simp only [pl', Bool.false_eq_true, ite_false, joinRows, hrow, ih]
      cases joinRows (joinRowSpec leftKey rightKey merge nullPad
          (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner right) ls with
      | error e => rfl
      | ok rest =>
        simp only [Except.map, List.filter_append, hf, pl', Bool.false_eq_true, ite_false, List.nil_append]

/-- **Safe left-side filter pushdown across `LEFT JOIN`.** When a total left-only predicate `pred`
agrees with `predOut` on both matched rows (`merge l r`) and unmatched NULL-padded rows
(`nullPad l`), filtering `left` before `LEFT JOIN` equals filtering after `LEFT JOIN`. -/
theorem join_push_left_filter_left_pure
    (pred : α → Bool) (predOut : γ → Bool)
    (hpredM : ∀ l r, predOut (merge l r) = pred l)
    (hpredN : ∀ l, predOut (nullPad l) = pred l)
    (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .left (left.filter pred) right =
      (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .left left right).map (List.filter predOut) := by
  have hprobe : ∀ l cs,
      ∃ rows matched,
        probeCandidates merge (fun l r => (Except.ok (resPure l r) : Except ε Truth)) l cs = .ok (rows, matched) ∧
        rows.filter predOut = if pred l then rows else [] := by
    intro l cs
    induction cs with
    | nil => exact ⟨[], false, rfl, by cases pred l <;> rfl⟩
    | cons r rs ih =>
      obtain ⟨rows, matched, hp, hf⟩ := ih
      simp only [probeCandidates, hp]
      by_cases ht : passes (resPure l r) = true
      · refine ⟨merge l r :: rows, true, by simp [ht], ?_⟩
        simp only [List.filter_cons, hpredM l r, hf]
        cases pred l <;> simp
      · exact ⟨rows, matched, by simp [ht], hf⟩
  unfold joinSpec
  induction left with
  | nil => rfl
  | cons l ls ih =>
    obtain ⟨rows, matched, hp, hf⟩ := hprobe l (right.filter fun r => keysMatch (leftKey l) (rightKey r))
    have hrow : joinRowSpec leftKey rightKey merge nullPad
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .left right l =
        .ok (if matched then rows else [nullPad l]) := by
      simp only [joinRowSpec, finishRow, hp]
      cases matched <;> rfl
    simp only [List.filter_cons]
    by_cases pl : pred l = true
    · simp only [pl, ite_true, joinRows, hrow, ih]
      cases joinRows (joinRowSpec leftKey rightKey merge nullPad
          (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .left right) ls with
      | error e => rfl
      | ok rest =>
        simp only [Except.map, List.filter_append]
        cases matched <;> simp [hf, pl, hpredN]
    · have pl' : pred l = false := by cases h : pred l <;> simp_all
      simp only [pl', Bool.false_eq_true, ite_false, joinRows, hrow, ih]
      cases joinRows (joinRowSpec leftKey rightKey merge nullPad
          (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .left right) ls with
      | error e => rfl
      | ok rest =>
        simp only [Except.map, List.filter_append]
        cases matched <;> simp [hf, pl', hpredN]

/-- **Safe right-side filter pushdown across `INNER JOIN`.** If `pred : β → Bool` is a total
predicate on right rows agreeing with `predOut` on merged rows, and `residual` is error-free,
filtering `right` before `INNER JOIN` equals filtering after `INNER JOIN`
(`push_filters_below_joins` in `src/logical/optimizer.rs`). -/
theorem join_push_right_filter_pure
    (pred : β → Bool) (predOut : γ → Bool)
    (hpred : ∀ l r, predOut (merge l r) = pred r)
    (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner left (right.filter pred) =
      (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner left right).map (List.filter predOut) := by
  have hprobe : ∀ l cs,
      ∃ rows1 m1 rows2 m2,
        probeCandidates merge (fun l r => (Except.ok (resPure l r) : Except ε Truth)) l (cs.filter pred) =
          .ok (rows1, m1) ∧
        probeCandidates merge (fun l r => (Except.ok (resPure l r) : Except ε Truth)) l cs =
          .ok (rows2, m2) ∧
        rows1 = rows2.filter predOut := by
    intro l cs
    induction cs with
    | nil => exact ⟨[], false, [], false, rfl, rfl, rfl⟩
    | cons r rs ih =>
      obtain ⟨r1, m1, r2, m2, hp1, hp2, heq⟩ := ih
      simp only [List.filter_cons]
      by_cases pr : pred r = true
      · simp only [pr, ite_true, probeCandidates, hp1, hp2]
        by_cases ht : passes (resPure l r) = true
        · exact ⟨merge l r :: r1, true, merge l r :: r2, true, by simp [ht], by simp [ht],
            by simp [hpred l r, pr, heq]⟩
        · exact ⟨r1, m1, r2, m2, by simp [ht], by simp [ht], heq⟩
      · have pr' : pred r = false := by cases h : pred r <;> simp_all
        simp only [pr', Bool.false_eq_true, ite_false, probeCandidates, hp2]
        by_cases ht : passes (resPure l r) = true
        · exact ⟨r1, m1, merge l r :: r2, true, hp1, by simp [ht],
            by simp [hpred l r, pr', heq]⟩
        · exact ⟨r1, m1, r2, m2, hp1, by simp [ht], heq⟩
  have hfilt : ∀ l,
      (right.filter pred).filter (fun r => keysMatch (leftKey l) (rightKey r)) =
        (right.filter (fun r => keysMatch (leftKey l) (rightKey r))).filter pred := by
    intro l
    rw [List.filter_filter, List.filter_filter]
    apply List.filter_congr
    intro r _
    exact Bool.and_comm _ _
  unfold joinSpec
  induction left with
  | nil => rfl
  | cons l ls ih =>
    obtain ⟨r1, m1, r2, m2, hp1, hp2, heq⟩ :=
      hprobe l (right.filter fun r => keysMatch (leftKey l) (rightKey r))
    have hrow1 : joinRowSpec leftKey rightKey merge nullPad
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner (right.filter pred) l = .ok r1 := by
      simp only [joinRowSpec, hfilt, finishRow, hp1]
    have hrow2 : joinRowSpec leftKey rightKey merge nullPad
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner right l = .ok r2 := by
      simp [joinRowSpec, finishRow, hp2]
    simp only [joinRows, hrow1, hrow2, ih]
    cases joinRows (joinRowSpec leftKey rightKey merge nullPad
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner right) ls with
    | error e => rfl
    | ok rest =>
      simp only [Except.map, List.filter_append, heq]

/-- **Counterexample: pushing a right-side filter below `LEFT JOIN` is unsound.**
With `left = [1]`, `right = [(1, 0)]`, and `WHERE right.v > 0`, filtering after `LEFT JOIN`
drops the matched row `(1, some 0)` yielding `[]`, whereas pushing the filter below `LEFT JOIN`
empties `right` and invents a NULL-padded row `(1, none)`. `push_filters_below_joins` therefore
never pushes right-only predicates below `LEFT JOIN`. -/
theorem join_push_right_filter_left_unsound :
    let left : List Value := [.int 1]
    let right : List (Value × Int) := [(.int 1, 0)]
    let pred : (Value × Int) → Bool := fun r => r.2 > 0
    let predOut : (Value × Option Int) → Bool := fun o => match o.2 with | some v => v > 0 | none => false
    let res : Value → (Value × Int) → Except Unit Truth := fun _ _ => .ok (some true)
    joinSpec (fun l => [l]) (fun r => [r.1]) (fun l r => (l, some r.2)) (fun l => (l, none)) res
        .left left (right.filter pred) = .ok [(.int 1, none)] ∧
      (joinSpec (fun l => [l]) (fun r => [r.1]) (fun l r => (l, some r.2)) (fun l => (l, none)) res
        .left left right).map (List.filter predOut) = .ok [] := by
  constructor <;>
    simp [joinSpec, joinRows, joinRowSpec, finishRow, probeCandidates, keysMatch, hasAbsent,
      joinKey, isAbsent, Truth.passes, List.filter, Except.map]

/-- Fallible row-order `WHERE` filter over a list of rows (`BatchFilterOperator` / `FilterStream`). -/
def filterList {γ ε : Type} (p : γ → Except ε Bool) : List γ → Except ε (List γ)
  | [] => .ok []
  | x :: xs => do
    let keep ← p x
    let rest ← filterList p xs
    pure (if keep then x :: rest else rest)

private theorem filterList_filter_of_sound {γ ε : Type} (semi : γ → Bool) (p : γ → Except ε Bool)
    (hsound : ∀ x, semi x = false → p x = .ok false) (xs : List γ) :
    filterList p (xs.filter semi) = filterList p xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.filter_cons]
    cases hs : semi x with
    | true =>
      simp only [↓reduceIte, filterList, Bind.bind, Except.bind]
      cases p x with
      | error e => rfl
      | ok keep => rw [ih]
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, filterList, hsound x hs, Bind.bind, Except.bind]
      rw [ih]
      cases filterList p xs <;> rfl

/-- **Verified pure-prefix / semi-filter pushdown on the left side before a fallible `WHERE`.**
When a join's residual is error-free and a left-side boolean predicate `semi` agrees with
`semiOut` on every emitted row such that `semiOut row = false → outer row = .ok false`
(holding for both two-valued prefix conjuncts like `a.x IS NOT NULL` and semi-filters like
`a.status = 500 OR a.status IS NULL` before a fallible tail like `a.latency > 100`), filtering
`left` before `INNER` or `LEFT` join yields the exact same output rows and exact same error as
running `outer` after the join (`push_filters_below_joins` in `src/logical/optimizer.rs`). -/
theorem join_push_left_semifilter_fallible
    (semi : α → Bool) (semiOut : γ → Bool) (outer : γ → Except ε Bool)
    (hmerge : ∀ l r, semiOut (merge l r) = semi l)
    (hpad : ∀ l, semiOut (nullPad l) = semi l)
    (hsound : ∀ row, semiOut row = false → outer row = .ok false)
    (resPure : α → β → Truth)
    (kind : JoinType) (left : List α) (right : List β) :
    (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        kind (left.filter semi) right).bind (filterList outer) =
      (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        kind left right).bind (filterList outer) := by
  cases kind with
  | inner =>
    have hpush := join_push_left_filter_pure (ε := ε) leftKey rightKey merge nullPad
      semi semiOut hmerge resPure left right
    rw [hpush]
    cases joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner left right with
    | error e => rfl
    | ok rows =>
      simp only [Except.map, Except.bind]
      exact filterList_filter_of_sound semiOut outer hsound rows
  | left =>
    have hpush := join_push_left_filter_left_pure (ε := ε) leftKey rightKey merge nullPad
      semi semiOut hmerge hpad resPure left right
    rw [hpush]
    cases joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .left left right with
    | error e => rfl
    | ok rows =>
      simp only [Except.map, Except.bind]
      exact filterList_filter_of_sound semiOut outer hsound rows

/-- **Verified pure-prefix / semi-filter pushdown on the right side before a fallible `WHERE`.**
Symmetric to `join_push_left_semifilter_fallible` for `INNER JOIN`: filtering `right` by a
sound semi-filter `semi` before `INNER JOIN` yields the exact same rows and errors under any
potentially fallible outer `WHERE` filter `outer`. -/
theorem join_push_right_semifilter_fallible
    (semi : β → Bool) (semiOut : γ → Bool) (outer : γ → Except ε Bool)
    (hmerge : ∀ l r, semiOut (merge l r) = semi r)
    (hsound : ∀ row, semiOut row = false → outer row = .ok false)
    (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner left (right.filter semi)).bind (filterList outer) =
      (joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
        .inner left right).bind (filterList outer) := by
  have hpush := join_push_right_filter_pure (ε := ε) leftKey rightKey merge nullPad
    semi semiOut hmerge resPure left right
  rw [hpush]
  cases joinSpec leftKey rightKey merge nullPad (fun l r => (Except.ok (resPure l r) : Except ε Truth))
      .inner left right with
  | error e => rfl
  | ok rows =>
    simp only [Except.map, Except.bind]
    exact filterList_filter_of_sound semiOut outer hsound rows

end HashJoin

/-! ## Cross joins

`CrossJoinStream` (`src/execution/stream/join.rs`) pairs every left row with every right row. A
comma join without an equality, `FROM a, b WHERE cond`, and `a JOIN b ON cond` are planned as a
filter above it. That is the inner join without keys whose residual is `cond`
(`joinSpec_no_keys`): so a pair can be tested before it is merged, and the pushdown theorems above
hold for it, with no key and no residual (`cross_push_filters`, `cross_push_semifilters`). -/

section CrossJoin

variable {α β γ ε : Type}
variable (merge : α → β → γ) (nullPad : α → γ)

/-- Every pair of rows, merged: for each left row in order, all right rows in order. -/
def crossRows (left : List α) (right : List β) : List γ :=
  left.flatMap fun l => right.map (merge l)

theorem filterList_append (p : γ → Except ε Bool) (xs ys : List γ) :
    filterList p (xs ++ ys) =
      match filterList p xs with
      | .error e => .error e
      | .ok a => (filterList p ys).map (a ++ ·) := by
  induction xs with
  | nil =>
    simp only [List.nil_append, filterList]
    cases filterList p ys <;> rfl
  | cons x xs ih =>
    simp only [List.cons_append, filterList, ih, Bind.bind, Except.bind]
    cases p x with
    | error e => rfl
    | ok keep =>
      cases filterList p xs with
      | error e => rfl
      | ok a =>
        cases filterList p ys with
        | error e => rfl
        | ok b => cases keep <;> rfl

private theorem keysMatch_nil : keysMatch [] [] = true := by
  simp [keysMatch, hasAbsent, joinKey]

/-- **A filter above a cross join is an inner join without keys**, with the same rows in the same
order and the same first error. `residual l r` is `cond` on the merged row, and need not merge it:
any `residual` that agrees with `cond` will do. -/
theorem joinSpec_no_keys (cond : γ → Except ε Truth) (residual : α → β → Except ε Truth)
    (hpair : ∀ l r, residual l r = cond (merge l r)) (left : List α) (right : List β) :
    joinSpec (fun _ => []) (fun _ => []) merge nullPad residual .inner left right =
      filterList (fun row => (cond row).map passes) (crossRows merge left right) := by
  have hcs : ∀ l : α, (right.filter fun r => keysMatch ((fun _ : α => []) l) ((fun _ : β => []) r)) = right := by
    intro l
    simp [keysMatch_nil]
  have hprobe : ∀ l (cs : List β),
      finishRow merge nullPad residual .inner l cs =
        filterList (fun row => (cond row).map passes) (cs.map (merge l)) := by
    intro l cs
    induction cs with
    | nil => rfl
    | cons r rs ih =>
      simp only [finishRow] at ih
      simp only [finishRow, probeCandidates, hpair, List.map_cons, filterList, Bind.bind, Except.bind, ← ih]
      cases cond (merge l r) with
      | error e => rfl
      | ok t =>
        cases probeCandidates merge residual l rs with
        | error e => rfl
        | ok out =>
          simp only [Except.map]
          cases passes t <;> rfl
  unfold joinSpec crossRows
  induction left with
  | nil => rfl
  | cons l ls ih =>
    simp only [joinRows, joinRowSpec, List.flatMap_cons, filterList_append]
    rw [hcs l, hprobe l right]
    rw [ih]
    cases filterList (fun row => (cond row).map passes) (right.map (merge l)) with
    | error e => rfl
    | ok a =>
      cases filterList (fun row => (cond row).map passes) (ls.flatMap fun l => right.map (merge l)) <;> rfl

/-- **Filters on one table each, moved below a cross join.** If they are error-free, testing them on
the inputs returns exactly the merged rows that pass both. -/
theorem cross_push_filters (predL : α → Bool) (predR : β → Bool) (outL outR : γ → Bool)
    (hl : ∀ l r, outL (merge l r) = predL l) (hr : ∀ l r, outR (merge l r) = predR r)
    (left : List α) (right : List β) :
    crossRows merge (left.filter predL) (right.filter predR) =
      ((crossRows merge left right).filter outR).filter outL := by
  have one : ∀ l, (right.filter predR).map (merge l) = (right.map (merge l)).filter outR := by
    intro l
    rw [List.filter_map]
    congr 1
    exact List.filter_congr fun r _ => (hr l r).symm
  unfold crossRows
  induction left with
  | nil => rfl
  | cons l ls ih =>
    simp only [List.filter_cons, List.flatMap_cons, List.filter_append, ← ih, ← one]
    have side : ((right.filter predR).map (merge l)).filter outL =
        if predL l then (right.filter predR).map (merge l) else [] := by
      rw [List.filter_map]
      have : (outL ∘ merge l) = fun _ => predL l := funext fun r => hl l r
      rw [this]
      cases predL l <;> simp
    rw [side]
    cases predL l <;> simp

/-- **Semi-filters below a cross join, before a `WHERE` that can fail.** A test of one table that
is false only where the whole `WHERE` is false without an error can filter that table: the rows and
the first error stay (`push_filters_below_joins` in `src/logical/optimizer.rs`). -/
theorem cross_push_semifilters (semiL : α → Bool) (semiR : β → Bool) (outL outR : γ → Bool)
    (outer : γ → Except ε Bool)
    (hl : ∀ l r, outL (merge l r) = semiL l) (hr : ∀ l r, outR (merge l r) = semiR r)
    (hsoundL : ∀ row, outL row = false → outer row = .ok false)
    (hsoundR : ∀ row, outR row = false → outer row = .ok false)
    (left : List α) (right : List β) :
    filterList outer (crossRows merge (left.filter semiL) (right.filter semiR)) =
      filterList outer (crossRows merge left right) := by
  rw [cross_push_filters merge semiL semiR outL outR hl hr,
    filterList_filter_of_sound outL outer hsoundL, filterList_filter_of_sound outR outer hsoundR]

/-- **A comma before an inner or a left join.** `a, b JOIN c ON p` is `a, (b JOIN c ON p)`: every row
of `a` with every row of the join. Joining `c` to the pairs of `a` and `b` instead returns the same
rows in the same order, and the same first error of an `ON` that can fail. If `a` is empty, no pair
is tested, so there is no error either: `joinSpec` of no rows is `[]`.
(`from::join_tables` in `src/logical/parser/from.rs`.) -/
theorem joinSpec_cross_assoc {κ δ ω : Type} (leftKey : β → List Value) (rightKey : κ → List Value)
    (join : β → κ → δ) (pad : β → δ) (merge : α → δ → ω)
    (residual : β → κ → Except ε Truth) (jt : JoinType)
    (a : α) (as : List α) (bs : List β) (cs : List κ) :
    joinSpec (fun p : α × β => leftKey p.2) rightKey (fun p c => merge p.1 (join p.2 c))
        (fun p => merge p.1 (pad p.2)) (fun p c => residual p.2 c) jt
        (crossRows Prod.mk (a :: as) bs) cs =
      (joinSpec leftKey rightKey join pad residual jt bs cs).map (crossRows merge (a :: as)) := by
  have hprobe : ∀ (a : α) (b : β) (cs : List κ),
      probeCandidates (fun (p : α × β) c => merge p.1 (join p.2 c)) (fun p c => residual p.2 c) (a, b) cs =
        (probeCandidates join residual b cs).map fun out => (out.1.map (merge a), out.2) := by
    intro a b cs
    induction cs with
    | nil => rfl
    | cons c cs ih =>
      simp only [probeCandidates, ih]
      cases residual b c with
      | error e => rfl
      | ok t =>
        cases probeCandidates join residual b cs with
        | error e => rfl
        | ok out =>
          simp only [Except.map]
          cases passes t <;> rfl
  have hrow : ∀ (a : α) (b : β),
      joinRowSpec (fun p : α × β => leftKey p.2) rightKey (fun p c => merge p.1 (join p.2 c))
          (fun p => merge p.1 (pad p.2)) (fun p c => residual p.2 c) jt cs (a, b) =
        (joinRowSpec leftKey rightKey join pad residual jt cs b).map (List.map (merge a)) := by
    intro a b
    simp only [joinRowSpec, finishRow, hprobe]
    cases probeCandidates join residual b (cs.filter fun c => keysMatch (leftKey b) (rightKey c)) with
    | error e => rfl
    | ok out =>
      obtain ⟨rows, matched⟩ := out
      cases jt <;> cases matched <;> rfl
  have hone : ∀ (a : α) (bs : List β),
      joinRows (joinRowSpec (fun p : α × β => leftKey p.2) rightKey (fun p c => merge p.1 (join p.2 c))
          (fun p => merge p.1 (pad p.2)) (fun p c => residual p.2 c) jt cs) (bs.map (Prod.mk a)) =
        (joinSpec leftKey rightKey join pad residual jt bs cs).map (List.map (merge a)) := by
    intro a bs
    induction bs with
    | nil => rfl
    | cons b bs ih =>
      simp only [joinSpec] at ih
      simp only [List.map_cons, joinRows, joinSpec, hrow, ih]
      cases joinRowSpec leftKey rightKey join pad residual jt cs b with
      | error e => rfl
      | ok out =>
        simp only [Except.map]
        cases joinRows (joinRowSpec leftKey rightKey join pad residual jt cs) bs with
        | error e => rfl
        | ok rest => simp
  induction as generalizing a with
  | nil =>
    have hsingle : crossRows merge [a] = List.map (merge a) := by
      funext rows
      simp [crossRows]
    have hpairs : crossRows Prod.mk [a] bs = bs.map (Prod.mk a) := by simp [crossRows]
    rw [hsingle, hpairs]
    exact hone a bs
  | cons a' as ih =>
    have hcross : crossRows Prod.mk (a :: a' :: as) bs = bs.map (Prod.mk a) ++ crossRows Prod.mk (a' :: as) bs := by
      simp only [crossRows, List.flatMap_cons]
    have ih' := ih a'
    unfold joinSpec at ih' ⊢
    rw [hcross, joinRows_append, ih', hone a bs]
    unfold joinSpec
    cases joinRows (joinRowSpec leftKey rightKey join pad residual jt cs) bs with
    | error e => rfl
    | ok rows => simp [Except.map, crossRows]

/-- **Counterexample: a comma before a `RIGHT JOIN` is not a join from left to right.** With
`a = [1, 2]`, `b = []` and `c = [5]`, `a, b RIGHT JOIN c` has the row of `c` for each row of `a`.
Joined to the pairs of `a` and `b` (there are none), it is returned once and without a row of `a`.
`RIGHT JOIN` is the swapped `LEFT JOIN`. -/
theorem rightJoin_cross_assoc_unsound :
    let key : Int → List Value := fun x => [Value.int x]
    let on : Int → Int → Except Unit Truth := fun _ _ => .ok (some true)
    let a : List Int := [1, 2]
    let b : List Int := []
    let c : List Int := [5]
    (joinSpec key key (fun c b => (some b, c)) (fun c => (none, c)) on .left c b).map
        (crossRows (fun a (bc : Option Int × Int) => (some a, bc.1, bc.2)) a) =
        .ok [(some 1, none, 5), (some 2, none, 5)] ∧
      joinSpec key (fun p : Int × Int => key p.2) (fun c p => (some p.1, some p.2, c))
        (fun c => (none, none, c)) (fun c p => on c p.2) .left c (crossRows Prod.mk a b) =
        .ok [((none : Option Int), (none : Option Int), 5)] := by
  constructor <;> rfl

end CrossJoin

/-! ## Building on the left input

`HashJoinTable::build_bucketed`, `JoinKeyTagOperator`, `TableReplayStream` and
`BucketJoinSource` (`src/execution/batch_hash_join/`), planned by
`src/execution/join_build.rs`.

When the left input is the smaller one, the hash table is built on it instead. The right input
is then read once: each of its rows is tagged with the bucket of the left table that its key
falls in, or dropped when its key is `NULL`/`MISSING` or no left row has it. The tagged rows are
collected into buckets in arrival order, and the join is emitted by walking the left rows in
their order and reading each one's bucket. Nothing about the output depends on which side was
built: `bucketJoin_eq_joinSpec` is an equality of results, including the order of the rows and
the first error of a residual predicate that can fail. -/

section BuildLeft

variable {α β γ ε : Type}
variable (leftKey : α → List Value) (rightKey : β → List Value)
variable (merge : α → β → γ) (nullPad : α → γ)
variable (residual : α → β → Except ε Truth)

/-- Probing two functions that agree on every row of the input gives the same result. -/
theorem joinRows_congr {f g : α → Except ε (List γ)} (ls : List α) (h : ∀ l ∈ ls, f l = g l) :
    joinRows f ls = joinRows g ls := by
  induction ls with
  | nil => rfl
  | cons l ls ih =>
    simp only [joinRows]
    rw [h l (List.mem_cons_self ..), ih (fun x hx => h x (List.mem_cons_of_mem _ hx))]

/-- The bucket of the left table that a right row falls in: its canonical key, when the key is
present and some left row has it. `JoinKeyTagOperator` tags the row with the head of that key's
chain in the left table, which names the same bucket (`lookupTable_buildTable`: one bucket per
canonical key). -/
def tagRow (ltbl : HashTable α) (r : β) : Option (List GKey × β) :=
  if hasAbsent (rightKey r) then none
  else if (lookupTable (joinKey (rightKey r)) ltbl).isEmpty then none
  else some (joinKey (rightKey r), r)

/-- Tag the rows of `right` in input order, dropping those without a bucket. -/
def tagRows (ltbl : HashTable α) (right : List β) : List (List GKey × β) :=
  right.filterMap (tagRow rightKey ltbl)

/-- Collect tagged rows into buckets, each in arrival order. -/
def bucketTable (tagged : List (List GKey × β)) : HashTable β :=
  tagged.foldl (fun tbl p => insertBucket p.1 p.2 tbl) []

/-- Build-left join: build the table on `left`, tag and bucket the rows of `right`, then walk
`left` in order and emit each row's bucket through the same probe as `hashJoin`. -/
def bucketJoin (jt : JoinType) (left : List α) (right : List β) : Except ε (List γ) :=
  let ltbl := buildTable leftKey left
  let buckets := bucketTable (tagRows rightKey ltbl right)
  joinRows (probeRow leftKey merge nullPad residual jt buckets) left

private theorem lookupTable_foldl_bucket (k : List GKey) (tagged : List (List GKey × β))
    (tbl : HashTable β) :
    lookupTable k (tagged.foldl (fun t p => insertBucket p.1 p.2 t) tbl) =
      lookupTable k tbl ++ (tagged.filter (fun p => p.1 == k)).map (·.2) := by
  induction tagged generalizing tbl with
  | nil => simp
  | cons p ps ih =>
    simp only [List.foldl_cons, List.filter_cons]
    rw [ih, lookupTable_insertBucket]
    by_cases hk : p.1 = k
    · simp [hk, List.append_assoc]
    · have hkb : (p.1 == k) = false := by simpa using hk
      simp [hk, hkb]

/-- A bucket holds exactly the tagged rows of its key, in arrival order. -/
theorem lookupTable_bucketTable (k : List GKey) (tagged : List (List GKey × β)) :
    lookupTable k (bucketTable tagged) = (tagged.filter (fun p => p.1 == k)).map (·.2) := by
  unfold bucketTable
  rw [lookupTable_foldl_bucket]
  rfl

/-- For a key that some left row has, the bucket of tagged right rows is the bucket a table
built on all of `right` would hold: the same rows in the same order. -/
theorem lookupTable_bucketTable_tagRows (left : List α) (right : List β) (k : List GKey)
    (hk : lookupTable k (buildTable leftKey left) ≠ []) :
    lookupTable k (bucketTable (tagRows rightKey (buildTable leftKey left) right)) =
      lookupTable k (buildTable rightKey right) := by
  rw [lookupTable_bucketTable, lookupTable_buildTable]
  unfold tagRows
  -- A tagged row carries its own canonical key.
  have htag : ∀ (r : β) (p : List GKey × β),
      tagRow rightKey (buildTable leftKey left) r = some p → p = (joinKey (rightKey r), r) := by
    intro r p hp
    unfold tagRow at hp
    split at hp
    · cases hp
    · split at hp
      · cases hp
      · cases hp; rfl
  induction right with
  | nil => rfl
  | cons r rs ih =>
    simp only [List.filterMap_cons, List.filter_cons]
    by_cases ha : hasAbsent (rightKey r) = true
    · have ht : tagRow rightKey (buildTable leftKey left) r = none := by simp [tagRow, ha]
      rw [ht]
      simp only [ha, Bool.not_true, Bool.false_and, Bool.false_eq_true, ite_false]
      exact ih
    · have ha' : hasAbsent (rightKey r) = false := by cases h : hasAbsent (rightKey r) <;> simp_all
      by_cases hkey : joinKey (rightKey r) = k
      · have hne : (lookupTable (joinKey (rightKey r)) (buildTable leftKey left)).isEmpty = false := by
          rw [hkey]
          cases h : lookupTable k (buildTable leftKey left) with
          | nil => exact absurd h hk
          | cons _ _ => rfl
        have ht : tagRow rightKey (buildTable leftKey left) r = some (joinKey (rightKey r), r) := by
          simp only [tagRow, ha', hne, Bool.false_eq_true, ite_false]
        rw [ht]
        simp [ha', hkey, ih]
      · have hkb : (joinKey (rightKey r) == k) = false := by simpa using hkey
        cases ht : tagRow rightKey (buildTable leftKey left) r with
        | none => simp [ha', hkb, ih]
        | some p =>
          have hp := htag r p ht
          subst hp
          simp [ha', hkb, ih]

/-- Probing the buckets with a row of `left` equals probing a table built on all of `right`. -/
theorem probeRow_bucketTable (jt : JoinType) (left : List α) (right : List β) (l : α) (hl : l ∈ left) :
    probeRow leftKey merge nullPad residual jt
        (bucketTable (tagRows rightKey (buildTable leftKey left) right)) l =
      probeRow leftKey merge nullPad residual jt (buildTable rightKey right) l := by
  unfold probeRow
  by_cases ha : hasAbsent (leftKey l) = true
  · simp [ha]
  · have ha' : hasAbsent (leftKey l) = false := by cases h : hasAbsent (leftKey l) <;> simp_all
    simp only [ha', Bool.false_eq_true, ite_false]
    rw [lookupTable_bucketTable_tagRows]
    rw [lookupTable_buildTable]
    apply List.ne_nil_of_mem (a := l)
    simp [List.mem_filter, hl, ha']

/-- **The build-left join equals the nested-loop join.** For `INNER` and `LEFT` joins, every
residual predicate and every input, `bucketJoin` returns exactly what `joinSpec` returns: the
same rows in the same order, and the same first error. The side the table is built on is not
observable. -/
theorem bucketJoin_eq_joinSpec (jt : JoinType) (left : List α) (right : List β) :
    bucketJoin leftKey rightKey merge nullPad residual jt left right =
      joinSpec leftKey rightKey merge nullPad residual jt left right := by
  rw [← hashJoin_eq_joinSpec]
  unfold bucketJoin hashJoin
  dsimp only
  exact joinRows_congr left
    (fun l hl => probeRow_bucketTable leftKey rightKey merge nullPad residual jt left right l hl)

/-- **Morsel-parallel emission of the build-left join.** With both tables built, emitting the
join for consecutive ranges of left rows and concatenating the results in range order equals
emitting it for the whole left input, with the same row order and the same first error.
`BucketJoinSource` cuts the left table into such ranges for the morsel workers, which run the
operators above the join on them. -/
theorem bucketJoin_chunks (jt : JoinType) (chunks : List (List α)) (right : List β) :
    let buckets := bucketTable (tagRows rightKey (buildTable leftKey chunks.flatten) right)
    (chunks.mapM (joinRows (probeRow leftKey merge nullPad residual jt buckets))).map List.flatten =
      bucketJoin leftKey rightKey merge nullPad residual jt chunks.flatten right := by
  exact joinRows_chunks _ chunks

/-- **Morsel-parallel tagging.** Tagging each morsel of the right input against the shared
left table and concatenating the tagged rows in morsel order equals tagging the whole input, so
the buckets are filled in the right input's order whatever the number of workers. -/
theorem tagRows_chunks (ltbl : HashTable α) (chunks : List (List β)) :
    (chunks.map (tagRows rightKey ltbl)).flatten = tagRows rightKey ltbl chunks.flatten := by
  have h : tagRows rightKey ltbl = List.filterMap (tagRow rightKey ltbl) := rfl
  rw [h, List.filterMap_flatten]

/-- The buckets hold at most the rows of the right input, each once: a right row is kept only
when a left row has its key, however many left rows that is. -/
theorem tagRows_length_le (ltbl : HashTable α) (right : List β) :
    (tagRows rightKey ltbl right).length ≤ right.length := by
  unfold tagRows
  exact List.length_filterMap_le _ _

end BuildLeft

/-! ## Why the inputs are not swapped

Swapping the inputs of an inner join (probing with the right input against a table built on the
left one, and emitting in the right input's order) returns the same rows as a multiset when the
residual predicate cannot fail (`joinSpec_swap_perm`), so a consumer that ignores order, such
as `COUNT(*)`, cannot tell (`joinSpec_swap_count`). The order differs, though
(`swap_changes_order`), and with it every consumer that reads the order: `FIRST`
(`swap_changes_first`), a float `SUM`, `MIN`/`MAX` among numerically equal values, the
first-occurrence order of groups and distinct rows, and a stable sort's ties
(`tests/join_build_side.rs`). The build-left join above keeps the order instead. -/

section Swap

variable {α β γ ε : Type}
variable (leftKey : α → List Value) (rightKey : β → List Value)
variable (merge : α → β → γ)

/-- Equi-key matching is symmetric. -/
theorem keysMatch_comm (xs ys : List Value) : keysMatch xs ys = keysMatch ys xs := by
  unfold keysMatch
  by_cases h : joinKey xs = joinKey ys
  · cases hasAbsent xs <;> cases hasAbsent ys <;> simp [h]
  · have h1 : (joinKey xs == joinKey ys) = false := by simpa using h
    have h2 : (joinKey ys == joinKey xs) = false := by simpa using (Ne.symm h)
    cases hasAbsent xs <;> cases hasAbsent ys <;> simp [h1, h2]

/-- A probe whose every step succeeds concatenates the steps' rows. -/
theorem joinRows_ok {step : α → Except ε (List γ)} {g : α → List γ} (ls : List α)
    (h : ∀ l, step l = .ok (g l)) : joinRows step ls = .ok (ls.flatMap g) := by
  induction ls with
  | nil => rfl
  | cons l ls ih => simp [joinRows, h l, ih, List.flatMap_cons]

/-- With a residual that cannot fail, the candidates that pass are kept in order. -/
theorem probeCandidates_pure (resPure : α → β → Truth) (l : α) (cs : List β) :
    ∃ matched, probeCandidates merge (fun l r => (Except.ok (resPure l r) : Except ε Truth)) l cs =
      .ok ((cs.filter fun r => passes (resPure l r)).map (merge l), matched) := by
  induction cs with
  | nil => exact ⟨false, rfl⟩
  | cons r rs ih =>
    obtain ⟨matched, hp⟩ := ih
    simp only [probeCandidates, hp, List.filter_cons]
    by_cases ht : passes (resPure l r) = true
    · exact ⟨true, by simp [ht]⟩
    · exact ⟨matched, by simp [ht]⟩

/-- **Closed form of an inner join whose residual cannot fail**: for each left row in order,
the right rows whose key matches and that pass the residual, in the right input's order. -/
theorem joinSpec_inner_pure (nullPad : α → γ) (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    joinSpec leftKey rightKey merge nullPad
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner left right =
      .ok (left.flatMap fun l =>
        (right.filter fun r => keysMatch (leftKey l) (rightKey r) && passes (resPure l r)).map (merge l)) := by
  unfold joinSpec
  apply joinRows_ok
  intro l
  obtain ⟨matched, hp⟩ := probeCandidates_pure (ε := ε) merge resPure l
    (right.filter fun r => keysMatch (leftKey l) (rightKey r))
  simp only [joinRowSpec, finishRow, hp, List.filter_filter]
  congr 2
  apply List.filter_congr
  intro r _
  exact Bool.and_comm _ _

private theorem flatMap_ite_singleton (p : β → Bool) (f : β → γ) (ys : List β) :
    (ys.flatMap fun y => if p y then [f y] else []) = (ys.filter p).map f := by
  induction ys with
  | nil => rfl
  | cons y ys ih =>
    by_cases h : p y = true
    · simp [List.flatMap_cons, h, ih]
    · simp [List.flatMap_cons, h, ih]

private theorem flatMap_append_perm (ys : List β) (g h : β → List γ) :
    (ys.flatMap fun y => g y ++ h y).Perm (ys.flatMap g ++ ys.flatMap h) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
    simp only [List.flatMap_cons, List.append_assoc]
    refine List.Perm.append_left (g y) ?_
    refine (List.Perm.append_left (h y) ih).trans ?_
    rw [← List.append_assoc, ← List.append_assoc]
    exact List.Perm.append_right _ List.perm_append_comm

/-- Pairing every `x` with the `y`s it matches, grouped by `x`, is a permutation of pairing
every `y` with the `x`s it matches, grouped by `y`. -/
theorem flatMap_filter_swap_perm (p : α → β → Bool) (f : α → β → γ) (xs : List α) (ys : List β) :
    (xs.flatMap fun x => (ys.filter (p x)).map (f x)).Perm
      (ys.flatMap fun y => (xs.filter fun x => p x y).map fun x => f x y) := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    have hsplit : (ys.flatMap fun y => ((x :: xs).filter fun x => p x y).map fun x => f x y) =
        ys.flatMap fun y => (if p x y then [f x y] else []) ++
          (xs.filter fun x => p x y).map fun x => f x y := by
      congr 1
      funext y
      by_cases h : p x y = true
      · simp [h]
      · simp [h]
    rw [hsplit, List.flatMap_cons]
    refine List.Perm.trans ?_ (flatMap_append_perm ys _ _).symm
    rw [flatMap_ite_singleton (p x) (f x) ys]
    exact List.Perm.append_left _ ih

/-- **The swapped inner join returns the same rows as a multiset.** When the residual cannot
fail, joining `right` to `left` (and merging each pair the same way round) succeeds with a
permutation of the rows of joining `left` to `right`. -/
theorem joinSpec_swap_perm (nullPadL : α → γ) (nullPadR : β → γ) (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    ∃ xs ys,
      joinSpec leftKey rightKey merge nullPadL
          (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner left right = .ok xs ∧
      joinSpec rightKey leftKey (fun r l => merge l r) nullPadR
          (fun r l => (Except.ok (resPure l r) : Except ε Truth)) .inner right left = .ok ys ∧
      xs.Perm ys := by
  refine ⟨_, _, joinSpec_inner_pure leftKey rightKey merge nullPadL resPure left right,
    joinSpec_inner_pure rightKey leftKey (fun r l => merge l r) nullPadR
      (fun r l => resPure l r) right left, ?_⟩
  have h := flatMap_filter_swap_perm
    (fun l r => keysMatch (leftKey l) (rightKey r) && passes (resPure l r)) merge left right
  have hcomm : (fun (r : β) => (left.filter fun l =>
        keysMatch (rightKey r) (leftKey l) && passes (resPure l r)).map fun l => merge l r) =
      fun r => (left.filter fun l =>
        keysMatch (leftKey l) (rightKey r) && passes (resPure l r)).map fun l => merge l r := by
    funext r
    congr 1
    apply List.filter_congr
    intro l _
    rw [keysMatch_comm]
  rw [hcomm]
  exact h

/-- A consumer that ignores order cannot tell the swapped join from the original: both return
the same number of rows, which is what `COUNT(*)` reads. -/
theorem joinSpec_swap_count (nullPadL : α → γ) (nullPadR : β → γ) (resPure : α → β → Truth)
    (left : List α) (right : List β) :
    (joinSpec leftKey rightKey merge nullPadL
        (fun l r => (Except.ok (resPure l r) : Except ε Truth)) .inner left right).map List.length =
      (joinSpec rightKey leftKey (fun r l => merge l r) nullPadR
        (fun r l => (Except.ok (resPure l r) : Except ε Truth)) .inner right left).map List.length := by
  obtain ⟨xs, ys, hx, hy, hp⟩ :=
    joinSpec_swap_perm (ε := ε) leftKey rightKey merge nullPadL nullPadR resPure left right
  rw [hx, hy]
  simp [Except.map, hp.length_eq]

end Swap

/-- **Counterexample: swapping the inputs changes the order of the rows.** With
`left = [true, false]` and `right = [false, true]` the join emits `(true, true)` then
`(false, false)`; the swapped join emits `(false, false)` then `(true, true)`. -/
theorem swap_changes_order :
    let left : List Value := [.bool true, .bool false]
    let right : List Value := [.bool false, .bool true]
    let res : Value → Value → Except Unit Truth := fun _ _ => .ok (some true)
    joinSpec (fun l => [l]) (fun r => [r]) (fun l r => (l, r)) (fun l => (l, l)) res
        .inner left right = .ok [(.bool true, .bool true), (.bool false, .bool false)] ∧
      joinSpec (fun r => [r]) (fun l => [l]) (fun r l => (l, r)) (fun r => (r, r)) res
        .inner right left = .ok [(.bool false, .bool false), (.bool true, .bool true)] := by
  intro left right res
  exact ⟨rfl, rfl⟩

/-- **Counterexample: `FIRST` over a swapped join is unsound.** `FIRST` returns the value of the
first row; on the inputs of `swap_changes_order` that is `(true, true)` for the join and
`(false, false)` for the swapped join, so the inputs may not be swapped under a consumer that
reads the order. -/
theorem swap_changes_first :
    let left : List Value := [.bool true, .bool false]
    let right : List Value := [.bool false, .bool true]
    let res : Value → Value → Except Unit Truth := fun _ _ => .ok (some true)
    (joinSpec (fun l => [l]) (fun r => [r]) (fun l r => (l, r)) (fun l => (l, l)) res
        .inner left right).map List.head? = .ok (some (.bool true, .bool true)) ∧
      (joinSpec (fun r => [r]) (fun l => [l]) (fun r l => (l, r)) (fun r => (r, r)) res
        .inner right left).map List.head? = .ok (some (.bool false, .bool false)) := by
  intro left right res
  exact ⟨rfl, rfl⟩

/-! ## Semi-Join, Anti-Join (`[NOT] IN (SELECT …)`), and `EXISTS` -/

/-- One step of SQL three-valued `x IN ys`. -/
def inSubqueryStep (x : Value) (acc : Truth) (y : Value) : Truth :=
  Truth.or3 acc (if x.isAbsent || y.isAbsent then none else some (eqv x y))

/-- Exact SQL three-valued semantics of `x IN (ys)` where `ys` is the list of values returned by
a single-column subquery: empty `ys` yields `some false` even when `x` is NULL/MISSING; otherwise
a match (`eqv x y`) yields `some true`, any absent operand yields `none` (UNKNOWN) if no match
exists, and otherwise `some false`. -/
def evalInSubquery (x : Value) (ys : List Value) : Truth :=
  ys.foldl (inSubqueryStep x) (some false)

/-- Exact SQL three-valued semantics of `x NOT IN (ys)`: `NOT (x IN (ys))`. -/
def evalNotInSubquery (x : Value) (ys : List Value) : Truth :=
  Truth.not3 (evalInSubquery x ys)

/-- Pre-materialized hash set for batch semi-join / anti-join probing (`SemiJoinSet` in
`src/execution/semi_join.rs`): stores canonical `GKey`s of non-absent subquery values together
with `hasAbsent` (whether the subquery produced any `NULL` or `MISSING`) and `isEmpty`. -/
structure SemiJoinSet where
  keys : List GKey
  hasAbsent : Bool
  isEmpty : Bool
  deriving Repr, DecidableEq

def buildSemiJoinSet (ys : List Value) : SemiJoinSet :=
  { keys := (ys.filter fun y => !y.isAbsent).map gkey
    hasAbsent := ys.any Value.isAbsent
    isEmpty := ys.isEmpty }

/-- Hash-set probe for `x IN (subquery)`. -/
def probeSemiJoin (s : SemiJoinSet) (x : Value) : Truth :=
  if s.isEmpty then some false
  else if x.isAbsent then none
  else if s.keys.contains (gkey x) then some true
  else if s.hasAbsent then none
  else some false

/-- Hash-set probe for `x NOT IN (subquery)`. -/
def probeAntiJoin (s : SemiJoinSet) (x : Value) : Truth :=
  if s.isEmpty then some true
  else if x.isAbsent then none
  else if s.keys.contains (gkey x) then some false
  else if s.hasAbsent then none
  else some true

/-- Naive hash anti-join that forgets `hasAbsent`: unsound when the subquery yields NULL/MISSING. -/
def naiveAntiJoin (s : SemiJoinSet) (x : Value) : Truth :=
  if s.isEmpty then some true
  else if x.isAbsent then none
  else some (!s.keys.contains (gkey x))

private theorem foldl_inSubqueryStep_spec (x : Value) (ys : List Value) (acc : Truth) :
    ys.foldl (inSubqueryStep x) acc = Truth.or3 acc (probeSemiJoin (buildSemiJoinSet ys) x) := by
  induction ys generalizing acc with
  | nil =>
    cases acc with
    | none => rfl
    | some b => cases b <;> rfl
  | cons y ys ih =>
    simp only [List.foldl_cons]
    rw [ih (inSubqueryStep x acc y)]
    unfold inSubqueryStep
    rw [Truth.or3_assoc]
    congr 1
    unfold probeSemiJoin buildSemiJoinSet
    simp only [List.isEmpty_cons, Bool.false_eq_true, ite_false]
    cases hx : x.isAbsent
    · cases hy : y.isAbsent
      · simp only [hy, Bool.false_or, Bool.false_eq_true, ite_false, List.filter_cons, Bool.not_false,
          ite_true, List.map_cons, List.contains_cons, List.any_cons]
        have hbeq : (gkey x == gkey y) = eqv x y := rfl
        rw [hbeq]
        cases heq : eqv x y
        · simp only [Bool.false_or]
          cases ys with
          | nil => rfl
          | cons z zs =>
            simp only [List.isEmpty_cons, Bool.false_eq_true, ite_false]
            cases ((List.filter (fun y => !y.isAbsent) (z :: zs)).map gkey).contains (gkey x) <;>
              cases (z :: zs).any Value.isAbsent <;> rfl
        · simp only [Bool.true_or, ite_true]
          cases ys with
          | nil => rfl
          | cons z zs =>
            simp only [List.isEmpty_cons, Bool.false_eq_true, ite_false]
            cases ((List.filter (fun y => !y.isAbsent) (z :: zs)).map gkey).contains (gkey x) <;>
              cases (z :: zs).any Value.isAbsent <;> rfl
      · simp only [hy, Bool.false_or, ite_true, List.filter_cons, Bool.not_true, Bool.false_eq_true,
          ite_false, List.any_cons, Bool.true_or]
        cases ys with
        | nil => rfl
        | cons z zs =>
          simp only [List.isEmpty_cons, Bool.false_eq_true, ite_false]
          cases ((List.filter (fun y => !y.isAbsent) (z :: zs)).map gkey).contains (gkey x) <;>
            cases (z :: zs).any Value.isAbsent <;> rfl
    · simp only [Bool.true_or, ite_true]
      cases ys with
      | nil => rfl
      | cons z zs => simp [Truth.or3]

/-- **Verified batch semi-join (`IN (SELECT …)`):** probing `buildSemiJoinSet ys` reproduces the
exact SQL three-valued `evalInSubquery x ys` for every value `x` and subquery output `ys`
(including empty subqueries, `NULL`/`MISSING`, and unified `Int64`/`Float64` equality). -/
theorem semiJoin_eq_inSubquery (x : Value) (ys : List Value) :
    probeSemiJoin (buildSemiJoinSet ys) x = evalInSubquery x ys := by
  unfold evalInSubquery
  rw [foldl_inSubqueryStep_spec]
  cases probeSemiJoin (buildSemiJoinSet ys) x with
  | none => rfl
  | some b => cases b <;> rfl

/-- **Verified batch anti-join (`NOT IN (SELECT …)`):** probing `buildSemiJoinSet ys` with
`hasAbsent` tracking reproduces exact SQL three-valued `evalNotInSubquery x ys`. -/
theorem antiJoin_eq_notInSubquery (x : Value) (ys : List Value) :
    probeAntiJoin (buildSemiJoinSet ys) x = evalNotInSubquery x ys := by
  unfold evalNotInSubquery
  rw [← semiJoin_eq_inSubquery]
  unfold probeAntiJoin probeSemiJoin
  cases (buildSemiJoinSet ys).isEmpty <;> cases x.isAbsent <;>
    cases (buildSemiJoinSet ys).keys.contains (gkey x) <;>
    cases (buildSemiJoinSet ys).hasAbsent <;> rfl

/-- **Counterexample: naive hash anti-join is unsound with NULL/MISSING in the subquery.**
For `1 NOT IN (2, NULL)`, SQL three-valued logic yields `none` (UNKNOWN), whereas ignoring
`hasAbsent` wrongly returns `some true`. -/
theorem antiJoin_naive_null_counterexample :
    let ys : List Value := [.int 2, .null]
    evalNotInSubquery (.int 1) ys = none ∧
      probeAntiJoin (buildSemiJoinSet ys) (.int 1) = none ∧
      naiveAntiJoin (buildSemiJoinSet ys) (.int 1) = some true := by
  have hneq : gkey (.int 1) ≠ gkey (.int 2) := by
    intro h
    have hmul : (1 : Int) * scale1074 = 2 * scale1074 := by simpa [gkey, intNumKey] using h
    have hpos : (0 : Int) < scale1074 := scale1074_pos
    omega
  have hbeq : (gkey (.int 1) == gkey (.int 2)) = false := by
    cases h : (gkey (.int 1) == gkey (.int 2))
    · rfl
    · exact absurd (beq_iff_eq.mp h) hneq
  simp [evalNotInSubquery, evalInSubquery, inSubqueryStep, probeAntiJoin, naiveAntiJoin,
    buildSemiJoinSet, isAbsent, eqv, hneq, hbeq, Truth.or3, Truth.not3]

/-- **`EXISTS (SELECT …)` short-circuiting with `LIMIT 1`:** checking whether the first 1 row
exists is equivalent to checking whether the full subquery result is non-empty. -/
theorem exists_eq_limit_one {α : Type} (rows : List α) :
    !(rows.take 1).isEmpty = !rows.isEmpty := by
  cases rows <;> rfl

/-! ## Grace Hash Join external spill (`graceHashJoin_eq_joinSpec`) -/

section GraceSpill

variable {α β γ ε : Type}

/-- Lexicographic comparator on `(left_seq, match_idx)`. -/
def lexPairCmp (a b : Nat × Nat) : Ordering :=
  (compare a.1 b.1).then (compare a.2 b.2)

/-- Strict lexicographic order on `(left_seq, match_idx)`. -/
def lexPairLt (a b : Nat × Nat) : Prop :=
  a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 < b.2)

theorem lexPairCmp_lawful : Sort.Lawful lexPairCmp :=
  (Sort.Lawful.nat.comap Prod.fst).then (Sort.Lawful.nat.comap Prod.snd)

private theorem lexPairLt_ne_gt {a b : Nat × Nat} (h : lexPairLt a b) :
    lexPairCmp a b ≠ .gt := by
  unfold lexPairCmp lexPairLt at *
  rcases h with h1 | ⟨h1, h2⟩
  · have : compare a.1 b.1 = .lt := Nat.compare_eq_lt.mpr h1
    simp [this, Ordering.then]
  · have hc1 : compare a.1 b.1 = .eq := Nat.compare_eq_eq.mpr h1
    have hc2 : compare a.2 b.2 = .lt := Nat.compare_eq_lt.mpr h2
    simp [hc1, hc2, Ordering.then]

private theorem lexPairCmp_eq_iff {a b : Nat × Nat} : lexPairCmp a b = .eq ↔ a = b := by
  unfold lexPairCmp
  cases hc1 : compare a.1 b.1 with
  | lt =>
    have hlt : a.1 < b.1 := Nat.compare_eq_lt.mp hc1
    simp only [Ordering.then, reduceCtorEq, false_iff]
    intro heq; cases heq; omega
  | gt =>
    have hgt : b.1 < a.1 := Nat.compare_eq_gt.mp hc1
    simp only [Ordering.then, reduceCtorEq, false_iff]
    intro heq; cases heq; omega
  | eq =>
    have h1 : a.1 = b.1 := Nat.compare_eq_eq.mp hc1
    simp only [Ordering.then, Nat.compare_eq_eq]
    cases a; cases b
    simp only at h1 ⊢
    constructor
    · intro h2; subst h1; subst h2; rfl
    · intro h; cases h; rfl

private theorem pairwise_lexPairLt_inj :
    ∀ {l : List (γ × (Nat × Nat))}, l.Pairwise (fun a b => lexPairLt a.2 b.2) →
      ∀ a ∈ l, ∀ b ∈ l, a.2 = b.2 → a = b
  | [], _, _, ha, _, _, _ => nomatch ha
  | x :: xs, hp, a, ha, b, hb, heq => by
    obtain ⟨hhead, htail⟩ := List.pairwise_cons.mp hp
    rcases List.mem_cons.mp ha with rfl | ha' <;> rcases List.mem_cons.mp hb with rfl | hb'
    · rfl
    · have hlt := hhead b hb'
      rw [heq] at hlt
      rcases hlt with h1 | ⟨_, h2⟩ <;> omega
    · have hlt := hhead a ha'
      rw [← heq] at hlt
      rcases hlt with h1 | ⟨_, h2⟩ <;> omega
    · exact pairwise_lexPairLt_inj htail a ha' b hb' heq

/-- Sorting any permutation of a list whose `(left_seq, match_idx)` pairs strictly increase
lexicographically recovers the exact original list. -/
theorem sortByLexPair_eq_of_perm_strict {l m : List (γ × (Nat × Nat))}
    (hp : m.Perm l) (hstrict : l.Pairwise (fun a b => lexPairLt a.2 b.2)) :
    Sort.stableSort (fun a b => lexPairCmp a.2 b.2) m = l := by
  have hcmp : Sort.Lawful (fun a b : γ × (Nat × Nat) => lexPairCmp a.2 b.2) :=
    lexPairCmp_lawful.comap Prod.snd
  have hperm : (Sort.stableSort (fun a b => lexPairCmp a.2 b.2) m).Perm l :=
    (Sort.stableSort_perm _ m).trans hp
  have hsorted₁ := Sort.stableSort_sorted hcmp m
  have hsorted₂ : l.Pairwise (fun a b => lexPairCmp a.2 b.2 ≠ .gt) :=
    hstrict.imp fun h => lexPairLt_ne_gt h
  refine Sort.eq_of_perm_of_sorted hcmp ?_ hperm hsorted₁ hsorted₂
  intro a ha b hb hcmpEq
  have ha' : a ∈ l := hperm.mem_iff.mp ha
  exact pairwise_lexPairLt_inj hstrict a ha' b hb (lexPairCmp_eq_iff.mp hcmpEq)

/-- Probe one sequence-tagged partition of left rows, returning either all `(row, (left_seq, match_idx))`
triples emitted by this partition or the first failing `(left_seq, error)` in this partition. -/
def probeTaggedPart (step : α → Except ε (List γ)) :
    List (α × Nat) → Except (Nat × ε) (List (γ × (Nat × Nat)))
  | [] => .ok []
  | (l, seq) :: rest =>
    match step l with
    | .error e => .error (seq, e)
    | .ok outs =>
      match probeTaggedPart step rest with
      | .error err => .error err
      | .ok tail => .ok (outs.zipIdx 0 |>.map (fun p => (p.1, (seq, p.2))) |>.append tail)

/-- Pick the error with the smallest `left_seq` across a list of partition results. -/
def pickMinError : List (Except (Nat × ε) (List (γ × (Nat × Nat)))) → Option (Nat × ε)
  | [] => none
  | .ok _ :: rest => pickMinError rest
  | .error (seq, e) :: rest =>
    match pickMinError rest with
    | none => some (seq, e)
    | some (seq', e') => if seq ≤ seq' then some (seq, e) else some (seq', e')

/-- Collect all emitted rows from partition results (used once `pickMinError = none`). -/
def collectOkRows : List (Except (Nat × ε) (List (γ × (Nat × Nat)))) → List (γ × (Nat × Nat))
  | [] => []
  | .ok rows :: rest => rows ++ collectOkRows rest
  | .error _ :: rest => collectOkRows rest

/-- **Grace Hash Join external spill model:**
1. Partition non-absent `right` rows into `numParts` buckets via `part ∘ joinKey ∘ rightKey`.
2. Partition sequence-tagged `left` rows (`left.zipIdx 0`) into an absent-key unmatched lane
   (NULL-padded for `LEFT JOIN`, empty for `INNER JOIN`) and `numParts` hash buckets.
3. Independently build and probe each partition `p ∈ 0..numParts-1` (`probeTaggedPart`).
4. If any partition fails with a residual error, report the error from the globally earliest
   `left_seq` (`pickMinError`).
5. Otherwise restore exact `(left_seq, match_idx)` order (`Sort.stableSort`) across all
   partitions and the absent-key lane. -/
def graceHashJoin (leftKey : α → List Value) (rightKey : β → List Value)
    (merge : α → β → γ) (nullPad : α → γ)
    (residual : α → β → Except ε Truth) (jt : JoinType)
    (numParts : Nat) (part : List GKey → Nat)
    (left : List α) (right : List β) : Except ε (List γ) :=
  let tagged := left.zipIdx 0
  let absentLane : List (γ × (Nat × Nat)) :=
    match jt with
    | .inner => []
    | .left =>
      (tagged.filter fun e => hasAbsent (leftKey e.1)).map fun e => (nullPad e.1, (e.2, 0))
  let partResults := (List.range numParts).map fun p =>
    let rightP := right.filter fun r => !hasAbsent (rightKey r) && part (joinKey (rightKey r)) == p
    let leftP := tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p
    let tableP := buildTable rightKey rightP
    probeTaggedPart (probeRow leftKey merge nullPad residual jt tableP) leftP
  match pickMinError partResults with
  | some (_, err) => .error err
  | none =>
    let combined := absentLane ++ collectOkRows partResults
    .ok ((Sort.stableSort (fun a b => lexPairCmp a.2 b.2) combined).map Prod.fst)

private theorem probeRow_partition_eq_joinRowSpec
    (leftKey : α → List Value) (rightKey : β → List Value)
    (merge : α → β → γ) (nullPad : α → γ)
    (residual : α → β → Except ε Truth) (jt : JoinType)
    (part : List GKey → Nat) (p : Nat) (right : List β)
    (l : α) (hna : hasAbsent (leftKey l) = false) (hp : part (joinKey (leftKey l)) = p) :
    probeRow leftKey merge nullPad residual jt
        (buildTable rightKey (right.filter fun r => !hasAbsent (rightKey r) && part (joinKey (rightKey r)) == p)) l =
      joinRowSpec leftKey rightKey merge nullPad residual jt right l := by
  unfold probeRow joinRowSpec
  simp only [hna, Bool.false_eq_true, ↓reduceIte]
  rw [lookupTable_buildTable, List.filter_filter]
  congr 2
  funext r
  unfold keysMatch
  simp only [hna, Bool.not_false, Bool.true_and]
  cases hr : hasAbsent (rightKey r) with
  | true => simp
  | false =>
    simp only [Bool.not_false, Bool.true_and]
    cases hk : (joinKey (leftKey l) == joinKey (rightKey r)) with
    | false =>
      have hk' : (joinKey (rightKey r) == joinKey (leftKey l)) = false := by
        cases h : (joinKey (rightKey r) == joinKey (leftKey l)) with
        | false => rfl
        | true =>
          have heq : joinKey (rightKey r) = joinKey (leftKey l) := by simpa using h
          rw [heq] at hk; simp at hk
      simp [hk']
    | true =>
      have heq : joinKey (leftKey l) = joinKey (rightKey r) := by simpa using hk
      simp [← heq, hp]

private theorem probeTaggedPart_congr {s₁ s₂ : α → Except ε (List γ)} :
    ∀ (xs : List (α × Nat)), (∀ e ∈ xs, s₁ e.1 = s₂ e.1) →
      probeTaggedPart s₁ xs = probeTaggedPart s₂ xs
  | [], _ => rfl
  | (l, seq) :: rest, h => by
    simp only [probeTaggedPart, h (l, seq) List.mem_cons_self]
    cases s₂ l with
    | error e => rfl
    | ok outs =>
      rw [probeTaggedPart_congr rest (fun e he => h e (List.mem_cons_of_mem _ he))]

private theorem probeTaggedPart_ok {step : α → Except ε (List γ)} {g : α → List γ} :
    ∀ (xs : List (α × Nat)), (∀ e ∈ xs, step e.1 = .ok (g e.1)) →
      probeTaggedPart step xs =
        .ok (xs.flatMap fun e => (g e.1).zipIdx 0 |>.map fun p => (p.1, (e.2, p.2)))
  | [], _ => rfl
  | (l, seq) :: rest, h => by
    simp only [probeTaggedPart, h (l, seq) List.mem_cons_self, List.flatMap_cons]
    rw [probeTaggedPart_ok rest (fun e he => h e (List.mem_cons_of_mem _ he))]
    rfl

private theorem probeTaggedPart_error_spec {step : α → Except ε (List γ)} :
    ∀ {xs : List (α × Nat)} {seq : Nat} {e : ε},
      probeTaggedPart step xs = .error (seq, e) →
      ∃ l, (l, seq) ∈ xs ∧ step l = .error e ∧
        ∀ l' seq', (l', seq') ∈ xs → seq' < seq →
          (xs.Pairwise (fun a b => a.2 < b.2)) → ∃ outs, step l' = .ok outs
  | [], _, _, h => by cases h
  | (l, s) :: rest, seq, e, h => by
    simp only [probeTaggedPart] at h
    cases hsl : step l with
    | error e0 =>
      rw [hsl] at h
      have hpair : (s, e0) = (seq, e) := by simpa using h
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj hpair
      refine ⟨l, List.mem_cons_self, hsl, ?_⟩
      intro l' seq' hmem hlt hpw
      rcases List.mem_cons.mp hmem with heq | htail
      · cases heq; omega
      · have := (List.pairwise_cons.mp hpw).1 (l', seq') htail
        omega
    | ok outs =>
      rw [hsl] at h
      cases hrest : probeTaggedPart step rest with
      | ok _ => rw [hrest] at h; cases h
      | error err =>
        rw [hrest] at h
        have : err = (seq, e) := by simpa using h
        subst this
        obtain ⟨l0, hl0, hstep0, hprev⟩ := probeTaggedPart_error_spec hrest
        refine ⟨l0, List.mem_cons_of_mem _ hl0, hstep0, ?_⟩
        intro l' seq' hmem hlt hpw
        rcases List.mem_cons.mp hmem with heq | htail
        · cases heq; exact ⟨outs, hsl⟩
        · exact hprev l' seq' htail hlt (List.pairwise_cons.mp hpw).2

private theorem probeTaggedPart_of_first_error {step : α → Except ε (List γ)} :
    ∀ {xs : List (α × Nat)} {l0 : α} {seq0 : Nat} {e0 : ε},
      xs.Pairwise (fun a b => a.2 < b.2) →
      (l0, seq0) ∈ xs →
      step l0 = .error e0 →
      (∀ l' seq', (l', seq') ∈ xs → seq' < seq0 → ∃ outs, step l' = .ok outs) →
      probeTaggedPart step xs = .error (seq0, e0)
  | [], _, _, _, _, hmem, _, _ => nomatch hmem
  | (l, s) :: rest, l0, seq0, e0, hpw, hmem, herr, hok => by
    obtain ⟨hhead, htail⟩ := List.pairwise_cons.mp hpw
    simp only [probeTaggedPart]
    rcases List.mem_cons.mp hmem with heq | hmem'
    · cases heq; rw [herr]
    · have hlt : s < seq0 := hhead (l0, seq0) hmem'
      obtain ⟨outs, hsl⟩ := hok l s List.mem_cons_self hlt
      rw [hsl]
      rw [probeTaggedPart_of_first_error htail hmem' herr
        (fun l' seq' hm hl => hok l' seq' (List.mem_cons_of_mem _ hm) hl)]

private theorem joinRows_error_exists_first {step : α → Except ε (List γ)} :
    ∀ (left : List α) (k : Nat) (e : ε),
      joinRows step left = .error e →
      ∃ l0 seq0, (l0, seq0) ∈ left.zipIdx k ∧ step l0 = .error e ∧
        ∀ l' seq', (l', seq') ∈ left.zipIdx k → seq' < seq0 → ∃ outs, step l' = .ok outs
  | [], _, _, h => by cases h
  | l :: ls, k, e, h => by
    simp only [joinRows] at h
    cases hsl : step l with
    | error e0 =>
      rw [hsl] at h
      have he : e0 = e := by simpa [bind, Except.bind] using h
      subst he
      refine ⟨l, k, by simp [List.zipIdx_cons], hsl, ?_⟩
      intro l' seq' hmem hlt
      have hge := List.le_snd_of_mem_zipIdx hmem
      omega
    | ok outs =>
      rw [hsl] at h
      cases hrest : joinRows step ls with
      | ok _ => rw [hrest] at h; cases h
      | error e' =>
        rw [hrest] at h
        have he : e' = e := by simpa [bind, Except.bind] using h
        subst he
        obtain ⟨l0, seq0, hm, hstep0, hprev⟩ := joinRows_error_exists_first ls (k + 1) e' hrest
        refine ⟨l0, seq0, by simp [List.zipIdx_cons, hm], hstep0, ?_⟩
        intro l' seq' hmem hlt
        simp only [List.zipIdx_cons, List.mem_cons] at hmem
        rcases hmem with heq | hmem'
        · cases heq; exact ⟨outs, hsl⟩
        · exact hprev l' seq' hmem' hlt

private theorem joinRows_ok_all {step : α → Except ε (List γ)} :
    ∀ (left : List α) (outs : List γ),
      joinRows step left = .ok outs →
      ∃ g : α → List γ, (∀ l ∈ left, step l = .ok (g l)) ∧ outs = left.flatMap g
  | [], outs, h => by
    have : outs = [] := by simpa [joinRows, pure, Except.pure] using h.symm
    subst this
    exact ⟨fun _ => [], by simp, rfl⟩
  | l :: ls, outs, h => by
    simp only [joinRows] at h
    cases hsl : step l with
    | error e => rw [hsl] at h; cases h
    | ok o1 =>
      rw [hsl] at h
      cases hrest : joinRows step ls with
      | error e => rw [hrest] at h; cases h
      | ok o2 =>
        rw [hrest] at h
        have houts : outs = o1 ++ o2 := by simpa [bind, Except.bind, pure, Except.pure] using h.symm
        obtain ⟨g, hg, ho2⟩ := joinRows_ok_all ls o2 hrest
        classical
        refine ⟨fun x => if x = l then o1 else g x, ?_, ?_⟩
        · intro x hx
          rcases List.mem_cons.mp hx with rfl | hx'
          · simp [hsl]
          · by_cases hxl : x = l
            · subst hxl; simp [hsl]
            · simp [hxl, hg x hx']
        · rw [houts, ho2, List.flatMap_cons]
          simp only [↓reduceIte]
          congr 1
          have hcongr : ∀ {τ υ : Type} (f₁ f₂ : τ → List υ) (xs : List τ),
              (∀ x ∈ xs, f₁ x = f₂ x) → xs.flatMap f₁ = xs.flatMap f₂ := by
            intro τ υ f₁ f₂ xs hxs
            induction xs with
            | nil => rfl
            | cons x xs ih =>
              simp only [List.flatMap_cons, hxs x List.mem_cons_self,
                ih (fun y hy => hxs y (List.mem_cons_of_mem _ hy))]
          apply hcongr
          intro x hx
          by_cases hxl : x = l
          · subst hxl
            have h1 := hg x hx
            rw [hsl] at h1
            have : o1 = g x := by simpa using h1
            simp [this]
          · simp [hxl]

private theorem pickMinError_none_of_all_ok :
    ∀ (rs : List (Except (Nat × ε) (List (γ × (Nat × Nat))))),
      (∀ r ∈ rs, ∃ xs, r = .ok xs) → pickMinError rs = none
  | [], _ => rfl
  | r :: rs, h => by
    obtain ⟨xs, rfl⟩ := h r List.mem_cons_self
    exact pickMinError_none_of_all_ok rs (fun r' hr' => h r' (List.mem_cons_of_mem _ hr'))

private theorem collectOkRows_map_ok {ι : Type} (f : ι → List (γ × (Nat × Nat))) (xs : List ι) :
    collectOkRows (xs.map fun i => (Except.ok (f i) : Except (Nat × ε) (List (γ × (Nat × Nat))))) =
      (xs.map f).flatten := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp [collectOkRows, ih]

private theorem pickMinError_spec_min {rs : List (Except (Nat × ε) (List (γ × (Nat × Nat))))}
    {seq0 : Nat} {e0 : ε}
    (hmem : Except.error (seq0, e0) ∈ rs)
    (hmin : ∀ s e, Except.error (s, e) ∈ rs → (s = seq0 ∧ e = e0) ∨ seq0 < s) :
    pickMinError rs = some (seq0, e0) := by
  induction rs with
  | nil => cases hmem
  | cons r rs ih =>
    rcases r with ⟨s, e⟩ | rows
    · simp only [pickMinError]
      rcases List.mem_cons.mp hmem with hhead | htail
      · have hp : (s, e) = (seq0, e0) := by simpa using hhead.symm
        obtain ⟨rfl, rfl⟩ := Prod.mk.inj hp
        cases hrest : pickMinError rs with
        | none => rfl
        | some pe =>
          -- Every error in `rs` has index ≥ `s`!
          have hmem_pe : ∀ (l : List (Except (Nat × ε) (List (γ × (Nat × Nat))))) (p : Nat × ε),
              pickMinError l = some p → Except.error p ∈ l := by
            intro l
            induction l with
            | nil => intro _ h; cases h
            | cons x xs ihx =>
              intro p hp'
              cases x with
              | ok _ => exact List.mem_cons_of_mem _ (ihx p hp')
              | error pe' =>
                rcases pe' with ⟨s', e'⟩
                simp only [pickMinError] at hp'
                cases hxs : pickMinError xs with
                | none =>
                  rw [hxs] at hp'
                  have : (s', e') = p := by simpa using hp'
                  subst this; exact List.mem_cons_self
                | some q =>
                  rcases q with ⟨sq, eq⟩
                  rw [hxs] at hp'
                  by_cases hle : s' ≤ sq
                  · simp only [hle, ↓reduceIte, Option.some.injEq] at hp'
                    subst hp'; exact List.mem_cons_self
                  · simp only [hle, ↓reduceIte, Option.some.injEq] at hp'
                    subst hp'; exact List.mem_cons_of_mem _ (ihx (sq, eq) hxs)
          have hin := List.mem_cons_of_mem (Except.error (s, e)) (hmem_pe rs pe hrest)
          rcases hmin pe.1 pe.2 hin with ⟨h1, _⟩ | hlt
          · have : s ≤ pe.1 := by omega
            simp [this]
          · have : s ≤ pe.1 := by omega
            simp [this]
      · have hih := ih htail (fun s' e' hm => hmin s' e' (List.mem_cons_of_mem _ hm))
        rw [hih]
        rcases hmin s e List.mem_cons_self with ⟨rfl, rfl⟩ | hlt
        · simp
        · have : ¬(s ≤ seq0) := by omega
          simp [this]
    · simp only [pickMinError]
      rcases List.mem_cons.mp hmem with hhead | htail
      · cases hhead
      · exact ih htail (fun s' e' hm => hmin s' e' (List.mem_cons_of_mem _ hm))

private theorem flatMap_zipIdx_pairwise_lexPairLt (g : α → List γ) :
    ∀ {xs : List (α × Nat)}, xs.Pairwise (fun a b => a.2 < b.2) →
      (xs.flatMap fun e => (g e.1).zipIdx 0 |>.map fun p => (p.1, (e.2, p.2))).Pairwise
        (fun a b => lexPairLt a.2 b.2)
  | [], _ => List.Pairwise.nil
  | (l, seq) :: rest, hpw => by
    obtain ⟨hhead, htail⟩ := List.pairwise_cons.mp hpw
    rw [List.flatMap_cons, List.pairwise_append]
    refine ⟨?_, flatMap_zipIdx_pairwise_lexPairLt g htail, ?_⟩
    · rw [List.pairwise_map]
      exact (Sort.zipIdx_pairwise_snd_lt (g l) 0).imp fun h => Or.inr ⟨rfl, h⟩
    · intro a ha b hb
      obtain ⟨pa, _, rfl⟩ := List.mem_map.mp ha
      obtain ⟨e, he, hb'⟩ := List.mem_flatMap.mp hb
      obtain ⟨pb, _, rfl⟩ := List.mem_map.mp hb'
      exact Or.inl (hhead e he)

private theorem flatMap_zipIdx_map_fst (g : α → List γ) (xs : List (α × Nat)) :
    (xs.flatMap fun e => (g e.1).zipIdx 0 |>.map fun p => (p.1, (e.2, p.2))).map Prod.fst =
      (xs.map Prod.fst).flatMap g := by
  induction xs with
  | nil => rfl
  | cons e es ih =>
    simp only [List.flatMap_cons, List.map_append, List.map_cons, List.map_map, ih]
    congr 1
    change ((g e.1).zipIdx 0).map Prod.fst = g e.1
    exact List.zipIdx_map_fst 0 (g e.1)

private theorem filter_not_append_filter_perm' {τ : Type} (p : τ → Bool) :
    ∀ (l : List τ), (l.filter p ++ l.filter (fun x => !p x)).Perm l
  | [] => by simp
  | a :: as => by
    simp only [List.filter_cons]
    cases hpa : p a with
    | true =>
      simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte, List.cons_append]
      exact (filter_not_append_filter_perm' p as).cons a
    | false =>
      simp only [Bool.not_false, Bool.false_eq_true, ↓reduceIte]
      exact List.perm_middle.trans ((filter_not_append_filter_perm' p as).cons a)

private def absentOut (nullPad : α → γ) : JoinType → α → List γ
  | .inner, _ => []
  | .left, l => [nullPad l]

private theorem perm_flatMap {τ υ : Type} (f : τ → List υ) {xs ys : List τ} (h : xs.Perm ys) :
    (xs.flatMap f).Perm (ys.flatMap f) := by
  induction h with
  | nil => exact List.Perm.nil
  | cons x _ ih => exact List.Perm.append_left (f x) ih
  | swap x y l =>
    simp only [List.flatMap_cons, ← List.append_assoc]
    exact List.Perm.append_right _ List.perm_append_comm
  | trans _ _ ih1 ih2 => exact ih1.trans ih2

private theorem flatMap_flatten_eq {τ υ : Type} (f : τ → List υ) :
    ∀ (xss : List (List τ)), xss.flatten.flatMap f = (xss.map (List.flatMap f)).flatten
  | [] => rfl
  | xs :: xss => by
    simp only [List.flatten_cons, List.flatMap_append, List.map_cons, flatMap_flatten_eq f xss]

/-- **Grace Hash Join external spill equals nested-loop `joinSpec`.**
For both `INNER` and `LEFT` joins, arbitrary residual predicates (including fallible ones),
and any hash partitioning function `part` into `numParts` buckets, `graceHashJoin` produces
the exact same result as `joinSpec`: the exact same rows in the exact same `(left, right)`
order on success, and the exact same earliest-left-row error on failure. -/
theorem graceHashJoin_eq_joinSpec (leftKey : α → List Value) (rightKey : β → List Value)
    (merge : α → β → γ) (nullPad : α → γ)
    (residual : α → β → Except ε Truth) (jt : JoinType)
    (numParts : Nat) (part : List GKey → Nat)
    (hpart : ∀ k, part k < numParts)
    (left : List α) (right : List β) :
    graceHashJoin leftKey rightKey merge nullPad residual jt numParts part left right =
      joinSpec leftKey rightKey merge nullPad residual jt left right := by
  unfold graceHashJoin joinSpec
  dsimp only
  let step := joinRowSpec leftKey rightKey merge nullPad residual jt right
  let tagged := left.zipIdx 0
  have hpartEq :
      (List.range numParts).map (fun p =>
        probeTaggedPart
          (probeRow leftKey merge nullPad residual jt
            (buildTable rightKey (right.filter fun r => !hasAbsent (rightKey r) && part (joinKey (rightKey r)) == p)))
          (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p)) =
      (List.range numParts).map (fun p =>
        probeTaggedPart step
          (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p)) := by
    apply List.map_congr_left
    intro p _
    apply probeTaggedPart_congr
    intro e he
    have hf := (List.mem_filter.mp he).2
    simp only [Bool.and_eq_true, Bool.not_eq_true', beq_iff_eq] at hf
    exact probeRow_partition_eq_joinRowSpec leftKey rightKey merge nullPad residual jt part p right
      e.1 hf.1 hf.2
  rw [hpartEq]
  have hstep_absent : ∀ l, hasAbsent (leftKey l) = true →
      step l = .ok (absentOut nullPad jt l) := by
    intro l ha
    simp only [step, joinRowSpec]
    have hfilt : right.filter (fun r => keysMatch (leftKey l) (rightKey r)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro r _
      simp [keysMatch, ha]
    rw [hfilt]
    cases jt <;> rfl
  cases hspec : joinRows step left with
  | error e0 =>
    obtain ⟨l0, seq0, hmem0, hfail0, hprev0⟩ := joinRows_error_exists_first left 0 e0 hspec
    have hna0 : hasAbsent (leftKey l0) = false := by
      cases ha : hasAbsent (leftKey l0) with
      | false => rfl
      | true => rw [hstep_absent l0 ha] at hfail0; cases hfail0
    let p0 := part (joinKey (leftKey l0))
    have hp0_mem : p0 ∈ List.range numParts := List.mem_range.mpr (hpart _)
    have hleftP0_pw :
        (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p0).Pairwise
          (fun a b => a.2 < b.2) :=
      (Sort.zipIdx_pairwise_snd_lt left 0).sublist (List.filter_sublist)
    have hmem_p0 : (l0, seq0) ∈
        tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p0 := by
      rw [List.mem_filter]
      exact ⟨hmem0, by simp [hna0, p0]⟩
    have herr_p0 :
        probeTaggedPart step
          (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p0) =
        .error (seq0, e0) :=
      probeTaggedPart_of_first_error hleftP0_pw hmem_p0 hfail0
        (fun l' seq' hm hlt => hprev0 l' seq' (List.mem_filter.mp hm).1 hlt)
    have hmem_rs : Except.error (seq0, e0) ∈
        (List.range numParts).map (fun p =>
          probeTaggedPart step
            (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p)) :=
      List.mem_map.mpr ⟨p0, hp0_mem, herr_p0⟩
    have hmin_rs : ∀ s e, Except.error (s, e) ∈
        (List.range numParts).map (fun p =>
          probeTaggedPart step
            (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p)) →
        (s = seq0 ∧ e = e0) ∨ seq0 < s := by
      intro s e hmr
      obtain ⟨p, _, hp_eq⟩ := List.mem_map.mp hmr
      obtain ⟨l', hl'_in, hstep_l', _⟩ := probeTaggedPart_error_spec hp_eq
      have hl'_tagged : (l', s) ∈ tagged := (List.mem_filter.mp hl'_in).1
      by_cases hlt : s < seq0
      · obtain ⟨outs, hok⟩ := hprev0 l' s hl'_tagged hlt
        rw [hok] at hstep_l'; cases hstep_l'
      · by_cases heq : s = seq0
        · subst heq
          have hpair_eq := Sort.zipIdx_ext hl'_tagged hmem0 rfl
          have hl_eq : l' = l0 := congrArg Prod.fst hpair_eq
          subst hl_eq
          rw [hfail0] at hstep_l'
          exact Or.inl ⟨rfl, by simpa using hstep_l'.symm⟩
        · exact Or.inr (by omega)
    rw [pickMinError_spec_min hmem_rs hmin_rs]
  | ok outs =>
    obtain ⟨g, hg, rfl⟩ := joinRows_ok_all left outs hspec
    have hpart_ok : ∀ p,
        probeTaggedPart step
          (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p) =
        .ok ((tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p).flatMap
          fun e => (g e.1).zipIdx 0 |>.map fun pr => (pr.1, (e.2, pr.2))) := by
      intro p
      apply probeTaggedPart_ok
      intro e he
      have hm := (List.mem_filter.mp he).1
      have hl : e.1 ∈ left := by
        have := List.mem_map_of_mem (f := Prod.fst) hm
        rwa [List.zipIdx_map_fst] at this
      exact hg e.1 hl
    have hmap_ok :
        (List.range numParts).map (fun p =>
          probeTaggedPart step
            (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p)) =
        (List.range numParts).map (fun p =>
          Except.ok ((tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p).flatMap
            fun e => (g e.1).zipIdx 0 |>.map fun pr => (pr.1, (e.2, pr.2)))) :=
      List.map_congr_left (fun p _ => hpart_ok p)
    rw [hmap_ok]
    rw [pickMinError_none_of_all_ok _ (fun r hr => by
      obtain ⟨p, _, rfl⟩ := List.mem_map.mp hr; exact ⟨_, rfl⟩)]
    dsimp only
    rw [collectOkRows_map_ok]
    congr 1
    let emitTagged : α × Nat → List (γ × (Nat × Nat)) :=
      fun e => (g e.1).zipIdx 0 |>.map fun pr => (pr.1, (e.2, pr.2))
    have hge : ∀ e ∈ tagged.filter (fun e => hasAbsent (leftKey e.1)),
        g e.1 = absentOut nullPad jt e.1 := by
      intro e he
      obtain ⟨hm, ha⟩ := List.mem_filter.mp he
      have hl : e.1 ∈ left := by
        have := List.mem_map_of_mem (f := Prod.fst) hm
        rwa [List.zipIdx_map_fst] at this
      have h1 := hg e.1 hl
      rw [hstep_absent e.1 ha] at h1
      exact (Except.ok.inj h1).symm
    have hmap_abs : ∀ (xs : List (α × Nat)), (∀ e ∈ xs, g e.1 = [nullPad e.1]) →
        xs.map (fun e => (nullPad e.1, (e.2, 0))) = xs.flatMap emitTagged := by
      intro xs
      induction xs with
      | nil => intro _; rfl
      | cons e es ih =>
        intro h
        have h1 := h e List.mem_cons_self
        simp only [List.map_cons, List.flatMap_cons, emitTagged, h1, List.zipIdx_cons,
          List.zipIdx_nil, List.map_nil, List.singleton_append]
        congr 1
        exact ih (fun e' he' => h e' (List.mem_cons_of_mem _ he'))
    have habsent_eq :
        (match jt with
          | .inner => ([] : List (γ × (Nat × Nat)))
          | .left => (left.zipIdx 0 |>.filter fun e => hasAbsent (leftKey e.1)).map fun e => (nullPad e.1, (e.2, 0))) =
        (tagged.filter fun e => hasAbsent (leftKey e.1)).flatMap emitTagged := by
      cases jt with
      | inner =>
        symm
        rw [List.flatMap_eq_nil_iff]
        intro e he
        simp [emitTagged, hge e he, absentOut]
      | left =>
        exact hmap_abs (tagged.filter fun e => hasAbsent (leftKey e.1)) hge
    rw [habsent_eq]
    -- The flattened non-absent partitions are a permutation of `tagged.filter (!hasAbsent)`.
    let nonAbs := tagged.filter fun e => !hasAbsent (leftKey e.1)
    have hparts_flat :
        ((List.range numParts).map fun p =>
          (tagged.filter fun e => !hasAbsent (leftKey e.1) && part (joinKey (leftKey e.1)) == p).flatMap
            emitTagged).flatten =
        (((List.range numParts).map fun p =>
          nonAbs.filter fun e => part (joinKey (leftKey e.1)) == p).flatten).flatMap emitTagged := by
      rw [flatMap_flatten_eq, List.map_map]
      congr 1
      apply List.map_congr_left
      intro p _
      simp only [Function.comp_def, nonAbs, List.filter_filter]
      congr 1
      apply List.filter_congr
      intro e _
      exact Bool.and_comm _ _
    rw [hparts_flat]
    have hperm_nonAbs :
        (((List.range numParts).map fun p =>
          nonAbs.filter fun e => part (joinKey (leftKey e.1)) == p).flatten).Perm nonAbs :=
      range_filter_flatten_perm (fun e => part (joinKey (leftKey e.1))) numParts nonAbs
        (fun e _ => hpart _)
    have hperm_all :
        ((tagged.filter fun e => hasAbsent (leftKey e.1)) ++
          (((List.range numParts).map fun p =>
            nonAbs.filter fun e => part (joinKey (leftKey e.1)) == p).flatten)).Perm tagged :=
      (List.Perm.append_left _ hperm_nonAbs).trans
        (filter_not_append_filter_perm' (fun e => hasAbsent (leftKey e.1)) tagged)
    have hperm_rows :
        ((tagged.filter fun e => hasAbsent (leftKey e.1)).flatMap emitTagged ++
          (((List.range numParts).map fun p =>
            nonAbs.filter fun e => part (joinKey (leftKey e.1)) == p).flatten).flatMap emitTagged).Perm
        (tagged.flatMap emitTagged) := by
      rw [← List.flatMap_append]
      exact perm_flatMap emitTagged hperm_all
    have hstrict : (tagged.flatMap emitTagged).Pairwise (fun a b => lexPairLt a.2 b.2) :=
      flatMap_zipIdx_pairwise_lexPairLt g (Sort.zipIdx_pairwise_snd_lt left 0)
    rw [sortByLexPair_eq_of_perm_strict hperm_rows hstrict]
    rw [flatMap_zipIdx_map_fst g tagged, List.zipIdx_map_fst]

end GraceSpill

/-! ## Scoped Column Resolution (`ColumnScope`) and 3-Table Chained Joins

Models `ColumnScope` and `resolve_column_path` (`src/execution/batch.rs`) across multi-way joins
and proves that:
1. Appending right-side columns with a distinct alias (or `bareOnly` LEFT JOIN NULL-padding)
   never shadows an earlier table's qualified alias (`scopedJoin_preserves_left_alias`).
2. Appending a right-side column that allows bare access shadows an earlier bare column of the
   same name (`scopedJoin_bare_right_shadows`), whereas `qualifiedOnly` right-side columns never
   shadow earlier bare columns (`scopedJoin_qualifiedOnly_never_shadows_bare`).
3. A 3-table left-deep chained hash join `((A ⋈₁ B) ⋈₂ C)` equals the composed nested-loop
   specification (`chainedHashJoin_eq_chainedJoinSpec`) and commutes with morsel-parallel
   chunking of the leftmost probe table (`chainedHashJoin_chunks`). -/

/-- Table-scope visibility of a column in a joined batch (`ColumnScope` in `src/execution/batch.rs`). -/
inductive ColumnScope where
  | both (alias : String) (preserveBare : Bool)
  | qualifiedOnly (alias : String)
  | bareOnly
  deriving Repr, DecidableEq, Inhabited

def ColumnScope.matchesAlias (alias : String) : ColumnScope → Bool
  | .both a _ | .qualifiedOnly a => a == alias
  | .bareOnly => false

def ColumnScope.allowsBare : ColumnScope → Bool
  | .both _ p => p
  | .qualifiedOnly _ => false
  | .bareOnly => true

/-- A scoped column slot: `(name, scope, value)`. -/
structure ScopedCol where
  name : String
  scope : ColumnScope
  val : Value
  deriving Repr, DecidableEq

/-- Resolve a qualified reference `alias.col` against a list of scoped columns (rightmost match,
matching `Iterator::rposition` in `resolve_column_path`). -/
def resolveQualified (cols : List ScopedCol) (alias col : String) : Value :=
  match cols.reverse.find? (fun c => c.scope.matchesAlias alias && c.name == col) with
  | some c => c.val
  | none => .missing

/-- Resolve a bare reference `col` against a list of scoped columns (rightmost match whose scope
allows bare access, matching `resolve_column_path`). -/
def resolveBare (cols : List ScopedCol) (col : String) : Value :=
  match cols.reverse.find? (fun c => c.scope.allowsBare && c.name == col) with
  | some c => c.val
  | none => .missing

private theorem find?_append_of_none {α : Type} (p : α → Bool) (xs ys : List α)
    (h : xs.find? p = none) : (xs ++ ys).find? p = ys.find? p := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.find?_cons] at h
    cases hpx : p x with
    | true => rw [hpx] at h; cases h
    | false =>
      rw [hpx] at h
      simp only [List.cons_append, List.find?_cons, hpx]
      exact ih h

private theorem find?_append_of_some {α : Type} (p : α → Bool) (xs ys : List α) {a : α}
    (h : xs.find? p = some a) : (xs ++ ys).find? p = some a := by
  induction xs with
  | nil => simp at h
  | cons x xs ih =>
    simp only [List.find?_cons] at h
    cases hpx : p x with
    | true =>
      rw [hpx] at h
      simp only [List.cons_append, List.find?_cons, hpx]
      exact h
    | false =>
      rw [hpx] at h
      simp only [List.cons_append, List.find?_cons, hpx]
      exact ih h

private theorem find?_eq_none_of_forall {α : Type} (p : α → Bool) (xs : List α)
    (h : ∀ x ∈ xs, p x = false) : xs.find? p = none := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.find?_cons, h x List.mem_cons_self]
    exact ih (fun y hy => h y (List.mem_cons_of_mem _ hy))

/-- **Qualified left aliases are never shadowed across joins.**
Appending right-side columns whose scopes do not match `alias` (distinct table alias or `bareOnly`
LEFT JOIN NULL-padding) leaves `alias.col` resolution identical to `leftCols`. -/
theorem scopedJoin_preserves_left_alias (leftCols rightCols : List ScopedCol) (alias col : String)
    (hdisj : ∀ c ∈ rightCols, c.scope.matchesAlias alias = false) :
    resolveQualified (leftCols ++ rightCols) alias col = resolveQualified leftCols alias col := by
  unfold resolveQualified
  rw [List.reverse_append]
  have hnone : rightCols.reverse.find? (fun c => c.scope.matchesAlias alias && c.name == col) = none := by
    apply find?_eq_none_of_forall
    intro c hc
    have hmem : c ∈ rightCols := List.mem_reverse.mp hc
    simp [hdisj c hmem]
  rw [find?_append_of_none _ _ _ hnone]

/-- **Bare right-side columns shadow earlier bare columns of the same name** (matching
`LinkedHashMap::insert` in row-mode `HashJoinStream` and `rposition` in `resolve_column_path`). -/
theorem scopedJoin_bare_right_shadows (leftCols rightCols : List ScopedCol) (col : String)
    {c : ScopedCol}
    (hright : rightCols.reverse.find? (fun x => x.scope.allowsBare && x.name == col) = some c) :
    resolveBare (leftCols ++ rightCols) col = c.val := by
  unfold resolveBare
  rw [List.reverse_append, find?_append_of_some _ _ _ hright]

/-- **`QualifiedOnly` right-side columns (explicit `AS` alias or qualified LEFT JOIN slots) never
shadow earlier bare columns.** -/
theorem scopedJoin_qualifiedOnly_never_shadows_bare (leftCols rightCols : List ScopedCol)
    (col : String) (hqual : ∀ c ∈ rightCols, c.scope.allowsBare = false) :
    resolveBare (leftCols ++ rightCols) col = resolveBare leftCols col := by
  unfold resolveBare
  rw [List.reverse_append]
  have hnone : rightCols.reverse.find? (fun c => c.scope.allowsBare && c.name == col) = none := by
    apply find?_eq_none_of_forall
    intro c hc
    have hmem : c ∈ rightCols := List.mem_reverse.mp hc
    simp [hqual c hmem]
  rw [find?_append_of_none _ _ _ hnone]

/-- Demote a column's scope so it no longer participates in bare-column lookup while preserving
its qualified table alias (if any). Models swapping `a RIGHT JOIN b` into a `LEFT`-style join
probed by `b` and built on `a`, where bare columns of `b` must continue shadowing bare columns
of `a`. -/
def ColumnScope.demoteBare : ColumnScope → ColumnScope
  | .both a _ => .qualifiedOnly a
  | .qualifiedOnly a => .qualifiedOnly a
  | .bareOnly => .qualifiedOnly ""

theorem ColumnScope.demoteBare_allowsBare (s : ColumnScope) :
    s.demoteBare.allowsBare = false := by
  cases s <;> rfl

theorem ColumnScope.demoteBare_matchesAlias (s : ColumnScope) {alias : String}
    (hne : alias ≠ "") : s.demoteBare.matchesAlias alias = s.matchesAlias alias := by
  cases s with
  | both a _ => rfl
  | qualifiedOnly a => rfl
  | bareOnly =>
    simp only [demoteBare, matchesAlias, beq_eq_false_iff_ne]
    exact hne.symm

/-- Demote every build-side column whose name is already exposed bare on the probe side. -/
def demoteBareIfShadowed (probeCols buildCols : List ScopedCol) : List ScopedCol :=
  buildCols.map fun c =>
    if probeCols.any (fun p => p.scope.allowsBare && p.name == c.name) then
      { c with scope := c.scope.demoteBare }
    else
      c

/-- Scoped column layout of swapped `a RIGHT JOIN b` (`b` probe ++ demoted `a` build). -/
def swappedRightJoinCols (aCols bCols : List ScopedCol) : List ScopedCol :=
  bCols ++ demoteBareIfShadowed bCols aCols

private theorem find?_demote_of_not_shadowed (probeCols : List ScopedCol) (col : String)
    (hnot : probeCols.any (fun p => p.scope.allowsBare && p.name == col) = false)
    (xs : List ScopedCol) :
    (xs.map fun c =>
      if probeCols.any (fun p => p.scope.allowsBare && p.name == c.name) then
        { c with scope := c.scope.demoteBare }
      else
        c).find? (fun c => c.scope.allowsBare && c.name == col) =
    xs.find? (fun c => c.scope.allowsBare && c.name == col) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.map_cons, List.find?_cons]
    by_cases hname : x.name = col
    · subst hname
      simp only [hnot, Bool.false_eq_true, ↓reduceIte]
      cases x.scope.allowsBare with
      | true => simp
      | false => simp only [Bool.false_and]; exact ih
    · have hbeq : (x.name == col) = false := beq_false_of_ne hname
      cases hsh : probeCols.any (fun p => p.scope.allowsBare && p.name == x.name) with
      | true =>
        simp only [↓reduceIte, hbeq, Bool.and_false]
        exact ih
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte, hbeq, Bool.and_false]
        exact ih

/-- **Swapped `RIGHT JOIN` preserves exact bare-column shadowing.** Executing `a RIGHT JOIN b` by
probing `b` and appending demoted `a` columns resolves every bare column `col` to the exact same
value as unswapped `a ++ b` (where right-side `b` shadows left-side `a`). -/
theorem scopedRightJoin_bare_eq (aCols bCols : List ScopedCol) (col : String) :
    resolveBare (swappedRightJoinCols aCols bCols) col = resolveBare (aCols ++ bCols) col := by
  unfold resolveBare swappedRightJoinCols
  rw [List.reverse_append, List.reverse_append]
  cases hb : bCols.any (fun p => p.scope.allowsBare && p.name == col) with
  | true =>
    have hnone_a : (demoteBareIfShadowed bCols aCols).reverse.find?
        (fun c => c.scope.allowsBare && c.name == col) = none := by
      apply find?_eq_none_of_forall
      intro c hc
      have hmem := List.mem_reverse.mp hc
      unfold demoteBareIfShadowed at hmem
      obtain ⟨orig, _, rfl⟩ := List.mem_map.mp hmem
      by_cases hname : orig.name = col
      · subst hname
        simp [hb, ColumnScope.demoteBare_allowsBare]
      · have hbeq : (orig.name == col) = false := beq_false_of_ne hname
        split <;> simp [hbeq]
    rw [find?_append_of_none _ _ _ hnone_a]
    cases hf : bCols.reverse.find? (fun c => c.scope.allowsBare && c.name == col) with
    | some c =>
      rw [find?_append_of_some _ _ _ hf]
    | none =>
      exfalso
      obtain ⟨p, hp, hpred⟩ := List.any_eq_true.mp hb
      have hff := List.find?_eq_none.mp hf p (List.mem_reverse.mpr hp)
      exact hff hpred
  | false =>
    have hnone_b : bCols.reverse.find? (fun c => c.scope.allowsBare && c.name == col) = none := by
      apply find?_eq_none_of_forall
      intro c hc
      have hmem := List.mem_reverse.mp hc
      have hf := List.any_eq_false.mp hb c hmem
      cases h : (c.scope.allowsBare && c.name == col) <;> simp_all
    rw [find?_append_of_none _ _ _ hnone_b]
    unfold demoteBareIfShadowed
    have hrev : (List.map (fun c =>
        if (bCols.any fun p => p.scope.allowsBare && p.name == c.name) = true then
          { c with scope := c.scope.demoteBare }
        else c) aCols).reverse =
      aCols.reverse.map (fun c =>
        if (bCols.any fun p => p.scope.allowsBare && p.name == c.name) = true then
          { c with scope := c.scope.demoteBare }
        else c) := List.map_reverse.symm
    have hfind : ((List.map (fun c =>
        if (bCols.any fun p => p.scope.allowsBare && p.name == c.name) = true then
          { c with scope := c.scope.demoteBare }
        else c) aCols).reverse).find? (fun c => c.scope.allowsBare && c.name == col) =
      aCols.reverse.find? (fun c => c.scope.allowsBare && c.name == col) := by
      rw [hrev]
      exact find?_demote_of_not_shadowed bCols col hb aCols.reverse
    cases ha : aCols.reverse.find? (fun c => c.scope.allowsBare && c.name == col) with
    | some c =>
      rw [ha] at hfind
      rw [find?_append_of_some _ _ _ hfind]
    | none =>
      rw [ha] at hfind
      rw [find?_append_of_none _ _ _ hfind, hnone_b]

private theorem find?_map_val_congr (f : ScopedCol → ScopedCol) (p : ScopedCol → Bool)
    (hpred : ∀ c, p (f c) = p c) (hval : ∀ c, (f c).val = c.val) (xs : List ScopedCol) :
    ((xs.map f).find? p).map ScopedCol.val = (xs.find? p).map ScopedCol.val := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.map_cons, List.find?_cons, hpred x]
    cases p x with
    | true => simp [hval x]
    | false => exact ih

/-- **Swapped `RIGHT JOIN` preserves exact qualified alias resolution.** For any non-empty alias
owned by at most one side (`a` or `b`), `alias.col` resolves identically on swapped
`swappedRightJoinCols aCols bCols` and unswapped `aCols ++ bCols`. -/
theorem scopedRightJoin_qualified_eq (aCols bCols : List ScopedCol) (alias col : String)
    (hne : alias ≠ "")
    (hdisj : (∀ c ∈ aCols, c.scope.matchesAlias alias = false) ∨
             (∀ c ∈ bCols, c.scope.matchesAlias alias = false)) :
    resolveQualified (swappedRightJoinCols aCols bCols) alias col =
      resolveQualified (aCols ++ bCols) alias col := by
  let f : ScopedCol → ScopedCol := fun c =>
    if bCols.any (fun p => p.scope.allowsBare && p.name == c.name) then
      { c with scope := c.scope.demoteBare }
    else
      c
  let p : ScopedCol → Bool := fun c => c.scope.matchesAlias alias && c.name == col
  have hf_pred : ∀ c, p (f c) = p c := by
    intro c
    simp only [f, p]
    split
    · simp [ColumnScope.demoteBare_matchesAlias c.scope hne]
    · rfl
  have hf_val : ∀ c, (f c).val = c.val := by
    intro c
    simp only [f]
    split <;> rfl
  unfold resolveQualified swappedRightJoinCols demoteBareIfShadowed
  rw [List.reverse_append, List.reverse_append]
  have hrev : (aCols.map f).reverse = aCols.reverse.map f := List.map_reverse.symm
  change (match ((aCols.map f).reverse ++ bCols.reverse).find? p with | some c => c.val | none => .missing) =
    (match (bCols.reverse ++ aCols.reverse).find? p with | some c => c.val | none => .missing)
  rw [hrev]
  rcases hdisj with ha_none | hb_none
  · have hnone_a : aCols.reverse.find? p = none := by
      apply find?_eq_none_of_forall
      intro c hc
      simp [p, ha_none c (List.mem_reverse.mp hc)]
    have hnone_fa : (aCols.reverse.map f).find? p = none := by
      apply find?_eq_none_of_forall
      intro c hc
      obtain ⟨orig, horig, rfl⟩ := List.mem_map.mp hc
      rw [hf_pred orig]
      simp [p, ha_none orig (List.mem_reverse.mp horig)]
    rw [find?_append_of_none p _ _ hnone_fa]
    cases hbf : bCols.reverse.find? p with
    | some c => rw [find?_append_of_some p _ _ hbf]
    | none => rw [find?_append_of_none p _ _ hbf, hnone_a]
  · have hnone_b : bCols.reverse.find? p = none := by
      apply find?_eq_none_of_forall
      intro c hc
      simp [p, hb_none c (List.mem_reverse.mp hc)]
    rw [find?_append_of_none p _ _ hnone_b]
    have hmap := find?_map_val_congr f p hf_pred hf_val aCols.reverse
    cases hfa : (aCols.reverse.map f).find? p with
    | some c =>
      rw [find?_append_of_some p _ _ hfa]
      rw [hfa] at hmap
      cases ha : aCols.reverse.find? p with
      | none => rw [ha] at hmap; cases hmap
      | some c' => rw [ha] at hmap; simpa using hmap
    | none =>
      rw [find?_append_of_none p _ _ hfa, hnone_b]
      rw [hfa] at hmap
      cases ha : aCols.reverse.find? p with
      | none => rfl
      | some c' => rw [ha] at hmap; cases hmap

/-- Row-mode bare-column merge (`a.merge(b)`): right-side `b` shadows left-side `a`, falling
back to `a` only when `b` is `MISSING`. -/
def mergeBareValue (aVal bVal : Value) : Value :=
  if bVal == .missing then aVal else bVal

/-- Model of `HashJoinTable::gather_bare_prefer_left` (`src/execution/batch_hash_join/build_column.rs`):
on swapped `RIGHT JOIN` (`b` probe, `a` build), `b` shadows `a` on both matched and unmatched
rows, falling back to `a` (or `NULL` when unmatched and present in `a`'s row 0) only when `b` is
`MISSING`. -/
def gatherBarePreferLeft (bVal : Value) (matched : Bool) (aVal : Value) (unmatchedNull : Bool) : Value :=
  if bVal != .missing then bVal
  else if !matched then (if unmatchedNull then .null else .missing)
  else aVal

/-- **`gather_bare_prefer_left` matches row-mode `a.merge(b)` on both matched and unmatched
`RIGHT JOIN` rows.** -/
theorem gatherBarePreferLeft_eq_merge (bVal aVal : Value) (matched unmatchedNull : Bool) :
    gatherBarePreferLeft bVal matched aVal unmatchedNull =
      mergeBareValue (if matched then aVal else if unmatchedNull then .null else .missing) bVal := by
  cases matched <;> cases bVal <;> simp [gatherBarePreferLeft, mergeBareValue]

/-- Row-mode unmatched outer-join merge (`a.merge_unmatched(null_b)`): preserves `a`'s own
non-`MISSING` field value and only falls back to `null_b`'s synthetic `NULL` when `a` lacks the
field. -/
def mergeBareUnmatched (aVal nullBVal : Value) : Value :=
  if aVal != .missing then aVal else nullBVal

/-- Model of `HashJoinTable::gather_bare_with_fallback`
(`src/execution/batch_hash_join/build_column.rs`): on matched rows right shadows left (falling
back to left when right is `MISSING`), while on unmatched `LEFT JOIN` rows left's non-`MISSING`
value is preserved and only absent left fields receive right's row-0 `NULL` padding. -/
def gatherBareLeftJoin (aVal : Value) (matched : Bool) (bVal : Value) (unmatchedNull : Bool) : Value :=
  if !matched then
    if aVal != .missing then aVal
    else if unmatchedNull then .null else .missing
  else if bVal == .missing then aVal else bVal

/-- **`gather_bare_with_fallback` matches row-mode `a.merge(b)` on matched rows and
`a.merge_unmatched(null_b)` on unmatched `LEFT JOIN` rows.** -/
theorem gatherBareLeftJoin_eq_merge (aVal bVal : Value) (matched unmatchedNull : Bool) :
    gatherBareLeftJoin aVal matched bVal unmatchedNull =
      if matched then mergeBareValue aVal bVal
      else mergeBareUnmatched aVal (if unmatchedNull then .null else .missing) := by
  cases matched <;> cases aVal <;> cases bVal <;>
    simp [gatherBareLeftJoin, mergeBareValue, mergeBareUnmatched]

/-- Model of `BuildColumn::gather_bare_unmatched_left`
(`src/execution/batch_hash_join/build_column.rs`): on unmatched right rows of a `FULL OUTER JOIN`,
right's non-`MISSING` value wins, falling back to `NULL` only when right is `MISSING` and left's
row 0 had the column (`null_left.merge(right_rec)`). -/
def gatherBareFullUnmatchedLeft (bVal : Value) (leftUnmatchedNull : Bool) : Value :=
  if bVal == .missing && leftUnmatchedNull then .null else bVal

/-- **`gather_bare_unmatched_left` matches row-mode `null_left.merge(right_rec)` on unmatched
right rows of `FULL OUTER JOIN`.** -/
theorem gatherBareFullUnmatchedLeft_eq_merge (bVal : Value) (leftUnmatchedNull : Bool) :
    gatherBareFullUnmatchedLeft bVal leftUnmatchedNull =
      mergeBareValue (if leftUnmatchedNull then .null else .missing) bVal := by
  cases leftUnmatchedNull <;> cases bVal <;>
    simp [gatherBareFullUnmatchedLeft, mergeBareValue]

/-! ## FULL OUTER JOIN: nested-loop specification, hash join equivalence, and filter pushdown counterexamples -/

section FullOuter

variable {α β γ ε : Type}

/-- Attach 0-based original build-side indices to every right row. -/
def indexRightFrom (n : Nat) : List β → List (Nat × β)
  | [] => []
  | r :: rs => (n, r) :: indexRightFrom (n + 1) rs

/-- Evaluate `residual` over indexed equi-key candidates for one left row, collecting emitted
joined rows together with the right-side indices that passed `residual`. -/
def fullProbeCandidates (merge : α → β → γ) (residual : α → β → Except ε Truth)
    (l : α) : List (Nat × β) → Except ε (List γ × List Nat)
  | [] => .ok ([], [])
  | (idx, r) :: cs => do
    let t ← residual l r
    let (restRows, restIds) ← fullProbeCandidates merge residual l cs
    if Truth.passes t then
      .ok (merge l r :: restRows, idx :: restIds)
    else
      .ok (restRows, restIds)

/-- Emit matched rows for `l`, or `[nullPadLeft l]` if no candidate passed `residual`. -/
def fullFinishRow (merge : α → β → γ) (nullPadLeft : α → γ)
    (residual : α → β → Except ε Truth) (l : α) (cs : List (Nat × β)) :
    Except ε (List γ × List Nat) := do
  let (rows, ids) ← fullProbeCandidates merge residual l cs
  if rows.isEmpty then .ok ([nullPadLeft l], [])
  else .ok (rows, ids)

/-- Run a per-left-row step across `left`, concatenating emitted rows and matched right indices
in left order and propagating the first error immediately. -/
def fullJoinPass (step : α → Except ε (List γ × List Nat)) :
    List α → Except ε (List γ × List Nat)
  | [] => .ok ([], [])
  | l :: ls => do
    let (rows, ids) ← step l
    let (restRows, restIds) ← fullJoinPass step ls
    .ok (rows ++ restRows, ids ++ restIds)

/-- Emit unmatched right rows in original arrival order (`!matched.contains idx`). -/
def emitUnmatchedRight (nullPadRight : β → γ) (matched : List Nat) (indexed : List (Nat × β)) :
    List γ :=
  (indexed.filter fun ir => !matched.contains ir.1).map fun ir => nullPadRight ir.2

/-- Reference nested-loop `FULL OUTER JOIN`: probe every left row against all indexed right rows
matching on equi-keys, emit unmatched left rows with `nullPadLeft`, and after the left pass
succeeds emit every right row whose index never matched (including rows with absent keys) in
original right arrival order with `nullPadRight`. -/
def fullJoinSpec (leftKey : α → List Value) (rightKey : β → List Value)
    (merge : α → β → γ) (nullPadLeft : α → γ) (nullPadRight : β → γ)
    (residual : α → β → Except ε Truth) (left : List α) (right : List β) :
    Except ε (List γ) := do
  let indexed := indexRightFrom 0 right
  let step (l : α) :=
    let cs := indexed.filter fun ir => keysMatch (leftKey l) (rightKey ir.2)
    fullFinishRow merge nullPadLeft residual l cs
  let (leftOut, matched) ← fullJoinPass step left
  .ok (leftOut ++ emitUnmatchedRight nullPadRight matched indexed)

/-- Hash-join `FULL OUTER JOIN`: build `HashTable (Nat × β)` over non-absent indexed right rows,
probe `left` row by row (tracking matched right indices), then emit every unmatched right row in
original arrival order (matching `HashJoinStream` and `BatchHashJoinOperator` for
`LogicalJoinType::Full`). -/
def fullHashJoin (leftKey : α → List Value) (rightKey : β → List Value)
    (merge : α → β → γ) (nullPadLeft : α → γ) (nullPadRight : β → γ)
    (residual : α → β → Except ε Truth) (left : List α) (right : List β) :
    Except ε (List γ) := do
  let indexed := indexRightFrom 0 right
  let tbl := buildTable (fun ir : Nat × β => rightKey ir.2) indexed
  let step (l : α) :=
    let lv := leftKey l
    if hasAbsent lv then .ok ([nullPadLeft l], [])
    else fullFinishRow merge nullPadLeft residual l (lookupTable (joinKey lv) tbl)
  let (leftOut, matched) ← fullJoinPass step left
  .ok (leftOut ++ emitUnmatchedRight nullPadRight matched indexed)

/-- **Hash `FULL OUTER JOIN` equals nested-loop `FULL OUTER JOIN`.** For every residual predicate
and every input (including NULL/MISSING keys on either side, duplicates, and errors),
`fullHashJoin` yields the exact same rows, order, and first error as `fullJoinSpec`. -/
theorem fullHashJoin_eq_fullJoinSpec (leftKey : α → List Value) (rightKey : β → List Value)
    (merge : α → β → γ) (nullPadLeft : α → γ) (nullPadRight : β → γ)
    (residual : α → β → Except ε Truth) (left : List α) (right : List β) :
    fullHashJoin leftKey rightKey merge nullPadLeft nullPadRight residual left right =
      fullJoinSpec leftKey rightKey merge nullPadLeft nullPadRight residual left right := by
  unfold fullHashJoin fullJoinSpec
  dsimp only
  have hstep :
      (fun l =>
        if hasAbsent (leftKey l) then .ok ([nullPadLeft l], [])
        else fullFinishRow merge nullPadLeft residual l
          (lookupTable (joinKey (leftKey l)) (buildTable (fun ir : Nat × β => rightKey ir.2) (indexRightFrom 0 right)))) =
      (fun l =>
        fullFinishRow merge nullPadLeft residual l
          ((indexRightFrom 0 right).filter fun ir => keysMatch (leftKey l) (rightKey ir.2))) := by
    funext l
    by_cases ha : hasAbsent (leftKey l) = true
    · have hnil : (indexRightFrom 0 right).filter (fun ir => keysMatch (leftKey l) (rightKey ir.2)) = [] := by
        rw [List.filter_eq_nil_iff]
        intro ir _
        simp [keysMatch, ha]
      simp [ha, hnil, fullFinishRow, fullProbeCandidates, Bind.bind, Except.bind]
    · have ha' : hasAbsent (leftKey l) = false := by cases h : hasAbsent (leftKey l) <;> simp_all
      simp only [ha', Bool.false_eq_true, ite_false]
      rw [lookupTable_buildTable]
      congr 1
      apply List.filter_congr
      intro ir _
      simp only [keysMatch, ha', Bool.not_false, Bool.true_and]
      by_cases hr : hasAbsent (rightKey ir.2) = true
      · simp [hr]
      · have hr' : hasAbsent (rightKey ir.2) = false := by cases h : hasAbsent (rightKey ir.2) <;> simp_all
        simp only [hr', Bool.not_false, Bool.true_and]
        by_cases h : joinKey (leftKey l) = joinKey (rightKey ir.2)
        · simp [h]
        · have h1 : (joinKey (leftKey l) == joinKey (rightKey ir.2)) = false := by simpa using h
          have h2 : (joinKey (rightKey ir.2) == joinKey (leftKey l)) = false := by
            simpa using (Ne.symm h)
          rw [h1, h2]
  rw [hstep]

/-- **Counterexample: pushing a left-only filter below `FULL OUTER JOIN` is unsound.**
With `left = [1]`, `right = [1]` matching on `k = 1`, `WHERE left_k > 1` after the join produces
`[]`, whereas pushing `left_k > 1` below the join empties `left` and emits the right row unmatched
`(none, some 1)`. `push_filters_below_joins` therefore never pushes left-only predicates below
`FULL OUTER JOIN`. -/
theorem join_push_left_filter_full_unsound :
    let lk : Int → List Value := fun x => [Value.int x]
    let rk : Int → List Value := fun x => [Value.int x]
    let merge : Int → Int → Option Int × Option Int := fun l r => (some l, some r)
    let padL : Int → Option Int × Option Int := fun l => (some l, none)
    let padR : Int → Option Int × Option Int := fun r => (none, some r)
    let res : Int → Int → Except Unit Truth := fun _ _ => .ok (some true)
    let left : List Int := [1]
    let right : List Int := [1]
    let predL : Int → Bool := fun x => x > 1
    let predOut : Option Int × Option Int → Bool := fun p => match p.1 with | some x => x > 1 | none => false
    fullJoinSpec lk rk merge padL padR res (left.filter predL) right = .ok [(none, some 1)] ∧
      (fullJoinSpec lk rk merge padL padR res left right).map (List.filter predOut) = .ok [] := by
  constructor <;>
    simp [fullJoinSpec, indexRightFrom, fullJoinPass, fullFinishRow, fullProbeCandidates,
      emitUnmatchedRight, keysMatch, hasAbsent, joinKey, isAbsent, Truth.passes, List.filter,
      Bind.bind, Except.bind, Except.map]

/-- **Counterexample: pushing a right-only filter below `FULL OUTER JOIN` is unsound.**
With `left = [1]`, `right = [1]` matching on `k = 1`, `WHERE right_k > 1` after the join produces
`[]`, whereas pushing `right_k > 1` below the join empties `right` and emits the left row unmatched
`(some 1, none)`. `push_filters_below_joins` therefore never pushes right-only predicates below
`FULL OUTER JOIN`. -/
theorem join_push_right_filter_full_unsound :
    let lk : Int → List Value := fun x => [Value.int x]
    let rk : Int → List Value := fun x => [Value.int x]
    let merge : Int → Int → Option Int × Option Int := fun l r => (some l, some r)
    let padL : Int → Option Int × Option Int := fun l => (some l, none)
    let padR : Int → Option Int × Option Int := fun r => (none, some r)
    let res : Int → Int → Except Unit Truth := fun _ _ => .ok (some true)
    let left : List Int := [1]
    let right : List Int := [1]
    let predR : Int → Bool := fun x => x > 1
    let predOut : Option Int × Option Int → Bool := fun p => match p.2 with | some x => x > 1 | none => false
    fullJoinSpec lk rk merge padL padR res left (right.filter predR) = .ok [(some 1, none)] ∧
      (fullJoinSpec lk rk merge padL padR res left right).map (List.filter predOut) = .ok [] := by
  constructor <;>
    simp [fullJoinSpec, indexRightFrom, fullJoinPass, fullFinishRow, fullProbeCandidates,
      emitUnmatchedRight, keysMatch, hasAbsent, joinKey, isAbsent, Truth.passes, List.filter,
      Bind.bind, Except.bind, Except.map]

/-- **Counterexample: a comma before a `FULL JOIN` is not a join from left to right**, as for a
`RIGHT JOIN` (`rightJoin_cross_assoc_unsound`). -/
theorem fullJoin_cross_assoc_unsound :
    let key : Int → List Value := fun x => [Value.int x]
    let on : Int → Int → Except Unit Truth := fun _ _ => .ok (some true)
    let a : List Int := [1, 2]
    let b : List Int := []
    let c : List Int := [5]
    (fullJoinSpec key key (fun b c => (some b, some c)) (fun b => (some b, none)) (fun c => (none, some c))
        on b c).map (crossRows (fun a (bc : Option Int × Option Int) => (some a, bc.1, bc.2)) a) =
        .ok [(some 1, none, some 5), (some 2, none, some 5)] ∧
      fullJoinSpec (fun p : Int × Int => key p.2) key (fun p c => (some p.1, some p.2, some c))
        (fun p => (some p.1, some p.2, none)) (fun c => (none, none, some c)) (fun p c => on p.2 c)
        (crossRows Prod.mk a b) c =
        .ok [((none : Option Int), (none : Option Int), some 5)] := by
  constructor <;> rfl

end FullOuter

section Chained3

variable {α β γ δ ω ε : Type}

/-- Pipelined per-row step of a left-deep 3-table hash join `((A ⋈₁ B) ⋈₂ C)`: probe `tB` for
one outer row `a`, then immediately probe `tC` for each intermediate row before moving to the
next outer row (matching `HashJoinStream`, `BatchHashJoinOperator` with `DeferredError`, and
morsel-parallel `WorkerOp::HashJoinProbe` chains). -/
def chainedHashRow
    (kA : α → List Value) (mergeAB : α → β → δ) (nullPadAB : α → δ)
    (resAB : α → β → Except ε Truth) (jt1 : JoinType) (tB : HashTable β)
    (kAB : δ → List Value) (mergeABC : δ → γ → ω) (nullPadABC : δ → ω)
    (resABC : δ → γ → Except ε Truth) (jt2 : JoinType) (tC : HashTable γ)
    (a : α) : Except ε (List ω) := do
  let ab ← probeRow kA mergeAB nullPadAB resAB jt1 tB a
  joinRows (probeRow kAB mergeABC nullPadABC resABC jt2 tC) ab

/-- Left-deep 3-table pipelined hash join `((A ⋈₁ B) ⋈₂ C)`. -/
def chainedHashJoin
    (kA : α → List Value) (kB : β → List Value)
    (mergeAB : α → β → δ) (nullPadAB : α → δ) (resAB : α → β → Except ε Truth) (jt1 : JoinType)
    (kAB : δ → List Value) (kC : γ → List Value)
    (mergeABC : δ → γ → ω) (nullPadABC : δ → ω) (resABC : δ → γ → Except ε Truth) (jt2 : JoinType)
    (as : List α) (bs : List β) (cs : List γ) : Except ε (List ω) :=
  let tB := buildTable kB bs
  let tC := buildTable kC cs
  joinRows (chainedHashRow kA mergeAB nullPadAB resAB jt1 tB kAB mergeABC nullPadABC resABC jt2 tC) as

/-- Pipelined per-row nested-loop specification of `((A ⋈₁ B) ⋈₂ C)`. -/
def chainedRowSpec
    (kA : α → List Value) (kB : β → List Value)
    (mergeAB : α → β → δ) (nullPadAB : α → δ) (resAB : α → β → Except ε Truth) (jt1 : JoinType)
    (kAB : δ → List Value) (kC : γ → List Value)
    (mergeABC : δ → γ → ω) (nullPadABC : δ → ω) (resABC : δ → γ → Except ε Truth) (jt2 : JoinType)
    (bs : List β) (cs : List γ) (a : α) : Except ε (List ω) := do
  let ab ← joinRowSpec kA kB mergeAB nullPadAB resAB jt1 bs a
  joinRows (joinRowSpec kAB kC mergeABC nullPadABC resABC jt2 cs) ab

/-- Left-deep 3-table pipelined nested-loop join specification `((A ⋈₁ B) ⋈₂ C)`. -/
def chainedJoinSpec
    (kA : α → List Value) (kB : β → List Value)
    (mergeAB : α → β → δ) (nullPadAB : α → δ) (resAB : α → β → Except ε Truth) (jt1 : JoinType)
    (kAB : δ → List Value) (kC : γ → List Value)
    (mergeABC : δ → γ → ω) (nullPadABC : δ → ω) (resABC : δ → γ → Except ε Truth) (jt2 : JoinType)
    (as : List α) (bs : List β) (cs : List γ) : Except ε (List ω) :=
  joinRows (chainedRowSpec kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 bs cs) as

/-- **3-table chained hash join equals the pipelined nested-loop specification** in row order,
values, and exact first failing residual error across both stages. -/
theorem chainedHashJoin_eq_chainedJoinSpec
    (kA : α → List Value) (kB : β → List Value)
    (mergeAB : α → β → δ) (nullPadAB : α → δ) (resAB : α → β → Except ε Truth) (jt1 : JoinType)
    (kAB : δ → List Value) (kC : γ → List Value)
    (mergeABC : δ → γ → ω) (nullPadABC : δ → ω) (resABC : δ → γ → Except ε Truth) (jt2 : JoinType)
    (as : List α) (bs : List β) (cs : List γ) :
    chainedHashJoin kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 as bs cs =
      chainedJoinSpec kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 as bs cs := by
  unfold chainedHashJoin chainedJoinSpec
  apply joinRows_congr
  intro a _
  unfold chainedHashRow chainedRowSpec
  rw [probeRow_eq_joinRowSpec]
  cases joinRowSpec kA kB mergeAB nullPadAB resAB jt1 bs a with
  | error e => rfl
  | ok ab =>
    exact joinRows_congr ab (fun d _ => probeRow_eq_joinRowSpec kAB kC mergeABC nullPadABC resABC jt2 cs d)

private theorem joinRows_chunks_general {ι ο : Type} (step : ι → Except ε (List ο))
    (chunks : List (List ι)) :
    (chunks.mapM (joinRows step)).map List.flatten = joinRows step chunks.flatten := by
  induction chunks with
  | nil => rfl
  | cons ch rest ih =>
    simp only [List.mapM_cons, List.flatten_cons, joinRows_append]
    cases hch : joinRows step ch with
    | error e => rfl
    | ok r1 =>
      simp only [Bind.bind, Except.bind, Pure.pure, Except.pure, Except.map] at ih ⊢
      cases hrest : rest.mapM (joinRows step) with
      | error e =>
        rw [hrest] at ih
        simp only [← ih]
      | ok rs =>
        rw [hrest] at ih
        simp only [← ih, List.flatten_cons]

/-- **Morsel-parallel 3-table chained join**: splitting the leftmost probe table `A` into chunks,
running both hash-join stages per chunk, and flattening preserves exact row order and exact first
failing outer row across both join stages. -/
theorem chainedHashJoin_chunks
    (kA : α → List Value) (kB : β → List Value)
    (mergeAB : α → β → δ) (nullPadAB : α → δ) (resAB : α → β → Except ε Truth) (jt1 : JoinType)
    (kAB : δ → List Value) (kC : γ → List Value)
    (mergeABC : δ → γ → ω) (nullPadABC : δ → ω) (resABC : δ → γ → Except ε Truth) (jt2 : JoinType)
    (asChunks : List (List α)) (bs : List β) (cs : List γ) :
    (asChunks.mapM fun ch =>
      chainedHashJoin kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 ch bs cs).map
        List.flatten =
      chainedJoinSpec kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2
        asChunks.flatten bs cs := by
  have heq : (fun ch =>
      chainedHashJoin kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 ch bs cs) =
      joinRows (chainedRowSpec kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 bs cs) := by
    funext ch
    exact chainedHashJoin_eq_chainedJoinSpec kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 ch bs cs
  rw [heq]
  exact joinRows_chunks_general _ asChunks

/-- **Equivalence with materialized 2-stage join**: whenever stage 1 (`A ⋈₁ B`) succeeds on all
rows of `A` yielding `ab`, the pipelined 3-table join produces the exact same rows (or first
stage-2 error) as running stage 2 on the materialized `ab`. -/
theorem chainedJoin_eq_materialized_of_ok
    (kA : α → List Value) (kB : β → List Value)
    (mergeAB : α → β → δ) (nullPadAB : α → δ) (resAB : α → β → Except ε Truth) (jt1 : JoinType)
    (kAB : δ → List Value) (kC : γ → List Value)
    (mergeABC : δ → γ → ω) (nullPadABC : δ → ω) (resABC : δ → γ → Except ε Truth) (jt2 : JoinType)
    (as : List α) (bs : List β) (cs : List γ) (ab : List δ)
    (h1 : joinSpec kA kB mergeAB nullPadAB resAB jt1 as bs = .ok ab) :
    chainedJoinSpec kA kB mergeAB nullPadAB resAB jt1 kAB kC mergeABC nullPadABC resABC jt2 as bs cs =
      joinSpec kAB kC mergeABC nullPadABC resABC jt2 ab cs := by
  induction as generalizing ab with
  | nil =>
    unfold joinSpec joinRows at h1
    cases h1
    rfl
  | cons a rest ih =>
    unfold joinSpec at h1
    simp only [joinRows] at h1
    cases ha : joinRowSpec kA kB mergeAB nullPadAB resAB jt1 bs a with
    | error e => rw [ha] at h1; cases h1
    | ok ab1 =>
      rw [ha] at h1
      cases hrest : joinRows (joinRowSpec kA kB mergeAB nullPadAB resAB jt1 bs) rest with
      | error e => rw [hrest] at h1; cases h1
      | ok abRest =>
        rw [hrest] at h1
        cases h1
        have ih' := ih abRest hrest
        unfold chainedJoinSpec joinSpec at ih' ⊢
        simp only [joinRows, chainedRowSpec, ha, joinRows_append, Bind.bind, Except.bind]
        rw [ih']
        cases joinRows (joinRowSpec kAB kC mergeABC nullPadABC resABC jt2 cs) ab1 with
        | error e => rfl
        | ok out1 =>
          cases joinRows (joinRowSpec kAB kC mergeABC nullPadABC resABC jt2 cs) abRest with
          | error e => rfl
          | ok outRest => rfl

end Chained3

/-! ## Building a key's chain by prepending rows in reverse -/

/-- `HashJoinTable::build_*_index` walks the build rows backwards and prepends each row to its
key's chain (`next[row] = head; head = row`). The chain of every key is then that key's rows in
build order, the chain the forward build kept with a tail pointer, so the probe still emits a
probe row's matches in the right input's order. -/
theorem prepend_chains {κ : Type} [DecidableEq κ] (rows : List (Nat × κ)) (k : κ) :
    (rows.foldr (fun r (m : κ → List Nat) k' => if r.2 = k' then r.1 :: m k' else m k')
        (fun _ => [])) k =
      (rows.filter (fun r => decide (r.2 = k))).map (·.1) := by
  induction rows with
  | nil => rfl
  | cons r rs ih =>
    by_cases h : r.2 = k <;> simp [List.foldr_cons, h, ih]

end Logq.Join
