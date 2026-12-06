import Logq.Query
import Logq.Aggregate

/-!
# Hash join and morsel-parallel probing

A Lean 4 model of `BatchHashJoinOperator` and `HashJoinProbeOp`
(`src/execution/batch_hash_join/`, `src/execution/pipeline/`), together with
the reference nested-loop join semantics (`HashJoinStream`, `src/execution/stream.rs`).

## Model

* Rows are parameterized over arbitrary left/right row types `α` and `β`, with key extractors
  `leftKey : α → List Value`, `rightKey : β → List Value`, a row combiner `merge : α → β → γ`,
  a NULL-padded combiner for unmatched `LEFT JOIN` rows `nullPad : α → γ`, and an optional
  residual predicate `residual : α → β → Except ε Truth` (which may fail on a candidate match).
* Equi-key matching uses `Value` equality (`eqv`: an `Int` never equals a `Float`; `-0.0 = 0.0`;
  `NaN = NaN`), modelled via canonical keys `gkey` (`gkey_eq_iff`). Any row with `NULL` or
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

end HashJoin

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

end Logq.Join
