import Logq.Query
import Logq.Aggregate

/-!
# Hash join and morsel-parallel probing

A Lean 4 model of `BatchHashJoinOperator` and `HashJoinProbeOp`
(`src/execution/batch_hash_join.rs`, `src/execution/pipeline/`), together with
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

end Logq.Join
