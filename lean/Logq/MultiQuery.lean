import Logq.Query
import Logq.Join
import Logq.SetOp

/-!
# Multi-table reference interpreter (`JOIN` and set operations)

Extends `Logq.Query` with multi-table queries executed directly by the verified definitions in
`Logq.Join` (`hashJoin`, `buildTable`, `probeRow`) and `Logq.SetOp` (`unionAll`, `intersect`,
`except`). Used by `logq-model` (`lean/Main.lean`) and `tests/lean_differential.rs`.
-/

namespace Logq

open Value

/-- Named tables loaded by `logq-model`. Missing tables read as empty. -/
abbrev TableEnv := List (String × List Row)

def TableEnv.get (env : TableEnv) (name : String) : List Row :=
  match env.find? (·.1 == name) with
  | some (_, rs) => rs
  | none => []

/-- Named table chunk layouts for parallel shard execution. -/
abbrev ChunkEnv := List (String × List (List Row))

def ChunkEnv.get (env : ChunkEnv) (name : String) : List (List Row) :=
  match env.find? (·.1 == name) with
  | some (_, cs) => cs
  | none => []

/-- Join variants modelled by the multi-table interpreter. -/
inductive JoinKind where
  | inner
  | left
  | right
  | full
  deriving DecidableEq, Repr, Inhabited

/-- Set operation variants modelled by the multi-table interpreter. -/
inductive SetOpKind where
  | unionAll
  | union
  | intersect
  | intersectAll
  | except
  | exceptAll
  deriving DecidableEq, Repr, Inhabited

/-- A single-table or multi-table query accepted by `logq-model`. -/
inductive MultiQuery where
  | single (table : String) (q : Query)
  | join (kind : JoinKind) (leftTbl rightTbl : String)
      (equiKeys : List (String × String)) (residual : Option Cond) (body : Query)
  | join3 (kind1 : JoinKind) (t1 t2 : String)
      (keys1 : List (String × String)) (res1 : Option Cond)
      (kind2 : JoinKind) (t3 : String)
      (keys2 : List (String × String)) (res2 : Option Cond) (body : Query)
  | setOp (op : SetOpKind) (leftTbl : String) (leftQ : Query) (rightTbl : String) (rightQ : Query)
  /-- Trailing `ORDER BY` / `LIMIT` / `OFFSET` applied to a multi-table / set-operation query. -/
  | ordered (inner : MultiQuery) (order : List (String × Dir)) (lim : Option Nat) (off : Option Nat)
  | cte (name : String) (defQ : MultiQuery) (body : MultiQuery)
  | inSubquery (neg : Bool) (outerTbl : String) (col : String) (sub : MultiQuery) (body : Query)
  | existsSubquery (neg : Bool) (outerTbl : String) (sub : MultiQuery) (body : Query)
  /-- `body` over `outerTbl`, where `(col __sq)` ([`scalarField`]) is the value of the scalar
  subquery `sub` (`(SELECT …)` used as a value). -/
  | scalarSubquery (outerTbl : String) (sub : MultiQuery) (body : Query)
  deriving Inhabited

/-- Qualify every field name of a row with `pfx ++ "."`, matching aliased join scopes (`a.k`). -/
def prefixRow (pfx : String) (r : Row) : Row :=
  r.map fun (k, v) => (pfx ++ "." ++ k, v)

/-- Non-missing bare entries of `r`, for bare-column lookup where `MISSING` falls back across a join. -/
def bareEntries (r : Row) : Row :=
  r.filter fun (_, v) => v != .missing

/-- NULL-padded bare entries from row 0 of the build table (`right_field_names` in
`HashJoinStream` and `first_row_present` in `HashJoinTable`). -/
def firstRowNullBare (buildRows : List Row) : Row :=
  match buildRows with
  | [] => []
  | r0 :: _ => (bareEntries r0).map fun (k, _) => (k, .null)

/-- Output column name of a qualified GROUP BY key (`a.k` → `k`), matching `output_names`. -/
def lastSegment (s : String) : String :=
  (s.splitOn ".").getLastD s

/-- Output column names of a query running over joined rows. -/
def joinBodyColumns : Query → List String
  | .scan _ proj _ _ _ _ => proj.map (·.1)
  | .agg keys aggs _ _ _ _ _ _ none => keys.map lastSegment ++ aggs.map (·.1)
  | .agg _ _ _ _ _ _ _ _ (some items) => items.map (·.1)
  | .star cols _ _ _ _ => cols

/-- Stream join matches for a single probe row `l` one candidate at a time, invoking `step` on
each emitted joined row immediately before evaluating the next candidate's residual (and emitting
the null-padded row for `LEFT JOIN` if no candidate matched). Matches `HashJoinStream` and
`BatchHashJoinOperator`'s deferred-error semantics on candidate-level error precedence and early
`LIMIT` stopping. -/
def foldJoinRow {σ : Type} (probeKey : Row → List Value) (merge : Row → Row → Row)
    (nullPad : Row → Row) (resFn : Row → Row → Except EvalError Truth)
    (jt : Join.JoinType) (table : Join.HashTable Row)
    (step : σ → Row → Except EvalError (σ × Bool)) (init : σ) (l : Row) :
    Except EvalError (σ × Bool) :=
  let k := probeKey l
  let candidates := if Join.hasAbsent k then [] else Join.lookupTable (Join.joinKey k) table
  let rec go (st : σ) (matched : Bool) : List Row → Except EvalError (σ × Bool)
    | [] =>
      if !matched && jt == .left then step st (nullPad l)
      else .ok (st, false)
    | r :: rs => do
      let t ← resFn l r
      if Truth.passes t then
        let (st', stop) ← step st (merge l r)
        if stop then .ok (st', true)
        else go st' true rs
      else
        go st matched rs
  go init false candidates

/-- Demand-driven streaming scan (with optional streaming `DISTINCT`) over a candidate-by-candidate
join probe (`Limit([Distinct](Map(Filter(HashJoin))))`), matching `HashJoinStream`,
`DistinctStream`, and `BatchHashJoinOperator` on exact first-failing-row error order and early
stopping once `lim` outputs have been produced. -/
def scanJoinList (probeKey : Row → List Value) (merge : Row → Row → Row) (nullPad : Row → Row)
    (resFn : Row → Row → Except EvalError Truth) (jt : Join.JoinType) (table : Join.HashTable Row)
    (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond)
    (lim : Option Nat) (probeRows : List Row) : Except EvalError (List (List Value)) :=
  if lim == some 0 then .ok []
  else
    let step : (List (List Value) × List (List GKey) × Option Nat) → Row →
        Except EvalError ((List (List Value) × List (List GKey) × Option Nat) × Bool)
      | (acc, seen, some 0), _ => .ok ((acc, seen, some 0), true)
      | (acc, seen, rem), r => do
        if !(← passesWhere r w) then return ((acc, seen, rem), false)
        let vs ← project r proj
        let rk := rowKey vs
        if distinct && seen.contains rk then
          return ((acc, seen, rem), false)
        else
          let seen' := if distinct then seen ++ [rk] else seen
          let rem' := rem.map (· - 1)
          return ((acc ++ [vs], seen', rem'), rem' == some 0)
    let rec go (st : List (List Value) × List (List GKey) × Option Nat) :
        List Row → Except EvalError (List (List Value))
      | [] => .ok st.1
      | l :: ls => do
        let (st', stop) ← foldJoinRow probeKey merge nullPad resFn jt table step st l
        if stop then .ok st'.1 else go st' ls
    go ([], [], lim) probeRows

/-- Demand-driven candidate-by-candidate join + `WHERE` + `GROUP BY` (`GroupBy(Filter(HashJoin))`),
feeding each emitted joined row directly into `aggregate` before evaluating the next candidate's
residual, so first-failing-row errors between residual predicates and post-join `WHERE`/aggregate
steps match Rust (`HashJoinStream` and `BatchHashJoinOperator` with `DeferredError`) exactly. -/
def aggJoinList (probeKey : Row → List Value) (merge : Row → Row → Row) (nullPad : Row → Row)
    (resFn : Row → Row → Except EvalError Truth) (jt : Join.JoinType) (table : Join.HashTable Row)
    (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (probeRows : List Row) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group ExactSum) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
  let step (gs : List (Group ExactSum)) (r : Row) : Except EvalError (List (Group ExactSum) × Bool) := do
    if !(← passesWhere r w) then return (gs, false)
    let kvals := keys.map fun k => coerceMissingToNull (r.get k)
    let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
    let gs' ← Group.insertRow exactSumOps kinds gs (kvals, args)
    return (gs', false)
  let groups ← probeRows.foldlM (init := init) fun gs l => do
    let (gs', _) ← foldJoinRow probeKey merge nullPad resFn jt table step gs l
    return gs'
  groups.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

/-- Stream `FULL OUTER JOIN` rows demand-driven through `step`: probes `leftRows` against
indexed `rightRows`, tracking matched right indices, and emits unmatched right rows (including
absent-key right rows) in original arrival order only if the left pass completed without stopping. -/
def foldFullJoin {σ : Type} (leftKey : Row → List Value) (rightKey : Row → List Value)
    (merge : Row → Row → Row) (nullPadLeft : Row → Row) (nullPadRight : Row → Row)
    (resFn : Row → Row → Except EvalError Truth)
    (step : σ → Row → Except EvalError (σ × Bool)) (init : σ)
    (leftRows rightRows : List Row) : Except EvalError σ :=
  let indexed := Join.indexRightFrom 0 rightRows
  let table := Join.buildTable (fun ir : Nat × Row => rightKey ir.2) indexed
  let rec probeCandidates (l : Row) (st : σ) (matched : Bool) (ids : List Nat) :
      List (Nat × Row) → Except EvalError (σ × Bool × List Nat)
    | [] =>
      if !matched then do
        let (st', stop) ← step st (nullPadLeft l)
        return (st', stop, ids)
      else
        .ok (st, false, ids)
    | (idx, r) :: cs => do
      let t ← resFn l r
      if Truth.passes t then
        let (st', stop) ← step st (merge l r)
        let ids' := idx :: ids
        if stop then .ok (st', true, ids')
        else probeCandidates l st' true ids' cs
      else
        probeCandidates l st matched ids cs
  let rec goLeft (st : σ) (ids : List Nat) : List Row → Except EvalError (σ × Bool × List Nat)
    | [] => .ok (st, false, ids)
    | l :: ls => do
      let k := leftKey l
      let cands := if Join.hasAbsent k then [] else Join.lookupTable (Join.joinKey k) table
      let (st', stop, ids') ← probeCandidates l st false ids cands
      if stop then .ok (st', true, ids') else goLeft st' ids' ls
  let rec goRight (st : σ) (ids : List Nat) : List (Nat × Row) → Except EvalError σ
    | [] => .ok st
    | (idx, r) :: rs =>
      if ids.contains idx then goRight st ids rs
      else do
        let (st', stop) ← step st (nullPadRight r)
        if stop then .ok st' else goRight st' ids rs
  do
    let (st, stop, ids) ← goLeft init [] leftRows
    if stop then return st else goRight st ids indexed

/-- Execute a `FULL OUTER JOIN` body demand-driven over `leftRows` and `rightRows`. -/
def runFullJoinBody (leftKey : Row → List Value) (rightKey : Row → List Value)
    (merge : Row → Row → Row) (nullPadLeft : Row → Row) (nullPadRight : Row → Row)
    (resFn : Row → Row → Except EvalError Truth) (leftRows rightRows : List Row)
    (body : Query) : Except EvalError Result :=
  let scanFull (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond) (lim : Option Nat) :
      Except EvalError (List (List Value)) :=
    if lim == some 0 then .ok []
    else
      let step : (List (List Value) × List (List GKey) × Option Nat) → Row →
          Except EvalError ((List (List Value) × List (List GKey) × Option Nat) × Bool)
        | (acc, seen, some 0), _ => .ok ((acc, seen, some 0), true)
        | (acc, seen, rem), r => do
          if !(← passesWhere r w) then return ((acc, seen, rem), false)
          let vs ← project r proj
          let rk := rowKey vs
          if distinct && seen.contains rk then
            return ((acc, seen, rem), false)
          else
            let seen' := if distinct then seen ++ [rk] else seen
            let rem' := rem.map (· - 1)
            return ((acc ++ [vs], seen', rem'), rem' == some 0)
      do
        let st ← foldFullJoin leftKey rightKey merge nullPadLeft nullPadRight resFn step ([], [], lim) leftRows rightRows
        return st.1
  match body with
  | .scan distinct proj w order lim off => do
    let cols := proj.map Prod.fst
    if order.isEmpty then
      let budget := lim.map (fun k => off.getD 0 + k)
      let out ← scanFull distinct proj w budget
      return ⟨cols, applyOffsetLimit off lim out⟩
    else if distinct then
      let out ← scanFull true proj w none
      return ⟨cols, applyOffsetLimit off lim (orderDistinct proj order out)⟩
    else
      let out ← scanFull false (proj ++ orderHidden order) w none
      return ⟨cols, applyOffsetLimit off lim (orderScan proj order out)⟩
  | .star cols w order lim off => do
    let proj := cols.map fun c => (c, Expr.col c)
    if order.isEmpty then
      let budget := lim.map (fun k => off.getD 0 + k)
      let out ← scanFull false proj w budget
      return ⟨cols, applyOffsetLimit off lim out⟩
    else
      let out ← scanFull false proj w none
      let out := orderRows cols order out
      return ⟨cols, applyOffsetLimit off lim out⟩
  | .agg keys aggs w order lim off hav hid postProj => do
    let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
    let allAggs := aggs ++ hid
    let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
    let kinds := allAggs.map (·.2.kind)
    let init : List (Group ExactSum) :=
      if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
    let step (gs : List (Group ExactSum)) (r : Row) : Except EvalError (List (Group ExactSum) × Bool) := do
      if !(← passesWhere r w) then return (gs, false)
      let kvals := keys.map fun k => coerceMissingToNull (r.get k)
      let args ← allAggs.mapM fun (_, a) => evalExpr r a.arg
      let gs' ← Group.insertRow exactSumOps kinds gs (kvals, args)
      return (gs', false)
    let groups ← foldFullJoin leftKey rightKey merge nullPadLeft nullPadRight resFn step init leftRows rightRows
    let out ← groups.mapM fun g => do
      let vals ← g.accs.mapM finalize
      return g.rep ++ vals
    finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out

/-- Execute a `JOIN` query using `Logq.Join.buildTable` and `Logq.Join.probeRow` / `hashJoin`.
`RIGHT JOIN` is lowered by swapping probe and build sides as a `LEFT JOIN`, matching
`src/logical/parser.rs`. Unmatched rows omit the unmatched side's prefixed attributes so
qualified lookups (`b.col` / `a.col`) evaluate to `Value.missing`, matching `apply_path_to_value`
on a NULL-padded alias slot. -/
def runJoin (env : TableEnv) (kind : JoinKind) (leftTbl rightTbl : String)
    (equiKeys : List (String × String)) (residual : Option Cond) (body : Query) :
    Except EvalError Result :=
  if body.limit == some 0 then
    .ok ⟨joinBodyColumns body, []⟩
  else if kind == .full then
    let leftRows := env.get leftTbl
    let rightRows := env.get rightTbl
    let leftKey : Row → List Value := fun l => equiKeys.map fun (lk, _) => l.get lk
    let rightKey : Row → List Value := fun r => equiKeys.map fun (_, rk) => r.get rk
    let merge : Row → Row → Row := fun l r =>
      prefixRow leftTbl l ++ prefixRow rightTbl r ++ bareEntries r ++ bareEntries l
    let nullPadLeft : Row → Row := fun l =>
      prefixRow leftTbl l ++ bareEntries l ++ firstRowNullBare rightRows
    let nullPadRight : Row → Row := fun r =>
      prefixRow rightTbl r ++ bareEntries r ++ firstRowNullBare leftRows
    let resFn : Row → Row → Except EvalError Truth := fun l r =>
      match residual with
      | none => .ok (some true)
      | some c => whereTruth (merge l r) c
    runFullJoinBody leftKey rightKey merge nullPadLeft nullPadRight resFn leftRows rightRows body
  else
    let leftRows := env.get leftTbl
    let rightRows := env.get rightTbl
    let (jt, probeRows, buildRows, probeKey, buildKey, merge, nullPad) :
        Join.JoinType × List Row × List Row × (Row → List Value) × (Row → List Value) ×
          (Row → Row → Row) × (Row → Row) :=
      match kind with
      | .right =>
        ( Join.JoinType.left,
          rightRows,
          leftRows,
          fun r => equiKeys.map fun (_, rk) => r.get rk,
          fun l => equiKeys.map fun (lk, _) => l.get lk,
          fun r l => prefixRow rightTbl r ++ prefixRow leftTbl l ++ bareEntries r ++ bareEntries l,
          fun r => prefixRow rightTbl r ++ bareEntries r ++ firstRowNullBare leftRows )
      | .inner =>
        ( Join.JoinType.inner,
          leftRows,
          rightRows,
          fun l => equiKeys.map fun (lk, _) => l.get lk,
          fun r => equiKeys.map fun (_, rk) => r.get rk,
          fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r ++ bareEntries r ++ bareEntries l,
          fun l => prefixRow leftTbl l ++ bareEntries l )
      | .left | .full =>
        ( Join.JoinType.left,
          leftRows,
          rightRows,
          fun l => equiKeys.map fun (lk, _) => l.get lk,
          fun r => equiKeys.map fun (_, rk) => r.get rk,
          fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r ++ bareEntries r ++ bareEntries l,
          fun l => prefixRow leftTbl l ++ bareEntries l ++ firstRowNullBare rightRows )
    let resFn : Row → Row → Except EvalError Truth := fun l r =>
      match residual with
      | none => .ok (some true)
      | some c => whereTruth (merge l r) c
    let table := Join.buildTable buildKey buildRows
    match body with
    | .scan distinct proj w order lim off => do
      let cols := proj.map Prod.fst
      if order.isEmpty then
        let budget := lim.map (fun k => off.getD 0 + k)
        let out ← scanJoinList probeKey merge nullPad resFn jt table distinct proj w budget probeRows
        return ⟨cols, applyOffsetLimit off lim out⟩
      else if distinct then
        let out ← scanJoinList probeKey merge nullPad resFn jt table true proj w none probeRows
        return ⟨cols, applyOffsetLimit off lim (orderDistinct proj order out)⟩
      else
        -- Keys outside the SELECT list read hidden columns of the joined row (`runQuery_orderInput`).
        let out ← scanJoinList probeKey merge nullPad resFn jt table false (proj ++ orderHidden order) w
          none probeRows
        return ⟨cols, applyOffsetLimit off lim (orderScan proj order out)⟩
    | .star cols w order lim off => do
      let proj := cols.map fun c => (c, Expr.col c)
      if order.isEmpty then
        let budget := lim.map (fun k => off.getD 0 + k)
        let out ← scanJoinList probeKey merge nullPad resFn jt table false proj w budget probeRows
        return ⟨cols, applyOffsetLimit off lim out⟩
      else
        let out ← scanJoinList probeKey merge nullPad resFn jt table false proj w none probeRows
        let out := orderRows cols order out
        return ⟨cols, applyOffsetLimit off lim out⟩
    | .agg keys aggs w order lim off hav hid postProj => do
      let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
      let allAggs := aggs ++ hid
      let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
      let out ← aggJoinList probeKey merge nullPad resFn jt table keys allAggs w probeRows
      finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out

/-- Stream rows through an arbitrary per-outer-row join folder (`foldOne`) into a `scan` body
(with optional streaming `DISTINCT` and demand-driven `LIMIT`). -/
def scanFoldStream (foldOne : ∀ {σ : Type}, (σ → Row → Except EvalError (σ × Bool)) → σ → Row → Except EvalError (σ × Bool))
    (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond)
    (lim : Option Nat) (probeRows : List Row) : Except EvalError (List (List Value)) :=
  if lim == some 0 then .ok []
  else
    let step : (List (List Value) × List (List GKey) × Option Nat) → Row →
        Except EvalError ((List (List Value) × List (List GKey) × Option Nat) × Bool)
      | (acc, seen, some 0), _ => .ok ((acc, seen, some 0), true)
      | (acc, seen, rem), r => do
        if !(← passesWhere r w) then return ((acc, seen, rem), false)
        let vs ← project r proj
        let rk := rowKey vs
        if distinct && seen.contains rk then
          return ((acc, seen, rem), false)
        else
          let seen' := if distinct then seen ++ [rk] else seen
          let rem' := rem.map (· - 1)
          return ((acc ++ [vs], seen', rem'), rem' == some 0)
    let rec go (st : List (List Value) × List (List GKey) × Option Nat) :
        List Row → Except EvalError (List (List Value))
      | [] => .ok st.1
      | l :: ls => do
        let (st', stop) ← foldOne step st l
        if stop then .ok st'.1 else go st' ls
    go ([], [], lim) probeRows

/-- Stream rows through an arbitrary per-outer-row join folder (`foldOne`) into `GROUP BY`
aggregation (either sequentially on `[probeRows]` or per-chunk for parallel execution). -/
def aggFoldChunks (foldOne : ∀ {σ : Type}, (σ → Row → Except EvalError (σ × Bool)) → σ → Row → Except EvalError (σ × Bool))
    (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (probeChunks : List (List Row)) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group ExactSum) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
  let step (gs : List (Group ExactSum)) (r : Row) : Except EvalError (List (Group ExactSum) × Bool) := do
    if !(← passesWhere r w) then return (gs, false)
    let kvals := keys.map fun k => coerceMissingToNull (r.get k)
    let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
    let gs' ← Group.insertRow exactSumOps kinds gs (kvals, args)
    return (gs', false)
  let states ← probeChunks.mapM fun chunk =>
    chunk.foldlM (init := init) fun gs l => do
      let (gs', _) ← foldOne step gs l
      return gs'
  let merged := match states with
    | [] => init
    | s :: rest => rest.foldl (Group.mergeGroups exactSumOps) s
  merged.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

/-- Execute a left-deep 3-table chained join `((t1 <kind1> t2) <kind2> t3)`, sequentially or
chunked along the leftmost probe table (matching `src/logical/parser.rs` and `pipeline/planner.rs`). -/
def runJoin3Body (env : TableEnv) (chunksOpt : Option ChunkEnv)
    (kind1 : JoinKind) (t1 t2 : String) (keys1 : List (String × String)) (res1 : Option Cond)
    (kind2 : JoinKind) (t3 : String) (keys2 : List (String × String)) (res2 : Option Cond)
    (body : Query) : Except EvalError Result :=
  if body.limit == some 0 then
    .ok ⟨joinBodyColumns body, []⟩
  else
    let rows1 := env.get t1
    let rows2 := env.get t2
    let rows3 := env.get t3
    let (jt1, probe1, probe1Chunks, build1, probeKey1, buildKey1, merge1, nullPad1) :
        Join.JoinType × List Row × List (List Row) × List Row ×
          (Row → List Value) × (Row → List Value) × (Row → Row → Row) × (Row → Row) :=
      match kind1 with
      | .right =>
        ( Join.JoinType.left,
          rows2,
          match chunksOpt with | some ce => ce.get t2 | none => [rows2],
          rows1,
          fun r => keys1.map fun (_, rk) => r.get rk,
          fun l => keys1.map fun (lk, _) => l.get lk,
          fun r l => prefixRow t2 r ++ prefixRow t1 l,
          fun r => prefixRow t2 r )
      | .inner =>
        ( Join.JoinType.inner,
          rows1,
          match chunksOpt with | some ce => ce.get t1 | none => [rows1],
          rows2,
          fun l => keys1.map fun (lk, _) => l.get lk,
          fun r => keys1.map fun (_, rk) => r.get rk,
          fun l r => prefixRow t1 l ++ prefixRow t2 r,
          fun l => prefixRow t1 l )
      | .left | .full =>
        ( Join.JoinType.left,
          rows1,
          match chunksOpt with | some ce => ce.get t1 | none => [rows1],
          rows2,
          fun l => keys1.map fun (lk, _) => l.get lk,
          fun r => keys1.map fun (_, rk) => r.get rk,
          fun l r => prefixRow t1 l ++ prefixRow t2 r,
          fun l => prefixRow t1 l )
    let resFn1 : Row → Row → Except EvalError Truth := fun l r =>
      match res1 with
      | none => .ok (some true)
      | some c => whereTruth (merge1 l r) c
    let finish (probeOuter : List Row) (probeOuterChunks : List (List Row))
        (foldOne : ∀ {σ : Type}, (σ → Row → Except EvalError (σ × Bool)) → σ → Row → Except EvalError (σ × Bool)) :
        Except EvalError Result :=
      match body with
      | .scan distinct proj w order lim off => do
        let cols := proj.map Prod.fst
        if order.isEmpty then
          let budget := lim.map (fun k => off.getD 0 + k)
          let out ← scanFoldStream foldOne distinct proj w budget probeOuter
          return ⟨cols, applyOffsetLimit off lim out⟩
        else if distinct then
          let out ← scanFoldStream foldOne true proj w none probeOuter
          return ⟨cols, applyOffsetLimit off lim (orderDistinct proj order out)⟩
        else
          let out ← scanFoldStream foldOne false (proj ++ orderHidden order) w none probeOuter
          return ⟨cols, applyOffsetLimit off lim (orderScan proj order out)⟩
      | .star cols w order lim off => do
        let proj := cols.map fun c => (c, Expr.col c)
        if order.isEmpty then
          let budget := lim.map (fun k => off.getD 0 + k)
          let out ← scanFoldStream foldOne false proj w budget probeOuter
          return ⟨cols, applyOffsetLimit off lim out⟩
        else
          let out ← scanFoldStream foldOne false proj w none probeOuter
          let out := orderRows cols order out
          return ⟨cols, applyOffsetLimit off lim out⟩
      | .agg keys aggs w order lim off hav hid postProj => do
        let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
        let allAggs := aggs ++ hid
        let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
        let out ← aggFoldChunks foldOne keys allAggs w probeOuterChunks
        finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out
    let runStage2Full (feedStage1 : ∀ {σ : Type}, (σ → Row → Except EvalError (σ × Bool)) → σ → Except EvalError σ) :
        Except EvalError Result :=
      let probeKey2 : Row → List Value := fun ab => keys2.map fun (lk, _) => ab.get lk
      let buildKey2 : Row → List Value := fun c => keys2.map fun (_, rk) => c.get rk
      let merge2 : Row → Row → Row := fun ab c => ab ++ prefixRow t3 c
      let nullPadLeft2 : Row → Row := fun ab => ab
      let nullPadRight2 : Row → Row := fun c => prefixRow t3 c
      let resFn2 : Row → Row → Except EvalError Truth := fun ab c =>
        match res2 with
        | none => .ok (some true)
        | some cond => whereTruth (merge2 ab c) cond
      let indexed3 := Join.indexRightFrom 0 rows3
      let table2 := Join.buildTable (fun ir : Nat × Row => buildKey2 ir.2) indexed3
      let rec probe3 (ab : Row) {σ : Type} (step : σ → Row → Except EvalError (σ × Bool))
          (st : σ) (matched : Bool) (ids : List Nat) :
          List (Nat × Row) → Except EvalError (σ × Bool × List Nat)
        | [] =>
          if !matched then do
            let (st', stop) ← step st (nullPadLeft2 ab)
            return (st', stop, ids)
          else .ok (st, false, ids)
        | (idx, c) :: cs => do
          let t ← resFn2 ab c
          if Truth.passes t then
            let (st', stop) ← step st (merge2 ab c)
            let ids' := idx :: ids
            if stop then .ok (st', true, ids')
            else probe3 ab step st' true ids' cs
          else probe3 ab step st matched ids cs
      let rec goRight3 {σ : Type} (step : σ → Row → Except EvalError (σ × Bool))
          (st : σ) (ids : List Nat) : List (Nat × Row) → Except EvalError σ
        | [] => .ok st
        | (idx, c) :: rs =>
          if ids.contains idx then goRight3 step st ids rs
          else do
            let (st', stop) ← step st (nullPadRight2 c)
            if stop then .ok st' else goRight3 step st' ids rs
      let runWith {σ : Type} (step : σ → Row → Except EvalError (σ × Bool)) (init : σ) :
          Except EvalError σ := do
        let (st, stop, ids) ← feedStage1 (fun (st, _, ids) ab => do
          let k := probeKey2 ab
          let cands := if Join.hasAbsent k then [] else Join.lookupTable (Join.joinKey k) table2
          let (st', stop, ids') ← probe3 ab step st false ids cands
          return ((st', stop, ids'), stop)) (init, false, [])
        if stop then return st else goRight3 step st ids indexed3
      let scanPipe (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond) (lim : Option Nat) :
          Except EvalError (List (List Value)) :=
        if lim == some 0 then .ok []
        else
          let step : (List (List Value) × List (List GKey) × Option Nat) → Row →
              Except EvalError ((List (List Value) × List (List GKey) × Option Nat) × Bool)
            | (acc, seen, some 0), _ => .ok ((acc, seen, some 0), true)
            | (acc, seen, rem), r => do
              if !(← passesWhere r w) then return ((acc, seen, rem), false)
              let vs ← project r proj
              let rk := rowKey vs
              if distinct && seen.contains rk then
                return ((acc, seen, rem), false)
              else
                let seen' := if distinct then seen ++ [rk] else seen
                let rem' := rem.map (· - 1)
                return ((acc ++ [vs], seen', rem'), rem' == some 0)
          do
            let st ← runWith step ([], [], lim)
            return st.1
      match body with
      | .scan distinct proj w order lim off => do
        let cols := proj.map Prod.fst
        if order.isEmpty then
          let budget := lim.map (fun k => off.getD 0 + k)
          let out ← scanPipe distinct proj w budget
          return ⟨cols, applyOffsetLimit off lim out⟩
        else if distinct then
          let out ← scanPipe true proj w none
          return ⟨cols, applyOffsetLimit off lim (orderDistinct proj order out)⟩
        else
          let out ← scanPipe false (proj ++ orderHidden order) w none
          return ⟨cols, applyOffsetLimit off lim (orderScan proj order out)⟩
      | .star cols w order lim off => do
        let proj := cols.map fun c => (c, Expr.col c)
        if order.isEmpty then
          let budget := lim.map (fun k => off.getD 0 + k)
          let out ← scanPipe false proj w budget
          return ⟨cols, applyOffsetLimit off lim out⟩
        else
          let out ← scanPipe false proj w none
          let out := orderRows cols order out
          return ⟨cols, applyOffsetLimit off lim out⟩
      | .agg keys aggs w order lim off hav hid postProj => do
        let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
        let allAggs := aggs ++ hid
        let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
        let kinds := allAggs.map (·.2.kind)
        let init : List (Group ExactSum) :=
          if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
        let step (gs : List (Group ExactSum)) (r : Row) : Except EvalError (List (Group ExactSum) × Bool) := do
          if !(← passesWhere r w) then return (gs, false)
          let kvals := keys.map fun k => coerceMissingToNull (r.get k)
          let args ← allAggs.mapM fun (_, a) => evalExpr r a.arg
          let gs' ← Group.insertRow exactSumOps kinds gs (kvals, args)
          return (gs', false)
        let groups ← runWith step init
        let out ← groups.mapM fun g => do
          let vals ← g.accs.mapM finalize
          return g.rep ++ vals
        finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out
    let runStage1FullStage2InnerLeft (jt2 : Join.JoinType) : Except EvalError Result :=
      let nullPadRight1 : Row → Row := fun r => prefixRow t2 r
      let probeKey2 : Row → List Value := fun ab => keys2.map fun (lk, _) => ab.get lk
      let buildKey2 : Row → List Value := fun c => keys2.map fun (_, rk) => c.get rk
      let merge2 : Row → Row → Row := fun ab c => ab ++ prefixRow t3 c
      let nullPad2 : Row → Row := fun ab => ab
      let resFn2 : Row → Row → Except EvalError Truth := fun ab c =>
        match res2 with
        | none => .ok (some true)
        | some cond => whereTruth (merge2 ab c) cond
      let table2 := Join.buildTable buildKey2 rows3
      let runWith {σ : Type} (step : σ → Row → Except EvalError (σ × Bool)) (init : σ) :
          Except EvalError σ :=
        foldFullJoin probeKey1 buildKey1 merge1 nullPad1 nullPadRight1 resFn1
          (fun st ab => foldJoinRow probeKey2 merge2 nullPad2 resFn2 jt2 table2 step st ab)
          init probe1 build1
      let scanPipe (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond) (lim : Option Nat) :
          Except EvalError (List (List Value)) :=
        if lim == some 0 then .ok []
        else
          let step : (List (List Value) × List (List GKey) × Option Nat) → Row →
              Except EvalError ((List (List Value) × List (List GKey) × Option Nat) × Bool)
            | (acc, seen, some 0), _ => .ok ((acc, seen, some 0), true)
            | (acc, seen, rem), r => do
              if !(← passesWhere r w) then return ((acc, seen, rem), false)
              let vs ← project r proj
              let rk := rowKey vs
              if distinct && seen.contains rk then
                return ((acc, seen, rem), false)
              else
                let seen' := if distinct then seen ++ [rk] else seen
                let rem' := rem.map (· - 1)
                return ((acc ++ [vs], seen', rem'), rem' == some 0)
          do
            let st ← runWith step ([], [], lim)
            return st.1
      match body with
      | .scan distinct proj w order lim off => do
        let cols := proj.map Prod.fst
        if order.isEmpty then
          let budget := lim.map (fun k => off.getD 0 + k)
          let out ← scanPipe distinct proj w budget
          return ⟨cols, applyOffsetLimit off lim out⟩
        else if distinct then
          let out ← scanPipe true proj w none
          return ⟨cols, applyOffsetLimit off lim (orderDistinct proj order out)⟩
        else
          let out ← scanPipe false (proj ++ orderHidden order) w none
          return ⟨cols, applyOffsetLimit off lim (orderScan proj order out)⟩
      | .star cols w order lim off => do
        let proj := cols.map fun c => (c, Expr.col c)
        if order.isEmpty then
          let budget := lim.map (fun k => off.getD 0 + k)
          let out ← scanPipe false proj w budget
          return ⟨cols, applyOffsetLimit off lim out⟩
        else
          let out ← scanPipe false proj w none
          let out := orderRows cols order out
          return ⟨cols, applyOffsetLimit off lim out⟩
      | .agg keys aggs w order lim off hav hid postProj => do
        let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
        let allAggs := aggs ++ hid
        let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
        let kinds := allAggs.map (·.2.kind)
        let init : List (Group ExactSum) :=
          if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
        let step (gs : List (Group ExactSum)) (r : Row) : Except EvalError (List (Group ExactSum) × Bool) := do
          if !(← passesWhere r w) then return (gs, false)
          let kvals := keys.map fun k => coerceMissingToNull (r.get k)
          let args ← allAggs.mapM fun (_, a) => evalExpr r a.arg
          let gs' ← Group.insertRow exactSumOps kinds gs (kvals, args)
          return (gs', false)
        let groups ← runWith step init
        let out ← groups.mapM fun g => do
          let vals ← g.accs.mapM finalize
          return g.rep ++ vals
        finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out
    match kind1, kind2 with
    | _, .right => do
      -- `((t1 <kind1> t2) RIGHT JOIN t3)` lowers to `t3 LEFT JOIN (t1 <kind1> t2)`:
      -- stage 1 is materialized as the build table for stage 2, then `t3` probes it.
      let abRows ←
        if kind1 == .full then
          Join.fullHashJoin probeKey1 buildKey1 merge1 nullPad1 (fun r => prefixRow t2 r) resFn1 probe1 build1
        else
          Join.hashJoin probeKey1 buildKey1 merge1 nullPad1 resFn1 jt1 probe1 build1
      let probeKey2 : Row → List Value := fun c => keys2.map fun (_, rk) => c.get rk
      let buildKey2 : Row → List Value := fun ab => keys2.map fun (lk, _) => ab.get lk
      let merge2 : Row → Row → Row := fun c ab => prefixRow t3 c ++ ab
      let nullPad2 : Row → Row := fun c => prefixRow t3 c
      let resFn2 : Row → Row → Except EvalError Truth := fun c ab =>
        match res2 with
        | none => .ok (some true)
        | some cond => whereTruth (merge2 c ab) cond
      let table2 := Join.buildTable buildKey2 abRows
      let probe3Chunks := match chunksOpt with | some ce => ce.get t3 | none => [rows3]
      finish rows3 probe3Chunks fun step st c =>
        foldJoinRow probeKey2 merge2 nullPad2 resFn2 .left table2 step st c
    | .full, .full =>
      runStage2Full fun step init =>
        foldFullJoin probeKey1 buildKey1 merge1 nullPad1 (fun r => prefixRow t2 r) resFn1 step init probe1 build1
    | _, .full =>
      let table1 := Join.buildTable buildKey1 build1
      runStage2Full fun step init =>
        let rec go {σ : Type} (step : σ → Row → Except EvalError (σ × Bool)) (st : σ) :
            List Row → Except EvalError σ
          | [] => .ok st
          | p1 :: ps => do
            let (st', stop) ← foldJoinRow probeKey1 merge1 nullPad1 resFn1 jt1 table1 step st p1
            if stop then .ok st' else go step st' ps
        go step init probe1
    | .full, .inner =>
      runStage1FullStage2InnerLeft .inner
    | .full, .left =>
      runStage1FullStage2InnerLeft .left
    | _, .inner | _, .left =>
      let jt2 := if kind2 == .left then Join.JoinType.left else Join.JoinType.inner
      let table1 := Join.buildTable buildKey1 build1
      let probeKey2 : Row → List Value := fun ab => keys2.map fun (lk, _) => ab.get lk
      let buildKey2 : Row → List Value := fun c => keys2.map fun (_, rk) => c.get rk
      let merge2 : Row → Row → Row := fun ab c => ab ++ prefixRow t3 c
      let nullPad2 : Row → Row := fun ab => ab
      let resFn2 : Row → Row → Except EvalError Truth := fun ab c =>
        match res2 with
        | none => .ok (some true)
        | some cond => whereTruth (merge2 ab c) cond
      let table2 := Join.buildTable buildKey2 rows3
      finish probe1 probe1Chunks fun step st p1 =>
        foldJoinRow probeKey1 merge1 nullPad1 resFn1 jt1 table1
          (fun st' ab => foldJoinRow probeKey2 merge2 nullPad2 resFn2 jt2 table2 step st' ab)
          st p1

/-- Deduplicate named rows by `SetOp.namedRowKey`, preserving first-occurrence order. -/
def dedupNamedRows (rows : List Row) : List Row :=
  (rows.foldl (fun (acc : List Row × List SetOp.NamedKey) r =>
    let k := SetOp.namedRowKey r
    if acc.2.contains k then acc else (acc.1 ++ [r], acc.2 ++ [k])) ([], [])).1

/-- Convert a query result to named rows for `Logq.SetOp`. -/
def resultToRows (res : Result) : List Row :=
  res.rows.map fun vs => res.columns.zip vs

/-- Convert a query result to named rows using the target column names (`lres.columns`),
matching SQL positional alignment of set-operation branches. -/
def resultToRowsWithCols (cols : List String) (res : Result) : List Row :=
  res.rows.map fun vs => cols.zip vs

/-- Execute a set operation query using `Logq.SetOp`. `UNION` evaluates left then right;
`INTERSECT` and `EXCEPT` materialize right first to build the multiplicity map, then stream left.
Branches align positionally under the left branch's column names. -/
def runSetOp (env : TableEnv) (op : SetOpKind)
    (leftTbl : String) (leftQ : Query) (rightTbl : String) (rightQ : Query) :
    Except EvalError Result :=
  match op with
  | .unionAll => do
    let lres ← runQuery (env.get leftTbl) leftQ
    let rres ← runQuery (env.get rightTbl) rightQ
    if lres.columns.length != rres.columns.length then .error .invalidArguments else
    let out := SetOp.unionAll (resultToRows lres) (resultToRowsWithCols lres.columns rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .union => do
    let lres ← runQuery (env.get leftTbl) leftQ
    let rres ← runQuery (env.get rightTbl) rightQ
    if lres.columns.length != rres.columns.length then .error .invalidArguments else
    let out := dedupNamedRows (SetOp.unionAll (resultToRows lres) (resultToRowsWithCols lres.columns rres))
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .intersect => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    if lres.columns.length != rres.columns.length then .error .invalidArguments else
    let out := SetOp.intersect false (resultToRows lres) (resultToRowsWithCols lres.columns rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .intersectAll => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    if lres.columns.length != rres.columns.length then .error .invalidArguments else
    let out := SetOp.intersect true (resultToRows lres) (resultToRowsWithCols lres.columns rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .except => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    if lres.columns.length != rres.columns.length then .error .invalidArguments else
    let out := SetOp.except false (resultToRows lres) (resultToRowsWithCols lres.columns rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .exceptAll => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    if lres.columns.length != rres.columns.length then .error .invalidArguments else
    let out := SetOp.except true (resultToRows lres) (resultToRowsWithCols lres.columns rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩

/-- Chunked parallel join + `WHERE` + `GROUP BY` matching morsel-parallel probing of an
immutable `Arc<HashJoinTable>` with per-shard `BatchGroupByOperator` partial states merged
in shard order (`MorselAggregateStream`). -/
def aggJoinChunked (probeKey : Row → List Value) (merge : Row → Row → Row) (nullPad : Row → Row)
    (resFn : Row → Row → Except EvalError Truth) (jt : Join.JoinType) (table : Join.HashTable Row)
    (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (probeChunks : List (List Row)) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group ExactSum) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
  let step (gs : List (Group ExactSum)) (r : Row) : Except EvalError (List (Group ExactSum) × Bool) := do
    if !(← passesWhere r w) then return (gs, false)
    let kvals := keys.map fun k => coerceMissingToNull (r.get k)
    let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
    let gs' ← Group.insertRow exactSumOps kinds gs (kvals, args)
    return (gs', false)
  let states ← probeChunks.mapM fun chunk =>
    chunk.foldlM (init := init) fun gs l => do
      let (gs', _) ← foldJoinRow probeKey merge nullPad resFn jt table step gs l
      return gs'
  let merged := match states with
    | [] => init
    | s :: rest => rest.foldl (Group.mergeGroups exactSumOps) s
  merged.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

/-- Whether the outer query has `LIMIT 0` (so no input or CTE needs to be evaluated). -/
def MultiQuery.isLimitZero : MultiQuery → Bool
  | .single _ q => q.limit == some 0
  | .join _ _ _ _ _ body => body.limit == some 0
  | .join3 _ _ _ _ _ _ _ _ _ body => body.limit == some 0
  | .cte _ _ body => body.isLimitZero
  | .inSubquery _ _ _ _ body => body.limit == some 0
  | .existsSubquery _ _ _ body => body.limit == some 0
  | .scalarSubquery _ _ body => body.limit == some 0
  | .setOp .. => false
  | .ordered _ _ lim _ => lim == some 0

/-- Output column names of a multi-table query (used when `LIMIT 0` returns no rows). -/
def MultiQuery.outputColumns : MultiQuery → List String
  | .single _ q => q.columns
  | .join _ _ _ _ _ body => joinBodyColumns body
  | .join3 _ _ _ _ _ _ _ _ _ body => joinBodyColumns body
  | .cte _ _ body => body.outputColumns
  | .inSubquery _ _ _ _ body => body.columns
  | .existsSubquery _ _ _ body => body.columns
  | .scalarSubquery _ _ body => body.columns
  | .setOp _ _ lq _ _ => lq.columns
  | .ordered inner _ _ _ => inner.outputColumns

/-- Extract the first column value from each row of a single-column subquery result. -/
def firstColumnValues (res : Result) : Except EvalError (List Value) :=
  if res.columns.length != 1 then .error .invalidArguments
  else .ok (res.rows.map fun vs => vs.getD 0 .missing)

/-- The field that carries a scalar subquery's value in each outer row. No table column has
this name, so it shadows nothing and nothing shadows it. -/
def scalarField : String := "__sq"

/-- The value of a scalar subquery's result (`SemiJoinSet::eval_scalar`): NULL when there is no
row, the value of the one row otherwise. A second row, or a result that does not have exactly
one column, is an error (SQL's cardinality rule). -/
def scalarValue (res : Result) : Except EvalError Value :=
  if res.columns.length != 1 then .error .subqueryColumns
  else match res.rows with
    | [] => .ok .null
    | [vs] => .ok (vs.getD 0 .missing)
    | _ :: _ :: _ => .error .subqueryRows

/-- Give every outer row the scalar subquery's value. -/
def bindScalar (v : Value) (rows : List Row) : List Row :=
  rows.map (· ++ [(scalarField, v)])

/-- Run any single-table or multi-table query over `env`. -/
def runMultiQuery (env : TableEnv) : MultiQuery → Except EvalError Result
  | .single tbl q => runQuery (env.get tbl) q
  | .join kind l r keys res body => runJoin env kind l r keys res body
  | .join3 k1 t1 t2 keys1 res1 k2 t3 keys2 res2 body =>
    runJoin3Body env none k1 t1 t2 keys1 res1 k2 t3 keys2 res2 body
  | .setOp op lt lq rt rq => runSetOp env op lt lq rt rq
  | .ordered inner order lim off =>
    if lim == some 0 then .ok ⟨inner.outputColumns, []⟩
    else do
      let res ← runMultiQuery env inner
      let rows := if order.isEmpty then res.rows else orderRows res.columns order res.rows
      return ⟨res.columns, applyOffsetLimit off lim rows⟩
  | .cte name defQ body =>
    if body.isLimitZero then .ok ⟨body.outputColumns, []⟩
    else do
      let res ← runMultiQuery env defQ
      runMultiQuery ((name, resultToRows res) :: env) body
  | .inSubquery neg outerTbl col sub body =>
    if body.limit == some 0 then .ok ⟨body.columns, []⟩
    else do
      let subRes ← runMultiQuery env sub
      let vals ← firstColumnValues subRes
      let set := Join.buildSemiJoinSet vals
      let filtered := (env.get outerTbl).filter fun r =>
        let t := if neg then Join.probeAntiJoin set (r.get col) else Join.probeSemiJoin set (r.get col)
        Truth.passes t
      runQuery filtered body
  | .existsSubquery neg outerTbl sub body =>
    if body.limit == some 0 then .ok ⟨body.columns, []⟩
    else do
      let subRes ← runMultiQuery env sub
      let hasRows := !subRes.rows.isEmpty
      let pass := if neg then !hasRows else hasRows
      runQuery (if pass then env.get outerTbl else []) body
  | .scalarSubquery outerTbl sub body =>
    if body.limit == some 0 then .ok ⟨body.columns, []⟩
    else do
      let v ← scalarValue (← runMultiQuery env sub)
      runQuery (bindScalar v (env.get outerTbl)) body

/-- Run any single-table or multi-table query over explicit per-table shard partitions. -/
def runMultiQueryChunked (env : TableEnv) (chunks : ChunkEnv) : MultiQuery → Except EvalError Result
  | .single tbl q => runQueryChunked (chunks.get tbl) q
  | .join kind leftTbl rightTbl equiKeys residual body =>
    if body.limit == some 0 then
      .ok ⟨joinBodyColumns body, []⟩
    else if kind == .full then
      runJoin env kind leftTbl rightTbl equiKeys residual body
    else match body with
    | .scan .. | .star .. => runJoin env kind leftTbl rightTbl equiKeys residual body
    | .agg keys aggs w order lim off hav hid postProj =>
      let (jt, probeChunks, buildRows, probeKey, buildKey, merge, nullPad) :
          Join.JoinType × List (List Row) × List Row × (Row → List Value) × (Row → List Value) ×
            (Row → Row → Row) × (Row → Row) :=
        match kind with
        | .right =>
          ( Join.JoinType.left,
            chunks.get rightTbl,
            env.get leftTbl,
            fun r => equiKeys.map fun (_, rk) => r.get rk,
            fun l => equiKeys.map fun (lk, _) => l.get lk,
            fun r l => prefixRow rightTbl r ++ prefixRow leftTbl l ++ bareEntries r ++ bareEntries l,
            fun r => prefixRow rightTbl r ++ bareEntries r ++ firstRowNullBare (env.get leftTbl) )
        | .inner =>
          ( Join.JoinType.inner,
            chunks.get leftTbl,
            env.get rightTbl,
            fun l => equiKeys.map fun (lk, _) => l.get lk,
            fun r => equiKeys.map fun (_, rk) => r.get rk,
            fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r ++ bareEntries r ++ bareEntries l,
            fun l => prefixRow leftTbl l ++ bareEntries l )
        | .left | .full =>
          ( Join.JoinType.left,
            chunks.get leftTbl,
            env.get rightTbl,
            fun l => equiKeys.map fun (lk, _) => l.get lk,
            fun r => equiKeys.map fun (_, rk) => r.get rk,
            fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r ++ bareEntries r ++ bareEntries l,
            fun l => prefixRow leftTbl l ++ bareEntries l ++ firstRowNullBare (env.get rightTbl) )
      let resFn : Row → Row → Except EvalError Truth := fun l r =>
        match residual with
        | none => .ok (some true)
        | some c => whereTruth (merge l r) c
      let table := Join.buildTable buildKey buildRows
      do
        let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
        let allAggs := aggs ++ hid
        let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
        let out ← aggJoinChunked probeKey merge nullPad resFn jt table keys allAggs w probeChunks
        finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out
  | .join3 k1 t1 t2 keys1 res1 k2 t3 keys2 res2 body =>
    runJoin3Body env (some chunks) k1 t1 t2 keys1 res1 k2 t3 keys2 res2 body
  | .setOp op lt lq rt rq => runSetOp env op lt lq rt rq
  | .ordered inner order lim off =>
    if lim == some 0 then .ok ⟨inner.outputColumns, []⟩
    else do
      let res ← runMultiQueryChunked env chunks inner
      let rows := if order.isEmpty then res.rows else orderRows res.columns order res.rows
      return ⟨res.columns, applyOffsetLimit off lim rows⟩
  | .cte name defQ body =>
    if body.isLimitZero then .ok ⟨body.outputColumns, []⟩
    else do
      let res ← runMultiQueryChunked env chunks defQ
      let rows := resultToRows res
      runMultiQueryChunked ((name, rows) :: env) ((name, [rows]) :: chunks) body
  | .inSubquery neg outerTbl col sub body =>
    if body.limit == some 0 then .ok ⟨body.columns, []⟩
    else do
      let subRes ← runMultiQueryChunked env chunks sub
      let vals ← firstColumnValues subRes
      let set := Join.buildSemiJoinSet vals
      let filteredChunks := (chunks.get outerTbl).map fun ch =>
        ch.filter fun r =>
          let t := if neg then Join.probeAntiJoin set (r.get col) else Join.probeSemiJoin set (r.get col)
          Truth.passes t
      runQueryChunked filteredChunks body
  | .existsSubquery neg outerTbl sub body =>
    if body.limit == some 0 then .ok ⟨body.columns, []⟩
    else do
      let subRes ← runMultiQueryChunked env chunks sub
      let hasRows := !subRes.rows.isEmpty
      let pass := if neg then !hasRows else hasRows
      runQueryChunked (if pass then chunks.get outerTbl else []) body
  | .scalarSubquery outerTbl sub body =>
    if body.limit == some 0 then .ok ⟨body.columns, []⟩
    else do
      let v ← scalarValue (← runMultiQueryChunked env chunks sub)
      runQueryChunked ((chunks.get outerTbl).map (bindScalar v)) body

/-! ## Scalar subqueries are evaluated once -/

/-- A scalar subquery with no row is NULL. -/
theorem scalarValue_no_row (cols : List String) (h : cols.length = 1) :
    scalarValue ⟨cols, []⟩ = .ok .null := by
  simp [scalarValue, h]

/-- A scalar subquery with a second row is an error, whatever its rows hold. -/
theorem scalarValue_two_rows (cols : List String) (h : cols.length = 1) (a b : List Value)
    (rest : List (List Value)) : scalarValue ⟨cols, a :: b :: rest⟩ = .error .subqueryRows := by
  simp [scalarValue, h]

/-- A scalar subquery whose result does not have exactly one column is an error. -/
theorem scalarValue_columns (res : Result) (h : res.columns.length ≠ 1) :
    scalarValue res = .error .subqueryColumns := by
  simp [scalarValue, h]

/-- Evaluating a scalar subquery once and binding its value to every outer row
(`SemiJoinSet::eval_scalar`, then a constant) equals evaluating it again for each outer row,
as the row executor used to: the subquery reads no field of the outer row, so every evaluation
has one and the same outcome, an error included. The two differ only when there is no outer
row and the subquery fails: evaluated once, as `IN` and `EXISTS` subqueries are, its error is
reported; evaluated per row, it is never run. -/
theorem bindScalar_eq_perRow (sv : Except EvalError Value) (rows : List Row)
    (h : rows ≠ [] ∨ ∃ v, sv = .ok v) :
    (do let v ← sv; pure (bindScalar v rows)) =
      rows.mapM (fun r => do let v ← sv; pure (r ++ [(scalarField, v)])) := by
  cases sv with
  | error e =>
    cases rows with
    | nil => simp at h
    | cons r rs => simp [List.mapM_cons]; rfl
  | ok v =>
    simp only [bind, Except.bind, pure, Except.pure, bindScalar]
    induction rows with
    | nil => rfl
    | cons r rs ih =>
      simp only [List.mapM_cons, List.map_cons]
      have ih' := ih (Or.inr ⟨v, rfl⟩)
      simp only [bind, Except.bind, pure, Except.pure] at ih' ⊢
      rw [← ih']

end Logq
