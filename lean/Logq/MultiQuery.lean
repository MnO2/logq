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

/-- Join variants modelled by the multi-table interpreter. -/
inductive JoinKind where
  | inner
  | left
  | right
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
  | setOp (op : SetOpKind) (leftTbl : String) (leftQ : Query) (rightTbl : String) (rightQ : Query)
  | cte (name : String) (defQ : MultiQuery) (body : MultiQuery)
  | inSubquery (neg : Bool) (outerTbl : String) (col : String) (sub : MultiQuery) (body : Query)
  | existsSubquery (neg : Bool) (outerTbl : String) (sub : MultiQuery) (body : Query)
  deriving Inhabited

/-- Qualify every field name of a row with `pfx ++ "."`, matching aliased join scopes (`a.k`). -/
def prefixRow (pfx : String) (r : Row) : Row :=
  r.map fun (k, v) => (pfx ++ "." ++ k, v)

/-- Output column name of a qualified GROUP BY key (`a.k` → `k`), matching `output_names`. -/
def lastSegment (s : String) : String :=
  (s.splitOn ".").getLastD s

/-- Output column names of a query running over joined rows. -/
def joinBodyColumns : Query → List String
  | .scan _ proj _ _ _ _ => proj.map (·.1)
  | .agg keys aggs _ _ _ _ _ _ => keys.map lastSegment ++ aggs.map (·.1)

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
  let init : List (Group Float) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init f64Ops)⟩] else []
  let step (gs : List (Group Float)) (r : Row) : Except EvalError (List (Group Float) × Bool) := do
    if !(← passesWhere r w) then return (gs, false)
    let kvals := keys.map r.get
    let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
    let gs' ← Group.insertRow f64Ops kinds gs (kvals, args)
    return (gs', false)
  let groups ← probeRows.foldlM (init := init) fun gs l => do
    let (gs', _) ← foldJoinRow probeKey merge nullPad resFn jt table step gs l
    return gs'
  groups.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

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
          fun r l => prefixRow rightTbl r ++ prefixRow leftTbl l,
          fun r => prefixRow rightTbl r )
      | .inner =>
        ( Join.JoinType.inner,
          leftRows,
          rightRows,
          fun l => equiKeys.map fun (lk, _) => l.get lk,
          fun r => equiKeys.map fun (_, rk) => r.get rk,
          fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r,
          fun l => prefixRow leftTbl l )
      | .left =>
        ( Join.JoinType.left,
          leftRows,
          rightRows,
          fun l => equiKeys.map fun (lk, _) => l.get lk,
          fun r => equiKeys.map fun (_, rk) => r.get rk,
          fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r,
          fun l => prefixRow leftTbl l )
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
      else
        let out ← scanJoinList probeKey merge nullPad resFn jt table distinct proj w none probeRows
        let out := orderRows cols order out
        return ⟨cols, applyOffsetLimit off lim out⟩
    | .agg keys aggs w order lim off hav hid => do
      let visibleCols := keys.map lastSegment ++ aggs.map Prod.fst
      let allAggs := aggs ++ hid
      let allCols := keys.map lastSegment ++ allAggs.map Prod.fst
      let out ← aggJoinList probeKey merge nullPad resFn jt table keys allAggs w probeRows
      let out ← filterHaving allCols hav out
      let out := if hid.isEmpty then out else out.map (·.take visibleCols.length)
      let out := if order.isEmpty then out else orderRows visibleCols order out
      return ⟨visibleCols, applyOffsetLimit off lim out⟩

/-- Deduplicate named rows by `SetOp.namedRowKey`, preserving first-occurrence order. -/
def dedupNamedRows (rows : List Row) : List Row :=
  (rows.foldl (fun (acc : List Row × List SetOp.NamedKey) r =>
    let k := SetOp.namedRowKey r
    if acc.2.contains k then acc else (acc.1 ++ [r], acc.2 ++ [k])) ([], [])).1

/-- Convert a query result to named rows for `Logq.SetOp`. -/
def resultToRows (res : Result) : List Row :=
  res.rows.map fun vs => res.columns.zip vs

/-- Execute a set operation query using `Logq.SetOp`. `UNION` evaluates left then right;
`INTERSECT` and `EXCEPT` materialize right first to build the multiplicity map, then stream left. -/
def runSetOp (env : TableEnv) (op : SetOpKind)
    (leftTbl : String) (leftQ : Query) (rightTbl : String) (rightQ : Query) :
    Except EvalError Result :=
  match op with
  | .unionAll => do
    let lres ← runQuery (env.get leftTbl) leftQ
    let rres ← runQuery (env.get rightTbl) rightQ
    let out := SetOp.unionAll (resultToRows lres) (resultToRows rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .union => do
    let lres ← runQuery (env.get leftTbl) leftQ
    let rres ← runQuery (env.get rightTbl) rightQ
    let out := dedupNamedRows (SetOp.unionAll (resultToRows lres) (resultToRows rres))
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .intersect => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    let out := SetOp.intersect false (resultToRows lres) (resultToRows rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .intersectAll => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    let out := SetOp.intersect true (resultToRows lres) (resultToRows rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .except => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    let out := SetOp.except false (resultToRows lres) (resultToRows rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩
  | .exceptAll => do
    let rres ← runQuery (env.get rightTbl) rightQ
    let lres ← runQuery (env.get leftTbl) leftQ
    let out := SetOp.except true (resultToRows lres) (resultToRows rres)
    return ⟨lres.columns, out.map (·.map Prod.snd)⟩

/-- Chunked parallel join + `WHERE` + `GROUP BY` matching morsel-parallel probing of an
immutable `Arc<HashJoinTable>` with per-shard `BatchGroupByOperator` partial states merged
in shard order (`MorselAggregateStream`). -/
def aggJoinChunked (probeKey : Row → List Value) (merge : Row → Row → Row) (nullPad : Row → Row)
    (resFn : Row → Row → Except EvalError Truth) (jt : Join.JoinType) (table : Join.HashTable Row)
    (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (probeChunks : List (List Row)) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group Float) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init f64Ops)⟩] else []
  let step (gs : List (Group Float)) (r : Row) : Except EvalError (List (Group Float) × Bool) := do
    if !(← passesWhere r w) then return (gs, false)
    let kvals := keys.map r.get
    let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
    let gs' ← Group.insertRow f64Ops kinds gs (kvals, args)
    return (gs', false)
  let states ← probeChunks.mapM fun chunk =>
    chunk.foldlM (init := init) fun gs l => do
      let (gs', _) ← foldJoinRow probeKey merge nullPad resFn jt table step gs l
      return gs'
  let merged := match states with
    | [] => init
    | s :: rest => rest.foldl (Group.mergeGroups f64Ops) s
  merged.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

/-- Named table chunk layouts for parallel shard execution. -/
abbrev ChunkEnv := List (String × List (List Row))

def ChunkEnv.get (env : ChunkEnv) (name : String) : List (List Row) :=
  match env.find? (·.1 == name) with
  | some (_, cs) => cs
  | none => []

/-- Whether the outer query has `LIMIT 0` (so no input or CTE needs to be evaluated). -/
def MultiQuery.isLimitZero : MultiQuery → Bool
  | .single _ q => q.limit == some 0
  | .join _ _ _ _ _ body => body.limit == some 0
  | .cte _ _ body => body.isLimitZero
  | .inSubquery _ _ _ _ body => body.limit == some 0
  | .existsSubquery _ _ _ body => body.limit == some 0
  | .setOp .. => false

/-- Output column names of a multi-table query (used when `LIMIT 0` returns no rows). -/
def MultiQuery.outputColumns : MultiQuery → List String
  | .single _ q => q.columns
  | .join _ _ _ _ _ body => joinBodyColumns body
  | .cte _ _ body => body.outputColumns
  | .inSubquery _ _ _ _ body => body.columns
  | .existsSubquery _ _ _ body => body.columns
  | .setOp _ _ lq _ _ => lq.columns

/-- Extract the first column value from each row of a single-column subquery result. -/
def firstColumnValues (res : Result) : Except EvalError (List Value) :=
  if res.columns.length != 1 then .error .invalidArguments
  else .ok (res.rows.map fun vs => vs.getD 0 .missing)

/-- Run any single-table or multi-table query over `env`. -/
def runMultiQuery (env : TableEnv) : MultiQuery → Except EvalError Result
  | .single tbl q => runQuery (env.get tbl) q
  | .join kind l r keys res body => runJoin env kind l r keys res body
  | .setOp op lt lq rt rq => runSetOp env op lt lq rt rq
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

/-- Run any single-table or multi-table query over explicit per-table shard partitions. -/
def runMultiQueryChunked (env : TableEnv) (chunks : ChunkEnv) : MultiQuery → Except EvalError Result
  | .single tbl q => runQueryChunked (chunks.get tbl) q
  | .join kind leftTbl rightTbl equiKeys residual body =>
    if body.limit == some 0 then
      .ok ⟨joinBodyColumns body, []⟩
    else match body with
    | .scan .. => runJoin env kind leftTbl rightTbl equiKeys residual body
    | .agg keys aggs w order lim off hav hid =>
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
            fun r l => prefixRow rightTbl r ++ prefixRow leftTbl l,
            fun r => prefixRow rightTbl r )
        | .inner =>
          ( Join.JoinType.inner,
            chunks.get leftTbl,
            env.get rightTbl,
            fun l => equiKeys.map fun (lk, _) => l.get lk,
            fun r => equiKeys.map fun (_, rk) => r.get rk,
            fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r,
            fun l => prefixRow leftTbl l )
        | .left =>
          ( Join.JoinType.left,
            chunks.get leftTbl,
            env.get rightTbl,
            fun l => equiKeys.map fun (lk, _) => l.get lk,
            fun r => equiKeys.map fun (_, rk) => r.get rk,
            fun l r => prefixRow leftTbl l ++ prefixRow rightTbl r,
            fun l => prefixRow leftTbl l )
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
        let out ← filterHaving allCols hav out
        let out := if hid.isEmpty then out else out.map (·.take visibleCols.length)
        let out := if order.isEmpty then out else orderRows visibleCols order out
        return ⟨visibleCols, applyOffsetLimit off lim out⟩
  | .setOp op lt lq rt rq => runSetOp env op lt lq rt rq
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

end Logq
