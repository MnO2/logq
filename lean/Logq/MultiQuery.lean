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
  | .agg keys aggs _ _ _ _ => keys.map lastSegment ++ aggs.map (·.1)

/-- Demand-driven streaming scan (with optional streaming `DISTINCT`) over a row-by-row join
probe (`Limit([Distinct](Map(Filter(HashJoin))))`), matching `HashJoinStream`, `DistinctStream`,
and `BatchHashJoinOperator` on exact first-failing-row error order and early stopping once `lim`
outputs have been produced. -/
def scanJoinedStep (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond) :
    Option Nat → List (List GKey) → List Row → Except EvalError (List (List Value) × List (List GKey))
  | some 0, seen, _ => .ok ([], seen)
  | _, seen, [] => .ok ([], seen)
  | lim, seen, r :: rs =>
    match passesWhere r w with
    | .error e => .error e
    | .ok false => scanJoinedStep distinct proj w lim seen rs
    | .ok true =>
      match project r proj with
      | .error e => .error e
      | .ok vs =>
        let rk := rowKey vs
        if distinct && seen.contains rk then
          scanJoinedStep distinct proj w lim seen rs
        else
          let seen' := if distinct then seen ++ [rk] else seen
          match scanJoinedStep distinct proj w (lim.map (· - 1)) seen' rs with
          | .error e => .error e
          | .ok (rest, seen'') => .ok (vs :: rest, seen'')

def scanJoinList (probeOne : Row → Except EvalError (List Row))
    (distinct : Bool) (proj : List (String × Expr)) (w : Option Cond) :
    Option Nat → List (List GKey) → List Row → Except EvalError (List (List Value))
  | some 0, _, _ => .ok []
  | _, _, [] => .ok []
  | lim, seen, l :: ls =>
    match probeOne l with
    | .error e => .error e
    | .ok joined =>
      match scanJoinedStep distinct proj w lim seen joined with
      | .error e => .error e
      | .ok (out, seen') =>
        match lim with
        | some n =>
          if out.length >= n then .ok out
          else (scanJoinList probeOne distinct proj w (some (n - out.length)) seen' ls).map (out ++ ·)
        | none => (scanJoinList probeOne distinct proj w none seen' ls).map (out ++ ·)

/-- Demand-driven row-by-row join + `WHERE` + `GROUP BY` (`GroupBy(Filter(HashJoin))`),
feeding each probe row's join matches directly into `aggregate` so first-failing-row errors
between residual predicates and post-join `WHERE`/aggregate steps match Rust exactly. -/
def aggJoinList (probeOne : Row → Except EvalError (List Row))
    (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (probeRows : List Row) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group Float) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init f64Ops)⟩] else []
  let groups ← probeRows.foldlM (init := init) fun gs l => do
    let joined ← probeOne l
    joined.foldlM (init := gs) fun gs' r => do
      if !(← passesWhere r w) then return gs'
      let kvals := keys.map r.get
      let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
      Group.insertRow f64Ops kinds gs' (kvals, args)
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
    let probeOne : Row → Except EvalError (List Row) :=
      Join.probeRow probeKey merge nullPad resFn jt table
    match body with
    | .scan distinct proj w order lim off => do
      let cols := proj.map Prod.fst
      if order.isEmpty then
        let budget := lim.map (fun k => off.getD 0 + k)
        let out ← scanJoinList probeOne distinct proj w budget [] probeRows
        return ⟨cols, applyOffsetLimit off lim out⟩
      else
        let out ← scanJoinList probeOne distinct proj w none [] probeRows
        let out := orderRows cols order out
        return ⟨cols, applyOffsetLimit off lim out⟩
    | .agg keys aggs w order lim off => do
      let cols := keys.map lastSegment ++ aggs.map Prod.fst
      let out ← aggJoinList probeOne keys aggs w probeRows
      let out := if order.isEmpty then out else orderRows cols order out
      return ⟨cols, applyOffsetLimit off lim out⟩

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
def aggJoinChunked (probeOne : Row → Except EvalError (List Row))
    (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (probeChunks : List (List Row)) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group Float) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init f64Ops)⟩] else []
  let states ← probeChunks.mapM fun chunk =>
    chunk.foldlM (init := init) fun gs l => do
      let joined ← probeOne l
      joined.foldlM (init := gs) fun gs' r => do
        if !(← passesWhere r w) then return gs'
        let kvals := keys.map r.get
        let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
        Group.insertRow f64Ops kinds gs' (kvals, args)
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

/-- Run any single-table or multi-table query over explicit per-table shard partitions. -/
def runMultiQueryChunked (env : TableEnv) (chunks : ChunkEnv) : MultiQuery → Except EvalError Result
  | .single tbl q => runQueryChunked (chunks.get tbl) q
  | .join kind leftTbl rightTbl equiKeys residual body =>
    if body.limit == some 0 then
      .ok ⟨joinBodyColumns body, []⟩
    else match body with
    | .scan .. => runJoin env kind leftTbl rightTbl equiKeys residual body
    | .agg keys aggs w order lim off =>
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
      let probeOne : Row → Except EvalError (List Row) :=
        Join.probeRow probeKey merge nullPad resFn jt table
      do
        let cols := keys.map lastSegment ++ aggs.map Prod.fst
        let out ← aggJoinChunked probeOne keys aggs w probeChunks
        let out := if order.isEmpty then out else orderRows cols order out
        return ⟨cols, applyOffsetLimit off lim out⟩
  | .setOp op lt lq rt rq => runSetOp env op lt lq rt rq

/-- Run any single-table or multi-table query over `env`. -/
def runMultiQuery (env : TableEnv) : MultiQuery → Except EvalError Result
  | .single tbl q => runQuery (env.get tbl) q
  | .join kind l r keys res body => runJoin env kind l r keys res body
  | .setOp op lt lq rt rq => runSetOp env op lt lq rt rq

end Logq
