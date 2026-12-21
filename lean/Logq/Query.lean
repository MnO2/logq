import Logq.Formula
import Logq.Value
import Logq.Aggregate
import Logq.Like
import Logq.Sort

/-!
# The reference interpreter

An executable semantics for the query fragment that the differential test
(`tests/lean_differential.rs`) generates, built from the verified pieces:

* expressions and predicates over JSON-like rows, with the NULL/MISSING rules of
  `Logq.Value` and the LIKE semantics of `Logq.Like`;
* WHERE through constant folding (`Form.fold`) and the row evaluator (`Form.eval`), as the
  row and batch filters do (`evalCond_eq_eval` connects the interpreter to `Logq.Formula`);
* grouping with first-occurrence order and the accumulators of `Logq.Aggregate`
  (f64 sums, as in Rust);
* ORDER BY as the stable sort of `Logq.Sort` under `compare_values` (`Value.sortCmp`), by output
  columns or, through hidden columns, by input columns (`runQuery_orderInput`);
* LIMIT demand-driven for scans: rows after the last needed one are not evaluated, so their
  errors are not observed (`runScan_limit_prefix`).

The fragment: `SELECT [DISTINCT] e AS c, … FROM it [WHERE p] [ORDER BY c [ASC|DESC], …]
[LIMIT n]` (an ORDER BY key names an output or an input column) and `SELECT k, …, agg(e) AS c,
… FROM it [WHERE p] [GROUP BY k, …] [ORDER BY …] [LIMIT n]`, with column references, literals,
`+ - * /`, CASE, COALESCE, NULLIF, CAST, comparisons, AND/OR/NOT, IS [NOT] NULL/MISSING, [NOT] LIKE, [NOT] IN, BETWEEN (desugared),
and COUNT(*)/COUNT/SUM/AVG/MIN/MAX.
-/

namespace Logq

open Value

/-- A JSONL record: field names to values. An absent field reads as MISSING. -/
abbrev Row := List (String × Value)

/-- Field lookup (`scoped_get`): MISSING when the field is absent. -/
def Row.get (r : Row) (k : String) : Value :=
  match r.find? (·.1 == k) with
  | some (_, v) => v
  | none => .missing

/-- CAST targets (`ast::CastType`). -/
inductive CastType where
  | int | float | varchar | boolean
  deriving Repr, DecidableEq, Inhabited

mutual
/-- Scalar expressions of the fragment (`execution::Expression`). A CASE without ELSE has
the ELSE value NULL. -/
inductive Expr where
  | col (name : String)
  | lit (v : Value)
  | neg (e : Expr)
  | arith (op : ArithOp) (a b : Expr)
  | caseWhen (branches : Branches)
  | coalesce (args : Exprs)
  | nullif (a b : Expr)
  | cast (e : Expr) (t : CastType)
  | logic (c : Cond)

/-- The WHEN/THEN branches of a CASE, ending with the ELSE value. -/
inductive Branches where
  | done (els : Expr)
  | cons (c : Cond) (e : Expr) (rest : Branches)

/-- A list of expressions (arguments of COALESCE, items of IN). -/
inductive Exprs where
  | nil
  | cons (e : Expr) (rest : Exprs)

/-- Predicates of the fragment (`execution::Formula`). -/
inductive Cond where
  | const (b : Bool)
  | cmp (rel : Rel) (a b : Expr)
  | isNull (e : Expr) (neg : Bool)
  | isMissing (e : Expr) (neg : Bool)
  | like (e p : Expr) (neg : Bool)
  | ilike (e p : Expr) (neg : Bool)
  | inList (e : Expr) (items : Exprs) (neg : Bool)
  | truthy (e : Expr)
  | and (l r : Cond)
  | or (l r : Cond)
  | not (c : Cond)
end

instance : Inhabited Expr := ⟨.lit .null⟩
instance : Inhabited Cond := ⟨.const true⟩

/-! ## Casts -/

/-- `str::parse::<i64>`: an optional `+` or `-`, then at least one ASCII digit, nothing else,
and the value must fit an i64. -/
def parseI64 (s : String) : Option Int :=
  let cs := s.toList
  let (neg, digits) :=
    match cs with
    | '-' :: rest => (true, rest)
    | '+' :: rest => (false, rest)
    | _ => (false, cs)
  if digits.isEmpty || !digits.all Char.isDigit then none else
  let n : Nat := digits.foldl (fun acc c => acc * 10 + (c.toNat - '0'.toNat)) 0
  let v : Int := if neg then -(n : Int) else n
  if inI64 v then some v else none

/-- `cast_value` (`src/execution/types/expression.rs`) for the casts the fragment uses. NULL and MISSING
pass through. `CAST(f64 AS INT)` truncates toward zero and errors (`numericOverflow`) when
non-finite or outside `i64::MIN..=i64::MAX` (never saturating). Float-to-string and
string-to-float casts are outside the differential fragment. -/
def castValue (v : Value) (t : CastType) : Except EvalError Value :=
  match v, t with
  | .null, _ => .ok .null
  | .missing, _ => .ok .missing
  | .int i, .int => .ok (.int i)
  | .float b, .int => match f64TruncToCheckedI64 b with
    | some i => .ok (.int i)
    | none => .error .numericOverflow
  | .str s, .int => match parseI64 s with
    | some i => .ok (.int i)
    | none => .error .typeMismatch
  | .bool b, .int => .ok (.int (if b then 1 else 0))
  | .float b, .float => .ok (.float b)
  | .int i, .float => .ok (.float (intToF64 i))
  | .str s, .varchar => .ok (.str s)
  | .int i, .varchar => .ok (.str (toString i))
  | .bool b, .varchar => .ok (.str (if b then "true" else "false"))
  | .bool b, .boolean => .ok (.bool b)
  | .str s, .boolean =>
    if s.toLower == "true" then .ok (.bool true)
    else if s.toLower == "false" then .ok (.bool false)
    else .error .typeMismatch
  | _, _ => .error .typeMismatch

/-! ## Evaluation -/

/-- `Formula::evaluate_impl`'s leaf arms, given already evaluated operands. -/
def isLeaf : Cond → Bool
  | .and _ _ | .or _ _ | .not _ | .const _ => false
  | _ => true

mutual
/-- `Expression::expression_value_impl`. Operands are evaluated left to right; an error
stops evaluation. -/
def evalExpr (r : Row) : Expr → Except EvalError Value
  | .col n => .ok (r.get n)
  | .lit v => .ok v
  | .neg e =>
    match evalExpr r e with
    | .error err => .error err
    | .ok x => Value.neg x
  | .arith op a b =>
    match evalExpr r a with
    | .error e => .error e
    | .ok x =>
      match evalExpr r b with
      | .error e => .error e
      | .ok y => arith op x y
  | .caseWhen bs => evalBranches r bs
  | .coalesce args => evalCoalesce r args
  | .nullif a b =>
    -- desugared: CASE WHEN a = b THEN NULL ELSE a END
    match evalExpr r a with
    | .error e => .error e
    | .ok x =>
      match evalExpr r b with
      | .error e => .error e
      | .ok y =>
        match compareRel .eq x y with
        | .ok (some true) => .ok .null
        | .ok _ => .ok x
        | .error e => .error e
  | .cast e t =>
    match evalExpr r e with
    | .error e => .error e
    | .ok x => castValue x t
  | .logic c =>
    match evalCond r c with
    | .error e => .error e
    | .ok (some b) => .ok (.bool b)
    | .ok none => .ok .null

/-- `Expression::Branch`: the first branch whose condition is TRUE; else the ELSE value. -/
def evalBranches (r : Row) : Branches → Except EvalError Value
  | .done els => evalExpr r els
  | .cons c e bs =>
    match evalCond r c with
    | .error err => .error err
    | .ok (some true) => evalExpr r e
    | .ok _ => evalBranches r bs

/-- COALESCE as desugared by `desugar_coalesce`: the first argument that is neither NULL nor
MISSING; if there is none, the value of the last argument (NULL for no arguments). -/
def evalCoalesce (r : Row) : Exprs → Except EvalError Value
  | .nil => .ok .null
  | .cons e .nil => evalExpr r e
  | .cons e es =>
    match evalExpr r e with
    | .error err => .error err
    | .ok v => if v.isAbsent then evalCoalesce r es else .ok v

/-- The item loop of `Formula::In`: stop at the first equal item; remember NULL/MISSING
items. Returns `some true` on a match, `none` if an item was NULL/MISSING, else `some false`. -/
def evalIn (r : Row) (v : Value) (sawNull : Bool) : Exprs → Except EvalError Truth
  | .nil => .ok (if sawNull then none else some false)
  | .cons e es =>
    match evalExpr r e with
    | .error err => .error err
    | .ok item =>
      if item.isAbsent then evalIn r v true es
      else if eqv v item then .ok (some true)
      else evalIn r v sawNull es

/-- `Formula::evaluate_impl`: the connectives as in `Form.eval`, the leaves as in Rust. -/
def evalCond (r : Row) : Cond → Except EvalError Truth
  | .const b => .ok (some b)
  | .cmp rel a b =>
    match evalExpr r a with
    | .error e => .error e
    | .ok x =>
      match evalExpr r b with
      | .error e => .error e
      | .ok y => compareRel rel x y
  | .isNull e neg =>
    match evalExpr r e with
    | .error err => .error err
    | .ok v => .ok (some (v.isAbsent != neg))
  | .isMissing e neg =>
    match evalExpr r e with
    | .error err => .error err
    | .ok v => .ok (some ((v == .missing) != neg))
  | .like e p neg =>
    match evalExpr r e with
    | .error err => .error err
    | .ok v =>
      match evalExpr r p with
      | .error err => .error err
      | .ok pv =>
        if v.isAbsent || pv.isAbsent then .ok none else
        match v, pv with
        | .str s, .str pat => .ok (some (Like.likeString s pat != neg))
        | _, _ => .error .typeMismatch
  | .ilike e p neg =>
    match evalExpr r e with
    | .error err => .error err
    | .ok v =>
      match evalExpr r p with
      | .error err => .error err
      | .ok pv =>
        if v.isAbsent || pv.isAbsent then .ok none else
        match v, pv with
        | .str s, .str pat => .ok (some (Like.ilikeString s pat != neg))
        | _, _ => .error .typeMismatch
  | .inList e items neg =>
    match evalExpr r e with
    | .error err => .error err
    | .ok v =>
      if v.isAbsent then .ok none else
      match evalIn r v false items with
      | .error err => .error err
      | .ok t => .ok (if neg then Truth.not3 t else t)
  | .truthy e =>
    match evalExpr r e with
    | .error err => .error err
    | .ok (.bool b) => .ok (some b)
    | .ok .null | .ok .missing => .ok none
    | .ok _ => .ok (some true)
  | .and l rr =>
    match evalCond r l with
    | .error e => .error e
    | .ok (some false) => .ok (some false)
    | .ok x =>
      match evalCond r rr with
      | .error e => .error e
      | .ok y => .ok (Truth.and3 x y)
  | .or l rr =>
    match evalCond r l with
    | .error e => .error e
    | .ok (some true) => .ok (some true)
    | .ok x =>
      match evalCond r rr with
      | .error e => .error e
      | .ok y => .ok (Truth.or3 x y)
  | .not c =>
    match evalCond r c with
    | .error e => .error e
    | .ok x => .ok (Truth.not3 x)
end

/-- The Boolean skeleton of a predicate; the leaves become atoms. -/
def Cond.toForm : Cond → Form Cond
  | .const b => .const b
  | .and l r => .and l.toForm r.toForm
  | .or l r => .or l.toForm r.toForm
  | .not c => .not c.toForm
  | c => .atom c

/-- The interpreter's predicate evaluation is the row evaluator of `Logq.Formula` over its
leaves; so every theorem about `Form.eval` (filter, folding, bitmaps) applies to it. -/
theorem evalCond_eq_eval (r : Row) : (c : Cond) → evalCond r c = c.toForm.eval (evalCond r)
  | .and l rr => by
    simp only [Cond.toForm, Form.eval]
    rw [← evalCond_eq_eval r l, ← evalCond_eq_eval r rr]
    simp only [evalCond]
    rcases evalCond r l with e | x
    · rfl
    · rcases Truth.cases3 x with rfl | rfl | rfl <;> (try rfl) <;>
        (rcases evalCond r rr with e | y <;> rfl)
  | .or l rr => by
    simp only [Cond.toForm, Form.eval]
    rw [← evalCond_eq_eval r l, ← evalCond_eq_eval r rr]
    simp only [evalCond]
    rcases evalCond r l with e | x
    · rfl
    · rcases Truth.cases3 x with rfl | rfl | rfl <;> (try rfl) <;>
        (rcases evalCond r rr with e | y <;> rfl)
  | .not c => by
    simp only [Cond.toForm, Form.eval]
    rw [← evalCond_eq_eval r c]
    simp only [evalCond]
    rcases evalCond r c with e | x <;> rfl
  | .const _ => rfl
  | .cmp .. => rfl
  | .isNull .. => rfl
  | .isMissing .. => rfl
  | .like .. => rfl
  | .ilike .. => rfl
  | .inList .. => rfl
  | .truthy _ => rfl

/-- The operand types for which `evaluate_constant_comparison` decides a comparison of two
constants at plan time: Int/Int, Float/Float and String/String under all six relations,
Bool/Bool under `=` and `!=`. -/
def constOk (rel : Rel) : Value → Value → Bool
  | .int _, .int _ | .float _, .float _ | .str _, .str _ => true
  | .bool _, .bool _ => rel == .eq || rel == .ne
  | _, _ => false

/-- The comparisons that constant folding replaces by their value. -/
def constVal : Cond → Option Bool
  | .cmp rel (.lit a) (.lit b) =>
    if constOk rel a b then
      match compareRel rel a b with
      | .ok (some t) => some t
      | _ => none
    else none
  | _ => none

/-- Folding only replaces comparisons that evaluate to the same constant on every row. -/
theorem constVal_sound (r : Row) (c : Cond) (b : Bool) (h : constVal c = some b) :
    evalCond r c = .ok (some b) := by
  cases c with
  | cmp rel x y =>
    cases x with
    | lit a =>
      cases y with
      | lit b' =>
        simp only [constVal] at h
        simp only [evalCond, evalExpr]
        split at h
        · split at h
          · rename_i t ht; cases h; exact ht
          · cases h
        · cases h
      | _ => simp [constVal] at h
    | _ => simp [constVal] at h
  | _ => simp [constVal] at h

/-- The WHERE semantics of both pipelines: fold the predicate's constants, then evaluate. -/
def whereTruth (r : Row) (c : Cond) : Except EvalError Truth :=
  (Form.fold constVal c.toForm).eval (evalCond r)

/-- Folding is invisible whenever the predicate evaluates without error. -/
theorem whereTruth_of_ok (r : Row) (c : Cond) (t : Truth) (h : evalCond r c = .ok t) :
    whereTruth r c = .ok t := by
  unfold whereTruth
  apply Form.eval_fold_ok constVal (evalCond r) (fun a b hab => constVal_sound r a b hab)
  rw [← evalCond_eq_eval]; exact h

/-! ## Queries -/

/-- Sort direction with explicit NULLS FIRST / NULLS LAST (`Value.OrderDir`). -/
abbrev Dir := Value.OrderDir

/-- Lexicographic comparison over keys using per-key `OrderDir` (`compare_values_ordered`). -/
def compareRecordsDir {α : Type} : List (α → Value) → List Dir → α → α → Ordering
  | [], _, _, _ => .eq
  | k :: ks, ds, a, b =>
    (sortCmpDir (ds.headD .asc) (k a) (k b)).then (compareRecordsDir ks ds.tail a b)

/-- Stable sort of `rows` by `(keys, dirs)` using `sortCmpDir`. -/
def directSortDir {α : Type} (keys : List (α → Value)) (dirs : List Dir) (rows : List α) : List α :=
  rows.mergeSort (fun a b => compareRecordsDir keys dirs a b != .gt)

/-- The aggregate calls of the fragment. -/
inductive AggCall where
  | countStar
  | count (e : Expr)
  | sum (e : Expr)
  | avg (e : Expr)
  | min (e : Expr)
  | max (e : Expr)
  | first (e : Expr)
  | last (e : Expr)
  | countDistinct (e : Expr)
  | sumDistinct (e : Expr)
  | avgDistinct (e : Expr)
  deriving Inhabited

/-- A query of the fragment. -/
inductive Query where
  /-- `SELECT [DISTINCT] e AS c, … FROM it [WHERE p] [ORDER BY …] [LIMIT n] [OFFSET m]` -/
  | scan (distinct : Bool) (proj : List (String × Expr)) (where_ : Option Cond)
      (order : List (String × Dir)) (limit : Option Nat) (offset : Option Nat := none)
  /-- `SELECT k, …, agg AS c, … FROM it [WHERE p] [GROUP BY k, …] [HAVING h] [ORDER BY …]
  [LIMIT n] [OFFSET m]`; no keys is a global aggregate, which yields one row even for an empty
  input. `hiddenAggs` models the aggregates that `src/logical/binding/grouping.rs` adds: extra aggregates
  computed only for `HAVING` and stripped before `ORDER BY`/`LIMIT`. -/
  | agg (keys : List String) (aggs : List (String × AggCall)) (where_ : Option Cond)
      (order : List (String × Dir)) (limit : Option Nat) (offset : Option Nat := none)
      (having : Option Cond := none) (hiddenAggs : List (String × AggCall) := [])
      (postProj : Option (List (String × Expr)) := none)
  /-- `SELECT * FROM it [WHERE p] [ORDER BY …] [LIMIT n] [OFFSET m]` over rows whose field set
  varies per row (`cols` lists the schema's candidate field names; absent fields evaluate to
  `Value.missing` and are omitted from JSON objects). -/
  | star (cols : List String) (where_ : Option Cond)
      (order : List (String × Dir)) (limit : Option Nat) (offset : Option Nat := none)
  deriving Inhabited

/-- A result: column names and rows. -/
structure Result where
  columns : List String
  rows : List (List Value)

/-- Whether a row passes an optional WHERE clause. -/
def passesWhere (r : Row) : Option Cond → Except EvalError Bool
  | none => .ok true
  | some c => (whereTruth r c).map Truth.passes

/-- Evaluate a projection list. -/
def project (r : Row) (proj : List (String × Expr)) : Except EvalError (List Value) :=
  proj.mapM fun (_, e) => evalExpr r e

/-- Row-at-a-time scan with an optional output budget: stops reading input once `limit`
outputs exist (the demand-driven LIMIT of the scan/filter/project pipelines). -/
def scanRows (proj : List (String × Expr)) (w : Option Cond) :
    Option Nat → List Row → Except EvalError (List (List Value))
  | some 0, _ => .ok []
  | _, [] => .ok []
  | lim, r :: rs =>
    match passesWhere r w with
    | .error e => .error e
    | .ok false => scanRows proj w lim rs
    | .ok true =>
      match project r proj with
      | .error e => .error e
      | .ok vs =>
        match scanRows proj w (lim.map (· - 1)) rs with
        | .error e => .error e
        | .ok out => .ok (vs :: out)

/-- Tuple equality of `DistinctStream` (`Value` `Eq`/`Hash`). -/
def rowKey (vs : List Value) : List GKey := vs.map gkey

/-- Keep the first occurrence of every distinct row. -/
def dedup (rows : List (List Value)) : List (List Value) :=
  (rows.foldl (fun (acc : List (List Value) × List (List GKey)) vs =>
    if acc.2.contains (rowKey vs) then acc else (acc.1 ++ [vs], acc.2 ++ [rowKey vs])) ([], [])).1

/-- ORDER BY over output columns: stable sort under `sortCmpDir`. -/
def orderRows (cols : List String) (order : List (String × Dir)) (rows : List (List Value)) :
    List (List Value) :=
  let idx := fun (c : String) => cols.findIdx (· == c)
  let keys : List (List Value → Value) := order.map fun (c, _) => fun vs => vs.getD (idx c) .null
  let dirs : List Dir := order.map (·.2)
  directSortDir keys dirs rows

/-- ORDER BY over key positions: stable sort under `sortCmpDir` of the values at `pos`
(a position past the row reads NULL). -/
def orderRowsAt (pos : List Nat) (dirs : List Dir) (rows : List (List Value)) :
    List (List Value) :=
  directSortDir (pos.map fun i (vs : List Value) => vs.getD i .null) dirs rows

/-- Whether a projection item passes the input column `c` through unchanged (`c AS w`). -/
def selectsCol (c : String) (item : String × Expr) : Bool :=
  match item.2 with
  | .col n => n == c
  | _ => false

/-- The output position an ORDER BY key of a scan reads (`Projection::read` in
`src/logical/binding/projection.rs`): the output
column of that name, or else an output column that selects the input column of that name
(`SELECT v AS w … ORDER BY v`); `none` for an input column outside the SELECT list. -/
def orderSlot (proj : List (String × Expr)) (c : String) : Option Nat :=
  if (proj.map (·.1)).contains c then some ((proj.map (·.1)).findIdx (· == c))
  else if proj.any (selectsCol c) then some (proj.findIdx (selectsCol c))
  else none

/-- The hidden columns of a sorted scan: the input column of every ORDER BY key, projected after
the SELECT list. A key with an output slot does not read its hidden column (Rust projects only
the other keys, once each). -/
def orderHidden (order : List (String × Dir)) : List (String × Expr) :=
  order.map fun (c, _) => (c, Expr.col c)

/-- The position each ORDER BY key reads in a row projected by `proj ++ orderHidden order`. -/
def orderPositions (proj : List (String × Expr)) (order : List (String × Dir)) : List Nat :=
  order.zipIdx.map fun ((c, _), j) => (orderSlot proj c).getD (proj.length + j)

/-- ORDER BY of a SELECT DISTINCT scan: keys read output slots only (Rust rejects any other key,
`ParseError::OrderByNotInDistinct`, so a key without a slot reads NULL here and is never run). -/
def orderDistinct (proj : List (String × Expr)) (order : List (String × Dir))
    (rows : List (List Value)) : List (List Value) :=
  orderRowsAt (order.map fun (c, _) => (orderSlot proj c).getD proj.length) (order.map (·.2)) rows

/-- Sort rows projected by `proj ++ orderHidden order`, then drop the hidden columns. -/
def orderScan (proj : List (String × Expr)) (order : List (String × Dir))
    (rows : List (List Value)) : List (List Value) :=
  (orderRowsAt (orderPositions proj order) (order.map (·.2)) rows).map (·.take proj.length)

/-- `drop` for an optional OFFSET followed by `take` for an optional LIMIT. -/
def applyOffsetLimit (off lim : Option Nat) (rows : List (List Value)) : List (List Value) :=
  let rows := match off with
    | none => rows
    | some m => rows.drop m
  match lim with
  | none => rows
  | some n => rows.take n

/-- `take` for an optional LIMIT. -/
def applyLimit (lim : Option Nat) (rows : List (List Value)) : List (List Value) :=
  applyOffsetLimit none lim rows

/-- The aggregate kind and argument expression of a call. -/
def AggCall.kind : AggCall → AggKind
  | .countStar => .countStar
  | .count _ => .count
  | .sum _ => .sum
  | .avg _ => .avg
  | .min _ => .min
  | .max _ => .max
  | .first _ => .first
  | .last _ => .last
  | .countDistinct _ => .countDistinct
  | .sumDistinct _ => .sumDistinct
  | .avgDistinct _ => .avgDistinct

def AggCall.arg : AggCall → Expr
  | .countStar => .lit (.bool true)
  | .count e | .sum e | .avg e | .min e | .max e | .first e | .last e
  | .countDistinct e | .sumDistinct e | .avgDistinct e => e

/-- `AccumulatorState::finalize`: integer-only `SUM` (and `SUM(DISTINCT)`) checks `i64` range at
finalization; mixed/float `SUM` and `AVG` round the exact `ExactSum` total to IEEE-754 binary64
round-to-nearest-even (`ExactSum.toF64Bits`); counts check `i64` range. -/
def finalize : Acc ExactSum → Except EvalError Value
  | .countStar n | .count n =>
    if inI64 n then .ok (.int n) else .error .numericOverflow
  | .sum .empty => .ok .null
  | .sum (.intOnly s) =>
    if inI64 s then .ok (.int s) else .error .numericOverflow
  | .sum (.float s) => .ok (.float s.toF64Bits)
  | .avg _ 0 => .ok .null
  | .avg s n =>
    if inI64 n then .ok (.float (Float.ofBits s.toF64Bits / n.toFloat).toBits)
    else .error .numericOverflow
  | .min st | .max st => .ok (st.finalize.getD .null)
  | .first v | .last v => .ok (v.getD .null)
  | .countDistinct seen =>
    if inI64 seen.length then .ok (.int seen.length) else .error .numericOverflow
  | .sumDistinct seen =>
    let st := seen.foldl (fun (acc : SumState ExactSum) (_, v) =>
      match v with
      | .int i => SumState.addInt exactSumOps acc i
      | .float b => SumState.addF64 exactSumOps acc b
      | _ => acc) .empty
    match st with
    | .empty => .ok .null
    | .intOnly s => if inI64 s then .ok (.int s) else .error .numericOverflow
    | .float s => .ok (.float s.toF64Bits)
  | .avgDistinct seen =>
    if seen.isEmpty then .ok .null
    else
      let total := seen.foldl (fun (acc : ExactSum) (_, v) =>
        match v with
        | .int i => exactSumOps.add acc (exactSumOps.ofInt i)
        | .float b => exactSumOps.add acc (exactSumOps.ofF64 b)
        | _ => acc) exactSumOps.zero
      if inI64 seen.length then .ok (.float (Float.ofBits total.toF64Bits / seen.length.toFloat).toBits)
      else .error .numericOverflow

/-- Grouped (or global) aggregation over the rows that pass WHERE. -/
def aggregate (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (rows : List Row) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group ExactSum) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
  let groups ← rows.foldlM (init := init) fun gs r => do
    if !(← passesWhere r w) then return gs
    let kvals := keys.map fun k => coerceMissingToNull (r.get k)
    let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
    Group.insertRow exactSumOps kinds gs (kvals, args)
  groups.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

/-- Filter finalized group rows by an optional `HAVING` predicate, preserving exact
first-failing-group error precedence. -/
def filterHaving (cols : List String) (hav : Option Cond)
    (rows : List (List Value)) : Except EvalError (List (List Value)) :=
  match hav with
  | none => .ok rows
  | some c =>
    rows.foldlM (init := []) fun acc vs => do
      if ← passesWhere (cols.zip vs) (some c) then return acc ++ [vs] else return acc

/-- Apply optional compound post-projection, `HAVING`, hidden-column stripping, `ORDER BY`,
and `OFFSET`/`LIMIT` to finalized group rows. -/
def finishAggRows (allCols visibleCols : List String) (postProj : Option (List (String × Expr)))
    (hav : Option Cond) (hidEmpty : Bool) (order : List (String × Dir))
    (lim off : Option Nat) (rows : List (List Value)) : Except EvalError Result := do
  match postProj with
  | none =>
    let out ← filterHaving allCols hav rows
    let out := if hidEmpty then out else out.map (·.take visibleCols.length)
    let out := if order.isEmpty then out else orderRows visibleCols order out
    return ⟨visibleCols, applyOffsetLimit off lim out⟩
  | some items =>
    let postCols := items.map (·.1)
    let combinedCols := postCols ++ allCols
    let postRows ← rows.mapM fun rawRow => do
      let env := allCols.zip rawRow
      let postVals ← project env items
      return postVals ++ rawRow
    let filtered ← filterHaving combinedCols hav postRows
    let visible := filtered.map (·.take postCols.length)
    let out := if order.isEmpty then visible else orderRows postCols order visible
    return ⟨postCols, applyOffsetLimit off lim out⟩

/-- The output columns of a query. -/
def Query.columns : Query → List String
  | .scan _ proj _ _ _ _ => proj.map (·.1)
  | .agg keys aggs _ _ _ _ _ _ none => keys ++ aggs.map (·.1)
  | .agg _ _ _ _ _ _ _ _ (some items) => items.map (·.1)
  | .star cols _ _ _ _ => cols

/-- The LIMIT of a query. -/
def Query.limit : Query → Option Nat
  | .scan _ _ _ _ lim _ | .agg _ _ _ _ lim _ _ _ _ | .star _ _ _ lim _ => lim

/-- Run a query whose LIMIT is not 0. -/
def runQueryRows (rows : List Row) : Query → Except EvalError Result
  | .scan distinct proj w order lim off => do
    let cols := proj.map (·.1)
    if !distinct && !order.isEmpty then
      -- Keys outside the SELECT list read hidden input columns (`runQuery_orderInput`).
      let out ← scanRows (proj ++ orderHidden order) w none rows
      return ⟨cols, applyOffsetLimit off lim (orderScan proj order out)⟩
    else
      -- demand-driven LIMIT+OFFSET only when nothing after the scan needs the whole input
      let budget := if !distinct then lim.map (fun k => off.getD 0 + k) else none
      let out ← scanRows proj w budget rows
      let out := if distinct then dedup out else out
      let out := if order.isEmpty then out else orderDistinct proj order out
      return ⟨cols, applyOffsetLimit off lim out⟩
  | .agg keys aggs w order lim off hav hid postProj => do
    let visibleCols := keys ++ aggs.map (·.1)
    let allAggs := aggs ++ hid
    let allCols := keys ++ allAggs.map (·.1)
    let out ← aggregate keys allAggs w rows
    finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out
  | .star cols w order lim off => do
    let proj := cols.map fun c => (c, Expr.col c)
    let streaming := order.isEmpty
    let budget := if streaming then lim.map (fun k => off.getD 0 + k) else none
    let out ← scanRows proj w budget rows
    let out := if order.isEmpty then out else orderRows cols order out
    return ⟨cols, applyOffsetLimit off lim out⟩

/-- Run a query on a table. `LIMIT 0` (with any OFFSET) needs no input row, so nothing is
evaluated (every pipeline returns before reading the input). -/
def runQuery (rows : List Row) (q : Query) : Except EvalError Result :=
  if q.limit == some 0 then .ok ⟨q.columns, []⟩ else runQueryRows rows q

/-- Chunked parallel aggregation matching `MorselAggregateStream`: build one partial group
state per shard in task order, merge partial states in task order with `Group.merge`, then
finalize. With `exactSumOps` (`exactSumOps_lawful`), `Group.groupAcc_chunks` proves this
equals `aggregate` bit-for-bit for ALL aggregates including float `SUM`/`AVG`. -/
def aggregateChunked (keys : List String) (aggs : List (String × AggCall)) (w : Option Cond)
    (chunks : List (List Row)) : Except EvalError (List (List Value)) := do
  let kinds := aggs.map (·.2.kind)
  let init : List (Group ExactSum) :=
    if keys.isEmpty then [⟨[], [], kinds.map (Acc.init exactSumOps)⟩] else []
  let states ← chunks.mapM fun chunk =>
    chunk.foldlM (init := init) fun gs r => do
      if !(← passesWhere r w) then return gs
      let kvals := keys.map fun k => coerceMissingToNull (r.get k)
      let args ← aggs.mapM fun (_, a) => evalExpr r a.arg
      Group.insertRow exactSumOps kinds gs (kvals, args)
  let merged := match states with
    | [] => init
    | s :: rest => rest.foldl (Group.mergeGroups exactSumOps) s
  merged.mapM fun g => do
    let vals ← g.accs.mapM finalize
    return g.rep ++ vals

/-- Run a query over an explicit shard partition (used by `logq-model` to check the parallel
multi-shard pipeline bit-for-bit even on non-associative IEEE-754 float `SUM`/`AVG`). -/
def runQueryChunked (chunks : List (List Row)) (q : Query) : Except EvalError Result :=
  if q.limit == some 0 then .ok ⟨q.columns, []⟩
  else match q with
  | .scan .. | .star .. => runQueryRows chunks.flatten q
  | .agg keys aggs w order lim off hav hid postProj => do
    let visibleCols := keys ++ aggs.map (·.1)
    let allAggs := aggs ++ hid
    let allCols := keys ++ allAggs.map (·.1)
    let out ← aggregateChunked keys allAggs w chunks
    finishAggRows allCols visibleCols postProj hav hid.isEmpty order lim off out

/-- `LIMIT 0` never fails and returns no rows, whatever the input. -/
theorem runQuery_limit_zero (rows : List Row) (q : Query) (h : q.limit = some 0) :
    runQuery rows q = .ok ⟨q.columns, []⟩ := by
  simp [runQuery, h]

/-! ## LIMIT is demand-driven -/

/-- A scan with LIMIT `n` depends only on the shortest prefix of the input that yields `n`
output rows: whatever follows — including rows whose evaluation would fail — is never
evaluated. -/
theorem scanRows_prefix (proj : List (String × Expr)) (w : Option Cond) (n : Nat)
    (xs ys : List Row) (out : List (List Value))
    (h : scanRows proj w (some n) xs = .ok out) (hlen : out.length = n) :
    scanRows proj w (some n) (xs ++ ys) = .ok out := by
  induction xs generalizing n out with
  | nil =>
    cases n with
    | zero =>
      have h0 : ∀ l, scanRows proj w (some 0) l = .ok [] := fun l => by cases l <;> rfl
      rw [h0] at h; cases h; exact h0 _
    | succ n =>
      have h1 : scanRows proj w (some (n + 1)) [] = .ok [] := rfl
      rw [h1] at h; cases h; simp at hlen
  | cons x xs ih =>
    cases n with
    | zero =>
      have h0 : ∀ l, scanRows proj w (some 0) l = .ok [] := fun l => by cases l <;> rfl
      rw [h0] at h ⊢; exact h
    | succ n =>
      simp only [scanRows, List.cons_append] at h ⊢
      revert h
      split
      · intro h; exact h
      · intro h; exact ih (n + 1) out h hlen
      · split
        · intro h; exact h
        · rename_i vs _
          split
          · intro h; cases h
          · rename_i rest hrest
            intro h
            cases h
            simp only [List.length_cons, Nat.add_right_cancel_iff] at hlen
            simp only [Option.map_some, Nat.add_sub_cancel] at hrest ⊢
            rw [ih n rest hrest hlen]

/-- A streaming scan with `LIMIT k OFFSET m` stops after `m + k` passing rows and never evaluates
any later row. -/
theorem scanRows_offset_prefix (proj : List (String × Expr)) (w : Option Cond) (m k : Nat)
    (xs ys : List Row) (out : List (List Value))
    (h : scanRows proj w (some (m + k)) xs = .ok out) (hlen : out.length = m + k) :
    (scanRows proj w (some (m + k)) (xs ++ ys)).map (applyOffsetLimit (some m) (some k)) =
      .ok (applyOffsetLimit (some m) (some k) out) := by
  rw [scanRows_prefix proj w (m + k) xs ys out h hlen]
  rfl

/-! ## ORDER BY keys outside the SELECT list -/

/-- The passing rows of a scan, each with its projection. -/
def scanPairs (proj : List (String × Expr)) (w : Option Cond) :
    List Row → Except EvalError (List (List Value × Row))
  | [] => .ok []
  | r :: rs =>
    match passesWhere r w with
    | .error e => .error e
    | .ok false => scanPairs proj w rs
    | .ok true =>
      match project r proj with
      | .error e => .error e
      | .ok vs =>
        match scanPairs proj w rs with
        | .error e => .error e
        | .ok out => .ok ((vs, r) :: out)

/-- An ORDER BY key of a scan as SQL scopes it: the output column of that name when the SELECT
list has one, or else the input column (`SELECT id FROM t ORDER BY v`). -/
def orderKeySpec (proj : List (String × Expr)) (c : String) (p : List Value × Row) : Value :=
  if (proj.map (·.1)).contains c then p.1.getD ((proj.map (·.1)).findIdx (· == c)) .null
  else p.2.get c

/-- SQL's ORDER BY of a scan without DISTINCT: sort the passing rows stably by their keys, read
from each row's projection or input, and keep the projections. -/
def orderSpec (proj : List (String × Expr)) (order : List (String × Dir))
    (pairs : List (List Value × Row)) : List (List Value) :=
  (directSortDir (order.map fun (c, _) => orderKeySpec proj c) (order.map (·.2))
    pairs).map (·.1)

private theorem project_ok (r : Row) : ∀ (proj : List (String × Expr)) (vs : List Value),
    project r proj = .ok vs → vs.length = proj.length ∧
      ∀ (i : Nat) (h : i < proj.length), evalExpr r proj[i].2 = .ok (vs.getD i .null)
  | [], vs, h => by
    have : vs = [] := by simpa [project, List.mapM_nil, pure, Except.pure] using h.symm
    subst this; simp
  | (n, e) :: xs, vs, h => by
    simp only [project, List.mapM_cons] at h
    cases he : evalExpr r e with
    | error err => rw [he] at h; simp [bind, Except.bind] at h
    | ok v =>
      rw [he] at h
      cases hxs : xs.mapM (fun (x : String × Expr) => match x with | (_, e) => evalExpr r e) with
      | error err => rw [hxs] at h; simp [bind, Except.bind] at h
      | ok vs0 =>
        rw [hxs] at h
        have hvs : vs = v :: vs0 := by simpa [bind, Except.bind, pure, Except.pure] using h.symm
        subst hvs
        obtain ⟨hlen, hget⟩ := project_ok r xs vs0 hxs
        refine ⟨by simp [hlen], ?_⟩
        intro i hi
        cases i with
        | zero => simpa using he
        | succ i => simpa using hget i (by simpa using hi)

private theorem project_hidden (r : Row) (order : List (String × Dir)) :
    project r (orderHidden order) = .ok (order.map fun (c, _) => r.get c) := by
  induction order with
  | nil => rfl
  | cons x xs ih =>
    obtain ⟨c, d⟩ := x
    simp only [project, orderHidden, List.map_cons, List.mapM_cons] at ih ⊢
    rw [ih]
    rfl

private theorem project_append_hidden (r : Row) (proj : List (String × Expr))
    (order : List (String × Dir)) :
    project r (proj ++ orderHidden order) =
      (project r proj).map (· ++ order.map fun (c, _) => r.get c) := by
  have h := project_hidden r order
  simp only [project] at h ⊢
  rw [List.mapM_append, h]
  cases project r proj <;> rfl

/-- The row a scan projects by `proj ++ orderHidden order`, from a row's projection and input. -/
def orderExt (order : List (String × Dir)) (p : List Value × Row) : List Value :=
  p.1 ++ order.map fun (c, _) => p.2.get c

private theorem scanRows_hidden (proj : List (String × Expr)) (w : Option Cond)
    (order : List (String × Dir)) : ∀ rows : List Row,
    scanRows (proj ++ orderHidden order) w none rows =
      (scanPairs proj w rows).map (List.map (orderExt order))
  | [] => rfl
  | r :: rs => by
    simp only [scanRows, scanPairs, Option.map_none]
    cases hw : passesWhere r w with
    | error e => rfl
    | ok b =>
      cases b with
      | false => simp only; exact scanRows_hidden proj w order rs
      | true =>
        simp only
        rw [project_append_hidden]
        cases hp : project r proj with
        | error e => rfl
        | ok vs =>
          simp only [Except.map]
          rw [scanRows_hidden proj w order rs]
          cases scanPairs proj w rs <;> rfl

private theorem scanPairs_project (proj : List (String × Expr)) (w : Option Cond) :
    ∀ (rows : List Row) (pairs : List (List Value × Row)), scanPairs proj w rows = .ok pairs →
      ∀ p ∈ pairs, project p.2 proj = .ok p.1
  | [], pairs, h => by
    have : pairs = [] := by simpa [scanPairs] using h.symm
    subst this; simp
  | r :: rs, pairs, h => by
    simp only [scanPairs] at h
    revert h
    cases hw : passesWhere r w with
    | error e => intro h; cases h
    | ok b =>
      cases b with
      | false => exact scanPairs_project proj w rs pairs
      | true =>
        cases hp : project r proj with
        | error e => intro h; cases h
        | ok vs =>
          cases hrs : scanPairs proj w rs with
          | error e => intro h; cases h
          | ok out =>
            intro h
            cases h
            intro p hp'
            rcases List.mem_cons.mp hp' with rfl | hmem
            · exact hp
            · exact scanPairs_project proj w rs out hrs p hmem

private theorem selectsCol_eq {c : String} {item : String × Expr} (h : selectsCol c item = true) :
    item.2 = .col c := by
  obtain ⟨n, e⟩ := item
  cases e <;> simp_all [selectsCol]

/-- Each ORDER BY key reads, in the row projected with hidden columns, the value SQL sorts by. -/
private theorem orderExt_key (proj : List (String × Expr)) (order : List (String × Dir))
    (p : List Value × Row) (hp : project p.2 proj = .ok p.1)
    (c : String) (d : Dir) (j : Nat) (hj : ((c, d), j) ∈ order.zipIdx) :
    (orderExt order p).getD ((orderSlot proj c).getD (proj.length + j)) .null =
      orderKeySpec proj c p := by
  obtain ⟨hlen, hget⟩ := project_ok p.2 proj p.1 hp
  obtain ⟨hjlt, hcd⟩ := List.mem_zipIdx' hj
  simp only [orderExt, orderSlot, orderKeySpec, List.getD_eq_getElem?_getD]
  by_cases hc : (proj.map (·.1)).contains c
  · have hlt : (proj.map (·.1)).findIdx (· == c) < p.1.length := by
      have := List.findIdx_lt_length_of_exists (p := (· == c)) (xs := proj.map (·.1))
        ⟨c, by simpa using hc, by simp⟩
      simpa [hlen] using this
    simp only [hc, ite_true, Option.getD_some]
    rw [List.getElem?_append_left hlt]
  · have hc' : (proj.map (·.1)).contains c = false := by simpa using hc
    simp only [hc', Bool.false_eq_true, ite_false]
    by_cases hs : proj.any (selectsCol c)
    · have hlt : proj.findIdx (selectsCol c) < proj.length :=
        List.findIdx_lt_length_of_exists (by simpa using hs)
      have hcol := selectsCol_eq (List.findIdx_getElem (w := hlt))
      have hv := hget _ hlt
      rw [hcol] at hv
      simp only [evalExpr, Except.ok.injEq] at hv
      simp only [hs, ite_true, Option.getD_some]
      rw [List.getElem?_append_left (by omega), hv, List.getD_eq_getElem?_getD]
    · have hs' : proj.any (selectsCol c) = false := by simpa using hs
      simp only [hs', Bool.false_eq_true, ite_false, Option.getD_none]
      rw [List.getElem?_append_right (by omega), hlen, Nat.add_sub_cancel_left, List.getElem?_map,
        List.getElem?_eq_getElem hjlt, ← hcd]
      rfl

/-- `compare_records` reads records only through its keys: keys that agree on two records
compare them alike. -/
private theorem compareRecords_congr {κ α γ : Type}
    (g : κ → α → Value) (g' : κ → γ → Value) (f : γ → α) (a b : γ) :
    ∀ (ks : List κ) (dirs : List Dir), (∀ k ∈ ks, g k (f a) = g' k a ∧ g k (f b) = g' k b) →
      compareRecordsDir (ks.map g) dirs (f a) (f b) =
        compareRecordsDir (ks.map g') dirs a b
  | [], _, _ => rfl
  | k :: ks, dirs, h => by
    obtain ⟨ha, hb⟩ := h k List.mem_cons_self
    have ih := compareRecords_congr g g' f a b ks dirs.tail
      (fun k hk => h k (List.mem_cons_of_mem _ hk))
    simp only [compareRecordsDir, List.map_cons] at ih ⊢
    rw [ha, hb, ih]

/-- Sorting the rows projected with hidden columns and dropping them is SQL's ORDER BY. -/
private theorem orderScan_ext (proj : List (String × Expr)) (order : List (String × Dir))
    (pairs : List (List Value × Row)) (hp : ∀ p ∈ pairs, project p.2 proj = .ok p.1) :
    orderScan proj order (pairs.map (orderExt order)) = orderSpec proj order pairs := by
  let ks := order.zipIdx
  let g : (String × Dir) × Nat → List Value → Value := fun x vs =>
    vs.getD ((orderSlot proj x.1.1).getD (proj.length + x.2)) .null
  let g' : (String × Dir) × Nat → List Value × Row → Value := fun x p => orderKeySpec proj x.1.1 p
  have himpl : ((orderPositions proj order).map fun i (vs : List Value) => vs.getD i .null) =
      ks.map g := by
    simp only [orderPositions, List.map_map]
    rfl
  have hspec : (order.map fun (c, _) => orderKeySpec proj c) = ks.map g' := by
    have h := congrArg (List.map fun (x : String × Dir) => orderKeySpec proj x.1)
      (List.zipIdx_map_fst 0 order)
    simp only [List.map_map] at h
    rw [← h]
    rfl
  have hagree : ∀ a ∈ pairs, ∀ b ∈ pairs,
      (compareRecordsDir (ks.map g') (order.map (·.2)) a b != .gt) =
        (compareRecordsDir (ks.map g) (order.map (·.2)) (orderExt order a)
          (orderExt order b) != .gt) := by
    intro a ha b hb
    rw [compareRecords_congr g g' (orderExt order) a b ks (order.map (·.2))]
    intro x hx
    obtain ⟨⟨c, d⟩, j⟩ := x
    exact ⟨orderExt_key proj order a (hp a ha) c d j hx, orderExt_key proj order b (hp b hb) c d j hx⟩
  show ((pairs.map (orderExt order)).mergeSort fun a b =>
        compareRecordsDir ((orderPositions proj order).map fun i (vs : List Value) =>
          vs.getD i .null) (order.map (·.2)) a b != .gt).map (·.take proj.length) =
      (pairs.mergeSort fun a b =>
        compareRecordsDir (order.map fun (c, _) => orderKeySpec proj c)
          (order.map (·.2)) a b != .gt).map (·.1)
  rw [himpl, hspec, ← List.map_mergeSort hagree, List.map_map]
  apply List.map_congr_left
  intro p hmem
  have hmem' : p ∈ pairs := (List.mergeSort_perm pairs _).mem_iff.mp hmem
  obtain ⟨hlen, _⟩ := project_ok p.2 proj p.1 (hp p hmem')
  simp only [Function.comp_apply, orderExt]
  rw [List.take_append_of_le_length (by omega), ← hlen, List.take_length]

/-- **ORDER BY keys outside the SELECT list are SQL's (`src/logical/parser/post_select.rs`).** A scan
without DISTINCT whose ORDER BY names input columns that the SELECT list does not output under
that name (`SELECT id FROM t ORDER BY v`, `SELECT v AS w … ORDER BY v`) projects those columns
after the SELECT list, sorts by them and drops them. The result is SQL's ORDER BY: the passing
rows sorted stably by keys read from the output column of that name or else from the input row,
and the scan's error when a row fails. -/
theorem runQuery_orderInput (rows : List Row) (proj : List (String × Expr)) (w : Option Cond)
    (order : List (String × Dir)) (lim off : Option Nat) (hlim : lim ≠ some 0)
    (horder : order ≠ []) :
    runQuery rows (.scan false proj w order lim off) =
      (scanPairs proj w rows).map fun pairs =>
        ⟨proj.map (·.1), applyOffsetLimit off lim (orderSpec proj order pairs)⟩ := by
  have hlim' : (lim == some 0) = false := by
    cases lim with
    | none => rfl
    | some n => simpa using hlim
  have horder' : order.isEmpty = false := List.isEmpty_eq_false_iff.mpr horder
  simp only [runQuery, Query.limit, hlim', Bool.false_eq_true, ite_false, runQueryRows,
    Bool.not_false, horder', Bool.not_false, Bool.and_self, ite_true]
  rw [scanRows_hidden]
  cases hs : scanPairs proj w rows with
  | error e => rfl
  | ok pairs =>
    show Except.ok _ = Except.ok _
    rw [orderScan_ext proj order pairs (scanPairs_project proj w rows pairs hs)]

/-! ## `HAVING` hidden-aggregate rewrite and pushdown counterexamples -/

/-- Direct semantics of `HAVING` with hidden aggregates: for each group's `(visible, hidden)`
values, evaluate `hav` against `visibleCols.zip vis ++ hiddenCols.zip hid` and keep only `vis`. -/
def filterHavingPairs (visibleCols hiddenCols : List String) (hav : Option Cond)
    (pairs : List (List Value × List Value)) : Except EvalError (List (List Value)) :=
  match hav with
  | none => .ok (pairs.map Prod.fst)
  | some c =>
    pairs.foldlM (init := []) fun acc (vis, hid) => do
      if ← passesWhere (visibleCols.zip vis ++ hiddenCols.zip hid) (some c)
      then return acc ++ [vis] else return acc

private theorem foldlM_filterHaving_strip (visibleCols hiddenCols : List String) (c : Cond)
    (pairs : List (List Value × List Value)) (acc : List (List Value))
    (hlen : ∀ p ∈ pairs, p.1.length = visibleCols.length) :
    ((pairs.map fun (p : List Value × List Value) => p.1 ++ p.2).foldlM (init := acc) fun a vs => do
        if ← passesWhere ((visibleCols ++ hiddenCols).zip vs) (some c)
        then return a ++ [vs] else return a).map
        (List.map (List.take visibleCols.length)) =
      pairs.foldlM (init := acc.map (List.take visibleCols.length)) fun a (vis, hid) => do
        if ← passesWhere (visibleCols.zip vis ++ hiddenCols.zip hid) (some c)
        then return a ++ [vis] else return a := by
  induction pairs generalizing acc with
  | nil => rfl
  | cons p ps ih =>
    have hp : p.1.length = visibleCols.length := hlen p (by simp)
    have hps : ∀ q ∈ ps, q.1.length = visibleCols.length := fun q hq => hlen q (by simp [hq])
    have hzip : (visibleCols ++ hiddenCols).zip (p.1 ++ p.2) =
        visibleCols.zip p.1 ++ hiddenCols.zip p.2 :=
      List.zip_append (by omega)
    have htake : (p.1 ++ p.2).take visibleCols.length = p.1 := by
      rw [List.take_append_of_le_length (by omega), ← hp, List.take_length]
    simp only [List.map_cons, List.foldlM_cons]
    rw [hzip]
    cases hw : passesWhere (visibleCols.zip p.1 ++ hiddenCols.zip p.2) (some c) with
    | error e => rfl
    | ok b =>
      cases b with
      | false =>
        simpa [Bind.bind, Except.bind, Pure.pure, Except.pure] using ih acc hps
      | true =>
        have hmap : (acc ++ [p.1 ++ p.2]).map (List.take visibleCols.length) =
            acc.map (List.take visibleCols.length) ++ [p.1] := by
          simp [htake]
        simpa [Bind.bind, Except.bind, Pure.pure, Except.pure, hmap] using
          ih (acc ++ [p.1 ++ p.2]) hps

/-- Every count accumulator (`COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`), when it finalizes
without `i64` cardinality overflow, produces an integer value (`Value.int`). Combined with
`compareRel_int_numeric_ok`, comparisons like `COUNT(*) > 10` in `HAVING` are statically
error-free, enabling `push_having_below_groupby` to push group-key conjuncts below `GROUP BY`. -/
theorem finalize_count_isInt (a : Acc ExactSum) (v : Value)
    (hkind : (∃ n, a = .countStar n) ∨ (∃ n, a = .count n) ∨ (∃ seen, a = .countDistinct seen))
    (hfin : finalize a = .ok v) :
    ∃ n : Int, v = .int n := by
  rcases hkind with ⟨n, rfl⟩ | ⟨n, rfl⟩ | ⟨seen, rfl⟩
  · simp only [finalize] at hfin
    split at hfin
    · cases hfin; exact ⟨↑n, rfl⟩
    · cases hfin
  · simp only [finalize] at hfin
    split at hfin
    · cases hfin; exact ⟨↑n, rfl⟩
    · cases hfin
  · simp only [finalize] at hfin
    split at hfin
    · cases hfin; exact ⟨↑seen.length, rfl⟩
    · cases hfin

/-- **Soundness of the hidden aggregates that `src/logical/binding/grouping.rs` adds for HAVING.**
Computing hidden aggregates alongside visible aggregates in `GroupBy`, filtering by `HAVING` over
`visibleCols ++ hiddenCols`, and stripping the trailing hidden columns (`List.take visibleCols.length`)
returns the exact same rows (and exact same first-failing-group error) as evaluating `HAVING`
directly on `(visible, hidden)` pairs and retaining only visible values. -/
theorem having_hiddenAgg_rewrite (visibleCols hiddenCols : List String) (hav : Option Cond)
    (pairs : List (List Value × List Value))
    (hlen : ∀ p ∈ pairs, p.1.length = visibleCols.length) :
    (filterHaving (visibleCols ++ hiddenCols) hav
        (pairs.map fun (p : List Value × List Value) => p.1 ++ p.2)).map
      (List.map (List.take visibleCols.length)) =
    filterHavingPairs visibleCols hiddenCols hav pairs := by
  cases hav with
  | none =>
    simp only [filterHaving, filterHavingPairs, Except.map, List.map_map]
    congr 1
    apply List.map_congr_left
    intro p hp
    have hplen := hlen p hp
    simp only [Function.comp_def]
    rw [List.take_append_of_le_length (by omega), ← hplen, List.take_length]
  | some c =>
    simpa [filterHaving, filterHavingPairs] using
      foldlM_filterHaving_strip visibleCols hiddenCols c pairs [] hlen

/-- **Counterexample: `HAVING` pushdown is unsound for ungrouped aggregates (`keys = []`).**
`SELECT COUNT(*) AS c FROM it HAVING false` produces `[]`, whereas
`SELECT COUNT(*) AS c FROM it WHERE false` produces `[[0]]`. -/
theorem having_pushdown_ungrouped_unsound :
    let qHaving : Query := .agg [] [("c", .countStar)] none [] none none (some (.const false)) []
    let qWhere  : Query := .agg [] [("c", .countStar)] (some (.const false)) [] none none none []
    (runQuery [[]] qHaving).map Result.rows ≠ (runQuery [[]] qWhere).map Result.rows := by
  intro qHaving qWhere h
  have h1 : (runQuery [[]] qHaving).map Result.rows = .ok [] := rfl
  have h2 : (runQuery [[]] qWhere).map Result.rows = .ok [[.int 0]] := rfl
  rw [h1, h2] at h
  cases h

/-- **Counterexample: `HAVING` group-key pushdown is unsound for fallible aggregates (`SUM`).**
On a row `(k = "b", v = "bad")`, `SELECT k, SUM(v) AS s FROM it GROUP BY k HAVING k = 'a'` fails
with `invalidType` when `SUM` steps on `"bad"`, whereas pushing `k = 'a'` into `WHERE` discards the
row before `SUM` sees it and succeeds with `[]`. -/
theorem having_pushdown_sum_error_unsound :
    let pred : Cond := .cmp .eq (.col "k") (.lit (.str "a"))
    let qHaving : Query := .agg ["k"] [("s", .sum (.col "v"))] none [] none none (some pred) []
    let qWhere  : Query := .agg ["k"] [("s", .sum (.col "v"))] (some pred) [] none none none []
    let rows : List Row := [[("k", .str "b"), ("v", .str "bad")]]
    (runQuery rows qHaving).map Result.rows ≠ (runQuery rows qWhere).map Result.rows := by
  intro pred qHaving qWhere rows h
  have h1 : (runQuery rows qHaving).map Result.rows = .error .invalidType := by
    simp [qHaving, rows, runQuery, Query.limit, runQueryRows, aggregate, passesWhere, evalExpr,
      Row.get, Group.insertRow, Group.stepAll, Acc.init, Acc.step, AggCall.kind, AggCall.arg,
      Value.isAbsent, Bind.bind, Except.bind, Pure.pure, Except.pure, Except.map]
  have h2 : (runQuery rows qWhere).map Result.rows = .ok [] := by
    simp [qWhere, pred, rows, runQuery, Query.limit, runQueryRows, aggregate, passesWhere,
      whereTruth, Cond.toForm, Form.fold, constVal, Form.eval, evalCond, evalExpr, Row.get,
      compareRel, eqv, Value.isAbsent, gkey, Truth.passes, finishAggRows, filterHaving,
      applyOffsetLimit, Bind.bind, Except.bind, Pure.pure, Except.pure, Except.map]
  rw [h1, h2] at h
  cases h

/-- **PartiQL §8 (`IS NULL` / `IS NOT NULL`):** `IS NULL` evaluates to `true` for both `NULL` and
`MISSING`, and `IS NOT NULL` evaluates to `false` for both. -/
theorem evalCond_isNull_absent (r : Row) (e : Expr) (neg : Bool) {v : Value}
    (he : evalExpr r e = .ok v) (habs : v.isAbsent = true) :
    evalCond r (.isNull e neg) = .ok (some (!neg)) := by
  simp [evalCond, he, habs]

/-- **Counterexample: pushing `HAVING k IS MISSING` below `GROUP BY` is unsound under PartiQL
§11.1.1.** Because `GROUP BY` coerces `MISSING` group keys to `NULL` before `HAVING`, on a row
with missing `k`, `SELECT k, COUNT(*) AS c FROM it GROUP BY k HAVING k IS MISSING` produces `[]`,
whereas pushing `k IS MISSING` into `WHERE` retains the row before grouping and produces
`[[.null, .int 1]]`. -/
theorem having_pushdown_isMissing_unsound :
    let pred : Cond := .isMissing (.col "k") false
    let qHaving : Query := .agg ["k"] [("c", .countStar)] none [] none none (some pred) []
    let qWhere  : Query := .agg ["k"] [("c", .countStar)] (some pred) [] none none none []
    let rows : List Row := [[]]
    (runQuery rows qHaving).map Result.rows ≠ (runQuery rows qWhere).map Result.rows := by
  intro pred qHaving qWhere rows h
  have h1 : (runQuery rows qHaving).map Result.rows = .ok [] := rfl
  have h2 : (runQuery rows qWhere).map Result.rows = .ok [[.null, .int 1]] := rfl
  rw [h1, h2] at h
  cases h

/-! ## Nested JSON projection pruning (`src/execution/field_analysis.rs` & `json_reader.rs`)

Models nested JSON values (`JsonVal`), field-projection trees (`JsonMask`), and pruned decoding
where skipped fields are still validated in full (`skip_value`) before being discarded. Proves:
* `pruneJson_all_id`: the full mask `.all` is the identity.
* `pruneJson_lookup_eq`: any path covered by `JsonMask` evaluates identically on the pruned and
  unpruned JSON tree.
* `decodePruned_isSome_iff` & `decodePruned_lookup_eq`: validating-then-pruning accepts the exact
  same lines and returns identical values for every covered path as full DOM decoding. -/

/-- A nested JSON value (scalar, object, or array). -/
inductive JsonVal where
  | scalar (v : Value)
  | obj (fields : List (String × JsonVal))
  | arr (items : List JsonVal)
  deriving Inhabited

/-- A nested JSON projection mask (`JsonProjection` / `FieldTree` in `field_analysis.rs`).
`.all` retains the entire subtree; `.sub children` retains only the named fields with their
child masks. -/
inductive JsonMask where
  | all
  | sub (children : List (String × JsonMask))
  deriving Inhabited

mutual
/-- Prune a JSON value according to a projection mask `m`. -/
def pruneJson : JsonMask → JsonVal → JsonVal
  | .all, j => j
  | .sub cs, .obj fs => .obj (pruneFields cs fs)
  | .sub _, other => other

/-- Prune an object's field list according to child masks `cs`. -/
def pruneFields (cs : List (String × JsonMask)) :
    List (String × JsonVal) → List (String × JsonVal)
  | [] => []
  | (k, v) :: rest =>
    match cs.find? (·.1 == k) with
    | some (_, cm) => (k, pruneJson cm v) :: pruneFields cs rest
    | none => pruneFields cs rest
end

/-- Look up a dotted attribute path in a nested JSON value. -/
def lookupPath : List String → JsonVal → Option JsonVal
  | [], j => some j
  | k :: rest, .obj fs =>
    match fs.find? (·.1 == k) with
    | some (_, v) => lookupPath rest v
    | none => none
  | _ :: _, _ => none

/-- Whether a projection mask `m` retains the full value reached along path `p`. -/
def maskCovers : List String → JsonMask → Prop
  | _, .all => True
  | [], .sub _ => False
  | k :: rest, .sub cs => ∃ cm, cs.find? (·.1 == k) = some (k, cm) ∧ maskCovers rest cm

/-- The full mask `.all` preserves every JSON value unchanged. -/
theorem pruneJson_all_id (j : JsonVal) : pruneJson .all j = j := by
  simp [pruneJson]

private theorem find?_pruneFields (cs : List (String × JsonMask)) (fs : List (String × JsonVal))
    (k : String) (cm : JsonMask) (hcs : cs.find? (·.1 == k) = some (k, cm)) :
    (pruneFields cs fs).find? (·.1 == k) =
      (fs.find? (·.1 == k)).map fun (k', v) => (k', pruneJson cm v) := by
  induction fs with
  | nil => rfl
  | cons kv rest ih =>
    rcases kv with ⟨k', v⟩
    by_cases hkk : k' = k
    · subst hkk
      simp only [pruneFields, hcs, List.find?_cons, beq_self_eq_true, Option.map_some]
    · have hbeq : (k' == k) = false := beq_false_of_ne hkk
      simp only [pruneFields, List.find?_cons, hbeq]
      cases cs.find? (·.1 == k') with
      | none => exact ih
      | some entry =>
        simp only [List.find?_cons, hbeq]
        exact ih

/-- **Nested JSON projection pruning preserves every covered path lookup.** -/
theorem pruneJson_lookup_eq (p : List String) (m : JsonMask) (j : JsonVal)
    (hcov : maskCovers p m) :
    lookupPath p (pruneJson m j) = lookupPath p j := by
  induction p generalizing m j with
  | nil =>
    cases m with
    | all => rw [pruneJson_all_id]
    | sub cs => exact False.elim hcov
  | cons k rest ih =>
    cases m with
    | all => rw [pruneJson_all_id]
    | sub cs =>
      rcases hcov with ⟨cm, hcs, hrest⟩
      cases j with
      | scalar v => rfl
      | arr items => rfl
      | obj fs =>
        simp only [pruneJson, lookupPath]
        rw [find?_pruneFields cs fs k cm hcs]
        cases fs.find? (·.1 == k) with
        | none => rfl
        | some kv =>
          simp only [Option.map_some]
          exact ih cm kv.2 hrest

/-- Full validated decode (models `RecordDecoder::new(None)`). -/
def decodeFull (valid : JsonVal → Bool) (j : JsonVal) : Option JsonVal :=
  if valid j then some j else none

/-- Validated pruned decode (models `JsonlBatchScanOperator` validating skipped subtrees with
`skip_value` while only retaining `m`). -/
def decodePruned (valid : JsonVal → Bool) (m : JsonMask) (j : JsonVal) : Option JsonVal :=
  if valid j then some (pruneJson m j) else none

/-- **Validation equivalence**: pruned decoding accepts or rejects the exact same JSON lines as
full decoding. -/
theorem decodePruned_isSome_iff (valid : JsonVal → Bool) (m : JsonMask) (j : JsonVal) :
    (decodePruned valid m j).isSome = (decodeFull valid j).isSome := by
  unfold decodePruned decodeFull
  cases valid j <;> rfl

/-- **End-to-end pruned decode equivalence**: for any path covered by `m`, validated pruned
decoding followed by path lookup equals full decoding followed by path lookup. -/
theorem decodePruned_lookup_eq (valid : JsonVal → Bool) (p : List String) (m : JsonMask)
    (j : JsonVal) (hcov : maskCovers p m) :
    (decodePruned valid m j).bind (lookupPath p) = (decodeFull valid j).bind (lookupPath p) := by
  unfold decodePruned decodeFull
  cases valid j with
  | false => rfl
  | true => exact pruneJson_lookup_eq p m j hcov

/-- Last-key-wins lookup over raw JSON object entries (models duplicate keys). -/
def rawLookupLast (k : String) : List (String × JsonVal) → Option JsonVal
  | [] => none
  | (k', v) :: rest =>
    match rawLookupLast k rest with
    | some v' => some v'
    | none => if k' == k then some v else none

/-- Look up a multi-segment path in a raw JSON value with last-key-wins duplicate-key semantics. -/
def rawLookupPath : List String → JsonVal → Option JsonVal
  | [], j => some j
  | k :: rest, .obj fs => (rawLookupLast k fs).bind (rawLookupPath rest)
  | _ :: _, _ => none

/-- One step of streaming flat-leaf extraction (`CompiledTarget::Nested` in `json_tokenizer.rs` /
`json_reader.rs`): whenever key `k` reappears, the leaf slot resets to `none` (`put_missing`)
before scanning the replacement value along `rest`, leaving `none` if the replacement is a
non-object or omits `rest`. -/
def streamFlatStep (k : String) (rest : List String) (acc : Option JsonVal)
    (kv : String × JsonVal) : Option JsonVal :=
  if kv.1 == k then rawLookupPath rest kv.2 else acc

private theorem foldl_streamFlatStep (k : String) (rest : List String)
    (fs : List (String × JsonVal)) (acc : Option JsonVal) :
    fs.foldl (streamFlatStep k rest) acc =
      match rawLookupLast k fs with
      | some v => rawLookupPath rest v
      | none => acc := by
  induction fs generalizing acc with
  | nil => rfl
  | cons kv tail ih =>
    rcases kv with ⟨k', v⟩
    simp only [List.foldl_cons, rawLookupLast]
    rw [ih]
    cases htail : rawLookupLast k tail with
    | some v' => rfl
    | none =>
      simp only [streamFlatStep]
      cases hEq : (k' == k) <;> rfl

/-- **Flattened static nested JSON leaf extraction equivalence**: streaming a root object's raw
key-value entries directly into a flat leaf slot — resetting the slot to `MISSING` (`none`)
whenever an enclosing key reappears — produces the exact same value as full last-key-wins DOM
decoding followed by nested path lookup (`rawLookupPath`). -/
theorem streamFlat_eq_rawLookupPath (k : String) (rest : List String)
    (fs : List (String × JsonVal)) :
    fs.foldl (streamFlatStep k rest) none = rawLookupPath (k :: rest) (.obj fs) := by
  rw [foldl_streamFlatStep]
  simp only [rawLookupPath]
  cases rawLookupLast k fs <;> rfl

/-- Validated streaming flat-leaf decode: accepts or rejects the exact same JSON lines as
`decodeFull` (validating skipped siblings and non-objects in full) and yields the same leaf value
as full decoding followed by `rawLookupPath`. -/
def decodeFlatLeaf (valid : JsonVal → Bool) (k : String) (rest : List String)
    (fs : List (String × JsonVal)) : Option (Option JsonVal) :=
  if valid (.obj fs) then some (fs.foldl (streamFlatStep k rest) none) else none

theorem decodeFlatLeaf_eq_decodeFull (valid : JsonVal → Bool) (k : String) (rest : List String)
    (fs : List (String × JsonVal)) :
    decodeFlatLeaf valid k rest fs = (decodeFull valid (.obj fs)).map (rawLookupPath (k :: rest)) := by
  unfold decodeFlatLeaf decodeFull
  cases valid (.obj fs) with
  | false => rfl
  | true => exact congrArg some (streamFlat_eq_rawLookupPath k rest fs)

end Logq
