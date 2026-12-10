import Logq.Truth

/-!
# Predicate evaluation: row, conjunct list, constant folding, and bitmaps

logq evaluates a WHERE/HAVING predicate in four ways, and all of them must agree:

1. **Row evaluation** (`Formula::evaluate_impl`, `src/execution/types/expression.rs`, and its bound twin
   `BoundFormula::evaluate`, `src/execution/batch_expression.rs`). Evaluation errors (a type
   mismatch, an invalid cast, an overflow) propagate. AND skips its right operand only when the
   left one is FALSE, OR only when it is TRUE; an UNKNOWN left operand still evaluates — and
   can still fail on — the right one.
2. **The row filter** (`FilterStream`, `src/execution/stream/mod.rs`) flattens an AND tree into a
   list of conjuncts and evaluates them one after another.
3. **Constant folding** (`Formula::fold_constants`), applied by both the row and the batch
   filter before execution.
4. **Batch evaluation** (`evaluate_truth`, `src/execution/batch_predicate.rs`) computes, for a
   whole batch at once, a bitmap of TRUE rows and a bitmap of UNKNOWN rows, and evaluates an
   operand only on the rows on which the row evaluator would evaluate it.

The leaves of a predicate (comparisons, IS NULL, LIKE, IN, …) are kept abstract here: an
*atom* evaluates on a row to an error or a truth value. The value-level semantics of the atoms
is in `Logq.Value`.

## Results

* `filterConj_flattenAnd`: the conjunct filter returns exactly what the row evaluator returns,
  including the error, for every AND tree. This is the specification the row filter was
  changed to meet (see "Findings" in `docs/verification.md`).
* `filterConjOld_hides_error`, `filterConjOld_order_matters`: the previous row filter stopped
  at the first UNKNOWN conjunct and reordered conjuncts by measured cost, so it could skip an
  error that the batch path reported, and whether a query failed depended on timing.
* `eval_fold`: constant folding preserves both successful results and evaluation errors
  identically (`eval_fold_of_ok` and `eval_fold_ok` follow directly); `foldOld_hides_error`
  records the previous folding bug that dropped errors on the left of `AND FALSE` / `OR TRUE`.
* `evalB_spec`: the bitmap evaluator computes, row by row, the encoding of the row evaluator's
  result, and fails exactly when the row evaluator fails on some active row.
-/

namespace Logq

open Truth

/-- The Boolean skeleton of `execution::Formula`. Atoms stand for the leaf predicates. -/
inductive Form (α : Type) where
  | const (b : Bool)
  | atom (a : α)
  | and (l r : Form α)
  | or (l r : Form α)
  | not (f : Form α)
  deriving Repr, Inhabited

namespace Form

variable {α ε : Type}

/-- Row evaluation, `Formula::evaluate_impl` and `BoundFormula::evaluate`: errors propagate,
AND short-circuits only on a FALSE left operand, OR only on a TRUE one. -/
def eval (leaf : α → Except ε Truth) : Form α → Except ε Truth
  | .const b => .ok (some b)
  | .atom a => leaf a
  | .and l r =>
    match l.eval leaf with
    | .error e => .error e
    | .ok (some false) => .ok (some false)
    | .ok x =>
      match r.eval leaf with
      | .error e => .error e
      | .ok y => .ok (and3 x y)
  | .or l r =>
    match l.eval leaf with
    | .error e => .error e
    | .ok (some true) => .ok (some true)
    | .ok x =>
      match r.eval leaf with
      | .error e => .error e
      | .ok y => .ok (or3 x y)
  | .not f =>
    match f.eval leaf with
    | .error e => .error e
    | .ok x => .ok (not3 x)

/-- `Formula::flatten_and`: the conjuncts of an AND tree, left to right. -/
def flattenAnd : Form α → List (Form α)
  | .and l r => flattenAnd l ++ flattenAnd r
  | f => [f]

/-- The row filter (`FilterStream::next`) over a list of conjuncts, as it is now: conjuncts are
evaluated in written order; a FALSE conjunct rejects the row and stops; an UNKNOWN conjunct
rejects the row but evaluation continues, so that a later error is reported exactly as by the
row evaluator; an error propagates. -/
def filterConj (leaf : α → Except ε Truth) : List (Form α) → Except ε Bool
  | [] => .ok true
  | c :: cs =>
    match c.eval leaf with
    | .error e => .error e
    | .ok (some false) => .ok false
    | .ok (some true) => filterConj leaf cs
    | .ok none =>
      match filterConj leaf cs with
      | .error e => .error e
      | .ok _ => .ok false

/-- The row filter before it was fixed: it stopped at the first conjunct that was not TRUE,
so an UNKNOWN conjunct also skipped the remaining ones. (It additionally reordered the
conjuncts every 1024 rows by measured evaluation time; see `filterConjOld_order_matters`.) -/
def filterConjOld (leaf : α → Except ε Truth) : List (Form α) → Except ε Bool
  | [] => .ok true
  | c :: cs =>
    match c.eval leaf with
    | .error e => .error e
    | .ok (some true) => filterConjOld leaf cs
    | .ok _ => .ok false

/-- What the filter does after evaluating one conjunct to `r`, given the rest of the list. -/
def afterConj (r : Except ε Truth) (rest : Except ε Bool) : Except ε Bool :=
  match r with
  | .error e => .error e
  | .ok (some false) => .ok false
  | .ok (some true) => rest
  | .ok none =>
    match rest with
    | .error e => .error e
    | .ok _ => .ok false

theorem filterConj_cons (leaf : α → Except ε Truth) (c : Form α) (cs : List (Form α)) :
    filterConj leaf (c :: cs) = afterConj (c.eval leaf) (filterConj leaf cs) := by
  simp only [filterConj, afterConj]

/-- Flattening a subtree inside a conjunct list does not change the outcome: the subtree
behaves like a single conjunct. -/
theorem filterConj_flattenAnd_append (leaf : α → Except ε Truth) :
    ∀ (f : Form α) (rest : List (Form α)),
      filterConj leaf (flattenAnd f ++ rest) = afterConj (f.eval leaf) (filterConj leaf rest)
  | .and l r, rest => by
    simp only [flattenAnd, List.append_assoc]
    rw [filterConj_flattenAnd_append leaf l, filterConj_flattenAnd_append leaf r]
    simp only [eval, afterConj]
    rcases l.eval leaf with e | x
    · rfl
    · rcases Truth.cases3 x with rfl | rfl | rfl
      · rcases r.eval leaf with e | y
        · rfl
        · rcases Truth.cases3 y with rfl | rfl | rfl <;> simp only [and3] <;>
            rcases filterConj leaf rest with _ | _ <;> rfl
      · rcases r.eval leaf with e | y
        · rfl
        · rcases Truth.cases3 y with rfl | rfl | rfl <;> rfl
      · rfl
  | .const _, rest => by simp [flattenAnd, filterConj_cons]
  | .atom _, rest => by simp [flattenAnd, filterConj_cons]
  | .or _ _, rest => by simp [flattenAnd, filterConj_cons]
  | .not _, rest => by simp [flattenAnd, filterConj_cons]

/-- **The row filter agrees with the row evaluator.** For every AND tree, filtering by its
flattened conjuncts accepts a row exactly when the predicate is TRUE and fails with exactly
the error the row evaluator reports. -/
theorem filterConj_flattenAnd (leaf : α → Except ε Truth) (f : Form α) :
    filterConj leaf (flattenAnd f) = (fun t => passes t) <$> f.eval leaf := by
  have h := filterConj_flattenAnd_append leaf f []
  rw [List.append_nil] at h
  rw [h]
  simp only [filterConj, afterConj]
  rcases f.eval leaf with e | x
  · rfl
  · rcases Truth.cases3 x with rfl | rfl | rfl <;> rfl

/-- The previous row filter could accept a query that the batch path (and the row evaluator)
rejects with an error: `a AND b` where `a` is UNKNOWN and `b` fails on the same row. This is
`select s from it where a > 1 and cast(s as int) > 0` on `{"a": null, "s": "bad"}`, which
failed when read from a file and succeeded when read from stdin. -/
theorem filterConjOld_hides_error :
    let leaf : Bool → Except String Truth := fun a => if a then .ok none else .error "type mismatch"
    filterConjOld leaf (flattenAnd (.and (.atom true) (.atom false))) = .ok false ∧
      (Form.and (.atom true) (.atom false)).eval leaf = .error "type mismatch" := by
  constructor <;> rfl

/-- With the previous filter, the order of the conjuncts decided whether a query failed;
since the order was chosen from measured evaluation times, so was the outcome. -/
theorem filterConjOld_order_matters :
    let leaf : Bool → Except String Truth := fun a => if a then .ok (some false) else .error "e"
    filterConjOld leaf [.atom true, .atom false] = .ok false ∧
      filterConjOld leaf [.atom false, .atom true] = .error "e" := by
  constructor <;> rfl

/-- The fixed filter does not depend on how the conjunction is parenthesised. -/
theorem filterConj_assoc (leaf : α → Except ε Truth) (a b c : Form α) :
    filterConj leaf (flattenAnd (.and (.and a b) c)) = filterConj leaf (flattenAnd (.and a (.and b c))) := by
  simp [flattenAnd, List.append_assoc]

/-! ## Constant folding -/

/-- The AND arm of `Formula::fold_constants`, applied to already folded operands.
`FALSE AND r` short-circuits, and `l AND TRUE` still evaluates `l`; `l AND FALSE` is kept
so errors in `l` are preserved. -/
def mkAnd : Form α → Form α → Form α
  | .const true, r => r
  | l, .const true => l
  | .const false, _ => .const false
  | l, r => .and l r

/-- The OR arm of `Formula::fold_constants`. `TRUE OR r` short-circuits, and `l OR FALSE`
still evaluates `l`; `l OR TRUE` is kept so errors in `l` are preserved. -/
def mkOr : Form α → Form α → Form α
  | .const true, _ => .const true
  | .const false, r => r
  | l, .const false => l
  | l, r => .or l r

/-- The NOT arm of `Formula::fold_constants`. -/
def mkNot : Form α → Form α
  | .const b => .const (!b)
  | f => .not f

/-- `Formula::fold_constants`, with `constVal a = some b` standing for a comparison of two
constants that `evaluate_constant_comparison` decides at plan time. -/
def fold (constVal : α → Option Bool) : Form α → Form α
  | .and l r => mkAnd (fold constVal l) (fold constVal r)
  | .or l r => mkOr (fold constVal l) (fold constVal r)
  | .not f => mkNot (fold constVal f)
  | .atom a =>
    match constVal a with
    | some b => .const b
    | none => .atom a
  | .const b => .const b

/-- The previous AND arm of `Formula::fold_constants`, which also folded `l AND FALSE` to FALSE. -/
def mkAndOld : Form α → Form α → Form α
  | .const true, r => r
  | l, .const true => l
  | .const false, _ => .const false
  | _, .const false => .const false
  | l, r => .and l r

/-- The previous OR arm of `Formula::fold_constants`, which also folded `l OR TRUE` to TRUE. -/
def mkOrOld : Form α → Form α → Form α
  | .const true, _ => .const true
  | _, .const true => .const true
  | .const false, r => r
  | l, .const false => l
  | l, r => .or l r

/-- The previous constant folding before `l AND FALSE` / `l OR TRUE` error preservation. -/
def foldOld (constVal : α → Option Bool) : Form α → Form α
  | .and l r => mkAndOld (foldOld constVal l) (foldOld constVal r)
  | .or l r => mkOrOld (foldOld constVal l) (foldOld constVal r)
  | .not f => mkNot (foldOld constVal f)
  | .atom a =>
    match constVal a with
    | some b => .const b
    | none => .atom a
  | .const b => .const b

/-- An `Except` result that is either the given success or some error. -/
def OkOrError (r : Except ε Truth) (t : Truth) : Prop := r = .ok t ∨ ∃ e, r = .error e

/-- Whether an evaluation failed. -/
def Failed (r : Except ε Truth) : Prop := ∃ e, r = .error e

theorem eval_mkAnd (leaf : α → Except ε Truth) (l r : Form α) :
    (mkAnd l r).eval leaf = (Form.and l r).eval leaf := by
  unfold mkAnd
  split
  · simp only [eval]
    rcases r.eval leaf with e | y
    · rfl
    · simp
  · simp only [eval]
    rcases l.eval leaf with e | x
    · rfl
    · rcases Truth.cases3 x with rfl | rfl | rfl <;> rfl
  · rfl
  · rfl

theorem eval_mkOr (leaf : α → Except ε Truth) (l r : Form α) :
    (mkOr l r).eval leaf = (Form.or l r).eval leaf := by
  unfold mkOr
  split
  · rfl
  · simp only [eval]
    rcases r.eval leaf with e | y
    · rfl
    · simp
  · simp only [eval]
    rcases l.eval leaf with e | x
    · rfl
    · rcases Truth.cases3 x with rfl | rfl | rfl <;> rfl
  · rfl

theorem eval_mkNot (leaf : α → Except ε Truth) (f : Form α) :
    (mkNot f).eval leaf = (Form.not f).eval leaf := by
  unfold mkNot
  split <;> rfl

/-- **Exact error-preserving constant folding.** Folding produces the exact same truth value
or error as evaluating the unfolded formula, on every row. -/
theorem eval_fold (constVal : α → Option Bool) (leaf : α → Except ε Truth)
    (hconst : ∀ a b, constVal a = some b → leaf a = .ok (some b)) :
    ∀ f : Form α, (fold constVal f).eval leaf = f.eval leaf
  | .const _ => rfl
  | .atom a => by
    simp only [fold]
    cases hc : constVal a with
    | none => rfl
    | some b => simp only [eval]; exact (hconst a b hc).symm
  | .not f => by
    simp only [fold]
    rw [eval_mkNot]
    simp only [eval, eval_fold constVal leaf hconst f]
  | .and l r => by
    simp only [fold]
    rw [eval_mkAnd]
    simp only [eval, eval_fold constVal leaf hconst l, eval_fold constVal leaf hconst r]
  | .or l r => by
    simp only [fold]
    rw [eval_mkOr]
    simp only [eval, eval_fold constVal leaf hconst l, eval_fold constVal leaf hconst r]

/-- The folding invariant (immediate corollary of `eval_fold`). -/
theorem fold_invariant (constVal : α → Option Bool) (leaf : α → Except ε Truth)
    (hconst : ∀ a b, constVal a = some b → leaf a = .ok (some b)) (f : Form α) :
    Failed (f.eval leaf) ∨ (fold constVal f).eval leaf = f.eval leaf :=
  Or.inr (eval_fold constVal leaf hconst f)

/-- Folding is sound: whatever the folded predicate returns successfully, the original
returns too. -/
theorem eval_fold_of_ok (constVal : α → Option Bool) (leaf : α → Except ε Truth)
    (hconst : ∀ a b, constVal a = some b → leaf a = .ok (some b)) (f : Form α) (t : Truth)
    (h : (fold constVal f).eval leaf = .ok t) : OkOrError (f.eval leaf) t :=
  Or.inl ((eval_fold constVal leaf hconst f).symm.trans h)

/-- Folding never changes a successful result: if the original predicate evaluates to `t`
on a row, the folded one evaluates to `t` as well. -/
theorem eval_fold_ok (constVal : α → Option Bool) (leaf : α → Except ε Truth)
    (hconst : ∀ a b, constVal a = some b → leaf a = .ok (some b)) (f : Form α) (t : Truth)
    (h : f.eval leaf = .ok t) : (fold constVal f).eval leaf = .ok t :=
  (eval_fold constVal leaf hconst f).trans h

/-- The previous folding of `x AND FALSE` to FALSE dropped the error that evaluating `x`
would raise, diverging from `SELECT (x AND FALSE)` and `LeftJoinStream`. -/
theorem foldOld_hides_error :
    let leaf : Unit → Except String Truth := fun _ => .error "type mismatch"
    (Form.and (.atom ()) (.const false)).eval leaf = .error "type mismatch" ∧
      (foldOld (fun _ => none) (Form.and (.atom ()) (.const false))).eval leaf = .ok (some false) := by
  constructor <;> rfl

/-! ## Batch evaluation over bitmaps

A batch of `n` rows is evaluated at once. Bitmaps are modelled as functions from row indices
to `Bool` (the word-level representation is verified in `Logq.Bitmap`). `PredicateTruth`
holds the TRUE rows and the UNKNOWN rows; every other active row is FALSE. -/

/-- `PredicateTruth` in `src/execution/batch_predicate.rs`. -/
structure PT where
  yes : Nat → Bool
  unknown : Nat → Bool

/-- The two bits that encode the row evaluator's result on a row: (TRUE, UNKNOWN). Inactive
rows and FALSE rows have neither bit. -/
def encode (active : Bool) (r : Except ε Truth) : Bool × Bool :=
  if active then
    match r with
    | .ok (some true) => (true, false)
    | .ok none => (false, true)
    | _ => (false, false)
  else (false, false)

/-- `evaluate_truth`: evaluates `f` on the rows `i < n` with `act i`. `none` is an error. The
early return for an empty mask, the masks passed to the right operands of AND and OR, and the
combination formulas are those of the Rust code. -/
def evalB (leafB : α → (Nat → Bool) → Option PT) (n : Nat) : Form α → (Nat → Bool) → Option PT
  | f, act =>
    if (List.range n).all (fun i => !act i) then some ⟨fun _ => false, fun _ => false⟩ else
    match f with
    | .const b => some ⟨fun i => b && act i, fun _ => false⟩
    | .atom a => leafB a act
    | .and l r =>
      match evalB leafB n l act with
      | none => none
      | some L =>
        match evalB leafB n r (fun i => L.yes i || L.unknown i) with
        | none => none
        | some R => some ⟨fun i => L.yes i && R.yes i,
            fun i => (L.unknown i && (R.yes i || R.unknown i)) || (L.yes i && R.unknown i)⟩
    | .or l r =>
      match evalB leafB n l act with
      | none => none
      | some L =>
        match evalB leafB n r (fun i => act i && !L.yes i) with
        | none => none
        | some R => some ⟨fun i => L.yes i || R.yes i,
            fun i => (L.unknown i && !R.yes i) || R.unknown i⟩
    | .not f =>
      match evalB leafB n f act with
      | none => none
      | some I => some ⟨fun i => act i && !(I.yes i || I.unknown i), I.unknown⟩

/-- The contract every leaf evaluator of `batch_predicate.rs` satisfies (column kernels,
dictionary LIKE, the scalar fallback): it fails exactly when the row evaluator fails on an
active row, and otherwise encodes the row evaluator's result on every row. -/
structure LeafSpec (leaf : α → Nat → Except ε Truth) (leafB : α → (Nat → Bool) → Option PT)
    (n : Nat) : Prop where
  fails : ∀ a act, leafB a act = none ↔ ∃ i < n, act i = true ∧ Failed (leaf a i)
  bits : ∀ a act pt, leafB a act = some pt → ∀ i < n, (pt.yes i, pt.unknown i) = encode (act i) (leaf a i)

/-- The batch specification of one formula on one mask. -/
def BatchSpec (leaf : α → Nat → Except ε Truth) (n : Nat) (f : Form α) (act : Nat → Bool)
    (r : Option PT) : Prop :=
  (r = none ↔ ∃ i < n, act i = true ∧ Failed (f.eval (leaf · i))) ∧
  ∀ pt, r = some pt → ∀ i < n, (pt.yes i, pt.unknown i) = encode (act i) (f.eval (leaf · i))

/-! ### One row at a time

The row evaluator's result for a connective is a function of its operands' results; the
lemmas below check, by exhausting the cases of a single row, that the bit formulas of
`evaluate_truth` compute its encoding and that the right operand's mask selects exactly the
rows on which the row evaluator evaluates the right operand. -/

/-- The row result of AND from its operands' results. -/
def andRow (x y : Except ε Truth) : Except ε Truth :=
  match x with
  | .error e => .error e
  | .ok (some false) => .ok (some false)
  | .ok v =>
    match y with
    | .error e => .error e
    | .ok w => .ok (and3 v w)

/-- The row result of OR from its operands' results. -/
def orRow (x y : Except ε Truth) : Except ε Truth :=
  match x with
  | .error e => .error e
  | .ok (some true) => .ok (some true)
  | .ok v =>
    match y with
    | .error e => .error e
    | .ok w => .ok (or3 v w)

/-- The row result of NOT. -/
def notRow (x : Except ε Truth) : Except ε Truth :=
  match x with
  | .error e => .error e
  | .ok v => .ok (not3 v)

theorem eval_and (leaf : α → Except ε Truth) (l r : Form α) :
    (Form.and l r).eval leaf = andRow (l.eval leaf) (r.eval leaf) := rfl

theorem eval_or (leaf : α → Except ε Truth) (l r : Form α) :
    (Form.or l r).eval leaf = orRow (l.eval leaf) (r.eval leaf) := rfl

theorem eval_not (leaf : α → Except ε Truth) (f : Form α) :
    (Form.not f).eval leaf = notRow (f.eval leaf) := rfl

/-- The five shapes of a row result. -/
theorem cases5 (x : Except ε Truth) :
    (∃ e, x = .error e) ∨ x = .ok none ∨ x = .ok (some true) ∨ x = .ok (some false) := by
  rcases x with e | v
  · exact Or.inl ⟨e, rfl⟩
  · rcases Truth.cases3 v with rfl | rfl | rfl <;> simp

theorem and_row_bits (act : Bool) (x y : Except ε Truth) (hx : ¬ (act = true ∧ Failed x))
    (hy : ¬ ((encode act x).1 || (encode act x).2) = true ∨ ¬ Failed y) :
    ((encode act x).1 && (encode (((encode act x).1 || (encode act x).2)) y).1,
      ((encode act x).2 && ((encode (((encode act x).1 || (encode act x).2)) y).1 ||
        (encode (((encode act x).1 || (encode act x).2)) y).2)) ||
      ((encode act x).1 && (encode (((encode act x).1 || (encode act x).2)) y).2))
      = encode act (andRow x y) := by
  cases act
  · simp [encode]
  · rcases cases5 x with ⟨e, rfl⟩ | rfl | rfl | rfl
    · exact absurd ⟨rfl, e, rfl⟩ hx
    all_goals
      rcases cases5 y with ⟨e', rfl⟩ | rfl | rfl | rfl <;> simp_all [encode, andRow, and3, Failed]

theorem and_row_fails (act : Bool) (x y : Except ε Truth) (hx : ¬ (act = true ∧ Failed x)) :
    (act = true ∧ Failed (andRow x y)) ↔
      (((encode act x).1 || (encode act x).2) = true ∧ Failed y) := by
  cases act
  · simp [encode]
  · rcases cases5 x with ⟨e, rfl⟩ | rfl | rfl | rfl
    · exact absurd ⟨rfl, e, rfl⟩ hx
    all_goals
      rcases cases5 y with ⟨e, rfl⟩ | rfl | rfl | rfl <;>
        simp [encode, andRow, Failed]

theorem or_row_bits (act : Bool) (x y : Except ε Truth) (hx : ¬ (act = true ∧ Failed x))
    (hy : ¬ (act && !(encode act x).1) = true ∨ ¬ Failed y) :
    ((encode act x).1 || (encode (act && !(encode act x).1) y).1,
      ((encode act x).2 && !(encode (act && !(encode act x).1) y).1) ||
        (encode (act && !(encode act x).1) y).2)
      = encode act (orRow x y) := by
  cases act
  · simp [encode]
  · rcases cases5 x with ⟨e, rfl⟩ | rfl | rfl | rfl
    · exact absurd ⟨rfl, e, rfl⟩ hx
    all_goals
      rcases cases5 y with ⟨e', rfl⟩ | rfl | rfl | rfl <;> simp_all [encode, orRow, or3, Failed]

theorem or_row_fails (act : Bool) (x y : Except ε Truth) (hx : ¬ (act = true ∧ Failed x)) :
    (act = true ∧ Failed (orRow x y)) ↔ ((act && !(encode act x).1) = true ∧ Failed y) := by
  cases act
  · simp [encode]
  · rcases cases5 x with ⟨e, rfl⟩ | rfl | rfl | rfl
    · exact absurd ⟨rfl, e, rfl⟩ hx
    all_goals
      rcases cases5 y with ⟨e, rfl⟩ | rfl | rfl | rfl <;>
        simp [encode, orRow, Failed]

theorem not_row_bits (act : Bool) (x : Except ε Truth) (hx : ¬ (act = true ∧ Failed x)) :
    ((act && !((encode act x).1 || (encode act x).2)), (encode act x).2) = encode act (notRow x) := by
  cases act
  · simp [encode]
  · rcases cases5 x with ⟨e, rfl⟩ | rfl | rfl | rfl
    · exact absurd ⟨rfl, e, rfl⟩ hx
    all_goals simp [encode, notRow, not3]

theorem not_row_fails (act : Bool) (x : Except ε Truth) :
    (act = true ∧ Failed (notRow x)) ↔ (act = true ∧ Failed x) := by
  rcases cases5 x with ⟨e, rfl⟩ | rfl | rfl | rfl <;> simp [notRow, Failed]

/-! ### The whole formula -/

private theorem all_inactive {n : Nat} {act : Nat → Bool}
    (h : ((List.range n).all fun i => !act i) = true) : ∀ i < n, act i = false := by
  intro i hi
  have := List.all_eq_true.mp h i (List.mem_range.mpr hi)
  simpa using this

private theorem spec_of_inactive (leaf : α → Nat → Except ε Truth) (n : Nat) (f : Form α)
    (act : Nat → Bool) (hoff : ∀ i < n, act i = false) :
    BatchSpec leaf n f act (some ⟨fun _ => false, fun _ => false⟩) := by
  refine ⟨?_, ?_⟩
  · simp only [reduceCtorEq, false_iff, not_exists, not_and]
    intro i hi hact
    simp [hoff i hi] at hact
  · intro pt hpt i hi
    cases hpt
    simp [hoff i hi, encode]

/-- From a successful batch result, no active row fails. -/
private theorem no_fail_of_some {leaf : α → Nat → Except ε Truth} {n : Nat} {f : Form α}
    {act : Nat → Bool} {L : PT} (hs : BatchSpec leaf n f act (some L)) :
    ∀ i < n, ¬ (act i = true ∧ Failed (f.eval (leaf · i))) := by
  intro i hi h
  have := hs.1.mpr ⟨i, hi, h.1, h.2⟩
  cases this

/-- **Bitmap evaluation is row evaluation.** For every predicate and every active mask, the
batch evaluator fails exactly when the row evaluator fails on some active row, and otherwise
returns, for every row, the TRUE/UNKNOWN encoding of the row evaluator's result. Errors are
not invented by evaluating an operand on rows the row evaluator would skip, and none are lost. -/
theorem evalB_spec (leaf : α → Nat → Except ε Truth) (leafB : α → (Nat → Bool) → Option PT)
    (n : Nat) (hleaf : LeafSpec leaf leafB n) :
    ∀ (f : Form α) (act : Nat → Bool), BatchSpec leaf n f act (evalB leafB n f act) := by
  intro f
  induction f with
  | const b =>
    intro act
    unfold evalB
    split
    · rename_i hall; exact spec_of_inactive leaf n _ act (all_inactive hall)
    · refine ⟨?_, ?_⟩
      · simp only [reduceCtorEq, false_iff, not_exists, not_and]
        intro i _ _ ⟨e, he⟩
        simp [eval] at he
      · intro pt hpt i _
        cases hpt
        cases b <;> cases h : act i <;> simp_all [encode, eval]
  | atom a =>
    intro act
    unfold evalB
    split
    · rename_i hall; exact spec_of_inactive leaf n _ act (all_inactive hall)
    · exact ⟨by simpa [eval] using hleaf.fails a act,
        fun pt h i hi => by simpa [eval] using hleaf.bits a act pt h i hi⟩
  | and l r ihl ihr =>
    intro act
    unfold evalB
    split
    · rename_i hall; exact spec_of_inactive leaf n _ act (all_inactive hall)
    · have hl := ihl act
      cases hL : evalB leafB n l act with
      | none =>
        simp only [hL]
        refine ⟨?_, by simp⟩
        simp only [true_iff]
        obtain ⟨i, hi, hact, e, he⟩ := hl.1.mp hL
        exact ⟨i, hi, hact, e, by simp [eval_and, he, andRow]⟩
      | some L =>
        simp only [hL]
        rw [hL] at hl
        have hnf := no_fail_of_some hl
        have hLb := hl.2 L rfl
        have hr := ihr (fun i => L.yes i || L.unknown i)
        -- the right operand's mask, row by row
        have hmask : ∀ i < n, (L.yes i || L.unknown i) =
            ((encode (act i) (l.eval (leaf · i))).1 || (encode (act i) (l.eval (leaf · i))).2) := by
          intro i hi; rw [← hLb i hi]
        cases hR : evalB leafB n r (fun i => L.yes i || L.unknown i) with
        | none =>
          simp only []
          refine ⟨?_, by simp⟩
          simp only [true_iff]
          obtain ⟨i, hi, hact, hfail⟩ := hr.1.mp hR
          have hiff := and_row_fails (act i) (l.eval (leaf · i)) (r.eval (leaf · i)) (hnf i hi)
          rw [← hmask i hi] at hiff
          obtain ⟨h1, h2⟩ := hiff.mpr ⟨hact, hfail⟩
          exact ⟨i, hi, h1, by rw [eval_and]; exact h2⟩
        | some R =>
          simp only []
          rw [hR] at hr
          have hRb := hr.2 R rfl
          have hrnf := no_fail_of_some hr
          refine ⟨?_, ?_⟩
          · simp only [reduceCtorEq, false_iff, not_exists, not_and]
            intro i hi hact hfail
            have hiff := and_row_fails (act i) (l.eval (leaf · i)) (r.eval (leaf · i)) (hnf i hi)
            rw [← hmask i hi] at hiff
            rw [eval_and] at hfail
            exact hrnf i hi (hiff.mp ⟨hact, hfail⟩)
          · intro pt hpt i hi
            cases hpt
            rw [eval_and]
            have hbits := and_row_bits (act i) (l.eval (leaf · i)) (r.eval (leaf · i)) (hnf i hi)
            have hyes := hRb i hi
            dsimp only at hyes
            rw [hmask i hi] at hyes
            rw [← hbits (by
              by_cases hm : ((encode (act i) (l.eval (leaf · i))).1 ||
                  (encode (act i) (l.eval (leaf · i))).2) = true
              · right; intro hf; exact hrnf i hi ⟨by rw [hmask i hi]; exact hm, hf⟩
              · left; exact hm)]
            rw [← hyes, ← hLb i hi]
  | or l r ihl ihr =>
    intro act
    unfold evalB
    split
    · rename_i hall; exact spec_of_inactive leaf n _ act (all_inactive hall)
    · have hl := ihl act
      cases hL : evalB leafB n l act with
      | none =>
        simp only [hL]
        refine ⟨?_, by simp⟩
        simp only [true_iff]
        obtain ⟨i, hi, hact, e, he⟩ := hl.1.mp hL
        exact ⟨i, hi, hact, e, by simp [eval_or, he, orRow]⟩
      | some L =>
        simp only [hL]
        rw [hL] at hl
        have hnf := no_fail_of_some hl
        have hLb := hl.2 L rfl
        have hr := ihr (fun i => act i && !L.yes i)
        have hmask : ∀ i < n, (act i && !L.yes i) =
            (act i && !(encode (act i) (l.eval (leaf · i))).1) := by
          intro i hi; rw [← hLb i hi]
        cases hR : evalB leafB n r (fun i => act i && !L.yes i) with
        | none =>
          simp only []
          refine ⟨?_, by simp⟩
          simp only [true_iff]
          obtain ⟨i, hi, hact, hfail⟩ := hr.1.mp hR
          have hiff := or_row_fails (act i) (l.eval (leaf · i)) (r.eval (leaf · i)) (hnf i hi)
          rw [← hmask i hi] at hiff
          obtain ⟨h1, h2⟩ := hiff.mpr ⟨hact, hfail⟩
          exact ⟨i, hi, h1, by rw [eval_or]; exact h2⟩
        | some R =>
          simp only []
          rw [hR] at hr
          have hRb := hr.2 R rfl
          have hrnf := no_fail_of_some hr
          refine ⟨?_, ?_⟩
          · simp only [reduceCtorEq, false_iff, not_exists, not_and]
            intro i hi hact hfail
            have hiff := or_row_fails (act i) (l.eval (leaf · i)) (r.eval (leaf · i)) (hnf i hi)
            rw [← hmask i hi] at hiff
            rw [eval_or] at hfail
            exact hrnf i hi (hiff.mp ⟨hact, hfail⟩)
          · intro pt hpt i hi
            cases hpt
            rw [eval_or]
            have hbits := or_row_bits (act i) (l.eval (leaf · i)) (r.eval (leaf · i)) (hnf i hi)
            have hyes := hRb i hi
            dsimp only at hyes
            rw [hmask i hi] at hyes
            rw [← hbits (by
              by_cases hm : (act i && !(encode (act i) (l.eval (leaf · i))).1) = true
              · right; intro hf; exact hrnf i hi ⟨by rw [hmask i hi]; exact hm, hf⟩
              · left; exact hm)]
            rw [← hyes, ← hLb i hi]
  | not f ih =>
    intro act
    unfold evalB
    split
    · rename_i hall; exact spec_of_inactive leaf n _ act (all_inactive hall)
    · have hf := ih act
      cases hI : evalB leafB n f act with
      | none =>
        simp only [hI]
        refine ⟨?_, by simp⟩
        simp only [true_iff]
        obtain ⟨i, hi, hact, hfail⟩ := hf.1.mp hI
        exact ⟨i, hi, hact, by rw [eval_not]; exact ((not_row_fails _ _).mpr ⟨hact, hfail⟩).2⟩
      | some I =>
        simp only [hI]
        rw [hI] at hf
        have hnf := no_fail_of_some hf
        have hIb := hf.2 I rfl
        refine ⟨?_, ?_⟩
        · simp only [reduceCtorEq, false_iff, not_exists, not_and]
          intro i hi hact hfail
          rw [eval_not] at hfail
          exact hnf i hi ((not_row_fails _ _).mp ⟨hact, hfail⟩)
        · intro pt hpt i hi
          cases hpt
          rw [eval_not, ← not_row_bits (act i) (f.eval (leaf · i)) (hnf i hi), ← hIb i hi]

/-- The WHERE result of a batch: `evaluate_batch_predicate` keeps the TRUE bitmap. A row of
the batch is kept exactly when it is selected and the row evaluator returns TRUE. -/
theorem evalB_yes (leaf : α → Nat → Except ε Truth) (leafB : α → (Nat → Bool) → Option PT)
    (n : Nat) (hleaf : LeafSpec leaf leafB n) (f : Form α) (act : Nat → Bool) (pt : PT)
    (h : evalB leafB n f act = some pt) (i : Nat) (hi : i < n) :
    pt.yes i = (act i && match f.eval (leaf · i) with | .ok t => passes t | .error _ => false) := by
  have hb := (evalB_spec leaf leafB n hleaf f act).2 pt h i hi
  have h1 : pt.yes i = (encode (act i) (f.eval (leaf · i))).1 := by rw [← hb]
  rw [h1]
  cases act i
  · simp [encode]
  · rcases cases5 (f.eval (leaf · i)) with ⟨e, he⟩ | he | he | he <;> rw [he] <;> rfl

/-- A formula that cannot raise an evaluation error (e.g. `=`, `!=`, `IS NULL`, `IS MISSING`,
and constant `IN` over column references; see `compareRel_eq_ok`). -/
def ErrorFree (leaf : α → Except ε Truth) (f : Form α) : Prop :=
  ¬ Failed (f.eval leaf)

/-- Swapping two error-free AND conjuncts preserves the exact truth value (and never fails),
justifying safe cost-based conjunct reordering and error-free predicate pushdown. -/
theorem eval_and_swap_of_errorFree (leaf : α → Except ε Truth) (a b : Form α)
    (ha : ErrorFree leaf a) (hb : ErrorFree leaf b) :
    (Form.and a b).eval leaf = (Form.and b a).eval leaf := by
  simp only [eval]
  rcases ha' : a.eval leaf with e | x
  · exact absurd ⟨e, ha'⟩ ha
  · rcases hb' : b.eval leaf with e | y
    · exact absurd ⟨e, hb'⟩ hb
    · rcases Truth.cases3 x with rfl | rfl | rfl <;>
        rcases Truth.cases3 y with rfl | rfl | rfl <;> rfl

/-- Splitting an error-free conjunction `a AND b` into sequential filter tests (`passes a && passes b`)
produces the exact same boolean pass decision and never fails (`push_filters_below_joins`). -/
theorem eval_and_split_of_errorFree (leaf : α → Except ε Truth) (a b : Form α)
    (ha : ErrorFree leaf a) (hb : ErrorFree leaf b) :
    ((Form.and a b).eval leaf).map passes =
      (a.eval leaf).bind fun ta => (b.eval leaf).map fun tb => passes ta && passes tb := by
  simp only [eval]
  rcases ha' : a.eval leaf with e | x
  · exact absurd ⟨e, ha'⟩ ha
  · rcases hb' : b.eval leaf with e | y
    · exact absurd ⟨e, hb'⟩ hb
    · rcases Truth.cases3 x with rfl | rfl | rfl <;>
        rcases Truth.cases3 y with rfl | rfl | rfl <;> rfl

/-- A formula that is both error-free and never `UNKNOWN` (e.g. `IS [NOT] NULL`, `IS [NOT] MISSING`,
boolean constants, and boolean combinations thereof). -/
def TwoValued (leaf : α → Except ε Truth) (f : Form α) : Prop :=
  ∃ b : Bool, f.eval leaf = .ok (some b)

/-- Whenever `a` evaluates to `FALSE`, `a AND b` short-circuits to `FALSE` even when `b` fails. -/
theorem eval_and_short_circuit_of_false (leaf : α → Except ε Truth) (a b : Form α)
    (ha : a.eval leaf = .ok (some false)) :
    (Form.and a b).eval leaf = .ok (some false) := by
  simp [eval, ha]

/-- Splitting a two-valued leading conjunct `a` from a potentially fallible tail `b` preserves
both boolean pass decisions and errors (`push_filters_below_joins` pure-prefix pushdown). -/
theorem eval_and_split_of_twoValued (leaf : α → Except ε Truth) (a b : Form α)
    (ha : TwoValued leaf a) :
    ((Form.and a b).eval leaf).map passes =
      (a.eval leaf).bind fun ta => if passes ta then (b.eval leaf).map passes else .ok false := by
  rcases ha with ⟨bv, hbv⟩
  cases bv with
  | false =>
    simp only [eval, hbv]
    rfl
  | true =>
    simp only [eval, hbv]
    cases b.eval leaf with
    | error e => rfl
    | ok tb => rcases Truth.cases3 tb with rfl | rfl | rfl <;> rfl

/-- Model of `RegexPrefilter::keep` (`src/execution/regex_batch_scan.rs`) over a leading prefix
of statically error-free AND-conjuncts. When `coversAll = false`, only strictly `FALSE` rows are
dropped (retaining `TRUE` and `UNKNOWN` so `UNKNOWN AND error` still reaches downstream evaluation).
When `coversAll = true`, both `FALSE` and `UNKNOWN` are dropped. -/
def prefilterKeep (leaf : α → Except ε Truth) (coversAll : Bool) : List (Form α) → Bool
  | [] => true
  | c :: cs =>
    match c.eval leaf with
    | .ok (some true) => prefilterKeep leaf coversAll cs
    | .ok (some false) => false
    | .ok none => if coversAll then false else prefilterKeep leaf coversAll cs
    | .error _ => true

/-- **Partial Kleene prefix pushdown (`RegexPrefilter`, `covers_all = false`).**
When every conjunct in `pref` is error-free, dropping rows rejected by `prefilterKeep leaf false pref`
and running `filterConj leaf (pref ++ rest)` on the retained rows yields the exact same result —
and exact same error — as evaluating `filterConj leaf (pref ++ rest)` on every row. -/
theorem filterConj_prefilter_prefix (leaf : α → Except ε Truth)
    (pref rest : List (Form α)) (hfree : ∀ c ∈ pref, ErrorFree leaf c) :
    (if prefilterKeep leaf false pref then filterConj leaf (pref ++ rest) else .ok false) =
      filterConj leaf (pref ++ rest) := by
  induction pref with
  | nil => simp [prefilterKeep]
  | cons c cs ih =>
    have hc : ErrorFree leaf c := hfree c (by simp)
    have hcs : ∀ x ∈ cs, ErrorFree leaf x := fun x hx => hfree x (by simp [hx])
    simp only [prefilterKeep, List.cons_append, filterConj]
    rcases hev : c.eval leaf with e | t
    · exact absurd ⟨e, hev⟩ hc
    · rcases Truth.cases3 t with rfl | rfl | rfl
      · -- UNKNOWN: prefilter keeps unless a later conjunct in `cs` is FALSE.
        simp only [Bool.false_eq_true, ↓reduceIte]
        have hrec := ih hcs
        cases hkeep : prefilterKeep leaf false cs
        · simp only [hkeep, Bool.false_eq_true, ↓reduceIte] at hrec ⊢
          rw [← hrec]
        · simp only [↓reduceIte]
      · -- TRUE: defer directly to `cs`.
        exact ih hcs
      · -- FALSE: both sides return `.ok false`.
        simp

/-- **Full-cover prefilter pushdown (`RegexPrefilter`, `covers_all = true`).**
When every conjunct of the WHERE formula is covered by an error-free prefilter,
`filterConj leaf pref` never fails and equals `.ok (prefilterKeep leaf true pref)`, justifying
omitting the downstream `BatchFilterOperator`. -/
theorem filterConj_prefilter_all (leaf : α → Except ε Truth)
    (pref : List (Form α)) (hfree : ∀ c ∈ pref, ErrorFree leaf c) :
    filterConj leaf pref = .ok (prefilterKeep leaf true pref) := by
  induction pref with
  | nil => rfl
  | cons c cs ih =>
    have hc : ErrorFree leaf c := hfree c (by simp)
    have hcs : ∀ x ∈ cs, ErrorFree leaf x := fun x hx => hfree x (by simp [hx])
    simp only [filterConj, prefilterKeep]
    rcases hev : c.eval leaf with e | t
    · exact absurd ⟨e, hev⟩ hc
    · rcases Truth.cases3 t with rfl | rfl | rfl
      · rw [ih hcs]; simp
      · exact ih hcs
      · rfl

end Form
end Logq
