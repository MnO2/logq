import Logq.Truth
import Logq.Formula
import Logq.Value

/-!
# Column kernels for computed projections

A computed projection is specified row by row (`BatchExpressionOperator`,
`src/execution/batch_project.rs`): for each active row in order, the SELECT-list expressions
are evaluated left to right, each depth first, and the first evaluation that fails ends the
batch — the rows before that row are passed on, then its error is raised. The kernels of
`src/execution/batch_kernels/` evaluate one expression over the whole batch instead. This
file proves that they compute the same thing.

## Results

* `frontier_eq_rowMajor`: evaluating a list of evaluations one after another, each over the
  rows before the first failure found so far (`Frontier`), ends at the first row on which any
  of them fails, with the error of the first one that fails on that row — what evaluating
  row by row stops at. `advance_advance` is the two-evaluation case.
* `truthColumn_spec`: the conditions of `CASE` and projected formulas (`truth`): the bitmap
  evaluator of WHERE when no row fails (`Form.evalB_spec`), the row evaluator up to the first
  failing row otherwise.
* `caseColumn_spec`: `CASE` on selection masks — each condition on the rows no earlier branch
  took, each value on the rows its condition is TRUE for — gives every row the row evaluator's
  value and fails on the row and with the error the row evaluator fails with.
* `arithColumn_spec`: the checked `Int64` arithmetic kernel — wrapping results for every row,
  a flag that some row overflowed, then a scan of the evaluated rows — is `Value.arith` on
  every row, with the first failing row's overflow; stale data in NULL, MISSING and inactive
  rows raises nothing.
-/

namespace Logq
namespace Kernel

variable {ε β : Type}

/-! ## The first failing row -/

/-- The first row below `n` on which `f` fails, with its error: the scan of a kernel. -/
def firstFail (f : Nat → Option ε) : Nat → Option (Nat × ε)
  | 0 => none
  | n + 1 =>
    match firstFail f n with
    | some r => some r
    | none => (f n).map fun e => (n, e)

/-- What `firstFail` computes: the least failing row below `n`, or that none fails. -/
def IsFirst (f : Nat → Option ε) (n : Nat) : Option (Nat × ε) → Prop
  | some (i, e) => i < n ∧ f i = some e ∧ ∀ j, j < i → f j = none
  | none => ∀ j, j < n → f j = none

theorem firstFail_spec (f : Nat → Option ε) : ∀ n, IsFirst f n (firstFail f n)
  | 0 => by
    intro j hj
    exact absurd hj (Nat.not_lt_zero j)
  | n + 1 => by
    have ih := firstFail_spec f n
    cases h : firstFail f n with
    | some r =>
      obtain ⟨i, e⟩ := r
      rw [h] at ih
      simp only [firstFail, h]
      exact ⟨Nat.lt_succ_of_lt ih.1, ih.2.1, ih.2.2⟩
    | none =>
      rw [h] at ih
      cases hf : f n with
      | none =>
        simp only [firstFail, h, hf, Option.map]
        intro j hj
        rcases Nat.lt_succ_iff_lt_or_eq.mp hj with hlt | heq
        · exact ih j hlt
        · rw [heq]; exact hf
      | some e =>
        simp only [firstFail, h, hf, Option.map]
        exact ⟨Nat.lt_succ_self n, hf, ih⟩

/-- The first failing row is unique. -/
theorem IsFirst.unique {f : Nat → Option ε} {n : Nat} {r s : Option (Nat × ε)}
    (hr : IsFirst f n r) (hs : IsFirst f n s) : r = s := by
  cases r with
  | none =>
    cases s with
    | none => rfl
    | some q =>
      obtain ⟨i, e⟩ := q
      have h := hr i hs.1
      rw [hs.2.1] at h
      cases h
  | some p =>
    obtain ⟨i, e⟩ := p
    cases s with
    | none =>
      have h := hs i hr.1
      rw [hr.2.1] at h
      cases h
    | some q =>
      obtain ⟨j, e'⟩ := q
      have hij : i = j := by
        rcases Nat.lt_trichotomy i j with h | h | h
        · have h' := hs.2.2 i h
          rw [hr.2.1] at h'
          cases h'
        · exact h
        · have h' := hr.2.2 j h
          rw [hs.2.1] at h'
          cases h'
      subst hij
      have he : some e = some e' := by rw [← hr.2.1, hs.2.1]
      cases he
      rfl

/-- Only the rows below `n` matter. -/
theorem IsFirst.congr {f g : Nat → Option ε} {n : Nat} {r : Option (Nat × ε)}
    (h : ∀ i, i < n → f i = g i) (hr : IsFirst g n r) : IsFirst f n r := by
  cases r with
  | none =>
    intro j hj
    rw [h j hj]
    exact hr j hj
  | some p =>
    obtain ⟨i, e⟩ := p
    refine ⟨hr.1, ?_, ?_⟩
    · rw [h i hr.1]; exact hr.2.1
    · intro j hj
      rw [h j (Nat.lt_trans hj hr.1)]
      exact hr.2.2 j hj

/-! ## The frontier -/

/-- `Frontier` in `src/execution/batch_kernels/mod.rs`: the rows from `limit` on are dead, and
`error` is the error of row `limit` once a failure has been found. -/
structure Frontier (ε : Type) where
  limit : Nat
  error : Option ε

/-- One kernel run, whose evaluation fails on row `i` with `f i`: it looks at the rows before
the frontier and moves the frontier to the first of them that fails. -/
def Frontier.advance (fr : Frontier ε) (f : Nat → Option ε) : Frontier ε :=
  match firstFail f fr.limit with
  | some (i, e) => ⟨i, some e⟩
  | none => fr

/-- A kernel never moves the frontier forward. -/
theorem advance_limit_le (fr : Frontier ε) (f : Nat → Option ε) :
    (fr.advance f).limit ≤ fr.limit := by
  have h := firstFail_spec f fr.limit
  unfold Frontier.advance
  cases hf : firstFail f fr.limit with
  | none => exact Nat.le_refl _
  | some r =>
    obtain ⟨i, e⟩ := r
    rw [hf] at h
    exact Nat.le_of_lt h.1

/-- No row before the new frontier fails. -/
theorem advance_none_below (fr : Frontier ε) (f : Nat → Option ε) :
    ∀ i, i < (fr.advance f).limit → f i = none := by
  have h := firstFail_spec f fr.limit
  unfold Frontier.advance
  cases hf : firstFail f fr.limit with
  | none =>
    rw [hf] at h
    exact h
  | some r =>
    obtain ⟨i, e⟩ := r
    rw [hf] at h
    exact h.2.2

/-- A kernel that fails on no row before the frontier leaves it where it is. -/
theorem advance_of_none (fr : Frontier ε) (f : Nat → Option ε)
    (h : ∀ i, i < fr.limit → f i = none) : fr.advance f = fr := by
  have hf : firstFail f fr.limit = none :=
    IsFirst.unique (firstFail_spec f fr.limit) (show IsFirst f fr.limit none from h)
  unfold Frontier.advance
  rw [hf]

/-- Only failures before the frontier matter. -/
theorem advance_congr (fr : Frontier ε) {f g : Nat → Option ε}
    (h : ∀ i, i < fr.limit → f i = g i) : fr.advance f = fr.advance g := by
  have hfg : firstFail f fr.limit = firstFail g fr.limit :=
    IsFirst.unique (firstFail_spec f fr.limit) (IsFirst.congr h (firstFail_spec g fr.limit))
  unfold Frontier.advance
  rw [hfg]

/-- The error of the first of two evaluations of a row that fails. -/
def orElse (a b : Option ε) : Option ε :=
  match a with
  | some e => some e
  | none => b

/-- **Two kernels in a row.** Running a kernel and then a second one over the rows before
the frontier the first one left stops where evaluating both, row by row, stops: at the first
row on which either fails, with the first one's error when both fail on it. -/
theorem advance_advance (fr : Frontier ε) (f g : Nat → Option ε) :
    (fr.advance f).advance g = fr.advance (fun i => orElse (f i) (g i)) := by
  have hf := firstFail_spec f fr.limit
  cases hff : firstFail f fr.limit with
  | none =>
    rw [hff] at hf
    have h1 : fr.advance f = fr := advance_of_none fr f hf
    rw [h1]
    apply advance_congr
    intro i hi
    simp only [orElse, hf i hi]
  | some r =>
    obtain ⟨i, e⟩ := r
    rw [hff] at hf
    have h1 : fr.advance f = ⟨i, some e⟩ := by
      unfold Frontier.advance
      rw [hff]
    rw [h1]
    have hg := firstFail_spec g i
    have key : firstFail (fun k => orElse (f k) (g k)) fr.limit =
        match firstFail g i with
        | some s => some s
        | none => some (i, e) := by
      apply IsFirst.unique (firstFail_spec _ fr.limit)
      cases hgg : firstFail g i with
      | none =>
        rw [hgg] at hg
        refine ⟨hf.1, ?_, ?_⟩
        · simp only [orElse, hf.2.1]
        · intro k hk
          simp only [orElse, hf.2.2 k hk, hg k hk]
      | some s =>
        obtain ⟨j, e'⟩ := s
        rw [hgg] at hg
        refine ⟨Nat.lt_trans hg.1 hf.1, ?_, ?_⟩
        · simp only [orElse, hf.2.2 j hg.1, hg.2.1]
        · intro k hk
          simp only [orElse, hf.2.2 k (Nat.lt_trans hk hg.1), hg.2.2 k hk]
    show Frontier.advance ⟨i, some e⟩ g = fr.advance (fun k => orElse (f k) (g k))
    unfold Frontier.advance
    rw [key]
    cases hgg : firstFail g i with
    | none => rfl
    | some s =>
      obtain ⟨j, e'⟩ := s
      rfl

/-- The error of a row under a list of evaluations in order: that of the first one that fails
on it. A row an evaluation is not reached on (a `CASE` branch it does not take) is `none`
for that evaluation. -/
def rowError (cells : List (Nat → Option ε)) (i : Nat) : Option ε :=
  match cells with
  | [] => none
  | c :: cs => orElse (c i) (rowError cs i)

/-- **The frontier is the row evaluator's failure.** Evaluating the evaluations `cells` one
after another, each over all the rows before the first failure found so far, ends at the first
row on which any of them fails, with the error of the first of them that fails on that row:
the row and the error at which evaluating row by row, each row's evaluations in order, stops.
The evaluations are the SELECT-list expressions of a projection and, within one expression,
its subexpressions in the row evaluator's order. -/
theorem frontier_eq_rowMajor (cells : List (Nat → Option ε)) (fr : Frontier ε) :
    cells.foldl Frontier.advance fr = fr.advance (rowError cells) := by
  induction cells generalizing fr with
  | nil =>
    show fr = fr.advance (rowError [])
    exact (advance_of_none fr _ (fun _ _ => rfl)).symm
  | cons c cs ih =>
    show cs.foldl Frontier.advance (fr.advance c) = fr.advance (rowError (c :: cs))
    rw [ih, advance_advance]
    exact advance_congr fr (fun _ _ => rfl)

/-! ## The contract of a kernel -/

/-- The error of a row result. -/
def failure (r : Except ε β) : Option ε :=
  match r with
  | .error e => some e
  | .ok _ => none

/-- The value of a row result. -/
def okValue (r : Except ε β) : Option β :=
  match r with
  | .ok v => some v
  | .error _ => none

theorem ok_of_failure_none {r : Except ε β} (h : failure r = none) :
    ∃ v, r = .ok v ∧ okValue r = some v := by
  cases r with
  | error e => cases h
  | ok v => exact ⟨v, rfl, rfl⟩

/-- What `BoundExpression::evaluate_column` promises for an expression whose row results are
`g`, evaluated on the rows `act` from the frontier `fr`: the frontier moves to the first of
those rows that fails, with its error, and every one of them before the new frontier has the
row evaluator's value. -/
structure Meets (g : Nat → Except ε β) (act : Nat → Bool) (fr : Frontier ε)
    (out : Nat → Option β) (fr' : Frontier ε) : Prop where
  frontier : fr' = fr.advance (fun i => if act i then failure (g i) else none)
  values : ∀ i, i < fr'.limit → act i = true → ∃ v, g i = .ok v ∧ out i = some v

/-! ## Conditions: the bitmap evaluator, and rows up to the first failure -/

/-- Whether a condition's row result is TRUE; FALSE and UNKNOWN do not take a branch. -/
def isTrue (r : Except ε Truth) : Bool :=
  match r with
  | .ok (some true) => true
  | _ => false

section Truth

variable {α : Type}

/-- `truth` in `batch_kernels/mod.rs`: the TRUE rows of a formula among the rows `act` before the
frontier. The bitmap evaluator of WHERE answers when no row fails; when it reports a failure
the formula is evaluated row by row up to the first failing row. -/
def truthColumn (leaf : α → Nat → Except ε Truth) (leafB : α → (Nat → Bool) → Option Form.PT)
    (n : Nat) (f : Form α) (act : Nat → Bool) (fr : Frontier ε) : (Nat → Bool) × Frontier ε :=
  let rows := fun i => act i && decide (i < fr.limit)
  match Form.evalB leafB n f rows with
  | some pt => (pt.yes, fr)
  | none =>
    let fr' := fr.advance (fun i => if rows i then failure (f.eval (leaf · i)) else none)
    (fun i => rows i && decide (i < fr'.limit) && isTrue (f.eval (leaf · i)), fr')

theorem failure_none_of_not_failed {r : Except ε Truth} (h : ¬ Form.Failed r) :
    failure r = none := by
  cases r with
  | error e => exact absurd ⟨e, rfl⟩ h
  | ok v => rfl

theorem encode_fst_true (r : Except ε Truth) (h : ¬ Form.Failed r) :
    (Form.encode true r).1 = isTrue r := by
  rcases Form.cases5 r with ⟨e, he⟩ | he | he | he
  · exact absurd ⟨e, he⟩ h
  · rw [he]; rfl
  · rw [he]; rfl
  · rw [he]; rfl

theorem truthColumn_some (leaf : α → Nat → Except ε Truth)
    (leafB : α → (Nat → Bool) → Option Form.PT) (n : Nat) (f : Form α) (act : Nat → Bool)
    (fr : Frontier ε) (pt : Form.PT)
    (h : Form.evalB leafB n f (fun i => act i && decide (i < fr.limit)) = some pt) :
    truthColumn leaf leafB n f act fr = (pt.yes, fr) := by
  simp only [truthColumn, h]

theorem truthColumn_none (leaf : α → Nat → Except ε Truth)
    (leafB : α → (Nat → Bool) → Option Form.PT) (n : Nat) (f : Form α) (act : Nat → Bool)
    (fr : Frontier ε)
    (h : Form.evalB leafB n f (fun i => act i && decide (i < fr.limit)) = none) :
    truthColumn leaf leafB n f act fr =
      (fun i => (act i && decide (i < fr.limit)) &&
          decide (i < (fr.advance (fun i => if (act i && decide (i < fr.limit)) = true
            then failure (f.eval (leaf · i)) else none)).limit) && isTrue (f.eval (leaf · i)),
        fr.advance (fun i => if (act i && decide (i < fr.limit)) = true
          then failure (f.eval (leaf · i)) else none)) := by
  simp only [truthColumn, h]

/-- **Conditions.** `truth` moves the frontier to the first row of `act` on which the row
evaluator of the formula fails, with that error, and marks exactly the rows of `act` before
the new frontier on which the row evaluator returns TRUE. -/
theorem truthColumn_spec (leaf : α → Nat → Except ε Truth)
    (leafB : α → (Nat → Bool) → Option Form.PT) (n : Nat) (hleaf : Form.LeafSpec leaf leafB n)
    (f : Form α) (act : Nat → Bool) (fr : Frontier ε) (hn : fr.limit ≤ n) :
    (truthColumn leaf leafB n f act fr).2 =
        fr.advance (fun i => if act i then failure (f.eval (leaf · i)) else none) ∧
      ∀ i, i < (truthColumn leaf leafB n f act fr).2.limit → act i = true →
        (truthColumn leaf leafB n f act fr).1 i = isTrue (f.eval (leaf · i)) := by
  have hrows : ∀ i, i < fr.limit → (act i && decide (i < fr.limit)) = act i := by
    intro i hi
    simp [hi]
  have hspec := Form.evalB_spec leaf leafB n hleaf f (fun i => act i && decide (i < fr.limit))
  cases hB : Form.evalB leafB n f (fun i => act i && decide (i < fr.limit)) with
  | some pt =>
    rw [truthColumn_some leaf leafB n f act fr pt hB]
    rw [hB] at hspec
    -- No selected row fails.
    have hno : ∀ i, i < fr.limit → act i = true → ¬ Form.Failed (f.eval (leaf · i)) := by
      intro i hi hact hfail
      have hex : ∃ j, j < n ∧ (act j && decide (j < fr.limit)) = true ∧
          Form.Failed (f.eval (leaf · j)) :=
        ⟨i, Nat.lt_of_lt_of_le hi hn, by simp [hact, hi], hfail⟩
      have hnone := hspec.1.mpr hex
      cases hnone
    refine ⟨?_, ?_⟩
    · refine (advance_of_none fr _ ?_).symm
      intro i hi
      cases hact : act i with
      | false => simp
      | true => simp [failure_none_of_not_failed (hno i hi hact)]
    · intro i hi hact
      have hbits := hspec.2 pt rfl i (Nat.lt_of_lt_of_le hi hn)
      have h1 : pt.yes i = (Form.encode (act i && decide (i < fr.limit)) (f.eval (leaf · i))).1 := by
        rw [← hbits]
      show pt.yes i = isTrue (f.eval (leaf · i))
      rw [h1, hrows i hi, hact]
      exact encode_fst_true _ (hno i hi hact)
  | none =>
    rw [truthColumn_none leaf leafB n f act fr hB]
    refine ⟨?_, ?_⟩
    · apply advance_congr
      intro i hi
      simp only [hrows i hi]
    · intro i hi hact
      have hle := advance_limit_le fr
        (fun i => if (act i && decide (i < fr.limit)) = true then failure (f.eval (leaf · i)) else none)
      have hi' : i < fr.limit := Nat.lt_of_lt_of_le hi hle
      have hdec : decide (i < (fr.advance (fun i =>
          if (act i && decide (i < fr.limit)) = true then failure (f.eval (leaf · i)) else none)).limit) = true :=
        decide_eq_true hi
      show ((act i && decide (i < fr.limit)) && decide (i < _) && isTrue (f.eval (leaf · i))) = _
      rw [hdec, hrows i hi', hact]
      rfl

end Truth

/-! ## `CASE` on selection masks -/

/-- `Expression::Branch` on one row (`BoundExpression::evaluate`): the conditions in order,
the value of the first TRUE one, the ELSE value otherwise (`.ok NULL` when there is none). A
condition's error and the taken value's error are the row's. -/
def caseRow (branches : List ((Nat → Except ε Truth) × (Nat → Except ε β)))
    (els : Nat → Except ε β) (i : Nat) : Except ε β :=
  match branches with
  | [] => els i
  | (c, v) :: rest =>
    match c i with
    | .error e => .error e
    | .ok (some true) => v i
    | .ok _ => caseRow rest els i

/-- The `Branch` arm of `evaluate_column`. `rem` are the rows no earlier branch took. A
condition is evaluated on them, its value on the rows before the frontier on which it is
TRUE, and the remaining branches on the others; each row's value is that of the piece it is
in. (The Rust code skips a value no row takes, which changes nothing here.) -/
def caseColumn (branches : List ((Nat → Except ε Truth) × (Nat → Except ε β)))
    (els : Nat → Except ε β) (rem : Nat → Bool) (fr : Frontier ε) :
    (Nat → Option β) × Frontier ε :=
  match branches with
  | [] =>
    (fun i => if rem i then okValue (els i) else none,
      fr.advance (fun i => if rem i then failure (els i) else none))
  | (c, v) :: rest =>
    let fr1 := fr.advance (fun i => if rem i then failure (c i) else none)
    let taken := fun i => rem i && decide (i < fr1.limit) && isTrue (c i)
    let fr2 := fr1.advance (fun i => if taken i then failure (v i) else none)
    let tail := caseColumn rest els (fun i => rem i && !taken i && decide (i < fr1.limit)) fr2
    (fun i => if taken i then okValue (v i) else tail.1 i, tail.2)

/-- The failure of a `CASE` row, from its first branch and the rest. -/
theorem failure_caseRow_cons (c : Nat → Except ε Truth) (v : Nat → Except ε β)
    (rest : List ((Nat → Except ε Truth) × (Nat → Except ε β))) (els : Nat → Except ε β) (i : Nat) :
    failure (caseRow ((c, v) :: rest) els i) =
      orElse (failure (c i))
        (orElse (if isTrue (c i) then failure (v i) else none)
          (if isTrue (c i) then none else failure (caseRow rest els i))) := by
  rcases Form.cases5 (c i) with ⟨e, he⟩ | he | he | he
  · simp only [caseRow, he, failure, orElse]
  · simp only [caseRow, he, failure, orElse, isTrue]
    cases caseRow rest els i <;> rfl
  · simp only [caseRow, he, failure, orElse, isTrue]
    cases v i <;> rfl
  · simp only [caseRow, he, failure, orElse, isTrue]
    cases caseRow rest els i <;> rfl

/-- The three kernel runs of a branch — its condition, its value on the rows that take it, the
remaining branches on the others — fail on a row as the `CASE` row does. -/
theorem case_point (c : Nat → Except ε Truth) (v : Nat → Except ε β)
    (rest : List ((Nat → Except ε Truth) × (Nat → Except ε β))) (els : Nat → Except ε β)
    (rem : Nat → Bool) (i : Nat) :
    orElse (if rem i then failure (c i) else none)
        (orElse (if (rem i && isTrue (c i)) = true then failure (v i) else none)
          (if (rem i && !isTrue (c i)) = true then failure (caseRow rest els i) else none)) =
      (if rem i then failure (caseRow ((c, v) :: rest) els i) else none) := by
  rw [failure_caseRow_cons]
  cases rem i <;> cases isTrue (c i) <;> cases failure (c i) <;> cases failure (v i) <;>
    cases failure (caseRow rest els i) <;> rfl

/-- **`CASE` on selection masks is the row evaluator.** For every list of branches, every set
of rows and every frontier, the column evaluator moves the frontier to the first of those
rows on which the row evaluator of the `CASE` fails — in a condition it reaches or in the
value it takes — with that error, and gives each row before it the row evaluator's value. A
branch is never evaluated, and so never fails, on a row that does not take it. -/
theorem caseColumn_spec (branches : List ((Nat → Except ε Truth) × (Nat → Except ε β)))
    (els : Nat → Except ε β) :
    ∀ (rem : Nat → Bool) (fr : Frontier ε),
      Meets (caseRow branches els) rem fr (caseColumn branches els rem fr).1
        (caseColumn branches els rem fr).2 := by
  induction branches with
  | nil =>
    intro rem fr
    refine ⟨rfl, ?_⟩
    intro i hi hrem
    have hnone : (if rem i then failure (els i) else none) = none :=
      advance_none_below fr (fun i => if rem i then failure (els i) else none) i hi
    simp only [hrem, ite_true] at hnone
    obtain ⟨w, hw, hv⟩ := ok_of_failure_none hnone
    refine ⟨w, hw, ?_⟩
    show (if rem i then okValue (els i) else none) = some w
    simp only [hrem, ite_true]
    exact hv
  | cons b rest ih =>
    obtain ⟨c, v⟩ := b
    intro rem fr
    -- The three kernel runs of this branch and the rest.
    let fc : Nat → Option ε := fun i => if rem i then failure (c i) else none
    let fr1 := fr.advance fc
    let taken : Nat → Bool := fun i => rem i && decide (i < fr1.limit) && isTrue (c i)
    let fv : Nat → Option ε := fun i => if taken i then failure (v i) else none
    let fr2 := fr1.advance fv
    let rem' : Nat → Bool := fun i => rem i && !taken i && decide (i < fr1.limit)
    have hih := ih rem' fr2
    have h21 : fr2.limit ≤ fr1.limit := advance_limit_le fr1 fv
    -- Before `fr1`, the truncated masks are the plain ones.
    have htaken : ∀ i, i < fr1.limit → taken i = (rem i && isTrue (c i)) := by
      intro i hi
      show (rem i && decide (i < fr1.limit) && isTrue (c i)) = (rem i && isTrue (c i))
      rw [decide_eq_true hi, Bool.and_true]
    have hrem' : ∀ i, i < fr1.limit → rem' i = (rem i && !isTrue (c i)) := by
      intro i hi
      show (rem i && !taken i && decide (i < fr1.limit)) = (rem i && !isTrue (c i))
      rw [htaken i hi, decide_eq_true hi, Bool.and_true]
      cases rem i <;> cases isTrue (c i) <;> rfl
    have hfrontier : (caseColumn ((c, v) :: rest) els rem fr).2 =
        fr.advance (fun i => if rem i then failure (caseRow ((c, v) :: rest) els i) else none) := by
      show (caseColumn rest els rem' fr2).2 = _
      rw [hih.frontier]
      -- Replace the truncated masks, then fold the three runs into one.
      have e2 : fr2.advance (fun i => if rem' i then failure (caseRow rest els i) else none) =
          fr2.advance (fun i =>
            if (rem i && !isTrue (c i)) = true then failure (caseRow rest els i) else none) := by
        apply advance_congr
        intro i hi
        rw [hrem' i (Nat.lt_of_lt_of_le hi h21)]
      have e1 : fr2 = fr1.advance (fun i =>
          if (rem i && isTrue (c i)) = true then failure (v i) else none) := by
        show fr1.advance fv = _
        apply advance_congr
        intro i hi
        show (if taken i then failure (v i) else none) = _
        rw [htaken i hi]
      rw [e2, e1]
      show ((fr.advance fc).advance _).advance _ = _
      rw [advance_advance, advance_advance]
      apply advance_congr
      intro i _
      exact case_point c v rest els rem i
    refine ⟨hfrontier, ?_⟩
    intro i hi hrem
    have hi3 : i < (caseColumn rest els rem' fr2).2.limit := hi
    have hi2 : i < fr2.limit := by
      have hle := advance_limit_le fr2 (fun i => if rem' i then failure (caseRow rest els i) else none)
      rw [← hih.frontier] at hle
      exact Nat.lt_of_lt_of_le hi3 hle
    have hi1 : i < fr1.limit := Nat.lt_of_lt_of_le hi2 h21
    -- The condition does not fail on row `i`.
    have hc : failure (c i) = none := by
      have h' : (if rem i then failure (c i) else none) = none := advance_none_below fr fc i hi1
      simp only [hrem, ite_true] at h'
      exact h'
    show ∃ w, caseRow ((c, v) :: rest) els i = .ok w ∧
      (if taken i then okValue (v i) else (caseColumn rest els rem' fr2).1 i) = some w
    cases htrue : isTrue (c i) with
    | true =>
      have ht : taken i = true := by rw [htaken i hi1, hrem, htrue]; rfl
      -- The value does not fail on row `i`.
      have hv : failure (v i) = none := by
        have h : (if taken i then failure (v i) else none) = none := advance_none_below fr1 fv i hi2
        simp only [ht, ite_true] at h
        exact h
      obtain ⟨w, hw, hval⟩ := ok_of_failure_none hv
      refine ⟨w, ?_, ?_⟩
      · rcases Form.cases5 (c i) with ⟨e, he⟩ | he | he | he
        · rw [he] at htrue; cases htrue
        · rw [he] at htrue; cases htrue
        · simp only [caseRow, he]; exact hw
        · rw [he] at htrue; cases htrue
      · simp only [ht, ite_true]; exact hval
    | false =>
      have ht : taken i = false := by rw [htaken i hi1, hrem, htrue]; rfl
      have hr : rem' i = true := by rw [hrem' i hi1, hrem, htrue]; rfl
      obtain ⟨w, hw, hval⟩ := hih.values i hi3 hr
      refine ⟨w, ?_, ?_⟩
      · rcases Form.cases5 (c i) with ⟨e, he⟩ | he | he | he
        · rw [he] at hc; cases hc
        · simp only [caseRow, he]; exact hw
        · rw [he] at htrue; cases htrue
        · simp only [caseRow, he]; exact hw
      · rw [ht]
        exact hval

/-! ## Checked `Int64` arithmetic -/

open Value

/-- A cell of a typed `Int64` column (`BatchToRowAdapter::extract_value`): MISSING when its
MISSING bit is clear, else NULL when its NULL bit is clear, else the integer. The data of an
absent cell is whatever the column happens to hold. -/
def cellOf (missing null : Bool) (x : Int) : Value :=
  if missing then (if null then .int x else .null) else .missing

/-- `TypedColumn::Int64`: data and the two validity bitmaps. -/
structure IntColumn where
  data : Nat → Int
  null : Nat → Bool
  missing : Nat → Bool

/-- The value of row `i`. -/
def IntColumn.cell (c : IntColumn) (i : Nat) : Value := cellOf (c.missing i) (c.null i) (c.data i)

/-- The exact result of an operation, before the range check. -/
def exactOp : ArithOp → Int → Int → Int
  | .add, x, y => x + y
  | .sub, x, y => x - y
  | .mul, x, y => x * y
  | .div, x, y => x.tdiv y
  | .mod, x, y => x.tmod y

theorem intOp_eq (op : ArithOp) (x y : Int) :
    intOp op x y = if inI64 (exactOp op x y) then some (exactOp op x y) else none := by
  cases op <;> rfl

/-- Whether a row is NULL because an integer is divided or modulo'd by zero. -/
def byZero (op : ArithOp) (y : Int) : Bool := (op == .div || op == .mod) && y == 0

/-- What the first pass stores for a row: the wrapped exact result (`overflowing_add`, …), and
0 where an integer is divided by zero. `wrap` is two's-complement reduction to 64 bits; all
that is used of it is that it leaves an `i64` unchanged. -/
def arithData (wrap : Int → Int) (op : ArithOp) (x y : Int) : Int :=
  if byZero op y then 0 else wrap (exactOp op x y)

/-- The `Int64` arm of `arithmetic` in `batch_kernels/arithmetic.rs` for `n` rows. The first pass fills
every row — also NULL, MISSING and inactive ones, from whatever data they hold — and records
whether any row overflowed. Only then does the second pass look for the first row that is
evaluated (active, present in both operands, not a division by zero) and overflows. -/
def arithColumn (wrap : Int → Int) (op : ArithOp) (a b : IntColumn) (n : Nat)
    (act : Nat → Bool) (fr : Frontier EvalError) : IntColumn × Frontier EvalError :=
  let out : IntColumn :=
    { data := fun i => arithData wrap op (a.data i) (b.data i)
      null := fun i => a.null i && b.null i && !byZero op (b.data i)
      missing := fun i => a.missing i && b.missing i }
  let flagged := (List.range n).any fun i =>
    !byZero op (b.data i) && (intOp op (a.data i) (b.data i)).isNone
  let scan : Nat → Option EvalError := fun i =>
    if (act i && out.null i && out.missing i && (intOp op (a.data i) (b.data i)).isNone) = true
    then some .numericOverflow else none
  (out, if flagged then fr.advance scan else fr)

/-- `Value.arith` on two present integers. -/
theorem arith_int (op : ArithOp) (x y : Int) :
    arith op (.int x) (.int y) =
      if byZero op y then .ok .null
      else match intOp op x y with
        | some r => .ok (.int r)
        | none => .error .numericOverflow := by
  rfl

/-- `Value.arith` when a cell is absent: MISSING if either is MISSING, else NULL. -/
theorem arith_absent (op : ArithOp) (am an bm bn : Bool) (x y : Int)
    (h : (am && bm && (an && bn)) = false) :
    arith op (cellOf am an x) (cellOf bm bn y) = .ok (if am && bm then .null else .missing) := by
  cases am <;> cases bm <;> cases an <;> cases bn <;> first | rfl | cases h

/-- `Value.arith` on two cells, in the terms of the kernel: it fails exactly when both cells
hold integers, the row is not a division by zero and the checked operation overflows, and
otherwise its value is the cell the kernel builds. -/
theorem arith_cell (wrap : Int → Int) (hwrap : ∀ r, inI64 r = true → wrap r = r) (op : ArithOp)
    (am an bm bn : Bool) (x y : Int) :
    arith op (cellOf am an x) (cellOf bm bn y) =
      if (am && bm && (an && bn) && !byZero op y && (intOp op x y).isNone) = true then
        .error .numericOverflow
      else .ok (cellOf (am && bm) (an && bn && !byZero op y) (arithData wrap op x y)) := by
  cases hp : (am && bm && (an && bn)) with
  | false =>
    rw [arith_absent op am an bm bn x y hp]
    cases am <;> cases bm <;> cases an <;> cases bn <;> first | rfl | cases hp
  | true =>
    have ham : am = true := by cases am <;> cases bm <;> cases an <;> cases bn <;> first | rfl | cases hp
    have hbm : bm = true := by cases am <;> cases bm <;> cases an <;> cases bn <;> first | rfl | cases hp
    have han : an = true := by cases am <;> cases bm <;> cases an <;> cases bn <;> first | rfl | cases hp
    have hbn : bn = true := by cases am <;> cases bm <;> cases an <;> cases bn <;> first | rfl | cases hp
    subst ham hbm han hbn
    show arith op (.int x) (.int y) = _
    rw [arith_int]
    cases hz : byZero op y with
    | true => rfl
    | false =>
      rw [intOp_eq]
      cases hr : inI64 (exactOp op x y) with
      | false => rfl
      | true =>
        have hd : arithData wrap op x y = exactOp op x y := by
          unfold arithData
          rw [hz]
          exact hwrap _ hr
        show Except.ok (Value.int (exactOp op x y)) =
          Except.ok (cellOf true true (arithData wrap op x y))
        rw [hd]
        rfl

theorem failure_overflow_ite (C : Bool) (v : Value) :
    failure (if C = true then (Except.error EvalError.numericOverflow : Except EvalError Value)
      else .ok v) = if C = true then some EvalError.numericOverflow else none := by
  cases C <;> rfl

theorem ok_of_overflow_ite (C : Bool) (v : Value)
    (h : failure (if C = true then (Except.error EvalError.numericOverflow : Except EvalError Value)
      else .ok v) = none) :
    (if C = true then (Except.error EvalError.numericOverflow : Except EvalError Value) else .ok v) =
      .ok v := by
  cases C with
  | false => rfl
  | true => cases h

/-- The rows the second pass looks at, as the condition of `arith_cell`. -/
theorem scan_cond (act am an bm bn bz ovf : Bool) :
    (act && (an && bn && !bz) && (am && bm) && ovf) =
      (act && (am && bm && (an && bn) && !bz && ovf)) := by
  cases act <;> cases am <;> cases an <;> cases bm <;> cases bn <;> cases bz <;> cases ovf <;> rfl

/-- When no row of the batch overflowed, the second pass would find nothing. -/
theorem scan_quiet (act am an bm bn bz ovf : Bool) (h : (!bz && ovf) = false) :
    (act && (an && bn && !bz) && (am && bm) && ovf) = false := by
  cases bz <;> cases ovf <;> cases act <;> cases am <;> cases an <;> cases bm <;> cases bn <;>
    first | rfl | cases h

/-- **The checked `Int64` kernel is `arith` on every row.** The kernel moves the frontier to
the first active row on which `Value.arith` of the two cells fails — an overflow of two
present integers — and every active row before it holds `arith`'s value: MISSING when either
operand is, else NULL when either is or an integer is divided by zero, else the exact result.
The wrapped results of rows that are not evaluated raise nothing, and when the first pass
saw no overflow at all the second pass is rightly skipped. -/
theorem arithColumn_spec (wrap : Int → Int) (hwrap : ∀ r, inI64 r = true → wrap r = r)
    (op : ArithOp) (a b : IntColumn) (n : Nat) (act : Nat → Bool) (fr : Frontier EvalError)
    (hn : fr.limit ≤ n) :
    (arithColumn wrap op a b n act fr).2 =
        fr.advance (fun i => if act i then failure (arith op (a.cell i) (b.cell i)) else none) ∧
      ∀ i, i < (arithColumn wrap op a b n act fr).2.limit → act i = true →
        arith op (a.cell i) (b.cell i) = .ok ((arithColumn wrap op a b n act fr).1.cell i) := by
  -- Row by row, the scan sees exactly the failures of `arith`.
  have hpoint : ∀ i,
      (if (act i && (a.null i && b.null i && !byZero op (b.data i)) && (a.missing i && b.missing i) &&
          (intOp op (a.data i) (b.data i)).isNone) = true
        then some EvalError.numericOverflow else none) =
      (if act i then failure (arith op (a.cell i) (b.cell i)) else none) := by
    intro i
    rw [scan_cond]
    show _ = (if act i then failure (arith op (cellOf (a.missing i) (a.null i) (a.data i))
      (cellOf (b.missing i) (b.null i) (b.data i))) else none)
    rw [arith_cell wrap hwrap, failure_overflow_ite]
    cases act i <;>
      cases (a.missing i && b.missing i && (a.null i && b.null i) && !byZero op (b.data i) &&
        (intOp op (a.data i) (b.data i)).isNone) <;> rfl
  have hvalue : ∀ i, failure (arith op (a.cell i) (b.cell i)) = none →
      arith op (a.cell i) (b.cell i) =
        .ok (cellOf (a.missing i && b.missing i) (a.null i && b.null i && !byZero op (b.data i))
          (arithData wrap op (a.data i) (b.data i))) := by
    intro i h
    have hcell : arith op (a.cell i) (b.cell i) =
        arith op (cellOf (a.missing i) (a.null i) (a.data i))
          (cellOf (b.missing i) (b.null i) (b.data i)) := rfl
    rw [hcell, arith_cell wrap hwrap] at h ⊢
    exact ok_of_overflow_ite _ _ h
  have hscan : fr.advance (fun i =>
      if (act i && (a.null i && b.null i && !byZero op (b.data i)) && (a.missing i && b.missing i) &&
          (intOp op (a.data i) (b.data i)).isNone) = true
        then some EvalError.numericOverflow else none) =
      fr.advance (fun i => if act i then failure (arith op (a.cell i) (b.cell i)) else none) :=
    advance_congr fr (fun i _ => hpoint i)
  cases hflag : (List.range n).any fun i =>
      !byZero op (b.data i) && (intOp op (a.data i) (b.data i)).isNone with
  | true =>
    have hres : (arithColumn wrap op a b n act fr).2 =
        fr.advance (fun i => if act i then failure (arith op (a.cell i) (b.cell i)) else none) := by
      simp only [arithColumn, hflag, ite_true]
      exact hscan
    refine ⟨hres, ?_⟩
    intro i hi hact
    rw [hres] at hi
    have hnone := advance_none_below fr _ i hi
    simp only [hact, ite_true] at hnone
    exact hvalue i hnone
  | false =>
    -- No row of the batch overflows, so no evaluated row does.
    have hquiet : ∀ i, i < fr.limit →
        (if act i then failure (arith op (a.cell i) (b.cell i)) else none) = none := by
      intro i hi
      rw [← hpoint i]
      have h : ¬ (!byZero op (b.data i) && (intOp op (a.data i) (b.data i)).isNone) = true :=
        List.any_eq_false.mp hflag i (List.mem_range.mpr (Nat.lt_of_lt_of_le hi hn))
      rw [scan_quiet _ _ _ _ _ _ _ (Bool.eq_false_iff.mpr h)]
      rfl
    have hres : (arithColumn wrap op a b n act fr).2 = fr := by
      simp only [arithColumn, hflag, Bool.false_eq_true, ite_false]
    rw [hres]
    refine ⟨(advance_of_none fr _ hquiet).symm, ?_⟩
    intro i hi hact
    have hnone := hquiet i hi
    simp only [hact, ite_true] at hnone
    exact hvalue i hnone

/-! ## Dictionary-encoded string kernels (`TypedColumn::DictUtf8`)

Models `map_string_unary` (`lower`, `upper`, `trim`, `ltrim`, `rtrim`, `substring`, `char_length`)
in `src/execution/batch_kernels/string.rs`, which evaluates a pure function once per unique dictionary
entry instead of once per row while sharing the `codes`, `null`, and `missing` buffers. -/

/-- A dictionary-encoded string column (`TypedColumn::DictUtf8`). -/
structure DictStrColumn where
  dict : List String
  codes : Nat → Nat
  null : Nat → Bool
  missing : Nat → Bool

/-- Decode row `i` of a `DictStrColumn` (`BatchToRowAdapter::extract_value`). -/
def DictStrColumn.cell (c : DictStrColumn) (i : Nat) : Value :=
  if c.missing i then
    if c.null i then .str (c.dict.getD (c.codes i) "") else .null
  else .missing

/-- Apply a pure string function `f` once to each dictionary entry (`DictUtf8` kernel). -/
def dictMap (f : String → String) (c : DictStrColumn) : DictStrColumn :=
  { c with dict := c.dict.map f }

/-- Row-wise string function application preserving `NULL`, `MISSING`, and non-strings. -/
def utf8MapCell (f : String → String) : Value → Value
  | .str s => .str (f s)
  | v => v

/-- **`DictUtf8` dictionary pushdown equals row-wise string mapping** on every row whose code is
in bounds, preserving `NULL` and `MISSING` identically. -/
theorem dictMap_eq_utf8Map (f : String → String) (c : DictStrColumn) (i : Nat)
    (hbound : c.codes i < c.dict.length) :
    (dictMap f c).cell i = utf8MapCell f (c.cell i) := by
  unfold DictStrColumn.cell dictMap
  cases c.missing i with
  | false => rfl
  | true =>
    cases c.null i with
    | false => rfl
    | true =>
      simp [utf8MapCell, List.getD_eq_getElem?_getD, List.getElem?_map,
        List.getElem?_eq_getElem hbound]

/-! ## Columnar `CAST` kernel (`cast_column`) -/

/-- Columnar `CAST` over a column `col`: skips `NULL` and `MISSING` rows when scanning for
cast errors, then writes each active row's cast value (passing `NULL` and `MISSING` through). -/
def castColumn (castFn : Value → Except EvalError Value) (col : Nat → Value)
    (act : Nat → Bool) (fr : Frontier EvalError) : (Nat → Option Value) × Frontier EvalError :=
  let scan : Nat → Option EvalError := fun i =>
    if act i && !(col i).isAbsent then failure (castFn (col i)) else none
  let fr' := fr.advance scan
  let out : Nat → Option Value := fun i =>
    if act i then
      if (col i).isAbsent then some (col i) else okValue (castFn (col i))
    else none
  (out, fr')

/-- **Columnar `CAST` matches row-wise `castFn`** whenever `castFn` passes `NULL` and `MISSING`
through (`castValue` in `Logq.Query`): skipping absent cells in the error scan finds the exact
first failing active row, and every active row before the frontier holds `castFn (col i)`. -/
theorem castColumn_spec (castFn : Value → Except EvalError Value)
    (hNull : castFn .null = .ok .null) (hMissing : castFn .missing = .ok .missing)
    (col : Nat → Value) (act : Nat → Bool) (fr : Frontier EvalError) :
    Meets (fun i => castFn (col i)) act fr (castColumn castFn col act fr).1
      (castColumn castFn col act fr).2 := by
  have hpoint : ∀ i,
      (if act i && !(col i).isAbsent then failure (castFn (col i)) else none) =
      (if act i then failure (castFn (col i)) else none) := by
    intro i
    cases act i with
    | false => rfl
    | true =>
      cases hci : col i with
      | null => simp [Value.isAbsent, hNull, failure]
      | missing => simp [Value.isAbsent, hMissing, failure]
      | int _ | float _ | bool _ | str _ => simp [Value.isAbsent]
  have hfr : (castColumn castFn col act fr).2 =
      fr.advance (fun i => if act i then failure (castFn (col i)) else none) :=
    advance_congr fr (fun i _ => hpoint i)
  refine ⟨hfr, ?_⟩
  intro i hi hact
  rw [hfr] at hi
  have hnone := advance_none_below fr (fun i => if act i then failure (castFn (col i)) else none) i hi
  simp only [hact, ite_true] at hnone
  obtain ⟨v, hv, hok⟩ := ok_of_failure_none hnone
  refine ⟨v, hv, ?_⟩
  simp only [castColumn, hact, ite_true]
  cases hci : col i with
  | null =>
    rw [hci] at hv
    rw [hNull] at hv
    cases hv
    simp [Value.isAbsent]
  | missing =>
    rw [hci] at hv
    rw [hMissing] at hv
    cases hv
    simp [Value.isAbsent]
  | int _ | float _ | bool _ | str _ =>
    rw [hci] at hok
    simp [Value.isAbsent, hok]

/-! ## Merging disjoint `CASE` branch pieces (`merge_branch_pieces`) -/

/-- Merge a list of `(mask, column)` branch pieces into a single output column, returning the
value from the first matching piece (or `defaultVal` when no piece claims row `i`). -/
def mergePieces (pieces : List ((Nat → Bool) × (Nat → Value))) (defaultVal : Value) (i : Nat) : Value :=
  match pieces with
  | [] => defaultVal
  | (m, v) :: rest => if m i then v i else mergePieces rest defaultVal i

/-- Two branch piece lists are pairwise disjoint if no row `i` is claimed by two distinct pieces. -/
def DisjointPieces (pieces : List ((Nat → Bool) × (Nat → Value))) : Prop :=
  pieces.Pairwise fun a b => ∀ i, !(a.1 i && b.1 i)

/-- **Disjoint branch merge specification**: when branch masks are pairwise disjoint, any piece
`(m, v)` in `pieces` that claims row `i` (`m i = true`) determines `mergePieces pieces defaultVal i = v i`,
regardless of its position in `pieces`. -/
theorem mergeBranches_spec (pieces : List ((Nat → Bool) × (Nat → Value))) (defaultVal : Value)
    (hdisj : DisjointPieces pieces) (p : (Nat → Bool) × (Nat → Value))
    (hmem : p ∈ pieces) (i : Nat) (hclaim : p.1 i = true) :
    mergePieces pieces defaultVal i = p.2 i := by
  induction pieces with
  | nil => cases hmem
  | cons q rest ih =>
    rcases List.pairwise_cons.mp hdisj with ⟨hq_rest, hrest_disj⟩
    rcases List.mem_cons.mp hmem with rfl | hmem_rest
    · simp [mergePieces, hclaim]
    · have hnot := hq_rest p hmem_rest i
      have hqf : q.1 i = false := by
        cases hq : q.1 i with
        | false => rfl
        | true => simp [hq, hclaim] at hnot
      simp only [mergePieces, hqf, Bool.false_eq_true, ite_false]
      exact ih hrest_disj hmem_rest

/-- **Order independence of disjoint branch merging**: scattering pairwise-disjoint branch
pieces into an output column yields the exact same value on every row `i` under any permutation
of the pieces (including rows claimed by no piece, which stay `defaultVal`). -/
theorem mergePieces_disjoint_perm (ps qs : List ((Nat → Bool) × (Nat → Value))) (defaultVal : Value)
    (hperm : ps.Perm qs) (hdisj : DisjointPieces ps) (i : Nat) :
    mergePieces ps defaultVal i = mergePieces qs defaultVal i := by
  have hdisj_q : DisjointPieces qs := by
    unfold DisjointPieces at hdisj ⊢
    exact hdisj.perm hperm (fun {a b} hab j => by
      have h := hab j
      cases ha : a.1 j <;> cases hb : b.1 j <;> simp_all)
  by_cases hex : ∃ p ∈ ps, p.1 i = true
  · rcases hex with ⟨p, hmp, hpi⟩
    have hmq : p ∈ qs := hperm.subset hmp
    rw [mergeBranches_spec ps defaultVal hdisj p hmp i hpi,
        mergeBranches_spec qs defaultVal hdisj_q p hmq i hpi]
  · have hnone : ∀ (xs : List ((Nat → Bool) × (Nat → Value))),
        (∀ p ∈ xs, p.1 i = false) → mergePieces xs defaultVal i = defaultVal := by
      intro xs hx
      induction xs with
      | nil => rfl
      | cons x xs ih =>
        simp only [mergePieces, hx x List.mem_cons_self, Bool.false_eq_true, ite_false]
        exact ih (fun y hy => hx y (List.mem_cons_of_mem _ hy))
    have hps_f : ∀ p ∈ ps, p.1 i = false := by
      intro p hmp
      cases hp : p.1 i with
      | false => rfl
      | true => exact absurd ⟨p, hmp, hp⟩ hex
    have hqs_f : ∀ p ∈ qs, p.1 i = false := fun p hmq => hps_f p (hperm.symm.subset hmq)
    rw [hnone ps hps_f, hnone qs hqs_f]

end Kernel
end Logq
