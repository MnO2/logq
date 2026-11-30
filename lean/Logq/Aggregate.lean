import Logq.Value

/-!
# Aggregation and parallel merging

A model of `AccumulatorState` (`src/execution/types.rs`) for COUNT(*), COUNT, SUM, AVG, MIN
and MAX, of grouping by key, and of the merge that combines worker-local partial states
(`PartialAggregateState::merge` and `merge_accumulator`, `src/execution/batch_groupby.rs`;
`ParallelAggregateStream`, `src/execution/parallel.rs`).

SUM and AVG accumulate in a number type `σ`: f64 (`Float`) when the model executes, as in
Rust, and an arbitrary associative type with a zero in the theorems (in particular exact
`Int` or `Rat` arithmetic). Floating-point addition is not associative, so a parallel SUM of
floats can differ from the sequential one in the last bits of the f64 accumulator; see
`docs/verification.md`.

## Results

* `foldAcc_append`: accumulating `xs ++ ys` equals merging the states of `xs` and of `ys`,
  including the error (a type error in either part is the same error).
* `groupAcc_append`, `groupAcc_chunks` (in `Logq.GroupMerge`): the same for grouping: the
  groups of `xs ++ ys` are the merge of the groups of `xs` and of `ys`, with the same keys,
  representative key values, accumulators and order of first occurrence; so merging the
  chunk states of any split in task order gives the sequential result.
* `minMerge_not_sequential`: MIN over values of incomparable types cannot be merged this way;
  logq therefore plans parallel aggregation only for COUNT, SUM and AVG
  (`merge_accumulator` rejects the others).
* NULL/MISSING policies: COUNT skips both, SUM/AVG/MIN/MAX skip both, an empty SUM or AVG is
  NULL, COUNT(*) counts rows.
-/

namespace Logq

open Value

/-- The number type of SUM/AVG accumulators and how values enter it. -/
structure SumOps (σ : Type) where
  zero : σ
  add : σ → σ → σ
  /-- `i as f64` -/
  ofInt : Int → σ
  /-- `f as f64` -/
  ofF32 : UInt32 → σ

/-- The laws under which partial sums may be merged. -/
structure SumOps.Lawful {σ : Type} (ops : SumOps σ) : Prop where
  add_assoc : ∀ a b c, ops.add (ops.add a b) c = ops.add a (ops.add b c)
  zero_add : ∀ a, ops.add ops.zero a = a
  add_zero : ∀ a, ops.add a ops.zero = a

/-- The f64 accumulator used by the executable model, as in Rust (`f64` sums of exactly
converted `i32` and `f32` values). -/
def f64Ops : SumOps Float where
  zero := 0.0
  add := (· + ·)
  ofInt := Float.ofInt
  ofF32 := fun b => (Float32.ofBits b).toFloat

/-- Exact integer accumulation; lawful. (Floats are mapped to their integer part in units of
`2^-149`, i.e. exactly scaled.) -/
def intOps : SumOps Int where
  zero := 0
  add := (· + ·)
  ofInt := fun i => i * scale149
  ofF32 := fun b => (f32Scaled b).getD 0

theorem intOps_lawful : intOps.Lawful := ⟨Int.add_assoc, Int.zero_add, Int.add_zero⟩

/-- The aggregate functions of the reference fragment. -/
inductive AggKind where
  | countStar | count | sum | avg | min | max
  deriving Repr, DecidableEq, Inhabited

/-- `AccumulatorState` for the modelled aggregates. -/
inductive Acc (σ : Type) where
  | countStar (n : Nat)
  | count (n : Nat)
  | sum (s : Option σ)
  | avg (s : σ) (n : Nat)
  | min (v : Option Value)
  | max (v : Option Value)

namespace Acc

variable {σ : Type} (ops : SumOps σ)

/-- `AccumulatorState::new`. -/
def init : AggKind → Acc σ
  | .countStar => .countStar 0
  | .count => .count 0
  | .sum => .sum none
  | .avg => .avg ops.zero 0
  | .min => .min none
  | .max => .max none

/-- The f64 image of a numeric value; `none` for every other value (`InvalidType`). -/
def numeric (v : Value) : Option σ :=
  match v with
  | .int i => some (ops.ofInt i)
  | .float b => some (ops.ofF32 b)
  | _ => none

/-- Add to an optional running sum (`Sum(None)` starts at the first value, not at zero). -/
def addOpt (s : Option σ) (x : σ) : σ :=
  match s with
  | none => x
  | some s => ops.add s x

/-- The MIN update: keep the current value unless the new one is strictly smaller
(`value_less_than`); the first of incomparable values wins. -/
def minOpt (c : Option Value) (v : Value) : Value :=
  match c with
  | none => v
  | some c => if lessThan v c then v else c

/-- The MAX update. -/
def maxOpt (c : Option Value) (v : Value) : Value :=
  match c with
  | none => v
  | some c => if lessThan c v then v else c

/-- `AccumulatorState::accumulate` (and `accumulate_row` for COUNT(*), whose argument is
ignored): MISSING is always skipped; NULL is skipped by COUNT, SUM, AVG, MIN and MAX; SUM and
AVG reject non-numbers; MIN and MAX keep the first of incomparable values. -/
def step (a : Acc σ) (v : Value) : Except EvalError (Acc σ) :=
  match a with
  | .countStar n => .ok (.countStar (n + 1))
  | .count n => .ok (.count (if v.isAbsent then n else n + 1))
  | .sum s =>
    if v.isAbsent then .ok (.sum s) else
    match numeric ops v with
    | none => .error .invalidType
    | some x => .ok (.sum (some (addOpt ops s x)))
  | .avg s n =>
    if v.isAbsent then .ok (.avg s n) else
    match numeric ops v with
    | none => .error .invalidType
    | some x => .ok (.avg (ops.add s x) (n + 1))
  | .min c => .ok (.min (if v.isAbsent then c else some (minOpt c v)))
  | .max c => .ok (.max (if v.isAbsent then c else some (maxOpt c v)))

/-- Combine two optional partial sums (`merge_accumulator`, SUM arm). -/
def combine (a b : Option σ) : Option σ :=
  match a, b with
  | a, none => a
  | none, some y => some y
  | some x, some y => some (ops.add x y)

/-- `merge_accumulator`: combines the state of an earlier chunk (`a`) with that of a later one
(`b`). Only COUNT(*), COUNT, SUM and AVG are merged by the engine; MIN is included to show why
(`minMerge_not_sequential`). -/
def merge : Acc σ → Acc σ → Acc σ
  | .countStar m, .countStar n => .countStar (m + n)
  | .count m, .count n => .count (m + n)
  | .sum a, .sum b => .sum (combine ops a b)
  | .avg s m, .avg t n => .avg (ops.add s t) (m + n)
  | .min a, .min none => .min a
  | .min a, .min (some y) => .min (some (minOpt a y))
  | .max a, .max none => .max a
  | .max a, .max (some y) => .max (some (maxOpt a y))
  | a, _ => a

/-- `foldlM` of `step`. -/
def foldAcc (a : Acc σ) (vs : List Value) : Except EvalError (Acc σ) := vs.foldlM (step ops) a

/-- The aggregates whose partial states the engine merges. -/
def Mergeable : Acc σ → Prop
  | .countStar _ | .count _ | .sum _ | .avg _ _ => True
  | _ => False

/-- Same-kind mergeable states. -/
def SameKind : Acc σ → Acc σ → Prop
  | .countStar _, .countStar _ | .count _, .count _ | .sum _, .sum _ | .avg _ _, .avg _ _ => True
  | _, _ => False

theorem step_sameKind {a a' : Acc σ} {v : Value} (h : step ops a v = .ok a') (hm : Mergeable a) :
    SameKind a a' := by
  cases a with
  | countStar n => simp only [step] at h; cases h; trivial
  | count n => simp only [step] at h; cases h; trivial
  | sum s =>
    simp only [step] at h
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at h; cases h; trivial
    · simp only [hv, Bool.false_eq_true, ite_false] at h
      cases hn : numeric ops v <;> rw [hn] at h <;> cases h; trivial
  | avg s n =>
    simp only [step] at h
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at h; cases h; trivial
    · simp only [hv, Bool.false_eq_true, ite_false] at h
      cases hn : numeric ops v <;> rw [hn] at h <;> cases h; trivial
  | min c => exact absurd hm id
  | max c => exact absurd hm id

theorem sameKind_refl {a : Acc σ} (h : Mergeable a) : SameKind a a := by
  cases a <;> simp_all [SameKind, Mergeable]

theorem sameKind_mergeable {a b : Acc σ} (h : SameKind a b) : Mergeable b := by
  cases a <;> cases b <;> simp_all [SameKind, Mergeable]

theorem sameKind_trans {a b c : Acc σ} (h1 : SameKind a b) (h2 : SameKind b c) : SameKind a c := by
  cases a <;> cases b <;> cases c <;> simp_all [SameKind]

theorem combine_addOpt (hl : ops.Lawful) (a b : Option σ) (x : σ) :
    some (addOpt ops (combine ops a b) x) = combine ops a (some (addOpt ops b x)) := by
  cases a <;> cases b <;> simp [combine, addOpt, hl.add_assoc]

/-- Merging, then stepping the merged state, is stepping the later state, then merging: the
accumulator update commutes with the merge. -/
theorem merge_step (hl : ops.Lawful) (a b b' : Acc σ) (v : Value) (hk : SameKind a b)
    (hb : step ops b v = .ok b') : step ops (merge ops a b) v = .ok (merge ops a b') := by
  cases a <;> cases b <;> simp only [SameKind] at hk
  · simp only [step] at hb; cases hb; simp only [merge, step, Nat.add_assoc]
  · simp only [step] at hb; cases hb; simp only [merge, step]
    by_cases hv : v.isAbsent = true <;> simp [hv]; omega
  · rename_i s t
    simp only [step] at hb
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at hb; cases hb; simp [merge, step, hv]
    · simp only [hv, Bool.false_eq_true, ite_false] at hb
      cases hn : numeric ops v with
      | none => rw [hn] at hb; cases hb
      | some x =>
        rw [hn] at hb; cases hb
        simp only [merge, step, hv, Bool.false_eq_true, ite_false, hn]
        rw [combine_addOpt ops hl]
  · rename_i s m t n
    simp only [step] at hb
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at hb; cases hb; simp [merge, step, hv]
    · simp only [hv, Bool.false_eq_true, ite_false] at hb
      cases hn : numeric ops v with
      | none => rw [hn] at hb; cases hb
      | some x =>
        rw [hn] at hb; cases hb
        simp only [merge, step, hv, Bool.false_eq_true, ite_false, hn, hl.add_assoc, Nat.add_assoc]

/-- A failing step fails the same way after a merge: the error depends only on the value. -/
theorem merge_step_error (a b : Acc σ) (v : Value) (e : EvalError) (hk : SameKind a b)
    (hb : step ops b v = .error e) : step ops (merge ops a b) v = .error e := by
  cases a <;> cases b <;> simp only [SameKind] at hk
  · simp [step] at hb
  · simp [step] at hb
  · simp only [step] at hb ⊢
    simp only [merge]
    by_cases hv : v.isAbsent = true
    · simp [hv] at hb
    · simp only [hv, Bool.false_eq_true, ite_false] at hb ⊢
      cases hn : numeric ops v <;> rw [hn] at hb <;> simp_all
  · simp only [step] at hb ⊢
    simp only [merge]
    by_cases hv : v.isAbsent = true
    · simp [hv] at hb
    · simp only [hv, Bool.false_eq_true, ite_false] at hb ⊢
      cases hn : numeric ops v <;> rw [hn] at hb <;> simp_all

/-- The initial state is a right identity of the merge. -/
theorem merge_init (hl : ops.Lawful) (a b : Acc σ) (hk : SameKind a b)
    (hb : ∃ k, b = init ops k) : merge ops a b = a := by
  obtain ⟨k, rfl⟩ := hb
  cases a <;> cases k <;> simp_all [SameKind, init, merge, combine, hl.add_zero]

/-- The kind is preserved along a fold. -/
theorem foldAcc_sameKind (zs : List Value) (c c' : Acc σ) (hc : Mergeable c)
    (h : foldAcc ops c zs = .ok c') : SameKind c c' := by
  induction zs generalizing c with
  | nil =>
    have hc' : c = c' := by
      have : foldAcc ops c [] = .ok c := rfl
      rw [this] at h; cases h; rfl
    subst hc'
    exact sameKind_refl hc
  | cons z zs ih =>
    simp only [foldAcc, List.foldlM_cons] at h
    rcases hs : step ops c z with e | c1
    · rw [hs] at h; cases h
    · rw [hs] at h
      have h1 := step_sameKind ops hs hc
      exact sameKind_trans h1 (ih c1 (sameKind_mergeable h1) h)

/-- From any state, accumulating `ys` equals merging that state with the accumulation of `ys`
from a fresh state of the same kind. -/
theorem foldAcc_from (hl : ops.Lawful) (ys : List Value) (a b : Acc σ) (hk : SameKind a b) :
    foldAcc ops (merge ops a b) ys = (foldAcc ops b ys).map (merge ops a) := by
  induction ys generalizing b with
  | nil => rfl
  | cons v vs ih =>
    simp only [foldAcc, List.foldlM_cons]
    rcases hs : step ops b v with e | b'
    · rw [merge_step_error ops a b v e hk hs]; rfl
    · rw [merge_step ops hl a b b' v hk hs]
      exact ih b' (sameKind_trans hk (step_sameKind ops hs (sameKind_mergeable hk)))

/-- **Accumulating a concatenation is merging the parts.** For COUNT(*), COUNT, SUM and AVG
with lawful addition, accumulating `xs ++ ys` from the initial state gives the merge of the
state after `xs` and the state after `ys`; if either part contains a value of the wrong type,
both fail with the same error, the first one in input order. -/
theorem foldAcc_append (hl : ops.Lawful) (k : AggKind) (hk : k ≠ .min ∧ k ≠ .max)
    (xs ys : List Value) :
    foldAcc ops (init ops k) (xs ++ ys) =
      (foldAcc ops (init ops k) xs).bind fun a =>
        (foldAcc ops (init ops k) ys).map fun b => merge ops a b := by
  have hm : Mergeable (init ops k : Acc σ) := by
    cases k <;> simp [init, Mergeable] <;> first | exact hk.1 rfl | exact hk.2 rfl
  have hfold : foldAcc ops (init ops k) (xs ++ ys) =
      (foldAcc ops (init ops k) xs).bind fun a => foldAcc ops a ys := by
    simp only [foldAcc, List.foldlM_append]; rfl
  rw [hfold]
  rcases hx : foldAcc ops (init ops k) xs with e | a
  · rfl
  · simp only [Except.bind]
    have hka : SameKind (init ops k) a := foldAcc_sameKind ops xs _ a hm hx
    have hk' : SameKind a (init ops k) := by
      cases a <;> cases k <;> simp_all [SameKind, init]
    have := foldAcc_from ops hl ys a (init ops k) hk'
    rw [merge_init ops hl a (init ops k) hk' ⟨k, rfl⟩] at this
    exact this

/-- COUNT(e), SUM, AVG, MIN and MAX ignore NULL and MISSING arguments. -/
theorem step_absent (a : Acc σ) (v : Value) (hv : v.isAbsent = true)
    (ha : ∀ n, a ≠ .countStar n) : step ops a v = .ok a := by
  cases a with
  | countStar n => exact absurd rfl (ha n)
  | _ => simp [step, hv]

/-- COUNT(*) counts every row, whatever its argument. -/
theorem foldAcc_countStar (n : Nat) (vs : List Value) :
    foldAcc ops (.countStar n) vs = .ok (.countStar (n + vs.length)) := by
  induction vs generalizing n with
  | nil => rfl
  | cons v vs ih =>
    have : foldAcc ops (.countStar n) (v :: vs) = foldAcc ops (.countStar (n + 1)) vs := rfl
    rw [this, ih (n + 1)]; simp only [List.length_cons]; congr 2; omega

/-- COUNT(e) counts the arguments that are neither NULL nor MISSING. -/
theorem foldAcc_count (n : Nat) (vs : List Value) :
    foldAcc ops (.count n) vs = .ok (.count (n + (vs.filter (fun v => !v.isAbsent)).length)) := by
  induction vs generalizing n with
  | nil => rfl
  | cons v vs ih =>
    have : foldAcc ops (.count n) (v :: vs) =
        foldAcc ops (.count (if v.isAbsent then n else n + 1)) vs := rfl
    rw [this]
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true, List.filter_cons, Bool.not_true, Bool.false_eq_true, ite_false]
      exact ih n
    · simp only [hv, Bool.false_eq_true, ite_false, List.filter_cons, Bool.not_false, ite_true,
        List.length_cons]
      rw [ih (n + 1)]; congr 2; omega

/-- SUM over arguments that are all NULL or MISSING stays empty and finalises to NULL. -/
theorem foldAcc_sum_absent (vs : List Value) (h : ∀ v ∈ vs, v.isAbsent = true) :
    foldAcc ops (.sum none) vs = .ok (.sum none) := by
  induction vs with
  | nil => rfl
  | cons v vs ih =>
    simp only [foldAcc, List.foldlM_cons] at ih ⊢
    rw [step_absent ops _ v (h v (List.mem_cons_self ..)) (by intro n h; cases h)]
    exact ih (fun w hw => h w (List.mem_cons_of_mem _ hw))

end Acc

/-! ## MIN and MAX are not merged -/

/-- With values of incomparable types, merging MIN states of two chunks differs from the
sequential MIN: `[3] ++ ["s", 1]` gives `1` sequentially but `3` when merged, because `"s"`
is neither below nor above `3` and `1`. The engine accordingly plans worker-local aggregation
only for COUNT, SUM and AVG. -/
theorem minMerge_not_sequential :
    let xs : List Value := [.int 3]
    let ys : List Value := [.str "s", .int 1]
    Acc.foldAcc intOps (Acc.init intOps .min) (xs ++ ys) = .ok (.min (some (.int 1))) ∧
      ((Acc.foldAcc intOps (Acc.init intOps .min) xs).bind fun a =>
        (Acc.foldAcc intOps (Acc.init intOps .min) ys).map fun b => Acc.merge intOps a b)
        = .ok (.min (some (.int 3))) := by
  constructor <;> rfl

/-! ## Grouping -/

/-- Two values fall into the same group exactly when they are equal as Rust values. -/
theorem gkey_eq_iff (a b : Value) : gkey a = gkey b ↔ eqv a b = true := by
  simp [eqv]

/-- A group: its key, the key values of its first row (what the output shows), and one
accumulator per aggregate. -/
structure Group (σ : Type) where
  key : List GKey
  rep : List Value
  accs : List (Acc σ)

namespace Group

variable {σ : Type} (ops : SumOps σ)

/-- Apply one row's aggregate arguments to the accumulators. -/
def stepAll (accs : List (Acc σ)) (args : List Value) : Except EvalError (List (Acc σ)) :=
  (accs.zip args).mapM fun (a, v) => Acc.step ops a v

/-- Insert one row into an insertion-ordered list of groups (the `index` hash map plus the
`groups` vector of `PartialAggregateState`, or the row `GroupByStream`). -/
def insertRow (kinds : List AggKind) (gs : List (Group σ)) (row : List Value × List Value) :
    Except EvalError (List (Group σ)) :=
  let k := row.1.map gkey
  match gs.findIdx? (·.key == k) with
  | some i =>
    match gs[i]? with
    | some g =>
      match stepAll ops g.accs row.2 with
      | .ok accs => .ok (gs.set i { g with accs := accs })
      | .error e => .error e
    | none => .ok gs
  | none =>
    match stepAll ops (kinds.map (Acc.init ops)) row.2 with
    | .ok accs => .ok (gs ++ [⟨k, row.1, accs⟩])
    | .error e => .error e

/-- Group a list of evaluated rows (key values, aggregate arguments). -/
def groupAcc (kinds : List AggKind) (rows : List (List Value × List Value)) :
    Except EvalError (List (Group σ)) :=
  rows.foldlM (insertRow ops kinds) []

/-- `PartialAggregateState::merge`: groups of the later chunk that already exist are merged
into them accumulator by accumulator; new groups are appended in their order. -/
def mergeGroups (gs hs : List (Group σ)) : List (Group σ) :=
  hs.foldl (fun acc h =>
    match acc.findIdx? (·.key == h.key) with
    | some i =>
      match acc[i]? with
      | some g => acc.set i { g with accs := (g.accs.zip h.accs).map fun (a, b) => Acc.merge ops a b }
      | none => acc
    | none => acc ++ [h]) gs

end Group

end Logq
