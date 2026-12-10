import Logq.Value

/-!
# Aggregation and parallel merging

A model of `AccumulatorState` (`src/execution/types/accumulator/mod.rs`) for COUNT(*), COUNT, SUM, AVG, MIN,
MAX, FIRST and LAST, of grouping by key, and of the merge that combines worker-local partial
states (`PartialAggregateState::merge` and `merge_accumulator`, `src/execution/batch_groupby/`;
`MorselAggregateStream`, `src/execution/pipeline/aggregate_sink.rs`).

SUM and AVG accumulate in a number type `σ`: exact Kulisch binary64 superaccumulator (`ExactSum`)
when the model executes, as in Rust (`ExactFloatSum`), and an arbitrary associative type with a
zero in the theorems (in particular exact `Int` or `Rat` arithmetic). Because exact summation is
associative and commutative (`exactSumOps_lawful`, `exactSumOps_comm`), parallel SUM and AVG
produce identical binary64 bits regardless of partitioning; see `docs/verification.md`.

## Family-partitioned MIN and MAX

A naive single-value `Option Value` state cannot merge parallel MIN/MAX chunks over dynamic
heterogeneous inputs (`minMerge_not_sequential`: `[3] ++ ["s", 1]` gives `1` sequentially,
but naive merging gives `3`). Keeping the first seen `ValueFamily` together with one extremum
slot per comparable family (`ExtremumState`, matching Rust's `ExtremumState` in
`src/execution/types/accumulator/exact_sum.rs`) forms an exact associative monoid whose finalization equals
sequential MIN/MAX on every heterogeneous stream (`ExtremumState.finalize_fold_eq_seq`,
`ExtremumState.merge_step`).

## Results

* `ExtremumState.merge_step`, `ExtremumState.finalize_fold_eq_seq`: family-partitioned partial
  MIN/MAX commutes with chunk merging and finalizes to the exact sequential MIN/MAX on all
  inputs (including mixed Int/Float ties, `-0.0`/`0.0`, NaN, and heterogeneous type families).
* `foldAcc_append`: for ALL eight aggregates (COUNT(*), COUNT, SUM, AVG, MIN, MAX, FIRST,
  LAST), accumulating `xs ++ ys` equals merging the states of `xs` and of `ys`, including the
  exact error.
* `groupAcc_append`, `groupAcc_chunks`, `groupAcc_chunks_partitioned` (in `Logq.GroupMerge`):
  the same for whole grouping states, in task order or via partitioned parallel merge.
* `minMerge_not_sequential`: naive single-slot MIN merging is unsound on heterogeneous inputs
  (motivating `ExtremumState`).
* NULL/MISSING policies: COUNT skips both, SUM/AVG/MIN/MAX/FIRST/LAST skip both, an empty
  SUM/AVG/MIN/MAX/FIRST/LAST is NULL, COUNT(*) counts rows.
-/

namespace Logq

open Value

/-- The number type of float SUM/AVG accumulators and how values enter it. -/
structure SumOps (σ : Type) where
  zero : σ
  add : σ → σ → σ
  /-- `i as f64` -/
  ofInt : Int → σ
  /-- `f` (binary64 bit pattern) -/
  ofF64 : UInt64 → σ

/-- The laws under which partial sums may be merged (associative monoid + integer homomorphism
so promoting an exact integer subtotal to `σ` commutes with parallel merging). -/
structure SumOps.Lawful {σ : Type} (ops : SumOps σ) : Prop where
  add_assoc : ∀ a b c, ops.add (ops.add a b) c = ops.add a (ops.add b c)
  zero_add : ∀ a, ops.add ops.zero a = a
  add_zero : ∀ a, ops.add a ops.zero = a
  ofInt_add : ∀ a b, ops.ofInt (a + b) = ops.add (ops.ofInt a) (ops.ofInt b)

/-- Exact order-independent IEEE-754 binary64 sum accumulator matching Rust's
`ExactFloatSum` (`src/execution/types/accumulator/exact_sum.rs`): finite `f64` and integer
summands are tracked exactly in units of `2^-1074` (`scaled : Int`), while IEEE-754 non-finite
flags (`posInf`, `negInf`, `nan`) and signed-zero tracking (`allNegZero`) form a commutative,
associative monoid. -/
structure ExactSum where
  scaled : Int
  posInf : Bool
  negInf : Bool
  nan : Bool
  allNegZero : Bool
  deriving DecidableEq, Repr, Inhabited

namespace ExactSum

def zero : ExactSum := ⟨0, false, false, false, true⟩

def add (a b : ExactSum) : ExactSum :=
  ⟨a.scaled + b.scaled,
   a.posInf || b.posInf,
   a.negInf || b.negInf,
   a.nan || b.nan,
   a.allNegZero && b.allNegZero⟩

def ofInt (i : Int) : ExactSum :=
  ⟨i * scale1074, false, false, false, false⟩

def ofF64 (b : UInt64) : ExactSum :=
  if f64IsNaN b then ⟨0, false, false, true, false⟩
  else if f64IsInf b then
    if f64Sign b then ⟨0, false, true, false, false⟩
    else ⟨0, true, false, false, false⟩
  else if f64Mag b == 0 then
    ⟨0, false, false, false, f64Sign b⟩
  else
    ⟨if f64Sign b then -(f64Mag b : Int) else (f64Mag b : Int), false, false, false, false⟩

/-- Round the exact real sum (`scaled · 2^-1074`) to IEEE-754 binary64 round-to-nearest-even,
matching `ExactFloatSum::to_f64` in Rust bit-for-bit. -/
def toF64Bits (s : ExactSum) : UInt64 :=
  if s.nan || (s.posInf && s.negInf) then f64CanonicalNaN
  else if s.posInf then 0x7FF0000000000000
  else if s.negInf then 0xFFF0000000000000
  else if s.scaled == 0 then
    if s.allNegZero then 0x8000000000000000 else 0
  else
    let neg := s.scaled < 0
    let signBit : UInt64 := if neg then 0x8000000000000000 else 0
    let mag : Nat := s.scaled.natAbs
    let msb : Nat := Nat.log2 mag
    if msb < 52 then
      signBit ||| UInt64.ofNat mag
    else
      let shift := msb - 52
      let q := mag >>> shift
      let rem := mag % (1 <<< shift)
      let half := 1 <<< (shift - 1)
      let roundUp := shift > 0 && (rem > half || (rem == half && q % 2 == 1))
      let q1 := if roundUp then q + 1 else q
      let (sig, shift1) :=
        if q1 == (1 <<< 53) then (q1 >>> 1, shift + 1) else (q1, shift)
      let expBits := shift1 + 1
      if expBits >= 2047 then
        if neg then 0xFFF0000000000000 else 0x7FF0000000000000
      else
        signBit ||| (UInt64.ofNat expBits <<< 52) ||| UInt64.ofNat (sig - (1 <<< 52))

end ExactSum

/-- Exact order-independent float/int `SumOps` used by the executable model and Rust's
exact `SumState`. -/
def exactSumOps : SumOps ExactSum where
  zero := ExactSum.zero
  add := ExactSum.add
  ofInt := ExactSum.ofInt
  ofF64 := ExactSum.ofF64

theorem exactSumOps_lawful : exactSumOps.Lawful where
  add_assoc a b c := by
    cases a; cases b; cases c
    simp [exactSumOps, ExactSum.add, Int.add_assoc, Bool.or_assoc, Bool.and_assoc]
  zero_add a := by
    cases a
    simp [exactSumOps, ExactSum.zero, ExactSum.add]
  add_zero a := by
    cases a
    simp [exactSumOps, ExactSum.zero, ExactSum.add]
  ofInt_add a b := by
    simp [exactSumOps, ExactSum.ofInt, ExactSum.add, Int.add_mul]

theorem exactSumOps_comm (a b : ExactSum) : exactSumOps.add a b = exactSumOps.add b a := by
  cases a; cases b
  simp [exactSumOps, ExactSum.add, Int.add_comm, Bool.or_comm, Bool.and_comm]

/-- Legacy naive f64 accumulator (retained for reference; the executable model uses `exactSumOps`). -/
def f64Ops : SumOps Float where
  zero := 0.0
  add := (· + ·)
  ofInt := Float.ofInt
  ofF64 := Float.ofBits

/-- Exact integer accumulation; lawful. (Finite floats are mapped to their exact value in units of
`2^-1074`.) -/
def intOps : SumOps Int where
  zero := 0
  add := (· + ·)
  ofInt := fun i => i * scale1074
  ofF64 := fun b => match f64NumKey b with | .fin z => z | _ => 0

theorem intOps_lawful : intOps.Lawful :=
  ⟨Int.add_assoc, Int.zero_add, Int.add_zero, fun a b => Int.add_mul a b scale1074⟩

/-- Running state for `SUM`: exact integer subtotal while only `Int64` values have been seen
(`i128` in Rust, checked `inI64` on finalize), promoting to `σ` (`f64`) on the first float. -/
inductive SumState (σ : Type) where
  | empty
  | intOnly (s : Int)
  | float (s : σ)

namespace SumState

variable {σ : Type} (ops : SumOps σ)

def addInt : SumState σ → Int → SumState σ
  | .empty, i => .intOnly i
  | .intOnly s, i => .intOnly (s + i)
  | .float s, i => .float (ops.add s (ops.ofInt i))

def addF64 : SumState σ → UInt64 → SumState σ
  | .empty, b => .float (ops.ofF64 b)
  | .intOnly s, b => .float (ops.add (ops.ofInt s) (ops.ofF64 b))
  | .float s, b => .float (ops.add s (ops.ofF64 b))

def combine : SumState σ → SumState σ → SumState σ
  | a, .empty => a
  | .empty, b => b
  | .intOnly a, .intOnly b => .intOnly (a + b)
  | .intOnly a, .float b => .float (ops.add (ops.ofInt a) b)
  | .float a, .intOnly b => .float (ops.add a (ops.ofInt b))
  | .float a, .float b => .float (ops.add a b)

theorem combine_empty (a : SumState σ) : combine ops a .empty = a := by
  cases a <;> rfl

theorem combine_addInt (hl : ops.Lawful) (a b : SumState σ) (i : Int) :
    addInt ops (combine ops a b) i = combine ops a (addInt ops b i) := by
  cases a <;> cases b <;> simp [combine, addInt, Int.add_assoc, hl.add_assoc, hl.ofInt_add]

theorem combine_addF64 (hl : ops.Lawful) (a b : SumState σ) (f : UInt64) :
    addF64 ops (combine ops a b) f = combine ops a (addF64 ops b f) := by
  cases a <;> cases b <;> simp [combine, addF64, hl.add_assoc, hl.ofInt_add]

end SumState

/-! ## Family-partitioned MIN / MAX state -/

/-- The MIN update: keep the current value unless the new one is strictly smaller
(`value_less_than`); the first of incomparable or tied values wins. -/
def minOpt (c : Option Value) (v : Value) : Value :=
  match c with
  | none => v
  | some c => if lessThan v c then v else c

/-- The MAX update. -/
def maxOpt (c : Option Value) (v : Value) : Value :=
  match c with
  | none => v
  | some c => if lessThan c v then v else c

/-- Unified extremum update (`isMax = false` for MIN, `true` for MAX). -/
def optExt (isMax : Bool) (c : Option Value) (v : Value) : Value :=
  if isMax then maxOpt c v else minOpt c v

/-- Merge two optional same-family extrema (earlier chunk `a`, later chunk `b`). -/
def mergeOptExt (isMax : Bool) (a b : Option Value) : Option Value :=
  match b with
  | none => a
  | some y => some (optExt isMax a y)

/-- Sequential single-slot MIN/MAX step (`AccumulatorState::accumulate` specification). -/
def seqExtStep (isMax : Bool) (c : Option Value) (v : Value) : Option Value :=
  if v.isAbsent then c else some (optExt isMax c v)

/-- Family-partitioned partial state for parallel MIN / MAX. -/
structure ExtremumState where
  first : Option ValueFamily
  num : Option Value
  str : Option Value
  bool : Option Value
  deriving Repr, DecidableEq, Inhabited

namespace ExtremumState

def empty : ExtremumState := ⟨none, none, none, none⟩

def get (s : ExtremumState) : ValueFamily → Option Value
  | .num => s.num
  | .str => s.str
  | .bool => s.bool

/-- Well-formedness: every slot holds only values of its family, `first = some f` implies slot `f`
is populated, and `first = none` implies all slots are empty. -/
structure WF (s : ExtremumState) : Prop where
  num_fam : ∀ v, s.num = some v → v.family = some .num
  str_fam : ∀ v, s.str = some v → v.family = some .str
  bool_fam : ∀ v, s.bool = some v → v.family = some .bool
  first_some : ∀ f, s.first = some f → (s.get f).isSome = true
  first_none : s.first = none → s.num = none ∧ s.str = none ∧ s.bool = none

def step (isMax : Bool) (s : ExtremumState) (v : Value) : ExtremumState :=
  match v.family with
  | none => s
  | some .num => { s with first := s.first.or (some .num), num := some (optExt isMax s.num v) }
  | some .str => { s with first := s.first.or (some .str), str := some (optExt isMax s.str v) }
  | some .bool => { s with first := s.first.or (some .bool), bool := some (optExt isMax s.bool v) }

def merge (isMax : Bool) (a b : ExtremumState) : ExtremumState :=
  { first := a.first.or b.first
    num := mergeOptExt isMax a.num b.num
    str := mergeOptExt isMax a.str b.str
    bool := mergeOptExt isMax a.bool b.bool }

def finalize (s : ExtremumState) : Option Value :=
  match s.first with
  | none => none
  | some f => s.get f

private theorem optExt_fam (isMax : Bool) {c : Option Value} {v : Value} {f : ValueFamily}
    (hc : ∀ u, c = some u → u.family = some f) (hv : v.family = some f) :
    (optExt isMax c v).family = some f := by
  cases c with
  | none => cases isMax <;> simpa [optExt, minOpt, maxOpt] using hv
  | some u =>
    have hu := hc u rfl
    cases isMax <;> simp only [optExt, minOpt, maxOpt, ite_true, ite_false, Bool.false_eq_true] <;>
      split <;> assumption

private theorem mergeOptExt_fam (isMax : Bool) {a b : Option Value} {f : ValueFamily}
    (ha : ∀ u, a = some u → u.family = some f) (hb : ∀ u, b = some u → u.family = some f)
    {w : Value} (hw : mergeOptExt isMax a b = some w) : w.family = some f := by
  cases b with
  | none => exact ha w hw
  | some y =>
    simp only [mergeOptExt, Option.some.injEq] at hw
    subst hw
    exact optExt_fam isMax ha (hb y rfl)

private theorem mergeOptExt_isSome_left (isMax : Bool) {a b : Option Value} (h : a.isSome = true) :
    (mergeOptExt isMax a b).isSome = true := by
  cases b <;> simp [mergeOptExt, h]

private theorem mergeOptExt_isSome_right (isMax : Bool) {a b : Option Value} (h : b.isSome = true) :
    (mergeOptExt isMax a b).isSome = true := by
  cases b <;> simp [mergeOptExt] at h ⊢

private theorem mergeOptExt_step (isMax : Bool) {a b : Option Value} {v : Value} {f : ValueFamily}
    (ha : ∀ u, a = some u → u.family = some f)
    (hb : ∀ u, b = some u → u.family = some f)
    (hv : v.family = some f) :
    some (optExt isMax (mergeOptExt isMax a b) v) = mergeOptExt isMax a (some (optExt isMax b v)) := by
  cases a with
  | none =>
    cases b <;> cases isMax <;> rfl
  | some x =>
    cases b with
    | none =>
      cases isMax <;> rfl
    | some y =>
      have hx := ha x rfl
      have hy := hb y rfl
      cases isMax with
      | false =>
        simp only [mergeOptExt, optExt, Bool.false_eq_true, ite_false, minOpt, Option.some.injEq]
        exact lessThan_min_assoc hx hy hv
      | true =>
        simp only [mergeOptExt, optExt, ite_true, maxOpt, Option.some.injEq]
        exact lessThan_max_assoc hx hy hv

theorem wf_empty : empty.WF where
  num_fam _ h := by cases h
  str_fam _ h := by cases h
  bool_fam _ h := by cases h
  first_some _ h := by cases h
  first_none _ := ⟨rfl, rfl, rfl⟩

theorem wf_step (isMax : Bool) {s : ExtremumState} (hs : s.WF) (v : Value) :
    (step isMax s v).WF := by
  unfold step
  rcases hf : v.family with _ | f
  · exact hs
  · cases f with
    | num =>
      refine ⟨?_, hs.str_fam, hs.bool_fam, ?_, ?_⟩
      · intro w hw; cases hw; exact optExt_fam isMax hs.num_fam hf
      · intro f' hf'
        cases hs1 : s.first with
        | none =>
          rw [hs1] at hf'; cases hf'; rfl
        | some f0 =>
          rw [hs1] at hf'; cases hf'
          have h0 := hs.first_some f' hs1
          cases f' <;> first | rfl | exact h0
      · intro hnone; cases h : s.first <;> simp [h] at hnone
    | str =>
      refine ⟨hs.num_fam, ?_, hs.bool_fam, ?_, ?_⟩
      · intro w hw; cases hw; exact optExt_fam isMax hs.str_fam hf
      · intro f' hf'
        cases hs1 : s.first with
        | none =>
          rw [hs1] at hf'; cases hf'; rfl
        | some f0 =>
          rw [hs1] at hf'; cases hf'
          have h0 := hs.first_some f' hs1
          cases f' <;> first | rfl | exact h0
      · intro hnone; cases h : s.first <;> simp [h] at hnone
    | bool =>
      refine ⟨hs.num_fam, hs.str_fam, ?_, ?_, ?_⟩
      · intro w hw; cases hw; exact optExt_fam isMax hs.bool_fam hf
      · intro f' hf'
        cases hs1 : s.first with
        | none =>
          rw [hs1] at hf'; cases hf'; rfl
        | some f0 =>
          rw [hs1] at hf'; cases hf'
          have h0 := hs.first_some f' hs1
          cases f' <;> first | rfl | exact h0
      · intro hnone; cases h : s.first <;> simp [h] at hnone

theorem wf_merge (isMax : Bool) {a b : ExtremumState} (ha : a.WF) (hb : b.WF) :
    (merge isMax a b).WF where
  num_fam _ hw := mergeOptExt_fam isMax ha.num_fam hb.num_fam hw
  str_fam _ hw := mergeOptExt_fam isMax ha.str_fam hb.str_fam hw
  bool_fam _ hw := mergeOptExt_fam isMax ha.bool_fam hb.bool_fam hw
  first_some f hf := by
    simp only [merge] at hf ⊢
    cases ha1 : a.first with
    | none =>
      rw [ha1] at hf
      have h0 := hb.first_some f hf
      cases f <;> exact mergeOptExt_isSome_right isMax h0
    | some f0 =>
      rw [ha1] at hf; cases hf
      have h0 := ha.first_some f ha1
      cases f <;> exact mergeOptExt_isSome_left isMax h0
  first_none hnone := by
    simp only [merge] at hnone ⊢
    cases ha1 : a.first <;> cases hb1 : b.first <;> rw [ha1, hb1] at hnone <;> try cases hnone
    obtain ⟨an, as, ab⟩ := ha.first_none ha1
    obtain ⟨bn, bs, bb⟩ := hb.first_none hb1
    simp [an, as, ab, bn, bs, bb, mergeOptExt]

theorem merge_empty (isMax : Bool) (a : ExtremumState) : merge isMax a empty = a := by
  cases a with
  | mk first num str bool =>
    cases first <;> rfl

/-- Stepping a merged `ExtremumState` equals stepping the later state and merging. -/
theorem merge_step (isMax : Bool) {a b : ExtremumState} (ha : a.WF) (hb : b.WF) (v : Value) :
    step isMax (merge isMax a b) v = merge isMax a (step isMax b v) := by
  unfold step
  rcases hf : v.family with _ | f
  · rfl
  · cases f with
    | num =>
      simp only [merge]
      congr 1
      · cases a.first <;> cases b.first <;> rfl
      · exact mergeOptExt_step isMax ha.num_fam hb.num_fam hf
    | str =>
      simp only [merge]
      congr 1
      · cases a.first <;> cases b.first <;> rfl
      · exact mergeOptExt_step isMax ha.str_fam hb.str_fam hf
    | bool =>
      simp only [merge]
      congr 1
      · cases a.first <;> cases b.first <;> rfl
      · exact mergeOptExt_step isMax ha.bool_fam hb.bool_fam hf

private theorem finalize_step (isMax : Bool) {s : ExtremumState} (hs : s.WF) (v : Value) :
    (step isMax s v).finalize = seqExtStep isMax s.finalize v := by
  unfold step seqExtStep
  rcases hf : v.family with _ | f
  · have ha : v.isAbsent = true := (family_eq_none_iff v).1 hf
    simp [ha]
  · have ha : v.isAbsent = false := by
      cases h : v.isAbsent
      · rfl
      · have := (family_eq_none_iff v).2 h; rw [hf] at this; cases this
    simp only [ha, Bool.false_eq_true, ite_false]
    cases hs1 : s.first with
    | none =>
      obtain ⟨hn, hst, hb⟩ := hs.first_none hs1
      cases f <;> simp [finalize, hs1, get, hn, hst, hb, optExt, minOpt, maxOpt]
    | some f0 =>
      have hpop := hs.first_some f0 hs1
      rcases hslot : s.get f0 with _ | c
      · rw [hslot] at hpop; cases hpop
      · have hcf : c.family = some f0 := by
          cases f0 with
          | num => exact hs.num_fam c hslot
          | str => exact hs.str_fam c hslot
          | bool => exact hs.bool_fam c hslot
        cases f <;> cases f0
        all_goals simp only [finalize, hs1, get, Option.or_some]
        all_goals simp only [get] at hslot
        all_goals try (rw [hslot]; rfl)
        -- Cross-family cases: `v` and `c` have distinct families, so `lessThan` is false both ways.
        all_goals
          have hne1 : v.family ≠ c.family := by rw [hf, hcf]; decide
          have hne2 : c.family ≠ v.family := by rw [hf, hcf]; decide
          have hl1 := lessThan_of_ne_family hne1
          have hl2 := lessThan_of_ne_family hne2
          rw [hslot]
          cases isMax <;> simp [optExt, minOpt, maxOpt, hl1, hl2]

/-- **Family-partitioned MIN/MAX equals sequential MIN/MAX on every input stream.** -/
theorem finalize_fold_eq_seq (isMax : Bool) (vs : List Value) :
    (vs.foldl (step isMax) empty).finalize = vs.foldl (seqExtStep isMax) none := by
  suffices ∀ (s : ExtremumState) (xs : List Value), s.WF →
      (xs.foldl (step isMax) s).finalize = xs.foldl (seqExtStep isMax) s.finalize from
    this empty vs wf_empty
  intro s xs
  induction xs generalizing s with
  | nil => intro _; rfl
  | cons v vs ih =>
    intro hs
    simp only [List.foldl_cons]
    rw [ih (step isMax s v) (wf_step isMax hs v), finalize_step isMax hs v]

end ExtremumState

/-! ## Distinct-set accumulation helpers (`COUNT/SUM/AVG(DISTINCT)`) -/

/-- Append a canonical key if not already present (preserving first-occurrence order). -/
def insertDistinctKey (seen : List GKey) (k : GKey) : List GKey :=
  if seen.contains k then seen else seen ++ [k]

/-- Merge two deduplicated key lists in chunk order (`a` earlier, `b` later). -/
def mergeDistinctKeys (a b : List GKey) : List GKey :=
  b.foldl insertDistinctKey a

private theorem mem_insertDistinctKey {xs : List GKey} {k x : GKey} :
    x ∈ insertDistinctKey xs k ↔ x ∈ xs ∨ x = k := by
  unfold insertDistinctKey
  by_cases h : xs.contains k = true
  · simp only [h, ite_true]
    have hk : k ∈ xs := List.contains_iff_mem.mp h
    constructor
    · exact Or.inl
    · rintro (hx | rfl) <;> assumption
  · simp only [h, Bool.false_eq_true, ite_false, List.mem_append, List.mem_singleton]

private theorem mem_mergeDistinctKeys {a b : List GKey} {x : GKey} :
    x ∈ mergeDistinctKeys a b ↔ x ∈ a ∨ x ∈ b := by
  induction b generalizing a with
  | nil => simp [mergeDistinctKeys]
  | cons y ys ih =>
    change x ∈ mergeDistinctKeys (insertDistinctKey a y) ys ↔ x ∈ a ∨ x ∈ y :: ys
    rw [ih, mem_insertDistinctKey, List.mem_cons]
    constructor
    · rintro ((ha | rfl) | hys)
      · exact Or.inl ha
      · exact Or.inr (Or.inl rfl)
      · exact Or.inr (Or.inr hys)
    · rintro (ha | rfl | hys)
      · exact Or.inl (Or.inl ha)
      · exact Or.inl (Or.inr rfl)
      · exact Or.inr hys

/-- `insertDistinctKey` commutes with `mergeDistinctKeys`: parallel chunk deduplication yields
the exact same first-occurrence key list as sequential accumulation. -/
theorem insertDistinctKey_mergeDistinctKeys (a b : List GKey) (k : GKey) :
    insertDistinctKey (mergeDistinctKeys a b) k = mergeDistinctKeys a (insertDistinctKey b k) := by
  by_cases hb : b.contains k = true
  · have hmem : k ∈ mergeDistinctKeys a b := mem_mergeDistinctKeys.mpr (Or.inr (List.contains_iff_mem.mp hb))
    have hcont : (mergeDistinctKeys a b).contains k = true := List.contains_iff_mem.mpr hmem
    unfold insertDistinctKey
    rw [ite_eq_left hcont, ite_eq_left hb]
  · have hstep : insertDistinctKey b k = b ++ [k] := by
      unfold insertDistinctKey
      exact ite_eq_right hb
    rw [hstep]
    simp only [mergeDistinctKeys, List.foldl_append, List.foldl_cons, List.foldl_nil]

/-- Append `(k, v)` if no pair with key `k` is already present (preserving the first-seen value
for each canonical key). -/
def insertDistinctVal (seen : List (GKey × Value)) (kv : GKey × Value) : List (GKey × Value) :=
  if seen.any (fun p => p.1 == kv.1) then seen else seen ++ [kv]

/-- Merge two deduplicated `(key, value)` lists in chunk order (`a` earlier, `b` later). -/
def mergeDistinctVals (a b : List (GKey × Value)) : List (GKey × Value) :=
  b.foldl insertDistinctVal a

private theorem any_key_insertDistinctVal {xs : List (GKey × Value)} {kv : GKey × Value} {k : GKey} :
    (insertDistinctVal xs kv).any (fun p => p.1 == k) = true ↔
      xs.any (fun p => p.1 == k) = true ∨ kv.1 = k := by
  unfold insertDistinctVal
  by_cases h : xs.any (fun p => p.1 == kv.1) = true
  · rw [ite_eq_left h]
    constructor
    · exact Or.inl
    · rintro (hx | rfl)
      · exact hx
      · exact h
  · rw [ite_eq_right h]
    simp only [List.any_append, List.any_cons, List.any_nil, Bool.or_false,
      Bool.or_eq_true, beq_iff_eq]

private theorem any_key_mergeDistinctVals {a b : List (GKey × Value)} {k : GKey} :
    (mergeDistinctVals a b).any (fun p => p.1 == k) = true ↔
      a.any (fun p => p.1 == k) = true ∨ b.any (fun p => p.1 == k) = true := by
  induction b generalizing a with
  | nil => simp [mergeDistinctVals]
  | cons y ys ih =>
    change (mergeDistinctVals (insertDistinctVal a y) ys).any (fun p => p.1 == k) = true ↔
      a.any (fun p => p.1 == k) = true ∨ (y :: ys).any (fun p => p.1 == k) = true
    rw [ih, any_key_insertDistinctVal, List.any_cons, Bool.or_eq_true, beq_iff_eq]
    constructor
    · rintro ((ha | rfl) | hys)
      · exact Or.inl ha
      · exact Or.inr (Or.inl rfl)
      · exact Or.inr (Or.inr hys)
    · rintro (ha | rfl | hys)
      · exact Or.inl (Or.inl ha)
      · exact Or.inl (Or.inr rfl)
      · exact Or.inr hys

/-- `insertDistinctVal` commutes with `mergeDistinctVals`: parallel chunk deduplication yields
the exact same first-occurrence `(key, value)` list as sequential accumulation — even preserving
IEEE-754 float summation order bit-for-bit. -/
theorem insertDistinctVal_mergeDistinctVals (a b : List (GKey × Value)) (kv : GKey × Value) :
    insertDistinctVal (mergeDistinctVals a b) kv = mergeDistinctVals a (insertDistinctVal b kv) := by
  by_cases hb : b.any (fun p => p.1 == kv.1) = true
  · have hmerged : (mergeDistinctVals a b).any (fun p => p.1 == kv.1) = true :=
      any_key_mergeDistinctVals.mpr (Or.inr hb)
    unfold insertDistinctVal
    rw [ite_eq_left hmerged, ite_eq_left hb]
  · have hstep : insertDistinctVal b kv = b ++ [kv] := by
      unfold insertDistinctVal
      exact ite_eq_right hb
    rw [hstep]
    simp only [mergeDistinctVals, List.foldl_append, List.foldl_cons, List.foldl_nil]

/-! ## `COUNT(DISTINCT x)` as two groupings -/

/-- Whether a canonical key is that of NULL or MISSING. -/
def Value.GKey.isAbsent : GKey → Bool
  | .null => true
  | _ => false

theorem Value.GKey.isAbsent_gkey (v : Value) : (gkey v).isAbsent = v.isAbsent := by
  cases v <;> rfl

/-- The keys `COUNT(DISTINCT x)` keeps (`Acc.step`): the first occurrence of every present key. -/
def distinctPresentKeys (vs : List Value) : List GKey :=
  vs.foldl (fun seen v => if v.isAbsent then seen else insertDistinctKey seen (gkey v)) []

private theorem filter_insertDistinctKey (p : GKey → Bool) (s : List GKey) (k : GKey) :
    (insertDistinctKey s k).filter p = if p k then insertDistinctKey (s.filter p) k else s.filter p := by
  unfold insertDistinctKey
  by_cases hk : p k = true
  · by_cases hs : k ∈ s
    · have hf : k ∈ s.filter p := List.mem_filter.mpr ⟨hs, hk⟩
      simp [hk, hs, hf]
    · have hf : k ∉ s.filter p := fun h => hs (List.mem_filter.mp h).1
      simp [hk, hs, hf, List.filter_append]
  · by_cases hs : k ∈ s <;> simp [hk, hs, List.filter_append]

private theorem filter_foldl_insertDistinctKey (p : GKey → Bool) (ks s : List GKey) :
    (ks.foldl insertDistinctKey s).filter p =
      ks.foldl (fun t k => if p k then insertDistinctKey t k else t) (s.filter p) := by
  induction ks generalizing s with
  | nil => rfl
  | cons k ks ih =>
    simp only [List.foldl_cons]
    rw [ih, filter_insertDistinctKey]

/-- `COUNT(DISTINCT x)` over a group's values counts the present keys among the first
occurrences of all its keys, NULL and MISSING included. This is the two-grouping plan the
optimizer uses (`rewrite_count_distinct`): `GROUP BY keys, x` with no aggregate keeps one row
per distinct key, absent ones too, and `COUNT(x)` over those rows skips the absent ones. A
group whose values are all absent therefore still yields 0; filtering absent values out before
the first grouping would drop the group. -/
theorem countDistinct_eq_count_of_dedup (vs : List Value) :
    (distinctPresentKeys vs).length =
      ((vs.map gkey).foldl insertDistinctKey []).countP (fun k => !k.isAbsent) := by
  rw [List.countP_eq_length_filter, filter_foldl_insertDistinctKey, List.foldl_map]
  unfold distinctPresentKeys
  congr 1
  have key : ∀ (seen : List GKey) (v : Value),
      (if v.isAbsent then seen else insertDistinctKey seen (gkey v)) =
        (if !(gkey v).isAbsent then insertDistinctKey seen (gkey v) else seen) := by
    intro seen v
    rw [Value.GKey.isAbsent_gkey]
    cases v.isAbsent <;> rfl
  simp only [key]
  rfl

/-- **Counting by partition (`finish_distinct_counts`).** The parallel grouping on `keys, x`
leaves every distinct `(keys, x)` once, in one of its partitions (by the pair's hash, so one
group's pairs are spread over many). Each partition counts its pairs whose `x` is present, per
outer group, and the partitions' counts are added up: that is `COUNT(DISTINCT x)` for every
way the distinct keys are dealt to partitions — absent keys still counted 0. -/
theorem countDistinct_eq_sum_partition_counts (vs : List Value) (parts : List (List GKey))
    (hperm : parts.flatten.Perm ((vs.map gkey).foldl insertDistinctKey [])) :
    (distinctPresentKeys vs).length =
      (parts.map fun part => part.countP fun k => !k.isAbsent).sum := by
  rw [countDistinct_eq_count_of_dedup, ← hperm.countP_eq, List.countP_flatten]

/-! ## Partitioned parallel merge of worker-local distinct sets -/

private theorem filter_mergeDistinctKeys (p : GKey → Bool) (a b : List GKey) :
    (mergeDistinctKeys a b).filter p = mergeDistinctKeys (a.filter p) (b.filter p) := by
  unfold mergeDistinctKeys
  rw [filter_foldl_insertDistinctKey]
  induction b generalizing a with
  | nil => rfl
  | cons k ks ih =>
    simp only [List.foldl_cons, List.filter_cons]
    by_cases hk : p k = true
    · simp only [hk, ite_true, List.foldl_cons]
      have := ih (insertDistinctKey a k)
      rw [filter_insertDistinctKey, ite_eq_left hk] at this
      exact this
    · simp only [hk, Bool.false_eq_true, ite_false]
      exact ih a

private theorem filter_foldl_mergeDistinctKeys (p : GKey → Bool)
    (chunks : List (List GKey)) (init : List GKey) :
    (chunks.foldl mergeDistinctKeys init).filter p =
      chunks.foldl (fun acc c => mergeDistinctKeys acc (c.filter p)) (init.filter p) := by
  induction chunks generalizing init with
  | nil => rfl
  | cons c cs ih =>
    simp only [List.foldl_cons]
    rw [ih, filter_mergeDistinctKeys]

private theorem length_eq_sum_filter_range {α : Type} (xs : List α) (P : Nat) (part : α → Nat)
    (hP : ∀ x ∈ xs, part x < P) :
    xs.length = ((List.range P).map fun p => (xs.filter fun x => part x == p).length).sum := by
  induction xs with
  | nil =>
    have hzero : ∀ n, ((List.range n).map fun _ => (0 : Nat)).sum = 0 := by
      intro n; induction n with
      | zero => rfl
      | succ k ih => simp [List.range_succ, ih]
    simpa using (hzero P).symm
  | cons x xs ih =>
    have hx : part x < P := hP x (List.mem_cons_self ..)
    have hxs : ∀ y ∈ xs, part y < P := fun y hy => hP y (List.mem_cons_of_mem _ hy)
    have hstep : ∀ n (hn : part x < n),
        ((List.range n).map fun p => ((x :: xs).filter fun y => part y == p).length).sum =
          ((List.range n).map fun p => (xs.filter fun y => part y == p).length).sum + 1 := by
      intro n
      induction n with
      | zero => intro h; omega
      | succ k ihk =>
        intro hk
        simp only [List.range_succ, List.map_append, List.map_singleton, List.sum_append,
          List.sum_singleton]
        by_cases heq : part x = k
        · have hne : ∀ p ∈ List.range k, (part x == p) = false := by
            intro p hp
            rw [List.mem_range] at hp
            simp [heq]; omega
          have hmap : (List.range k).map (fun p => ((x :: xs).filter fun y => part y == p).length) =
              (List.range k).map (fun p => (xs.filter fun y => part y == p).length) := by
            apply List.map_congr_left
            intro p hp
            simp [hne p hp]
          rw [hmap]
          simp [heq]
          omega
        · have hlt : part x < k := by omega
          have hne : (part x == k) = false := by simp; omega
          rw [ihk hlt]
          simp [hne]
          omega
    rw [hstep P hx, ← ih hxs]
    simp

/-- **Partitioned parallel merge for `COUNT(DISTINCT)` (`DistinctKeySet`):**
when worker-local deduplicated sets `chunks` are split by any hash partition `part k < P`,
deduplicated independently per partition, and their counts summed, the total equals
sequentially merging all worker sets (`mergeDistinctKeys`). Works for ungrouped,
grouped, mixed-aggregate (`COUNT(*), COUNT(DISTINCT x)`), and multi-distinct queries alike. -/
theorem countDistinct_partitioned_merge (P : Nat) (part : GKey → Nat) (hP : ∀ k, part k < P)
    (chunks : List (List GKey)) :
    (chunks.foldl mergeDistinctKeys []).length =
      ((List.range P).map fun p =>
        (chunks.foldl (fun acc c => mergeDistinctKeys acc (c.filter fun k => part k == p)) []).length).sum := by
  rw [length_eq_sum_filter_range _ P part (fun k _ => hP k)]
  congr 1
  apply List.map_congr_left
  intro p _
  rw [filter_foldl_mergeDistinctKeys]
  rfl

private def insertDistinctInt (s : List Int) (x : Int) : List Int :=
  if x ∈ s then s else s ++ [x]

private def mergeDistinctInts (a b : List Int) : List Int :=
  b.foldl insertDistinctInt a

private theorem filter_insertDistinctInt (p : Int → Bool) (s : List Int) (x : Int) :
    (insertDistinctInt s x).filter p = if p x then insertDistinctInt (s.filter p) x else s.filter p := by
  unfold insertDistinctInt
  by_cases hx : p x = true
  · by_cases hs : x ∈ s
    · have hf : x ∈ s.filter p := List.mem_filter.mpr ⟨hs, hx⟩
      simp [hx, hs, hf]
    · have hf : x ∉ s.filter p := fun h => hs (List.mem_filter.mp h).1
      simp [hx, hs, hf, List.filter_append]
  · by_cases hs : x ∈ s <;> simp [hx, hs, List.filter_append]

private theorem filter_foldl_insertDistinctInt (p : Int → Bool) (xs s : List Int) :
    (xs.foldl insertDistinctInt s).filter p =
      xs.foldl (fun t x => if p x then insertDistinctInt t x else t) (s.filter p) := by
  induction xs generalizing s with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.foldl_cons]
    rw [ih, filter_insertDistinctInt]

private theorem filter_mergeDistinctInts (p : Int → Bool) (a b : List Int) :
    (mergeDistinctInts a b).filter p = mergeDistinctInts (a.filter p) (b.filter p) := by
  unfold mergeDistinctInts
  rw [filter_foldl_insertDistinctInt]
  induction b generalizing a with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.foldl_cons, List.filter_cons]
    by_cases hx : p x = true
    · simp only [hx, ite_true, List.foldl_cons]
      have := ih (insertDistinctInt a x)
      rw [filter_insertDistinctInt, ite_eq_left hx] at this
      exact this
    · simp only [hx, Bool.false_eq_true, ite_false]
      exact ih a

private theorem filter_foldl_mergeDistinctInts (p : Int → Bool)
    (chunks : List (List Int)) (init : List Int) :
    (chunks.foldl mergeDistinctInts init).filter p =
      chunks.foldl (fun acc c => mergeDistinctInts acc (c.filter p)) (init.filter p) := by
  induction chunks generalizing init with
  | nil => rfl
  | cons c cs ih =>
    simp only [List.foldl_cons]
    rw [ih, filter_mergeDistinctInts]

private def intSum (xs : List Int) : Int :=
  xs.foldl (· + ·) 0

private theorem intSum_foldl (acc : Int) (xs : List Int) :
    xs.foldl (· + ·) acc = acc + intSum xs := by
  induction xs generalizing acc with
  | nil => simp [intSum]
  | cons x xs ih =>
    unfold intSum
    simp only [List.foldl_cons, Int.zero_add]
    rw [ih (acc + x), ih x]
    omega

private theorem intSum_cons (x : Int) (xs : List Int) :
    intSum (x :: xs) = x + intSum xs := by
  unfold intSum
  simp only [List.foldl_cons, Int.zero_add]
  exact intSum_foldl x xs

private theorem intSum_append (xs ys : List Int) :
    intSum (xs ++ ys) = intSum xs + intSum ys := by
  unfold intSum
  rw [List.foldl_append]
  exact intSum_foldl _ ys

private theorem intSum_eq_sum_filter_range (xs : List Int) (P : Nat) (part : Int → Nat)
    (hP : ∀ x ∈ xs, part x < P) :
    intSum xs = intSum ((List.range P).map fun p => intSum (xs.filter fun x => part x == p)) := by
  induction xs with
  | nil =>
    have hzero : ∀ n, intSum ((List.range n).map fun _ => (0 : Int)) = 0 := by
      intro n; induction n with
      | zero => rfl
      | succ k ih =>
        simp only [List.range_succ, List.map_append, List.map_singleton]
        rw [intSum_append, ih, intSum_cons]
        rfl
    simpa [intSum] using (hzero P).symm
  | cons x xs ih =>
    have hx : part x < P := hP x (List.mem_cons_self ..)
    have hxs : ∀ y ∈ xs, part y < P := fun y hy => hP y (List.mem_cons_of_mem _ hy)
    have hstep : ∀ n (hn : part x < n),
        intSum ((List.range n).map fun p => intSum ((x :: xs).filter fun y => part y == p)) =
          intSum ((List.range n).map fun p => intSum (xs.filter fun y => part y == p)) + x := by
      intro n
      induction n with
      | zero => intro h; omega
      | succ k ihk =>
        intro hk
        simp only [List.range_succ, List.map_append, List.map_singleton]
        rw [intSum_append, intSum_append, intSum_cons, intSum_cons]
        have hnil : intSum [] = 0 := rfl
        rw [hnil, Int.add_zero, Int.add_zero]
        by_cases heq : part x = k
        · have hne : ∀ p ∈ List.range k, (part x == p) = false := by
            intro p hp
            rw [List.mem_range] at hp
            simp [heq]; omega
          have hmap : (List.range k).map (fun p => intSum ((x :: xs).filter fun y => part y == p)) =
              (List.range k).map (fun p => intSum (xs.filter fun y => part y == p)) := by
            apply List.map_congr_left
            intro p hp
            simp [hne p hp]
          rw [hmap]
          simp only [List.filter_cons, heq, beq_self_eq_true, ite_true]
          rw [intSum_cons]
          omega
        · have hlt : part x < k := by omega
          have hne : (part x == k) = false := by simp; omega
          rw [ihk hlt]
          simp only [List.filter_cons, hne, Bool.false_eq_true, ite_false]
          omega
    rw [hstep P hx, ← ih hxs, intSum_cons]
    omega

/-- **Partitioned parallel merge for integer-only `SUM(DISTINCT)` (`DistinctNumState`):**
when all values are exact integers (`Int64`), exact integer addition (`i128` in Rust) is
commutative and associative, so partitioning the worker-local integer sets by any `part x < P`,
deduplicating and summing each partition independently, and adding the partition sums equals
sequential `SUM(DISTINCT)`. -/
theorem sumDistinct_intOnly_partitioned_merge (P : Nat) (part : Int → Nat) (hP : ∀ x, part x < P)
    (chunks : List (List Int)) :
    intSum (chunks.foldl mergeDistinctInts []) =
      intSum ((List.range P).map fun p =>
        intSum (chunks.foldl (fun acc c => mergeDistinctInts acc (c.filter fun x => part x == p)) [])) := by
  rw [intSum_eq_sum_filter_range _ P part (fun x _ => hP x)]
  congr 1
  apply List.map_congr_left
  intro p _
  rw [filter_foldl_mergeDistinctInts]
  rfl

/-! ## Accumulators -/

/-- The aggregate functions of the reference fragment. -/
inductive AggKind where
  | countStar | count | sum | avg | min | max | first | last
  | countDistinct | sumDistinct | avgDistinct
  deriving Repr, DecidableEq, Inhabited

/-- `AccumulatorState` for the modelled aggregates. -/
inductive Acc (σ : Type) where
  | countStar (n : Nat)
  | count (n : Nat)
  | sum (s : SumState σ)
  | avg (s : σ) (n : Nat)
  | min (st : ExtremumState)
  | max (st : ExtremumState)
  | first (v : Option Value)
  | last (v : Option Value)
  | countDistinct (seen : List GKey)
  | sumDistinct (seen : List (GKey × Value))
  | avgDistinct (seen : List (GKey × Value))

namespace Acc

variable {σ : Type} (ops : SumOps σ)

/-- `AccumulatorState::new`. -/
def init : AggKind → Acc σ
  | .countStar => .countStar 0
  | .count => .count 0
  | .sum => .sum .empty
  | .avg => .avg ops.zero 0
  | .min => .min .empty
  | .max => .max .empty
  | .first => .first none
  | .last => .last none
  | .countDistinct => .countDistinct []
  | .sumDistinct => .sumDistinct []
  | .avgDistinct => .avgDistinct []

/-- The `σ` image of a numeric value (for `AVG`); `none` for every other value (`InvalidType`). -/
def numeric (v : Value) : Option σ :=
  match v with
  | .int i => some (ops.ofInt i)
  | .float b => some (ops.ofF64 b)
  | _ => none

/-- `AccumulatorState::accumulate` (and `accumulate_row` for COUNT(*), whose argument is
ignored): MISSING is skipped by COUNT, SUM, AVG, MIN, MAX, FIRST, LAST and DISTINCT variants;
NULL is skipped by COUNT, SUM, AVG, MIN, MAX and DISTINCT variants, and retained by FIRST/LAST;
SUM, AVG, SUM(DISTINCT), AVG(DISTINCT) reject non-numbers; integer-only SUM stays in exact
`SumState.intOnly` while float/mixed SUM promotes to `SumState.float`; MIN and MAX track
per-family extrema (`ExtremumState`). -/
def step (a : Acc σ) (v : Value) : Except EvalError (Acc σ) :=
  match a with
  | .countStar n => .ok (.countStar (n + 1))
  | .count n => .ok (.count (if v.isAbsent then n else n + 1))
  | .sum s =>
    if v.isAbsent then .ok (.sum s) else
    match v with
    | .int i => .ok (.sum (SumState.addInt ops s i))
    | .float b => .ok (.sum (SumState.addF64 ops s b))
    | _ => .error .invalidType
  | .avg s n =>
    if v.isAbsent then .ok (.avg s n) else
    match numeric ops v with
    | none => .error .invalidType
    | some x => .ok (.avg (ops.add s x) (n + 1))
  | .min st => .ok (.min (ExtremumState.step false st v))
  | .max st => .ok (.max (ExtremumState.step true st v))
  | .first c => .ok (.first (if v == .missing then c else c.or (some v)))
  | .last c => .ok (.last (if v == .missing then c else some v))
  | .countDistinct seen =>
    .ok (.countDistinct (if v.isAbsent then seen else insertDistinctKey seen (gkey v)))
  | .sumDistinct seen =>
    if v.isAbsent then .ok (.sumDistinct seen) else
    match v with
    | .int _ | .float _ => .ok (.sumDistinct (insertDistinctVal seen (gkey v, v)))
    | _ => .error .invalidType
  | .avgDistinct seen =>
    if v.isAbsent then .ok (.avgDistinct seen) else
    match v with
    | .int _ | .float _ => .ok (.avgDistinct (insertDistinctVal seen (gkey v, v)))
    | _ => .error .invalidType

/-- `merge_accumulator`: combines the state of an earlier chunk (`a`) with that of a later one
(`b`), for all eleven parallel aggregates. -/
def merge : Acc σ → Acc σ → Acc σ
  | .countStar m, .countStar n => .countStar (m + n)
  | .count m, .count n => .count (m + n)
  | .sum a, .sum b => .sum (SumState.combine ops a b)
  | .avg s m, .avg t n => .avg (ops.add s t) (m + n)
  | .min a, .min b => .min (ExtremumState.merge false a b)
  | .max a, .max b => .max (ExtremumState.merge true a b)
  | .first a, .first b => .first (a.or b)
  | .last a, .last b => .last (b.or a)
  | .countDistinct a, .countDistinct b => .countDistinct (mergeDistinctKeys a b)
  | .sumDistinct a, .sumDistinct b => .sumDistinct (mergeDistinctVals a b)
  | .avgDistinct a, .avgDistinct b => .avgDistinct (mergeDistinctVals a b)
  | a, _ => a

/-- `foldlM` of `step`. -/
def foldAcc (a : Acc σ) (vs : List Value) : Except EvalError (Acc σ) := vs.foldlM (step ops) a

/-- Well-formed mergeable accumulator states (all eleven aggregate kinds). -/
def Mergeable : Acc σ → Prop
  | .min st | .max st => st.WF
  | _ => True

/-- Same-kind well-formed mergeable states. -/
def SameKind : Acc σ → Acc σ → Prop
  | .countStar _, .countStar _ | .count _, .count _ | .sum _, .sum _ | .avg _ _, .avg _ _
  | .first _, .first _ | .last _, .last _
  | .countDistinct _, .countDistinct _ | .sumDistinct _, .sumDistinct _ | .avgDistinct _, .avgDistinct _ => True
  | .min a, .min b | .max a, .max b => a.WF ∧ b.WF
  | _, _ => False

theorem init_mergeable (k : AggKind) : Mergeable (init ops k) := by
  cases k <;> simp [init, Mergeable, ExtremumState.wf_empty]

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
      cases v <;> simp at h <;> cases h <;> trivial
  | avg s n =>
    simp only [step] at h
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at h; cases h; trivial
    · simp only [hv, Bool.false_eq_true, ite_false] at h
      cases hn : numeric ops v <;> rw [hn] at h <;> cases h; trivial
  | min st =>
    simp only [step] at h; cases h
    exact ⟨hm, ExtremumState.wf_step false hm v⟩
  | max st =>
    simp only [step] at h; cases h
    exact ⟨hm, ExtremumState.wf_step true hm v⟩
  | first c => simp only [step] at h; cases h; trivial
  | last c => simp only [step] at h; cases h; trivial
  | countDistinct _ => simp only [step] at h; cases h; trivial
  | sumDistinct _ =>
    simp only [step] at h
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at h; cases h; trivial
    · simp only [hv, Bool.false_eq_true, ite_false] at h
      cases v <;> simp at h <;> cases h <;> trivial
  | avgDistinct _ =>
    simp only [step] at h
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at h; cases h; trivial
    · simp only [hv, Bool.false_eq_true, ite_false] at h
      cases v <;> simp at h <;> cases h <;> trivial

theorem sameKind_refl {a : Acc σ} (h : Mergeable a) : SameKind a a := by
  cases a <;> simp_all [SameKind, Mergeable]

theorem sameKind_mergeable {a b : Acc σ} (h : SameKind a b) : Mergeable b := by
  cases a <;> cases b <;> simp_all [SameKind, Mergeable]

theorem sameKind_mergeable_left {a b : Acc σ} (h : SameKind a b) : Mergeable a := by
  cases a <;> cases b <;> simp_all [SameKind, Mergeable]

theorem sameKind_trans {a b c : Acc σ} (h1 : SameKind a b) (h2 : SameKind b c) : SameKind a c := by
  cases a <;> cases b <;> cases c <;> simp_all [SameKind]

theorem merge_mergeable {a b : Acc σ} (h : SameKind a b) : Mergeable (merge ops a b) := by
  cases a <;> cases b <;> simp only [SameKind] at h <;> simp only [merge, Mergeable]
  · exact ExtremumState.wf_merge false h.1 h.2
  · exact ExtremumState.wf_merge true h.1 h.2

/-- Merging, then stepping the merged state, is stepping the later state, then merging: the
accumulator update commutes with the merge for all eleven aggregate kinds. -/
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
      cases v <;> simp only [Except.ok.injEq, reduceCtorEq] at hb
      · subst hb; simp [merge, step, hv, SumState.combine_addInt ops hl]
      · subst hb; simp [merge, step, hv, SumState.combine_addF64 ops hl]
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
  · rename_i sa sb
    simp only [step] at hb; cases hb
    simp only [merge, step, ExtremumState.merge_step false hk.1 hk.2 v]
  · rename_i sa sb
    simp only [step] at hb; cases hb
    simp only [merge, step, ExtremumState.merge_step true hk.1 hk.2 v]
  · rename_i ca cb
    simp only [step] at hb; cases hb
    by_cases hv : v = .missing
    · simp [merge, step, hv]
    · simp only [merge, step, beq_iff_eq, hv, ite_false]
      cases ca <;> cases cb <;> rfl
  · rename_i ca cb
    simp only [step] at hb; cases hb
    by_cases hv : v = .missing
    · simp [merge, step, hv]
    · simp [merge, step, hv]
  · rename_i sa sb
    simp only [step] at hb; cases hb
    by_cases hv : v.isAbsent = true
    · simp [merge, step, hv]
    · simp [merge, step, hv, insertDistinctKey_mergeDistinctKeys]
  · rename_i sa sb
    simp only [step] at hb
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at hb; cases hb; simp [merge, step, hv]
    · simp only [hv, Bool.false_eq_true, ite_false] at hb
      cases v <;> simp only [Except.ok.injEq, reduceCtorEq] at hb <;>
        (subst hb; simp [merge, step, hv, insertDistinctVal_mergeDistinctVals])
  · rename_i sa sb
    simp only [step] at hb
    by_cases hv : v.isAbsent = true
    · simp only [hv, ite_true] at hb; cases hb; simp [merge, step, hv]
    · simp only [hv, Bool.false_eq_true, ite_false] at hb
      cases v <;> simp only [Except.ok.injEq, reduceCtorEq] at hb <;>
        (subst hb; simp [merge, step, hv, insertDistinctVal_mergeDistinctVals])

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
      cases v <;> simp_all
  · simp only [step] at hb ⊢
    simp only [merge]
    by_cases hv : v.isAbsent = true
    · simp [hv] at hb
    · simp only [hv, Bool.false_eq_true, ite_false] at hb ⊢
      cases hn : numeric ops v <;> rw [hn] at hb <;> simp_all
  · simp [step] at hb
  · simp [step] at hb
  · simp [step] at hb
  · simp [step] at hb
  · simp [step] at hb
  · simp only [step] at hb ⊢
    simp only [merge]
    by_cases hv : v.isAbsent = true
    · simp [hv] at hb
    · simp only [hv, Bool.false_eq_true, ite_false] at hb ⊢
      cases v <;> simp_all
  · simp only [step] at hb ⊢
    simp only [merge]
    by_cases hv : v.isAbsent = true
    · simp [hv] at hb
    · simp only [hv, Bool.false_eq_true, ite_false] at hb ⊢
      cases v <;> simp_all

/-- The initial state is a right identity of the merge. -/
theorem merge_init (hl : ops.Lawful) (a b : Acc σ) (hk : SameKind a b)
    (hb : ∃ k, b = init ops k) : merge ops a b = a := by
  obtain ⟨k, rfl⟩ := hb
  cases a <;> cases k <;>
    simp_all [SameKind, init, merge, SumState.combine_empty, hl.add_zero, ExtremumState.merge_empty,
      mergeDistinctKeys, mergeDistinctVals]

/-- The kind and well-formedness are preserved along a fold. -/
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

/-- **Accumulating a concatenation is merging the parts.** For ALL eight modelled aggregates
(COUNT(*), COUNT, SUM, AVG, MIN, MAX, FIRST, LAST) with lawful addition, accumulating
`xs ++ ys` from the initial state gives the merge of the state after `xs` and the state after
`ys`; if either part contains a value of the wrong type, both fail with the same error, the
first one in input order. -/
theorem foldAcc_append (hl : ops.Lawful) (k : AggKind) (xs ys : List Value) :
    foldAcc ops (init ops k) (xs ++ ys) =
      (foldAcc ops (init ops k) xs).bind fun a =>
        (foldAcc ops (init ops k) ys).map fun b => merge ops a b := by
  have hm : Mergeable (init ops k : Acc σ) := init_mergeable ops k
  have hfold : foldAcc ops (init ops k) (xs ++ ys) =
      (foldAcc ops (init ops k) xs).bind fun a => foldAcc ops a ys := by
    simp only [foldAcc, List.foldlM_append]; rfl
  rw [hfold]
  rcases hx : foldAcc ops (init ops k) xs with e | a
  · rfl
  · simp only [Except.bind]
    have hka : SameKind (init ops k) a := foldAcc_sameKind ops xs _ a hm hx
    have hma : Mergeable a := sameKind_mergeable hka
    have hk' : SameKind a (init ops k) := by
      cases a <;> cases k <;> simp_all [SameKind, Mergeable, init, ExtremumState.wf_empty]
    have := foldAcc_from ops hl ys a (init ops k) hk'
    rw [merge_init ops hl a (init ops k) hk' ⟨k, rfl⟩] at this
    exact this

/-- COUNT(e), SUM, AVG, MIN and MAX ignore NULL and MISSING arguments. -/
theorem step_absent (a : Acc σ) (v : Value) (hv : v.isAbsent = true)
    (ha : (∀ n, a ≠ .countStar n) ∧ (∀ c, a ≠ .first c) ∧ (∀ c, a ≠ .last c)) :
    step ops a v = .ok a := by
  have hf : v.family = none := (family_eq_none_iff v).2 hv
  cases a with
  | countStar n => exact absurd rfl (ha.1 n)
  | first c => exact absurd rfl (ha.2.1 c)
  | last c => exact absurd rfl (ha.2.2 c)
  | min st => simp [step, ExtremumState.step, hf]
  | max st => simp [step, ExtremumState.step, hf]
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
    foldAcc ops (.sum .empty) vs = .ok (.sum .empty) := by
  induction vs with
  | nil => rfl
  | cons v vs ih =>
    simp only [foldAcc, List.foldlM_cons] at ih ⊢
    rw [step_absent ops _ v (h v (List.mem_cons_self ..)) (by simp)]
    exact ih (fun w hw => h w (List.mem_cons_of_mem _ hw))

/-- **Unconditional exactness of integer-only `SUM` under ANY `SumOps` (including IEEE `f64Ops`):**
when all non-absent values in `xs ++ ys` are integers, parallel `SUM` merging equals sequential
`SUM` with exact arbitrary-precision integer (`i128` in Rust) arithmetic — no floating-point
rounding or reassociation occurs. -/
theorem foldAcc_sum_intOnly_append (xs ys : List Value)
    (hxs : ∀ v ∈ xs, v.isAbsent = true ∨ ∃ i, v = .int i)
    (hys : ∀ v ∈ ys, v.isAbsent = true ∨ ∃ i, v = .int i) :
    foldAcc ops (.sum .empty) (xs ++ ys) =
      (foldAcc ops (.sum .empty) xs).bind fun a =>
        (foldAcc ops (.sum .empty) ys).map fun b => merge ops a b := by
  have hstep_int : ∀ (s : SumState σ) (zs : List Value),
      (s = .empty ∨ ∃ n, s = .intOnly n) →
      (∀ v ∈ zs, v.isAbsent = true ∨ ∃ i, v = .int i) →
      ∃ s', (s' = .empty ∨ ∃ n, s' = .intOnly n) ∧ foldAcc ops (.sum s) zs = .ok (.sum s') := by
    intro s zs hs hzs
    induction zs generalizing s with
    | nil => exact ⟨s, hs, rfl⟩
    | cons z zs ih =>
      rcases hzs z (by simp) with habs | ⟨i, rfl⟩
      · have h1 : step ops (.sum s) z = .ok (.sum s) := step_absent ops _ z habs (by simp)
        simp only [foldAcc, List.foldlM_cons, h1]
        exact ih s hs (fun w hw => hzs w (by simp [hw]))
      · have h1 : step ops (.sum s) (.int i) = .ok (.sum (SumState.addInt ops s i)) := rfl
        have hs' : SumState.addInt ops s i = .empty ∨ ∃ n, SumState.addInt ops s i = .intOnly n := by
          rcases hs with rfl | ⟨n, rfl⟩
          · exact Or.inr ⟨i, rfl⟩
          · exact Or.inr ⟨n + i, rfl⟩
        simp only [foldAcc, List.foldlM_cons, h1]
        exact ih (SumState.addInt ops s i) hs' (fun w hw => hzs w (by simp [hw]))
  have hfrom : ∀ (a b : SumState σ) (zs : List Value),
      (a = .empty ∨ ∃ n, a = .intOnly n) →
      (b = .empty ∨ ∃ n, b = .intOnly n) →
      (∀ v ∈ zs, v.isAbsent = true ∨ ∃ i, v = .int i) →
      foldAcc ops (.sum (SumState.combine ops a b)) zs =
        (foldAcc ops (.sum b) zs).map (merge ops (.sum a)) := by
    intro a b zs ha hb hzs
    induction zs generalizing b with
    | nil => rfl
    | cons z zs ih =>
      simp only [foldAcc, List.foldlM_cons]
      rcases hzs z (by simp) with habs | ⟨i, rfl⟩
      · rw [step_absent ops _ z habs (by simp), step_absent ops _ z habs (by simp)]
        exact ih b hb (fun w hw => hzs w (by simp [hw]))
      · have hcomb : SumState.addInt ops (SumState.combine ops a b) i =
            SumState.combine ops a (SumState.addInt ops b i) := by
          rcases ha with rfl | ⟨m, rfl⟩ <;> rcases hb with rfl | ⟨n, rfl⟩ <;>
            simp [SumState.combine, SumState.addInt, Int.add_assoc]
        have hb' : SumState.addInt ops b i = .empty ∨ ∃ n, SumState.addInt ops b i = .intOnly n := by
          rcases hb with rfl | ⟨n, rfl⟩
          · exact Or.inr ⟨i, rfl⟩
          · exact Or.inr ⟨n + i, rfl⟩
        change foldAcc ops (.sum (SumState.addInt ops (SumState.combine ops a b) i)) zs =
          (foldAcc ops (.sum (SumState.addInt ops b i)) zs).map (merge ops (.sum a))
        rw [hcomb]
        exact ih (SumState.addInt ops b i) hb' (fun w hw => hzs w (by simp [hw]))
  have hfold : foldAcc ops (.sum .empty) (xs ++ ys) =
      (foldAcc ops (.sum .empty) xs).bind fun a => foldAcc ops a ys := by
    simp only [foldAcc, List.foldlM_append]; rfl
  rw [hfold]
  obtain ⟨sa, hsa, hxa⟩ := hstep_int .empty xs (Or.inl rfl) hxs
  rw [hxa]
  simp only [Except.bind]
  have := hfrom sa .empty ys hsa (Or.inl rfl) hys
  rw [SumState.combine_empty] at this
  exact this

/-- Parallel MIN via `ExtremumState` produces the exact sequential MIN after finalization. -/
theorem foldAcc_min_finalize (vs : List Value) :
    foldAcc ops (.min .empty) vs = .ok (.min (vs.foldl (ExtremumState.step false) .empty)) := by
  suffices ∀ (st : ExtremumState) (xs : List Value),
      foldAcc ops (.min st) xs = .ok (.min (xs.foldl (ExtremumState.step false) st)) from
    this .empty vs
  intro st xs
  induction xs generalizing st with
  | nil => rfl
  | cons v xs ih => exact ih (ExtremumState.step false st v)

/-- Parallel MAX via `ExtremumState` produces the exact sequential MAX after finalization. -/
theorem foldAcc_max_finalize (vs : List Value) :
    foldAcc ops (.max .empty) vs = .ok (.max (vs.foldl (ExtremumState.step true) .empty)) := by
  suffices ∀ (st : ExtremumState) (xs : List Value),
      foldAcc ops (.max st) xs = .ok (.max (xs.foldl (ExtremumState.step true) st)) from
    this .empty vs
  intro st xs
  induction xs generalizing st with
  | nil => rfl
  | cons v xs ih => exact ih (ExtremumState.step true st v)

/-- **Unconditional exactness of `COUNT(DISTINCT)` under ANY `SumOps` (including `f64Ops`):**
parallel chunk merging produces the exact same canonical deduplicated key list as sequential
accumulation. -/
theorem foldAcc_countDistinct_append (xs ys : List Value) :
    foldAcc ops (.countDistinct []) (xs ++ ys) =
      (foldAcc ops (.countDistinct []) xs).bind fun a =>
        (foldAcc ops (.countDistinct []) ys).map fun b => merge ops a b := by
  have hfrom : ∀ (a b : List GKey) (zs : List Value),
      foldAcc ops (.countDistinct (mergeDistinctKeys a b)) zs =
        (foldAcc ops (.countDistinct b) zs).map (merge ops (.countDistinct a)) := by
    intro a b zs
    induction zs generalizing b with
    | nil => rfl
    | cons z zs ih =>
      simp only [foldAcc, List.foldlM_cons, step]
      by_cases hz : z.isAbsent = true
      · simp only [hz, ite_true]
        exact ih b
      · simp only [hz, Bool.false_eq_true, ite_false]
        rw [insertDistinctKey_mergeDistinctKeys]
        exact ih (insertDistinctKey b (gkey z))
  have hfold : foldAcc ops (.countDistinct []) (xs ++ ys) =
      (foldAcc ops (.countDistinct []) xs).bind fun a => foldAcc ops a ys := by
    simp only [foldAcc, List.foldlM_append]; rfl
  rw [hfold]
  have hx : ∃ sa, foldAcc ops (.countDistinct []) xs = .ok (.countDistinct sa) := by
    suffices ∀ (s : List GKey) (zs : List Value),
        ∃ s', foldAcc ops (.countDistinct s) zs = .ok (.countDistinct s') from this [] xs
    intro s zs
    induction zs generalizing s with
    | nil => exact ⟨s, rfl⟩
    | cons z zs ih => exact ih _
  obtain ⟨sa, hsa⟩ := hx
  rw [hsa]
  simp only [Except.bind]
  exact hfrom sa [] ys

/-- **Unconditional exactness of `SUM(DISTINCT)` under ANY `SumOps` (including IEEE `f64Ops`):**
because first-occurrence `(key, value)` order is preserved across chunk merges, parallel
`SUM(DISTINCT)` agrees bit-for-bit with sequential `SUM(DISTINCT)` even for floats. -/
theorem foldAcc_sumDistinct_append (xs ys : List Value) :
    foldAcc ops (.sumDistinct []) (xs ++ ys) =
      (foldAcc ops (.sumDistinct []) xs).bind fun a =>
        (foldAcc ops (.sumDistinct []) ys).map fun b => merge ops a b := by
  have hfrom : ∀ (a b : List (GKey × Value)) (zs : List Value),
      foldAcc ops (.sumDistinct (mergeDistinctVals a b)) zs =
        (foldAcc ops (.sumDistinct b) zs).map (merge ops (.sumDistinct a)) := by
    intro a b zs
    induction zs generalizing b with
    | nil => rfl
    | cons z zs ih =>
      simp only [foldAcc, List.foldlM_cons, step]
      by_cases hz : z.isAbsent = true
      · simp only [hz, ite_true]
        exact ih b
      · simp only [hz, Bool.false_eq_true, ite_false]
        cases z with
        | int i =>
          change foldAcc ops (.sumDistinct (insertDistinctVal (mergeDistinctVals a b) (gkey (.int i), .int i))) zs =
            (foldAcc ops (.sumDistinct (insertDistinctVal b (gkey (.int i), .int i))) zs).map
              (merge ops (.sumDistinct a))
          rw [insertDistinctVal_mergeDistinctVals]
          exact ih _
        | float f =>
          change foldAcc ops (.sumDistinct (insertDistinctVal (mergeDistinctVals a b) (gkey (.float f), .float f))) zs =
            (foldAcc ops (.sumDistinct (insertDistinctVal b (gkey (.float f), .float f))) zs).map
              (merge ops (.sumDistinct a))
          rw [insertDistinctVal_mergeDistinctVals]
          exact ih _
        | str _ | bool _ | null | missing => rfl
  have hfold : foldAcc ops (.sumDistinct []) (xs ++ ys) =
      (foldAcc ops (.sumDistinct []) xs).bind fun a => foldAcc ops a ys := by
    simp only [foldAcc, List.foldlM_append]; rfl
  rw [hfold]
  rcases hx : foldAcc ops (.sumDistinct []) xs with e | a
  · rfl
  · simp only [Except.bind]
    have ha : ∃ sa, a = .sumDistinct sa := by
      have hk := foldAcc_sameKind ops xs _ a (init_mergeable ops .sumDistinct) hx
      cases a <;> simp_all [SameKind, init]
    obtain ⟨sa, rfl⟩ := ha
    exact hfrom sa [] ys

/-- **Unconditional exactness of `AVG(DISTINCT)` under ANY `SumOps` (including IEEE `f64Ops`):**
parallel `AVG(DISTINCT)` agrees bit-for-bit with sequential `AVG(DISTINCT)` even for floats. -/
theorem foldAcc_avgDistinct_append (xs ys : List Value) :
    foldAcc ops (.avgDistinct []) (xs ++ ys) =
      (foldAcc ops (.avgDistinct []) xs).bind fun a =>
        (foldAcc ops (.avgDistinct []) ys).map fun b => merge ops a b := by
  have hfrom : ∀ (a b : List (GKey × Value)) (zs : List Value),
      foldAcc ops (.avgDistinct (mergeDistinctVals a b)) zs =
        (foldAcc ops (.avgDistinct b) zs).map (merge ops (.avgDistinct a)) := by
    intro a b zs
    induction zs generalizing b with
    | nil => rfl
    | cons z zs ih =>
      simp only [foldAcc, List.foldlM_cons, step]
      by_cases hz : z.isAbsent = true
      · simp only [hz, ite_true]
        exact ih b
      · simp only [hz, Bool.false_eq_true, ite_false]
        cases z with
        | int i =>
          change foldAcc ops (.avgDistinct (insertDistinctVal (mergeDistinctVals a b) (gkey (.int i), .int i))) zs =
            (foldAcc ops (.avgDistinct (insertDistinctVal b (gkey (.int i), .int i))) zs).map
              (merge ops (.avgDistinct a))
          rw [insertDistinctVal_mergeDistinctVals]
          exact ih _
        | float f =>
          change foldAcc ops (.avgDistinct (insertDistinctVal (mergeDistinctVals a b) (gkey (.float f), .float f))) zs =
            (foldAcc ops (.avgDistinct (insertDistinctVal b (gkey (.float f), .float f))) zs).map
              (merge ops (.avgDistinct a))
          rw [insertDistinctVal_mergeDistinctVals]
          exact ih _
        | str _ | bool _ | null | missing => rfl
  have hfold : foldAcc ops (.avgDistinct []) (xs ++ ys) =
      (foldAcc ops (.avgDistinct []) xs).bind fun a => foldAcc ops a ys := by
    simp only [foldAcc, List.foldlM_append]; rfl
  rw [hfold]
  rcases hx : foldAcc ops (.avgDistinct []) xs with e | a
  · rfl
  · simp only [Except.bind]
    have ha : ∃ sa, a = .avgDistinct sa := by
      have hk := foldAcc_sameKind ops xs _ a (init_mergeable ops .avgDistinct) hx
      cases a <;> simp_all [SameKind, init]
    obtain ⟨sa, rfl⟩ := ha
    exact hfrom sa [] ys

end Acc

/-! ## Why naive single-slot MIN merging fails (motivating `ExtremumState`) -/

/-- Naive single-slot MIN merge that retains only one `Option Value` per chunk. -/
def naiveMinMerge : Option Value → Option Value → Option Value
  | a, none => a
  | a, some y => some (minOpt a y)

/-- With values of incomparable types, naive single-slot MIN merging differs from sequential MIN:
`[3] ++ ["s", 1]` gives `1` sequentially, whereas naive merging gives `3` because `"s"` hides `1`
inside the second chunk. Family-partitioned `ExtremumState` resolves this (`ExtremumState.merge_step`,
`ExtremumState.finalize_fold_eq_seq`). -/
theorem minMerge_not_sequential :
    let xs : List Value := [.int 3]
    let ys : List Value := [.str "s", .int 1]
    (xs ++ ys).foldl (seqExtStep false) none = some (.int 1) ∧
      naiveMinMerge (xs.foldl (seqExtStep false) none) (ys.foldl (seqExtStep false) none)
        = some (.int 3) ∧
      (ExtremumState.merge false
        (xs.foldl (ExtremumState.step false) .empty)
        (ys.foldl (ExtremumState.step false) .empty)).finalize = some (.int 1) := by
  have h13 : lessThan (.int 1) (.int 3) = true := by
    simp only [lessThan, numKey, intNumKey, cmpNumKey, beq_iff_eq, Int.compare_eq_lt]
    exact Int.mul_lt_mul_of_pos_right (by decide : (1 : Int) < 3) scale1074_pos
  have hs3 : lessThan (.str "s") (.int 3) = false := rfl
  have h1s : lessThan (.int 1) (.str "s") = false := rfl
  refine ⟨?_, ?_, ?_⟩
  · simp [List.foldl, seqExtStep, isAbsent, optExt, minOpt, hs3, h13]
  · simp [List.foldl, seqExtStep, isAbsent, optExt, minOpt, naiveMinMerge, h1s, hs3]
  · simp [List.foldl, ExtremumState.step, ExtremumState.merge, ExtremumState.finalize,
      ExtremumState.get, ExtremumState.empty, family, mergeOptExt, optExt, minOpt, h13]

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
