/-!
# IEEE-754 order keys for logq's prefix sort

This module verifies the numeric part of the ORDER BY machinery in logq's
`src/execution/prefix_sort.rs`, using Lean core only.

What the Rust code does:

* `compare_values` orders `Value::Int(i32)` and `Value::Float(OrderedFloat<f32>)`.
  Int/Int uses `i32::cmp`, Float/Float uses `OrderedFloat<f32>::cmp`, and the two mixed
  arms convert both sides to `f64` (`i as f64`, `f as f64`) and use `OrderedFloat<f64>::cmp`.
* `PrefixSortEncoder::encode_value` converts every Int and Float to `f64` and stores
  `encode_number(x)`, a big-endian `u64` key. The sort compares slots bytewise (that is, as
  unsigned integers) and treats equal numeric keys as equal values.

What is modelled:

* A generic binary interchange format with `E` exponent bits and `M` fraction bits. Bit
  patterns are naturals `a < 2 ^ width E M` with `width E M = 1 + E + M`.
* `decode` gives each pattern its order-faithful meaning as an `XVal`: NaN, `-∞`, `+∞`, or a
  finite value represented by its signed scaled magnitude `z` (an integer). The exact real
  value is `z · 2^(1 - bias - M)` (`realValue`). `realValue_pack` proves this equals the
  textbook IEEE-754 formula for normal and subnormal numbers. Both zeros decode to `fin 0`.
* `specCmp` (`XVal.cmp` after `decode`) is the `OrderedFloat::cmp` order: NaNs are equal to
  each other and greater than everything else, `-0 = +0`, `-∞ < finite < +∞`, and finite
  values compare exactly. `orderedCmp_eq_specCmp` checks `specCmp` against a literal
  transcription of `cmp`/`ge` from ordered-float 5.3.0.
* `encodeKey` is the generic `encode_number`. `encodeNumber64` (and its binary32 twin
  `encodeNumber32`) is the same function written with `UInt64` bit operations, line by line
  like the Rust.
* `ofInt32` is `i as f64` and `widen` is `f32 as f64`, both exact.

Main results (machine-checked; they use only the standard axioms `propext`,
`Classical.choice` and `Quot.sound`):

* `magOf_lt_magOf`: the scaled magnitude is strictly increasing in `exponent·2^M + fraction`.
* `compare_encodeKey`: comparing keys as unsigned integers is exactly `specCmp`, for every
  format with `E ≥ 1`.
* `specCmp_self`, `specCmp_swap`, `specCmp_trans_lt`, `specCmp_trans_le`: `specCmp` is a
  lawful total preorder. `encodeKey_eq_iff`: equal keys ↔ equal values.
* `toNat_encodeNumber64`, `compare_encodeNumber64` (and the binary32 versions): the
  bit-twiddling code computes `encodeKey`, so its key order is `OrderedFloat::cmp`.
* `decode_ofInt32`, `realValue_ofInt32`, `specCmp64_ofInt32`: `i as f64` denotes exactly
  `i`, and comparing two converted `i32`s in `f64` is `i32` comparison.
* `decode_widen`, `realValue_widen`, `specCmp64_widen`: `f32 as f64` keeps the exact value,
  so `OrderedFloat<f64>` on widened values equals `OrderedFloat<f32>`.
* `specCmp64_ofInt32_widen`, `specCmp64_ofInt32_widen_real`: a mixed Int/Float comparison
  in `f64` is the exact comparison of the integer with the real value of the float.
* `compare_prefixKey`, `prefixKey_eq_iff`: end to end, the numeric prefix-sort key order is
  exactly the numeric part of `compare_values`, and equal keys mean `compare_values` says
  `Equal`. This justifies the sort comparator's `continue` on equal numeric slots.
* `lexCmp_numericSlot`: the same holds for the bytewise (`[u8]::cmp`) comparison of whole
  key slots: null byte, type tag, big-endian key bytes and zero padding.

Modelling assumptions (not proved here):

* The slot layout `numericSlot` (null byte `0x00`, tag `0x02`, `to_be_bytes` of the key,
  zero padding) is transcribed from `encode_value`, not derived from the Rust source.
* Rust leaves the NaN payload of `f32 as f64` unspecified. `widen` keeps the payload, but
  every NaN decodes to `.nan`, so no result here depends on that choice.
* `Value::Int` payloads lie in the `i32` range (`NumValue.Valid`).
* Descending order (inverted bytes) and non-numeric values are out of scope.
-/

namespace Logq.IEEE

/-! ## 1. Order-faithful extended values -/

/-- The meaning of a float bit pattern, up to order. `fin z` is a finite value with signed
scaled magnitude `z`: the real value is `z` times a fixed positive power of two that depends
only on the format. Both zeros are `fin 0`. -/
inductive XVal where
  | negInf
  | fin (z : Int)
  | posInf
  | nan
  deriving DecidableEq, Repr

namespace XVal

/-- Order on `XVal` following `ordered_float::OrderedFloat::cmp` (ordered-float 5.3.0,
`src/lib.rs`): NaN is equal to NaN and greater than everything else, `-∞` is least, `+∞` is
greatest among non-NaN values, and finite values compare by signed scaled magnitude. -/
def cmp : XVal → XVal → Ordering
  | nan, nan => .eq
  | nan, _ => .gt
  | _, nan => .lt
  | negInf, negInf => .eq
  | negInf, _ => .lt
  | _, negInf => .gt
  | posInf, posInf => .eq
  | posInf, _ => .gt
  | _, posInf => .lt
  | fin x, fin y => compare x y

theorem cmp_self (x : XVal) : x.cmp x = .eq := by
  cases x <;> simp [cmp]

theorem cmp_swap (x y : XVal) : y.cmp x = (x.cmp y).swap := by
  cases x <;> cases y <;> simp [cmp, Int.compare_swap]

theorem cmp_trans_lt {x y z : XVal} (h₁ : x.cmp y = .lt) (h₂ : y.cmp z = .lt) :
    x.cmp z = .lt := by
  cases x <;> cases y <;> cases z <;> simp_all [cmp, Int.compare_eq_lt] <;> omega

theorem cmp_trans_le {x y z : XVal} (h₁ : x.cmp y ≠ .gt) (h₂ : y.cmp z ≠ .gt) :
    x.cmp z ≠ .gt := by
  cases x <;> cases y <;> cases z <;> simp_all [cmp, Int.compare_eq_gt] <;> omega

/-- Multiply the finite part by `c`. Used to move between formats with different units. -/
def scale (c : Int) : XVal → XVal
  | fin z => fin (z * c)
  | x => x

end XVal

/-- A strictly increasing map on `Int` preserves `compare`. -/
theorem Int.compare_of_strictMono {f : Int → Int} (hf : ∀ x y, x < y → f x < f y) (x y : Int) :
    compare (f x) (f y) = compare x y := by
  rcases Int.lt_trichotomy x y with h | h | h
  · rw [Int.compare_eq_lt.mpr h, Int.compare_eq_lt.mpr (hf _ _ h)]
  · subst h; rw [Int.compare_eq_eq.mpr rfl, Int.compare_eq_eq.mpr rfl]
  · rw [Int.compare_eq_gt.mpr h, Int.compare_eq_gt.mpr (hf _ _ h)]

/-- Rescaling finite values by a positive factor does not change the order. -/
theorem XVal.cmp_scale {c : Int} (hc : 0 < c) (x y : XVal) :
    (x.scale c).cmp (y.scale c) = x.cmp y := by
  cases x <;> cases y <;> simp [XVal.scale, XVal.cmp]
  exact Int.compare_of_strictMono (f := fun z => z * c)
    (fun _ _ h => Int.mul_lt_mul_of_pos_right h hc) _ _

/-- `compare` on `Nat` agrees with `compare` on the `Int` casts. -/
theorem Nat.compare_eq_intCompare (a b : Nat) : compare a b = compare (a : Int) (b : Int) := by
  rcases Nat.lt_trichotomy a b with h | h | h
  · rw [Nat.compare_eq_lt.mpr h, Int.compare_eq_lt.mpr (by omega)]
  · subst h; rw [Nat.compare_eq_eq.mpr rfl, Int.compare_eq_eq.mpr rfl]
  · rw [Nat.compare_eq_gt.mpr h, Int.compare_eq_gt.mpr (by omega)]

/-! ## 2. A generic binary interchange format

`E` exponent bits and `M` fraction bits. Patterns are naturals below `2 ^ width E M`. -/

section Format
variable (E M : Nat)

/-- Total width `W = 1 + E + M` (64 for `f64`, 32 for `f32`). -/
def width : Nat := 1 + E + M
/-- Fraction field: the low `M` bits. -/
def fracOf (a : Nat) : Nat := a % 2 ^ M
/-- Biased exponent field: bits `M .. M+E-1`. -/
def expOf (a : Nat) : Nat := a / 2 ^ M % 2 ^ E
/-- Sign bit: bit `E + M`. -/
def signOf (a : Nat) : Bool := a.testBit (E + M)
/-- The all-ones exponent `2^E - 1` (infinities and NaNs). -/
def expMax : Nat := 2 ^ E - 1
/-- NaN: exponent all ones, fraction nonzero (`value.is_nan()` in `encode_number`,
`src/execution/prefix_sort.rs`). -/
def isNaN (a : Nat) : Bool := expOf E M a == expMax E && fracOf M a != 0
/-- Infinity: exponent all ones, fraction zero. -/
def isInf (a : Nat) : Bool := expOf E M a == expMax E && fracOf M a == 0
/-- Zero of either sign (`value == 0.0` in `encode_number`, `src/execution/prefix_sort.rs`). -/
def isZero (a : Nat) : Bool := expOf E M a == 0 && fracOf M a == 0
/-- Scaled magnitude of a finite value with biased exponent `e` and fraction `f`: `f` when
subnormal (`e = 0`), else `(2^M + f) · 2^(e-1)`. The real magnitude is
`magOf M e f · 2^(1 - bias - M)` (see `realValue_pack`). -/
def magOf (e f : Nat) : Nat := if e = 0 then f else (2 ^ M + f) * 2 ^ (e - 1)

/-- Order-faithful meaning of a bit pattern. -/
def decode (a : Nat) : XVal :=
  if isNaN E M a then .nan
  else if isInf E M a then (if signOf E M a then .negInf else .posInf)
  else
    let m : Int := magOf M (expOf E M a) (fracOf M a)
    .fin (if signOf E M a then -m else m)

/-- `<OrderedFloat<T> as Ord>::cmp` on bit patterns (ordered-float 5.3.0, `src/lib.rs`), as
used by `compare_values` in `src/execution/prefix_sort.rs`: NaNs are equal and greatest,
`-0 = +0`, infinities are extreme, finite values compare by signed magnitude. -/
def specCmp (a b : Nat) : Ordering := (decode E M a).cmp (decode E M b)

/-- Generic `encode_number` (`src/execution/prefix_sort.rs`). NaN gives `2^W - 1`
(`u64::MAX`). Either zero gives the key of `+0.0`, which is `2^(W-1)`. A set sign bit gives
`!bits = 2^W - 1 - bits`. Otherwise the key is `bits ^ (1 << (W-1)) = bits + 2^(W-1)`. -/
def encodeKey (a : Nat) : Nat :=
  if isNaN E M a then 2 ^ width E M - 1
  else if isZero E M a then 2 ^ (width E M - 1)
  else if signOf E M a then 2 ^ width E M - 1 - a
  else a + 2 ^ (width E M - 1)

/-! ### 2.1 The key monotonicity lemma -/

theorem magOf_lt {e f : Nat} (hf : f < 2 ^ M) : magOf M e f < 2 ^ M * 2 ^ e := by
  unfold magOf
  split
  · subst_vars; simpa using hf
  · rename_i he
    have h1 : 2 ^ e = 2 * 2 ^ (e - 1) := by
      rw [← Nat.pow_succ']; congr 1; omega
    rw [h1, ← Nat.mul_assoc]
    exact Nat.mul_lt_mul_of_pos_right (by omega) (Nat.two_pow_pos _)

theorem le_magOf {e f : Nat} (he : 1 ≤ e) : 2 ^ M * 2 ^ (e - 1) ≤ magOf M e f := by
  have he' : ¬ e = 0 := by omega
  simp only [magOf, he', ↓reduceIte]
  exact Nat.mul_le_mul_right _ (by omega)

/-- **Key lemma.** The scaled magnitude is strictly increasing in the `W-1`-bit number
`exponent · 2^M + fraction`. So, for non-negative finite values, the unsigned order of the
bit patterns is the numeric order. -/
theorem magOf_lt_magOf {e₁ f₁ e₂ f₂ : Nat} (hf₁ : f₁ < 2 ^ M) (hf₂ : f₂ < 2 ^ M)
    (h : e₁ * 2 ^ M + f₁ < e₂ * 2 ^ M + f₂) : magOf M e₁ f₁ < magOf M e₂ f₂ := by
  rcases Nat.lt_trichotomy e₁ e₂ with he | he | he
  · calc magOf M e₁ f₁ < 2 ^ M * 2 ^ e₁ := magOf_lt M hf₁
      _ ≤ 2 ^ M * 2 ^ (e₂ - 1) :=
          Nat.mul_le_mul_left _ (Nat.pow_le_pow_right (by omega) (by omega))
      _ ≤ magOf M e₂ f₂ := le_magOf M (by omega)
  · subst he
    have hf : f₁ < f₂ := by omega
    unfold magOf
    split
    · exact hf
    · exact Nat.mul_lt_mul_of_pos_right (by omega) (Nat.two_pow_pos _)
  · exfalso
    have : (e₂ + 1) * 2 ^ M ≤ e₁ * 2 ^ M := Nat.mul_le_mul_right _ he
    rw [Nat.add_mul, Nat.one_mul] at this
    omega

/-! ### 2.2 Field decomposition

`low a` is the pattern without its sign bit, that is `exponent · 2^M + fraction`. -/

/-- The pattern without its sign bit: `exponent · 2^M + fraction`. -/
def low (a : Nat) : Nat := a % 2 ^ (E + M)

theorem expOf_eq_low (a : Nat) : expOf E M a = low E M a / 2 ^ M := by
  unfold expOf low
  rw [Nat.pow_add, Nat.mul_comm, Nat.mod_mul_right_div_self]

theorem fracOf_eq_low (a : Nat) : fracOf M a = low E M a % 2 ^ M := by
  unfold fracOf low
  rw [Nat.mod_mod_of_dvd _ (Nat.pow_dvd_pow 2 (by omega))]

theorem two_pow_width : 2 ^ width E M = 2 * 2 ^ (E + M) := by
  unfold width
  rw [show 1 + E + M = (E + M) + 1 by omega, Nat.pow_succ, Nat.mul_comm]

theorem width_sub_one : width E M - 1 = E + M := by unfold width; omega

theorem expMax_succ_mul : (expMax E + 1) * 2 ^ M = 2 ^ (E + M) := by
  have h1 : expMax E + 1 = 2 ^ E := by unfold expMax; have := Nat.two_pow_pos E; omega
  rw [h1, ← Nat.pow_add]

theorem low_lt (a : Nat) : low E M a < (expMax E + 1) * 2 ^ M := by
  rw [expMax_succ_mul]; exact Nat.mod_lt _ (Nat.two_pow_pos _)

theorem signOf_eq {a : Nat} (ha : a < 2 ^ width E M) :
    signOf E M a = decide (2 ^ (E + M) ≤ a) := by
  unfold signOf
  by_cases h : 2 ^ (E + M) ≤ a
  · rw [decide_eq_true h]
    apply Nat.testBit_of_two_pow_le_and_two_pow_add_one_gt h
    rw [Nat.pow_succ]; have := two_pow_width E M; omega
  · rw [decide_eq_false h]
    exact Nat.testBit_lt_two_pow (by omega)

theorem decomp {a : Nat} (ha : a < 2 ^ width E M) :
    a = (if signOf E M a then 2 ^ (E + M) else 0) + low E M a := by
  rw [signOf_eq E M ha]
  have hW := two_pow_width E M
  unfold low
  by_cases h : 2 ^ (E + M) ≤ a
  · rw [decide_eq_true h, Nat.mod_eq_sub_mod h, Nat.mod_eq_of_lt (by omega)]
    simp only [↓reduceIte]; omega
  · rw [decide_eq_false h, Nat.mod_eq_of_lt (by omega)]
    simp

theorem div_eq_iff_of_lt {L N Q : Nat} (hL : L < (N + 1) * Q) :
    L / Q = N ↔ N * Q ≤ L := by
  constructor
  · intro h; rw [← h]; exact Nat.div_mul_le_self L Q
  · intro h; exact Nat.div_eq_of_lt_le h hL

theorem isNaN_iff (a : Nat) : isNaN E M a = true ↔ expMax E * 2 ^ M < low E M a := by
  simp only [isNaN, expOf_eq_low E M, fracOf_eq_low E M, Bool.and_eq_true, beq_iff_eq,
    bne_iff_ne, ne_eq]
  have hL := low_lt E M a
  generalize low E M a = L at *
  generalize expMax E = N at *
  have hQ := Nat.two_pow_pos M
  generalize 2 ^ M = Q at *
  have hdm := Nat.div_add_mod' L Q
  constructor
  · rintro ⟨h1, h2⟩
    rw [h1] at hdm; omega
  · intro h
    have h1 : L / Q = N := (div_eq_iff_of_lt hL).mpr (by omega)
    rw [h1] at hdm
    exact ⟨h1, by omega⟩

theorem isInf_iff (a : Nat) : isInf E M a = true ↔ low E M a = expMax E * 2 ^ M := by
  simp only [isInf, expOf_eq_low E M, fracOf_eq_low E M, Bool.and_eq_true, beq_iff_eq]
  have hL := low_lt E M a
  generalize low E M a = L at *
  generalize expMax E = N at *
  have hQ := Nat.two_pow_pos M
  generalize 2 ^ M = Q at *
  have hdm := Nat.div_add_mod' L Q
  constructor
  · rintro ⟨h1, h2⟩
    rw [h1] at hdm; omega
  · intro h
    have h1 : L / Q = N := (div_eq_iff_of_lt hL).mpr (by omega)
    rw [h1] at hdm
    exact ⟨h1, by omega⟩

theorem isZero_iff (a : Nat) : isZero E M a = true ↔ low E M a = 0 := by
  simp only [isZero, expOf_eq_low E M, fracOf_eq_low E M, Bool.and_eq_true, beq_iff_eq]
  have hdm := Nat.div_add_mod' (low E M a) (2 ^ M)
  generalize low E M a = L at *
  generalize 2 ^ M = Q at *
  constructor
  · rintro ⟨h1, h2⟩
    rw [h1, h2] at hdm; omega
  · intro h; subst h; simp

/-! ### 2.3 Ranks

For a non-NaN pattern, `rank` is `±low`. The key is `2^(E+M) + gShift rank` with `gShift`
strictly increasing. The decoded value is `ofRank rank`, and `ofRank` is strictly increasing
on `[-(expMax·2^M), expMax·2^M]`. -/

/-- Scaled magnitude as a function of `low`. -/
def magL (L : Nat) : Nat := magOf M (L / 2 ^ M) (L % 2 ^ M)

theorem magL_lt_magL {L₁ L₂ : Nat} (h : L₁ < L₂) : magL M L₁ < magL M L₂ := by
  apply magOf_lt_magOf M (Nat.mod_lt _ (Nat.two_pow_pos _)) (Nat.mod_lt _ (Nat.two_pow_pos _))
  rw [Nat.div_add_mod', Nat.div_add_mod']; exact h

theorem magL_zero : magL M 0 = 0 := by simp [magL, magOf]

/-- Signed scaled magnitude of a signed `low` value. -/
def sgnMag (x : Int) : Int :=
  if x < 0 then -(magL M (-x).toNat : Int) else (magL M x.toNat : Int)

theorem sgnMag_lt_sgnMag {x y : Int} (h : x < y) : sgnMag M x < sgnMag M y := by
  unfold sgnMag
  by_cases hx : x < 0 <;> by_cases hy : y < 0 <;> simp only [hx, hy, ↓reduceIte]
  · have := magL_lt_magL M (show (-y).toNat < (-x).toNat by omega); omega
  · have := magL_lt_magL M (show 0 < (-x).toNat by omega)
    rw [magL_zero] at this; omega
  · omega
  · have := magL_lt_magL M (show x.toNat < y.toNat by omega); omega

/-- Value of a rank, where `NQ = expMax · 2^M` is the rank of `+∞`. -/
def ofRank (NQ x : Int) : XVal :=
  if NQ ≤ x then .posInf else if x ≤ -NQ then .negInf else .fin (sgnMag M x)

theorem ofRank_lt {NQ x y : Int} (hx : -NQ ≤ x) (hy : y ≤ NQ) (h : x < y) :
    (ofRank M NQ x).cmp (ofRank M NQ y) = .lt := by
  unfold ofRank
  by_cases hx1 : NQ ≤ x
  · omega
  by_cases hx2 : x ≤ -NQ
  · have hy1 : ¬ y ≤ -NQ := by omega
    simp only [hx1, hx2, hy1, ↓reduceIte]
    split <;> rfl
  · simp only [hx1, hx2, ↓reduceIte]
    by_cases hy1 : NQ ≤ y
    · simp only [hy1, ↓reduceIte]; rfl
    · have hy2 : ¬ y ≤ -NQ := by omega
      simp only [hy1, hy2, ↓reduceIte, XVal.cmp]
      exact Int.compare_eq_lt.mpr (sgnMag_lt_sgnMag M h)

theorem ofRank_cmp {NQ x y : Int} (hx : -NQ ≤ x ∧ x ≤ NQ)
    (hy : -NQ ≤ y ∧ y ≤ NQ) : (ofRank M NQ x).cmp (ofRank M NQ y) = compare x y := by
  rcases Int.lt_trichotomy x y with h | h | h
  · rw [ofRank_lt M hx.1 hy.2 h, Int.compare_eq_lt.mpr h]
  · subst h; rw [XVal.cmp_self, Int.compare_eq_eq.mpr rfl]
  · rw [XVal.cmp_swap, ofRank_lt M hy.1 hx.2 h, Int.compare_eq_gt.mpr h]; rfl

/-- Signed rank `±low` of a pattern. -/
def rank (a : Nat) : Int := if signOf E M a then -(low E M a : Int) else (low E M a : Int)

/-- Negative ranks lose one so that `-0` and `+0` can share the key `2^(E+M)`. -/
def gShift (x : Int) : Int := if x < 0 then x - 1 else x

theorem gShift_lt_gShift {x y : Int} (h : x < y) : gShift x < gShift y := by
  unfold gShift; split <;> split <;> omega

theorem encodeKey_eq_rank {a : Nat} (ha : a < 2 ^ width E M) (hN : isNaN E M a = false) :
    (encodeKey E M a : Int) = ((2 ^ (E + M) : Nat) : Int) + gShift (rank E M a) := by
  have hd := decomp E M ha
  have hz := isZero_iff E M a
  have hW := two_pow_width E M
  have hLt : low E M a < 2 ^ (E + M) := Nat.mod_lt _ (Nat.two_pow_pos _)
  unfold encodeKey rank gShift
  rw [width_sub_one, hW]
  simp only [hN, Bool.false_eq_true, ↓reduceIte]
  generalize low E M a = L at *
  generalize 2 ^ (E + M) = P at *
  cases hs : signOf E M a <;> cases hZ : isZero E M a <;>
    simp only [hs, hZ, Bool.false_eq_true, ↓reduceIte, true_iff, false_iff] at hd hz ⊢
  · have h1 : ¬ (L : Int) < 0 := by omega
    simp only [h1, ↓reduceIte]; omega
  · subst hz; simp
  · have h1 : -(L : Int) < 0 := by omega
    simp only [h1, ↓reduceIte]; omega
  · subst hz; simp

theorem low_le_of_not_nan {a : Nat} (hN : isNaN E M a = false) :
    low E M a ≤ expMax E * 2 ^ M := by
  have := isNaN_iff E M a
  rw [hN] at this; simp at this; omega

theorem decode_eq_ofRank (hE : 1 ≤ E) {a : Nat} (hN : isNaN E M a = false) :
    decode E M a = ofRank M ((expMax E * 2 ^ M : Nat) : Int) (rank E M a) := by
  have hle := low_le_of_not_nan E M hN
  have hI := isInf_iff E M a
  have hpos : 0 < expMax E * 2 ^ M :=
    Nat.mul_pos (by unfold expMax; have := Nat.pow_le_pow_right (n := 2) (by omega) hE; simp at this; omega)
      (Nat.two_pow_pos _)
  unfold decode ofRank rank
  simp only [hN, Bool.false_eq_true, ↓reduceIte]
  rw [expOf_eq_low E M, fracOf_eq_low E M]
  generalize expMax E * 2 ^ M = NQ at *
  cases hs : signOf E M a <;> cases hi : isInf E M a <;>
    simp only [hi, Bool.false_eq_true, ↓reduceIte, true_iff, false_iff] at hI ⊢
  · have h1 : ¬ ((NQ : Nat) : Int) ≤ (low E M a : Int) := by omega
    have h2 : ¬ (low E M a : Int) ≤ -((NQ : Nat) : Int) := by omega
    simp only [h1, h2, ↓reduceIte, sgnMag, magL]
    have h3 : ¬ (low E M a : Int) < 0 := by omega
    simp [h3]
  · have h1 : ((NQ : Nat) : Int) ≤ (low E M a : Int) := by omega
    simp [h1]
  · have h1 : ¬ ((NQ : Nat) : Int) ≤ -(low E M a : Int) := by omega
    have h2 : ¬ -(low E M a : Int) ≤ -((NQ : Nat) : Int) := by omega
    simp only [h1, h2, ↓reduceIte, sgnMag, magL]
    by_cases h0 : low E M a = 0
    · simp [h0, magOf]
    · have h3 : -(low E M a : Int) < 0 := by omega
      simp only [h3, ↓reduceIte, Int.neg_neg, Int.toNat_natCast]
  · have h1 : ¬ ((NQ : Nat) : Int) ≤ -(low E M a : Int) := by omega
    have h2 : -(low E M a : Int) ≤ -((NQ : Nat) : Int) := by omega
    simp [h1, h2]

theorem rank_bound {a : Nat} (hN : isNaN E M a = false) :
    -((expMax E * 2 ^ M : Nat) : Int) ≤ rank E M a ∧ rank E M a ≤ ((expMax E * 2 ^ M : Nat) : Int) := by
  have := low_le_of_not_nan E M hN
  unfold rank; split <;> omega

theorem compare_shift (P x y : Int) : compare (P + gShift x) (P + gShift y) = compare x y :=
  Int.compare_of_strictMono (f := fun x => P + gShift x)
    (fun x y h => by have := gShift_lt_gShift h; omega) x y

theorem encodeKey_nan {a : Nat} (h : isNaN E M a = true) :
    encodeKey E M a = 2 ^ width E M - 1 := by
  simp [encodeKey, h]

theorem decode_nan {a : Nat} (h : isNaN E M a = true) : decode E M a = .nan := by
  simp [decode, h]

theorem decode_cmp_nan {a : Nat} (h : isNaN E M a = false) : (decode E M a).cmp .nan = .lt := by
  unfold decode
  simp only [h, Bool.false_eq_true, ↓reduceIte]
  split
  · split <;> rfl
  · rfl

theorem encodeKey_lt_nan {a b : Nat} (ha : a < 2 ^ width E M) (hna : isNaN E M a = false)
    (hnb : isNaN E M b = true) : encodeKey E M a < encodeKey E M b := by
  have h1 := encodeKey_eq_rank E M ha hna
  have h2 := encodeKey_nan E M hnb
  have h3 := rank_bound E M hna
  have h4 := (isNaN_iff E M b).mp hnb
  have h5 : low E M b < 2 ^ (E + M) := Nat.mod_lt _ (Nat.two_pow_pos _)
  have hW := two_pow_width E M
  have hP : expMax E * 2 ^ M + 2 ^ M = 2 ^ (E + M) := by
    rw [← expMax_succ_mul, Nat.add_mul, Nat.one_mul]
  have h6 : gShift (rank E M a) ≤ rank E M a := by unfold gShift; split <;> omega
  rw [h2, hW]
  generalize expMax E * 2 ^ M = NQ at *
  generalize 2 ^ (E + M) = P at *
  generalize 2 ^ M = Q at *
  generalize gShift (rank E M a) = g at *
  generalize rank E M a = r at *
  omega

/-! ### 2.4 Headline theorem -/

/-- **Headline theorem (generic).** For any format with at least one exponent bit and any
two valid bit patterns, comparing the `encode_number` keys as unsigned integers gives
exactly the `OrderedFloat::cmp` order of the two floats. -/
theorem compare_encodeKey (hE : 1 ≤ E) {a b : Nat} (ha : a < 2 ^ width E M)
    (hb : b < 2 ^ width E M) :
    compare (encodeKey E M a) (encodeKey E M b) = specCmp E M a b := by
  unfold specCmp
  cases hna : isNaN E M a <;> cases hnb : isNaN E M b
  · rw [Nat.compare_eq_intCompare, encodeKey_eq_rank E M ha hna, encodeKey_eq_rank E M hb hnb,
      compare_shift, decode_eq_ofRank E M hE hna, decode_eq_ofRank E M hE hnb,
      ofRank_cmp M (rank_bound E M hna) (rank_bound E M hnb)]
  · rw [decode_nan E M hnb, decode_cmp_nan E M hna]
    exact Nat.compare_eq_lt.mpr (encodeKey_lt_nan E M ha hna hnb)
  · rw [decode_nan E M hna, XVal.cmp_swap, decode_cmp_nan E M hnb]
    exact Nat.compare_eq_gt.mpr (encodeKey_lt_nan E M hb hnb hna)
  · rw [decode_nan E M hna, decode_nan E M hnb, encodeKey_nan E M hna, encodeKey_nan E M hnb]
    simp [XVal.cmp]

/-! ### 2.5 Corollaries: `specCmp` is a lawful total preorder -/

/-- `specCmp` is reflexive: every float, including NaN, compares `Equal` to itself. -/
theorem specCmp_self (a : Nat) : specCmp E M a a = .eq := XVal.cmp_self _

/-- Swapping the arguments of `specCmp` swaps the result. -/
theorem specCmp_swap (a b : Nat) : specCmp E M b a = (specCmp E M a b).swap := XVal.cmp_swap _ _

/-- `specCmp` is transitive for `Less`. -/
theorem specCmp_trans_lt {a b c : Nat} (h₁ : specCmp E M a b = .lt) (h₂ : specCmp E M b c = .lt) :
    specCmp E M a c = .lt := XVal.cmp_trans_lt h₁ h₂

/-- `specCmp` is transitive for `Less`-or-`Equal`. -/
theorem specCmp_trans_le {a b c : Nat} (h₁ : specCmp E M a b ≠ .gt) (h₂ : specCmp E M b c ≠ .gt) :
    specCmp E M a c ≠ .gt := XVal.cmp_trans_le h₁ h₂

/-- Two valid patterns get the same key exactly when `OrderedFloat::cmp` calls them equal.
Examples: `-0.0` and `+0.0`, or any two NaNs. -/
theorem encodeKey_eq_iff (hE : 1 ≤ E) {a b : Nat} (ha : a < 2 ^ width E M)
    (hb : b < 2 ^ width E M) : encodeKey E M a = encodeKey E M b ↔ specCmp E M a b = .eq := by
  rw [← compare_encodeKey E M hE ha hb, Nat.compare_eq_eq]

/-- A strictly smaller key means strictly smaller in `OrderedFloat::cmp`, and conversely. -/
theorem encodeKey_lt_iff (hE : 1 ≤ E) {a b : Nat} (ha : a < 2 ^ width E M)
    (hb : b < 2 ^ width E M) : encodeKey E M a < encodeKey E M b ↔ specCmp E M a b = .lt := by
  rw [← compare_encodeKey E M hE ha hb, Nat.compare_eq_lt]

/-! ### 2.6 `OrderedFloat::cmp`, transcribed literally

ordered-float 5.3.0 defines `ge(self, other) = self.0.is_nan() | (self.0 >= other.0)`,
`lt = !ge`, `gt(self, other) = !other.ge(self)`, and
`cmp = if self < other {Less} else if self > other {Greater} else {Equal}`. -/

/-- The primitive IEEE `a >= b` (`PartialOrd::ge` on `f64`/`f32`): false if either operand
is NaN, otherwise the order of the extended reals. -/
def ieeeGe (a b : Nat) : Bool :=
  match decode E M a, decode E M b with
  | .nan, _ => false
  | _, .nan => false
  | x, y => x.cmp y != .lt

/-- `<OrderedFloat<T> as PartialOrd>::ge` (ordered-float 5.3.0, `src/lib.rs`). -/
def orderedGe (a b : Nat) : Bool := isNaN E M a || ieeeGe E M a b

/-- `<OrderedFloat<T> as Ord>::cmp` (ordered-float 5.3.0, `src/lib.rs`), built from `lt` and
`gt` as in the crate. -/
def orderedCmp (a b : Nat) : Ordering :=
  if !orderedGe E M a b then .lt
  else if !orderedGe E M b a then .gt
  else .eq

theorem isNaN_iff_decode (a : Nat) : isNaN E M a = true ↔ decode E M a = .nan := by
  unfold decode
  cases h : isNaN E M a <;> simp only [Bool.false_eq_true, ↓reduceIte, false_iff]
  split
  · split <;> simp
  · simp

/-- `specCmp` is exactly the crate's `OrderedFloat::cmp`, as written in its source. -/
theorem orderedCmp_eq_specCmp (a b : Nat) : orderedCmp E M a b = specCmp E M a b := by
  have ha := isNaN_iff_decode E M a
  have hb := isNaN_iff_decode E M b
  unfold orderedCmp orderedGe ieeeGe specCmp
  generalize isNaN E M a = na at *
  generalize isNaN E M b = nb at *
  generalize decode E M a = x at *
  generalize decode E M b = y at *
  cases x <;> cases y <;> cases na <;> cases nb <;> simp_all [XVal.cmp]
  rename_i x y
  rcases Int.lt_trichotomy x y with h | h | h
  · simp [Int.compare_eq_lt.mpr h]
  · subst h; simp
  · simp [Int.compare_eq_lt.mpr h, Int.compare_eq_gt.mpr h]

/-! ### 2.7 Building patterns from fields -/

theorem pack_low_lt {e f : Nat} (he : e < 2 ^ E) (hf : f < 2 ^ M) :
    e * 2 ^ M + f < 2 ^ (E + M) := by
  rw [Nat.pow_add]
  calc e * 2 ^ M + f < e * 2 ^ M + 2 ^ M := by omega
    _ = (e + 1) * 2 ^ M := by rw [Nat.add_mul, Nat.one_mul]
    _ ≤ 2 ^ E * 2 ^ M := Nat.mul_le_mul_right _ he

theorem low_pack {s e f : Nat} (he : e < 2 ^ E) (hf : f < 2 ^ M) :
    low E M (s * 2 ^ (E + M) + e * 2 ^ M + f) = e * 2 ^ M + f := by
  unfold low
  rw [Nat.add_assoc, Nat.mul_comm s, Nat.mul_add_mod, Nat.mod_eq_of_lt (pack_low_lt E M he hf)]

theorem expOf_pack {s e f : Nat} (he : e < 2 ^ E) (hf : f < 2 ^ M) :
    expOf E M (s * 2 ^ (E + M) + e * 2 ^ M + f) = e := by
  rw [expOf_eq_low, low_pack E M he hf, Nat.add_comm, Nat.add_mul_div_right _ _ (Nat.two_pow_pos M),
    Nat.div_eq_of_lt hf, Nat.zero_add]

theorem fracOf_pack {s e f : Nat} (he : e < 2 ^ E) (hf : f < 2 ^ M) :
    fracOf M (s * 2 ^ (E + M) + e * 2 ^ M + f) = f := by
  rw [fracOf_eq_low E M, low_pack E M he hf, Nat.add_comm, Nat.add_mul_mod_self_right,
    Nat.mod_eq_of_lt hf]

theorem signOf_pack {s e f : Nat} (hs : s < 2) (he : e < 2 ^ E) (hf : f < 2 ^ M) :
    signOf E M (s * 2 ^ (E + M) + e * 2 ^ M + f) = decide (s = 1) := by
  have h1 := pack_low_lt E M he hf
  have hW := two_pow_width E M
  rw [signOf_eq E M (by rcases (by omega : s = 0 ∨ s = 1) with rfl | rfl <;> omega)]
  rw [decide_eq_decide]
  rcases (by omega : s = 0 ∨ s = 1) with rfl | rfl <;> omega

theorem expMax_lt : expMax E < 2 ^ E := by
  unfold expMax; have := Nat.two_pow_pos E; omega

theorem decode_pack_fin {s e f : Nat} (hs : s < 2) (he : e < expMax E) (hf : f < 2 ^ M) :
    decode E M (s * 2 ^ (E + M) + e * 2 ^ M + f) =
      .fin (if s = 1 then -(magOf M e f : Int) else (magOf M e f : Int)) := by
  have he' : e < 2 ^ E := Nat.lt_trans he (expMax_lt E)
  have hlt : e * 2 ^ M + f < expMax E * 2 ^ M := by
    calc e * 2 ^ M + f < (e + 1) * 2 ^ M := by rw [Nat.add_mul, Nat.one_mul]; omega
      _ ≤ expMax E * 2 ^ M := Nat.mul_le_mul_right _ he
  have hN : isNaN E M (s * 2 ^ (E + M) + e * 2 ^ M + f) = false := by
    have := isNaN_iff E M (s * 2 ^ (E + M) + e * 2 ^ M + f)
    rw [low_pack E M he' hf] at this
    cases h : isNaN E M _ <;> simp_all <;> omega
  have hI : isInf E M (s * 2 ^ (E + M) + e * 2 ^ M + f) = false := by
    have := isInf_iff E M (s * 2 ^ (E + M) + e * 2 ^ M + f)
    rw [low_pack E M he' hf] at this
    cases h : isInf E M _ <;> simp_all <;> omega
  unfold decode
  rw [hN, hI, expOf_pack E M he' hf, fracOf_pack E M he' hf, signOf_pack E M hs he' hf]
  simp

theorem decode_pack_inf {s : Nat} (hs : s < 2) :
    decode E M (s * 2 ^ (E + M) + expMax E * 2 ^ M + 0) =
      if s = 1 then .negInf else .posInf := by
  have he := expMax_lt E
  have hf := Nat.two_pow_pos M
  have hN : isNaN E M (s * 2 ^ (E + M) + expMax E * 2 ^ M + 0) = false := by
    have := isNaN_iff E M (s * 2 ^ (E + M) + expMax E * 2 ^ M + 0)
    rw [low_pack E M he hf] at this
    cases h : isNaN E M _ <;> simp_all
  have hI : isInf E M (s * 2 ^ (E + M) + expMax E * 2 ^ M + 0) = true := by
    rw [isInf_iff, low_pack E M he hf]; rfl
  unfold decode
  rw [hN, hI, signOf_pack E M hs he hf]
  simp

theorem decode_pack_nan {s f : Nat} (hf : f < 2 ^ M) (hf0 : f ≠ 0) :
    decode E M (s * 2 ^ (E + M) + expMax E * 2 ^ M + f) = .nan := by
  have he := expMax_lt E
  have hN : isNaN E M (s * 2 ^ (E + M) + expMax E * 2 ^ M + f) = true := by
    rw [isNaN_iff, low_pack E M he hf]; omega
  exact decode_nan E M hN

theorem eq_pack {a : Nat} (ha : a < 2 ^ width E M) :
    a = (if signOf E M a then 1 else 0) * 2 ^ (E + M) + expOf E M a * 2 ^ M + fracOf M a := by
  rw [expOf_eq_low, fracOf_eq_low E M, Nat.add_assoc, Nat.div_add_mod']
  refine (decomp E M ha).trans ?_
  cases signOf E M a <;> simp

end Format

/-! ## 3. Bit-level helper lemmas -/

theorem Nat.xor_two_pow_of_lt {x k : Nat} (h : x < 2 ^ k) : x ^^^ 2 ^ k = x + 2 ^ k := by
  apply Nat.eq_of_testBit_eq
  intro i
  rw [Nat.testBit_xor, Nat.testBit_two_pow, Nat.add_comm]
  rcases Nat.lt_trichotomy i k with hi | hi | hi
  · rw [Nat.testBit_two_pow_add_gt hi]
    simp [Nat.ne_of_gt hi]
  · subst hi
    rw [Nat.testBit_two_pow_add_eq, Nat.testBit_lt_two_pow h]
    simp
  · have h1 : 2 ^ (k + 1) ≤ 2 ^ i := Nat.pow_le_pow_right (by omega) hi
    rw [Nat.pow_succ] at h1
    rw [Nat.testBit_lt_two_pow (x := x) (by omega), Nat.testBit_lt_two_pow (by omega)]
    simp [Nat.ne_of_lt hi]

theorem Nat.and_two_pow_eq_zero_iff {x k : Nat} (h : x < 2 ^ (k + 1)) :
    x &&& 2 ^ k = 0 ↔ x < 2 ^ k := by
  constructor
  · intro h0
    apply Nat.lt_of_not_le
    intro hx
    have h1 := Nat.testBit_of_two_pow_le_and_two_pow_add_one_gt hx h
    have h2 : (x &&& 2 ^ k).testBit k = true := by
      rw [Nat.testBit_and, h1, Nat.testBit_two_pow]; simp
    rw [h0, Nat.zero_testBit] at h2
    exact Bool.false_ne_true h2
  · intro hx
    apply Nat.eq_of_testBit_eq
    intro i
    rw [Nat.testBit_and, Nat.testBit_two_pow, Nat.zero_testBit]
    by_cases hi : k = i
    · subst hi; rw [Nat.testBit_lt_two_pow hx]; simp
    · simp [hi]

/-! ## 4. binary64: `encode_number` and `OrderedFloat<f64>` -/

/-- `f64::is_nan` on the bit pattern (`value.is_nan()` in `encode_number`,
`src/execution/prefix_sort.rs`): the bits other than the sign exceed those of `+∞`. -/
def isNaN64 (b : UInt64) : Bool := decide (0x7FF0_0000_0000_0000 < b &&& 0x7FFF_FFFF_FFFF_FFFF)

/-- `value == 0.0` on the bit pattern (true for `+0.0` and `-0.0`), as in `encode_number`
(`src/execution/prefix_sort.rs`). -/
def isZero64 (b : UInt64) : Bool := (b &&& 0x7FFF_FFFF_FFFF_FFFF) == 0

/-- `encode_number` in `src/execution/prefix_sort.rs`, on `value.to_bits()`, transcribed
line by line (`0.0f64.to_bits()` is `0`). -/
def encodeNumber64 (b : UInt64) : UInt64 :=
  if isNaN64 b then 0xFFFF_FFFF_FFFF_FFFF
  else
    let bits := if isZero64 b then 0 else b
    if bits &&& ((1 : UInt64) <<< 63) ≠ 0 then ~~~bits else bits ^^^ ((1 : UInt64) <<< 63)

/-- `<OrderedFloat<f64> as Ord>::cmp` on bit patterns (the mixed Int/Float arms of
`compare_values`, `src/execution/prefix_sort.rs`). -/
def specCmp64 (a b : UInt64) : Ordering := specCmp 11 52 a.toNat b.toNat

theorem isNaN64_eq (b : UInt64) : isNaN64 b = isNaN 11 52 b.toNat := by
  apply Bool.eq_iff_iff.mpr
  rw [isNaN_iff, isNaN64, decide_eq_true_iff, UInt64.lt_iff_toNat_lt, UInt64.toNat_and]
  show 0x7FF0_0000_0000_0000 < b.toNat &&& (2 ^ 63 - 1) ↔ _
  rw [Nat.and_two_pow_sub_one_eq_mod]
  exact Iff.rfl

theorem isZero64_eq (b : UInt64) : isZero64 b = isZero 11 52 b.toNat := by
  apply Bool.eq_iff_iff.mpr
  rw [isZero_iff, isZero64, beq_iff_eq, ← UInt64.toNat_inj, UInt64.toNat_and, UInt64.toNat_zero]
  show b.toNat &&& (2 ^ 63 - 1) = 0 ↔ _
  rw [Nat.and_two_pow_sub_one_eq_mod]
  exact Iff.rfl

/-- The `UInt64` bit-twiddling in `encode_number` computes the generic key `encodeKey`
for binary64. -/
theorem toNat_encodeNumber64 (b : UInt64) :
    (encodeNumber64 b).toNat = encodeKey 11 52 b.toNat := by
  have hb : b.toNat < 2 ^ 64 := b.toNat_lt
  have hs : signOf 11 52 b.toNat = decide (2 ^ 63 ≤ b.toNat) := signOf_eq 11 52 hb
  have h63 : ((1 : UInt64) <<< 63).toNat = 2 ^ 63 := rfl
  unfold encodeNumber64 encodeKey
  rw [isNaN64_eq, isZero64_eq,
    show 2 ^ width 11 52 = 2 ^ 64 from rfl, show 2 ^ (width 11 52 - 1) = 2 ^ 63 from rfl]
  cases hN : isNaN 11 52 b.toNat
  · cases hZ : isZero 11 52 b.toNat
    · simp only [Bool.false_eq_true, ↓reduceIte]
      rw [hs]
      by_cases h : 2 ^ 63 ≤ b.toNat
      · have hne : b &&& ((1 : UInt64) <<< 63) ≠ 0 := by
          rw [Ne, ← UInt64.toNat_inj, UInt64.toNat_and, h63, UInt64.toNat_zero,
            Nat.and_two_pow_eq_zero_iff (by omega)]
          omega
        simp only [decide_eq_true h, ↓reduceIte]
        split
        · rw [UInt64.toNat_not]
        · contradiction
      · have heq : b &&& ((1 : UInt64) <<< 63) = 0 := by
          rw [← UInt64.toNat_inj, UInt64.toNat_and, h63, UInt64.toNat_zero,
            Nat.and_two_pow_eq_zero_iff (by omega)]
          omega
        simp only [decide_eq_false h, Bool.false_eq_true, ↓reduceIte]
        split
        · contradiction
        · rw [UInt64.toNat_xor, h63]
          exact Nat.xor_two_pow_of_lt (by omega)
    · simp only [Bool.false_eq_true, ↓reduceIte]
      rfl
  · simp only [↓reduceIte]
    rfl

/-- **Headline theorem (binary64).** For any two `f64` bit patterns, comparing the
`encode_number` keys as unsigned 64-bit integers gives exactly `OrderedFloat<f64>::cmp`. -/
theorem compare_encodeNumber64 (a b : UInt64) :
    compare (encodeNumber64 a).toNat (encodeNumber64 b).toNat = specCmp64 a b := by
  rw [toNat_encodeNumber64, toNat_encodeNumber64]
  exact compare_encodeKey 11 52 (by decide) a.toNat_lt b.toNat_lt

/-! ## 5. binary32: `OrderedFloat<f32>`

Rust never encodes `f32` keys directly (it widens to `f64` first). This instance shows that
`OrderedFloat<f32>::cmp`, which `compare_values` uses for Float/Float, is computed by the
same construction. -/

/-- `f32::is_nan` on the bit pattern. -/
def isNaN32 (b : UInt32) : Bool := decide (0x7F80_0000 < b &&& 0x7FFF_FFFF)

/-- `value == 0.0` for `f32` on the bit pattern. -/
def isZero32 (b : UInt32) : Bool := (b &&& 0x7FFF_FFFF) == 0

/-- The binary32 analogue of `encode_number`. No Rust counterpart; same shape as
`encodeNumber64`. -/
def encodeNumber32 (b : UInt32) : UInt32 :=
  if isNaN32 b then 0xFFFF_FFFF
  else
    let bits := if isZero32 b then 0 else b
    if bits &&& ((1 : UInt32) <<< 31) ≠ 0 then ~~~bits else bits ^^^ ((1 : UInt32) <<< 31)

/-- `<OrderedFloat<f32> as Ord>::cmp` on bit patterns (the Float/Float arm of
`compare_values`, `src/execution/prefix_sort.rs`). -/
def specCmp32 (a b : UInt32) : Ordering := specCmp 8 23 a.toNat b.toNat

theorem isNaN32_eq (b : UInt32) : isNaN32 b = isNaN 8 23 b.toNat := by
  apply Bool.eq_iff_iff.mpr
  rw [isNaN_iff, isNaN32, decide_eq_true_iff, UInt32.lt_iff_toNat_lt, UInt32.toNat_and]
  show 0x7F80_0000 < b.toNat &&& (2 ^ 31 - 1) ↔ _
  rw [Nat.and_two_pow_sub_one_eq_mod]
  exact Iff.rfl

theorem isZero32_eq (b : UInt32) : isZero32 b = isZero 8 23 b.toNat := by
  apply Bool.eq_iff_iff.mpr
  rw [isZero_iff, isZero32, beq_iff_eq, ← UInt32.toNat_inj, UInt32.toNat_and, UInt32.toNat_zero]
  show b.toNat &&& (2 ^ 31 - 1) = 0 ↔ _
  rw [Nat.and_two_pow_sub_one_eq_mod]
  exact Iff.rfl

/-- The `UInt32` bit-twiddling computes the generic key `encodeKey` for binary32. -/
theorem toNat_encodeNumber32 (b : UInt32) :
    (encodeNumber32 b).toNat = encodeKey 8 23 b.toNat := by
  have hb : b.toNat < 2 ^ 32 := b.toNat_lt
  have hs : signOf 8 23 b.toNat = decide (2 ^ 31 ≤ b.toNat) := signOf_eq 8 23 hb
  have h31 : ((1 : UInt32) <<< 31).toNat = 2 ^ 31 := rfl
  unfold encodeNumber32 encodeKey
  rw [isNaN32_eq, isZero32_eq,
    show 2 ^ width 8 23 = 2 ^ 32 from rfl, show 2 ^ (width 8 23 - 1) = 2 ^ 31 from rfl]
  cases hN : isNaN 8 23 b.toNat
  · cases hZ : isZero 8 23 b.toNat
    · simp only [Bool.false_eq_true, ↓reduceIte]
      rw [hs]
      by_cases h : 2 ^ 31 ≤ b.toNat
      · have hne : b &&& ((1 : UInt32) <<< 31) ≠ 0 := by
          rw [Ne, ← UInt32.toNat_inj, UInt32.toNat_and, h31, UInt32.toNat_zero,
            Nat.and_two_pow_eq_zero_iff (by omega)]
          omega
        simp only [decide_eq_true h, ↓reduceIte]
        split
        · rw [UInt32.toNat_not]
        · contradiction
      · have heq : b &&& ((1 : UInt32) <<< 31) = 0 := by
          rw [← UInt32.toNat_inj, UInt32.toNat_and, h31, UInt32.toNat_zero,
            Nat.and_two_pow_eq_zero_iff (by omega)]
          omega
        simp only [decide_eq_false h, Bool.false_eq_true, ↓reduceIte]
        split
        · contradiction
        · rw [UInt32.toNat_xor, h31]
          exact Nat.xor_two_pow_of_lt (by omega)
    · simp only [Bool.false_eq_true, ↓reduceIte]
      rfl
  · simp only [↓reduceIte]
    rfl

/-- **Headline theorem (binary32).** For any two `f32` bit patterns, comparing the keys as
unsigned 32-bit integers gives exactly `OrderedFloat<f32>::cmp`. -/
theorem compare_encodeNumber32 (a b : UInt32) :
    compare (encodeNumber32 a).toNat (encodeNumber32 b).toNat = specCmp32 a b := by
  rw [toNat_encodeNumber32, toNat_encodeNumber32]
  exact compare_encodeKey 8 23 (by decide) a.toNat_lt b.toNat_lt

/-! ## 6. Exact conversions: `i as f64` and `f32 as f64`

The elaborator may fold literals such as `2 ^ 1074`. That is cheap with GMP, so the folding
threshold is raised for the rest of the file. -/

set_option exponentiation.threshold 1100

theorem frac_normalize_lt {M n : Nat} (hn : n ≠ 0) (hk : n.log2 ≤ M) :
    (n - 2 ^ n.log2) * 2 ^ (M - n.log2) < 2 ^ M := by
  have h1 := Nat.log2_self_le hn
  have h2 := Nat.lt_log2_self (n := n)
  generalize n.log2 = k at *
  have h3 : 2 ^ M = 2 ^ k * 2 ^ (M - k) := by rw [← Nat.pow_add]; congr 1; omega
  rw [h3]
  apply Nat.mul_lt_mul_of_pos_right _ (Nat.two_pow_pos _)
  rw [Nat.pow_succ] at h2; omega

theorem magOf_normalize {M B n : Nat} (hn : n ≠ 0) (hk : n.log2 ≤ M) (hB : 1 ≤ B) :
    magOf M (B + n.log2) ((n - 2 ^ n.log2) * 2 ^ (M - n.log2)) = n * 2 ^ (M + B - 1) := by
  have h1 := Nat.log2_self_le hn
  have h0 : ¬ B + n.log2 = 0 := by omega
  simp only [magOf, h0, ↓reduceIte]
  generalize n.log2 = k at *
  have h2 : 2 ^ M = 2 ^ k * 2 ^ (M - k) := by rw [← Nat.pow_add]; congr 1; omega
  rw [h2, ← Nat.add_mul, Nat.add_sub_cancel' h1, Nat.mul_assoc, ← Nat.pow_add]
  congr 2; omega

theorem magOf_shift {M d e f B : Nat} (he : 1 ≤ e) :
    magOf (M + d) (e + B) (f * 2 ^ d) = magOf M e f * 2 ^ (d + B) := by
  have h0 : ¬ e + B = 0 := by omega
  have h0' : ¬ e = 0 := by omega
  simp only [magOf, h0, h0', ↓reduceIte]
  rw [Nat.pow_add 2 M d, ← Nat.add_mul, Nat.mul_assoc, Nat.mul_assoc, ← Nat.pow_add, ← Nat.pow_add]
  congr 2; omega

/-- `i as f64` for an `i32` value `i`, as in `compare_values` and
`PrefixSortEncoder::encode_value` (`src/execution/prefix_sort.rs`). The conversion is exact:
the sign is `i < 0`, the exponent is `1023 + ⌊log₂|i|⌋`, and the fraction is
`(|i| - 2^k) << (52 - k)`. Zero becomes `+0.0`. -/
def ofInt32 (i : Int) : UInt64 :=
  if i = 0 then 0
  else
    let n := i.natAbs
    let k := n.log2
    let s := if i < 0 then 1 else 0
    UInt64.ofNat (s * 2 ^ 63 + (1023 + k) * 2 ^ 52 + ((n - 2 ^ k) <<< (52 - k)))

/-- **`i as f64` is exact.** For every `i32` value `i`, the result has signed scaled magnitude
`i · 2^1074`, which denotes exactly `i` (one binary64 unit is `2^-1074`). -/
theorem decode_ofInt32 {i : Int} (hlo : -2 ^ 31 ≤ i) (hhi : i < 2 ^ 31) :
    decode 11 52 (ofInt32 i).toNat = .fin (i * ((2 ^ 1074 : Nat) : Int)) := by
  unfold ofInt32
  split
  · rename_i h0
    subst h0
    rw [Int.zero_mul]
    have := decode_pack_fin 11 52 (s := 0) (e := 0) (f := 0) (by omega) (by decide) (by decide)
    simpa [magOf] using this
  · rename_i h0
    have hn : i.natAbs ≠ 0 := by omega
    have hk : i.natAbs.log2 ≤ 31 := by
      have := (Nat.log2_lt hn (k := 32)).mpr (by omega)
      omega
    have hf := frac_normalize_lt (M := 52) hn (by omega)
    have hm := magOf_normalize (M := 52) (B := 1023) hn (by omega) (by omega)
    simp only [Nat.shiftLeft_eq]
    generalize i.natAbs.log2 = k at *
    have hs : (if i < 0 then 1 else 0) < 2 := by split <;> omega
    rw [UInt64.toNat_ofNat_of_lt' (by
      show _ < 2 ^ 64
      clear hm
      generalize (i.natAbs - 2 ^ k) * 2 ^ (52 - k) = f at *
      omega)]
    rw [show 52 + 1023 - 1 = 1074 from rfl] at hm
    rewrite [show (2 : Nat) ^ 63 = 2 ^ (11 + 52) from rfl,
      decode_pack_fin 11 52 hs (show 1023 + k < expMax 11 by unfold expMax; omega) hf, hm,
      Int.natCast_mul]
    by_cases hneg : i < 0
    · simp only [hneg, ↓reduceIte]
      rw [Int.ofNat_natAbs_of_nonpos (by omega), Int.neg_mul, Int.neg_neg]
    · simp only [hneg, ↓reduceIte, Nat.zero_ne_one]
      rw [Int.natAbs_of_nonneg (by omega)]

/-- `f as f64` for `f : f32` (`f.into_inner() as f64` in `compare_values` and
`PrefixSortEncoder::encode_value`, `src/execution/prefix_sort.rs`). Exact widening: the exponent is re-biased (+896),
subnormal `f32` values are normalised (exponent `874 + ⌊log₂ f⌋`), infinities stay
infinities, and NaNs stay NaNs (payload shifted). -/
def widen (x : UInt32) : UInt64 :=
  let n := x.toNat
  let s := if signOf 8 23 n then 1 else 0
  let e := expOf 8 23 n
  let f := fracOf 23 n
  if e = 255 then UInt64.ofNat (s * 2 ^ 63 + 2047 * 2 ^ 52 + (f <<< 29))
  else if e = 0 then
    if f = 0 then UInt64.ofNat (s * 2 ^ 63)
    else
      let k := f.log2
      UInt64.ofNat (s * 2 ^ 63 + (874 + k) * 2 ^ 52 + ((f - 2 ^ k) <<< (52 - k)))
  else UInt64.ofNat (s * 2 ^ 63 + (e + 896) * 2 ^ 52 + (f <<< 29))

theorem fin_scale_sign (s : Nat) (A c : Nat) :
    XVal.fin (if s = 1 then -((A * c : Nat) : Int) else ((A * c : Nat) : Int)) =
      (XVal.fin (if s = 1 then -(A : Int) else (A : Int))).scale (c : Int) := by
  simp only [XVal.scale, Int.natCast_mul]
  split
  · rw [Int.neg_mul]
  · rfl

/-- **`f32 as f64` is exact.** Widening multiplies the scaled magnitude by `2^925`, which is
the ratio of the two formats' units (`2^-149` / `2^-1074`), and keeps infinities and NaNs. -/
theorem decode_widen (x : UInt32) :
    decode 11 52 (widen x).toNat = (decode 8 23 x.toNat).scale ((2 ^ 925 : Nat) : Int) := by
  have hx := eq_pack 8 23 (a := x.toNat) x.toNat_lt
  have hE : expOf 8 23 x.toNat < 256 := Nat.mod_lt _ (by decide)
  have hF : fracOf 23 x.toNat < 2 ^ 23 := Nat.mod_lt _ (by decide)
  unfold widen
  simp only [Nat.shiftLeft_eq]
  generalize signOf 8 23 x.toNat = sb at *
  generalize expOf 8 23 x.toNat = e at *
  generalize fracOf 23 x.toNat = f at *
  rw [hx]
  clear hx
  generalize hs' : (if sb = true then 1 else 0) = s at *
  have hs : s < 2 := by subst hs'; split <;> omega
  rw [show (2 : Nat) ^ 63 = 2 ^ (11 + 52) from rfl]
  by_cases he255 : e = 255
  · subst he255
    simp only [↓reduceIte]
    by_cases hf0 : f = 0
    · subst hf0
      rw [UInt64.toNat_ofNat_of_lt' (by show _ < 2 ^ 64; omega)]
      have h1 := decode_pack_inf 11 52 hs
      have h2 := decode_pack_inf 8 23 hs
      rw [show expMax 11 = 2047 from rfl] at h1
      rw [show expMax 8 = 255 from rfl] at h2
      simp only [Nat.zero_mul] at h1 ⊢
      rw [h1, h2]
      split <;> rfl
    · rw [UInt64.toNat_ofNat_of_lt' (by show _ < 2 ^ 64; omega)]
      have h1 := decode_pack_nan 11 52 (s := s) (f := f * 2 ^ 29) (by omega) (by omega)
      have h2 := decode_pack_nan 8 23 (s := s) (f := f) (by omega) (by omega)
      rw [show expMax 11 = 2047 from rfl] at h1
      rw [show expMax 8 = 255 from rfl] at h2
      rw [h1, h2]
      rfl
  · simp only [he255, ↓reduceIte]
    by_cases he0 : e = 0
    · subst he0
      by_cases hf0 : f = 0
      · subst hf0
        simp only [↓reduceIte]
        rw [UInt64.toNat_ofNat_of_lt' (by show _ < 2 ^ 64; omega)]
        have h1 := decode_pack_fin 11 52 hs (e := 0) (f := 0) (by decide) (by decide)
        have h2 := decode_pack_fin 8 23 hs (e := 0) (f := 0) (by decide) (by decide)
        simp only [Nat.zero_mul, Nat.add_zero] at h1 h2 ⊢
        rw [h1, h2, show magOf 52 0 0 = 0 from rfl, show magOf 23 0 0 = 0 from rfl]
        simp only [XVal.scale, Int.natCast_zero, Int.neg_zero, Int.zero_mul, ite_self]
      · simp only [hf0, ↓reduceIte]
        have hk : f.log2 ≤ 22 := by
          have := (Nat.log2_lt hf0 (k := 23)).mpr hF
          omega
        have hfr := frac_normalize_lt (M := 52) hf0 (by omega)
        have hm := magOf_normalize (M := 52) (B := 874) hf0 (by omega) (by omega)
        generalize f.log2 = k at *
        rw [UInt64.toNat_ofNat_of_lt' (by
          show _ < 2 ^ 64
          clear hm
          generalize (f - 2 ^ k) * 2 ^ (52 - k) = g at *
          omega)]
        have h2 := decode_pack_fin 8 23 hs (e := 0) (f := f) (by decide) hF
        rw [show 52 + 874 - 1 = 925 from rfl] at hm
        rewrite [decode_pack_fin 11 52 hs (show 874 + k < expMax 11 by unfold expMax; omega) hfr,
          hm, h2]
        exact fin_scale_sign s f (2 ^ 925)
    · simp only [he0, ↓reduceIte]
      rw [UInt64.toNat_ofNat_of_lt' (by show _ < 2 ^ 64; omega)]
      have hfr : f * 2 ^ 29 < 2 ^ 52 := by omega
      have hm : magOf 52 (e + 896) (f * 2 ^ 29) = magOf 23 e f * 2 ^ 925 :=
        magOf_shift (M := 23) (d := 29) (B := 896) (by omega)
      have h2 := decode_pack_fin 8 23 hs (e := e) (f := f)
        (show e < expMax 8 by unfold expMax; omega) hF
      rewrite [decode_pack_fin 11 52 hs (show e + 896 < expMax 11 by unfold expMax; omega) hfr, hm,
        h2]
      exact fin_scale_sign s _ _

theorem fin_mul_two_pow (z : Int) (m n : Nat) :
    XVal.fin (z * ((2 ^ (m + n) : Nat) : Int)) = (XVal.fin (z * ((2 ^ m : Nat) : Int))).scale ((2 ^ n : Nat) : Int) := by
  simp only [XVal.scale, Nat.pow_add, Int.natCast_mul, Int.mul_assoc]

/-- **Int/Int.** Converting two `i32`s to `f64` and comparing with `OrderedFloat<f64>` is
exactly `i32` comparison, as `compare_values` does directly. -/
theorem specCmp64_ofInt32 {i j : Int} (hi : -2 ^ 31 ≤ i ∧ i < 2 ^ 31) (hj : -2 ^ 31 ≤ j ∧ j < 2 ^ 31) :
    specCmp64 (ofInt32 i) (ofInt32 j) = compare i j := by
  unfold specCmp64 specCmp
  rw [decode_ofInt32 hi.1 hi.2, decode_ofInt32 hj.1 hj.2]
  simp only [XVal.cmp]
  exact Int.compare_of_strictMono (f := fun z => z * ((2 ^ 1074 : Nat) : Int))
    (fun _ _ h => Int.mul_lt_mul_of_pos_right h (Int.natCast_pos.mpr (Nat.two_pow_pos _))) i j

/-- **Float/Float.** `OrderedFloat<f64>` on widened `f32`s is exactly `OrderedFloat<f32>`. -/
theorem specCmp64_widen (a b : UInt32) : specCmp64 (widen a) (widen b) = specCmp32 a b := by
  unfold specCmp64 specCmp32 specCmp
  rw [decode_widen, decode_widen]
  exact XVal.cmp_scale (Int.natCast_pos.mpr (Nat.two_pow_pos _)) _ _

/-- **Int/Float.** Comparing `i as f64` with `f as f64` compares the integer `i`, in units of
`2^-149`, with the `f32` value `f`. This is exact for every `f`, including NaN and the
infinities. -/
theorem specCmp64_ofInt32_widen {i : Int} (hi : -2 ^ 31 ≤ i ∧ i < 2 ^ 31) (x : UInt32) :
    specCmp64 (ofInt32 i) (widen x) =
      (XVal.fin (i * ((2 ^ 149 : Nat) : Int))).cmp (decode 8 23 x.toNat) := by
  unfold specCmp64 specCmp
  rw [decode_ofInt32 hi.1 hi.2, decode_widen, show 1074 = 149 + 925 from rfl, fin_mul_two_pow]
  exact XVal.cmp_scale (Int.natCast_pos.mpr (Nat.two_pow_pos _)) _ _

/-! ## 7. Exact rational values -/

/-- Exponent bias `2^(E-1) - 1` (127 for `f32`, 1023 for `f64`). -/
def bias (E : Nat) : Nat := 2 ^ (E - 1) - 1

/-- The exact rational value of a finite pattern, `±mag · 2^(1 - bias - M)`; `none` for NaN
and the infinities. -/
def realValue (E M a : Nat) : Option Rat :=
  match decode E M a with
  | .fin z => some ((z : Rat) * 2 ^ ((1 : Int) - bias E - M))
  | _ => none

/-- The textbook IEEE-754 value of the fields `(s, e, f)` of a finite number: subnormal
`(-1)^s · 2^(1-bias) · (f / 2^M)`, normal `(-1)^s · 2^(e-bias) · (1 + f / 2^M)`. -/
def ieeeFormula (E M s e f : Nat) : Rat :=
  (-1) ^ s * (if e = 0 then (2 : Rat) ^ ((1 : Int) - bias E) * ((f : Rat) / 2 ^ M)
    else (2 : Rat) ^ ((e : Int) - bias E) * (1 + (f : Rat) / 2 ^ M))

/-- **The scaled-magnitude semantics is the IEEE value.** For every finite pattern, normal
or subnormal and of either sign, `realValue` agrees with the textbook formula. -/
theorem realValue_pack (E M : Nat) {s e f : Nat} (hs : s < 2) (he : e < expMax E)
    (hf : f < 2 ^ M) :
    realValue E M (s * 2 ^ (E + M) + e * 2 ^ M + f) = some (ieeeFormula E M s e f) := by
  unfold realValue
  rw [decode_pack_fin E M hs he hf]
  simp only [Option.some.injEq]
  have h2 : (2 : Rat) ≠ 0 := by decide
  have hQ : (2 : Rat) ^ M ≠ 0 := Rat.ne_of_gt (Rat.pow_pos (by decide))
  have hQQ : (2 : Rat) ^ M * ((2 : Rat) ^ M)⁻¹ = 1 := Rat.mul_inv_cancel _ hQ
  have hA : (2 : Rat) ^ ((1 : Int) - bias E - M) =
      (2 : Rat) ^ ((1 : Int) - bias E) * ((2 : Rat) ^ M)⁻¹ := by
    rw [show (1 : Int) - bias E - M = ((1 : Int) - bias E) + -((M : Nat) : Int) by omega,
      Rat.zpow_add h2, Rat.zpow_neg, Rat.zpow_natCast]
  have hB : e ≠ 0 → (2 : Rat) ^ ((e : Int) - bias E) =
      (2 : Rat) ^ (e - 1) * (2 : Rat) ^ ((1 : Int) - bias E) := by
    intro he0
    rw [show (e : Int) - bias E = ((e - 1 : Nat) : Int) + ((1 : Int) - bias E) by omega,
      Rat.zpow_add h2, Rat.zpow_natCast]
  unfold ieeeFormula
  rw [hA, Rat.div_def]
  generalize (2 : Rat) ^ ((1 : Int) - bias E) = A at *
  by_cases he0 : e = 0
  · subst he0
    rcases (by omega : s = 0 ∨ s = 1) with rfl | rfl <;>
      simp only [magOf, Nat.zero_ne_one, ↓reduceIte, Rat.pow_zero, Rat.pow_one,
        Rat.intCast_neg, Rat.intCast_natCast] <;> grind
  · rcases (by omega : s = 0 ∨ s = 1) with rfl | rfl <;>
      simp only [magOf, he0, hB he0, Nat.zero_ne_one, ↓reduceIte, Rat.pow_zero, Rat.pow_one,
        Rat.intCast_neg, Rat.intCast_natCast, Rat.natCast_mul, Rat.natCast_add, Rat.natCast_pow,
        Rat.natCast_ofNat] <;> grind

theorem two_zpow_cancel (n m : Nat) :
    (2 : Rat) ^ n * (2 : Rat) ^ (-((n + m : Nat) : Int)) = (2 : Rat) ^ (-(m : Int)) := by
  rw [← Rat.zpow_natCast, ← Rat.zpow_add (by decide)]
  congr 1; omega

/-- `i as f64` denotes exactly the rational number `i`. -/
theorem realValue_ofInt32 {i : Int} (hlo : -2 ^ 31 ≤ i) (hhi : i < 2 ^ 31) :
    realValue 11 52 (ofInt32 i).toNat = some (i : Rat) := by
  unfold realValue
  rw [decode_ofInt32 hlo hhi]
  simp only [Option.some.injEq]
  rw [show (1 : Int) - bias 11 - ((52 : Nat) : Int) = -((1074 + 0 : Nat) : Int) from rfl, Rat.intCast_mul,
    Rat.intCast_natCast, Rat.natCast_pow, Rat.natCast_ofNat, Rat.mul_assoc, two_zpow_cancel]
  simp

/-- `f32 as f64` preserves the exact value (and maps NaN/∞ to NaN/∞). -/
theorem realValue_widen (x : UInt32) : realValue 11 52 (widen x).toNat = realValue 8 23 x.toNat := by
  unfold realValue
  rw [decode_widen]
  cases decode 8 23 x.toNat with
  | fin z =>
    simp only [XVal.scale, Option.some.injEq]
    rw [show (1 : Int) - bias 11 - ((52 : Nat) : Int) = -((925 + 149 : Nat) : Int) from rfl,
      show (1 : Int) - bias 8 - ((23 : Nat) : Int) = -((149 : Nat) : Int) from rfl, Rat.intCast_mul,
      Rat.intCast_natCast, Rat.natCast_pow, Rat.natCast_ofNat, Rat.mul_assoc, two_zpow_cancel]
  | _ => rfl

/-- **Mixed comparison is exact.** If the `f32` value `x` is finite with exact value `v`, then
`OrderedFloat<f64>::cmp (i as f64) (x as f64)` is the exact rational comparison of `i` and
`v`. -/
theorem specCmp64_ofInt32_widen_real {i : Int} (hi : -2 ^ 31 ≤ i ∧ i < 2 ^ 31) {x : UInt32}
    {v : Rat} (hv : realValue 8 23 x.toNat = some v) :
    specCmp64 (ofInt32 i) (widen x) = compareOfLessAndEq (i : Rat) v := by
  rw [specCmp64_ofInt32_widen hi]
  unfold realValue at hv
  revert hv
  cases decode 8 23 x.toNat with
  | fin z =>
    simp only [Option.some.injEq]
    intro hv
    subst hv
    have hc : (0 : Rat) < (2 : Rat) ^ 149 := Rat.pow_pos (by decide)
    have hpow : (2 : Rat) ^ ((1 : Int) - bias 8 - ((23 : Nat) : Int)) = ((2 : Rat) ^ 149)⁻¹ := by
      rw [show (1 : Int) - bias 8 - ((23 : Nat) : Int) = -((149 : Nat) : Int) from rfl, Rat.zpow_neg,
        Rat.zpow_natCast]
    rw [hpow, ← Rat.div_def]
    have hlt : (i : Rat) < z / 2 ^ 149 ↔ i * ((2 ^ 149 : Nat) : Int) < z := by
      rw [Rat.lt_div_iff hc, ← Rat.intCast_lt_intCast, Rat.intCast_mul, Rat.intCast_natCast,
        Rat.natCast_pow, Rat.natCast_ofNat]
    have heq : (i : Rat) = z / 2 ^ 149 ↔ i * ((2 ^ 149 : Nat) : Int) = z := by
      rw [← Rat.intCast_inj, Rat.intCast_mul, Rat.intCast_natCast, Rat.natCast_pow,
        Rat.natCast_ofNat]
      constructor
      · intro h; rw [h, Rat.div_mul_cancel (Rat.ne_of_gt hc)]
      · intro h; rw [← h, Rat.mul_div_cancel (Rat.ne_of_gt hc)]
    simp only [XVal.cmp, compareOfLessAndEq]
    rcases Int.lt_trichotomy (i * ((2 ^ 149 : Nat) : Int)) z with h | h | h
    · rw [Int.compare_eq_lt.mpr h, ite_eq_left (hlt.mpr h)]
    · rw [Int.compare_eq_eq.mpr h, ite_eq_right (by rw [hlt]; omega), ite_eq_left (heq.mpr h)]
    · rw [Int.compare_eq_gt.mpr h, ite_eq_right (by rw [hlt]; omega),
        ite_eq_right (by rw [heq]; omega)]
  | _ => simp

/-! ## 8. End to end: `compare_values` versus the prefix-sort key -/

/-- The numeric variants of `Value` (`src/common/types.rs`): `Value::Int(i32)` and
`Value::Float(OrderedFloat<f32>)`, the latter as raw `f32` bits. -/
inductive NumValue where
  | int (i : Int)
  | float (bits : UInt32)

/-- `Value::Int` holds an `i32`. -/
def NumValue.Valid : NumValue → Prop
  | .int i => -2 ^ 31 ≤ i ∧ i < 2 ^ 31
  | .float _ => True

/-- The `f64` that `PrefixSortEncoder::encode_value` (`src/execution/prefix_sort.rs`)
passes to `encode_number`. -/
def NumValue.toF64 : NumValue → UInt64
  | .int i => ofInt32 i
  | .float b => widen b

/-- The numeric arms of `compare_values` (`src/execution/prefix_sort.rs`). -/
def compareValues : NumValue → NumValue → Ordering
  | .int i, .int j => compare i j
  | .float a, .float b => specCmp32 a b
  | .int i, .float b => specCmp64 (ofInt32 i) (widen b)
  | .float a, .int j => specCmp64 (widen a) (ofInt32 j)

/-- The 8 key bytes that `PrefixSortEncoder::encode_value` (`src/execution/prefix_sort.rs`)
writes for a numeric value, read as a big-endian `u64`. -/
def prefixKey (v : NumValue) : UInt64 := encodeNumber64 v.toF64

/-- Every numeric arm of `compare_values` is `OrderedFloat<f64>::cmp` on the converted
values. -/
theorem compareValues_eq_specCmp64 {x y : NumValue} (hx : x.Valid) (hy : y.Valid) :
    compareValues x y = specCmp64 x.toF64 y.toF64 := by
  cases x <;> cases y <;> simp only [compareValues, NumValue.toF64]
  · exact (specCmp64_ofInt32 hx hy).symm
  · exact (specCmp64_widen _ _).symm

/-- **Headline theorem (end to end).** For all numeric values (`i32` ints, any `f32` bits),
the prefix-sort key order is exactly the order of `compare_values`. -/
theorem compare_prefixKey {x y : NumValue} (hx : x.Valid) (hy : y.Valid) :
    compare (prefixKey x).toNat (prefixKey y).toNat = compareValues x y := by
  rw [compareValues_eq_specCmp64 hx hy]
  exact compare_encodeNumber64 _ _

/-- Equal numeric prefix keys hold exactly when `compare_values` returns `Equal`. This
justifies the sort comparator's `continue` on equal numeric slots. -/
theorem prefixKey_eq_iff {x y : NumValue} (hx : x.Valid) (hy : y.Valid) :
    prefixKey x = prefixKey y ↔ compareValues x y = .eq := by
  rw [← compare_prefixKey hx hy, Nat.compare_eq_eq, UInt64.toNat_inj]

/-- `compare_values` restricted to numbers is reflexive. -/
theorem compareValues_self {x : NumValue} (hx : x.Valid) : compareValues x x = .eq := by
  rw [← compare_prefixKey hx hx, Nat.compare_eq_eq]

/-- Swapping the arguments of numeric `compare_values` swaps the result. -/
theorem compareValues_swap {x y : NumValue} (hx : x.Valid) (hy : y.Valid) :
    compareValues y x = (compareValues x y).swap := by
  rw [← compare_prefixKey hx hy, ← compare_prefixKey hy hx, Nat.compare_swap]

/-- Numeric `compare_values` is transitive for `Less`. -/
theorem compareValues_trans_lt {x y z : NumValue} (hx : x.Valid) (hy : y.Valid) (hz : z.Valid)
    (h₁ : compareValues x y = .lt) (h₂ : compareValues y z = .lt) : compareValues x z = .lt := by
  rw [← compare_prefixKey hx hy, Nat.compare_eq_lt] at h₁
  rw [← compare_prefixKey hy hz, Nat.compare_eq_lt] at h₂
  rw [← compare_prefixKey hx hz, Nat.compare_eq_lt]
  omega

/-- `compare_values` restricted to numbers is transitive for `Less`-or-`Equal`. -/
theorem compareValues_trans_le {x y z : NumValue} (hx : x.Valid) (hy : y.Valid) (hz : z.Valid)
    (h₁ : compareValues x y ≠ .gt) (h₂ : compareValues y z ≠ .gt) : compareValues x z ≠ .gt := by
  rw [← compare_prefixKey hx hy, Nat.compare_ne_gt] at h₁
  rw [← compare_prefixKey hy hz, Nat.compare_ne_gt] at h₂
  rw [← compare_prefixKey hx hz, Nat.compare_ne_gt]
  omega

/-! ## 9. Bytewise comparison of the sort-key slot -/

/-- `Ord` for byte slices (`<[u8] as Ord>::cmp`), which the sort comparator applies to whole
slots (`a_slot.cmp(b_slot)` in `PrefixSortEncoder::sort`, `src/execution/prefix_sort.rs`):
lexicographic, and a proper prefix comes first. Bytes are modelled as `Nat`. -/
def lexCmp : List Nat → List Nat → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | a :: as, b :: bs => (compare a b).then (lexCmp as bs)

/-- `n.to_be_bytes()` for a `k`-byte unsigned integer, most significant byte first. -/
def beBytes : Nat → Nat → List Nat
  | 0, _ => []
  | k + 1, n => (n / 256 ^ k % 256) :: beBytes k (n % 256 ^ k)

theorem beBytes_length (k n : Nat) : (beBytes k n).length = k := by
  induction k generalizing n with
  | zero => rfl
  | succ k ih => simp [beBytes, ih]

theorem lexCmp_self (l : List Nat) : lexCmp l l = .eq := by
  induction l with
  | nil => rfl
  | cons a l ih => simp [lexCmp, ih, Ordering.then]

theorem lexCmp_append_left (p x y : List Nat) : lexCmp (p ++ x) (p ++ y) = lexCmp x y := by
  induction p with
  | nil => rfl
  | cons a p ih => simp [lexCmp, ih, Ordering.then]

theorem lexCmp_append_right {x y : List Nat} (h : x.length = y.length) (s : List Nat) :
    lexCmp (x ++ s) (y ++ s) = lexCmp x y := by
  induction x generalizing y with
  | nil =>
    cases y with
    | nil => exact lexCmp_self s
    | cons b y => simp at h
  | cons a x ih =>
    cases y with
    | nil => simp at h
    | cons b y =>
      simp only [List.length_cons, Nat.add_right_cancel_iff] at h
      simp only [List.cons_append, lexCmp, ih h]

theorem compare_mul_add {B q₁ r₁ q₂ r₂ : Nat} (h₁ : r₁ < B) (h₂ : r₂ < B) :
    compare (q₁ * B + r₁) (q₂ * B + r₂) = (compare q₁ q₂).then (compare r₁ r₂) := by
  rcases Nat.lt_trichotomy q₁ q₂ with hq | hq | hq
  · have : (q₁ + 1) * B ≤ q₂ * B := Nat.mul_le_mul_right _ hq
    rw [Nat.add_mul, Nat.one_mul] at this
    rw [Nat.compare_eq_lt.mpr hq, Nat.compare_eq_lt.mpr (by omega)]
    rfl
  · subst hq
    rw [Nat.compare_eq_eq.mpr rfl]
    simp only [Ordering.then]
    rcases Nat.lt_trichotomy r₁ r₂ with hr | hr | hr
    · rw [Nat.compare_eq_lt.mpr hr, Nat.compare_eq_lt.mpr (by omega)]
    · subst hr; rw [Nat.compare_eq_eq.mpr rfl, Nat.compare_eq_eq.mpr rfl]
    · rw [Nat.compare_eq_gt.mpr hr, Nat.compare_eq_gt.mpr (by omega)]
  · have : (q₂ + 1) * B ≤ q₁ * B := Nat.mul_le_mul_right _ hq
    rw [Nat.add_mul, Nat.one_mul] at this
    rw [Nat.compare_eq_gt.mpr hq, Nat.compare_eq_gt.mpr (by omega)]
    rfl

/-- Lexicographic comparison of equal-length big-endian byte strings is unsigned integer
comparison. -/
theorem lexCmp_beBytes (k : Nat) {n m : Nat} (hn : n < 256 ^ k) (hm : m < 256 ^ k) :
    lexCmp (beBytes k n) (beBytes k m) = compare n m := by
  induction k generalizing n m with
  | zero =>
    have h1 : n = 0 := by simp at hn; omega
    have h2 : m = 0 := by simp at hm; omega
    subst h1 h2; rfl
  | succ k ih =>
    have hB : 0 < 256 ^ k := Nat.pow_pos (by decide)
    have hn' : n / 256 ^ k < 256 := by
      rw [Nat.div_lt_iff_lt_mul hB, Nat.mul_comm, ← Nat.pow_succ]; exact hn
    have hm' : m / 256 ^ k < 256 := by
      rw [Nat.div_lt_iff_lt_mul hB, Nat.mul_comm, ← Nat.pow_succ]; exact hm
    simp only [beBytes, lexCmp]
    rw [ih (Nat.mod_lt _ hB) (Nat.mod_lt _ hB), Nat.mod_eq_of_lt hn', Nat.mod_eq_of_lt hm',
      ← compare_mul_add (Nat.mod_lt _ hB) (Nat.mod_lt _ hB), Nat.div_add_mod', Nat.div_add_mod']

/-- The key slot that `PrefixSortEncoder::encode_value` (`src/execution/prefix_sort.rs`)
writes for a numeric value in ascending order: null byte `NULL_BYTE_NON_NULL = 0x00`, type tag `TYPE_TAG_INT = 0x02`, the
big-endian `encode_number` key, then `pad` zero bytes up to `max_value_width()` (`pad = 8`
with the default 16-byte string prefix). -/
def numericSlot (pad : Nat) (v : NumValue) : List Nat :=
  [0x00, 0x02] ++ beBytes 8 (prefixKey v).toNat ++ List.replicate pad 0

/-- **Headline theorem (bytes).** For any padding, comparing two numeric key slots bytewise,
as the prefix sort does, gives exactly `compare_values`. Equal slots therefore mean
`Equal`. -/
theorem lexCmp_numericSlot (pad : Nat) {x y : NumValue} (hx : x.Valid) (hy : y.Valid) :
    lexCmp (numericSlot pad x) (numericSlot pad y) = compareValues x y := by
  unfold numericSlot
  have h256 : (256 : Nat) ^ 8 = 2 ^ 64 := rfl
  rw [List.append_assoc, List.append_assoc, lexCmp_append_left,
    lexCmp_append_right (by rw [beBytes_length, beBytes_length]),
    lexCmp_beBytes 8 (by rw [h256]; exact UInt64.toNat_lt _) (by rw [h256]; exact UInt64.toNat_lt _),
    compare_prefixKey hx hy]

/-! ## 9b. Fast decimal parser bounds (`json_tokenizer.rs` / `star_scan.rs`)

Justifies the numeric range thresholds used by:
* `finish_float` (Clinger's exact binary64 fast path: `significand ≤ 2^53` and `|exponent| ≤ 22`);
* `skip_number` (skipping ignored JSON integers with `≤ 18` digits and exponent-free floats with
  `≤ 300` integer digits without full parsing). -/

/-- **Clinger's exact `POW10[0..=22]` mantissa bound.** Every power `10^k = 5^k · 2^k` for
`k ≤ 22` has odd significand `5^k < 2^53`, so it is represented with zero rounding error in
IEEE-754 binary64 (53-bit significand), and `k = 22` is tight (`5^23 > 2^53`). -/
theorem clinger_pow10_exact_mantissa :
    (∀ k ≤ 22, 10 ^ k = 5 ^ k * 2 ^ k ∧ 5 ^ k < 2 ^ 53) ∧ 2 ^ 53 < 5 ^ 23 := by
  refine ⟨fun k hk => ⟨by rw [← Nat.mul_pow], ?_⟩, by decide⟩
  have hmono : 5 ^ k ≤ 5 ^ 22 := Nat.pow_le_pow_right (by decide) hk
  have h22 : 5 ^ 22 < 2 ^ 53 := by decide
  exact Nat.lt_of_le_of_lt hmono h22

/-- **`skip_number` integer bound (`int_digits ≤ 18`).** Any decimal integer of at most 18 digits
has magnitude at most `10^18 - 1 < 2^63 - 1 = i64::MAX`, so both `+n` and `-n` fit in `i64`. -/
theorem skipNumber_int_18_lt_i64_max : 10 ^ 18 - 1 < 2 ^ 63 - 1 := by
  decide

/-- **`skip_number` exponent-free float bound (`int_digits ≤ 300`).** Any exponent-free JSON
decimal with at most 300 integer digits has magnitude `< 10^300`, strictly below `f64::MAX`
(`(2^53 - 1) · 2^971`), so it is guaranteed finite in IEEE-754 binary64. -/
theorem skipNumber_float_300_lt_f64_max : 10 ^ 300 < (2 ^ 53 - 1) * 2 ^ 971 := by
  -- 10^3 = 1000 < 1024 = 2^10, so 10^300 = (10^3)^100 < (2^10)^100 = 2^1000 < (2^53 - 1) * 2^971.
  have h3 : (10 : Nat) ^ 3 < 2 ^ 10 := by decide
  have h300 : (10 : Nat) ^ 300 < 2 ^ 1000 := by
    calc (10 : Nat) ^ 300 = (10 ^ 3) ^ 100 := by rw [← Nat.pow_mul]
      _ < (2 ^ 10) ^ 100 := Nat.pow_lt_pow_left h3 (by decide)
      _ = 2 ^ 1000 := by rw [← Nat.pow_mul]
  have hmax : (2 : Nat) ^ 1000 < (2 ^ 53 - 1) * 2 ^ 971 := by
    have h29 : (2 : Nat) ^ 29 < 2 ^ 53 - 1 := by decide
    calc (2 : Nat) ^ 1000 = 2 ^ 29 * 2 ^ 971 := by rw [← Nat.pow_add]
      _ < (2 ^ 53 - 1) * 2 ^ 971 := Nat.mul_lt_mul_of_pos_right h29 (Nat.two_pow_pos 971)
  exact Nat.lt_trans h300 hmax

/-! ## 10. Sanity checks against Lean's native floats

These `#eval`s run compiled code, not the kernel. Each should print `true`. -/

/-- Native IEEE comparison of two binary64 bit patterns (meaningful only without NaN). -/
def nativeCmp64 (a b : UInt64) : Ordering :=
  let x := Float.ofBits a
  let y := Float.ofBits b
  if x < y then .lt else if x == y then .eq else .gt

/-- Native IEEE comparison of two binary32 bit patterns (meaningful only without NaN). -/
def nativeCmp32 (a b : UInt32) : Ordering :=
  let x := Float32.ofBits a
  let y := Float32.ofBits b
  if x < y then .lt else if x == y then .eq else .gt

/-- `+0, -0, ±1, ±∞, ±min subnormal, max subnormal, min normal, ±max finite, 1+ulp, 2`,
a quiet NaN and a negative NaN. -/
def samples64 : List UInt64 :=
  [0x0000000000000000, 0x8000000000000000, 0x3FF0000000000000, 0xBFF0000000000000,
   0x7FF0000000000000, 0xFFF0000000000000, 0x0000000000000001, 0x8000000000000001,
   0x000FFFFFFFFFFFFF, 0x0010000000000000, 0x7FEFFFFFFFFFFFFF, 0xFFEFFFFFFFFFFFFF,
   0x3FF0000000000001, 0x4000000000000000, 0x7FF8000000000000, 0xFFF0000000000001]

/-- The binary32 counterparts of `samples64`. -/
def samples32 : List UInt32 :=
  [0x00000000, 0x80000000, 0x3F800000, 0xBF800000, 0x7F800000, 0xFF800000,
   0x00000001, 0x80000001, 0x007FFFFF, 0x00800000, 0x7F7FFFFF, 0xFF7FFFFF,
   0x3F800001, 0x40000000, 0x7FC00000, 0xFF800001]

-- `specCmp` agrees with native IEEE comparison whenever neither operand is NaN.
#eval samples64.all fun a => samples64.all fun b =>
  isNaN64 a || isNaN64 b || specCmp64 a b == nativeCmp64 a b
#eval samples32.all fun a => samples32.all fun b =>
  isNaN32 a || isNaN32 b || specCmp32 a b == nativeCmp32 a b

-- NaN is equal to NaN and greater than every non-NaN value.
#eval samples64.all fun a => samples64.all fun b =>
  !isNaN64 a || specCmp64 a b == (if isNaN64 b then .eq else .gt)

-- The executable encoders, the literal `OrderedFloat` transcription and `specCmp` agree.
#eval samples64.all fun a => samples64.all fun b =>
  compare (encodeNumber64 a).toNat (encodeNumber64 b).toNat == specCmp64 a b &&
    orderedCmp 11 52 a.toNat b.toNat == specCmp64 a b
#eval samples32.all fun a => samples32.all fun b =>
  compare (encodeNumber32 a).toNat (encodeNumber32 b).toNat == specCmp32 a b

-- Both zeros get key `2^63`; NaNs get `u64::MAX`.
#eval (encodeNumber64 0x0000000000000000 == 0x8000000000000000) &&
  (encodeNumber64 0x8000000000000000 == 0x8000000000000000) &&
  (encodeNumber64 0x7FF8000000000000 == 0xFFFFFFFFFFFFFFFF) &&
  (encodeNumber64 0xFFF0000000000001 == 0xFFFFFFFFFFFFFFFF)

-- The Rust unit test's mixed values: `16777217 > 16777216.0f32` (no rounding through
-- `f32`), `16777216 = 16777216.0f32`, `-0.0 = 0`, `3 > 1.5`, compared bytewise on slots.
#eval lexCmp (numericSlot 8 (.int 16777217)) (numericSlot 8 (.float 0x4B800000)) == .gt &&
  lexCmp (numericSlot 8 (.int 16777216)) (numericSlot 8 (.float 0x4B800000)) == .eq &&
  lexCmp (numericSlot 8 (.float 0x80000000)) (numericSlot 8 (.int 0)) == .eq &&
  lexCmp (numericSlot 8 (.int 3)) (numericSlot 8 (.float 0x3FC00000)) == .gt &&
  compareValues (.int 16777217) (.float 0x4B800000) == .gt

-- The conversions match the native ones (`Float.ofInt`, `Float32.toFloat`).
#eval [0, 1, -1, 2, -2, 3, 7, 1000, -12345, 16777216, 16777217, -16777217, 2147483647,
    -2147483648].all fun i => ofInt32 i == (Float.ofInt i).toBits
#eval samples32.all fun b => isNaN32 b || widen b == (Float32.ofBits b).toFloat.toBits
#eval samples32.all fun b => isNaN64 (widen b) == isNaN32 b

end Logq.IEEE
