import Logq.Value
import Logq.IEEE

/-!
# The interpreter's float order is `OrderedFloat<f32>`

`Logq.Value` orders floats through `f32Scaled`, an integer key computed from the bit
pattern, so that comparisons, sorting, grouping and MIN/MAX are executable and provable.
`Logq.IEEE` defines the order of `OrderedFloat<f32>::cmp` from the IEEE-754 decoding of the
bit pattern (`specCmp32`) and checks it against a literal transcription of ordered-float's
`cmp` (`orderedCmp_eq_specCmp`). This file proves the two orders equal
(`cmpKey_f32Scaled`), so the reference interpreter compares floats exactly as Rust does.
-/

namespace Logq

open Value

theorem f32Exp_eq (b : UInt32) : f32Exp b = IEEE.expOf 8 23 b.toNat := by
  unfold f32Exp IEEE.expOf
  rw [UInt32.toNat_and, UInt32.toNat_shiftRight]
  show b.toNat >>> 23 &&& (2 ^ 8 - 1) = _
  rw [Nat.and_two_pow_sub_one_eq_mod, Nat.shiftRight_eq_div_pow]

theorem f32Frac_eq (b : UInt32) : f32Frac b = IEEE.fracOf 23 b.toNat := by
  unfold f32Frac IEEE.fracOf
  rw [UInt32.toNat_and]
  show b.toNat &&& (2 ^ 23 - 1) = _
  rw [Nat.and_two_pow_sub_one_eq_mod]

theorem f32Sign_eq (b : UInt32) : f32Sign b = IEEE.signOf 8 23 b.toNat := by
  rw [IEEE.signOf_eq 8 23 b.toNat_lt]
  unfold f32Sign
  have hb := b.toNat_lt
  apply Bool.eq_iff_iff.mpr
  rw [beq_iff_eq, ← UInt32.toNat_inj, UInt32.toNat_shiftRight, decide_eq_true_iff]
  show b.toNat >>> 31 = 1 ↔ _
  rw [Nat.shiftRight_eq_div_pow]
  constructor <;> intro h <;> omega

theorem f32IsNaN_eq (b : UInt32) : f32IsNaN b = IEEE.isNaN 8 23 b.toNat := by
  unfold f32IsNaN IEEE.isNaN
  rw [f32Exp_eq, f32Frac_eq]
  rfl

theorem f32Mag_eq (b : UInt32) :
    f32Mag b = IEEE.magOf 23 (IEEE.expOf 8 23 b.toNat) (IEEE.fracOf 23 b.toNat) := by
  unfold f32Mag IEEE.magOf
  rw [f32Exp_eq, f32Frac_eq]

/-- The magnitude key of an infinity. -/
private def infMag : Nat := (2 ^ 23 + 0) * 2 ^ (255 - 1)

private theorem infMag_pos : 0 < infMag := by unfold infMag; exact Nat.mul_pos (by decide) (Nat.two_pow_pos _)

private theorem exp_lt (b : UInt32) : IEEE.expOf 8 23 b.toNat < 256 := by
  unfold IEEE.expOf; exact Nat.mod_lt _ (by decide)

/-- A finite (non-NaN, non-infinite) pattern has an exponent below 255, so its magnitude
key is below that of infinity. -/
private theorem finite_mag_lt (b : UInt32) (hN : IEEE.isNaN 8 23 b.toNat = false)
    (hI : IEEE.isInf 8 23 b.toNat = false) : f32Mag b < infMag := by
  have he : IEEE.expOf 8 23 b.toNat ≠ 255 := by
    intro h
    simp only [IEEE.isNaN, IEEE.isInf, IEEE.expMax, h] at hN hI
    by_cases hf : IEEE.fracOf 23 b.toNat = 0 <;> simp_all
  have hlt := exp_lt b
  have hf : IEEE.fracOf 23 b.toNat < 2 ^ 23 := by unfold IEEE.fracOf; exact Nat.mod_lt _ (by decide)
  rw [f32Mag_eq]
  have := IEEE.magOf_lt 23 (e := IEEE.expOf 8 23 b.toNat) hf
  have h2 : 2 ^ 23 * 2 ^ IEEE.expOf 8 23 b.toNat ≤ 2 ^ 23 * 2 ^ 254 :=
    Nat.mul_le_mul_left _ (Nat.pow_le_pow_right (by decide) (by omega))
  unfold infMag
  omega

/-- An infinite pattern has the magnitude key of infinity. -/
private theorem inf_mag (b : UInt32) (hI : IEEE.isInf 8 23 b.toNat = true) : f32Mag b = infMag := by
  simp only [IEEE.isInf, IEEE.expMax, Bool.and_eq_true, beq_iff_eq] at hI
  rw [f32Mag_eq, hI.1, hI.2]
  rfl

/-- The signed key of a non-NaN pattern. -/
private def key (b : UInt32) : Int :=
  if IEEE.signOf 8 23 b.toNat then -(f32Mag b : Int) else f32Mag b

/-- The key the interpreter gives a non-NaN pattern. -/
private theorem f32Scaled_of_not_nan (b : UInt32) (hN : IEEE.isNaN 8 23 b.toNat = false) :
    f32Scaled b = some (key b) := by
  unfold f32Scaled key
  rw [f32IsNaN_eq, hN, f32Sign_eq]
  simp only [Bool.false_eq_true, ite_false]
  split <;> rfl

/-- The extended value of a key: an infinity when `inf`, otherwise finite. -/
private def xOf (inf : Bool) (k : Int) : IEEE.XVal :=
  if inf then (if k < 0 then .negInf else .posInf) else .fin k

/-- The IEEE decoding of a non-NaN pattern is the extended value of its key. -/
private theorem decode_eq_xOf (b : UInt32) (hN : IEEE.isNaN 8 23 b.toNat = false) :
    IEEE.decode 8 23 b.toNat = xOf (IEEE.isInf 8 23 b.toNat) (key b) := by
  unfold IEEE.decode xOf key
  rw [hN]
  simp only [Bool.false_eq_true, ite_false]
  cases hI : IEEE.isInf 8 23 b.toNat
  · simp only [Bool.false_eq_true, ite_false]
    rw [f32Mag_eq]
  · have hm := inf_mag b hI
    have hp := infMag_pos
    simp only [ite_true]
    rw [hm]
    cases IEEE.signOf 8 23 b.toNat
    · have hk : ¬ ((infMag : Int) < 0) := by omega
      simp only [Bool.false_eq_true, ite_false, hk]
    · have hk : -(infMag : Int) < 0 := by omega
      simp only [ite_true, hk]

/-- Keys whose infinities carry the largest magnitude compare like their extended values. -/
private theorem compare_eq_xOf (I : Int) (hI : 0 < I) (ia ib : Bool) (ka kb : Int)
    (ha : ia = true → ka = I ∨ ka = -I) (ha' : ia = false → -I < ka ∧ ka < I)
    (hb : ib = true → kb = I ∨ kb = -I) (hb' : ib = false → -I < kb ∧ kb < I) :
    compare ka kb = (xOf ia ka).cmp (xOf ib kb) := by
  cases ia <;> cases ib
  · rfl
  · obtain ⟨h1, h2⟩ := ha' rfl
    rcases hb rfl with h | h
    · have hk : ¬ kb < 0 := by omega
      simp only [xOf, Bool.false_eq_true, ite_false, ite_true, hk, IEEE.XVal.cmp]
      exact Int.compare_eq_lt.mpr (by omega)
    · have hk : kb < 0 := by omega
      simp only [xOf, Bool.false_eq_true, ite_false, ite_true, hk, IEEE.XVal.cmp]
      exact Int.compare_eq_gt.mpr (by omega)
  · obtain ⟨h1, h2⟩ := hb' rfl
    rcases ha rfl with h | h
    · have hk : ¬ ka < 0 := by omega
      simp only [xOf, Bool.false_eq_true, ite_false, ite_true, hk, IEEE.XVal.cmp]
      exact Int.compare_eq_gt.mpr (by omega)
    · have hk : ka < 0 := by omega
      simp only [xOf, Bool.false_eq_true, ite_false, ite_true, hk, IEEE.XVal.cmp]
      exact Int.compare_eq_lt.mpr (by omega)
  · rcases ha rfl with h | h <;> rcases hb rfl with h' | h'
    · have hk : ¬ ka < 0 := by omega
      have hk' : ¬ kb < 0 := by omega
      simp only [xOf, ite_true, hk, hk', ite_false, IEEE.XVal.cmp]
      exact Int.compare_eq_eq.mpr (by omega)
    · have hk : ¬ ka < 0 := by omega
      have hk' : kb < 0 := by omega
      simp only [xOf, ite_true, hk, hk', ite_false, IEEE.XVal.cmp]
      exact Int.compare_eq_gt.mpr (by omega)
    · have hk : ka < 0 := by omega
      have hk' : ¬ kb < 0 := by omega
      simp only [xOf, ite_true, hk, hk', ite_false, IEEE.XVal.cmp]
      exact Int.compare_eq_lt.mpr (by omega)
    · have hk : ka < 0 := by omega
      have hk' : kb < 0 := by omega
      simp only [xOf, ite_true, hk, hk', IEEE.XVal.cmp]
      exact Int.compare_eq_eq.mpr (by omega)

/-- The bounds of a non-NaN key. -/
private theorem key_bounds (b : UInt32) (hN : IEEE.isNaN 8 23 b.toNat = false) :
    (IEEE.isInf 8 23 b.toNat = true → key b = infMag ∨ key b = -(infMag : Int)) ∧
    (IEEE.isInf 8 23 b.toNat = false → -(infMag : Int) < key b ∧ key b < infMag) := by
  constructor
  · intro hI
    have := inf_mag b hI
    unfold key; rw [this]
    cases IEEE.signOf 8 23 b.toNat <;> simp
  · intro hI
    have := finite_mag_lt b hN hI
    unfold key
    cases IEEE.signOf 8 23 b.toNat <;> simp only [ite_true, Bool.false_eq_true, ite_false] <;> omega

/-- **The interpreter's float order is `OrderedFloat<f32>::cmp`.** Comparing the keys
`f32Scaled` of two bit patterns gives exactly `specCmp32`: NaNs equal and greatest, `-0.0 =
0.0`, infinities at the ends, finite values by value. -/
theorem cmpKey_f32Scaled (a b : UInt32) : cmpKey (f32Scaled a) (f32Scaled b) = IEEE.specCmp32 a b := by
  unfold IEEE.specCmp32 IEEE.specCmp
  have nanA : IEEE.isNaN 8 23 a.toNat = true → f32Scaled a = none := fun h => by
    unfold f32Scaled; rw [f32IsNaN_eq, h]; rfl
  have nanB : IEEE.isNaN 8 23 b.toNat = true → f32Scaled b = none := fun h => by
    unfold f32Scaled; rw [f32IsNaN_eq, h]; rfl
  have decA : IEEE.isNaN 8 23 a.toNat = true → IEEE.decode 8 23 a.toNat = .nan := fun h => by
    unfold IEEE.decode; rw [h]; rfl
  have decB : IEEE.isNaN 8 23 b.toNat = true → IEEE.decode 8 23 b.toNat = .nan := fun h => by
    unfold IEEE.decode; rw [h]; rfl
  cases hNa : IEEE.isNaN 8 23 a.toNat <;> cases hNb : IEEE.isNaN 8 23 b.toNat
  · rw [f32Scaled_of_not_nan a hNa, f32Scaled_of_not_nan b hNb, decode_eq_xOf a hNa,
      decode_eq_xOf b hNb]
    simp only [cmpKey]
    obtain ⟨ha, ha'⟩ := key_bounds a hNa
    obtain ⟨hb, hb'⟩ := key_bounds b hNb
    exact compare_eq_xOf infMag (by have := infMag_pos; omega) _ _ _ _ ha ha' hb hb'
  · rw [f32Scaled_of_not_nan a hNa, nanB hNb, decB hNb, decode_eq_xOf a hNa]
    simp only [cmpKey, xOf]
    split <;> (try split) <;> rfl
  · rw [nanA hNa, f32Scaled_of_not_nan b hNb, decA hNa, decode_eq_xOf b hNb]
    simp only [cmpKey, xOf]
    split <;> (try split) <;> rfl
  · rw [nanA hNa, nanB hNb, decA hNa, decB hNb]
    rfl

/-- Float equality in the interpreter (`OrderedFloat` equality) is `specCmp32 = eq`. -/
theorem eqv_float_iff (a b : UInt32) :
    eqv (.float a) (.float b) = true ↔ IEEE.specCmp32 a b = .eq := by
  rw [← cmpKey_f32Scaled]
  simp only [eqv, gkey, beq_iff_eq, GKey.float.injEq]
  rcases f32Scaled a with _ | x <;> rcases f32Scaled b with _ | y <;> simp [cmpKey]

end Logq
