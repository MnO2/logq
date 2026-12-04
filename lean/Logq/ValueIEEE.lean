import Logq.Value
import Logq.IEEE

/-!
# The interpreter's float order is `OrderedFloat<f64>`, plus `Int64 / Float64` prefix-sort soundness

`Logq.Value` orders and equates `Int64` and `Float64` through `NumKey`, an exact key computed
from the IEEE-754 binary64 bit pattern (`f64NumKey`) and integers (`intNumKey`). `Logq.IEEE`
defines the order of `OrderedFloat<f64>::cmp` from the IEEE-754 decoding (`specCmp64`) and
proves `encodeNumber64` order-isomorphic to it (`compare_encodeNumber64`).

This file proves:
1. Bit-field and order equivalence (`f64Exp_eq`, `f64Frac_eq`, `f64Sign_eq`, `f64IsNaN_eq`,
   `f64IsInf_eq`, `f64Mag_eq`, `cmpNumKey_f64NumKey`, `eqv_float_iff`, `eqv_int_float_iff`);
2. `f64InI64Range_iff_specCmp`: Rust's `MIN_I64_F64 <= f && f < MAX_I64_EXCL_F64`
   (`0xC3E0000000000000` / `0x43E0000000000000`) matches the exact mathematical range `[-2^63, 2^63)`;
3. `intToF64` exactness on `[-2^53, 2^53]` (`intToF64_exact`), monotonicity and rounding bounds
   across all `i64` and `f64`, justifying `PrefixSortEncoder`'s `(H1)` and guarded `(H2)`
   (`prefixKey64_monotone` and `prefixKey64_exact_interior`).
-/

namespace Logq

open Value

theorem f64Exp_eq (b : UInt64) : f64Exp b = IEEE.expOf 11 52 b.toNat := by
  unfold f64Exp IEEE.expOf
  rw [UInt64.toNat_and, UInt64.toNat_shiftRight]
  show b.toNat >>> 52 &&& (2 ^ 11 - 1) = _
  rw [Nat.and_two_pow_sub_one_eq_mod, Nat.shiftRight_eq_div_pow]

theorem f64Frac_eq (b : UInt64) : f64Frac b = IEEE.fracOf 52 b.toNat := by
  unfold f64Frac IEEE.fracOf
  rw [UInt64.toNat_and]
  show b.toNat &&& (2 ^ 52 - 1) = _
  rw [Nat.and_two_pow_sub_one_eq_mod]

theorem f64Sign_eq (b : UInt64) : f64Sign b = IEEE.signOf 11 52 b.toNat := by
  rw [IEEE.signOf_eq 11 52 b.toNat_lt]
  unfold f64Sign
  have hb := b.toNat_lt
  apply Bool.eq_iff_iff.mpr
  rw [beq_iff_eq, ← UInt64.toNat_inj, UInt64.toNat_shiftRight, decide_eq_true_iff]
  show b.toNat >>> 63 = 1 ↔ _
  rw [Nat.shiftRight_eq_div_pow]
  constructor <;> intro h <;> omega

theorem f64IsNaN_eq (b : UInt64) : f64IsNaN b = IEEE.isNaN 11 52 b.toNat := by
  unfold f64IsNaN IEEE.isNaN
  rw [f64Exp_eq, f64Frac_eq]
  rfl

theorem f64IsInf_eq (b : UInt64) : f64IsInf b = IEEE.isInf 11 52 b.toNat := by
  unfold f64IsInf IEEE.isInf
  rw [f64Exp_eq, f64Frac_eq]
  rfl

theorem f64Mag_eq (b : UInt64) :
    f64Mag b = IEEE.magOf 52 (IEEE.expOf 11 52 b.toNat) (IEEE.fracOf 52 b.toNat) := by
  unfold f64Mag IEEE.magOf
  rw [f64Exp_eq, f64Frac_eq]

/-- Map `Value.NumKey` directly to `IEEE.XVal`. -/
def toXVal : NumKey → IEEE.XVal
  | .negInf => .negInf
  | .fin z => .fin z
  | .posInf => .posInf
  | .nan => .nan

theorem toXVal_inj : ∀ {a b : NumKey}, toXVal a = toXVal b → a = b
  | .negInf, .negInf, _ => rfl
  | .fin _, .fin _, h => by cases h; rfl
  | .posInf, .posInf, _ => rfl
  | .nan, .nan, _ => rfl

theorem toXVal_cmp (a b : NumKey) : (toXVal a).cmp (toXVal b) = cmpNumKey a b := by
  cases a <;> cases b <;> rfl

/-- `f64NumKey` coincides directly with `IEEE.decode 11 52`. -/
theorem toXVal_f64NumKey (b : UInt64) : toXVal (f64NumKey b) = IEEE.decode 11 52 b.toNat := by
  unfold f64NumKey IEEE.decode
  rw [f64IsNaN_eq, f64IsInf_eq, f64Sign_eq, f64Mag_eq]
  cases IEEE.isNaN 11 52 b.toNat
  · simp only [Bool.false_eq_true, ↓reduceIte]
    cases IEEE.isInf 11 52 b.toNat
    · simp only [Bool.false_eq_true, ↓reduceIte]; rfl
    · simp only [↓reduceIte]
      cases IEEE.signOf 11 52 b.toNat <;> rfl
  · rfl

/-- **The interpreter's float order is `OrderedFloat<f64>::cmp`.** Comparing `f64NumKey` of two
binary64 bit patterns gives exactly `specCmp64`: NaNs equal and greatest, `-0.0 = 0.0`,
infinities at the ends, finite values by exact mathematical value. -/
theorem cmpNumKey_f64NumKey (a b : UInt64) :
    cmpNumKey (f64NumKey a) (f64NumKey b) = IEEE.specCmp64 a b := by
  unfold IEEE.specCmp64 IEEE.specCmp
  rw [← toXVal_f64NumKey, ← toXVal_f64NumKey, toXVal_cmp]

/-- Float equality in the interpreter (`OrderedFloat<f64>` equality) is `specCmp64 = eq`. -/
theorem eqv_float_iff (a b : UInt64) :
    eqv (.float a) (.float b) = true ↔ IEEE.specCmp64 a b = .eq := by
  rw [← cmpNumKey_f64NumKey, cmpNumKey_eq_iff]
  simp [eqv, gkey]

/-- Unified cross-type numeric equality: `Int64(i) == Float64(b)` iff `f64NumKey b = intNumKey i`. -/
theorem eqv_int_float_iff (i : Int) (b : UInt64) :
    eqv (.int i) (.float b) = true ↔ f64NumKey b = intNumKey i := by
  simp only [eqv, gkey, beq_iff_eq, GKey.num.injEq]
  exact eq_comm

/-- Rust's `MIN_I64_F64` (`-9223372036854775808.0 = -2^63`) bit pattern. -/
def fMinI64 : UInt64 := 0xC3E0000000000000

/-- Rust's `MAX_I64_EXCL_F64` (`9223372036854775808.0 = 2^63`) bit pattern. -/
def fMaxI64Excl : UInt64 := 0x43E0000000000000

theorem f64NumKey_fMinI64 : f64NumKey fMinI64 = intNumKey I64Min := by
  unfold f64NumKey f64Mag intNumKey scale1074 scale1074Nat
  have hN : f64IsNaN fMinI64 = false := by decide
  have hI : f64IsInf fMinI64 = false := by decide
  have hs : f64Sign fMinI64 = true := by decide
  have he : f64Exp fMinI64 = 1086 := by decide
  have hf : f64Frac fMinI64 = 0 := by decide
  rw [hN, hI, hs, he, hf]
  have h1086 : (1086 : Nat) ≠ 0 := by decide
  simp only [Bool.false_eq_true, ↓reduceIte, h1086, Nat.add_zero, NumKey.fin.injEq]
  have hnat : 2 ^ 52 * 2 ^ (1086 - 1) = 9223372036854775808 * 2 ^ 1074 := by
    have h63 : (9223372036854775808 : Nat) = 2 ^ 63 := by decide
    rw [h63, ← Nat.pow_add, ← Nat.pow_add]
  have hint : ((2 ^ 52 * 2 ^ (1086 - 1) : Nat) : Int) =
      (9223372036854775808 : Int) * ((2 ^ 1074 : Nat) : Int) := by
    calc ((2 ^ 52 * 2 ^ (1086 - 1) : Nat) : Int)
      _ = ((9223372036854775808 * 2 ^ 1074 : Nat) : Int) := congrArg Int.ofNat hnat
      _ = (9223372036854775808 : Int) * ((2 ^ 1074 : Nat) : Int) := Int.natCast_mul _ _
  unfold I64Min
  have hneg : (-9223372036854775808 : Int) * ((2 ^ 1074 : Nat) : Int) =
      -((9223372036854775808 : Int) * ((2 ^ 1074 : Nat) : Int)) := Int.neg_mul _ _
  rw [hneg]
  exact congrArg Neg.neg hint

theorem f64NumKey_fMaxI64Excl : f64NumKey fMaxI64Excl = intNumKey (I64Max + 1) :=
  f64NumKey_f2p63

/-- **Rust's float range guard `f.is_finite() && f >= MIN_I64_F64 && f < MAX_I64_EXCL_F64`
equals `f64InI64Range`.** -/
theorem f64InI64Range_iff_specCmp (b : UInt64) :
    f64InI64Range b = true ↔
      IEEE.isNaN64 b = false ∧
      IEEE.specCmp64 b fMinI64 ≠ .lt ∧
      IEEE.specCmp64 b fMaxI64Excl = .lt := by
  unfold f64InI64Range
  rw [IEEE.isNaN64_eq, ← f64IsNaN_eq, ← cmpNumKey_f64NumKey, ← cmpNumKey_f64NumKey,
    f64NumKey_fMinI64, f64NumKey_fMaxI64Excl]
  simp only [Bool.and_eq_true, Bool.not_eq_true', bne_iff_ne, ne_eq, beq_iff_eq]
  constructor
  · rintro ⟨⟨⟨hN, _⟩, hlo⟩, hhi⟩
    exact ⟨hN, hlo, hhi⟩
  · rintro ⟨hN, hlo, hhi⟩
    have hI : f64IsInf b = false := by
      cases hInf : f64IsInf b
      · rfl
      · exfalso
        have hk : f64NumKey b = if f64Sign b then .negInf else .posInf := by
          unfold f64NumKey; rw [hN, hInf]; rfl
        cases hs : f64Sign b <;> simp [hk, hs, intNumKey, cmpNumKey] at hlo hhi
    exact ⟨⟨⟨hN, hI⟩, hlo⟩, hhi⟩

/-! ## Prefix-sort soundness for `Int64 / Float64` (`PrefixSortEncoder`) -/

/-- The rounded magnitude (in integer units) that `intToF64` assigns to a natural number `n`. -/
def roundF64Mag (n : Nat) : Nat :=
  if n = 0 then 0 else
  let k := Nat.log2 n
  if k ≤ 52 then n
  else
    let sh := k - 52
    let q := n / 2 ^ sh
    let rem := n % 2 ^ sh
    let half := 2 ^ (sh - 1)
    let q' := if rem > half || (rem == half && q % 2 == 1) then q + 1 else q
    q' * 2 ^ sh

private theorem log2_le_63 {n : Nat} (hn : n ≤ 2 ^ 63) : Nat.log2 n ≤ 63 := by
  by_cases h0 : n = 0
  · subst h0; decide
  · apply Classical.byContradiction
    intro hgt
    have hge : 64 ≤ Nat.log2 n := by omega
    have hpow : 2 ^ 64 ≤ 2 ^ Nat.log2 n := Nat.pow_le_pow_right (by decide) hge
    have hlog : 2 ^ Nat.log2 n ≤ n := Nat.log2_self_le h0
    omega

private theorem log2_mono {a b : Nat} (h : a ≤ b) : Nat.log2 a ≤ Nat.log2 b := by
  by_cases ha : a = 0
  · subst ha; simp
  · have hb : b ≠ 0 := by omega
    exact (Nat.le_log2 hb).mpr (Nat.le_trans (Nat.log2_self_le ha) h)

private theorem f64NumKey_of_pack {s e f : Nat} (hs : s < 2) (he : e < 2047) (hf : f < 2 ^ 52) :
    f64NumKey (UInt64.ofNat (s * 2 ^ 63 + e * 2 ^ 52 + f)) =
      .fin (if s = 1 then -(IEEE.magOf 52 e f : Int) else (IEEE.magOf 52 e f : Int)) := by
  apply toXVal_inj
  rw [toXVal_f64NumKey]
  have hlt : s * 2 ^ 63 + e * 2 ^ 52 + f < 2 ^ 64 := by
    have hlow : e * 2 ^ 52 + f < 2 ^ 63 := IEEE.pack_low_lt 11 52 (by omega) hf
    have hs1 : s ≤ 1 := Nat.le_of_lt_succ hs
    have hsm : s * 2 ^ 63 ≤ 2 ^ 63 := by
      calc s * 2 ^ 63 ≤ 1 * 2 ^ 63 := Nat.mul_le_mul_right _ hs1
        _ = 2 ^ 63 := Nat.one_mul _
    calc s * 2 ^ 63 + e * 2 ^ 52 + f
      _ = s * 2 ^ 63 + (e * 2 ^ 52 + f) := Nat.add_assoc _ _ _
      _ < 2 ^ 63 + 2 ^ 63 := Nat.add_lt_add_of_le_of_lt hsm hlow
      _ = 2 ^ 64 := rfl
  have hnat : (UInt64.ofNat (s * 2 ^ 63 + e * 2 ^ 52 + f)).toNat = s * 2 ^ 63 + e * 2 ^ 52 + f := by
    rw [UInt64.toNat_ofNat', Nat.mod_eq_of_lt hlt]
  rw [hnat]
  exact IEEE.decode_pack_fin 11 52 hs (by unfold IEEE.expMax; omega) hf

/-- Exact decoded numeric key of `intToF64 i` for every `i` with `|i| ≤ 2^63` (covering all `i64`):
always finite, with magnitude `roundF64Mag i.natAbs * scale1074`. -/
theorem f64NumKey_intToF64 {i : Int} (hi : i.natAbs ≤ 2 ^ 63) :
    f64NumKey (intToF64 i) =
      .fin (if i < 0 then -((roundF64Mag i.natAbs : Int) * scale1074)
            else (roundF64Mag i.natAbs : Int) * scale1074) := by
  unfold intToF64 roundF64Mag
  by_cases h0 : i.natAbs = 0
  · have hi0 : i = 0 := Int.natAbs_eq_zero.mp h0
    subst hi0
    have hz : f64NumKey 0 = .fin 0 := by
      have := f64NumKey_of_pack (s := 0) (e := 0) (f := 0) (by decide) (by decide) (by decide)
      simpa [IEEE.magOf] using this
    simp [hz]
  · simp only [h0, ↓reduceIte]
    have hk63 : Nat.log2 i.natAbs ≤ 63 := log2_le_63 hi
    have hlo : 2 ^ Nat.log2 i.natAbs ≤ i.natAbs := Nat.log2_self_le h0
    have hhi : i.natAbs < 2 ^ (Nat.log2 i.natAbs + 1) := (Nat.log2_lt h0).mp (Nat.lt_succ_self _)
    have hs_lt : (if i < 0 then (1 : Nat) else 0) < 2 := by split <;> omega
    by_cases hk : Nat.log2 i.natAbs ≤ 52
    · simp only [hk, ↓reduceIte]
      have hf : (i.natAbs - 2 ^ Nat.log2 i.natAbs) * 2 ^ (52 - Nat.log2 i.natAbs) < 2 ^ 52 :=
        IEEE.frac_normalize_lt h0 hk
      rw [f64NumKey_of_pack hs_lt (by omega) hf]
      have hmag : IEEE.magOf 52 (Nat.log2 i.natAbs + 1023)
          ((i.natAbs - 2 ^ Nat.log2 i.natAbs) * 2 ^ (52 - Nat.log2 i.natAbs)) =
          i.natAbs * scale1074Nat := by
        rw [Nat.add_comm (Nat.log2 i.natAbs) 1023, IEEE.magOf_normalize h0 hk (by omega)]
        rfl
      rw [hmag]
      unfold scale1074
      rw [Int.natCast_mul]
      by_cases hneg : i < 0 <;> simp [hneg]
    · simp only [hk, ↓reduceIte]
      have hq_lo : 2 ^ 52 ≤ i.natAbs / 2 ^ (Nat.log2 i.natAbs - 52) := by
        rw [Nat.le_div_iff_mul_le (Nat.two_pow_pos _), ← Nat.pow_add]
        have : 52 + (Nat.log2 i.natAbs - 52) = Nat.log2 i.natAbs := by omega
        rw [this]; exact hlo
      have hq_hi : i.natAbs / 2 ^ (Nat.log2 i.natAbs - 52) < 2 ^ 53 := by
        rw [Nat.div_lt_iff_lt_mul (Nat.two_pow_pos _), ← Nat.pow_add]
        have : 53 + (Nat.log2 i.natAbs - 52) = Nat.log2 i.natAbs + 1 := by omega
        rw [this]; exact hhi
      generalize hq'def :
        (if i.natAbs % 2 ^ (Nat.log2 i.natAbs - 52) > 2 ^ (Nat.log2 i.natAbs - 52 - 1) ||
            (i.natAbs % 2 ^ (Nat.log2 i.natAbs - 52) == 2 ^ (Nat.log2 i.natAbs - 52 - 1) &&
              i.natAbs / 2 ^ (Nat.log2 i.natAbs - 52) % 2 == 1)
          then i.natAbs / 2 ^ (Nat.log2 i.natAbs - 52) + 1
          else i.natAbs / 2 ^ (Nat.log2 i.natAbs - 52)) = q'
      have hq'_range : 2 ^ 52 ≤ q' ∧ q' ≤ 2 ^ 53 := by
        rw [← hq'def]; split <;> omega
      by_cases hcarry : q' = 2 ^ 53
      · simp only [hcarry, ↓reduceIte, Nat.sub_self]
        rw [f64NumKey_of_pack hs_lt (by omega) (by decide)]
        have hmag : IEEE.magOf 52 (Nat.log2 i.natAbs + 1 + 1023) 0 =
            2 ^ 53 * 2 ^ (Nat.log2 i.natAbs - 52) * scale1074Nat := by
          unfold IEEE.magOf scale1074Nat
          have hne : Nat.log2 i.natAbs + 1 + 1023 ≠ 0 := by omega
          simp only [hne, ↓reduceIte, Nat.add_zero, ← Nat.pow_add]
          exact congrArg (2 ^ ·) (by omega)
        rw [hmag]
        unfold scale1074
        rw [Int.natCast_mul]
        by_cases hneg : i < 0 <;> simp [hneg]
      · simp only [hcarry, ↓reduceIte]
        have hf : q' - 2 ^ 52 < 2 ^ 52 := by omega
        rw [f64NumKey_of_pack hs_lt (by omega) hf]
        have hmag : IEEE.magOf 52 (Nat.log2 i.natAbs + 1023) (q' - 2 ^ 52) =
            q' * 2 ^ (Nat.log2 i.natAbs - 52) * scale1074Nat := by
          unfold IEEE.magOf scale1074Nat
          have hne : Nat.log2 i.natAbs + 1023 ≠ 0 := by omega
          simp only [hne, ↓reduceIte, Nat.add_sub_of_le hq'_range.1, Nat.mul_assoc, ← Nat.pow_add]
          exact congrArg (q' * 2 ^ ·) (by omega)
        rw [hmag]
        unfold scale1074
        rw [Int.natCast_mul]
        by_cases hneg : i < 0 <;> simp [hneg]

/-- Every integer in `[-2^53, 2^53]` converts to binary64 losslessly. -/
theorem intToF64_exact {i : Int} (hi : -2 ^ 53 ≤ i ∧ i ≤ 2 ^ 53) :
    f64NumKey (intToF64 i) = intNumKey i := by
  have habs : i.natAbs ≤ 2 ^ 53 := by omega
  rw [f64NumKey_intToF64 (by omega)]
  have hrm : roundF64Mag i.natAbs = i.natAbs := by
    unfold roundF64Mag
    by_cases h0 : i.natAbs = 0
    · simp [h0]
    · simp only [h0, ↓reduceIte]
      by_cases hk : Nat.log2 i.natAbs ≤ 52
      · simp [hk]
      · simp only [hk, ↓reduceIte]
        have h53 : i.natAbs = 2 ^ 53 := by
          have hlo := Nat.log2_self_le h0
          have hge : 2 ^ 53 ≤ 2 ^ Nat.log2 i.natAbs := Nat.pow_le_pow_right (by decide) (by omega)
          omega
        rw [h53]; decide
  rw [hrm, intNumKey]
  by_cases hneg : i < 0
  · simp only [hneg, ↓reduceIte, NumKey.fin.injEq]
    have : -(i.natAbs : Int) = i := by omega
    rw [← Int.neg_mul, this]
  · simp only [hneg, ↓reduceIte, NumKey.fin.injEq]
    have : (i.natAbs : Int) = i := by omega
    rw [this]

private theorem roundF64Mag_monotone {a b : Nat} (h : a ≤ b) :
    roundF64Mag a ≤ roundF64Mag b := by
  unfold roundF64Mag
  by_cases ha0 : a = 0
  · subst ha0; simp
  · have hb0 : b ≠ 0 := by omega
    simp only [ha0, hb0, ↓reduceIte]
    have hka_le : Nat.log2 a ≤ Nat.log2 b := log2_mono h
    have ha_lo := Nat.log2_self_le ha0
    have ha_hi := (Nat.log2_lt ha0).mp (Nat.lt_succ_self _)
    have hb_lo := Nat.log2_self_le hb0
    have hb_hi := (Nat.log2_lt hb0).mp (Nat.lt_succ_self _)
    by_cases hka : Nat.log2 a ≤ 52
    · by_cases hkb : Nat.log2 b ≤ 52
      · simp [hka, hkb, h]
      · simp only [hka, hkb, ↓reduceIte]
        have hlt : a < 2 ^ 53 := by
          have : 2 ^ (Nat.log2 a + 1) ≤ 2 ^ 53 := Nat.pow_le_pow_right (by decide) (by omega)
          omega
        have hqb : 2 ^ 52 ≤ b / 2 ^ (Nat.log2 b - 52) := by
          rw [Nat.le_div_iff_mul_le (Nat.two_pow_pos _), ← Nat.pow_add]
          have : 52 + (Nat.log2 b - 52) = Nat.log2 b := by omega
          rw [this]; exact hb_lo
        have hq'b : 2 ^ 52 ≤ (if b % 2 ^ (Nat.log2 b - 52) > 2 ^ (Nat.log2 b - 52 - 1) ||
            (b % 2 ^ (Nat.log2 b - 52) == 2 ^ (Nat.log2 b - 52 - 1) &&
              b / 2 ^ (Nat.log2 b - 52) % 2 == 1)
            then b / 2 ^ (Nat.log2 b - 52) + 1 else b / 2 ^ (Nat.log2 b - 52)) := by
          split <;> omega
        have hpow : 2 ^ 53 ≤ 2 ^ 52 * 2 ^ (Nat.log2 b - 52) := by
          rw [← Nat.pow_add]; exact Nat.pow_le_pow_right (by decide) (by omega)
        have hmul := Nat.mul_le_mul_right (2 ^ (Nat.log2 b - 52)) hq'b
        omega
    · have hkb : ¬ Nat.log2 b ≤ 52 := by omega
      simp only [hka, hkb, ↓reduceIte]
      by_cases hkeq : Nat.log2 a = Nat.log2 b
      · rw [hkeq]
        have hqle : a / 2 ^ (Nat.log2 b - 52) ≤ b / 2 ^ (Nat.log2 b - 52) := Nat.div_le_div_right h
        apply Nat.mul_le_mul_right
        by_cases hqeq : a / 2 ^ (Nat.log2 b - 52) = b / 2 ^ (Nat.log2 b - 52)
        · have hrem : a % 2 ^ (Nat.log2 b - 52) ≤ b % 2 ^ (Nat.log2 b - 52) := by
            have hda := Nat.div_add_mod a (2 ^ (Nat.log2 b - 52))
            have hdb := Nat.div_add_mod b (2 ^ (Nat.log2 b - 52))
            rw [hqeq] at hda
            omega
          rw [hqeq]
          split <;> split <;> simp_all <;> omega
        · split <;> split <;> omega
      · have hlt : Nat.log2 a + 1 ≤ Nat.log2 b := by omega
        have hqa_hi : a / 2 ^ (Nat.log2 a - 52) < 2 ^ 53 := by
          rw [Nat.div_lt_iff_lt_mul (Nat.two_pow_pos _), ← Nat.pow_add]
          have : 53 + (Nat.log2 a - 52) = Nat.log2 a + 1 := by omega
          rw [this]; exact ha_hi
        have hq'a : (if a % 2 ^ (Nat.log2 a - 52) > 2 ^ (Nat.log2 a - 52 - 1) ||
            (a % 2 ^ (Nat.log2 a - 52) == 2 ^ (Nat.log2 a - 52 - 1) &&
              a / 2 ^ (Nat.log2 a - 52) % 2 == 1)
            then a / 2 ^ (Nat.log2 a - 52) + 1 else a / 2 ^ (Nat.log2 a - 52)) ≤ 2 ^ 53 := by
          split <;> omega
        have hqb_lo : 2 ^ 52 ≤ b / 2 ^ (Nat.log2 b - 52) := by
          rw [Nat.le_div_iff_mul_le (Nat.two_pow_pos _), ← Nat.pow_add]
          have : 52 + (Nat.log2 b - 52) = Nat.log2 b := by omega
          rw [this]; exact hb_lo
        have hq'b : 2 ^ 52 ≤ (if b % 2 ^ (Nat.log2 b - 52) > 2 ^ (Nat.log2 b - 52 - 1) ||
            (b % 2 ^ (Nat.log2 b - 52) == 2 ^ (Nat.log2 b - 52 - 1) &&
              b / 2 ^ (Nat.log2 b - 52) % 2 == 1)
            then b / 2 ^ (Nat.log2 b - 52) + 1 else b / 2 ^ (Nat.log2 b - 52)) := by
          split <;> omega
        have h1 : _ * 2 ^ (Nat.log2 a - 52) ≤ 2 ^ 53 * 2 ^ (Nat.log2 a - 52) :=
          Nat.mul_le_mul_right _ hq'a
        have h2 : 2 ^ 53 * 2 ^ (Nat.log2 a - 52) ≤ 2 ^ 52 * 2 ^ (Nat.log2 b - 52) := by
          rw [← Nat.pow_add, ← Nat.pow_add]
          exact Nat.pow_le_pow_right (by decide) (by omega)
        have h3 : 2 ^ 52 * 2 ^ (Nat.log2 b - 52) ≤ _ * 2 ^ (Nat.log2 b - 52) :=
          Nat.mul_le_mul_right _ hq'b
        exact Nat.le_trans h1 (Nat.le_trans h2 h3)

/-- Any finite binary64 value `≥ n` is also `≥ roundF64Mag n`. -/
private theorem roundF64Mag_le_f64Mag {n : Nat} {b : UInt64}
    (hle : n * scale1074Nat ≤ f64Mag b) : roundF64Mag n * scale1074Nat ≤ f64Mag b := by
  unfold roundF64Mag
  by_cases h0 : n = 0
  · subst h0; simp
  · simp only [h0, ↓reduceIte]
    by_cases hk : Nat.log2 n ≤ 52
    · simp [hk, hle]
    · simp only [hk, ↓reduceIte]
      have hdiv := Nat.div_add_mod n (2 ^ (Nat.log2 n - 52))
      by_cases hrem : n % 2 ^ (Nat.log2 n - 52) = 0
      · have hq' : (if n % 2 ^ (Nat.log2 n - 52) > 2 ^ (Nat.log2 n - 52 - 1) ||
            (n % 2 ^ (Nat.log2 n - 52) == 2 ^ (Nat.log2 n - 52 - 1) &&
              n / 2 ^ (Nat.log2 n - 52) % 2 == 1)
            then n / 2 ^ (Nat.log2 n - 52) + 1 else n / 2 ^ (Nat.log2 n - 52)) =
            n / 2 ^ (Nat.log2 n - 52) := by
          have hpos : 0 < 2 ^ (Nat.log2 n - 52 - 1) := Nat.two_pow_pos _
          simp [hrem]; omega
        rw [hq']
        have hmul_eq : n / 2 ^ (Nat.log2 n - 52) * 2 ^ (Nat.log2 n - 52) = n := by
          rw [Nat.mul_comm]; omega
        rw [hmul_eq]; exact hle
      · have hlo : 2 ^ Nat.log2 n ≤ n := Nat.log2_self_le h0
        have he_ge : Nat.log2 n + 1023 ≤ f64Exp b := by
          apply Classical.byContradiction
          intro hlt
          have hmag_lt : f64Mag b < 2 ^ (Nat.log2 n + 1074) := by
            unfold f64Mag
            have hfr : f64Frac b < 2 ^ 52 := by rw [f64Frac_eq]; exact Nat.mod_lt _ (by decide)
            by_cases he0 : f64Exp b = 0
            · simp only [he0, ↓reduceIte]
              have : 2 ^ 52 ≤ 2 ^ (Nat.log2 n + 1074) := Nat.pow_le_pow_right (by decide) (by omega)
              omega
            · simp only [he0, ↓reduceIte]
              have h1 : (2 ^ 52 + f64Frac b) * 2 ^ (f64Exp b - 1) < 2 ^ 53 * 2 ^ (f64Exp b - 1) :=
                Nat.mul_lt_mul_of_pos_right (by omega) (Nat.two_pow_pos _)
              rw [← Nat.pow_add] at h1
              have h2 : 2 ^ (53 + (f64Exp b - 1)) ≤ 2 ^ (Nat.log2 n + 1074) :=
                Nat.pow_le_pow_right (by decide) (by omega)
              omega
          have hlo' : 2 ^ (Nat.log2 n + 1074) ≤ n * scale1074Nat := by
            unfold scale1074Nat; rw [Nat.pow_add]; exact Nat.mul_le_mul_right _ hlo
          omega
        have hmult : ∃ m : Nat, f64Mag b = m * (2 ^ (Nat.log2 n - 52) * scale1074Nat) := by
          unfold f64Mag scale1074Nat
          have hne : f64Exp b ≠ 0 := by omega
          simp only [hne, ↓reduceIte]
          refine ⟨(2 ^ 52 + f64Frac b) * 2 ^ (f64Exp b - 1 - (Nat.log2 n - 52 + 1074)), ?_⟩
          rw [Nat.mul_assoc, ← Nat.pow_add, ← Nat.pow_add]
          exact congrArg ((2 ^ 52 + f64Frac b) * 2 ^ ·) (by omega)
        obtain ⟨m, hm⟩ := hmult
        have hm_gt : n / 2 ^ (Nat.log2 n - 52) < m := by
          apply Classical.byContradiction
          intro hle'
          have h1 : m * (2 ^ (Nat.log2 n - 52) * scale1074Nat) ≤
              n / 2 ^ (Nat.log2 n - 52) * (2 ^ (Nat.log2 n - 52) * scale1074Nat) :=
            Nat.mul_le_mul_right _ (by omega)
          have h2 : n / 2 ^ (Nat.log2 n - 52) * 2 ^ (Nat.log2 n - 52) < n := by
            rw [Nat.mul_comm]; omega
          have h3 : n / 2 ^ (Nat.log2 n - 52) * (2 ^ (Nat.log2 n - 52) * scale1074Nat) <
              n * scale1074Nat := by
            rw [← Nat.mul_assoc]; exact Nat.mul_lt_mul_of_pos_right h2 scale1074Nat_pos
          omega
        have hq'le : (if n % 2 ^ (Nat.log2 n - 52) > 2 ^ (Nat.log2 n - 52 - 1) ||
            (n % 2 ^ (Nat.log2 n - 52) == 2 ^ (Nat.log2 n - 52 - 1) &&
              n / 2 ^ (Nat.log2 n - 52) % 2 == 1)
            then n / 2 ^ (Nat.log2 n - 52) + 1 else n / 2 ^ (Nat.log2 n - 52)) ≤ m := by
          split <;> omega
        rw [hm, Nat.mul_assoc]
        exact Nat.mul_le_mul_right _ hq'le

/-- Any finite binary64 value `≤ n` is also `≤ roundF64Mag n`. -/
private theorem f64Mag_le_roundF64Mag {n : Nat} {b : UInt64}
    (hle : f64Mag b ≤ n * scale1074Nat) : f64Mag b ≤ roundF64Mag n * scale1074Nat := by
  unfold roundF64Mag
  by_cases h0 : n = 0
  · subst h0; simpa using hle
  · simp only [h0, ↓reduceIte]
    by_cases hk : Nat.log2 n ≤ 52
    · simp [hk, hle]
    · simp only [hk, ↓reduceIte]
      have hq'ge : n / 2 ^ (Nat.log2 n - 52) ≤
          (if n % 2 ^ (Nat.log2 n - 52) > 2 ^ (Nat.log2 n - 52 - 1) ||
            (n % 2 ^ (Nat.log2 n - 52) == 2 ^ (Nat.log2 n - 52 - 1) &&
              n / 2 ^ (Nat.log2 n - 52) % 2 == 1)
            then n / 2 ^ (Nat.log2 n - 52) + 1 else n / 2 ^ (Nat.log2 n - 52)) := by
        split <;> omega
      have hlo : 2 ^ Nat.log2 n ≤ n := Nat.log2_self_le h0
      have hq_lo : 2 ^ 52 ≤ n / 2 ^ (Nat.log2 n - 52) := by
        rw [Nat.le_div_iff_mul_le (Nat.two_pow_pos _), ← Nat.pow_add]
        have : 52 + (Nat.log2 n - 52) = Nat.log2 n := by omega
        rw [this]; exact hlo
      by_cases he : f64Exp b < Nat.log2 n + 1023
      · have hmag_lt : f64Mag b < 2 ^ (Nat.log2 n + 1074) := by
          unfold f64Mag
          have hfr : f64Frac b < 2 ^ 52 := by rw [f64Frac_eq]; exact Nat.mod_lt _ (by decide)
          by_cases he0 : f64Exp b = 0
          · simp only [he0, ↓reduceIte]
            have : 2 ^ 52 ≤ 2 ^ (Nat.log2 n + 1074) := Nat.pow_le_pow_right (by decide) (by omega)
            omega
          · simp only [he0, ↓reduceIte]
            have h1 : (2 ^ 52 + f64Frac b) * 2 ^ (f64Exp b - 1) < 2 ^ 53 * 2 ^ (f64Exp b - 1) :=
              Nat.mul_lt_mul_of_pos_right (by omega) (Nat.two_pow_pos _)
            rw [← Nat.pow_add] at h1
            have h2 : 2 ^ (53 + (f64Exp b - 1)) ≤ 2 ^ (Nat.log2 n + 1074) :=
              Nat.pow_le_pow_right (by decide) (by omega)
            omega
        have hqpow : 2 ^ (Nat.log2 n + 1074) ≤
            n / 2 ^ (Nat.log2 n - 52) * 2 ^ (Nat.log2 n - 52) * scale1074Nat := by
          have : 2 ^ 52 * 2 ^ (Nat.log2 n - 52) * scale1074Nat = 2 ^ (Nat.log2 n + 1074) := by
            unfold scale1074Nat; rw [← Nat.pow_add, ← Nat.pow_add]
            exact congrArg (2 ^ ·) (by omega)
          rw [← this]
          exact Nat.mul_le_mul_right _ (Nat.mul_le_mul_right _ hq_lo)
        have hstep := Nat.mul_le_mul_right scale1074Nat
          (Nat.mul_le_mul_right (2 ^ (Nat.log2 n - 52)) hq'ge)
        exact Nat.le_trans (Nat.le_of_lt hmag_lt) (Nat.le_trans hqpow hstep)
      · have hmult : ∃ m : Nat, f64Mag b = m * (2 ^ (Nat.log2 n - 52) * scale1074Nat) := by
          unfold f64Mag scale1074Nat
          have hne : f64Exp b ≠ 0 := by omega
          simp only [hne, ↓reduceIte]
          refine ⟨(2 ^ 52 + f64Frac b) * 2 ^ (f64Exp b - 1 - (Nat.log2 n - 52 + 1074)), ?_⟩
          rw [Nat.mul_assoc, ← Nat.pow_add, ← Nat.pow_add]
          exact congrArg ((2 ^ 52 + f64Frac b) * 2 ^ ·) (by omega)
        obtain ⟨m, hm⟩ := hmult
        have hm_le : m ≤ n / 2 ^ (Nat.log2 n - 52) := by
          have h1 : m * 2 ^ (Nat.log2 n - 52) ≤ n := by
            have : m * 2 ^ (Nat.log2 n - 52) * scale1074Nat ≤ n * scale1074Nat := by
              rw [Nat.mul_assoc, ← hm]; exact hle
            exact Nat.le_of_mul_le_mul_right this scale1074Nat_pos
          exact (Nat.le_div_iff_mul_le (Nat.two_pow_pos _)).2 h1
        rw [hm, Nat.mul_assoc]
        exact Nat.mul_le_mul_right _ (Nat.le_trans hm_le hq'ge)

/-- `NumValue64`: the numeric variants of `Value` (`Int64` and `Float64`). -/
inductive NumValue64 where
  | int (i : Int)
  | float (bits : UInt64)

def NumValue64.Valid : NumValue64 → Prop
  | .int i => inI64 i = true
  | .float _ => True

def NumValue64.toNumKey : NumValue64 → NumKey
  | .int i => intNumKey i
  | .float b => f64NumKey b

/-- The `f64` that `PrefixSortEncoder::encode_value` passes to `encode_number`. -/
def NumValue64.toF64 : NumValue64 → UInt64
  | .int i => intToF64 i
  | .float b => b

/-- The 8-byte big-endian prefix-sort key for an `Int64` / `Float64` value. -/
def prefixKey64 (v : NumValue64) : UInt64 := IEEE.encodeNumber64 v.toF64

/-- **Prefix-sort monotonicity `(H1)` for `Int64 / Float64`**:
for ANY two valid numeric values `x, y`, `x ≤ y` implies `prefixKey64 x ≤ prefixKey64 y`.
Equivalently, whenever `prefixKey64 x < prefixKey64 y`, `x < y` is guaranteed! -/
theorem prefixKey64_monotone {x y : NumValue64} (hx : x.Valid) (hy : y.Valid)
    (hle : cmpNumKey x.toNumKey y.toNumKey ≠ .gt) :
    (prefixKey64 x).toNat ≤ (prefixKey64 y).toNat := by
  have hS : (0 : Int) < scale1074 := scale1074_pos
  have hspec : cmpNumKey (f64NumKey x.toF64) (f64NumKey y.toF64) ≠ .gt := by
    cases x with
    | int i =>
      simp only [NumValue64.Valid, inI64, Bool.and_eq_true, decide_eq_true_eq] at hx
      have hi_abs : i.natAbs ≤ 2 ^ 63 := by unfold I64Min I64Max at hx; omega
      cases y with
      | int j =>
        simp only [NumValue64.Valid, inI64, Bool.and_eq_true, decide_eq_true_eq] at hy
        have hj_abs : j.natAbs ≤ 2 ^ 63 := by unfold I64Min I64Max at hy; omega
        simp only [NumValue64.toNumKey, intNumKey, cmpNumKey, ne_eq, Int.compare_eq_gt] at hle
        have hij : i ≤ j := by
          apply Classical.byContradiction
          intro hgt
          have := Int.mul_lt_mul_of_pos_right (show j < i by omega) hS
          omega
        simp only [NumValue64.toF64]
        rw [f64NumKey_intToF64 hi_abs, f64NumKey_intToF64 hj_abs]
        simp only [cmpNumKey, ne_eq, Int.compare_eq_gt]
        by_cases hi0 : i < 0 <;> by_cases hj0 : j < 0
        · have hle' : j.natAbs ≤ i.natAbs := by omega
          have hm := roundF64Mag_monotone hle'
          simp only [hi0, hj0, ↓reduceIte]
          have hmul : (roundF64Mag j.natAbs : Int) * scale1074 ≤ (roundF64Mag i.natAbs : Int) * scale1074 :=
            Int.mul_le_mul_of_nonneg_right (Int.ofNat_le.mpr hm) (Int.le_of_lt hS)
          omega
        · simp only [hi0, hj0, ↓reduceIte]
          have h1 : (0 : Int) ≤ (roundF64Mag i.natAbs : Int) * scale1074 :=
            Int.mul_nonneg (Int.natCast_nonneg _) (Int.le_of_lt hS)
          have h2 : (0 : Int) ≤ (roundF64Mag j.natAbs : Int) * scale1074 :=
            Int.mul_nonneg (Int.natCast_nonneg _) (Int.le_of_lt hS)
          omega
        · omega
        · have hle' : i.natAbs ≤ j.natAbs := by omega
          have hm := roundF64Mag_monotone hle'
          simp only [hi0, hj0, ↓reduceIte]
          have hmul : (roundF64Mag i.natAbs : Int) * scale1074 ≤ (roundF64Mag j.natAbs : Int) * scale1074 :=
            Int.mul_le_mul_of_nonneg_right (Int.ofNat_le.mpr hm) (Int.le_of_lt hS)
          omega
      | float b =>
        simp only [NumValue64.toF64]
        rw [f64NumKey_intToF64 hi_abs]
        simp only [NumValue64.toNumKey] at hle
        unfold f64NumKey at hle ⊢
        cases hN : f64IsNaN b
        · simp only [hN, Bool.false_eq_true, ↓reduceIte] at hle ⊢
          cases hI : f64IsInf b
          · simp only [hI, Bool.false_eq_true, ↓reduceIte] at hle ⊢
            simp only [intNumKey, cmpNumKey, ne_eq, Int.compare_eq_gt] at hle ⊢
            by_cases hi0 : i < 0 <;> cases hs : f64Sign b <;>
              simp only [hi0, hs, ↓reduceIte, Bool.false_eq_true] at hle ⊢
            · have h1 : (0 : Int) ≤ (roundF64Mag i.natAbs : Int) * scale1074 :=
                Int.mul_nonneg (Int.natCast_nonneg _) (Int.le_of_lt hS)
              have h2 : (0 : Int) ≤ (f64Mag b : Int) := Int.natCast_nonneg _
              omega
            · have hnat : f64Mag b ≤ i.natAbs * scale1074Nat := by
                have hi' : i = -(i.natAbs : Int) := by omega
                rw [hi', Int.neg_mul, scale1074] at hle
                have hint : (f64Mag b : Int) ≤ ((i.natAbs * scale1074Nat : Nat) : Int) := by
                  rw [Int.natCast_mul]; omega
                exact Int.ofNat_le.mp hint
              have hres := Int.ofNat_le.mpr (f64Mag_le_roundF64Mag hnat)
              rw [Int.natCast_mul] at hres
              rw [scale1074]; omega
            · have hnat : i.natAbs * scale1074Nat ≤ f64Mag b := by
                have hi' : i = (i.natAbs : Int) := by omega
                rw [hi', scale1074] at hle
                have hint : ((i.natAbs * scale1074Nat : Nat) : Int) ≤ (f64Mag b : Int) := by
                  rw [Int.natCast_mul]; omega
                exact Int.ofNat_le.mp hint
              have hres := Int.ofNat_le.mpr (roundF64Mag_le_f64Mag hnat)
              rw [Int.natCast_mul] at hres
              rw [scale1074]; omega
            · have h2 : (0 : Int) ≤ (f64Mag b : Int) := Int.natCast_nonneg _
              have h1 : (0 : Int) ≤ i * scale1074 := Int.mul_nonneg (by omega) (Int.le_of_lt hS)
              have hm0 : f64Mag b = 0 := by omega
              have hi0' : i = 0 := by
                apply Classical.byContradiction
                intro hne
                have : 1 * scale1074 ≤ i * scale1074 :=
                  Int.mul_le_mul_of_nonneg_right (by omega) (Int.le_of_lt hS)
                omega
              subst hi0'; simp [hm0, roundF64Mag]
          · simp only [hI, ↓reduceIte] at hle ⊢
            cases hs : f64Sign b <;> simp [hs, intNumKey, cmpNumKey] at hle ⊢
        · simp [cmpNumKey]
    | float a =>
      cases y with
      | int j =>
        simp only [NumValue64.Valid, inI64, Bool.and_eq_true, decide_eq_true_eq] at hy
        have hj_abs : j.natAbs ≤ 2 ^ 63 := by unfold I64Min I64Max at hy; omega
        simp only [NumValue64.toF64]
        rw [f64NumKey_intToF64 hj_abs]
        simp only [NumValue64.toNumKey] at hle
        unfold f64NumKey at hle ⊢
        cases hN : f64IsNaN a
        · simp only [hN, Bool.false_eq_true, ↓reduceIte] at hle ⊢
          cases hI : f64IsInf a
          · simp only [hI, Bool.false_eq_true, ↓reduceIte] at hle ⊢
            simp only [intNumKey, cmpNumKey, ne_eq, Int.compare_eq_gt] at hle ⊢
            by_cases hj0 : j < 0 <;> cases hs : f64Sign a <;>
              simp only [hj0, hs, ↓reduceIte, Bool.false_eq_true] at hle ⊢
            · have h2 : (0 : Int) ≤ (f64Mag a : Int) := Int.natCast_nonneg _
              have : j * scale1074 ≤ (-1) * scale1074 :=
                Int.mul_le_mul_of_nonneg_right (by omega) (Int.le_of_lt hS)
              omega
            · have hnat : j.natAbs * scale1074Nat ≤ f64Mag a := by
                have hj' : j = -(j.natAbs : Int) := by omega
                rw [hj', Int.neg_mul, scale1074] at hle
                have hint : ((j.natAbs * scale1074Nat : Nat) : Int) ≤ (f64Mag a : Int) := by
                  rw [Int.natCast_mul]; omega
                exact Int.ofNat_le.mp hint
              have hres := Int.ofNat_le.mpr (roundF64Mag_le_f64Mag hnat)
              rw [Int.natCast_mul] at hres
              rw [scale1074]; omega
            · have hnat : f64Mag a ≤ j.natAbs * scale1074Nat := by
                have hj' : j = (j.natAbs : Int) := by omega
                rw [hj', scale1074] at hle
                have hint : (f64Mag a : Int) ≤ ((j.natAbs * scale1074Nat : Nat) : Int) := by
                  rw [Int.natCast_mul]; omega
                exact Int.ofNat_le.mp hint
              have hres := Int.ofNat_le.mpr (f64Mag_le_roundF64Mag hnat)
              rw [Int.natCast_mul] at hres
              rw [scale1074]; omega
            · have h1 : (0 : Int) ≤ (roundF64Mag j.natAbs : Int) * scale1074 :=
                Int.mul_nonneg (Int.natCast_nonneg _) (Int.le_of_lt hS)
              have h2 : (0 : Int) ≤ (f64Mag a : Int) := Int.natCast_nonneg _
              omega
          · simp only [hI, ↓reduceIte] at hle ⊢
            cases hs : f64Sign a <;> simp [hs, intNumKey, cmpNumKey] at hle ⊢
        · simp [hN, intNumKey, cmpNumKey] at hle
      | float b =>
        exact hle
  unfold prefixKey64
  rw [← Nat.compare_ne_gt, IEEE.compare_encodeNumber64, ← cmpNumKey_f64NumKey]
  exact hspec

/-- Boundary keys for the exact interior `(-2^53, +2^53)` of `PrefixSortEncoder`. -/
def prefixKeyNeg2p53 : UInt64 := IEEE.encodeNumber64 0xC340000000000000
def prefixKeyPos2p53 : UInt64 := IEEE.encodeNumber64 0x4340000000000000

theorem prefixKeyNeg2p53_val : prefixKeyNeg2p53 = 0x3CBFFFFFFFFFFFFF := by decide
theorem prefixKeyPos2p53_val : prefixKeyPos2p53 = 0xC340000000000000 := by decide

private theorem int_in_exact_range_of_prefixKey {i : Int} (hi : inI64 i = true)
    (hlo : prefixKeyNeg2p53.toNat < (prefixKey64 (.int i)).toNat)
    (hhi : (prefixKey64 (.int i)).toNat < prefixKeyPos2p53.toNat) :
    -2 ^ 53 ≤ i ∧ i ≤ 2 ^ 53 := by
  have hneg_k : prefixKeyNeg2p53 = prefixKey64 (.int (-2 ^ 53)) := by decide
  have hpos_k : prefixKeyPos2p53 = prefixKey64 (.int (2 ^ 53)) := by decide
  have hneg_v : (NumValue64.int (-2 ^ 53)).Valid := show inI64 (-2 ^ 53) = true by decide
  have hpos_v : (NumValue64.int (2 ^ 53)).Valid := show inI64 (2 ^ 53) = true by decide
  have hS : (0 : Int) < scale1074 := scale1074_pos
  constructor
  · apply Classical.byContradiction
    intro hlt
    have hle : cmpNumKey (NumValue64.int i).toNumKey (NumValue64.int (-2 ^ 53)).toNumKey ≠ .gt := by
      simp only [NumValue64.toNumKey, intNumKey, cmpNumKey, ne_eq, Int.compare_eq_gt]
      have := Int.mul_le_mul_of_nonneg_right (show i ≤ -2 ^ 53 by omega) (Int.le_of_lt hS)
      omega
    have hmono := @prefixKey64_monotone (.int i) (.int (-2 ^ 53)) hi hneg_v hle
    rw [← hneg_k] at hmono
    omega
  · apply Classical.byContradiction
    intro hgt
    have hle : cmpNumKey (NumValue64.int (2 ^ 53)).toNumKey (NumValue64.int i).toNumKey ≠ .gt := by
      simp only [NumValue64.toNumKey, intNumKey, cmpNumKey, ne_eq, Int.compare_eq_gt]
      have := Int.mul_le_mul_of_nonneg_right (show 2 ^ 53 ≤ i by omega) (Int.le_of_lt hS)
      omega
    have hmono := @prefixKey64_monotone (.int (2 ^ 53)) (.int i) hpos_v hi hle
    rw [← hpos_k] at hmono
    omega

/-- **Guarded prefix-sort exactness `(H2)` for `Int64 / Float64`**:
whenever two valid numeric values produce the SAME `prefixKey64` strictly inside
`(prefixKeyNeg2p53, prefixKeyPos2p53)` (`(-2^53, +2^53)`), they are mathematically EQUAL!
Outside that range (at or beyond `±2^53`, `±∞`, `NaN`), `PrefixSortEncoder` falls through to
exact `compare_records`. -/
theorem prefixKey64_exact_interior {x y : NumValue64} (hx : x.Valid) (hy : y.Valid)
    (heq : prefixKey64 x = prefixKey64 y)
    (hlo : prefixKeyNeg2p53.toNat < (prefixKey64 x).toNat)
    (hhi : (prefixKey64 x).toNat < prefixKeyPos2p53.toNat) :
    cmpNumKey x.toNumKey y.toNumKey = .eq := by
  have hspec : IEEE.specCmp64 x.toF64 y.toF64 = .eq := by
    rw [← IEEE.compare_encodeNumber64]
    exact Nat.compare_eq_eq.mpr (congrArg UInt64.toNat heq)
  rw [← cmpNumKey_f64NumKey] at hspec
  have hkx : f64NumKey x.toF64 = x.toNumKey := by
    cases x with
    | float _ => rfl
    | int i => exact intToF64_exact (int_in_exact_range_of_prefixKey hx hlo hhi)
  have hky : f64NumKey y.toF64 = y.toNumKey := by
    cases y with
    | float _ => rfl
    | int j =>
      rw [heq] at hlo hhi
      exact intToF64_exact (int_in_exact_range_of_prefixKey hy hlo hhi)
  rw [← hkx, ← hky]
  exact hspec

end Logq
