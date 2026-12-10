/-!
# logq bitmaps, selection vectors and bitmap kernels

This module is a Lean model of three Rust files in logq. It proves that the model
meets a bit-list specification.

* `src/simd/bitmap.rs`: `Bitmap { words: Vec<u64> }` with `all_set`, `all_unset`,
  `is_set`, `set`, `unset`, `and`, `and_inplace`, `or`, `not`, `count_ones`, `any`,
  `unpack_to_bytes` and `pack_from_bytes`.
* `src/simd/selection.rs`: `SelectionVector::{All, Bitmap}` with `any_active`,
  `count_active`, `to_bitmap` and `is_active`.
* `src/simd/kernels.rs`: the `filter_*_i64` and `filter_*_f64` byte kernels,
  `filter_ge_i64_to_bitmap`, `filter_eq_i64_to_bitmap`, `sum_i64_selected` and
  `count_selected`.

## How the model follows the Rust

A word is a `UInt64` and a bitmap holds a `List UInt64`. Each Rust function uses the
same word operations as the Rust: `&&&`, `|||`, `~~~`, `<<<` and `>>>`, the tail mask
`(1 <<< r) - 1` with `r = len % 64`, and `BitVec.cpop` for `u64::count_ones`. A
`&mut self` method becomes a function that returns the updated value. A Rust loop
becomes a `List.foldl` over `List.range`. The `i32` data are `Int` values. The `f32`
kernels are generic in the comparison, and are also instantiated at Lean's `Float32`.

The model handles out-of-range indices differently from Rust. Rust panics on an
out-of-range index. The model reads a missing word as `0` (`List.getD`) and ignores
an out-of-range write (`List.modify` and `List.set`). Every theorem below only uses
in-range indices, where the model and the Rust agree.

## Specification

* `Bitmap.denote bm n : List Bool` is the bitmap read at length `n`. It has length
  `n`, and entry `i` is bit `i % 64` of word `i / 64` (`Bitmap.get`).
* `Bitmap.WF n bm` is the invariant that the Rust code relies on but never states:
  `words.length = (n + 63) / 64`, and every bit at an index `≥ n` (the padding of the
  last word) is `0`.
* `SelectionVector.All` denotes `List.replicate total true`.

## Headline theorems

* Bitmap constructors: `allSet_spec`, `allUnset_spec`, plus `allSet_zero` and
  `allSet_mul64` for lengths `0` and `64 * k`.
* Single-bit operations: `isSet_spec`, `set_spec`, `unset_spec`.
* Word-wise operations: `and_spec`, `or_spec`, `andInplace_spec`, `not_spec`.
  `get_not` gives the exact behaviour of `not` for any word count, and
  `not_oversized` covers the case of too many words.
* Counting: `countOnes_spec` and `any_spec`. Both need `WF`.
* Byte masks: `unpackToBytes_spec`, `packFromBytes_spec`, `packFromBytes_lowbit_spec`
  (what release builds do with bytes outside `{0, 1}`), `pack_unpack`, `unpack_pack`.
* Selection vectors: `SelectionVector.anyActive_spec`, `countActive_spec`,
  `toBitmap_spec`, `isActive_spec`.
* Kernels: `filterBytes_spec`, `filterI32_spec`, `filterCmpF32_spec`,
  `filterGeI32ToBitmap_spec`, `filterEqI32ToBitmap_spec`, `sumI32Selected_spec`,
  `sumI32Selected_no_overflow` (the `i64` accumulator cannot overflow for up to `2^32`
  rows) and `countSelected_spec`.

## Behaviour outside the contract

These cases are proved or checked at the end of the file.

* `not(len)` masks the *last stored word*. If `words.len()` is larger than
  `len.div_ceil(64)`, the padding bits in the earlier words are complemented instead
  of cleared. For example, `all_unset(192).not(65)` has `count_ones() = 129`
  instead of 65.
* `count_ones` and `any` ignore the length, so they over-report on bitmaps that are not
  `WF`. `sum_i32_selected` reads only the first `data.len()` bits, so on such bitmaps it
  can disagree with `count_selected`.
* `pack_from_bytes` keeps only the low bit of each byte; its `debug_assert` is the only
  guard.
* `and` and `or` truncate to the shorter operand. `and_inplace` keeps the extra words of
  `self`. A `debug_assert_eq!` is the only guard.
-/

namespace Logq.Bitmap

/-! ## Model of `src/simd/bitmap.rs` -/

/-- Rust `simd::bitmap::Bitmap { words: Vec<u64> }`. -/
structure Bitmap where
  words : List UInt64
deriving DecidableEq, Repr

/-- Rust `u64::MAX`. -/
def u64Max : UInt64 := 0xFFFFFFFFFFFFFFFF

/-- Rust `len.div_ceil(64)`: the number of words for `len` bits. -/
def numWords (len : Nat) : Nat := (len + 63) / 64

/-- Rust `u64::count_ones` (population count), as Lean core's `BitVec.cpop`. -/
def popcount (w : UInt64) : Nat := w.toBitVec.cpop.toNat

/-- Rust `b as u8` for `b : bool`. -/
def boolToU8 (b : Bool) : UInt8 := if b then 1 else 0

namespace Bitmap

/-- Rust `Bitmap::all_set(len)`:
`words = vec![u64::MAX; num_words]; if remainder > 0 { words[num_words - 1] = (1 << remainder) - 1 }`. -/
def allSet (len : Nat) : Bitmap :=
  let num_words := numWords len
  let words := List.replicate num_words u64Max
  let remainder := len % 64
  if remainder > 0 then
    ⟨words.set (num_words - 1) (((1 : UInt64) <<< remainder.toUInt64) - 1)⟩
  else
    ⟨words⟩

/-- Rust `Bitmap::all_unset(len)`: `vec![0u64; len.div_ceil(64)]`. -/
def allUnset (len : Nat) : Bitmap :=
  ⟨List.replicate (numWords len) 0⟩

/-- Rust `Bitmap::is_set(&self, idx)`: `(self.words[idx / 64] >> (idx % 64)) & 1 == 1`. -/
def isSet (bm : Bitmap) (idx : Nat) : Bool :=
  let word := idx / 64
  let bit := idx % 64
  ((bm.words.getD word 0) >>> bit.toUInt64) &&& 1 == 1

/-- Rust `Bitmap::set(&mut self, idx)`: `self.words[idx / 64] |= 1u64 << (idx % 64)`. -/
def set (bm : Bitmap) (idx : Nat) : Bitmap :=
  let word := idx / 64
  let bit := idx % 64
  ⟨bm.words.modify word (· ||| ((1 : UInt64) <<< bit.toUInt64))⟩

/-- Rust `Bitmap::unset(&mut self, idx)`: `self.words[idx / 64] &= !(1u64 << (idx % 64))`. -/
def unset (bm : Bitmap) (idx : Nat) : Bitmap :=
  let word := idx / 64
  let bit := idx % 64
  ⟨bm.words.modify word (· &&& ~~~((1 : UInt64) <<< bit.toUInt64))⟩

/-- Rust `Bitmap::and(&self, other)`: `zip(..).map(|(a, b)| a & b).collect()`. -/
protected def and (self other : Bitmap) : Bitmap :=
  ⟨List.zipWith (· &&& ·) self.words other.words⟩

/-- The loop of Rust `Bitmap::and_inplace`:
`for (a, b) in self.words.iter_mut().zip(other.words.iter()) { *a &= *b; }`.
Words of `self` past the end of `other` are left unchanged. -/
def andInplaceLoop : List UInt64 → List UInt64 → List UInt64
  | a :: as, b :: bs => (a &&& b) :: andInplaceLoop as bs
  | as, [] => as
  | [], _ :: _ => []

/-- Rust `Bitmap::and_inplace(&mut self, other)`. -/
def andInplace (self other : Bitmap) : Bitmap :=
  ⟨andInplaceLoop self.words other.words⟩

/-- Rust `Bitmap::or(&self, other)`: `zip(..).map(|(a, b)| a | b).collect()`. -/
protected def or (self other : Bitmap) : Bitmap :=
  ⟨List.zipWith (· ||| ·) self.words other.words⟩

/-- Rust `Bitmap::not(&self, len)`: complement every word, then, if
`remainder > 0 && num_words > 0`, apply `&= (1 << remainder) - 1` to the *last stored*
word (`num_words = self.words.len()`). -/
protected def not (bm : Bitmap) (len : Nat) : Bitmap :=
  let num_words := bm.words.length
  let words := bm.words.map (~~~ ·)
  let remainder := len % 64
  if remainder > 0 ∧ num_words > 0 then
    ⟨words.modify (num_words - 1) (· &&& (((1 : UInt64) <<< remainder.toUInt64) - 1))⟩
  else
    ⟨words⟩

/-- Rust `Bitmap::count_ones(&self)`: `self.words.iter().map(|w| w.count_ones() as usize).sum()`. -/
def countOnes (bm : Bitmap) : Nat := (bm.words.map popcount).sum

/-- Rust `Bitmap::any(&self)`: `self.words.iter().any(|&w| w != 0)`. -/
def any (bm : Bitmap) : Bool := bm.words.any (· != 0)

/-- Rust `Bitmap::unpack_to_bytes(&self, len)`:
`mask[i] = ((self.words[i / 64] >> (i % 64)) & 1) as u8` for `i < len`. -/
def unpackToBytes (bm : Bitmap) (len : Nat) : List UInt8 :=
  (List.range len).map fun i => (((bm.words.getD (i / 64) 0) >>> (i % 64).toUInt64) &&& 1).toUInt8

/-- One iteration of the loop of Rust `Bitmap::pack_from_bytes`:
`words[i / 64] |= (byte as u64 & 1) << (i % 64)`. -/
def packStep (mask : List UInt8) (words : List UInt64) (i : Nat) : List UInt64 :=
  words.modify (i / 64) (· ||| (((mask.getD i 0).toUInt64 &&& 1) <<< (i % 64).toUInt64))

/-- Rust `Bitmap::pack_from_bytes(mask)`: start from `vec![0u64; mask.len().div_ceil(64)]`
and run `packStep` for each `i < mask.len()`. -/
def packFromBytes (mask : List UInt8) : Bitmap :=
  let num_words := numWords mask.length
  ⟨(List.range mask.length).foldl (packStep mask) (List.replicate num_words 0)⟩

end Bitmap

/-! ## Model of `src/simd/selection.rs` -/

/-- Rust `simd::selection::SelectionVector`. -/
inductive SelectionVector where
  | all
  | bitmap (bm : Bitmap)

namespace SelectionVector

/-- Rust `SelectionVector::any_active(&self, total)`. -/
def anyActive (sv : SelectionVector) (total : Nat) : Bool :=
  match sv with
  | .all => decide (total > 0)
  | .bitmap bm => bm.any

/-- Rust `SelectionVector::count_active(&self, total)`. -/
def countActive (sv : SelectionVector) (total : Nat) : Nat :=
  match sv with
  | .all => total
  | .bitmap bm => bm.countOnes

/-- Rust `SelectionVector::to_bitmap(&self, total)`. -/
def toBitmap (sv : SelectionVector) (total : Nat) : Bitmap :=
  match sv with
  | .all => Bitmap.allSet total
  | .bitmap bm => bm

/-- Rust `SelectionVector::is_active(&self, idx, total)`. In Rust, `total` is used only in
a `debug_assert!`. -/
def isActive (sv : SelectionVector) (idx _total : Nat) : Bool :=
  match sv with
  | .all => true
  | .bitmap bm => bm.isSet idx

end SelectionVector

/-! ## Model of `src/simd/kernels.rs` -/

/-- The loop shared by the Rust byte filter kernels
`for i in 0..data.len() { result[i] = p(data[i]) as u8; }`, returning the final buffer.
Rust panics if `result.len() < data.len()`. -/
def filterBytes {α : Type} [Inhabited α] (p : α → Bool) (data : List α) (result : List UInt8) :
    List UInt8 :=
  (List.range data.length).foldl
    (fun result i => result.set i (boolToU8 (p (data.getD i default)))) result

/-- Rust `kernels::filter_ge_i64(data, threshold, result)`. -/
def filterGeI64 (data : List Int) (threshold : Int) (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => decide (x ≥ threshold)) data result

/-- Rust `kernels::filter_eq_i64(data, value, result)`. -/
def filterEqI64 (data : List Int) (value : Int) (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => decide (x = value)) data result

/-- Rust `kernels::filter_gt_i64(data, threshold, result)`. -/
def filterGtI64 (data : List Int) (threshold : Int) (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => decide (x > threshold)) data result

/-- Rust `kernels::filter_le_i64(data, threshold, result)`. -/
def filterLeI64 (data : List Int) (threshold : Int) (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => decide (x ≤ threshold)) data result

/-- Rust `kernels::filter_lt_i64(data, threshold, result)`. -/
def filterLtI64 (data : List Int) (threshold : Int) (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => decide (x < threshold)) data result

/-- Rust `kernels::filter_ne_i64(data, value, result)`. -/
def filterNeI64 (data : List Int) (value : Int) (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => decide (x ≠ value)) data result

/-- The Rust `kernels::filter_{ge,eq,gt,lt,le,ne}_f64` kernels, generic in the float type
and the comparison `cmp` (`>=`, `==`, `>`, `<`, `<=`, `!=` on `f64`). -/
def filterCmpF64 {F : Type} [Inhabited F] (cmp : F → F → Bool) (data : List F) (rhs : F)
    (result : List UInt8) : List UInt8 :=
  filterBytes (fun x => cmp x rhs) data result

/-- Rust `kernels::filter_ge_f64`. Lean's `Float` comparisons follow IEEE 754 and cannot be
unfolded in proofs, so only the generic `filterCmpF64_spec` applies. -/
def filterGeF64 (data : List Float) (threshold : Float) (result : List UInt8) : List UInt8 :=
  filterCmpF64 (fun x y => decide (x ≥ y)) data threshold result

/-- Rust `kernels::filter_eq_f64`. -/
def filterEqF64 (data : List Float) (value : Float) (result : List UInt8) : List UInt8 :=
  filterCmpF64 (fun x y => x == y) data value result

/-- Rust `kernels::filter_gt_f64`. -/
def filterGtF64 (data : List Float) (threshold : Float) (result : List UInt8) : List UInt8 :=
  filterCmpF64 (fun x y => decide (x > y)) data threshold result

/-- Rust `kernels::filter_lt_f64`. -/
def filterLtF64 (data : List Float) (threshold : Float) (result : List UInt8) : List UInt8 :=
  filterCmpF64 (fun x y => decide (x < y)) data threshold result

/-- Rust `kernels::filter_le_f64`. -/
def filterLeF64 (data : List Float) (threshold : Float) (result : List UInt8) : List UInt8 :=
  filterCmpF64 (fun x y => decide (x ≤ y)) data threshold result

/-- Rust `kernels::filter_ne_f64`. -/
def filterNeF64 (data : List Float) (value : Float) (result : List UInt8) : List UInt8 :=
  filterCmpF64 (fun x y => x != y) data value result

/-- Rust `kernels::filter_ge_i64_to_bitmap(data, threshold)`. -/
def filterGeI64ToBitmap (data : List Int) (threshold : Int) : Bitmap :=
  let bytes := List.replicate data.length (0 : UInt8)
  let bytes := filterGeI64 data threshold bytes
  Bitmap.packFromBytes bytes

/-- Rust `kernels::filter_eq_i64_to_bitmap(data, value)`. -/
def filterEqI64ToBitmap (data : List Int) (value : Int) : Bitmap :=
  let bytes := List.replicate data.length (0 : UInt8)
  let bytes := filterEqI64 data value bytes
  Bitmap.packFromBytes bytes

/-- Rust `kernels::sum_i64_selected(data, selection)`:
`mask = selection.unpack_to_bytes(data.len())`, then
`total += (data[i] as i128) * (mask[i] as i128)` for each `i`. The accumulator is modelled
in `Int`. `sumI64Selected_no_overflow` shows when this matches Rust's `i128`. -/
def sumI64Selected (data : List Int) (selection : Bitmap) : Int :=
  let mask := selection.unpackToBytes data.length
  (List.range data.length).foldl
    (fun total i => total + data.getD i 0 * ((mask.getD i 0).toNat : Int)) 0

/-- Rust `kernels::count_selected(selection)`: `selection.count_ones()`. -/
def countSelected (selection : Bitmap) : Nat := selection.countOnes

/-! ## Specification -/

/-- Bit `b` of a word, i.e. `testBit` of its value (`false` for `b ≥ 64`). This is the
reading of a word, not a Rust function. -/
def wbit (w : UInt64) (b : Nat) : Bool := w.toNat.testBit b

namespace Bitmap

/-- Bit `i` of a bitmap: bit `i % 64` of word `i / 64`. A word that does not exist reads
as `0`. -/
def get (bm : Bitmap) (i : Nat) : Bool := wbit (bm.words.getD (i / 64) 0) (i % 64)

/-- The denotation at length `n`: the list `[get 0, …, get (n-1)]`. -/
def denote (bm : Bitmap) (n : Nat) : List Bool := (List.range n).map bm.get

/-- Well-formedness at logical length `n`. The bitmap has exactly `(n + 63) / 64` words,
and every padding bit (index `≥ n` within the stored words) is `0`. -/
structure WF (n : Nat) (bm : Bitmap) : Prop where
  length_eq : bm.words.length = numWords n
  pad_zero : ∀ i, n ≤ i → i < 64 * bm.words.length → bm.get i = false

end Bitmap

namespace SelectionVector

/-- Denotation: `All` selects every one of the `total` rows. -/
def denote (sv : SelectionVector) (total : Nat) : List Bool :=
  match sv with
  | .all => List.replicate total true
  | .bitmap bm => bm.denote total

/-- Well-formedness: a `Bitmap` selection must be a well-formed bitmap of length `total`. -/
def WF (total : Nat) (sv : SelectionVector) : Prop :=
  match sv with
  | .all => True
  | .bitmap bm => bm.WF total

end SelectionVector

/-! ## Word lemmas -/

theorem wbit_eq_getLsbD (w : UInt64) (b : Nat) : wbit w b = w.toBitVec.getLsbD b := rfl

@[simp] theorem wbit_and (a b : UInt64) (i : Nat) : wbit (a &&& b) i = (wbit a i && wbit b i) := by
  simp [wbit, UInt64.toNat_and, Nat.testBit_and]

@[simp] theorem wbit_or (a b : UInt64) (i : Nat) : wbit (a ||| b) i = (wbit a i || wbit b i) := by
  simp [wbit, UInt64.toNat_or, Nat.testBit_or]

@[simp] theorem wbit_not (a : UInt64) (i : Nat) :
    wbit (~~~a) i = (decide (i < 64) && !wbit a i) := by
  simp only [wbit_eq_getLsbD, UInt64.toBitVec_not, BitVec.getLsbD_not]

@[simp] theorem wbit_zero (i : Nat) : wbit 0 i = false := by
  simp [wbit]

theorem wbit_ge (a : UInt64) {i : Nat} (h : 64 ≤ i) : wbit a i = false := by
  rw [wbit_eq_getLsbD]; exact BitVec.getLsbD_of_ge _ _ h

@[simp] theorem wbit_u64Max (i : Nat) : wbit u64Max i = decide (i < 64) := by
  have : u64Max.toNat = 2 ^ 64 - 1 := rfl
  simp only [wbit, this, Nat.testBit_two_pow_sub_one]

@[simp] theorem wbit_one (i : Nat) : wbit 1 i = decide (i = 0) := by
  have h : (1 : UInt64).toNat = 2 ^ 0 := rfl
  simp only [wbit, h, Nat.testBit_two_pow]
  simp [eq_comm]

theorem toNat_toUInt64_of_lt {r : Nat} (h : r < 64) : r.toUInt64.toNat = r := by
  simp only [Nat.toUInt64_eq, UInt64.toNat_ofNat']
  omega

theorem wbit_shiftLeft (a : UInt64) {r : Nat} (hr : r < 64) (i : Nat) :
    wbit (a <<< r.toUInt64) i = (decide (i < 64) && decide (r ≤ i) && wbit a (i - r)) := by
  simp only [wbit, UInt64.toNat_shiftLeft, toNat_toUInt64_of_lt hr, Nat.mod_eq_of_lt hr,
    Nat.testBit_mod_two_pow, Nat.testBit_shiftLeft]
  simp [Bool.and_assoc]

theorem wbit_shiftRight (a : UInt64) {r : Nat} (hr : r < 64) (i : Nat) :
    wbit (a >>> r.toUInt64) i = wbit a (r + i) := by
  simp only [wbit, UInt64.toNat_shiftRight, toNat_toUInt64_of_lt hr, Nat.mod_eq_of_lt hr,
    Nat.testBit_shiftRight]

theorem wbit_one_shiftLeft {r : Nat} (hr : r < 64) (i : Nat) :
    wbit ((1 : UInt64) <<< r.toUInt64) i = decide (i = r) := by
  rw [wbit_shiftLeft _ hr, wbit_one]
  by_cases h : i = r
  · subst h; simp [hr]
  · simp only [h, decide_false]
    by_cases h2 : r ≤ i
    · have : i - r ≠ 0 := by omega
      simp [this]
    · simp [h2]

/-- The Rust tail mask `(1u64 << r) - 1` has exactly the bits `< r` set (`r < 64`). -/
theorem wbit_mask {r : Nat} (hr : r < 64) (i : Nat) :
    wbit (((1 : UInt64) <<< r.toUInt64) - 1) i = decide (i < r) := by
  have h1 : ((1 : UInt64) <<< r.toUInt64).toNat = 2 ^ r := by
    rw [UInt64.toNat_shiftLeft, toNat_toUInt64_of_lt hr, Nat.mod_eq_of_lt hr, UInt64.toNat_one,
      Nat.one_shiftLeft]
    exact Nat.mod_eq_of_lt (Nat.pow_lt_pow_right (by decide) hr)
  have hle : (1 : UInt64) ≤ (1 : UInt64) <<< r.toUInt64 := by
    rw [UInt64.le_iff_toNat_le, h1, UInt64.toNat_one]; exact Nat.one_le_two_pow
  simp only [wbit, UInt64.toNat_sub_of_le _ _ hle, h1, UInt64.toNat_one,
    Nat.testBit_two_pow_sub_one]

theorem word_ext {a b : UInt64} (h : ∀ i, i < 64 → wbit a i = wbit b i) : a = b := by
  apply UInt64.toNat.inj
  apply Nat.eq_of_testBit_eq
  intro i
  by_cases hi : i < 64
  · exact h i hi
  · have ha := wbit_ge a (Nat.le_of_not_lt hi)
    have hb := wbit_ge b (Nat.le_of_not_lt hi)
    simp only [wbit] at ha hb
    rw [ha, hb]

theorem ne_zero_iff_exists_wbit {a : UInt64} : a ≠ 0 ↔ ∃ i, i < 64 ∧ wbit a i = true := by
  constructor
  · intro h
    apply Classical.byContradiction
    intro hne
    apply h
    apply word_ext
    intro i hi
    simp only [wbit_zero]
    cases hb : wbit a i
    · rfl
    · exact absurd ⟨i, hi, hb⟩ hne
  · rintro ⟨i, _, hi⟩ rfl
    simp at hi

theorem and_one_beq_one (x : UInt64) : (x &&& 1 == 1) = wbit x 0 := by
  rw [Bool.eq_iff_iff, beq_iff_eq, ← UInt64.toNat_inj, UInt64.toNat_and, UInt64.toNat_one,
    Nat.and_one_is_mod, wbit, Nat.testBit_zero]
  simp

/-- `u64::count_ones` counts the set bits among the 64 bit positions. -/
theorem popcount_eq (w : UInt64) : popcount w = ((List.range 64).map (wbit w)).count true := by
  unfold popcount
  rw [BitVec.toNat_cpop]
  suffices h : ∀ m, w.toBitVec.cpopNatRec m 0 = ((List.range m).map (wbit w)).count true from h 64
  intro m
  induction m with
  | zero => rfl
  | succ m ih =>
    rw [BitVec.cpopNatRec_succ, BitVec.cpopNatRec_add, ih, List.range_succ, List.map_append,
      List.count_append]
    congr 1
    simp only [List.map_cons, List.map_nil, wbit_eq_getLsbD]
    cases w.toBitVec.getLsbD m <;> rfl

theorem any_word (w : UInt64) : (w != 0) = ((List.range 64).map (wbit w)).any id := by
  rw [Bool.eq_iff_iff, bne_iff_ne, ne_zero_iff_exists_wbit, List.any_eq_true]
  simp [List.mem_map, List.mem_range]

theorem unpack_byte (w : UInt64) {b : Nat} (hb : b < 64) :
    ((w >>> b.toUInt64) &&& 1).toUInt8 = boolToU8 (wbit w b) := by
  have key : ∀ x : UInt64, (x &&& 1).toUInt8 = boolToU8 (wbit x 0) := by
    intro x
    rw [← UInt8.toNat_inj, UInt64.toNat_toUInt8, UInt64.toNat_and, UInt64.toNat_one,
      Nat.and_one_is_mod]
    simp only [boolToU8, wbit, Nat.testBit_zero]
    rcases Nat.mod_two_eq_zero_or_one x.toNat with h | h <;> simp [h]
  rw [key, wbit_shiftRight _ hb, Nat.add_zero]

theorem wbit_packBit (byte : UInt8) {r : Nat} (hr : r < 64) (j : Nat) :
    wbit ((byte.toUInt64 &&& 1) <<< r.toUInt64) j = (decide (j = r) && byte.toNat.testBit 0) := by
  rw [wbit_shiftLeft _ hr, wbit_and, wbit_one]
  simp only [wbit, UInt8.toNat_toUInt64]
  by_cases h : j = r
  · subst h; simp [hr]
  · by_cases h2 : r ≤ j
    · have : j - r ≠ 0 := by omega
      simp [h, this]
    · simp [h, h2]

/-! ## List lemmas -/

theorem getD_of_length_le {α : Type} {l : List α} {k : Nat} {d : α} (h : l.length ≤ k) :
    l.getD k d = d := by
  simp [List.getD_eq_getElem?_getD, List.getElem?_eq_none h]

theorem getD_of_lt {α : Type} {l : List α} {k : Nat} {d : α} (h : k < l.length) :
    l.getD k d = l[k] := by
  simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h]

theorem getD_replicate {α : Type} (n k : Nat) (v d : α) :
    (List.replicate n v).getD k d = if k < n then v else d := by
  simp only [List.getD_eq_getElem?_getD, List.getElem?_replicate]
  split <;> rfl

theorem getD_set {α : Type} (l : List α) (j k : Nat) (v d : α) :
    (l.set j v).getD k d = if k = j ∧ j < l.length then v else l.getD k d := by
  simp only [List.getD_eq_getElem?_getD, List.getElem?_set]
  by_cases hkj : k = j
  · subst hkj
    by_cases hk : k < l.length
    · simp [hk]
    · simp [hk]
  · simp [hkj, Ne.symm hkj]

theorem getD_modify {α : Type} (l : List α) (j k : Nat) (f : α → α) (d : α) :
    (l.modify j f).getD k d = if k = j ∧ j < l.length then f (l.getD k d) else l.getD k d := by
  by_cases hk : k < l.length
  · have hk' : k < (l.modify j f).length := by simpa using hk
    rw [getD_of_lt hk', getD_of_lt hk, List.getElem_modify]
    by_cases hkj : k = j
    · subst hkj; simp [hk]
    · simp [hkj, Ne.symm hkj]
  · have hk' : (l.modify j f).length ≤ k := by simp; omega
    rw [getD_of_length_le hk', getD_of_length_le (Nat.le_of_not_lt hk)]
    split
    · omega
    · rfl

theorem getD_zipWith {α : Type} (f : α → α → α) (as bs : List α) (k : Nat) (d : α)
    (hlen : as.length = bs.length) (hf : f d d = d) :
    (List.zipWith f as bs).getD k d = f (as.getD k d) (bs.getD k d) := by
  by_cases hk : k < as.length
  · have hk' : k < (List.zipWith f as bs).length := by simp; omega
    rw [getD_of_lt hk', getD_of_lt hk, getD_of_lt (hlen ▸ hk), List.getElem_zipWith]
  · have hk' : (List.zipWith f as bs).length ≤ k := by simp; omega
    rw [getD_of_length_le hk', getD_of_length_le (Nat.le_of_not_lt hk),
      getD_of_length_le (by omega), hf]

theorem getD_map {α : Type} (f : α → α) (l : List α) (k : Nat) (d : α) :
    (l.map f).getD k d = if k < l.length then f (l.getD k d) else d := by
  by_cases hk : k < l.length
  · have hk' : k < (l.map f).length := by simpa using hk
    rw [getD_of_lt hk', getD_of_lt hk, List.getElem_map]
    simp [hk]
  · have hk' : (l.map f).length ≤ k := by simp; omega
    rw [getD_of_length_le hk']
    simp [hk]

theorem map_range_const (n : Nat) (b : Bool) :
    (List.range n).map (fun _ => b) = List.replicate n b :=
  List.eq_replicate_iff.mpr ⟨by simp, by simp⟩

namespace Bitmap

/-! ## Denotation and well-formedness lemmas -/

theorem get_of_length_le (bm : Bitmap) {i : Nat} (h : 64 * bm.words.length ≤ i) :
    bm.get i = false := by
  simp only [get, getD_of_length_le (show bm.words.length ≤ i / 64 by omega), wbit_zero]

@[simp] theorem length_denote (bm : Bitmap) (n : Nat) : (bm.denote n).length = n := by
  simp [denote]

@[simp] theorem getElem_denote (bm : Bitmap) (n i : Nat) (h : i < (bm.denote n).length) :
    (bm.denote n)[i] = bm.get i := by
  simp [denote]

theorem denote_eq_iff (bm : Bitmap) (n : Nat) (l : List Bool) :
    bm.denote n = l ↔ l.length = n ∧ ∀ i (h : i < l.length), l[i] = bm.get i := by
  constructor
  · rintro rfl; simp
  · rintro ⟨hl, h⟩
    apply List.ext_getElem (by simp [hl])
    intro i h1 h2
    rw [h i h2, getElem_denote]

theorem denote_add (bm : Bitmap) (n k : Nat) :
    bm.denote (n + k) = bm.denote n ++ (List.range k).map (fun j => bm.get (n + j)) := by
  simp [denote, List.range_add, List.map_append, List.map_map, Function.comp_def]

theorem WF.get_ge {n : Nat} {bm : Bitmap} (h : WF n bm) {i : Nat} (hi : n ≤ i) :
    bm.get i = false := by
  by_cases hl : i < 64 * bm.words.length
  · exact h.pad_zero i hi hl
  · exact bm.get_of_length_le (Nat.le_of_not_lt hl)

theorem WF.of_get {n : Nat} {bm : Bitmap} (hlen : bm.words.length = numWords n)
    (h : ∀ i, n ≤ i → bm.get i = false) : WF n bm :=
  ⟨hlen, fun i hi _ => h i hi⟩

theorem WF.le_length {n : Nat} {bm : Bitmap} (h : WF n bm) : n ≤ 64 * bm.words.length := by
  rw [h.length_eq, numWords]; omega

theorem WF.div_lt {n : Nat} {bm : Bitmap} (h : WF n bm) {i : Nat} (hi : i < n) :
    i / 64 < bm.words.length := by
  rw [h.length_eq, numWords]; omega

/-- Two well-formed bitmaps of the same length with the same denotation are equal: the
denotation determines every word. -/
theorem WF.ext {n : Nat} {a b : Bitmap} (ha : WF n a) (hb : WF n b)
    (h : a.denote n = b.denote n) : a = b := by
  have hget : ∀ i, a.get i = b.get i := by
    intro i
    by_cases hi : i < n
    · have := congrArg (fun l => l[i]?) h
      simpa [denote, List.getElem?_map, List.getElem?_range hi] using this
    · rw [ha.get_ge (Nat.le_of_not_lt hi), hb.get_ge (Nat.le_of_not_lt hi)]
  have hlen : a.words.length = b.words.length := by rw [ha.length_eq, hb.length_eq]
  cases a with | mk as => cases b with | mk bs =>
  simp only [mk.injEq]
  apply List.ext_getElem hlen
  intro k hk1 hk2
  apply word_ext
  intro j hj
  have := hget (64 * k + j)
  simp only [get, show (64 * k + j) / 64 = k by omega, show (64 * k + j) % 64 = j by omega,
    getD_of_lt hk1, getD_of_lt hk2] at this
  exact this

theorem spec_of_get {n : Nat} {bm : Bitmap} {f : Nat → Bool}
    (hlen : bm.words.length = numWords n) (hget : ∀ i, bm.get i = (decide (i < n) && f i)) :
    WF n bm ∧ bm.denote n = (List.range n).map f := by
  refine ⟨WF.of_get hlen (fun i hi => ?_), ?_⟩
  · rw [hget]
    simp only [Bool.and_eq_false_imp, decide_eq_true_eq]
    intro h; omega
  · simp only [denote]
    apply List.map_congr_left
    intro i hi
    rw [hget]
    simp [List.mem_range.mp hi]

theorem get_cons_lt (w : UInt64) (ws : List UInt64) {i : Nat} (h : i < 64) :
    (Bitmap.mk (w :: ws)).get i = wbit w i := by
  simp [get, Nat.div_eq_of_lt h, Nat.mod_eq_of_lt h]

theorem get_cons_add (w : UInt64) (ws : List UInt64) (j : Nat) :
    (Bitmap.mk (w :: ws)).get (64 + j) = (Bitmap.mk ws).get j := by
  simp only [get, show (64 + j) / 64 = j / 64 + 1 by omega, show (64 + j) % 64 = j % 64 by omega,
    List.getD_cons_succ]

theorem denote_cons (w : UInt64) (ws : List UInt64) (m : Nat) :
    (Bitmap.mk (w :: ws)).denote (64 + m) =
      (List.range 64).map (wbit w) ++ (Bitmap.mk ws).denote m := by
  have h1 : (Bitmap.mk (w :: ws)).denote 64 = (List.range 64).map (wbit w) := by
    simp only [denote]
    apply List.map_congr_left
    intro i hi
    exact get_cons_lt w ws (List.mem_range.mp hi)
  have h2 : (List.range m).map (fun j => (Bitmap.mk (w :: ws)).get (64 + j)) =
      (Bitmap.mk ws).denote m := by
    simp only [denote, get_cons_add]
  rw [denote_add, h1, h2]

/-- With zero padding, reading all stored bits only appends `false`s. -/
theorem WF.denote_full {n : Nat} {bm : Bitmap} (h : WF n bm) :
    bm.denote (64 * bm.words.length) =
      bm.denote n ++ List.replicate (64 * bm.words.length - n) false := by
  have hle := h.le_length
  conv => lhs; rw [show 64 * bm.words.length = n + (64 * bm.words.length - n) by omega]
  rw [denote_add]
  congr 1
  apply List.eq_replicate_iff.mpr
  refine ⟨by simp, fun b hb => ?_⟩
  simp only [List.mem_map, List.mem_range] at hb
  obtain ⟨j, _, rfl⟩ := hb
  exact h.get_ge (by omega)

/-! ## Bit-level behaviour of each operation -/

theorem isSet_eq_get (bm : Bitmap) (i : Nat) : bm.isSet i = bm.get i := by
  simp only [isSet, get]
  rw [and_one_beq_one, wbit_shiftRight _ (Nat.mod_lt _ (by decide)), Nat.add_zero]

theorem length_allSet (n : Nat) : (allSet n).words.length = numWords n := by
  unfold allSet
  simp only []
  split <;> simp

theorem get_allSet (n i : Nat) : (allSet n).get i = decide (i < n) := by
  unfold allSet
  simp only [numWords]
  split
  · rename_i hr
    simp only [get, getD_set, List.length_replicate, getD_replicate]
    by_cases h1 : i / 64 = (n + 63) / 64 - 1 ∧ (n + 63) / 64 - 1 < (n + 63) / 64
    · rw [ite_eq_left h1, wbit_mask (Nat.mod_lt _ (by decide))]
      simp only [decide_eq_decide]
      omega
    · rw [ite_eq_right h1]
      by_cases h2 : i / 64 < (n + 63) / 64
      · rw [ite_eq_left h2, wbit_u64Max]
        simp only [decide_eq_decide]
        omega
      · rw [ite_eq_right h2, wbit_zero]
        simp only [false_eq_decide_iff]
        omega
  · rename_i hr
    simp only [get, getD_replicate]
    by_cases h2 : i / 64 < (n + 63) / 64
    · rw [ite_eq_left h2, wbit_u64Max]
      simp only [decide_eq_decide]
      omega
    · rw [ite_eq_right h2, wbit_zero]
      simp only [false_eq_decide_iff]
      omega

theorem get_allUnset (n i : Nat) : (allUnset n).get i = false := by
  simp only [allUnset, get, getD_replicate]
  split <;> simp

theorem get_set (bm : Bitmap) {idx : Nat} (h : idx / 64 < bm.words.length) (i : Nat) :
    (bm.set idx).get i = (bm.get i || decide (i = idx)) := by
  simp only [set, get, getD_modify]
  by_cases hw : i / 64 = idx / 64
  · rw [ite_eq_left ⟨hw, h⟩, wbit_or, wbit_one_shiftLeft (Nat.mod_lt _ (by decide))]
    congr 1
    simp only [decide_eq_decide]
    omega
  · rw [ite_eq_right (fun h' => hw h'.1)]
    have : i ≠ idx := fun h' => hw (h' ▸ rfl)
    simp [this]

theorem get_unset (bm : Bitmap) {idx : Nat} (h : idx / 64 < bm.words.length) (i : Nat) :
    (bm.unset idx).get i = (bm.get i && !decide (i = idx)) := by
  simp only [unset, get, getD_modify]
  by_cases hw : i / 64 = idx / 64
  · rw [ite_eq_left ⟨hw, h⟩, wbit_and, wbit_not, wbit_one_shiftLeft (Nat.mod_lt _ (by decide))]
    have h64 : i % 64 < 64 := Nat.mod_lt _ (by decide)
    have : (i % 64 = idx % 64) ↔ (i = idx) := by omega
    simp [h64, this]
  · rw [ite_eq_right (fun h' => hw h'.1)]
    have : i ≠ idx := fun h' => hw (h' ▸ rfl)
    simp [this]

theorem get_and (a b : Bitmap) (h : a.words.length = b.words.length) (i : Nat) :
    (a.and b).get i = (a.get i && b.get i) := by
  simp only [Bitmap.and, get]
  rw [getD_zipWith _ _ _ _ _ h (by decide), wbit_and]

theorem get_or (a b : Bitmap) (h : a.words.length = b.words.length) (i : Nat) :
    (a.or b).get i = (a.get i || b.get i) := by
  simp only [Bitmap.or, get]
  rw [getD_zipWith _ _ _ _ _ h (by decide), wbit_or]

theorem andInplaceLoop_eq (as bs : List UInt64) (h : as.length ≤ bs.length) :
    andInplaceLoop as bs = List.zipWith (· &&& ·) as bs := by
  induction as generalizing bs with
  | nil => cases bs <;> rfl
  | cons a as ih =>
    cases bs with
    | nil => simp at h
    | cons b bs => simp [andInplaceLoop, ih bs (by simpa using h)]

/-- The `and_inplace` loop for any lengths: the word-wise AND over the common prefix,
followed by the words of `self` that have no partner in `other`. -/
theorem andInplaceLoop_general (as bs : List UInt64) :
    andInplaceLoop as bs = List.zipWith (· &&& ·) as bs ++ as.drop bs.length := by
  induction as generalizing bs with
  | nil => cases bs <;> rfl
  | cons a as ih =>
    cases bs with
    | nil => rfl
    | cons b bs => simp [andInplaceLoop, ih bs]

theorem length_not (bm : Bitmap) (n : Nat) : (bm.not n).words.length = bm.words.length := by
  unfold Bitmap.not
  simp only []
  split <;> simp

/-- The exact behaviour of `not n` for *any* number of stored words `L`. Within the stored
words every bit is complemented. The one exception: when `n % 64 ≠ 0`, the positions
`≥ n % 64` of the last stored word (index `L - 1`) are cleared. Bits past the stored words
read as `0`. -/
theorem get_not (bm : Bitmap) (n i : Nat) :
    (bm.not n).get i =
      (decide (i < 64 * bm.words.length) && !bm.get i &&
        !(decide (n % 64 ≠ 0) && decide (i / 64 = bm.words.length - 1) &&
          decide (n % 64 ≤ i % 64))) := by
  have hb : i % 64 < 64 := Nat.mod_lt _ (by decide)
  have hr : n % 64 < 64 := Nat.mod_lt _ (by decide)
  unfold Bitmap.not
  simp only []
  split
  · rename_i hc
    obtain ⟨hr0, hL⟩ := hc
    simp only [get, getD_modify, List.length_map, getD_map]
    by_cases h1 : i / 64 = bm.words.length - 1
    · rw [ite_eq_left ⟨h1, by omega⟩, ite_eq_left (by omega), wbit_and, wbit_not, wbit_mask hr]
      have e1 : i < 64 * bm.words.length := by omega
      have e2 : n % 64 ≠ 0 := by omega
      rw [h1]
      cases wbit (bm.words.getD (bm.words.length - 1) 0) (i % 64) <;> simp [e1, e2, hb] <;>
        (rw [← decide_not]; simp only [decide_eq_decide]; omega)
    · rw [ite_eq_right (fun h => h1 h.1)]
      by_cases h2 : i / 64 < bm.words.length
      · have e1 : i < 64 * bm.words.length := by omega
        rw [ite_eq_left h2, wbit_not]
        simp [e1, h1, hb]
      · have e1 : ¬ i < 64 * bm.words.length := by omega
        rw [ite_eq_right h2, wbit_zero]
        simp [e1]
  · rename_i hc
    simp only [get, getD_map]
    by_cases h2 : i / 64 < bm.words.length
    · have e1 : i < 64 * bm.words.length := by omega
      rw [ite_eq_left h2, wbit_not]
      have : ¬ (n % 64 ≠ 0 ∧ i / 64 = bm.words.length - 1) := by omega
      by_cases e2 : n % 64 = 0
      · simp [e1, e2, hb]
      · have e3 : i / 64 ≠ bm.words.length - 1 := fun h => this ⟨e2, h⟩
        simp [e1, e3, hb]
    · have e1 : ¬ i < 64 * bm.words.length := by omega
      rw [ite_eq_right h2, wbit_zero]
      simp [e1]

theorem countOnes_full (ws : List UInt64) :
    (Bitmap.mk ws).countOnes = ((Bitmap.mk ws).denote (64 * ws.length)).count true := by
  induction ws with
  | nil => rfl
  | cons w ws ih =>
    rw [List.length_cons, show 64 * (ws.length + 1) = 64 + 64 * ws.length by omega, denote_cons,
      List.count_append, ← ih, ← popcount_eq]
    simp [countOnes]

theorem any_full (ws : List UInt64) :
    (Bitmap.mk ws).any = ((Bitmap.mk ws).denote (64 * ws.length)).any id := by
  induction ws with
  | nil => rfl
  | cons w ws ih =>
    rw [List.length_cons, show 64 * (ws.length + 1) = 64 + 64 * ws.length by omega, denote_cons,
      List.any_append, ← ih, ← any_word]
    simp [any]

theorem unpackToBytes_eq (bm : Bitmap) (n : Nat) :
    bm.unpackToBytes n = (bm.denote n).map boolToU8 := by
  simp only [unpackToBytes, denote, List.map_map]
  apply List.map_congr_left
  intro i _
  simp only [Function.comp, get]
  exact unpack_byte _ (Nat.mod_lt _ (by decide))

/-- Loop invariant of `pack_from_bytes`. After the iterations `i < k`, the word count is
unchanged, and bit `i` is the low bit of byte `i` for `i < k` and `0` otherwise. -/
theorem packFold_spec (mask : List UInt8) (k : Nat) (hk : k ≤ mask.length) :
    ((List.range k).foldl (packStep mask) (List.replicate (numWords mask.length) 0)).length =
        numWords mask.length ∧
      ∀ i, (Bitmap.mk ((List.range k).foldl (packStep mask)
          (List.replicate (numWords mask.length) 0))).get i =
        (decide (i < k) && (mask.getD i 0).toNat.testBit 0) := by
  induction k with
  | zero =>
    refine ⟨by simp, fun i => ?_⟩
    simp only [List.range_zero, List.foldl_nil, get, getD_replicate, ite_self, wbit_zero]
    simp
  | succ k ih =>
    obtain ⟨hlen, hget⟩ := ih (by omega)
    rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    generalize List.foldl (packStep mask) (List.replicate (numWords mask.length) 0)
      (List.range k) = ws at hlen hget
    have hw : k / 64 < ws.length := by rw [hlen, numWords]; omega
    refine ⟨by simp [packStep, hlen], fun i => ?_⟩
    have hi := hget i
    simp only [get] at hi
    simp only [packStep, get, getD_modify]
    by_cases hik : i / 64 = k / 64
    · rw [ite_eq_left ⟨hik, hw⟩, wbit_or, wbit_packBit _ (Nat.mod_lt _ (by decide)), hi]
      by_cases e : i = k
      · subst e; simp
      · have e1 : i % 64 ≠ k % 64 := by omega
        have e2 : (i < k + 1) ↔ (i < k) := by omega
        simp [e1, e2]
    · rw [ite_eq_right (fun h => hik h.1), hi]
      have e2 : (i < k + 1) ↔ (i < k) := by omega
      simp [e2]

theorem get_packFromBytes (mask : List UInt8) (i : Nat) :
    (packFromBytes mask).get i = (decide (i < mask.length) && (mask.getD i 0).toNat.testBit 0) :=
  (packFold_spec mask mask.length (Nat.le_refl _)).2 i

/-! ## Headline theorems: `Bitmap` -/

/-- `all_set(n)` is well formed at length `n` and reads as `n` ones. This covers every
`n`, including `0` and multiples of `64`, where no tail mask is applied. -/
theorem allSet_spec (n : Nat) :
    WF n (allSet n) ∧ (allSet n).denote n = List.replicate n true := by
  obtain ⟨h1, h2⟩ := spec_of_get (f := fun _ => true) (length_allSet n)
    (fun i => by rw [get_allSet]; simp)
  exact ⟨h1, h2.trans (map_range_const n true)⟩

/-- `all_set(0)` has no words. -/
theorem allSet_zero : (allSet 0).words = [] := rfl

/-- For a multiple of 64, `all_set` is all `u64::MAX` words, with no masked tail word. -/
theorem allSet_mul64 (k : Nat) : (allSet (64 * k)).words = List.replicate k u64Max := by
  unfold allSet
  have h1 : (64 * k) % 64 = 0 := by omega
  have h2 : numWords (64 * k) = k := by simp only [numWords]; omega
  simp [h1, h2]

/-- `all_unset(n)` is well formed at length `n` and reads as `n` zeros. -/
theorem allUnset_spec (n : Nat) :
    WF n (allUnset n) ∧ (allUnset n).denote n = List.replicate n false := by
  obtain ⟨h1, h2⟩ := spec_of_get (n := n) (bm := allUnset n) (f := fun _ => false)
    (by simp [allUnset]) (fun i => by rw [get_allUnset]; simp)
  exact ⟨h1, h2.trans (map_range_const n false)⟩

/-- `is_set(i)` returns entry `i` of the denotation for any `i < n`. No well-formedness is
needed. -/
theorem isSet_spec (bm : Bitmap) {n i : Nat} (h : i < n) :
    bm.isSet i = (bm.denote n)[i]'(by simpa using h) := by
  rw [getElem_denote, isSet_eq_get]

/-- `set(idx)` with `idx < n` keeps a bitmap well formed and sets entry `idx` to `true`. -/
theorem set_spec {n : Nat} {bm : Bitmap} (h : WF n bm) {idx : Nat} (hidx : idx < n) :
    WF n (bm.set idx) ∧ (bm.set idx).denote n = (bm.denote n).set idx true := by
  have hw := h.div_lt hidx
  have hlen : (bm.set idx).words.length = numWords n := by simp [set, h.length_eq]
  refine ⟨WF.of_get hlen (fun i hi => ?_), ?_⟩
  · rw [get_set bm hw, h.get_ge hi]
    simp; omega
  · rw [denote_eq_iff]
    refine ⟨by simp, fun i hi => ?_⟩
    rw [List.getElem_set, get_set bm hw]
    by_cases hii : idx = i
    · subst hii; simp
    · simp [hii, Ne.symm hii]

/-- `unset(idx)` with `idx < n` keeps a bitmap well formed and sets entry `idx` to
`false`. -/
theorem unset_spec {n : Nat} {bm : Bitmap} (h : WF n bm) {idx : Nat} (hidx : idx < n) :
    WF n (bm.unset idx) ∧ (bm.unset idx).denote n = (bm.denote n).set idx false := by
  have hw := h.div_lt hidx
  have hlen : (bm.unset idx).words.length = numWords n := by simp [unset, h.length_eq]
  refine ⟨WF.of_get hlen (fun i hi => ?_), ?_⟩
  · rw [get_unset bm hw, h.get_ge hi]
    simp
  · rw [denote_eq_iff]
    refine ⟨by simp, fun i hi => ?_⟩
    rw [List.getElem_set, get_unset bm hw]
    by_cases hii : idx = i
    · subst hii; simp
    · simp [hii, Ne.symm hii]

/-- `and` of two bitmaps that are well formed at the same length is well formed and
denotes the entry-wise `&&`. -/
theorem and_spec {n : Nat} {a b : Bitmap} (ha : WF n a) (hb : WF n b) :
    WF n (a.and b) ∧
      (a.and b).denote n = List.zipWith (· && ·) (a.denote n) (b.denote n) := by
  have hab : a.words.length = b.words.length := ha.length_eq.trans hb.length_eq.symm
  have hlen : (a.and b).words.length = numWords n := by
    simp [Bitmap.and, hab, hb.length_eq]
  refine ⟨WF.of_get hlen (fun i hi => ?_), ?_⟩
  · rw [get_and a b hab, ha.get_ge hi]; rfl
  · rw [denote_eq_iff]
    refine ⟨by simp, fun i hi => ?_⟩
    rw [List.getElem_zipWith, getElem_denote, getElem_denote, get_and a b hab]

/-- `or` of two bitmaps that are well formed at the same length is well formed and
denotes the entry-wise `||`. -/
theorem or_spec {n : Nat} {a b : Bitmap} (ha : WF n a) (hb : WF n b) :
    WF n (a.or b) ∧
      (a.or b).denote n = List.zipWith (· || ·) (a.denote n) (b.denote n) := by
  have hab : a.words.length = b.words.length := ha.length_eq.trans hb.length_eq.symm
  have hlen : (a.or b).words.length = numWords n := by
    simp [Bitmap.or, hab, hb.length_eq]
  refine ⟨WF.of_get hlen (fun i hi => ?_), ?_⟩
  · rw [get_or a b hab, ha.get_ge hi, hb.get_ge hi]; rfl
  · rw [denote_eq_iff]
    refine ⟨by simp, fun i hi => ?_⟩
    rw [List.getElem_zipWith, getElem_denote, getElem_denote, get_or a b hab]

/-- `and_inplace` computes exactly what `and` computes whenever `self` has no more words
than `other`. -/
theorem andInplace_eq_and {a b : Bitmap} (h : a.words.length ≤ b.words.length) :
    a.andInplace b = a.and b := by
  simp [andInplace, Bitmap.and, andInplaceLoop_eq _ _ h]

/-- For two bitmaps that are well formed at the same length, `and_inplace` equals `and`,
so `and_spec` applies to it. -/
theorem andInplace_spec {n : Nat} {a b : Bitmap} (ha : WF n a) (hb : WF n b) :
    a.andInplace b = a.and b :=
  andInplace_eq_and (by rw [ha.length_eq, hb.length_eq]; exact Nat.le_refl _)

/-- `not(n)` on a bitmap that is well formed at `n` is well formed and denotes the
entry-wise negation. The tail mask is what clears the padding bits the complement turns
on. -/
theorem not_spec {n : Nat} {bm : Bitmap} (h : WF n bm) :
    WF n (bm.not n) ∧ (bm.not n).denote n = (bm.denote n).map (!·) := by
  have hL := h.length_eq
  simp only [numWords] at hL
  have hget : ∀ i, (bm.not n).get i = (decide (i < n) && !bm.get i) := by
    intro i
    rw [get_not]
    by_cases hi : i < n
    · have e1 : i < 64 * bm.words.length := by omega
      have e2 : ¬ (n % 64 ≠ 0 ∧ i / 64 = bm.words.length - 1 ∧ n % 64 ≤ i % 64) := by omega
      cases bm.get i <;> simp [e1, hi] <;> omega
    · rw [h.get_ge (Nat.le_of_not_lt hi)]
      have : ¬ i < 64 * bm.words.length ∨
          (n % 64 ≠ 0 ∧ i / 64 = bm.words.length - 1 ∧ n % 64 ≤ i % 64) := by omega
      rcases this with e | ⟨e1, e2, e3⟩
      · simp [e, hi]
      · simp [e1, e2, e3, hi]
  obtain ⟨h1, h2⟩ := spec_of_get (f := fun i => !bm.get i)
    ((length_not bm n).trans h.length_eq) hget
  exact ⟨h1, h2.trans (by simp [denote])⟩

/-- `not(n)` when the bitmap has more words than length `n` needs
(`(n + 63) / 64 < words.len()`). The result is not well formed at `n`, and every padding
bit `i ≥ n` that lies before the last stored word is the complement of the input bit, not
`0`. So zero padding there becomes ones. -/
theorem not_oversized (bm : Bitmap) (n : Nat) (h : numWords n < bm.words.length) :
    ¬ WF n (bm.not n) ∧
      ∀ i, n ≤ i → i < 64 * (bm.words.length - 1) → (bm.not n).get i = !bm.get i := by
  refine ⟨fun hw => ?_, fun i hi1 hi2 => ?_⟩
  · have := hw.length_eq
    rw [length_not] at this
    omega
  · rw [get_not]
    have e1 : i < 64 * bm.words.length := by omega
    have e2 : i / 64 ≠ bm.words.length - 1 := by omega
    cases bm.get i <;> simp [e1, e2]

/-- On a well-formed bitmap, `count_ones` is the number of `true` entries of the
denotation. -/
theorem countOnes_spec {n : Nat} {bm : Bitmap} (h : WF n bm) :
    bm.countOnes = (bm.denote n).count true := by
  cases bm with
  | mk ws =>
    rw [countOnes_full, h.denote_full, List.count_append, List.count_replicate]
    simp

/-- On a well-formed bitmap, `any` says whether some entry of the denotation is `true`. -/
theorem any_spec {n : Nat} {bm : Bitmap} (h : WF n bm) : bm.any = (bm.denote n).any id := by
  cases bm with
  | mk ws =>
    rw [any_full, h.denote_full, List.any_append]
    simp

/-- `unpack_to_bytes(n)` writes `1` for each `true` entry and `0` for each `false` entry
of the denotation. -/
theorem unpackToBytes_spec (bm : Bitmap) (n : Nat) :
    bm.unpackToBytes n = (bm.denote n).map (fun b => if b then 1 else 0) :=
  unpackToBytes_eq bm n

/-- `pack_from_bytes` on any bytes (the release-build behaviour) gives a well-formed bitmap
whose entry `i` is the low bit of byte `i`. -/
theorem packFromBytes_lowbit_spec (mask : List UInt8) :
    WF mask.length (packFromBytes mask) ∧
      (packFromBytes mask).denote mask.length = mask.map (fun b => b.toNat.testBit 0) := by
  obtain ⟨h1, h2⟩ := spec_of_get (n := mask.length) (bm := packFromBytes mask)
    (f := fun i => (mask.getD i 0).toNat.testBit 0)
    (packFold_spec mask mask.length (Nat.le_refl _)).1 (get_packFromBytes mask)
  refine ⟨h1, h2.trans ?_⟩
  apply List.ext_getElem (by simp)
  intro i h1 h2
  have hi : i < mask.length := by simpa using h2
  simp only [List.getElem_map, List.getElem_range, getD_of_lt hi]

/-- `pack_from_bytes` on bytes that are all `0` or `1` gives a bitmap that is well formed at
the mask length and reads `true` exactly where the byte is `1`. -/
theorem packFromBytes_spec (mask : List UInt8) (h01 : ∀ b ∈ mask, b = 0 ∨ b = 1) :
    WF mask.length (packFromBytes mask) ∧
      (packFromBytes mask).denote mask.length = mask.map (· == 1) := by
  obtain ⟨h1, h2⟩ := packFromBytes_lowbit_spec mask
  refine ⟨h1, h2.trans (List.map_congr_left fun b hb => ?_)⟩
  rcases h01 b hb with rfl | rfl <;> rfl

/-- Round trip: unpacking a well-formed bitmap to bytes and packing the bytes returns the
same bitmap, word for word. -/
theorem pack_unpack {n : Nat} {bm : Bitmap} (h : WF n bm) :
    packFromBytes (bm.unpackToBytes n) = bm := by
  have hu := unpackToBytes_eq bm n
  have hlen : (bm.unpackToBytes n).length = n := by simp [unpackToBytes]
  have h01 : ∀ b ∈ bm.unpackToBytes n, b = 0 ∨ b = 1 := by
    rw [hu]
    intro b hb
    simp only [List.mem_map] at hb
    obtain ⟨c, _, rfl⟩ := hb
    cases c <;> simp [boolToU8]
  obtain ⟨hwf, hden⟩ := packFromBytes_spec _ h01
  rw [hlen] at hwf hden
  apply WF.ext hwf h
  rw [hden, hu, List.map_map]
  conv => rhs; rw [← List.map_id (bm.denote n)]
  apply List.map_congr_left
  intro c _
  cases c <;> rfl

/-- Round trip: packing a 0/1 byte mask and unpacking it at the same length gives the mask
back. -/
theorem unpack_pack (mask : List UInt8) (h01 : ∀ b ∈ mask, b = 0 ∨ b = 1) :
    (packFromBytes mask).unpackToBytes mask.length = mask := by
  rw [unpackToBytes_eq, (packFromBytes_spec mask h01).2, List.map_map]
  conv => rhs; rw [← List.map_id mask]
  apply List.map_congr_left
  intro b hb
  rcases h01 b hb with rfl | rfl <;> rfl

end Bitmap

/-! ## Headline theorems: `SelectionVector` -/

namespace SelectionVector

@[simp] theorem length_denote (sv : SelectionVector) (total : Nat) :
    (sv.denote total).length = total := by
  cases sv <;> simp [denote]

/-- `any_active(total)` says whether some row is selected. -/
theorem anyActive_spec {total : Nat} {sv : SelectionVector} (h : sv.WF total) :
    sv.anyActive total = (sv.denote total).any id := by
  cases sv with
  | all => cases total <;> simp [anyActive, denote]
  | bitmap bm => exact Bitmap.any_spec h

/-- `count_active(total)` is the number of selected rows. -/
theorem countActive_spec {total : Nat} {sv : SelectionVector} (h : sv.WF total) :
    sv.countActive total = (sv.denote total).count true := by
  cases sv with
  | all => simp [countActive, denote]
  | bitmap bm => exact Bitmap.countOnes_spec h

/-- `to_bitmap(total)` gives a bitmap that is well formed at `total` and selects the same
rows. -/
theorem toBitmap_spec {total : Nat} {sv : SelectionVector} (h : sv.WF total) :
    (sv.toBitmap total).WF total ∧ (sv.toBitmap total).denote total = sv.denote total := by
  cases sv with
  | all => exact Bitmap.allSet_spec total
  | bitmap bm => exact ⟨h, rfl⟩

/-- `is_active(idx, total)` for `idx < total` says whether row `idx` is selected. No
well-formedness is needed. -/
theorem isActive_spec (sv : SelectionVector) {idx total : Nat} (h : idx < total) :
    sv.isActive idx total = (sv.denote total)[idx]'(by simpa using h) := by
  cases sv with
  | all => simp [isActive, denote]
  | bitmap bm => exact Bitmap.isSet_spec bm h

end SelectionVector

/-! ## Headline theorems: kernels -/

theorem filterFold {α : Type} [Inhabited α] (p : α → Bool) (data : List α) (result : List UInt8)
    (h : data.length ≤ result.length) (k : Nat) (hk : k ≤ data.length) :
    ((List.range k).foldl (fun result i => result.set i (boolToU8 (p (data.getD i default))))
        result).length = result.length ∧
      ∀ j, ((List.range k).foldl
          (fun result i => result.set i (boolToU8 (p (data.getD i default)))) result)[j]? =
        if j < k then some (boolToU8 (p (data.getD j default))) else result[j]? := by
  induction k with
  | zero => simp
  | succ k ih =>
    obtain ⟨hlen, hget⟩ := ih (by omega)
    rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    generalize List.foldl (fun result i => result.set i (boolToU8 (p (data.getD i default))))
      result (List.range k) = res at hlen hget
    refine ⟨by simp [hlen], fun j => ?_⟩
    rw [List.getElem?_set, hget j]
    by_cases hkj : k = j
    · subst hkj
      have : k < res.length := by omega
      simp [this]
    · have e : (j < k + 1) ↔ (j < k) := by omega
      simp [hkj, e]

/-- A byte filter kernel writes `p(data[i]) as u8` into the first `data.len()` bytes of
`result` and leaves the rest unchanged. This assumes `result` is long enough, which is
the case where Rust does not panic. -/
theorem filterBytes_spec {α : Type} [Inhabited α] (p : α → Bool) (data : List α)
    (result : List UInt8) (h : data.length ≤ result.length) :
    filterBytes p data result = data.map (fun x => boolToU8 (p x)) ++ result.drop data.length := by
  obtain ⟨_, hget⟩ := filterFold p data result h data.length (Nat.le_refl _)
  apply List.ext_getElem?
  intro j
  rw [filterBytes, hget j, List.getElem?_append]
  by_cases hj : j < data.length
  · simp [hj]
  · simp only [hj, ↓reduceIte, List.length_map, List.getElem?_drop]
    congr 1
    omega

theorem filterBytes_zeros {α : Type} [Inhabited α] (p : α → Bool) (data : List α) :
    filterBytes p data (List.replicate data.length 0) = data.map (fun x => boolToU8 (p x)) := by
  rw [filterBytes_spec p data _ (by simp)]
  simp

theorem pack_filterBytes {α : Type} [Inhabited α] (p : α → Bool) (data : List α) :
    (Bitmap.packFromBytes (filterBytes p data (List.replicate data.length 0))).WF data.length ∧
      (Bitmap.packFromBytes (filterBytes p data (List.replicate data.length 0))).denote
        data.length = data.map p := by
  rw [filterBytes_zeros]
  have h01 : ∀ b ∈ data.map (fun x => boolToU8 (p x)), b = 0 ∨ b = 1 := by
    intro b hb
    simp only [List.mem_map] at hb
    obtain ⟨x, _, rfl⟩ := hb
    cases p x <;> simp [boolToU8]
  have := Bitmap.packFromBytes_spec _ h01
  simp only [List.length_map] at this
  refine ⟨this.1, this.2.trans ?_⟩
  rw [List.map_map]
  apply List.map_congr_left
  intro x _
  simp only [Function.comp_apply]
  cases p x <;> rfl

/-- `filter_ge_i64_to_bitmap(data, t)` is a bitmap that is well formed at `data.len()` and
reads `data[i] >= t` at entry `i`. -/
theorem filterGeI64ToBitmap_spec (data : List Int) (threshold : Int) :
    (filterGeI64ToBitmap data threshold).WF data.length ∧
      (filterGeI64ToBitmap data threshold).denote data.length =
        data.map (fun x => decide (x ≥ threshold)) :=
  pack_filterBytes _ data

/-- `filter_eq_i64_to_bitmap(data, v)` is a bitmap that is well formed at `data.len()` and
reads `data[i] == v` at entry `i`. -/
theorem filterEqI64ToBitmap_spec (data : List Int) (value : Int) :
    (filterEqI64ToBitmap data value).WF data.length ∧
      (filterEqI64ToBitmap data value).denote data.length =
        data.map (fun x => decide (x = value)) :=
  pack_filterBytes _ data

/-- On a zeroed buffer of length `data.len()`, each `i64` filter kernel writes `1` exactly
where its comparison holds and `0` elsewhere. -/
theorem filterI64_spec (data : List Int) (t : Int) :
    let zeros := List.replicate data.length (0 : UInt8)
    filterGeI64 data t zeros = data.map (fun x => boolToU8 (decide (x ≥ t))) ∧
    filterEqI64 data t zeros = data.map (fun x => boolToU8 (decide (x = t))) ∧
    filterGtI64 data t zeros = data.map (fun x => boolToU8 (decide (x > t))) ∧
    filterLeI64 data t zeros = data.map (fun x => boolToU8 (decide (x ≤ t))) ∧
    filterLtI64 data t zeros = data.map (fun x => boolToU8 (decide (x < t))) ∧
    filterNeI64 data t zeros = data.map (fun x => boolToU8 (decide (x ≠ t))) :=
  ⟨filterBytes_zeros _ _, filterBytes_zeros _ _, filterBytes_zeros _ _, filterBytes_zeros _ _,
    filterBytes_zeros _ _, filterBytes_zeros _ _⟩

/-- For any comparison (so for each of the six `f64` kernels), the kernel on a zeroed buffer
writes `cmp(data[i], rhs) as u8`. Packing those bytes gives a bitmap that is well formed at
`data.len()` and reads `cmp(data[i], rhs)` at entry `i`. -/
theorem filterCmpF64_spec {F : Type} [Inhabited F] (cmp : F → F → Bool) (data : List F)
    (rhs : F) :
    filterCmpF64 cmp data rhs (List.replicate data.length 0) =
        data.map (fun x => boolToU8 (cmp x rhs)) ∧
      (Bitmap.packFromBytes (filterCmpF64 cmp data rhs (List.replicate data.length 0))).WF
        data.length ∧
      (Bitmap.packFromBytes (filterCmpF64 cmp data rhs (List.replicate data.length 0))).denote
        data.length = data.map (fun x => cmp x rhs) :=
  ⟨filterBytes_zeros _ _, pack_filterBytes (fun x => cmp x rhs) data⟩

theorem foldl_add_range (g : Nat → Int) (t0 : Int) (k : Nat) :
    (List.range k).foldl (fun total i => total + g i) t0 = t0 + ((List.range k).map g).sum := by
  induction k generalizing t0 with
  | zero => simp
  | succ k ih =>
    rw [List.range_succ, List.foldl_append, ih, List.map_append, List.sum_append]
    simp [Int.add_assoc]

theorem sum_select (data : List Int) (g : Nat → Bool) :
    ((List.range data.length).map (fun i => if g i then data.getD i 0 else 0)).sum =
      (((data.zip ((List.range data.length).map g)).filter (·.2)).map (·.1)).sum := by
  induction data generalizing g with
  | nil => rfl
  | cons x xs ih =>
    have := ih (fun i => g (i + 1))
    rw [List.length_cons, List.range_succ_eq_map, List.map_cons, List.map_cons, List.map_map,
      List.map_map, List.zip_cons_cons, List.sum_cons]
    simp only [Function.comp_def, Nat.succ_eq_add_one, List.getD_cons_succ, List.getD_cons_zero]
    rw [this]
    cases g 0 <;> simp

/-- `sum_i64_selected(data, sel)` is the sum of `data[i]` over the rows `i` that `sel`
selects (entry `i` of its denotation at `data.len()`). This holds for any bitmap: only the
first `data.len()` bits are read. -/
theorem sumI64Selected_spec (data : List Int) (selection : Bitmap) :
    sumI64Selected data selection =
      (((data.zip (selection.denote data.length)).filter (·.2)).map (·.1)).sum := by
  have hmask : ∀ i, i < data.length →
      (((selection.unpackToBytes data.length).getD i 0).toNat : Int) =
        if selection.get i then 1 else 0 := by
    intro i hi
    rw [Bitmap.unpackToBytes_eq, getD_of_lt (by simpa using hi), List.getElem_map,
      Bitmap.getElem_denote]
    cases selection.get i <;> rfl
  unfold sumI64Selected
  simp only []
  rw [foldl_add_range, Int.zero_add, Bitmap.denote, ← sum_select]
  congr 1
  apply List.map_congr_left
  intro i hi
  rw [hmask i (List.mem_range.mp hi)]
  cases selection.get i <;> simp

/-- Rust accumulates in `i128`. Suppose every `data[i]` is an `i64` and there are at most
`2^64` rows. Then every intermediate `total` of the loop (after any `k ≤ data.len()` steps)
lies in the `i128` range `[-2^127, 2^127)`, and so does each product `data[i] * mask[i]`
(`mask[i]` is 0 or 1). So the Rust `i128` arithmetic never overflows and computes the same
value as the `Int` model. -/
theorem sumI64Selected_no_overflow (data : List Int) (selection : Bitmap)
    (hdata : ∀ x ∈ data, -2 ^ 63 ≤ x ∧ x < 2 ^ 63) (hlen : data.length ≤ 2 ^ 64)
    (k : Nat) (hk : k ≤ data.length) :
    -2 ^ 127 ≤ (List.range k).foldl (fun total i => total + data.getD i 0 *
        (((selection.unpackToBytes data.length).getD i 0).toNat : Int)) 0 ∧
      (List.range k).foldl (fun total i => total + data.getD i 0 *
        (((selection.unpackToBytes data.length).getD i 0).toNat : Int)) 0 < 2 ^ 127 := by
  have hm : ∀ i, (((selection.unpackToBytes data.length).getD i 0).toNat : Int) = 0 ∨
      (((selection.unpackToBytes data.length).getD i 0).toNat : Int) = 1 := by
    intro i
    by_cases hi : i < data.length
    · rw [Bitmap.unpackToBytes_eq, getD_of_lt (by simpa using hi), List.getElem_map]
      cases (selection.denote data.length)[i]'(by simpa using hi) <;> simp [boolToU8]
    · rw [getD_of_length_le (by simp [Bitmap.unpackToBytes]; omega)]
      simp
  have hd : ∀ i, -9223372036854775808 ≤ data.getD i 0 ∧ data.getD i 0 < 9223372036854775808 := by
    intro i
    by_cases hi : i < data.length
    · rw [getD_of_lt hi]
      have := hdata _ (List.getElem_mem hi)
      simpa using this
    · rw [getD_of_length_le (by omega)]
      simp
  have inv : ∀ k : Nat, -((k : Int) * 9223372036854775808) ≤ (List.range k).foldl (fun total i => total +
        data.getD i 0 * (((selection.unpackToBytes data.length).getD i 0).toNat : Int)) 0 ∧
      (List.range k).foldl (fun total i => total + data.getD i 0 *
        (((selection.unpackToBytes data.length).getD i 0).toNat : Int)) 0 ≤
        (k : Int) * 9223372036854775807 := by
    intro k
    induction k with
    | zero => simp
    | succ k ih =>
      rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
      have h1 := hd k
      rcases hm k with h | h <;> rw [h] <;> simp only [Int.mul_zero, Int.mul_one, Int.add_zero] <;>
        push_cast <;> omega
  have := inv k
  have hk' : (k : Int) ≤ 18446744073709551616 := by omega
  constructor <;> omega

/-- On a well-formed selection, `count_selected` is the number of selected rows. -/
theorem countSelected_spec {n : Nat} {selection : Bitmap} (h : selection.WF n) :
    countSelected selection = (selection.denote n).count true :=
  Bitmap.countOnes_spec h

/-! ## Behaviour outside the contract (concrete checks)

The theorems above assume well-formedness or 0/1 bytes. Each check below shows what the
Rust code does when that assumption fails. -/

/-- `Bitmap::all_unset(192).not(65)`. Three words, but length 65 needs two. Expected for a
length-65 complement: 65 ones. Actual: 129 ones, and bit 100 (≥ 65) is set. -/
example : ((Bitmap.allUnset 192).not 65).countOnes = 129 ∧
    ((Bitmap.allUnset 192).not 65).isSet 100 = true := by decide

/-- `Bitmap::all_unset(128).not(64)`: no word is masked (`64 % 64 = 0`), so all 128 bits are
set, where a length-64 complement has 64. -/
example : ((Bitmap.allUnset 128).not 64).countOnes = 128 := by decide

/-- `count_ones` and `any` ignore the length. On the bitmap with the single word
`u64::MAX`, read at length 1, `count_ones` gives 64 while the denotation has one `true`. On
the word `2`, read at length 1, `any` gives `true` while the denotation is `[false]`. -/
example : (Bitmap.mk [u64Max]).countOnes = 64 ∧
    ((Bitmap.mk [u64Max]).denote 1).count true = 1 ∧
    (Bitmap.mk [2]).any = true ∧ ((Bitmap.mk [2]).denote 1).any id = false := by decide

/-- `pack_from_bytes(&[2, 3])` in a release build: only the low bit is kept, so byte 2 reads
as unset and byte 3 reads as set. -/
example : (Bitmap.packFromBytes [2, 3]).denote 2 = [false, true] := by decide

/-- With mismatched word counts, `and` truncates to the shorter operand, while `and_inplace`
keeps the extra words of `self`. -/
example : (Bitmap.mk [1, 1]).and (Bitmap.mk [1]) = Bitmap.mk [1] ∧
    (Bitmap.mk [1, 1]).andInplace (Bitmap.mk [1]) = Bitmap.mk [1, 1] := by decide

end Logq.Bitmap
