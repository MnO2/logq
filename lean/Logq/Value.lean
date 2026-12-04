import Logq.Truth

/-!
# Runtime values, comparison and arithmetic

A model of the scalar part of `common::types::Value` (`src/common/types.rs`) and of the
operations on it that a query evaluates row by row:

* equality, which is Rust's derived `PartialEq` (an `Int` never equals a `Float`; floats
  compare as `OrderedFloat`, so NaN equals NaN and `-0.0` equals `0.0`);
* `Relation::compare_ref` (`src/execution/types.rs`), the six comparison operators of
  WHERE/HAVING/CASE: NULL or MISSING on either side gives UNKNOWN, `=`/`!=` use equality,
  ordered comparisons are defined on numbers and on strings and fail otherwise;
* `compare_values` (`src/execution/prefix_sort.rs`), the total order of ORDER BY, top-N,
  percentiles and MIN/MAX;
* the arithmetic functions of `src/functions/arithmetic.rs` with the NULL/MISSING policy of
  `FunctionDef::call` (`src/functions/registry.rs`).

Floats are kept as their IEEE-754 binary32 bit patterns. Everything that decides a query's
result through an order — comparisons, sorting, grouping, MIN/MAX — is defined here in pure
Lean on those bits; only float *arithmetic* (`+ - * /` on Float32, the f64 accumulators of
SUM/AVG) uses Lean's native IEEE operations, which are the same correctly rounded operations
Rust uses.

## Numbers are compared exactly

A finite binary32 number is `±m · 2^-149` for a natural number `m` (`f32Scaled`), so an
integer `i` is compared with a float through `i · 2^149`. This is the comparison that
`compare_values` performs through exact conversions to f64, and the one PartiQL prescribes
("comparisons between number values do not depend on precision or specific type").
`compare_ref` used to round the integer to f32 first; `compareOld_not_transitive` shows that
this made `<` non-transitive (16777216 < 16777217 and 16777217 ≤ 16777216.0, yet not
16777216 < 16777216.0). `compare_ref` now compares exactly, and `compareRel_lt_trans`
records that the fixed comparison is transitive.
-/

namespace Logq

/-- The scalar runtime values that the reference model covers (`common::types::Value`
without DateTime, Host, HttpRequest, Object and Array). `int` holds an i32, `float` the bit
pattern of an f32. -/
inductive Value where
  | int (i : Int)
  | float (bits : UInt32)
  | bool (b : Bool)
  | str (s : String)
  | null
  | missing
  deriving Repr, Inhabited, DecidableEq

/-- Evaluation errors that a query in the reference fragment can raise
(`ExpressionError` and `AggregateError` in `src/execution/types.rs`). -/
inductive EvalError where
  | typeMismatch
  | invalidArguments
  | numericOverflow
  | invalidType
  deriving Repr, DecidableEq, Inhabited

namespace Value

/-- The i32 range. -/
def I32Min : Int := -2147483648
def I32Max : Int := 2147483647

/-- Whether an integer fits an i32. -/
def inI32 (i : Int) : Bool := I32Min ≤ i && i ≤ I32Max

/-- NULL or MISSING. -/
def isAbsent : Value → Bool
  | .null | .missing => true
  | _ => false

/-! ## Float32 bit patterns -/

/-- The biased exponent field of an f32. -/
def f32Exp (b : UInt32) : Nat := ((b >>> 23) &&& 0xFF).toNat

/-- The fraction field of an f32. -/
def f32Frac (b : UInt32) : Nat := (b &&& 0x7FFFFF).toNat

/-- The sign bit of an f32. -/
def f32Sign (b : UInt32) : Bool := (b >>> 31) == 1

/-- `f32::is_nan`. -/
def f32IsNaN (b : UInt32) : Bool := f32Exp b == 255 && f32Frac b != 0

/-- Whether an f32 is infinite. -/
def f32IsInf (b : UInt32) : Bool := f32Exp b == 255 && f32Frac b == 0

/-- The magnitude of a non-NaN f32 in units of `2^-149` (the smallest subnormal): every
finite value is `±f32Mag b · 2^-149` exactly. Infinity, with exponent field 255, gets a
magnitude larger than that of every finite value, so it orders correctly. -/
def f32Mag (b : UInt32) : Nat :=
  if f32Exp b = 0 then f32Frac b else (2 ^ 23 + f32Frac b) * 2 ^ (f32Exp b - 1)

/-- The exact value of a non-NaN f32 in units of `2^-149`; `none` for NaN. This is the key by
which `OrderedFloat<f32>` orders floats: `-0.0` and `0.0` both get `0`, and all NaNs (which
`OrderedFloat` treats as equal to each other and greater than everything) get `none`. -/
def f32Scaled (b : UInt32) : Option Int :=
  if f32IsNaN b then none
  else if f32Sign b then some (-(f32Mag b : Int)) else some (f32Mag b)

/-- `2^149`: an integer in the units of `f32Scaled`. -/
def scale149 : Int := 2 ^ 149

/-- Compare two order keys in which `none` (NaN) is greatest and equal to itself. -/
def cmpKey : Option Int → Option Int → Ordering
  | none, none => .eq
  | none, some _ => .gt
  | some _, none => .lt
  | some x, some y => compare x y

/-- The exact numeric order key of a value: integers and floats on one scale; `none` inside
`some` is NaN. Non-numbers have no key. -/
def numKey : Value → Option (Option Int)
  | .int i => some (some (i * scale149))
  | .float b => some (f32Scaled b)
  | _ => none

/-! ## Equality -/

/-- The canonical key of a value under Rust's derived `PartialEq`/`Hash` on `Value`: floats
are `OrderedFloat` (all NaNs equal, `-0.0 = 0.0`), and an `Int` never equals a `Float`. Two
values are equal, and fall into the same group, exactly when their keys are equal. -/
inductive GKey where
  | int (i : Int)
  | float (k : Option Int)
  | bool (b : Bool)
  | str (s : String)
  | null
  | missing
  deriving DecidableEq, Repr

/-- The canonical key of a value. -/
def gkey : Value → GKey
  | .int i => .int i
  | .float b => .float (f32Scaled b)
  | .bool b => .bool b
  | .str s => .str s
  | .null => .null
  | .missing => .missing

/-- Rust's derived `PartialEq` on `Value`, restricted to the modelled variants. -/
def eqv (a b : Value) : Bool := gkey a == gkey b

/-! ## Strings -/

/-- Lexicographic comparison of code-point lists. Rust compares `str` by UTF-8 bytes, which
orders strings exactly as their sequences of Unicode scalar values. -/
def lexCmp : List Nat → List Nat → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | a :: as, b :: bs =>
    match compare a b with
    | .eq => lexCmp as bs
    | o => o

/-- String comparison by Unicode scalar values. -/
def strCmp (a b : String) : Ordering := lexCmp (a.toList.map Char.toNat) (b.toList.map Char.toNat)

/-! ## `compare_ref` -/

/-- The six relations of `execution::Relation`. -/
inductive Rel where
  | eq | ne | lt | le | gt | ge
  deriving Repr, DecidableEq, Inhabited

/-- Whether an ordering satisfies an ordered relation. -/
def Rel.holds : Rel → Ordering → Bool
  | .lt, o => o == .lt
  | .le, o => o != .gt
  | .gt, o => o == .gt
  | .ge, o => o != .lt
  | .eq, o => o == .eq
  | .ne, o => o != .eq

/-- `Relation::compare_ref`: NULL or MISSING on either side gives UNKNOWN; `=` and `!=` are
equality (they never fail); `<`, `<=`, `>`, `>=` compare numbers exactly across Int and Float
and strings by code points, and fail with a type mismatch for any other pair. -/
def compareRel (rel : Rel) (l r : Value) : Except EvalError Truth :=
  if l.isAbsent || r.isAbsent then .ok none else
  match rel with
  | .eq => .ok (some (eqv l r))
  | .ne => .ok (some (!eqv l r))
  | _ =>
    match l, r with
    | .str a, .str b => .ok (some (rel.holds (strCmp a b)))
    | _, _ =>
      match numKey l, numKey r with
      | some a, some b => .ok (some (rel.holds (cmpKey a b)))
      | _, _ => .error .typeMismatch

/-! ## The total order of ORDER BY -/

/-- `type_rank` in `src/execution/prefix_sort.rs`. -/
def typeRank : Value → Nat
  | .bool _ => 1
  | .int _ | .float _ => 2
  | .str _ => 4
  | .null | .missing => 255

/-- `compare_values` (ascending): numbers compare exactly across Int and Float with NaN
greatest, strings by code points, `false < true`, NULL and MISSING are equal and sort after
every other value, and different type families compare by `type_rank`. -/
def sortCmp (a b : Value) : Ordering :=
  match a, b with
  | .str x, .str y => strCmp x y
  | .bool x, .bool y => compare x y
  | _, _ =>
    if a.isAbsent && b.isAbsent then .eq
    else if a.isAbsent then .gt
    else if b.isAbsent then .lt
    else match numKey a, numKey b with
      | some x, some y => cmpKey x y
      | _, _ => compare (typeRank a) (typeRank b)

/-- `value_less_than` (`src/execution/types.rs`), the order of the MIN and MAX accumulators:
numbers exactly, strings, `false < true`; values of different families are incomparable. -/
def lessThan (a b : Value) : Bool :=
  match a, b with
  | .str x, .str y => strCmp x y == .lt
  | .bool x, .bool y => !x && y
  | _, _ =>
    match numKey a, numKey b with
    | some x, some y => cmpKey x y == .lt
    | _, _ => false

/-- Comparable value families of `lessThan` (absent values have no family). -/
inductive ValueFamily where
  | num | str | bool
  deriving Repr, DecidableEq, Inhabited

/-- The comparable family of a value; `none` for NULL and MISSING. -/
def family : Value → Option ValueFamily
  | .int _ | .float _ => some .num
  | .str _ => some .str
  | .bool _ => some .bool
  | .null | .missing => none

theorem family_eq_none_iff (v : Value) : v.family = none ↔ v.isAbsent = true := by
  cases v <;> simp [family, isAbsent]

theorem lessThan_of_ne_family {a b : Value} (h : a.family ≠ b.family) : lessThan a b = false := by
  cases a <;> cases b <;> simp_all [family, lessThan, numKey]

/-! ## Integer and float arithmetic -/

/-- Round an integer to the nearest f32, ties to even (Rust's `i as f32`), as a bit pattern.
Pure Lean, so that statements about it can be checked by evaluation. -/
def intToF32 (i : Int) : UInt32 :=
  let sign : UInt32 := if i < 0 then 0x80000000 else 0
  let n := i.natAbs
  if n = 0 then sign else
  let k := Nat.log2 n
  if k ≤ 23 then
    -- exact: n = 2^k + frac · 2^(k-23)
    sign ||| (UInt32.ofNat ((k + 127) * 2 ^ 23)) ||| UInt32.ofNat ((n - 2 ^ k) * 2 ^ (23 - k))
  else
    let sh := k - 23
    let q := n / 2 ^ sh
    let rem := n % 2 ^ sh
    let half := 2 ^ (sh - 1)
    let q' := if rem > half || (rem == half && q % 2 == 1) then q + 1 else q
    -- q' ∈ [2^23, 2^24]; a carry to 2^24 moves to the next binade
    let (q'', k') := if q' = 2 ^ 24 then (2 ^ 23, k + 1) else (q', k)
    sign ||| UInt32.ofNat ((k' + 127) * 2 ^ 23) ||| UInt32.ofNat (q'' - 2 ^ 23)

/-- `ArithOp`: the four arithmetic functions `Plus`, `Minus`, `Times`, `Divide`. -/
inductive ArithOp where
  | add | sub | mul | div
  deriving Repr, DecidableEq, Inhabited

/-- Checked i32 arithmetic (`checked_add`, …); `None` is `NumericOverflow`. Integer division
by zero is NULL (handled by the caller); `checked_div` truncates toward zero and overflows
only for `i32::MIN / -1`. -/
def intOp : ArithOp → Int → Int → Option Int
  | .add, a, b => let r := a + b; if inI32 r then some r else none
  | .sub, a, b => let r := a - b; if inI32 r then some r else none
  | .mul, a, b => let r := a * b; if inI32 r then some r else none
  | .div, a, b => let r := a.tdiv b; if inI32 r then some r else none

/-- IEEE binary32 arithmetic, via Lean's native `Float32` (the same correctly rounded
operations as Rust's `f32`). -/
def floatOp : ArithOp → UInt32 → UInt32 → UInt32
  | .add, a, b => (Float32.ofBits a + Float32.ofBits b).toBits
  | .sub, a, b => (Float32.ofBits a - Float32.ofBits b).toBits
  | .mul, a, b => (Float32.ofBits a * Float32.ofBits b).toBits
  | .div, a, b => (Float32.ofBits a / Float32.ofBits b).toBits

/-- `FunctionDef::call` with `NullHandling::Propagate` around the arithmetic functions: any
MISSING argument gives MISSING, otherwise any NULL gives NULL. Mixed Int/Float arithmetic
rounds the integer to f32 first (`*a as f32 + b`). -/
def arith (op : ArithOp) (a b : Value) : Except EvalError Value :=
  if a == .missing || b == .missing then .ok .missing
  else if a == .null || b == .null then .ok .null
  else match a, b with
    | .int x, .int y =>
      if op == .div && y == 0 then .ok .null
      else match intOp op x y with
        | some r => .ok (.int r)
        | none => .error .numericOverflow
    | .float x, .float y => .ok (.float (floatOp op x y))
    | .int x, .float y => .ok (.float (floatOp op (intToF32 x) y))
    | .float x, .int y => .ok (.float (floatOp op x (intToF32 y)))
    | _, _ => .error .invalidArguments

end Value

open Value

/-! ## Properties -/

/-- The key order is a total preorder: comparing in the other direction swaps the result. -/
theorem cmpKey_swap (a b : Option Int) : cmpKey b a = (cmpKey a b).swap := by
  rcases a with _ | a <;> rcases b with _ | b <;> simp only [cmpKey, Ordering.swap]
  exact (Int.compare_swap a b).symm

/-- The key order is transitive for `≤`. -/
theorem cmpKey_le_trans {a b c : Option Int} (h1 : cmpKey a b ≠ .gt) (h2 : cmpKey b c ≠ .gt) :
    cmpKey a c ≠ .gt := by
  rcases a with _ | a <;> rcases b with _ | b <;> rcases c with _ | c <;>
    simp only [cmpKey, ne_eq, reduceCtorEq, not_false_eq_true, not_true_eq_false] at h1 h2 ⊢
  rw [Int.compare_eq_gt] at h1 h2 ⊢
  omega

/-- The key order is transitive for `<`. -/
theorem cmpKey_lt_trans {a b c : Option Int} (h1 : cmpKey a b = .lt) (h2 : cmpKey b c ≠ .gt) :
    cmpKey a c = .lt := by
  rcases a with _ | a <;> rcases b with _ | b <;> rcases c with _ | c <;>
    simp only [cmpKey, ne_eq, reduceCtorEq, not_false_eq_true, not_true_eq_false] at h1 h2 ⊢
  rw [Int.compare_eq_lt] at h1 ⊢
  rw [Int.compare_eq_gt] at h2
  omega

/-- Reversing the arguments of `lexCmp` swaps the ordering. -/
theorem lexCmp_swap : ∀ (as bs : List Nat), lexCmp bs as = (lexCmp as bs).swap
  | [], [] => rfl
  | [], _ :: _ => rfl
  | _ :: _, [] => rfl
  | a :: as, b :: bs => by
    simp only [lexCmp]
    have hs : compare b a = (compare a b).swap := (Nat.compare_swap a b).symm
    rw [hs]
    cases h : compare a b <;> simp [Ordering.swap, lexCmp_swap as bs]

/-- `lexCmp` is transitive for `≤`. -/
theorem lexCmp_le_trans : ∀ {as bs cs : List Nat},
    lexCmp as bs ≠ .gt → lexCmp bs cs ≠ .gt → lexCmp as cs ≠ .gt
  | [], _, _, _, _ => by cases ‹List Nat› <;> simp [lexCmp]
  | _ :: _, [], _, h1, _ => by simp [lexCmp] at h1
  | _ :: _, _ :: _, [], _, h2 => by simp [lexCmp] at h2
  | a :: as, b :: bs, c :: cs, h1, h2 => by
    simp only [lexCmp] at h1 h2 ⊢
    rcases hab : compare a b with _ | _ | _ <;> rw [hab] at h1
    · rcases hbc : compare b c with _ | _ | _ <;> rw [hbc] at h2
      · have hac : compare a c = .lt := by
          rw [Nat.compare_eq_lt] at hab hbc ⊢; omega
        simp [hac]
      · have hac : compare a c = .lt := by
          rw [Nat.compare_eq_lt] at hab ⊢; rw [Nat.compare_eq_eq] at hbc; omega
        simp [hac]
      · exact absurd rfl h2
    · rcases hbc : compare b c with _ | _ | _ <;> rw [hbc] at h2
      · have hac : compare a c = .lt := by
          rw [Nat.compare_eq_eq] at hab; rw [Nat.compare_eq_lt] at hbc ⊢; omega
        simp [hac]
      · have hac : compare a c = .eq := by
          rw [Nat.compare_eq_eq] at hab hbc ⊢; omega
        simp only [hac]
        exact lexCmp_le_trans h1 h2
      · exact absurd rfl h2
    · exact absurd rfl h1

/-- `lexCmp` is transitive for `<`. -/
theorem lexCmp_lt_trans : ∀ {as bs cs : List Nat},
    lexCmp as bs = .lt → lexCmp bs cs ≠ .gt → lexCmp as cs = .lt
  | [], _, [], _, h2 => by
    cases ‹List Nat› with
    | nil => simp [lexCmp] at *
    | cons _ _ => simp [lexCmp] at h2
  | [], _, _ :: _, _, _ => rfl
  | _ :: _, [], _, h1, _ => by simp [lexCmp] at h1
  | _ :: _, _ :: _, [], _, h2 => by simp [lexCmp] at h2
  | a :: as, b :: bs, c :: cs, h1, h2 => by
    simp only [lexCmp] at h1 h2 ⊢
    rcases hab : compare a b with _ | _ | _ <;> rw [hab] at h1
    · rcases hbc : compare b c with _ | _ | _ <;> rw [hbc] at h2
      · have hac : compare a c = .lt := by
          rw [Nat.compare_eq_lt] at hab hbc ⊢; omega
        simp [hac]
      · have hac : compare a c = .lt := by
          rw [Nat.compare_eq_lt] at hab ⊢; rw [Nat.compare_eq_eq] at hbc; omega
        simp [hac]
      · exact absurd rfl h2
    · rcases hbc : compare b c with _ | _ | _ <;> rw [hbc] at h2
      · have hac : compare a c = .lt := by
          rw [Nat.compare_eq_eq] at hab; rw [Nat.compare_eq_lt] at hbc ⊢; omega
        simp [hac]
      · have hac : compare a c = .eq := by
          rw [Nat.compare_eq_eq] at hab hbc ⊢; omega
        simp only [hac]
        exact lexCmp_lt_trans h1 h2
      · exact absurd rfl h2
    · cases h1

theorem strCmp_swap (a b : String) : strCmp b a = (strCmp a b).swap :=
  lexCmp_swap _ _

theorem strCmp_le_trans {a b c : String} (h1 : strCmp a b ≠ .gt) (h2 : strCmp b c ≠ .gt) :
    strCmp a c ≠ .gt :=
  lexCmp_le_trans h1 h2

theorem strCmp_lt_trans {a b c : String} (h1 : strCmp a b = .lt) (h2 : strCmp b c ≠ .gt) :
    strCmp a c = .lt :=
  lexCmp_lt_trans h1 h2

private theorem pickMin_assoc {α : Type} (cmp : α → α → Ordering)
    (hswap : ∀ x y, cmp y x = (cmp x y).swap)
    (hle : ∀ {x y z}, cmp x y ≠ .gt → cmp y z ≠ .gt → cmp x z ≠ .gt)
    (hlt : ∀ {x y z}, cmp x y = .lt → cmp y z ≠ .gt → cmp x z = .lt)
    (x y z : α) :
    (if cmp z (if cmp y x == .lt then y else x) == .lt then z
      else if cmp y x == .lt then y else x) =
    (if cmp (if cmp z y == .lt then z else y) x == .lt then
      (if cmp z y == .lt then z else y) else x) := by
  match hyx : cmp y x, hzy : cmp z y, hzx : cmp z x with
  | .lt, .lt, .lt => simp [hzy, hzx]
  | .lt, .lt, .eq =>
    have := hlt hzy (by rw [hyx]; decide); rw [hzx] at this; cases this
  | .lt, .lt, .gt =>
    have := hlt hzy (by rw [hyx]; decide); rw [hzx] at this; cases this
  | .lt, .eq, _ => simp [hyx, hzy]
  | .lt, .gt, _ => simp [hyx, hzy]
  | .eq, .lt, .lt => simp [hzx]
  | .eq, .lt, .eq =>
    have := hlt hzy (by rw [hyx]; decide); rw [hzx] at this; cases this
  | .eq, .lt, .gt =>
    have := hlt hzy (by rw [hyx]; decide); rw [hzx] at this; cases this
  | .eq, .eq, .lt =>
    have hxy : cmp x y = .eq := by rw [hswap, hyx]; rfl
    have hyz : cmp y z = .eq := by rw [hswap, hzy]; rfl
    have hxz : cmp x z ≠ .gt := hle (by rw [hxy]; decide) (by rw [hyz]; decide)
    have : cmp x z = .gt := by rw [hswap, hzx]; rfl
    exact absurd this hxz
  | .eq, .eq, .eq | .eq, .eq, .gt => simp [hyx, hzx]
  | .eq, .gt, .lt =>
    have hxy : cmp x y = .eq := by rw [hswap, hyx]; rfl
    have := hlt hzx (by rw [hxy]; decide); rw [hzy] at this; cases this
  | .eq, .gt, .eq | .eq, .gt, .gt => simp [hyx, hzx]
  | .gt, .lt, _ => simp [hzx]
  | .gt, .eq, .lt =>
    have hxy : cmp x y = .lt := by rw [hswap, hyx]; rfl
    have := hlt hzx (by rw [hxy]; decide); rw [hzy] at this; cases this
  | .gt, .eq, .eq | .gt, .eq, .gt => simp [hyx, hzx]
  | .gt, .gt, .lt =>
    have hxy : cmp x y = .lt := by rw [hswap, hyx]; rfl
    have := hlt hzx (by rw [hxy]; decide); rw [hzy] at this; cases this
  | .gt, .gt, .eq | .gt, .gt, .gt => simp [hyx, hzx]

private theorem pickMax_assoc {α : Type} (cmp : α → α → Ordering)
    (hswap : ∀ x y, cmp y x = (cmp x y).swap)
    (hle : ∀ {x y z}, cmp x y ≠ .gt → cmp y z ≠ .gt → cmp x z ≠ .gt)
    (hlt : ∀ {x y z}, cmp x y = .lt → cmp y z ≠ .gt → cmp x z = .lt)
    (x y z : α) :
    (if cmp (if cmp x y == .lt then y else x) z == .lt then z
      else if cmp x y == .lt then y else x) =
    (if cmp x (if cmp y z == .lt then z else y) == .lt then
      (if cmp y z == .lt then z else y) else x) := by
  match hxy : cmp x y, hyz : cmp y z, hxz : cmp x z with
  | .lt, .lt, .lt => simp [hyz, hxz]
  | .lt, .lt, .eq =>
    have := hlt hxy (by rw [hyz]; decide); rw [hxz] at this; cases this
  | .lt, .lt, .gt =>
    have := hlt hxy (by rw [hyz]; decide); rw [hxz] at this; cases this
  | .lt, .eq, _ => simp [hxy, hyz]
  | .lt, .gt, _ => simp [hxy, hyz]
  | .eq, .lt, .lt => simp [hxz]
  | .eq, .lt, .eq =>
    have hzy : cmp z y = .gt := by rw [hswap, hyz]; rfl
    have hzx : cmp z x = .eq := by rw [hswap, hxz]; rfl
    have := hle (by rw [hzx]; decide) (by rw [hxy]; decide)
    exact absurd hzy this
  | .eq, .lt, .gt =>
    have hzx : cmp z x = .lt := by rw [hswap, hxz]; rfl
    have hzy : cmp z y = .lt := hlt hzx (by rw [hxy]; decide)
    have : cmp y z = .gt := by rw [hswap, hzy]; rfl
    rw [hyz] at this; cases this
  | .eq, .eq, .lt =>
    have hyx : cmp y x = .eq := by rw [hswap, hxy]; rfl
    have hzy : cmp z y = .eq := by rw [hswap, hyz]; rfl
    have hzx : cmp z x ≠ .gt := hle (by rw [hzy]; decide) (by rw [hyx]; decide)
    have : cmp z x = .gt := by rw [hswap, hxz]; rfl
    exact absurd this hzx
  | .eq, .eq, .eq | .eq, .eq, .gt => simp [hxy, hxz]
  | .eq, .gt, .lt =>
    have hyx : cmp y x = .eq := by rw [hswap, hxy]; rfl
    have hzy : cmp z y = .lt := by rw [hswap, hyz]; rfl
    have hzx : cmp z x = .lt := hlt hzy (by rw [hyx]; decide)
    have : cmp x z = .gt := by rw [hswap, hzx]; rfl
    rw [hxz] at this; cases this
  | .eq, .gt, .eq | .eq, .gt, .gt => simp [hxy, hxz]
  | .gt, .lt, _ => simp [hxz]
  | .gt, .eq, .lt =>
    have hzy : cmp z y = .eq := by rw [hswap, hyz]; rfl
    have := hlt hxz (by rw [hzy]; decide); rw [hxy] at this; cases this
  | .gt, .eq, .eq | .gt, .eq, .gt => simp [hxy, hxz]
  | .gt, .gt, .lt =>
    have hzy : cmp z y = .lt := by rw [hswap, hyz]; rfl
    have := hlt hxz (by rw [hzy]; decide); rw [hxy] at this; cases this
  | .gt, .gt, .eq | .gt, .gt, .gt => simp [hxy, hxz]

/-- Comparator agreeing with `lessThan` on numeric values (`Int`/`Float`). -/
private def numCmpVal (a b : Value) : Ordering :=
  cmpKey ((numKey a).getD none) ((numKey b).getD none)

private theorem lessThan_num_eq {a b : Value} (ha : a.family = some .num) (hb : b.family = some .num) :
    lessThan a b = (numCmpVal a b == .lt) := by
  cases a <;> cases b <;> simp_all [family, lessThan, numCmpVal, numKey]

/-- Within any single comparable family, left-biased MIN is associative (even across mixed
`Int`/`Float` ties, `-0.0`/`0.0`, and `NaN`). -/
theorem lessThan_min_assoc {a b c : Value} {f : ValueFamily}
    (ha : a.family = some f) (hb : b.family = some f) (hc : c.family = some f) :
    (if lessThan c (if lessThan b a then b else a) then c else if lessThan b a then b else a) =
      (if lessThan (if lessThan c b then c else b) a then if lessThan c b then c else b else a) := by
  cases f with
  | num =>
    have hba := lessThan_num_eq hb ha
    have hcb := lessThan_num_eq hc hb
    have hfam1 : (if lessThan b a then b else a).family = some .num := by split <;> assumption
    have hfam2 : (if lessThan c b then c else b).family = some .num := by split <;> assumption
    rw [lessThan_num_eq hc hfam1, lessThan_num_eq hfam2 ha, hba, hcb]
    exact pickMin_assoc numCmpVal (fun _ _ => cmpKey_swap _ _)
      (fun h1 h2 => cmpKey_le_trans h1 h2) (fun h1 h2 => cmpKey_lt_trans h1 h2) a b c
  | str =>
    cases a <;> simp [family] at ha
    cases b <;> simp [family] at hb
    cases c <;> simp [family] at hc
    rename_i sa sb sc
    have hstr : ∀ x y : String, lessThan (.str x) (.str y) = (strCmp x y == .lt) := fun _ _ => rfl
    have h1 : (if lessThan (.str sb) (.str sa) then Value.str sb else Value.str sa) =
        Value.str (if strCmp sb sa == .lt then sb else sa) := by rw [hstr]; split <;> rfl
    have h2 : (if lessThan (.str sc) (.str sb) then Value.str sc else Value.str sb) =
        Value.str (if strCmp sc sb == .lt then sc else sb) := by rw [hstr]; split <;> rfl
    rw [h1, h2, hstr, hstr]
    have h' := pickMin_assoc strCmp strCmp_swap (fun h1 h2 => strCmp_le_trans h1 h2)
      (fun h1 h2 => strCmp_lt_trans h1 h2) sa sb sc
    have := congrArg Value.str h'
    simpa only [apply_ite Value.str] using this
  | bool =>
    cases a <;> simp [family] at ha
    cases b <;> simp [family] at hb
    cases c <;> simp [family] at hc
    rename_i ba bb bc
    cases ba <;> cases bb <;> cases bc <;> rfl

/-- Symmetric associativity of left-biased MAX within any single comparable family. -/
theorem lessThan_max_assoc {a b c : Value} {f : ValueFamily}
    (ha : a.family = some f) (hb : b.family = some f) (hc : c.family = some f) :
    (if lessThan (if lessThan a b then b else a) c then c else if lessThan a b then b else a) =
      (if lessThan a (if lessThan b c then c else b) then if lessThan b c then c else b else a) := by
  cases f with
  | num =>
    have hab := lessThan_num_eq ha hb
    have hbc := lessThan_num_eq hb hc
    have hfam1 : (if lessThan a b then b else a).family = some .num := by split <;> assumption
    have hfam2 : (if lessThan b c then c else b).family = some .num := by split <;> assumption
    rw [lessThan_num_eq hfam1 hc, lessThan_num_eq ha hfam2, hab, hbc]
    exact pickMax_assoc numCmpVal (fun _ _ => cmpKey_swap _ _)
      (fun h1 h2 => cmpKey_le_trans h1 h2) (fun h1 h2 => cmpKey_lt_trans h1 h2) a b c
  | str =>
    cases a <;> simp [family] at ha
    cases b <;> simp [family] at hb
    cases c <;> simp [family] at hc
    rename_i sa sb sc
    have hstr : ∀ x y : String, lessThan (.str x) (.str y) = (strCmp x y == .lt) := fun _ _ => rfl
    have h1 : (if lessThan (.str sa) (.str sb) then Value.str sb else Value.str sa) =
        Value.str (if strCmp sa sb == .lt then sb else sa) := by rw [hstr]; split <;> rfl
    have h2 : (if lessThan (.str sb) (.str sc) then Value.str sc else Value.str sb) =
        Value.str (if strCmp sb sc == .lt then sc else sb) := by rw [hstr]; split <;> rfl
    rw [h1, h2, hstr, hstr]
    have h' := pickMax_assoc strCmp strCmp_swap (fun h1 h2 => strCmp_le_trans h1 h2)
      (fun h1 h2 => strCmp_lt_trans h1 h2) sa sb sc
    have := congrArg Value.str h'
    simpa only [apply_ite Value.str] using this
  | bool =>
    cases a <;> simp [family] at ha
    cases b <;> simp [family] at hb
    cases c <;> simp [family] at hc
    rename_i ba bb bc
    cases ba <;> cases bb <;> cases bc <;> rfl

/-- On numbers, the ORDER BY order is the exact order of the numeric keys. -/
theorem sortCmp_num {x y : Value} {kx ky : Option Int} (hx : numKey x = some kx)
    (hy : numKey y = some ky) : sortCmp x y = cmpKey kx ky := by
  cases x <;> simp only [numKey, reduceCtorEq, Option.some.injEq] at hx <;> cases y <;>
    simp only [numKey, reduceCtorEq, Option.some.injEq] at hy <;> subst hx hy <;> rfl

/-- On numbers, `compare_ref` and the ORDER BY order agree: an ordered comparison of two
non-absent numbers holds exactly when `compare_values` orders them that way. -/
theorem compareRel_eq_sortCmp (rel : Rel) (hrel : rel ≠ .eq ∧ rel ≠ .ne) (a b : Value)
    {ka kb : Option Int} (ha : numKey a = some ka) (hb : numKey b = some kb) :
    compareRel rel a b = .ok (some (rel.holds (sortCmp a b))) := by
  obtain ⟨h1, h2⟩ := hrel
  cases a <;> simp only [numKey, reduceCtorEq] at ha <;> cases b <;>
    simp only [numKey, reduceCtorEq] at hb <;>
    cases rel <;> first | exact absurd rfl h1 | exact absurd rfl h2 | rfl

/-- Exact comparison makes `<` transitive across any mix of integers and floats:
`a < b` and `b <= c` give `a < c`. -/
theorem compareRel_lt_trans {a b c : Value} {ka kb kc : Option Int}
    (ha : numKey a = some ka) (hb : numKey b = some kb) (hc : numKey c = some kc)
    (hab : compareRel .lt a b = .ok (some true)) (hbc : compareRel .le b c = .ok (some true)) :
    compareRel .lt a c = .ok (some true) := by
  rw [compareRel_eq_sortCmp .lt (by decide) a b ha hb, sortCmp_num ha hb] at hab
  rw [compareRel_eq_sortCmp .le (by decide) b c hb hc, sortCmp_num hb hc] at hbc
  rw [compareRel_eq_sortCmp .lt (by decide) a c ha hc, sortCmp_num ha hc]
  simp only [Except.ok.injEq, Option.some.injEq, Rel.holds, beq_iff_eq, bne_iff_ne, ne_eq] at hab hbc ⊢
  exact cmpKey_lt_trans hab hbc

/-- The comparison that `compare_ref` performed before it was made exact: a mixed
Int/Float comparison rounded the integer to f32 first. -/
def compareOld (rel : Rel) (l r : Value) : Except EvalError Truth :=
  match l, r with
  | .int i, .float f => compareRel rel (.float (intToF32 i)) (.float f)
  | .float f, .int i => compareRel rel (.float f) (.float (intToF32 i))
  | _, _ => compareRel rel l r

/-- `16777216.0` as an f32 bit pattern. -/
def f2p24 : UInt32 := 0x4B800000

/-- The rounding comparison was not transitive: `16777216 < 16777217` and
`16777217 <= 16777216.0`, but not `16777216 < 16777216.0`. (16777217 = 2^24 + 1 is the first
integer an f32 cannot represent; it rounds to 2^24.) The exact comparison instead reports
`16777217 > 16777216.0`. -/
theorem compareOld_not_transitive :
    compareOld .lt (.int 16777216) (.int 16777217) = .ok (some true) ∧
    compareOld .le (.int 16777217) (.float f2p24) = .ok (some true) ∧
    compareOld .lt (.int 16777216) (.float f2p24) = .ok (some false) ∧
    compareRel .gt (.int 16777217) (.float f2p24) = .ok (some true) := by
  refine ⟨?_, ?_, ?_, ?_⟩ <;> rfl

/-- NULL and MISSING make every comparison UNKNOWN, before any type check. -/
theorem compareRel_absent (rel : Rel) (l r : Value) (h : l.isAbsent ∨ r.isAbsent) :
    compareRel rel l r = .ok none := by
  unfold compareRel
  rcases h with h | h <;> simp [h]

/-- Equality never fails: `=` and `!=` compare values of any two types. -/
theorem compareRel_eq_ok (l r : Value) : ∃ t, compareRel .eq l r = .ok t := by
  unfold compareRel
  split <;> exact ⟨_, rfl⟩

/-- MISSING takes precedence over NULL in arithmetic, and both absorb any other operand. -/
theorem arith_missing (op : ArithOp) (v : Value) :
    arith op .missing v = .ok .missing ∧ arith op v .missing = .ok .missing := by
  constructor <;> simp [arith]

/-- Checked arithmetic is exact when the result fits an i32, and overflows otherwise. -/
theorem arith_int_add (x y : Int) :
    arith .add (.int x) (.int y) = if inI32 (x + y) then .ok (.int (x + y)) else .error .numericOverflow := by
  simp only [arith, intOp]
  by_cases h : inI32 (x + y) <;> simp [h]

/-- Integer division by zero is NULL, not an error. -/
theorem arith_div_zero (x : Int) : arith .div (.int x) (.int 0) = .ok .null := by
  simp [arith]

/-- `i32::MIN / -1` is the only overflowing integer division. -/
theorem arith_div_overflow : arith .div (.int I32Min) (.int (-1)) = .error .numericOverflow := by
  rfl

end Logq
