import Logq.Truth

/-!
# Runtime values, comparison and arithmetic (`Int64 / Float64`)

A model of the scalar part of `common::types::Value` (`src/common/types.rs`) and of the
operations on it that a query evaluates row by row:

* unified numeric equality (`eqv`): `Int64(1) == Float64(1.0)` and `Int64(0) == Float64(0.0) ==
  Float64(-0.0)` share one canonical numeric key (`GKey.num`); all NaNs form one equality class
  sorting after `+∞`; `Int64` and `Float64` are compared by their exact mathematical values
  without rounding the integer to `f64` (`9007199254740993 != 9007199254740992.0`,
  `i64::MAX < 2^63`);
* `Relation::compare_ref` (`src/execution/types/expression.rs`), the six comparison operators of
  WHERE/HAVING/CASE: NULL or MISSING on either side gives UNKNOWN, `=`/`!=` use unified
  equality, ordered comparisons are defined on numbers and on strings and fail otherwise;
* `compare_values` (`src/execution/prefix_sort.rs`), the total order of ORDER BY, top-N,
  percentiles and MIN/MAX;
* the arithmetic functions of `src/functions/arithmetic.rs` with the NULL/MISSING policy of
  `FunctionDef::call` (`src/functions/registry.rs`);
* exact O(1) Rust numeric helpers (`f64ToExactI64`, `f64TruncToCheckedI64`, `cmpI64F64`),
  proved equivalent to the exact mathematical `NumKey` model (`f64ToExactI64_iff`, `cmpI64F64_eq`).

Floats are kept as their IEEE-754 binary64 bit patterns (`UInt64`). Everything that decides a
query's result through an order or equality — comparisons, sorting, grouping, DISTINCT, joins,
set operations, MIN/MAX — is defined here in pure Lean on those bits; only float *arithmetic*
(`+ - * /` on Float64, and the f64 accumulators of float SUM/AVG) uses Lean's native IEEE
binary64 operations (`Float`), which are the same correctly rounded operations Rust uses.

## Numbers are compared exactly

A finite binary64 number is `±m · 2^-1074` for a natural number `m` (`f64Mag`), so an integer
`i` is compared with a float through `i · 2^1074` (`intNumKey`). Rounding an `i64` to `f64`
first breaks transitivity at `2^53` (`compareOld_not_transitive`: `2^53 < 2^53 + 1` and
`2^53 + 1 ≤ 2^53.0`, yet not `2^53 < 2^53.0`) and conflates `i64::MAX` with `2^63`. Both
`compare_ref` and `compare_values` now compare exactly via `cmp_i64_f64` (`cmpI64F64_eq`),
making `<` transitive (`compareRel_lt_trans`) and agreeing with unified equality on all
non-absent values (`eqv_iff_sortCmp_eq`).
-/

namespace Logq

/-- The scalar runtime values that the reference model covers (`common::types::Value`
without DateTime, Host, HttpRequest, Object and Array). `int` holds an i64, `float` the bit
pattern of an f64. -/
inductive Value where
  | int (i : Int)
  | float (bits : UInt64)
  | bool (b : Bool)
  | str (s : String)
  | null
  | missing
  deriving Repr, Inhabited, DecidableEq

/-- Evaluation errors that a query in the reference fragment can raise
(`ExpressionError` in `src/execution/types/error.rs`, `AggregateError` in
`src/execution/types/aggregate.rs`). -/
inductive EvalError where
  | typeMismatch
  | invalidArguments
  | numericOverflow
  | invalidType
  /-- A scalar subquery produced a second row (`ExpressionError::SubqueryMultipleRows`). -/
  | subqueryRows
  /-- A scalar subquery's result does not have exactly one column
  (`ExpressionError::SubqueryColumns`). -/
  | subqueryColumns
  deriving Repr, DecidableEq, Inhabited

namespace Value

/-- The i64 range (`[-2^63, 2^63 - 1]`). -/
def I64Min : Int := -9223372036854775808
def I64Max : Int := 9223372036854775807

/-- Whether an integer fits an i64. -/
def inI64 (i : Int) : Bool := I64Min ≤ i && i ≤ I64Max

/-- NULL or MISSING. -/
def isAbsent : Value → Bool
  | .null | .missing => true
  | _ => false

/-! ## Float64 bit patterns -/

/-- The biased exponent field of an f64 (11 bits, 0..2047). -/
def f64Exp (b : UInt64) : Nat := ((b >>> 52) &&& 0x7FF).toNat

/-- The fraction field of an f64 (52 bits). -/
def f64Frac (b : UInt64) : Nat := (b &&& 0xFFFFFFFFFFFFF).toNat

/-- The sign bit of an f64. -/
def f64Sign (b : UInt64) : Bool := (b >>> 63) == 1

/-- `f64::is_nan`. -/
def f64IsNaN (b : UInt64) : Bool := f64Exp b == 2047 && f64Frac b != 0

/-- Whether an f64 is infinite. -/
def f64IsInf (b : UInt64) : Bool := f64Exp b == 2047 && f64Frac b == 0

/-- The magnitude of a finite f64 in units of `2^-1074` (the smallest subnormal): every finite
binary64 value is `±f64Mag b · 2^-1074` exactly. -/
def f64Mag (b : UInt64) : Nat :=
  if f64Exp b = 0 then f64Frac b else (2 ^ 52 + f64Frac b) * 2 ^ (f64Exp b - 1)

/-- `2^1074` as a `Nat`: an integer in the units of `f64Mag`. -/
def scale1074Nat : Nat := 2 ^ 1074

/-- `2^1074` as an `Int`. -/
def scale1074 : Int := (scale1074Nat : Int)

/-- Extended exact numeric key unifying `Int64` and `Float64`:
`-∞ < fin z < +∞ < nan`, where `fin z` represents `z · 2^-1074`.
`-0.0`, `0.0` and `Int(0)` all map to `.fin 0`; all NaNs map to `.nan`. -/
inductive NumKey where
  | negInf
  | fin (scaled : Int)
  | posInf
  | nan
  deriving DecidableEq, Repr, Inhabited

/-- The exact numeric key of an f64 bit pattern. -/
def f64NumKey (b : UInt64) : NumKey :=
  if f64IsNaN b then .nan
  else if f64IsInf b then (if f64Sign b then .negInf else .posInf)
  else .fin (if f64Sign b then -(f64Mag b : Int) else f64Mag b)

/-- The exact numeric key of an integer. -/
def intNumKey (i : Int) : NumKey := .fin (i * scale1074)

/-- Total order on extended numeric keys (`-∞ < finite < +∞ < NaN`, with all NaNs equal). -/
def cmpNumKey : NumKey → NumKey → Ordering
  | .nan, .nan => .eq
  | .nan, _ => .gt
  | _, .nan => .lt
  | .negInf, .negInf => .eq
  | .negInf, _ => .lt
  | _, .negInf => .gt
  | .posInf, .posInf => .eq
  | .posInf, _ => .gt
  | _, .posInf => .lt
  | .fin x, .fin y => compare x y

/-- The exact numeric order key of a value (`none` for non-numbers). -/
def numKey : Value → Option NumKey
  | .int i => some (intNumKey i)
  | .float b => some (f64NumKey b)
  | _ => none

/-! ## Exact O(1) Rust numeric helpers (modeled and verified against `NumKey`) -/

/-- Whether a binary64 value is finite and lies in `[-2^63, 2^63)` — the exact domain of
`f64` values whose truncation toward zero fits in `i64` (`MIN_I64_F64 <= f && f < MAX_I64_EXCL_F64`). -/
def f64InI64Range (b : UInt64) : Bool :=
  !f64IsNaN b && !f64IsInf b &&
    cmpNumKey (f64NumKey b) (intNumKey I64Min) != .lt &&
    cmpNumKey (f64NumKey b) (intNumKey (I64Max + 1)) == .lt

/-- Exact integer part of a finite binary64 truncated toward zero (`f.trunc() as i64` on
values in `[-2^63, 2^63)`). -/
def f64Trunc (b : UInt64) : Int :=
  let q : Int := (f64Mag b / scale1074Nat : Nat)
  if f64Sign b then -q else q

/-- Whether a finite binary64 has a non-zero fractional part (`f.trunc() != f`). -/
def f64HasFrac (b : UInt64) : Bool :=
  f64Mag b % scale1074Nat != 0

/-- Model of Rust's `f64_to_exact_i64`: returns `some i` iff `b` is a finite integral f64
inside `i64::MIN..=i64::MAX`. -/
def f64ToExactI64 (b : UInt64) : Option Int :=
  if f64InI64Range b && !f64HasFrac b then some (f64Trunc b) else none

/-- Model of Rust's `f64_trunc_to_checked_i64` (`CAST(f64 AS INT)`): truncates toward zero
and rejects non-finite or out-of-range values (never saturating). -/
def f64TruncToCheckedI64 (b : UInt64) : Option Int :=
  if f64InI64Range b then some (f64Trunc b) else none

/-- Model of Rust's O(1) `cmp_i64_f64(i, f)`: compares an `i64` with any `f64` without
rounding `i` to `f64`. -/
def cmpI64F64 (i : Int) (b : UInt64) : Ordering :=
  if f64IsNaN b then .lt
  else if cmpNumKey (f64NumKey b) (intNumKey I64Min) == .lt then .gt
  else if cmpNumKey (f64NumKey b) (intNumKey (I64Max + 1)) != .lt then .lt
  else
    let t := f64Trunc b
    match compare i t with
    | .lt => .lt
    | .gt => .gt
    | .eq =>
      if !f64HasFrac b then .eq
      else if f64Sign b then .gt else .lt

/-! ## Unified Equality -/

/-- The canonical key of a value under unified grouping/set equality (`group_key.rs` and
PartiQL §11.1.1): `Int64` and `Float64` share `.num (k : NumKey)` (`Int64(1) == Float64(1.0)`,
`Int64(0) == Float64(0.0) == Float64(-0.0)`, all NaNs collapse to `.num .nan`,
`Int64(2^53 + 1) != Float64(2^53.0)`), and `NULL` and `MISSING` unify to `.null`. -/
inductive GKey where
  | num (k : NumKey)
  | bool (b : Bool)
  | str (s : String)
  | null
  deriving DecidableEq, Repr

/-- The canonical key of a value. -/
def gkey : Value → GKey
  | .int i => .num (intNumKey i)
  | .float b => .num (f64NumKey b)
  | .bool b => .bool b
  | .str s => .str s
  | .null => .null
  | .missing => .null

/-- Coerce `MISSING` to `NULL` (PartiQL §11.1.1 for `GROUP BY` keys). -/
def coerceMissingToNull : Value → Value
  | .missing => .null
  | v => v

/-- Coercing `MISSING` to `NULL` preserves the canonical grouping key. -/
theorem gkey_coerceMissingToNull (v : Value) : gkey (coerceMissingToNull v) = gkey v := by
  cases v <;> rfl

/-- Unified equality on `Value` (`gkey a == gkey b`), unifying numeric `Int64`/`Float64`
and equating `NULL` with `MISSING` for grouping, `DISTINCT`, and set operations. -/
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

/-- Whether an ordering satisfies a relation. -/
def Rel.holds : Rel → Ordering → Bool
  | .lt, o => o == .lt
  | .le, o => o != .gt
  | .gt, o => o == .gt
  | .ge, o => o != .lt
  | .eq, o => o == .eq
  | .ne, o => o != .eq

/-- `Relation::compare_ref`: NULL or MISSING on either side gives UNKNOWN; `=` and `!=` are
unified equality (they never fail); `<`, `<=`, `>`, `>=` compare numbers exactly across Int64
and Float64 and strings by code points, and fail with a type mismatch for any other pair. -/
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
      | some a, some b => .ok (some (rel.holds (cmpNumKey a b)))
      | _, _ => .error .typeMismatch

/-! ## The total order of ORDER BY -/

/-- `type_rank` in `src/execution/prefix_sort.rs`. -/
def typeRank : Value → Nat
  | .bool _ => 1
  | .int _ | .float _ => 2
  | .str _ => 4
  | .null | .missing => 255

/-- `compare_values` (ascending): numbers compare exactly across Int64 and Float64 with NaN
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
      | some x, some y => cmpNumKey x y
      | _, _ => compare (typeRank a) (typeRank b)

/-- SQL `ORDER BY` direction with explicit NULL/MISSING placement
(`crate::execution::types::Ordering`). -/
inductive OrderDir where
  | asc
  | desc
  | ascNullsFirst
  | descNullsLast
  deriving DecidableEq, Repr, Inhabited

/-- `compare_values_ordered` (`src/execution/prefix_sort.rs`): applies `OrderDir` to `sortCmp`,
placing NULL/MISSING first or last independently of ascending/descending order. -/
def sortCmpDir (d : OrderDir) (a b : Value) : Ordering :=
  match d with
  | .asc => sortCmp a b
  | .desc => (sortCmp a b).swap
  | .ascNullsFirst =>
    if a.isAbsent && b.isAbsent then .eq
    else if a.isAbsent then .lt
    else if b.isAbsent then .gt
    else sortCmp a b
  | .descNullsLast =>
    if a.isAbsent && b.isAbsent then .eq
    else if a.isAbsent then .gt
    else if b.isAbsent then .lt
    else (sortCmp a b).swap

/-- `value_less_than` (`src/execution/types/accumulator/mod.rs`), the order of the MIN and MAX accumulators:
numbers exactly, strings, `false < true`; values of different families are incomparable. -/
def lessThan (a b : Value) : Bool :=
  match a, b with
  | .str x, .str y => strCmp x y == .lt
  | .bool x, .bool y => !x && y
  | _, _ =>
    match numKey a, numKey b with
    | some x, some y => cmpNumKey x y == .lt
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

/-- Round an integer to the nearest binary64 float, ties to even (Rust's `i as f64`),
as a 64-bit IEEE-754 bit pattern. Pure Lean, so that statements about it can be proved and
checked by evaluation. -/
def intToF64 (i : Int) : UInt64 :=
  let s : Nat := if i < 0 then 1 else 0
  let n := i.natAbs
  if n = 0 then 0 else
  let k := Nat.log2 n
  if k ≤ 52 then
    -- exact: n = 2^k + frac · 2^(k-52)
    UInt64.ofNat (s * 2 ^ 63 + (k + 1023) * 2 ^ 52 + (n - 2 ^ k) * 2 ^ (52 - k))
  else
    let sh := k - 52
    let q := n / 2 ^ sh
    let rem := n % 2 ^ sh
    let half := 2 ^ (sh - 1)
    let q' := if rem > half || (rem == half && q % 2 == 1) then q + 1 else q
    -- q' ∈ [2^52, 2^53]; a carry to 2^53 moves to the next binade
    let (q'', k') := if q' = 2 ^ 53 then (2 ^ 52, k + 1) else (q', k)
    UInt64.ofNat (s * 2 ^ 63 + (k' + 1023) * 2 ^ 52 + (q'' - 2 ^ 52))

/-- `ArithOp`: the five arithmetic functions `Plus`, `Minus`, `Times`, `Divide`, `Modulo`. -/
inductive ArithOp where
  | add | sub | mul | div | mod
  deriving Repr, DecidableEq, Inhabited

/-- Checked i64 arithmetic (`checked_add`, …); `None` is `NumericOverflow`. Integer division and
modulo by zero are NULL (handled by the caller); `checked_div` truncates toward zero and overflows
only for `i64::MIN / -1`, while `tmod` (`checked_rem.unwrap_or(0)`) never overflows
(`i64::MIN % -1 = 0`). -/
def intOp : ArithOp → Int → Int → Option Int
  | .add, a, b => let r := a + b; if inI64 r then some r else none
  | .sub, a, b => let r := a - b; if inI64 r then some r else none
  | .mul, a, b => let r := a * b; if inI64 r then some r else none
  | .div, a, b => let r := a.tdiv b; if inI64 r then some r else none
  | .mod, a, b => let r := a.tmod b; if inI64 r then some r else none

/-- Canonical quiet NaN bit pattern (`0x7FF8000000000000`). -/
def f64CanonicalNaN : UInt64 := 0x7FF8000000000000

/-- Re-encode a finite binary64 sign and exact magnitude `r` (in units of `2^-1074`, where `r` is
exact in binary64, as for IEEE-754 `fmod`) into IEEE-754 binary64 bits. -/
def f64FromMag (neg : Bool) (r : Nat) : UInt64 :=
  let s : Nat := if neg then 1 else 0
  if r = 0 then
    UInt64.ofNat (s * 2 ^ 63)
  else if r < 2 ^ 52 then
    UInt64.ofNat (s * 2 ^ 63 + r)
  else
    let k := Nat.log2 r
    let exp := k - 51
    let frac := (r / 2 ^ (k - 52)) - 2 ^ 52
    UInt64.ofNat (s * 2 ^ 63 + exp * 2 ^ 52 + frac)

/-- Pure-Lean IEEE-754 binary64 remainder (`fmod`, Rust's `f64::rem`):
* `NaN % y = x % NaN = ±∞ % y = x % ±0.0 = NaN`;
* finite `x % ±∞ = x` (preserving `-0.0`);
* for finite `x, y` with `y ≠ 0`, `fmod(x, y)` is mathematically exact in binary64 with magnitude
  `f64Mag x % f64Mag y` (in units of `2^-1074`) and sign `f64Sign x`. -/
def f64Rem (a b : UInt64) : UInt64 :=
  if f64IsNaN a || f64IsNaN b || f64IsInf a then f64CanonicalNaN
  else if f64IsInf b then a
  else
    let mb := f64Mag b
    if mb = 0 then f64CanonicalNaN
    else f64FromMag (f64Sign a) (f64Mag a % mb)

/-- IEEE binary64 arithmetic: `+ - * /` via Lean's native `Float` (the same correctly rounded
operations as Rust's `f64`), and `%` via exact pure-Lean IEEE-754 `fmod` (`f64Rem`). -/
def floatOp : ArithOp → UInt64 → UInt64 → UInt64
  | .add, a, b => (Float.ofBits a + Float.ofBits b).toBits
  | .sub, a, b => (Float.ofBits a - Float.ofBits b).toBits
  | .mul, a, b => (Float.ofBits a * Float.ofBits b).toBits
  | .div, a, b => (Float.ofBits a / Float.ofBits b).toBits
  | .mod, a, b => f64Rem a b

/-- `FunctionDef::call` with `NullHandling::Propagate` around the arithmetic functions: any
MISSING argument gives MISSING, otherwise any NULL gives NULL. Mixed Int64/Float64 arithmetic
rounds the integer to f64 first (`*a as f64 + b`). -/
def arith (op : ArithOp) (a b : Value) : Except EvalError Value :=
  if a == .missing || b == .missing then .ok .missing
  else if a == .null || b == .null then .ok .null
  else match a, b with
    | .int x, .int y =>
      if (op == .div || op == .mod) && y == 0 then .ok .null
      else match intOp op x y with
        | some r => .ok (.int r)
        | none => .error .numericOverflow
    | .float x, .float y => .ok (.float (floatOp op x y))
    | .int x, .float y => .ok (.float (floatOp op (intToF64 x) y))
    | .float x, .int y => .ok (.float (floatOp op x (intToF64 y)))
    | _, _ => .error .invalidArguments

/-- Unary `-` (`BuiltinKernel::Negate` in `src/functions/arithmetic.rs`): propagates MISSING
then NULL, checked-negates `Int64` (`i64::MIN` overflows), and flips the IEEE-754 sign bit of
`Float64` (preserving signed zero and NaN). -/
def neg : Value → Except EvalError Value
  | .missing => .ok .missing
  | .null => .ok .null
  | .int x => if inI64 (-x) then .ok (.int (-x)) else .error .numericOverflow
  | .float b => .ok (.float (b ^^^ (0x8000000000000000 : UInt64)))
  | _ => .error .invalidArguments

end Value

open Value

/-! ## Properties -/

/-- `cmpNumKey` returns `.eq` iff the two numeric keys are equal. -/
theorem cmpNumKey_eq_iff (a b : NumKey) : cmpNumKey a b = .eq ↔ a = b := by
  cases a <;> cases b <;> simp [cmpNumKey]

/-- The numeric key order is a total order: comparing in the other direction swaps the result. -/
theorem cmpNumKey_swap (a b : NumKey) : cmpNumKey b a = (cmpNumKey a b).swap := by
  cases a <;> cases b <;> simp only [cmpNumKey, Ordering.swap]
  exact (Int.compare_swap _ _).symm

/-- The numeric key order is transitive for `≤`. -/
theorem cmpNumKey_le_trans {a b c : NumKey} (h1 : cmpNumKey a b ≠ .gt) (h2 : cmpNumKey b c ≠ .gt) :
    cmpNumKey a c ≠ .gt := by
  cases a <;> cases b <;> cases c <;>
    simp only [cmpNumKey, ne_eq, reduceCtorEq, not_false_eq_true, not_true_eq_false] at h1 h2 ⊢
  rw [Int.compare_eq_gt] at h1 h2 ⊢
  omega

/-- The numeric key order is transitive for `<`. -/
theorem cmpNumKey_lt_trans {a b c : NumKey} (h1 : cmpNumKey a b = .lt) (h2 : cmpNumKey b c ≠ .gt) :
    cmpNumKey a c = .lt := by
  cases a <;> cases b <;> cases c <;>
    simp only [cmpNumKey, ne_eq, reduceCtorEq, not_false_eq_true, not_true_eq_false] at h1 h2 ⊢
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

theorem lexCmp_eq_iff : ∀ (as bs : List Nat), lexCmp as bs = .eq ↔ as = bs
  | [], [] => by simp [lexCmp]
  | [], _ :: _ => by simp [lexCmp]
  | _ :: _, [] => by simp [lexCmp]
  | a :: as, b :: bs => by
    simp only [lexCmp]
    rcases h : compare a b with _ | _ | _
    · have hne : a ≠ b := by rw [Nat.compare_eq_lt] at h; omega
      simp [hne]
    · rw [Nat.compare_eq_eq] at h; subst h
      simp [lexCmp_eq_iff as bs]
    · have hne : a ≠ b := by rw [Nat.compare_eq_gt] at h; omega
      simp [hne]

theorem strCmp_swap (a b : String) : strCmp b a = (strCmp a b).swap :=
  lexCmp_swap _ _

theorem strCmp_le_trans {a b c : String} (h1 : strCmp a b ≠ .gt) (h2 : strCmp b c ≠ .gt) :
    strCmp a c ≠ .gt :=
  lexCmp_le_trans h1 h2

theorem strCmp_lt_trans {a b c : String} (h1 : strCmp a b = .lt) (h2 : strCmp b c ≠ .gt) :
    strCmp a c = .lt :=
  lexCmp_lt_trans h1 h2

private theorem list_char_eq_of_map_toNat : ∀ {as bs : List Char},
    as.map Char.toNat = bs.map Char.toNat → as = bs
  | [], [], _ => rfl
  | a :: as, b :: bs, h => by
    simp only [List.map_cons, List.cons.injEq] at h
    have hab : a = b := Char.ext (UInt32.toNat_inj.mp h.1)
    rw [hab, list_char_eq_of_map_toNat h.2]

theorem strCmp_eq_iff (a b : String) : strCmp a b = .eq ↔ a = b := by
  unfold strCmp
  rw [lexCmp_eq_iff]
  constructor
  · intro h
    exact String.ext (list_char_eq_of_map_toNat h)
  · intro h; subst h; rfl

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

/-- Comparator agreeing with `lessThan` on numeric values (`Int64`/`Float64`). -/
private def numCmpVal (a b : Value) : Ordering :=
  cmpNumKey ((numKey a).getD .nan) ((numKey b).getD .nan)

private theorem lessThan_num_eq {a b : Value} (ha : a.family = some .num) (hb : b.family = some .num) :
    lessThan a b = (numCmpVal a b == .lt) := by
  cases a <;> cases b <;> simp_all [family, lessThan, numCmpVal, numKey]

/-- Within any single comparable family, left-biased MIN is associative (even across mixed
`Int64`/`Float64` ties, `-0.0`/`0.0`, and `NaN`). -/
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
    exact pickMin_assoc numCmpVal (fun _ _ => cmpNumKey_swap _ _)
      (fun h1 h2 => cmpNumKey_le_trans h1 h2) (fun h1 h2 => cmpNumKey_lt_trans h1 h2) a b c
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
    exact pickMax_assoc numCmpVal (fun _ _ => cmpNumKey_swap _ _)
      (fun h1 h2 => cmpNumKey_le_trans h1 h2) (fun h1 h2 => cmpNumKey_lt_trans h1 h2) a b c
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

/-- **Unified equality agrees with `sortCmp == .eq` on all non-absent values.**
With unified numeric keys (`Int64(1) == Float64(1.0)`), two non-absent values are equal under
`=` / `GROUP BY` / `DISTINCT` / `JOIN` / set ops iff `ORDER BY` considers them tied. -/
theorem eqv_iff_sortCmp_eq {a b : Value} (ha : a.isAbsent = false) (hb : b.isAbsent = false) :
    eqv a b = true ↔ sortCmp a b = .eq := by
  cases a <;> cases b <;> simp [isAbsent] at ha hb
  all_goals simp only [eqv, gkey, sortCmp, isAbsent, Bool.false_eq_true, Bool.and_self,
    ↓reduceIte, numKey, typeRank, beq_iff_eq, GKey.num.injEq, GKey.str.injEq, GKey.bool.injEq,
    reduceCtorEq, cmpNumKey_eq_iff, strCmp_eq_iff]
  all_goals try decide
  · rename_i x y; cases x <;> cases y <;> decide

/-- On numbers, the ORDER BY order is the exact order of the numeric keys. -/
theorem sortCmp_num {x y : Value} {kx ky : NumKey} (hx : numKey x = some kx)
    (hy : numKey y = some ky) : sortCmp x y = cmpNumKey kx ky := by
  cases x <;> simp only [numKey, reduceCtorEq, Option.some.injEq] at hx <;> cases y <;>
    simp only [numKey, reduceCtorEq, Option.some.injEq] at hy <;> subst hx hy <;> rfl

/-- On numbers, `compare_ref` and the ORDER BY order agree across ALL six relations
(`=`, `!=`, `<`, `<=`, `>`, `>=`), because numeric equality is unified with exact comparison. -/
theorem compareRel_eq_sortCmp (rel : Rel) (a b : Value)
    {ka kb : NumKey} (ha : numKey a = some ka) (hb : numKey b = some kb) :
    compareRel rel a b = .ok (some (rel.holds (sortCmp a b))) := by
  have ha0 : a.isAbsent = false := by cases a <;> simp [numKey] at ha <;> rfl
  have hb0 : b.isAbsent = false := by cases b <;> simp [numKey] at hb <;> rfl
  cases rel with
  | eq =>
    simp only [compareRel, ha0, hb0, Bool.or_self, Bool.false_eq_true, ↓reduceIte, Rel.holds]
    congr 2
    exact Bool.eq_iff_iff.mpr (by rw [eqv_iff_sortCmp_eq ha0 hb0, beq_iff_eq])
  | ne =>
    simp only [compareRel, ha0, hb0, Bool.or_self, Bool.false_eq_true, ↓reduceIte, Rel.holds]
    congr 2
    have h := eqv_iff_sortCmp_eq ha0 hb0
    cases heq : eqv a b <;> simp [heq] at h ⊢ <;> simp [h]
  | lt | le | gt | ge =>
    cases a <;> simp only [numKey, reduceCtorEq] at ha <;> cases b <;>
      simp only [numKey, reduceCtorEq] at hb <;> rfl

/-- Exact comparison makes `<` transitive across any mix of `Int64` and `Float64`:
`a < b` and `b <= c` give `a < c`. -/
theorem compareRel_lt_trans {a b c : Value} {ka kb kc : NumKey}
    (ha : numKey a = some ka) (hb : numKey b = some kb) (hc : numKey c = some kc)
    (hab : compareRel .lt a b = .ok (some true)) (hbc : compareRel .le b c = .ok (some true)) :
    compareRel .lt a c = .ok (some true) := by
  rw [compareRel_eq_sortCmp .lt a b ha hb, sortCmp_num ha hb] at hab
  rw [compareRel_eq_sortCmp .le b c hb hc, sortCmp_num hb hc] at hbc
  rw [compareRel_eq_sortCmp .lt a c ha hc, sortCmp_num ha hc]
  simp only [Except.ok.injEq, Option.some.injEq, Rel.holds, beq_iff_eq, bne_iff_ne, ne_eq] at hab hbc ⊢
  exact cmpNumKey_lt_trans hab hbc

/-! ## Correctness of the O(1) Rust `i64`/`f64` algorithms -/

private theorem f64NumKey_fin_iff (b : UInt64) :
    f64IsNaN b = false ∧ f64IsInf b = false ↔
      f64NumKey b = .fin (if f64Sign b then -(f64Mag b : Int) else f64Mag b) := by
  unfold f64NumKey
  cases hN : f64IsNaN b <;> cases hI : f64IsInf b
  · simp
  · simp; cases f64Sign b <;> simp
  · simp
  · simp

theorem scale1074Nat_pos : 0 < scale1074Nat := Nat.two_pow_pos 1074

theorem scale1074_pos : (0 : Int) < scale1074 :=
  Int.ofNat_lt.mpr scale1074Nat_pos

private theorem f64Mag_decomp (b : UInt64) :
    (f64Mag b : Int) = ((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 +
      ((f64Mag b % scale1074Nat : Nat) : Int) ∧
      0 ≤ ((f64Mag b % scale1074Nat : Nat) : Int) ∧
      ((f64Mag b % scale1074Nat : Nat) : Int) < scale1074 := by
  unfold scale1074
  have h := Nat.div_add_mod (f64Mag b) scale1074Nat
  have hlt : f64Mag b % scale1074Nat < scale1074Nat := Nat.mod_lt _ scale1074Nat_pos
  refine ⟨?_, Int.natCast_nonneg _, Int.ofNat_lt.mpr hlt⟩
  have h' : ((f64Mag b : Nat) : Int) =
      ((scale1074Nat * (f64Mag b / scale1074Nat) + f64Mag b % scale1074Nat : Nat) : Int) :=
    congrArg Int.ofNat h.symm
  rw [Int.natCast_add, Int.natCast_mul, Int.mul_comm] at h'
  exact h'

/-- **Rust's `f64_trunc_to_checked_i64` always produces an `i64`.** -/
theorem f64TruncToCheckedI64_inI64 (b : UInt64) (i : Int)
    (h : f64TruncToCheckedI64 b = some i) : inI64 i = true := by
  unfold f64TruncToCheckedI64 f64InI64Range at h
  by_cases hr : (!f64IsNaN b && !f64IsInf b &&
      cmpNumKey (f64NumKey b) (intNumKey I64Min) != .lt &&
      cmpNumKey (f64NumKey b) (intNumKey (I64Max + 1)) == .lt) = true
  · simp only [hr, ↓reduceIte, Option.some.injEq] at h
    subst h
    simp only [Bool.and_eq_true, Bool.not_eq_true', bne_iff_ne, ne_eq, beq_iff_eq] at hr
    obtain ⟨⟨⟨hN, hI⟩, hlo⟩, hhi⟩ := hr
    have hkey : f64NumKey b = .fin (if f64Sign b then -(f64Mag b : Int) else f64Mag b) :=
      (f64NumKey_fin_iff b).1 ⟨hN, hI⟩
    rw [hkey] at hlo hhi
    simp only [intNumKey, cmpNumKey] at hlo hhi
    rw [Int.compare_eq_lt] at hlo hhi
    obtain ⟨hdec, hr0, hrlt⟩ := f64Mag_decomp b
    have hS : (0 : Int) < scale1074 := scale1074_pos
    unfold f64Trunc inI64
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    cases hs : f64Sign b
    · simp only [hs, Bool.false_eq_true, ↓reduceIte] at hlo hhi ⊢
      have hq0 : (0 : Int) ≤ ((f64Mag b / scale1074Nat : Nat) : Int) := Int.natCast_nonneg _
      have h1 : I64Min ≤ ((f64Mag b / scale1074Nat : Nat) : Int) := by unfold I64Min; omega
      have h2 : ((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 < (I64Max + 1) * scale1074 := by
        omega
      have h3 : ((f64Mag b / scale1074Nat : Nat) : Int) < I64Max + 1 := by
        apply Classical.byContradiction
        intro hge
        have hmul : (I64Max + 1) * scale1074 ≤ ((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 :=
          Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
        omega
      omega
    · simp only [hs, ↓reduceIte] at hlo hhi ⊢
      have hq0 : (0 : Int) ≤ ((f64Mag b / scale1074Nat : Nat) : Int) := Int.natCast_nonneg _
      have h2 : -((f64Mag b / scale1074Nat : Nat) : Int) ≤ I64Max := by unfold I64Max; omega
      have h1 : I64Min * scale1074 ≤ -((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 := by
        have : -(((f64Mag b / scale1074Nat : Nat) : Int) * scale1074) =
            -((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 := by rw [Int.neg_mul]
        omega
      have h3 : I64Min ≤ -((f64Mag b / scale1074Nat : Nat) : Int) := by
        apply Classical.byContradiction
        intro hlt'
        have hmul : -((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 < I64Min * scale1074 :=
          Int.mul_lt_mul_of_pos_right (show -((f64Mag b / scale1074Nat : Nat) : Int) < I64Min by omega) hS
        omega
      omega
  · simp [hr] at h

/-- **Rust's `f64_to_exact_i64` is exact:** for any `i64` value `i`, `f64ToExactI64 b = some i`
holds iff `b` represents the exact same mathematical number as `i`. -/
theorem f64ToExactI64_iff (i : Int) (b : UInt64) (hi : inI64 i = true) :
    f64ToExactI64 b = some i ↔ f64NumKey b = intNumKey i := by
  have hS : (0 : Int) < scale1074 := scale1074_pos
  obtain ⟨hdec, hr0, hrlt⟩ := f64Mag_decomp b
  simp only [inI64, Bool.and_eq_true, decide_eq_true_eq] at hi
  constructor
  · intro h
    unfold f64ToExactI64 f64InI64Range f64HasFrac at h
    by_cases hc : ((!f64IsNaN b && !f64IsInf b &&
        cmpNumKey (f64NumKey b) (intNumKey I64Min) != .lt &&
        cmpNumKey (f64NumKey b) (intNumKey (I64Max + 1)) == .lt) &&
        !(f64Mag b % scale1074Nat != 0)) = true
    · simp only [hc, ↓reduceIte, Option.some.injEq] at h
      subst h
      simp only [Bool.and_eq_true, Bool.not_eq_true', bne_iff_ne, ne_eq, beq_iff_eq,
        bne_eq_false_iff_eq] at hc
      obtain ⟨⟨⟨⟨hN, hI⟩, _⟩, _⟩, hmod⟩ := hc
      have hkey : f64NumKey b = .fin (if f64Sign b then -(f64Mag b : Int) else f64Mag b) :=
        (f64NumKey_fin_iff b).1 ⟨hN, hI⟩
      rw [hkey, intNumKey, f64Trunc]
      have hmod0 : ((f64Mag b % scale1074Nat : Nat) : Int) = 0 := by rw [hmod]; rfl
      cases f64Sign b <;> simp only [↓reduceIte, Bool.false_eq_true, NumKey.fin.injEq]
      · omega
      · rw [Int.neg_mul]; omega
    · simp [hc] at h
  · intro heq
    have hNI : f64IsNaN b = false ∧ f64IsInf b = false := by
      unfold f64NumKey intNumKey at heq
      cases hN : f64IsNaN b <;> cases hI : f64IsInf b
      · exact ⟨rfl, rfl⟩
      · simp only [hN, hI, Bool.false_eq_true, ↓reduceIte] at heq
        cases hs : f64Sign b <;> simp [hs] at heq
      · simp [hN] at heq
      · simp [hN] at heq
    have hkey := (f64NumKey_fin_iff b).1 hNI
    have hval : (if f64Sign b then -(f64Mag b : Int) else (f64Mag b : Int)) = i * scale1074 := by
      rw [hkey, intNumKey] at heq
      exact NumKey.fin.inj heq
    have hrange : f64InI64Range b = true := by
      unfold f64InI64Range
      rw [hNI.1, hNI.2, heq]
      simp only [intNumKey, cmpNumKey, Bool.not_false, Bool.true_and, Bool.and_eq_true,
        bne_iff_ne, ne_eq, beq_iff_eq, Int.compare_eq_lt]
      constructor
      · intro hlt
        have := Int.mul_le_mul_of_nonneg_right hi.1 (Int.le_of_lt hS)
        omega
      · exact Int.mul_lt_mul_of_pos_right (show i < I64Max + 1 by omega) hS
    have hmod0 : f64Mag b % scale1074Nat = 0 := by
      have hrem : ((f64Mag b % scale1074Nat : Nat) : Int) = 0 := by
        cases hs : f64Sign b
        · simp only [hs, Bool.false_eq_true, ↓reduceIte] at hval
          have hdiff : (i - ((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 =
              ((f64Mag b % scale1074Nat : Nat) : Int) := by rw [Int.sub_mul]; omega
          by_cases hd : i - ((f64Mag b / scale1074Nat : Nat) : Int) = 0
          · rw [hd, Int.zero_mul] at hdiff; omega
          · by_cases hpos : 0 < i - ((f64Mag b / scale1074Nat : Nat) : Int)
            · have : 1 * scale1074 ≤ (i - ((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 :=
                Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
              omega
            · have : (i - ((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 ≤ (-1) * scale1074 :=
                Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
              omega
        · simp only [hs, ↓reduceIte] at hval
          have hdiff : (-i - ((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 =
              ((f64Mag b % scale1074Nat : Nat) : Int) := by rw [Int.sub_mul, Int.neg_mul]; omega
          by_cases hd : -i - ((f64Mag b / scale1074Nat : Nat) : Int) = 0
          · rw [hd, Int.zero_mul] at hdiff; omega
          · by_cases hpos : 0 < -i - ((f64Mag b / scale1074Nat : Nat) : Int)
            · have : 1 * scale1074 ≤ (-i - ((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 :=
                Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
              omega
            · have : (-i - ((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 ≤ (-1) * scale1074 :=
                Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
              omega
      exact_mod_cast hrem
    have htrunc : f64Trunc b = i := by
      unfold f64Trunc
      have hmodI : ((f64Mag b % scale1074Nat : Nat) : Int) = 0 := by rw [hmod0]; rfl
      cases hs : f64Sign b
      · simp only [hs, Bool.false_eq_true, ↓reduceIte] at hval ⊢
        have hmul : ((f64Mag b / scale1074Nat : Nat) : Int) * scale1074 = i * scale1074 := by omega
        exact Int.eq_of_mul_eq_mul_right (by omega) hmul
      · simp only [hs, ↓reduceIte] at hval ⊢
        have hmul : (-((f64Mag b / scale1074Nat : Nat) : Int)) * scale1074 = i * scale1074 := by
          rw [Int.neg_mul]; omega
        exact Int.eq_of_mul_eq_mul_right (by omega) hmul
    unfold f64ToExactI64 f64HasFrac
    simp [hrange, hmod0, htrunc]

/-- **Rust's O(1) `cmp_i64_f64` equals exact mathematical comparison** for every `i64` and every
`f64` (including `±2^53 ± 1`, `i64::MAX` vs `2^63`, `i64::MIN`, `-0.0`, `±∞`, `NaN`). -/
theorem cmpI64F64_eq (i : Int) (b : UInt64) (hi : inI64 i = true) :
    cmpI64F64 i b = cmpNumKey (intNumKey i) (f64NumKey b) := by
  have hS : (0 : Int) < scale1074 := scale1074_pos
  simp only [inI64, Bool.and_eq_true, decide_eq_true_eq] at hi
  unfold cmpI64F64
  cases hN : f64IsNaN b
  · simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hlo : (cmpNumKey (f64NumKey b) (intNumKey I64Min) == .lt) = true
    · simp only [hlo, ↓reduceIte]
      rw [beq_iff_eq] at hlo
      have hle : cmpNumKey (intNumKey I64Min) (intNumKey i) ≠ .gt := by
        simp only [intNumKey, cmpNumKey, ne_eq, Int.compare_eq_gt]
        have := Int.mul_le_mul_of_nonneg_right hi.1 (Int.le_of_lt hS)
        omega
      have hlt : cmpNumKey (f64NumKey b) (intNumKey i) = .lt := cmpNumKey_lt_trans hlo hle
      rw [cmpNumKey_swap, hlt]; rfl
    · simp only [hlo, Bool.false_eq_true, ↓reduceIte]
      by_cases hhi : (cmpNumKey (f64NumKey b) (intNumKey (I64Max + 1)) != .lt) = true
      · simp only [hhi, ↓reduceIte]
        have hge : cmpNumKey (intNumKey (I64Max + 1)) (f64NumKey b) ≠ .gt := by
          rw [cmpNumKey_swap]
          simp only [bne_iff_ne, ne_eq] at hhi
          cases h : cmpNumKey (f64NumKey b) (intNumKey (I64Max + 1)) <;> simp_all [Ordering.swap]
        have hlt1 : cmpNumKey (intNumKey i) (intNumKey (I64Max + 1)) = .lt := by
          simp only [intNumKey, cmpNumKey, Int.compare_eq_lt]
          exact Int.mul_lt_mul_of_pos_right (show i < I64Max + 1 by omega) hS
        exact (cmpNumKey_lt_trans hlt1 hge).symm
      · simp only [hhi, Bool.false_eq_true, ↓reduceIte]
        have hI : f64IsInf b = false := by
          cases hInf : f64IsInf b
          · rfl
          · exfalso
            have hk : f64NumKey b = if f64Sign b then .negInf else .posInf := by
              unfold f64NumKey; simp [hN, hInf]
            cases hs : f64Sign b <;> simp [hk, hs, intNumKey, cmpNumKey] at hlo hhi
        have hkey := (f64NumKey_fin_iff b).1 ⟨hN, hI⟩
        rw [hkey]
        simp only [intNumKey, cmpNumKey]
        obtain ⟨hdec, hr0, hrlt⟩ := f64Mag_decomp b
        unfold f64Trunc f64HasFrac
        let q : Int := ((f64Mag b / scale1074Nat : Nat) : Int)
        let r : Int := ((f64Mag b % scale1074Nat : Nat) : Int)
        have hdec' : (f64Mag b : Int) = q * scale1074 + r := hdec
        have hr0' : 0 ≤ r := hr0
        have hrlt' : r < scale1074 := hrlt
        have hne_iff : (f64Mag b % scale1074Nat != 0) = true ↔ r ≠ 0 := by
          simp only [bne_iff_ne, ne_eq, r]
          constructor <;> intro h <;> exact_mod_cast h
        cases hs : f64Sign b
        · simp only [Bool.false_eq_true, ↓reduceIte]
          change (match compare i q with
            | .lt => .lt | .gt => .gt | .eq => if !(f64Mag b % scale1074Nat != 0) then .eq else .lt) =
            compare (i * scale1074) (f64Mag b : Int)
          rcases hcmp : compare i q with _ | _ | _
          · rw [Int.compare_eq_lt] at hcmp
            have hmul : i * scale1074 ≤ (q - 1) * scale1074 :=
              Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
            rw [Int.sub_mul, Int.one_mul] at hmul
            exact (Int.compare_eq_lt.mpr (by omega)).symm
          · rw [Int.compare_eq_eq] at hcmp; subst hcmp
            by_cases hr : r = 0
            · have hbf : (f64Mag b % scale1074Nat != 0) = false := by
                cases hb : (f64Mag b % scale1074Nat != 0)
                · rfl
                · exact absurd hr (hne_iff.1 hb)
              simp only [hbf, Bool.not_false, ↓reduceIte]
              exact (Int.compare_eq_eq.mpr (by omega)).symm
            · have hbt : (f64Mag b % scale1074Nat != 0) = true := hne_iff.2 hr
              simp only [hbt, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
              exact (Int.compare_eq_lt.mpr (by omega)).symm
          · rw [Int.compare_eq_gt] at hcmp
            have hmul : (q + 1) * scale1074 ≤ i * scale1074 :=
              Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
            rw [Int.add_mul, Int.one_mul] at hmul
            exact (Int.compare_eq_gt.mpr (by omega)).symm
        · simp only [↓reduceIte]
          change (match compare i (-q) with
            | .lt => .lt | .gt => .gt | .eq => if !(f64Mag b % scale1074Nat != 0) then .eq else .gt) =
            compare (i * scale1074) (-(f64Mag b : Int))
          rcases hcmp : compare i (-q) with _ | _ | _
          · rw [Int.compare_eq_lt] at hcmp
            have hmul : i * scale1074 ≤ (-q - 1) * scale1074 :=
              Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
            rw [Int.sub_mul, Int.neg_mul, Int.one_mul] at hmul
            exact (Int.compare_eq_lt.mpr (by omega)).symm
          · rw [Int.compare_eq_eq] at hcmp; subst hcmp
            rw [Int.neg_mul]
            by_cases hr : r = 0
            · have hbf : (f64Mag b % scale1074Nat != 0) = false := by
                cases hb : (f64Mag b % scale1074Nat != 0)
                · rfl
                · exact absurd hr (hne_iff.1 hb)
              simp only [hbf, Bool.not_false, ↓reduceIte]
              exact (Int.compare_eq_eq.mpr (by omega)).symm
            · have hbt : (f64Mag b % scale1074Nat != 0) = true := hne_iff.2 hr
              simp only [hbt, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
              exact (Int.compare_eq_gt.mpr (by omega)).symm
          · rw [Int.compare_eq_gt] at hcmp
            have hmul : (-q + 1) * scale1074 ≤ i * scale1074 :=
              Int.mul_le_mul_of_nonneg_right (by omega) (by omega)
            rw [Int.add_mul, Int.neg_mul, Int.one_mul] at hmul
            exact (Int.compare_eq_gt.mpr (by omega)).symm
  · have hkey : f64NumKey b = .nan := by unfold f64NumKey; simp [hN]
    simp [hkey, intNumKey, cmpNumKey]

/-! ## Counterexample at `2^53` and `2^63` boundaries -/

/-- The unsound rounding comparison that rounds an `Int64` to `f64` first before comparing. -/
def compareOld (rel : Rel) (l r : Value) : Except EvalError Truth :=
  match l, r with
  | .int i, .float f => compareRel rel (.float (intToF64 i)) (.float f)
  | .float f, .int i => compareRel rel (.float f) (.float (intToF64 i))
  | _, _ => compareRel rel l r

/-- `9007199254740992.0` (`2^53`) as an f64 bit pattern. -/
def f2p53 : UInt64 := 0x4340000000000000

/-- `9223372036854775808.0` (`2^63`) as an f64 bit pattern. -/
def f2p63 : UInt64 := 0x43E0000000000000

private theorem f64NumKey_pow2 (b : UInt64) (e : Nat)
    (hN : f64IsNaN b = false) (hI : f64IsInf b = false) (hs : f64Sign b = false)
    (he : f64Exp b = e) (hf : f64Frac b = 0) (hne : e ≠ 0) (hge : 1023 ≤ e) :
    f64NumKey b = intNumKey ((2 ^ (e - 1023) : Nat) : Int) := by
  unfold f64NumKey f64Mag intNumKey scale1074 scale1074Nat
  rw [hN, hI, hs, he, hf]
  simp only [Bool.false_eq_true, ↓reduceIte, hne, Nat.add_zero, NumKey.fin.injEq]
  have hnat : 2 ^ 52 * 2 ^ (e - 1) = 2 ^ (e - 1023) * 2 ^ 1074 := by
    rw [← Nat.pow_add, ← Nat.pow_add]
    exact congrArg (2 ^ ·) (by omega)
  have h' : ((2 ^ 52 * 2 ^ (e - 1) : Nat) : Int) = ((2 ^ (e - 1023) * 2 ^ 1074 : Nat) : Int) :=
    congrArg Int.ofNat hnat
  rw [Int.natCast_mul] at h'
  exact h'

theorem f64NumKey_f2p53 : f64NumKey f2p53 = intNumKey 9007199254740992 := by
  have := f64NumKey_pow2 f2p53 1076 (by decide) (by decide) (by decide) (by decide) (by decide) (by decide) (by decide)
  exact this

theorem f64NumKey_f2p63 : f64NumKey f2p63 = intNumKey (I64Max + 1) := by
  have := f64NumKey_pow2 f2p63 1086 (by decide) (by decide) (by decide) (by decide) (by decide) (by decide) (by decide)
  exact this

private theorem compare_mul_scale_lt {a b : Int} (h : a < b) :
    compare (a * scale1074) (b * scale1074) = .lt :=
  Int.compare_eq_lt.mpr (Int.mul_lt_mul_of_pos_right h scale1074_pos)

private theorem compare_mul_scale_gt {a b : Int} (h : b < a) :
    compare (a * scale1074) (b * scale1074) = .gt :=
  Int.compare_eq_gt.mpr (Int.mul_lt_mul_of_pos_right h scale1074_pos)

private theorem intNumKey_ne_of_ne {a b : Int} (h : a ≠ b) :
    intNumKey a ≠ intNumKey b := by
  intro heq
  simp only [intNumKey, NumKey.fin.injEq] at heq
  exact h (Int.eq_of_mul_eq_mul_right (Int.ne_of_gt scale1074_pos) heq)

/-- Rounding `i64` to `f64` breaks transitivity at `2^53` (`2^53 < 2^53 + 1` and
`2^53 + 1 <= 2^53.0`, yet not `2^53 < 2^53.0`) and conflates `i64::MAX` with `2^63`.
Exact comparison reports `2^53 + 1 > 2^53.0`, `2^53 + 1 != 2^53.0`, `2^53 == 2^53.0`,
and `i64::MAX < 2^63`. -/
theorem compareOld_not_transitive :
    compareOld .lt (.int 9007199254740992) (.int 9007199254740993) = .ok (some true) ∧
    compareOld .le (.int 9007199254740993) (.float f2p53) = .ok (some true) ∧
    compareOld .lt (.int 9007199254740992) (.float f2p53) = .ok (some false) ∧
    compareRel .gt (.int 9007199254740993) (.float f2p53) = .ok (some true) ∧
    compareRel .eq (.int 9007199254740993) (.float f2p53) = .ok (some false) ∧
    compareRel .eq (.int 9007199254740992) (.float f2p53) = .ok (some true) ∧
    compareRel .lt (.int I64Max) (.float f2p63) = .ok (some true) := by
  have hr1 : intToF64 9007199254740993 = f2p53 := by decide
  have hr2 : intToF64 9007199254740992 = f2p53 := by decide
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [compareOld, compareRel, isAbsent, numKey, intNumKey, cmpNumKey, Rel.holds,
      compare_mul_scale_lt (by decide : (9007199254740992 : Int) < 9007199254740993)]
  · simp [compareOld, hr1, compareRel, isAbsent, numKey, f64NumKey_f2p53, intNumKey, cmpNumKey, Rel.holds]
  · simp [compareOld, hr2, compareRel, isAbsent, numKey, f64NumKey_f2p53, intNumKey, cmpNumKey, Rel.holds]
  · simp [compareRel, isAbsent, numKey, f64NumKey_f2p53, intNumKey, cmpNumKey, Rel.holds,
      compare_mul_scale_gt (by decide : (9007199254740992 : Int) < 9007199254740993)]
  · have hne : intNumKey 9007199254740993 ≠ intNumKey 9007199254740992 :=
      intNumKey_ne_of_ne (by decide)
    simp [compareRel, isAbsent, eqv, gkey, f64NumKey_f2p53, beq_eq_false_iff_ne, hne]
  · simp [compareRel, isAbsent, eqv, gkey, f64NumKey_f2p53]
  · simp [compareRel, isAbsent, numKey, f64NumKey_f2p63, intNumKey, cmpNumKey, Rel.holds,
      compare_mul_scale_lt (by decide : I64Max < I64Max + 1)]

/-- NULL and MISSING make every comparison UNKNOWN, before any type check. -/
theorem compareRel_absent (rel : Rel) (l r : Value) (h : l.isAbsent ∨ r.isAbsent) :
    compareRel rel l r = .ok none := by
  unfold compareRel
  rcases h with h | h <;> simp [h]

/-- Equality never fails: `=` and `!=` compare values of any two types. -/
theorem compareRel_eq_ok (l r : Value) : ∃ t, compareRel .eq l r = .ok t := by
  unfold compareRel
  split <;> exact ⟨_, rfl⟩

/-- Comparing an integer against any numeric or absent value succeeds for every comparison
operator (`=`, `!=`, `<`, `<=`, `>`, `>=`), justifying `HAVING` pushdown alongside
`COUNT(*) > k` (`push_having_below_groupby` in `src/logical/optimizer.rs`). -/
theorem compareRel_int_numeric_ok (rel : Rel) (n : Int) (c : Value)
    (hc : (∃ m, c = .int m) ∨ (∃ f, c = .float f) ∨ c.isAbsent = true) :
    (∃ t, compareRel rel (.int n) c = .ok t) ∧ (∃ t, compareRel rel c (.int n) = .ok t) := by
  rcases hc with ⟨m, rfl⟩ | ⟨f, rfl⟩ | habs
  · constructor <;> cases rel <;> exact ⟨_, rfl⟩
  · constructor <;> cases rel <;> exact ⟨_, rfl⟩
  · exact ⟨⟨none, compareRel_absent rel (.int n) c (Or.inr habs)⟩,
           ⟨none, compareRel_absent rel c (.int n) (Or.inl habs)⟩⟩

/-- MISSING takes precedence over NULL in arithmetic, and both absorb any other operand. -/
theorem arith_missing (op : ArithOp) (v : Value) :
    arith op .missing v = .ok .missing ∧ arith op v .missing = .ok .missing := by
  constructor <;> simp [arith]

/-- Checked arithmetic is exact when the result fits an i64, and overflows otherwise. -/
theorem arith_int_add (x y : Int) :
    arith .add (.int x) (.int y) = if inI64 (x + y) then .ok (.int (x + y)) else .error .numericOverflow := by
  simp only [arith, intOp]
  by_cases h : inI64 (x + y) <;> simp [h]

/-- Integer division by zero is NULL, not an error. -/
theorem arith_div_zero (x : Int) : arith .div (.int x) (.int 0) = .ok .null := by
  simp [arith]

/-- `i64::MIN / -1` is the only overflowing integer division. -/
theorem arith_div_overflow : arith .div (.int I64Min) (.int (-1)) = .error .numericOverflow := by
  rfl

/-- Integer modulo by zero is NULL, not an error. -/
theorem arith_mod_zero (x : Int) : arith .mod (.int x) (.int 0) = .ok .null := by
  simp [arith]

/-- `i64::MIN % -1` is mathematically `0` (whereas hardware signed remainder traps and
`i64::checked_rem` returns `None`). -/
theorem arith_mod_min_neg1 : arith .mod (.int I64Min) (.int (-1)) = .ok (.int 0) := by
  rfl

/-- Truncated integer remainder never leaves the `i64` range when the dividend is in `i64`. -/
theorem inI64_tmod {x : Int} (hx : inI64 x = true) (y : Int) : inI64 (x.tmod y) = true := by
  unfold inI64 at hx ⊢
  simp only [Bool.and_eq_true, decide_eq_true_eq] at hx ⊢
  cases x with
  | ofNat m =>
    have hmod : Int.tmod (Int.ofNat m) y = ((m % y.natAbs : Nat) : Int) := by
      cases y <;> rfl
    rw [hmod]
    have hle : ((m % y.natAbs : Nat) : Int) ≤ (m : Int) := Int.ofNat_le.mpr (Nat.mod_le m y.natAbs)
    have h0 : I64Min ≤ 0 := by decide
    have hx' : (m : Int) ≤ I64Max := hx.2
    omega
  | negSucc m =>
    have hmod : Int.tmod (Int.negSucc m) y = -(((m + 1) % y.natAbs : Nat) : Int) := by
      cases y <;> rfl
    rw [hmod]
    have hle : (((m + 1) % y.natAbs : Nat) : Int) ≤ ((m + 1 : Nat) : Int) :=
      Int.ofNat_le.mpr (Nat.mod_le (m + 1) y.natAbs)
    have h0 : (0 : Int) ≤ I64Max := by decide
    have hx' : I64Min ≤ -((m + 1 : Nat) : Int) := hx.1
    omega

/-- **Integer modulo never overflows**: for any `i64` dividend `x` and non-zero divisor `y`,
`arith .mod (.int x) (.int y)` always succeeds with `.ok (.int (x.tmod y))` (justifying the
batch `Int64` modulo kernel skipping the overflow pass). -/
theorem arith_mod_no_overflow {x : Int} (hx : inI64 x = true) (y : Int) (hy : y ≠ 0) :
    arith .mod (.int x) (.int y) = .ok (.int (x.tmod y)) := by
  have hy0 : (y == 0) = false := beq_false_of_ne hy
  simp [arith, intOp, hy0, inI64_tmod hx y]

/-- Unary negation of `i64::MIN` overflows. -/
theorem neg_int_min : Value.neg (.int I64Min) = .error .numericOverflow := rfl

theorem sortCmp_refl (a : Value) : sortCmp a a = .eq := by
  cases a with
  | int x =>
    simp only [sortCmp, isAbsent, numKey, Bool.and_self, Bool.false_eq_true, ite_false]
    exact (cmpNumKey_eq_iff _ _).mpr rfl
  | float b =>
    simp only [sortCmp, isAbsent, numKey, Bool.and_self, Bool.false_eq_true, ite_false]
    exact (cmpNumKey_eq_iff _ _).mpr rfl
  | str s => exact (strCmp_eq_iff s s).mpr rfl
  | bool b => cases b <;> rfl
  | null => rfl
  | missing => rfl

theorem sortCmp_swap (a b : Value) : sortCmp b a = (sortCmp a b).swap := by
  cases a <;> cases b <;>
    simp only [sortCmp, isAbsent, numKey, typeRank, Bool.and_self, Bool.and_false,
      Bool.false_and, Bool.false_eq_true, ite_true, ite_false]
  all_goals first | rfl | exact cmpNumKey_swap _ _ | exact strCmp_swap _ _ | (rename_i x y; cases x <;> cases y <;> rfl)

/-- Every `OrderDir` (`ASC`, `DESC`, `ASC NULLS FIRST`, `DESC NULLS LAST`) is reflexive. -/
theorem sortCmpDir_refl (d : OrderDir) (a : Value) : sortCmpDir d a a = .eq := by
  cases d with
  | asc => exact sortCmp_refl a
  | desc => simp [sortCmpDir, sortCmp_refl]
  | ascNullsFirst =>
    simp only [sortCmpDir]
    cases a.isAbsent <;> simp [sortCmp_refl]
  | descNullsLast =>
    simp only [sortCmpDir]
    cases a.isAbsent <;> simp [sortCmp_refl]

/-- Every `OrderDir` (`ASC`, `DESC`, `ASC NULLS FIRST`, `DESC NULLS LAST`) is swap-antisymmetric. -/
theorem sortCmpDir_swap (d : OrderDir) (a b : Value) : sortCmpDir d b a = (sortCmpDir d a b).swap := by
  cases d with
  | asc => exact sortCmp_swap a b
  | desc => simp only [sortCmpDir]; rw [sortCmp_swap]
  | ascNullsFirst =>
    simp only [sortCmpDir]
    cases a.isAbsent <;> cases b.isAbsent <;>
      simp only [Bool.and_self, Bool.and_false, Bool.false_and, Bool.false_eq_true, ite_true, ite_false]
    · exact sortCmp_swap a b
    all_goals rfl
  | descNullsLast =>
    simp only [sortCmpDir]
    cases a.isAbsent <;> cases b.isAbsent <;>
      simp only [Bool.and_self, Bool.and_false, Bool.false_and, Bool.false_eq_true, ite_true, ite_false]
    · rw [sortCmp_swap]
    all_goals rfl

end Logq
