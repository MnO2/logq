import Logq.Truth
import Logq.Formula
import Logq.Value
import Logq.Aggregate
import Logq.GroupMerge
import Logq.Distinct
import Logq.Join
import Logq.SetOp
import Logq.Like
import Logq.Sort
import Logq.IEEE
import Logq.ValueIEEE
import Logq.Bitmap
import Logq.Kernel
import Logq.Split
import Logq.Query
import Logq.MultiQuery
import Logq.Audit

/-!
# logq: verified model

A Lean 4 model of the semantics of logq (the Rust crate in the parent directory), proofs of
its correctness properties, and an executable reference interpreter that the Rust engine is
compared against. What is proved, what is not, and how the Rust code is tied to the model is
described in `docs/verification.md`.

* `Truth`     – three-valued logic (`Option<bool>`) and its laws
* `Formula`   – predicate evaluation: row evaluator with errors, the row filter over
                conjuncts, constant folding, and the bitmap (batch) evaluator
* `Value`     – runtime values, exact Int/Float comparison, the ORDER BY order, arithmetic
* `Aggregate` – COUNT/SUM/AVG/MIN/MAX accumulators, merging of worker-local partial states
* `GroupMerge` – parallel GROUP BY: merging chunk states in task order is sequential grouping
* `Like`      – SQL LIKE, an O(|s|·|p|) matcher, and the regex translation
* `Sort`      – lawful comparators, stable sort, bounded top-N, the prefix sort, and the
                external merge sort
* `IEEE`      – IEEE-754 bit patterns: the order of sort keys and exact conversions
* `ValueIEEE` – the interpreter's float order is `OrderedFloat<f32>::cmp`
* `Bitmap`    – word-level bitmaps, selection vectors and byte kernels
* `Kernel`    – column kernels of computed projections: the error frontier, conditions,
                `CASE` on selection masks, checked `Int64` arithmetic
* `Query`     – the reference interpreter used by `tests/lean_differential.rs`
* `Audit`     – axiom audit of the headline theorems
-/
