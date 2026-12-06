/-!
# Three-valued logic

Every logq predicate evaluator returns a Rust `Option<bool>`: `Some(true)` is TRUE,
`Some(false)` is FALSE and `None` is UNKNOWN, the result of comparing NULL or MISSING
(`Formula::evaluate_impl` in `src/execution/types/expression.rs`, `BoundFormula::evaluate` in
`src/execution/batch_expression.rs`). The connectives are Kleene's strong three-valued
logic, which the PartiQL specification (section 8) prescribes for WHERE.

This file defines the three connectives exactly as the Rust `match` arms compute them and
proves the algebraic laws that the rest of the model, the batch evaluator and the planner
rely on. A WHERE clause keeps a row exactly when its predicate is TRUE (`passes`).
-/

namespace Logq

/-- A truth value: Rust's `Option<bool>`. `none` is UNKNOWN. -/
abbrev Truth := Option Bool

namespace Truth

/-- Three-valued AND, as the `Formula::And` arm of `Formula::evaluate_impl`
(`src/execution/types/expression.rs`): FALSE dominates, then UNKNOWN. -/
def and3 : Truth → Truth → Truth
  | some false, _ => some false
  | _, some false => some false
  | some true, some true => some true
  | _, _ => none

/-- Three-valued OR, as the `Formula::Or` arm of `Formula::evaluate_impl`: TRUE dominates,
then UNKNOWN. -/
def or3 : Truth → Truth → Truth
  | some true, _ => some true
  | _, some true => some true
  | some false, some false => some false
  | _, _ => none

/-- Three-valued NOT, as `child.map(|b| !b)`: UNKNOWN stays UNKNOWN. -/
def not3 : Truth → Truth := Option.map (!·)

/-- A WHERE or HAVING clause keeps a row exactly when its predicate is TRUE. -/
def passes (t : Truth) : Bool := t == some true

/-- The three truth values. -/
theorem cases3 (t : Truth) : t = none ∨ t = some true ∨ t = some false := by
  rcases t with _ | _ | _ <;> simp

/-- Kleene AND is commutative. -/
theorem and3_comm (a b : Truth) : and3 a b = and3 b a := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> rfl

/-- Kleene AND is associative. -/
theorem and3_assoc (a b c : Truth) : and3 (and3 a b) c = and3 a (and3 b c) := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;>
    rcases cases3 c with rfl | rfl | rfl <;> rfl

/-- Kleene OR is commutative. -/
theorem or3_comm (a b : Truth) : or3 a b = or3 b a := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> rfl

/-- Kleene OR is associative. -/
theorem or3_assoc (a b c : Truth) : or3 (or3 a b) c = or3 a (or3 b c) := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;>
    rcases cases3 c with rfl | rfl | rfl <;> rfl

/-- NOT is an involution, also on UNKNOWN. -/
theorem not3_not3 (a : Truth) : not3 (not3 a) = a := by
  rcases cases3 a with rfl | rfl | rfl <;> rfl

/-- De Morgan's law for AND. -/
theorem not3_and3 (a b : Truth) : not3 (and3 a b) = or3 (not3 a) (not3 b) := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> rfl

/-- De Morgan's law for OR. -/
theorem not3_or3 (a b : Truth) : not3 (or3 a b) = and3 (not3 a) (not3 b) := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> rfl

/-- AND distributes over OR. -/
theorem and3_or3 (a b c : Truth) : and3 a (or3 b c) = or3 (and3 a b) (and3 a c) := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;>
    rcases cases3 c with rfl | rfl | rfl <;> rfl

/-- Absorption: Kleene logic is a lattice. -/
theorem and3_or3_self (a b : Truth) : and3 a (or3 a b) = a := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> rfl

/-- An AND is TRUE exactly when both sides are TRUE: a conjunction may be split into
successive filters, in either order. -/
theorem passes_and3 (a b : Truth) : passes (and3 a b) = (passes a && passes b) := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> rfl

/-- An OR is FALSE exactly when both sides are FALSE. -/
theorem or3_eq_false (a b : Truth) : or3 a b = some false ↔ a = some false ∧ b = some false := by
  rcases cases3 a with rfl | rfl | rfl <;> rcases cases3 b with rfl | rfl | rfl <;> simp [or3]

/-- `NOT p` passes exactly when `p` is FALSE; an UNKNOWN predicate and its negation both
reject the row. -/
theorem passes_not3 (a : Truth) : passes (not3 a) = (a == some false) := by
  rcases cases3 a with rfl | rfl | rfl <;> rfl

/-- TRUE is the unit of AND. -/
@[simp] theorem and3_true (a : Truth) : and3 a (some true) = a := by
  rcases cases3 a with rfl | rfl | rfl <;> rfl

/-- FALSE is the unit of OR. -/
@[simp] theorem or3_false (a : Truth) : or3 a (some false) = a := by
  rcases cases3 a with rfl | rfl | rfl <;> rfl

@[simp] theorem and3_false_left (a : Truth) : and3 (some false) a = some false := rfl
@[simp] theorem and3_true_left (a : Truth) : and3 (some true) a = a := by
  rcases cases3 a with rfl | rfl | rfl <;> rfl
@[simp] theorem or3_true_left (a : Truth) : or3 (some true) a = some true := rfl
@[simp] theorem or3_false_left (a : Truth) : or3 (some false) a = a := by
  rcases cases3 a with rfl | rfl | rfl <;> rfl

end Truth
end Logq
