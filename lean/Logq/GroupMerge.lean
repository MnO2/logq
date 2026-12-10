import Logq.Aggregate
import Logq.Sort

/-!
# Parallel grouping equals sequential grouping

A parallel GROUP BY query in logq (COUNT(*), COUNT, SUM, AVG, MIN, MAX, FIRST, LAST) groups
each contiguous chunk of the input in a separate worker (`PartialAggregateState`,
`src/execution/batch_groupby/`): an insertion-ordered list of groups, each with its key,
the key values of its first row and its accumulators. The consumer (`MorselAggregateStream`,
`src/execution/pipeline/aggregate_sink.rs`) merges the chunk states in task order (serially or via
parallel hash-partitioned merging), optionally fusing lazy per-segment top-N pruning directly
into `finish_segment`. This file proves that every variant produces the exact sequential
grouping (`Group.groupAcc`), with the same groups, first-occurrence order, representatives,
accumulators, tie-breaking top-N order, and error.

## Results

* `groupAcc_append`: grouping `xs ++ ys` equals merging the grouping of `ys` into that of `xs`,
  for all eight modelled aggregates (including family-partitioned MIN/MAX, FIRST, and LAST).
* `groupAcc_chunks`, `groupAcc_chunks_cons`: for any split of the input into consecutive chunks,
  merging the chunk states in task order gives the sequential result.
* `groupAcc_chunks_partitioned`: hash-partitioned parallel merge restores the sequential result.
* `topN_partitioned_groupAcc`: fusing lazy per-segment bounded top-N (`Sort.topNLazy`) into each
  task's restored owner segment (`restoreSegments`) and merging candidates with `Sort.topN` gives
  the exact sequential `GROUP BY ... ORDER BY ... LIMIT k`, including duplicate-key tie order.
* `Group.mergeGroups_nil_left`, `groupAcc_distinct`: merging a state that grouping produced into
  the empty state returns it unchanged.
-/

namespace Logq

open Value

/-! ## `Except` helpers -/

section ExceptHelpers

variable {ε α β γ : Type}

private theorem except_map_ok (f : α → β) (a : α) :
    (Except.ok a : Except ε α).map f = .ok (f a) := rfl

private theorem except_map_error (f : α → β) (e : ε) :
    (Except.error e : Except ε α).map f = .error e := rfl

private theorem except_map_map (f : α → β) (g : β → γ) (x : Except ε α) :
    (x.map f).map g = x.map (g ∘ f) := by
  cases x <;> rfl

private theorem except_map_congr {f g : α → β} (h : ∀ a, f a = g a) (x : Except ε α) :
    x.map f = x.map g := by
  cases x with
  | error e => rfl
  | ok a => exact congrArg Except.ok (h a)

end ExceptHelpers

attribute [local simp] except_map_ok except_map_error

namespace Acc

variable {σ : Type}

/-- The aggregate kind of an accumulator state. -/
def kindOf : Acc σ → AggKind
  | .countStar _ => .countStar
  | .count _ => .count
  | .sum _ => .sum
  | .avg _ _ => .avg
  | .min _ => .min
  | .max _ => .max
  | .first _ => .first
  | .last _ => .last
  | .countDistinct _ => .countDistinct
  | .sumDistinct _ => .sumDistinct
  | .avgDistinct _ => .avgDistinct

variable (ops : SumOps σ)

@[simp] theorem kindOf_init (k : AggKind) : kindOf (init ops k) = k := by
  cases k <;> rfl

theorem kindOf_step {a a' : Acc σ} {v : Value} (h : step ops a v = .ok a') :
    kindOf a' = kindOf a := by
  cases a with
  | countStar n => simp only [step] at h; cases h; rfl
  | count n => simp only [step] at h; cases h; rfl
  | sum s =>
    simp only [step] at h
    split at h
    · cases h; rfl
    · split at h <;> cases h <;> rfl
  | avg s n =>
    simp only [step] at h
    split at h
    · cases h; rfl
    · split at h <;> cases h; rfl
  | min c => simp only [step] at h; cases h; rfl
  | max c => simp only [step] at h; cases h; rfl
  | first c => simp only [step] at h; cases h; rfl
  | last c => simp only [step] at h; cases h; rfl
  | countDistinct _ => simp only [step] at h; cases h; rfl
  | sumDistinct _ =>
    simp only [step] at h
    split at h
    · cases h; rfl
    · split at h <;> cases h <;> rfl
  | avgDistinct _ =>
    simp only [step] at h
    split at h
    · cases h; rfl
    · split at h <;> cases h <;> rfl

theorem sameKind_of_kindOf {a b : Acc σ} (h : kindOf a = kindOf b)
    (ha : Mergeable a) (hb : Mergeable b) : SameKind a b := by
  cases a <;> cases b <;> simp_all [kindOf, SameKind, Mergeable]

end Acc

namespace Group

variable {σ : Type} (ops : SumOps σ)

/-! ## Structural forms of the definitions -/

/-- The accumulator-wise merge used by `mergeGroups`. -/
def mergeAccs (as bs : List (Acc σ)) : List (Acc σ) :=
  (as.zip bs).map fun (a, b) => Acc.merge ops a b

@[simp] theorem mergeAccs_nil_left (bs : List (Acc σ)) : mergeAccs ops [] bs = [] := rfl

@[simp] theorem mergeAccs_nil_right (as : List (Acc σ)) : mergeAccs ops as [] = [] := by
  cases as <;> rfl

@[simp] theorem mergeAccs_cons (a : Acc σ) (as : List (Acc σ)) (b : Acc σ) (bs : List (Acc σ)) :
    mergeAccs ops (a :: as) (b :: bs) = Acc.merge ops a b :: mergeAccs ops as bs := rfl

/-- `g` with the accumulators of a later partial state `h` merged into its own. -/
def absorb (g h : Group σ) : Group σ := { g with accs := mergeAccs ops g.accs h.accs }

/-- The body of the fold in `mergeGroups`, verbatim (`mergeGroups_eq_foldl` holds by `rfl`). -/
def mergeStep (acc : List (Group σ)) (h : Group σ) : List (Group σ) :=
  match acc.findIdx? (·.key == h.key) with
  | some i =>
    match acc[i]? with
    | some g => acc.set i { g with accs := (g.accs.zip h.accs).map fun (a, b) => Acc.merge ops a b }
    | none => acc
  | none => acc ++ [h]

theorem mergeGroups_eq_foldl (gs hs : List (Group σ)) :
    mergeGroups ops gs hs = hs.foldl (mergeStep ops) gs := rfl

/-- One step of `mergeGroups`, by structural recursion. -/
def mergeOne : List (Group σ) → Group σ → List (Group σ)
  | [], h => [h]
  | g :: gs, h => if g.key = h.key then absorb ops g h :: gs else g :: mergeOne gs h

theorem mergeStep_eq_mergeOne (gs : List (Group σ)) (h : Group σ) :
    mergeStep ops gs h = mergeOne ops gs h := by
  induction gs with
  | nil => rfl
  | cons g gs ih =>
    unfold mergeStep at ih ⊢
    rw [List.findIdx?_cons]
    by_cases hk : g.key = h.key
    · simp [hk, mergeOne, absorb, mergeAccs]
    · have hb : (g.key == h.key) = false := by simpa using hk
      simp only [hb, Bool.false_eq_true, ite_false, mergeOne, hk]
      rcases hi : List.findIdx? (fun x => x.key == h.key) gs with _ | i
      · simp only [hi] at ih ⊢
        simp [← ih]
      · simp only [hi, Option.map_some, List.getElem?_cons_succ] at ih ⊢
        rcases hg : gs[i]? with _ | g'
        · simp only [hg] at ih ⊢
          simp [← ih]
        · simp only [hg] at ih ⊢
          simp [← ih, List.set_cons_succ]

theorem mergeGroups_cons (gs : List (Group σ)) (h : Group σ) (hs : List (Group σ)) :
    mergeGroups ops gs (h :: hs) = mergeGroups ops (mergeOne ops gs h) hs := by
  rw [mergeGroups_eq_foldl, mergeGroups_eq_foldl, List.foldl_cons, mergeStep_eq_mergeOne]

@[simp] theorem mergeGroups_nil (gs : List (Group σ)) : mergeGroups ops gs [] = gs := rfl

/-! ### `insertRow` -/

theorem insertRow_nil (kinds : List AggKind) (row : List Value × List Value) :
    insertRow ops kinds [] row =
      (stepAll ops (kinds.map (Acc.init ops)) row.2).map
        fun accs => [⟨row.1.map gkey, row.1, accs⟩] := by
  unfold insertRow
  simp only [List.findIdx?_nil, List.nil_append]
  cases stepAll ops (kinds.map (Acc.init ops)) row.2 <;> rfl

theorem insertRow_cons_of_eq (kinds : List AggKind) (g : Group σ) (gs : List (Group σ))
    (row : List Value × List Value) (hk : g.key = row.1.map gkey) :
    insertRow ops kinds (g :: gs) row =
      (stepAll ops g.accs row.2).map fun accs => { g with accs := accs } :: gs := by
  unfold insertRow
  have hb : (g.key == row.1.map gkey) = true := by simpa using hk
  simp only [List.findIdx?_cons, hb, ite_true, List.getElem?_cons_zero, List.set_cons_zero]
  cases stepAll ops g.accs row.2 <;> rfl

theorem insertRow_cons_of_ne (kinds : List AggKind) (g : Group σ) (gs : List (Group σ))
    (row : List Value × List Value) (hk : g.key ≠ row.1.map gkey) :
    insertRow ops kinds (g :: gs) row = (insertRow ops kinds gs row).map (g :: ·) := by
  unfold insertRow
  have hb : (g.key == row.1.map gkey) = false := by simpa using hk
  simp only [List.findIdx?_cons, hb, Bool.false_eq_true, ite_false]
  rcases hi : List.findIdx? (fun x => x.key == row.1.map gkey) gs with _ | i
  · simp only [hi, Option.map_none]
    cases stepAll ops (kinds.map (Acc.init ops)) row.2 <;> rfl
  · simp only [hi, Option.map_some, List.getElem?_cons_succ]
    rcases hg : gs[i]? with _ | g'
    · rfl
    · simp only [List.set_cons_succ]
      cases stepAll ops g'.accs row.2 <;> rfl

/-! ### `stepAll` -/

@[simp] theorem stepAll_nil_left (args : List Value) :
    stepAll ops ([] : List (Acc σ)) args = .ok [] := rfl

@[simp] theorem stepAll_nil_right (as : List (Acc σ)) : stepAll ops as [] = .ok [] := by
  cases as <;> rfl

theorem stepAll_cons (a : Acc σ) (as : List (Acc σ)) (v : Value) (vs : List Value) :
    stepAll ops (a :: as) (v :: vs) =
      match Acc.step ops a v with
      | .error e => .error e
      | .ok c => (stepAll ops as vs).map (c :: ·) := by
  have : stepAll ops (a :: as) (v :: vs) =
      (do let c ← Acc.step ops a v; let cs ← stepAll ops as vs; pure (c :: cs)) := by
    simp only [stepAll, List.zip_cons_cons, List.mapM_cons]
  rw [this]
  cases Acc.step ops a v <;> cases stepAll ops as vs <;> rfl

/-- Stepping merged accumulators is stepping the later ones, then merging (`Acc.merge_step`,
`Acc.merge_step_error`, position by position). -/
theorem stepAll_mergeAccs (hl : ops.Lawful) :
    ∀ (as bs : List (Acc σ)) (args : List Value), as.map Acc.kindOf = bs.map Acc.kindOf →
      (∀ a ∈ as, Acc.Mergeable a) → (∀ b ∈ bs, Acc.Mergeable b) →
      stepAll ops (mergeAccs ops as bs) args = (stepAll ops bs args).map (mergeAccs ops as)
  | [], [], args, _, _, _ => by simp
  | [], _ :: _, _, h, _, _ => by simp at h
  | _ :: _, [], _, h, _, _ => by simp at h
  | a :: as, b :: bs, [], _, _, _ => by simp
  | a :: as, b :: bs, v :: vs, h, has, hbs => by
    simp only [List.map_cons, List.cons.injEq] at h
    rw [mergeAccs_cons, stepAll_cons, stepAll_cons]
    have hsk : Acc.SameKind a b :=
      Acc.sameKind_of_kindOf h.1 (has a (by simp)) (hbs b (by simp))
    rcases hb : Acc.step ops b v with e | b'
    · rw [Acc.merge_step_error ops a b v e hsk hb]; rfl
    · rw [Acc.merge_step ops hl a b b' v hsk hb]
      simp only
      rw [stepAll_mergeAccs hl as bs vs h.2
        (fun x hx => has x (by simp [hx])) (fun y hy => hbs y (by simp [hy]))]
      cases stepAll ops bs vs <;> rfl

/-- Merging the initial accumulators changes nothing (`Acc.merge_init`). -/
theorem mergeAccs_init (hl : ops.Lawful) :
    ∀ (as : List (Acc σ)) (kinds : List AggKind), as.map Acc.kindOf = kinds →
      (∀ a ∈ as, Acc.Mergeable a) →
      mergeAccs ops as (kinds.map (Acc.init ops)) = as
  | [], [], _, _ => rfl
  | [], _ :: _, h, _ => by simp at h
  | _ :: _, [], h, _ => by simp at h
  | a :: as, k :: ks, h, has => by
    simp only [List.map_cons, List.cons.injEq] at h
    have hsk : Acc.SameKind a (Acc.init ops k) :=
      Acc.sameKind_of_kindOf (by simp [h.1]) (has a (by simp)) (Acc.init_mergeable ops k)
    simp only [List.map_cons, mergeAccs_cons]
    rw [Acc.merge_init ops hl a (Acc.init ops k) hsk ⟨k, rfl⟩,
      mergeAccs_init hl as ks h.2 (fun x hx => has x (by simp [hx]))]

/-- Stepping an existing group's accumulators is stepping fresh ones and merging. -/
theorem stepAll_eq_init (hl : ops.Lawful) (accs : List (Acc σ)) (kinds : List AggKind)
    (h : accs.map Acc.kindOf = kinds) (has : ∀ a ∈ accs, Acc.Mergeable a)
    (args : List Value) :
    stepAll ops accs args =
      (stepAll ops (kinds.map (Acc.init ops)) args).map (mergeAccs ops accs) := by
  conv => lhs; rw [← mergeAccs_init ops hl accs kinds h has]
  refine stepAll_mergeAccs ops hl accs _ args ?_ has ?_
  · rw [h, List.map_map]; simp [Function.comp_def]
  · intro b hb
    obtain ⟨k, _, rfl⟩ := List.mem_map.1 hb
    exact Acc.init_mergeable ops k

/-- Stepping preserves well-formedness (`Acc.Mergeable`) of every accumulator. -/
theorem stepAll_mergeable : ∀ (as : List (Acc σ)) (args : List Value) (bs : List (Acc σ)),
    as.length = args.length → (∀ a ∈ as, Acc.Mergeable a) →
    stepAll ops as args = .ok bs → ∀ b ∈ bs, Acc.Mergeable b
  | [], [], bs, _, _, h => by cases h; intro _ hb; cases hb
  | [], _ :: _, _, h, _, _ => by simp at h
  | _ :: _, [], _, h, _, _ => by simp at h
  | a :: as, v :: vs, bs, hl, has, h => by
    rw [stepAll_cons] at h
    rcases ha : Acc.step ops a v with e | a'
    · rw [ha] at h; cases h
    · rw [ha] at h
      rcases hs : stepAll ops as vs with e | cs
      · rw [hs] at h; cases h
      · rw [hs] at h; cases h
        intro b hb
        rcases List.mem_cons.1 hb with rfl | hb
        · exact Acc.sameKind_mergeable (Acc.step_sameKind ops ha (has a (by simp)))
        · exact stepAll_mergeable as vs cs (by simpa using hl)
            (fun x hx => has x (by simp [hx])) hs b hb

/-- Stepping preserves the kinds of the accumulators. -/
theorem stepAll_kindOf : ∀ (as : List (Acc σ)) (args : List Value) (bs : List (Acc σ)),
    as.length = args.length → stepAll ops as args = .ok bs →
      bs.map Acc.kindOf = as.map Acc.kindOf
  | [], [], bs, _, h => by cases h; rfl
  | [], _ :: _, _, h, _ => by simp at h
  | _ :: _, [], _, h, _ => by simp at h
  | a :: as, v :: vs, bs, hl, h => by
    rw [stepAll_cons] at h
    rcases ha : Acc.step ops a v with e | a'
    · rw [ha] at h; cases h
    · rw [ha] at h
      rcases hs : stepAll ops as vs with e | cs
      · rw [hs] at h; cases h
      · rw [hs] at h; cases h
        simp [Acc.kindOf_step ops ha, stepAll_kindOf as vs cs (by simpa using hl) hs]

/-! ### Lookup by key and distinct keys -/

/-- The first group with key `k`. -/
def lookup (k : List GKey) : List (Group σ) → Option (Group σ)
  | [] => none
  | g :: gs => if g.key = k then some g else lookup k gs

/-- The keys of a list of groups are pairwise distinct. -/
def Distinct (gs : List (Group σ)) : Prop := gs.Pairwise fun a b => a.key ≠ b.key

theorem lookup_eq_none_iff {k : List GKey} {gs : List (Group σ)} :
    lookup k gs = none ↔ ∀ g ∈ gs, g.key ≠ k := by
  induction gs with
  | nil => simp [lookup]
  | cons g gs ih => by_cases h : g.key = k <;> simp [lookup, h, ih]

theorem lookup_eq_some {k : List GKey} {gs : List (Group σ)} {g : Group σ}
    (h : lookup k gs = some g) : g ∈ gs ∧ g.key = k := by
  induction gs with
  | nil => simp [lookup] at h
  | cons g' gs ih =>
    simp only [lookup] at h
    split at h
    · cases h; exact ⟨by simp, by assumption⟩
    · exact ⟨by simp [(ih h).1], (ih h).2⟩

theorem lookup_of_mem {k : List GKey} {gs : List (Group σ)} {g : Group σ} (hd : Distinct gs)
    (hg : g ∈ gs) (hk : g.key = k) : lookup k gs = some g := by
  induction gs with
  | nil => simp at hg
  | cons g' gs ih =>
    unfold Distinct at hd
    rw [List.pairwise_cons] at hd
    simp only [lookup]
    rcases List.mem_cons.1 hg with rfl | hg
    · simp [hk]
    · have : g'.key ≠ k := by rw [← hk]; exact hd.1 g hg
      simp [this, ih hd.2 hg]

theorem lookup_map (f : Group σ → Group σ) (hf : ∀ g, (f g).key = g.key) (k : List GKey)
    (gs : List (Group σ)) : lookup k (gs.map f) = (lookup k gs).map f := by
  induction gs with
  | nil => rfl
  | cons g gs ih => by_cases h : g.key = k <;> simp [lookup, hf, h, ih]

theorem lookup_append (k : List GKey) (as bs : List (Group σ)) :
    lookup k (as ++ bs) = (lookup k as).or (lookup k bs) := by
  induction as with
  | nil => simp [lookup]
  | cons a as ih => by_cases h : a.key = k <;> simp [lookup, h, ih]

theorem lookup_singleton (k : List GKey) (g : Group σ) :
    lookup k [g] = if g.key = k then some g else none := rfl

theorem lookup_filter (q : List GKey → Bool) (k : List GKey) (gs : List (Group σ)) :
    lookup k (gs.filter fun g => q g.key) = if q k then lookup k gs else none := by
  induction gs with
  | nil => simp [lookup]
  | cons g gs ih =>
    by_cases h : g.key = k
    · subst h
      by_cases hq : q g.key <;> simp [lookup, hq, ih]
    · by_cases hq : q g.key <;> simp [lookup, hq, h, ih]

theorem distinct_nil : Distinct ([] : List (Group σ)) := List.Pairwise.nil

theorem distinct_map (f : Group σ → Group σ) (hf : ∀ g, (f g).key = g.key)
    {gs : List (Group σ)} (hd : Distinct gs) : Distinct (gs.map f) := by
  unfold Distinct at *
  rw [List.pairwise_map]
  simpa [hf] using hd

theorem distinct_append_singleton {gs : List (Group σ)} {h : Group σ} (hd : Distinct gs)
    (hn : lookup h.key gs = none) : Distinct (gs ++ [h]) := by
  unfold Distinct at *
  rw [List.pairwise_append]
  refine ⟨hd, List.pairwise_singleton _ _, ?_⟩
  intro a ha b hb
  simp only [List.mem_singleton] at hb
  subst hb
  exact lookup_eq_none_iff.1 hn a ha

theorem Distinct.tail {g : Group σ} {gs : List (Group σ)} (hd : Distinct (g :: gs)) :
    Distinct gs :=
  (List.pairwise_cons.1 hd).2

theorem Distinct.lookup_head {g : Group σ} {gs : List (Group σ)} (hd : Distinct (g :: gs)) :
    lookup g.key gs = none :=
  lookup_eq_none_iff.2 fun g' hg' h => (List.pairwise_cons.1 hd).1 g' hg' h.symm

/-! ### `insertRow` on lists with distinct keys -/

/-- Replace the accumulators of the group with key `k` (if any). -/
def setAccs (k : List GKey) (accs : List (Acc σ)) (g : Group σ) : Group σ :=
  if g.key = k then { g with accs := accs } else g

@[simp] theorem setAccs_key (k : List GKey) (accs : List (Acc σ)) (g : Group σ) :
    (setAccs k accs g).key = g.key := by
  unfold setAccs; split <;> rfl

theorem setAccs_of_ne {k : List GKey} {g : Group σ} (accs : List (Acc σ)) (h : g.key ≠ k) :
    setAccs k accs g = g := by
  simp [setAccs, h]

theorem setAccs_of_eq {k : List GKey} {g : Group σ} (accs : List (Acc σ)) (h : g.key = k) :
    setAccs k accs g = { g with accs := accs } := by
  simp [setAccs, h]

theorem map_setAccs_of_none {k : List GKey} {gs : List (Group σ)} (accs : List (Acc σ))
    (h : lookup k gs = none) : gs.map (setAccs k accs) = gs := by
  conv => rhs; rw [← List.map_id gs]
  exact List.map_congr_left fun g hg => setAccs_of_ne accs (lookup_eq_none_iff.1 h g hg)

/-- A row with a new key appends a group, with the row's key values as representative. -/
theorem insertRow_of_lookup_none (kinds : List AggKind) (gs : List (Group σ))
    (row : List Value × List Value) (h : lookup (row.1.map gkey) gs = none) :
    insertRow ops kinds gs row =
      (stepAll ops (kinds.map (Acc.init ops)) row.2).map
        fun accs => gs ++ [⟨row.1.map gkey, row.1, accs⟩] := by
  induction gs with
  | nil => rw [insertRow_nil]; rfl
  | cons g gs ih =>
    have hne : g.key ≠ row.1.map gkey := lookup_eq_none_iff.1 h g (by simp)
    have h' : lookup (row.1.map gkey) gs = none := by simpa [lookup, hne] using h
    rw [insertRow_cons_of_ne ops kinds g gs row hne, ih h', except_map_map]
    rfl

/-- A row with an existing key steps that group's accumulators. -/
theorem insertRow_of_lookup_some (kinds : List AggKind) (gs : List (Group σ))
    (row : List Value × List Value) {g : Group σ} (hd : Distinct gs)
    (h : lookup (row.1.map gkey) gs = some g) :
    insertRow ops kinds gs row =
      (stepAll ops g.accs row.2).map fun accs => gs.map (setAccs (row.1.map gkey) accs) := by
  induction gs with
  | nil => simp [lookup] at h
  | cons g' gs ih =>
    by_cases hk : g'.key = row.1.map gkey
    · simp only [lookup, hk, ite_true, Option.some.injEq] at h
      subst h
      rw [insertRow_cons_of_eq ops kinds g' gs row hk]
      apply except_map_congr
      intro accs
      rw [List.map_cons, setAccs_of_eq accs hk,
        map_setAccs_of_none accs (hk ▸ hd.lookup_head)]
    · have h' : lookup (row.1.map gkey) gs = some g := by simpa [lookup, hk] using h
      rw [insertRow_cons_of_ne ops kinds g' gs row hk, ih hd.tail h', except_map_map]
      apply except_map_congr
      intro accs
      simp [setAccs_of_ne accs hk]

/-- The two ways a row can be inserted successfully. -/
theorem insertRow_ok_cases (kinds : List AggKind) (gs : List (Group σ))
    (row : List Value × List Value) (gs' : List (Group σ)) (hd : Distinct gs)
    (h : insertRow ops kinds gs row = .ok gs') :
    (∃ g accs, lookup (row.1.map gkey) gs = some g ∧ stepAll ops g.accs row.2 = .ok accs ∧
        gs' = gs.map (setAccs (row.1.map gkey) accs)) ∨
      (∃ accs, lookup (row.1.map gkey) gs = none ∧
        stepAll ops (kinds.map (Acc.init ops)) row.2 = .ok accs ∧
        gs' = gs ++ [⟨row.1.map gkey, row.1, accs⟩]) := by
  rcases hl : lookup (row.1.map gkey) gs with _ | g
  · rw [insertRow_of_lookup_none ops kinds gs row hl] at h
    rcases hs : stepAll ops (kinds.map (Acc.init ops)) row.2 with e | accs
    · rw [hs] at h; cases h
    · rw [hs] at h; cases h
      exact Or.inr ⟨accs, rfl, rfl, rfl⟩
  · rw [insertRow_of_lookup_some ops kinds gs row hd hl] at h
    rcases hs : stepAll ops g.accs row.2 with e | accs
    · rw [hs] at h; cases h
    · rw [hs] at h; cases h
      exact Or.inl ⟨g, accs, rfl, hs, rfl⟩

theorem distinct_insertRow (kinds : List AggKind) (gs : List (Group σ))
    (row : List Value × List Value) (gs' : List (Group σ)) (hd : Distinct gs)
    (h : insertRow ops kinds gs row = .ok gs') : Distinct gs' := by
  rcases insertRow_ok_cases ops kinds gs row gs' hd h with
    ⟨g, accs, -, -, rfl⟩ | ⟨accs, hl, -, rfl⟩
  · exact distinct_map _ (setAccs_key _ _) hd
  · exact distinct_append_singleton hd hl

/-! ### The invariant of a grouping state -/

/-- What every grouping state satisfies: distinct keys, one accumulator per aggregate of the
aggregate's kind, and every accumulator well-formed (`Acc.Mergeable`). -/
structure Inv (kinds : List AggKind) (gs : List (Group σ)) : Prop where
  distinct : Distinct gs
  kinds : ∀ g ∈ gs, g.accs.map Acc.kindOf = kinds
  wf : ∀ g ∈ gs, ∀ a ∈ g.accs, Acc.Mergeable a

theorem inv_nil (kinds : List AggKind) : Inv kinds ([] : List (Group σ)) :=
  ⟨distinct_nil, fun _ h => by simp at h, fun _ h => by simp at h⟩

theorem inv_insertRow (kinds : List AggKind) (gs : List (Group σ)) (row : List Value × List Value)
    (gs' : List (Group σ)) (hinv : Inv kinds gs) (hrow : row.2.length = kinds.length)
    (h : insertRow ops kinds gs row = .ok gs') : Inv kinds gs' := by
  refine ⟨distinct_insertRow ops kinds gs row gs' hinv.distinct h, ?_, ?_⟩
  · rcases insertRow_ok_cases ops kinds gs row gs' hinv.distinct h with
      ⟨g, accs, hl, hs, rfl⟩ | ⟨accs, hl, hs, rfl⟩
    · intro g' hg'
      obtain ⟨g'', hg'', rfl⟩ := List.mem_map.1 hg'
      by_cases hk : g''.key = row.1.map gkey
      · rw [setAccs_of_eq accs hk]
        have hgk := hinv.kinds g (lookup_eq_some hl).1
        rw [stepAll_kindOf ops g.accs row.2 accs (by rw [hrow, ← hgk, List.length_map]) hs, hgk]
      · rw [setAccs_of_ne accs hk]
        exact hinv.kinds g'' hg''
    · intro g' hg'
      rcases List.mem_append.1 hg' with hg' | hg'
      · exact hinv.kinds g' hg'
      · simp only [List.mem_singleton] at hg'
        subst hg'
        rw [stepAll_kindOf ops _ row.2 accs (by simp [hrow]) hs, List.map_map]
        simp [Function.comp_def]
  · rcases insertRow_ok_cases ops kinds gs row gs' hinv.distinct h with
      ⟨g, accs, hl, hs, rfl⟩ | ⟨accs, hl, hs, rfl⟩
    · intro g' hg' a ha
      obtain ⟨g'', hg'', rfl⟩ := List.mem_map.1 hg'
      by_cases hk : g''.key = row.1.map gkey
      · rw [setAccs_of_eq accs hk] at ha
        have hgm := (lookup_eq_some hl).1
        have hgk := hinv.kinds g hgm
        exact stepAll_mergeable ops g.accs row.2 accs
          (by rw [hrow, ← hgk, List.length_map]) (hinv.wf g hgm) hs a ha
      · rw [setAccs_of_ne accs hk] at ha
        exact hinv.wf g'' hg'' a ha
    · intro g' hg' a ha
      rcases List.mem_append.1 hg' with hg' | hg'
      · exact hinv.wf g' hg' a ha
      · simp only [List.mem_singleton] at hg'
        subst hg'
        exact stepAll_mergeable ops (kinds.map (Acc.init ops)) row.2 accs (by simp [hrow])
          (fun b hb => by obtain ⟨k, _, rfl⟩ := List.mem_map.1 hb; exact Acc.init_mergeable ops k)
          hs a ha

theorem inv_foldlM (kinds : List AggKind) :
    ∀ (rows : List (List Value × List Value)) (gs gs' : List (Group σ)), Inv kinds gs →
      (∀ r ∈ rows, r.2.length = kinds.length) →
      rows.foldlM (insertRow ops kinds) gs = .ok gs' → Inv kinds gs'
  | [], gs, gs', hinv, _, h => by cases h; exact hinv
  | r :: rows, gs, gs', hinv, hrows, h => by
    rw [List.foldlM_cons] at h
    rcases hr : insertRow ops kinds gs r with e | gs1
    · rw [hr] at h; cases h
    · rw [hr] at h
      exact inv_foldlM kinds rows gs1 gs'
        (inv_insertRow ops kinds gs r gs1 hinv (hrows r (by simp)) hr)
        (fun r' hr' => hrows r' (by simp [hr'])) h

theorem distinct_foldlM (kinds : List AggKind) :
    ∀ (rows : List (List Value × List Value)) (gs gs' : List (Group σ)), Distinct gs →
      rows.foldlM (insertRow ops kinds) gs = .ok gs' → Distinct gs'
  | [], gs, gs', hd, h => by cases h; exact hd
  | r :: rows, gs, gs', hd, h => by
    rw [List.foldlM_cons] at h
    rcases hr : insertRow ops kinds gs r with e | gs1
    · rw [hr] at h; cases h
    · rw [hr] at h
      exact distinct_foldlM kinds rows gs1 gs' (distinct_insertRow ops kinds gs r gs1 hd hr) h

/-! ### `mergeGroups` on lists with distinct keys -/

/-- A group `g` of the earlier state once the later state `hs` has been merged into it. -/
def upd (hs : List (Group σ)) (g : Group σ) : Group σ :=
  match lookup g.key hs with
  | some h => absorb ops g h
  | none => g

/-- The merge, described directly: the earlier groups in their order, each merged with the
later group of the same key if there is one, followed by the later groups with new keys in
their order. -/
def mergeSpec (gs hs : List (Group σ)) : List (Group σ) :=
  gs.map (upd ops hs) ++ hs.filter fun h => (lookup h.key gs).isNone

@[simp] theorem absorb_key (g h : Group σ) : (absorb ops g h).key = g.key := rfl

@[simp] theorem upd_key (hs : List (Group σ)) (g : Group σ) : (upd ops hs g).key = g.key := by
  unfold upd; split <;> rfl

theorem upd_of_lookup_none {hs : List (Group σ)} {g : Group σ} (h : lookup g.key hs = none) :
    upd ops hs g = g := by
  simp [upd, h]

theorem upd_of_lookup_some {hs : List (Group σ)} {g h : Group σ} (hh : lookup g.key hs = some h) :
    upd ops hs g = absorb ops g h := by
  simp [upd, hh]

@[simp] theorem upd_nil (g : Group σ) : upd ops [] g = g := rfl

theorem upd_cons_of_ne {h g : Group σ} (hs : List (Group σ)) (hk : h.key ≠ g.key) :
    upd ops (h :: hs) g = upd ops hs g := by
  simp [upd, lookup, hk]

theorem upd_cons_of_eq {h g : Group σ} (hs : List (Group σ)) (hk : h.key = g.key) :
    upd ops (h :: hs) g = absorb ops g h := by
  simp [upd, lookup, hk]

theorem mergeSpec_nil_right (gs : List (Group σ)) : mergeSpec ops gs [] = gs := by
  simp only [mergeSpec, List.filter_nil, List.append_nil]
  exact List.map_id'' (upd_nil ops) gs

theorem mergeSpec_nil_left (hs : List (Group σ)) : mergeSpec ops [] hs = hs := by
  simp [mergeSpec, lookup]

theorem distinct_mergeSpec {gs hs : List (Group σ)} (hgs : Distinct gs) (hhs : Distinct hs) :
    Distinct (mergeSpec ops gs hs) := by
  unfold mergeSpec
  have h1 : Distinct (gs.map (upd ops hs)) := distinct_map _ (upd_key ops hs) hgs
  have h2 : Distinct (hs.filter fun h => (lookup h.key gs).isNone) := List.Pairwise.filter _ hhs
  unfold Distinct at *
  rw [List.pairwise_append]
  refine ⟨h1, h2, ?_⟩
  intro a ha b hb
  obtain ⟨g, hg, rfl⟩ := List.mem_map.1 ha
  have hb' := (List.mem_filter.1 hb).2
  rw [Option.isNone_iff_eq_none] at hb'
  rw [upd_key]
  exact lookup_eq_none_iff.1 hb' g hg

theorem lookup_mergeSpec_of_some {gs : List (Group σ)} (hs : List (Group σ)) {k : List GKey}
    {g : Group σ} (h : lookup k gs = some g) :
    lookup k (mergeSpec ops gs hs) = some (upd ops hs g) := by
  unfold mergeSpec
  rw [lookup_append, lookup_map _ (upd_key ops hs), h]
  rfl

theorem lookup_mergeSpec_of_none {gs : List (Group σ)} (hs : List (Group σ)) {k : List GKey}
    (h : lookup k gs = none) : lookup k (mergeSpec ops gs hs) = lookup k hs := by
  unfold mergeSpec
  rw [lookup_append, lookup_map _ (upd_key ops hs), h,
    lookup_filter (fun k => (lookup k gs).isNone) k hs]
  simp [h]

theorem mergeOne_of_lookup_none {gs : List (Group σ)} {h : Group σ}
    (hn : lookup h.key gs = none) : mergeOne ops gs h = gs ++ [h] := by
  induction gs with
  | nil => rfl
  | cons g gs ih =>
    have hne : g.key ≠ h.key := lookup_eq_none_iff.1 hn g (by simp)
    have hn' : lookup h.key gs = none := by simpa [lookup, hne] using hn
    simp [mergeOne, hne, ih hn']

/-- Merge `h` into `g` if they have the same key. -/
def absorbIf (h g : Group σ) : Group σ := if g.key = h.key then absorb ops g h else g

@[simp] theorem absorbIf_key (h g : Group σ) : (absorbIf ops h g).key = g.key := by
  unfold absorbIf; split <;> rfl

theorem mergeOne_of_lookup_some {gs : List (Group σ)} {h g : Group σ} (hd : Distinct gs)
    (hs : lookup h.key gs = some g) : mergeOne ops gs h = gs.map (absorbIf ops h) := by
  induction gs with
  | nil => simp [lookup] at hs
  | cons g' gs ih =>
    by_cases hk : g'.key = h.key
    · have hn : lookup h.key gs = none := hk ▸ hd.lookup_head
      simp only [mergeOne, hk, ite_true, List.map_cons, absorbIf]
      congr 1
      conv => lhs; rw [← List.map_id gs]
      exact List.map_congr_left fun x hx => by
        simp [absorbIf, lookup_eq_none_iff.1 hn x hx]
    · have hs' : lookup h.key gs = some g := by simpa [lookup, hk] using hs
      simp [mergeOne, hk, ih hd.tail hs', absorbIf]

theorem distinct_mergeOne {gs : List (Group σ)} (h : Group σ) (hd : Distinct gs) :
    Distinct (mergeOne ops gs h) := by
  rcases hl : lookup h.key gs with _ | g
  · rw [mergeOne_of_lookup_none ops hl]
    exact distinct_append_singleton hd hl
  · rw [mergeOne_of_lookup_some ops hd hl]
    exact distinct_map _ (absorbIf_key ops h) hd

/-- Merging one more later group: the inductive step of `mergeGroups_eq_mergeSpec`. -/
theorem mergeSpec_mergeOne {gs : List (Group σ)} {h : Group σ} {hs : List (Group σ)}
    (hgs : Distinct gs) (hhs : Distinct (h :: hs)) :
    mergeSpec ops (mergeOne ops gs h) hs = mergeSpec ops gs (h :: hs) := by
  have hn : lookup h.key hs = none := hhs.lookup_head
  rcases hl : lookup h.key gs with _ | g
  · -- a new key: appended
    rw [mergeOne_of_lookup_none ops hl]
    unfold mergeSpec
    rw [List.map_append, List.map_singleton, upd_of_lookup_none ops hn,
      List.filter_cons_of_pos (by simp [hl]), List.append_assoc, List.singleton_append]
    have hne : ∀ g' ∈ gs, h.key ≠ g'.key := fun g' hg' e =>
      lookup_eq_none_iff.1 hl g' hg' e.symm
    congr 1
    · exact List.map_congr_left fun g' hg' => (upd_cons_of_ne ops hs (hne g' hg')).symm
    · congr 1
      apply List.filter_congr
      intro h' hh'
      have hne' : h.key ≠ h'.key := (List.pairwise_cons.1 hhs).1 h' hh'
      rw [lookup_append, lookup_singleton]
      simp [hne']
  · -- an existing key: merged in place
    rw [mergeOne_of_lookup_some ops hgs hl]
    unfold mergeSpec
    rw [List.filter_cons_of_neg (by simp [hl]), List.map_map]
    congr 1
    · apply List.map_congr_left
      intro g' _
      by_cases hk : g'.key = h.key
      · simp only [Function.comp_apply, absorbIf, hk, ite_true]
        rw [upd_of_lookup_none ops (by simpa [hk] using hn), upd_cons_of_eq ops hs hk.symm]
      · simp only [Function.comp_apply, absorbIf, hk, ite_false]
        rw [upd_cons_of_ne ops hs (Ne.symm hk)]
    · apply List.filter_congr
      intro h' _
      rw [lookup_map _ (absorbIf_key ops h), Option.isNone_map]

/-- **The merge, characterised.** On states with distinct keys, `mergeGroups` keeps the earlier
groups in their order, merges into each the later group with the same key, and appends the later
groups with new keys in their order. -/
theorem mergeGroups_eq_mergeSpec :
    ∀ (hs gs : List (Group σ)), Distinct gs → Distinct hs →
      mergeGroups ops gs hs = mergeSpec ops gs hs
  | [], gs, _, _ => by rw [mergeGroups_nil, mergeSpec_nil_right]
  | h :: hs, gs, hgs, hhs => by
    rw [mergeGroups_cons, mergeGroups_eq_mergeSpec hs (mergeOne ops gs h)
      (distinct_mergeOne ops h hgs) hhs.tail]
    exact mergeSpec_mergeOne ops hgs hhs

/-- Merging into an empty state changes nothing (on a state with distinct keys, such as every
state that `groupAcc` produces). -/
theorem mergeGroups_nil_left {hs : List (Group σ)} (hd : Distinct hs) :
    mergeGroups ops [] hs = hs := by
  rw [mergeGroups_eq_mergeSpec ops hs [] distinct_nil hd, mergeSpec_nil_left]

/-! ### Inserting a row commutes with merging -/

@[simp] theorem absorb_accs (g h : Group σ) :
    (absorb ops g h).accs = mergeAccs ops g.accs h.accs := rfl

theorem key_ne_of_mem_filter {gs hs : List (Group σ)} {k : List GKey} {g : Group σ}
    (hg : lookup k gs = some g) {h' : Group σ}
    (hh' : h' ∈ hs.filter fun h => (lookup h.key gs).isNone) : h'.key ≠ k := by
  intro e
  have := (List.mem_filter.1 hh').2
  rw [e, hg] at this
  simp at this

theorem upd_map_setAccs_of_ne {hs : List (Group σ)} {k : List GKey} (accs : List (Acc σ))
    {g : Group σ} (hk : g.key ≠ k) : upd ops (hs.map (setAccs k accs)) g = upd ops hs g := by
  unfold upd
  rw [lookup_map _ (setAccs_key k accs)]
  rcases hl : lookup g.key hs with _ | h
  · rfl
  · have hh : h.key = g.key := (lookup_eq_some hl).2
    simp only [Option.map_some]
    rw [setAccs_of_ne accs (hh ▸ hk)]

theorem upd_append_of_ne {hs : List (Group σ)} {n g : Group σ} (hk : g.key ≠ n.key) :
    upd ops (hs ++ [n]) g = upd ops hs g := by
  unfold upd
  rw [lookup_append, lookup_singleton, ite_eq_right (Ne.symm hk)]
  cases lookup g.key hs <;> rfl

theorem filter_map_setAccs (gs hs : List (Group σ)) (k : List GKey) (accs : List (Acc σ)) :
    (hs.map (setAccs k accs)).filter (fun h => (lookup h.key gs).isNone) =
      (hs.filter fun h => (lookup h.key gs).isNone).map (setAccs k accs) := by
  rw [List.filter_map]
  congr 1
  apply List.filter_congr
  intro h _
  simp

/-- **Inserting a row after a merge is merging after inserting the row into the later state.**
The three cases: the row's key is in the later state (both step the same accumulators, merged or
not: `Acc.merge_step`), only in the earlier state (the later state starts a fresh group, whose
merge into the earlier one equals stepping the earlier one: `Acc.merge_init`), or in neither
(both append the same new group). Errors agree because a failing step fails with an error that
depends only on the aggregate kind and the value (`Acc.merge_step_error`). -/
theorem insertRow_mergeSpec (hl : ops.Lawful) (kinds : List AggKind)
    {gs hs : List (Group σ)}
    (hgs : Inv kinds gs) (hhs : Inv kinds hs) (row : List Value × List Value) :
    insertRow ops kinds (mergeSpec ops gs hs) row =
      (insertRow ops kinds hs row).map (mergeSpec ops gs) := by
  have hdM := distinct_mergeSpec ops hgs.distinct hhs.distinct
  rcases hg : lookup (row.1.map gkey) gs with _ | g
  · -- the key is not in the earlier state
    rcases hh : lookup (row.1.map gkey) hs with _ | h
    · -- nor in the later one: both append the same new group
      rw [insertRow_of_lookup_none ops kinds _ row (by rw [lookup_mergeSpec_of_none ops hs hg, hh]),
        insertRow_of_lookup_none ops kinds hs row hh, except_map_map]
      apply except_map_congr
      intro accs
      simp only [Function.comp_apply, mergeSpec, List.filter_append, List.append_assoc]
      congr 1
      · exact List.map_congr_left fun g' hg' =>
          (upd_append_of_ne ops (lookup_eq_none_iff.1 hg g' hg')).symm
      · congr 1
        simp [hg]
    · -- only in the later state: both step the same group of the later state
      have hl' := lookup_mergeSpec_of_none ops hs hg
      rw [hh] at hl'
      rw [insertRow_of_lookup_some ops kinds _ row hdM hl',
        insertRow_of_lookup_some ops kinds hs row hhs.distinct hh, except_map_map]
      apply except_map_congr
      intro accs
      simp only [Function.comp_apply, mergeSpec, List.map_append, filter_map_setAccs, List.map_map]
      congr 1
      exact List.map_congr_left fun g' hg' => by
        have hne : g'.key ≠ row.1.map gkey := lookup_eq_none_iff.1 hg g' hg'
        simp only [Function.comp_apply]
        rw [setAccs_of_ne accs (by rw [upd_key]; exact hne), upd_map_setAccs_of_ne ops accs hne]
  · -- the key is in the earlier state
    have hgk : g.key = row.1.map gkey := (lookup_eq_some hg).2
    have hgm : g ∈ gs := (lookup_eq_some hg).1
    have huniq : ∀ g' ∈ gs, g'.key = row.1.map gkey → g' = g := fun g' hg' e => by
      have := lookup_of_mem hgs.distinct hg' e
      rw [hg] at this
      exact (Option.some.inj this).symm
    have hfilt : ∀ X : List (Acc σ),
        (hs.filter fun h => (lookup h.key gs).isNone).map (setAccs (row.1.map gkey) X) =
          hs.filter fun h => (lookup h.key gs).isNone := by
      intro X
      conv => rhs; rw [← List.map_id (hs.filter _)]
      exact List.map_congr_left fun h' hh' => setAccs_of_ne X (key_ne_of_mem_filter hg hh')
    rw [insertRow_of_lookup_some ops kinds _ row hdM (lookup_mergeSpec_of_some ops hs hg)]
    rcases hh : lookup (row.1.map gkey) hs with _ | h
    · -- but not in the later one, which starts a fresh group
      have hup : upd ops hs g = g := upd_of_lookup_none ops (hgk ▸ hh)
      rw [hup, stepAll_eq_init ops hl g.accs kinds (hgs.kinds g hgm) (hgs.wf g hgm),
        insertRow_of_lookup_none ops kinds hs row hh, except_map_map, except_map_map]
      apply except_map_congr
      intro accs
      simp only [Function.comp_apply, mergeSpec, List.map_append, List.filter_append, hfilt,
        List.map_map]
      have hnew : List.filter (fun h => (lookup h.key gs).isNone)
          [(⟨row.1.map gkey, row.1, accs⟩ : Group σ)] = [] := by
        simp [hg]
      rw [hnew, List.append_nil]
      congr 1
      apply List.map_congr_left
      intro g' hg'
      by_cases e : g'.key = row.1.map gkey
      · have := huniq g' hg' e
        subst this
        simp only [Function.comp_apply]
        rw [hup, setAccs_of_eq _ hgk,
          upd_of_lookup_some ops (h := ⟨row.1.map gkey, row.1, accs⟩)
            (by rw [lookup_append, hgk, hh, lookup_singleton]; simp)]
        rfl
      · simp only [Function.comp_apply]
        rw [setAccs_of_ne _ (by rw [upd_key]; exact e), upd_append_of_ne ops e]
    · -- and in the later one: the merged group is stepped like the later group
      have hhk : h.key = row.1.map gkey := (lookup_eq_some hh).2
      have hhm : h ∈ hs := (lookup_eq_some hh).1
      have hup : upd ops hs g = absorb ops g h := upd_of_lookup_some ops (hgk ▸ hh)
      rw [hup, absorb_accs,
        stepAll_mergeAccs ops hl g.accs h.accs row.2
          (by rw [hgs.kinds g hgm, hhs.kinds h hhm]) (hgs.wf g hgm) (hhs.wf h hhm),
        insertRow_of_lookup_some ops kinds hs row hhs.distinct hh, except_map_map, except_map_map]
      apply except_map_congr
      intro accs
      simp only [Function.comp_apply, mergeSpec, List.map_append, filter_map_setAccs, hfilt,
        List.map_map]
      congr 1
      apply List.map_congr_left
      intro g' hg'
      by_cases e : g'.key = row.1.map gkey
      · have := huniq g' hg' e
        subst this
        simp only [Function.comp_apply]
        rw [hup, setAccs_of_eq _ (by rw [absorb_key]; exact hgk),
          upd_of_lookup_some ops (h := setAccs (row.1.map gkey) accs h)
            (by rw [lookup_map _ (setAccs_key _ accs), hgk, hh]; rfl),
          setAccs_of_eq _ hhk]
        rfl
      · simp only [Function.comp_apply]
        rw [setAccs_of_ne _ (by rw [upd_key]; exact e), upd_map_setAccs_of_ne ops accs e]

/-- Continuing a merged state with more rows is continuing the later state, then merging. -/
theorem foldlM_insertRow_mergeSpec (hl : ops.Lawful) (kinds : List AggKind)
    {gs : List (Group σ)} (hgs : Inv kinds gs) :
    ∀ (ys : List (List Value × List Value)) (hs : List (Group σ)), Inv kinds hs →
      (∀ r ∈ ys, r.2.length = kinds.length) →
      ys.foldlM (insertRow ops kinds) (mergeSpec ops gs hs) =
        (ys.foldlM (insertRow ops kinds) hs).map (mergeSpec ops gs)
  | [], _, _, _ => rfl
  | r :: ys, hs, hhs, hys => by
    rw [List.foldlM_cons, List.foldlM_cons, insertRow_mergeSpec ops hl kinds hgs hhs r]
    rcases h : insertRow ops kinds hs r with e | hs'
    · rfl
    · exact foldlM_insertRow_mergeSpec hl kinds hgs ys hs'
        (inv_insertRow ops kinds hs r hs' hhs (hys r (by simp)) h)
        (fun r' hr' => hys r' (by simp [hr']))

end Group

/-! ## Parallel grouping equals sequential grouping -/

open Group in
/-- **Merging two workers' groupings gives the sequential grouping.** Holds for ALL eight
modelled aggregates (COUNT(*), COUNT, SUM, AVG, family-partitioned MIN/MAX, FIRST, and LAST). -/
theorem groupAcc_append {σ : Type} (ops : SumOps σ) (hl : ops.Lawful) (kinds : List AggKind)
    (xs ys : List (List Value × List Value))
    (hargs : ∀ r ∈ xs ++ ys, r.2.length = kinds.length) :
    Group.groupAcc ops kinds (xs ++ ys) =
      (Group.groupAcc ops kinds xs).bind fun gs =>
        (Group.groupAcc ops kinds ys).map fun hs => Group.mergeGroups ops gs hs := by
  have hx : ∀ r ∈ xs, r.2.length = kinds.length :=
    fun r hr => hargs r (List.mem_append_left _ hr)
  have hy : ∀ r ∈ ys, r.2.length = kinds.length :=
    fun r hr => hargs r (List.mem_append_right _ hr)
  unfold groupAcc
  rw [List.foldlM_append]
  rcases hxs : List.foldlM (insertRow ops kinds) [] xs with e | gs
  · rfl
  · have hgs : Inv kinds gs := inv_foldlM ops kinds xs [] gs (inv_nil kinds) hx hxs
    have key := foldlM_insertRow_mergeSpec ops hl kinds hgs ys [] (inv_nil kinds) hy
    rw [mergeSpec_nil_right] at key
    show List.foldlM (insertRow ops kinds) gs ys = _
    rw [key]
    rcases hys : List.foldlM (insertRow ops kinds) [] ys with e | hs
    · rfl
    · have hhs : Inv kinds hs := inv_foldlM ops kinds ys [] hs (inv_nil kinds) hy hys
      show Except.ok (mergeSpec ops gs hs) = Except.ok (mergeGroups ops gs hs)
      rw [mergeGroups_eq_mergeSpec ops hs gs hgs.distinct hhs.distinct]

open Group in
/-- Grouping a prefix followed by consecutive chunks: the state of the prefix, with the chunk
states merged into it one after another. -/
theorem groupAcc_append_chunks {σ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (kinds : List AggKind) :
    ∀ (chunks : List (List (List Value × List Value))) (pre : List (List Value × List Value)),
      (∀ r ∈ pre, r.2.length = kinds.length) →
      (∀ c ∈ chunks, ∀ r ∈ c, r.2.length = kinds.length) →
      Group.groupAcc ops kinds (pre ++ chunks.flatten) =
        (Group.groupAcc ops kinds pre).bind fun s =>
          (chunks.mapM (Group.groupAcc ops kinds)).map fun states =>
            states.foldl (Group.mergeGroups ops) s
  | [], pre, _, _ => by
    rw [List.flatten_nil, List.append_nil]
    cases groupAcc ops kinds pre <;> rfl
  | c :: cs, pre, hpre, hcs => by
    have hc : ∀ r ∈ c, r.2.length = kinds.length := hcs c (by simp)
    have hcs' : ∀ c' ∈ cs, ∀ r ∈ c', r.2.length = kinds.length :=
      fun c' hc' => hcs c' (by simp [hc'])
    have hpc : ∀ r ∈ pre ++ c, r.2.length = kinds.length := by
      intro r hr
      rcases List.mem_append.1 hr with hr | hr
      · exact hpre r hr
      · exact hc r hr
    rw [List.flatten_cons, ← List.append_assoc,
      groupAcc_append_chunks ops hl kinds cs (pre ++ c) hpc hcs',
      groupAcc_append ops hl kinds pre c hpc, List.mapM_cons]
    cases groupAcc ops kinds pre <;> cases groupAcc ops kinds c <;>
      cases cs.mapM (groupAcc ops kinds) <;> rfl

open Group in
/-- **Parallel grouping over any number of workers gives the sequential grouping.** Holds for ALL
eight modelled aggregates (COUNT(*), COUNT, SUM, AVG, MIN, MAX, FIRST, LAST). -/
theorem groupAcc_chunks {σ : Type} (ops : SumOps σ) (hl : ops.Lawful) (kinds : List AggKind)
    (chunks : List (List (List Value × List Value)))
    (hargs : ∀ c ∈ chunks, ∀ r ∈ c, r.2.length = kinds.length) :
    Group.groupAcc ops kinds chunks.flatten =
      (chunks.mapM (Group.groupAcc ops kinds)).map fun states =>
        states.foldl (Group.mergeGroups ops) [] := by
  have := groupAcc_append_chunks ops hl kinds chunks [] (by simp) hargs
  rw [List.nil_append] at this
  rw [this]
  rfl

open Group in
/-- `groupAcc_chunks` in the consumer's form: the first chunk's state is the starting point,
and the states of the later chunks are merged into it in task order. -/
theorem groupAcc_chunks_cons {σ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (kinds : List AggKind)
    (c : List (List Value × List Value)) (cs : List (List (List Value × List Value)))
    (hargs : ∀ c' ∈ c :: cs, ∀ r ∈ c', r.2.length = kinds.length) :
    Group.groupAcc ops kinds (c :: cs).flatten =
      (Group.groupAcc ops kinds c).bind fun s =>
        (cs.mapM (Group.groupAcc ops kinds)).map fun states =>
          states.foldl (Group.mergeGroups ops) s := by
  rw [List.flatten_cons]
  exact groupAcc_append_chunks ops hl kinds cs c (hargs c (by simp))
    (fun c' hc' => hargs c' (by simp [hc']))

/-- Every state that `groupAcc` produces has distinct keys, so merging it into the empty state
returns it unchanged (`Group.mergeGroups_nil_left`). -/
theorem groupAcc_distinct {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (rows : List (List Value × List Value)) (gs : List (Group σ))
    (h : Group.groupAcc ops kinds rows = .ok gs) : Group.Distinct gs :=
  Group.distinct_foldlM ops kinds rows [] gs Group.distinct_nil h

/-! ## Partitioned merging

With many groups, the consumer merges the chunk states in parallel
(`PartialAggregateState::finish_merged`, `src/execution/batch_groupby/merge.rs`). It assigns every key
a partition by bits of its hash, a function `part` of the key. Each partition merges its own
groups of every chunk state, chunk by chunk in task order, as `mergeGroups` does (`partMerge`).
The output then walks the chunk states in task order and emits each group whose key occurs in no
earlier chunk, as its partition merged it (`restore`).

* `Group.partMerge_eq`: a partition's merge is the task-order merge restricted to the partition.
* `Group.restore_partMerge`: the walk restores the task-order merge, groups and order.
* `groupAcc_chunks_partitioned`: so the partitioned merge also gives the sequential grouping.
-/

namespace Group

variable {σ : Type} (ops : SumOps σ)

/-- Partition `p`'s merge: the groups of every chunk state whose key `part` maps to `p`, merged
chunk by chunk in task order. -/
def partMerge (part : List GKey → Nat) (states : List (List (Group σ))) (p : Nat) :
    List (Group σ) :=
  states.foldl (fun acc s => mergeGroups ops acc (s.filter fun g => part g.key == p)) []

/-- The groups of the chunk states `ss`, in task order, whose key occurs in no earlier chunk,
each as `find` gives the group of its key. `seen` holds the groups of the chunks before `ss`. -/
def restore (find : List GKey → Option (Group σ)) (seen : List (Group σ)) :
    List (List (Group σ)) → List (Group σ)
  | [] => []
  | s :: ss =>
    (s.filter fun h => (lookup h.key seen).isNone).filterMap (fun h => find h.key) ++
      restore find (seen ++ s) ss

theorem distinct_filter (q : Group σ → Bool) {gs : List (Group σ)} (hd : Distinct gs) :
    Distinct (gs.filter q) :=
  List.Pairwise.filter _ hd

theorem upd_filter (q : List GKey → Bool) (hs : List (Group σ)) {g : Group σ}
    (hq : q g.key = true) : upd ops (hs.filter fun h => q h.key) g = upd ops hs g := by
  unfold upd
  rw [lookup_filter]
  simp [hq]

/-- Restricting both states to keys that satisfy `q` commutes with merging them. -/
theorem filter_mergeSpec (q : List GKey → Bool) (gs hs : List (Group σ)) :
    (mergeSpec ops gs hs).filter (fun g => q g.key) =
      mergeSpec ops (gs.filter fun g => q g.key) (hs.filter fun h => q h.key) := by
  unfold mergeSpec
  rw [List.filter_append, List.filter_map]
  congr 1
  · have hp : ((fun g => q g.key) ∘ upd ops hs) = fun g => q g.key := by
      funext g
      simp
    rw [hp]
    exact List.map_congr_left fun g hg => (upd_filter ops q hs (List.mem_filter.1 hg).2).symm
  · rw [List.filter_filter, List.filter_filter]
    apply List.filter_congr
    intro h _
    rw [lookup_filter]
    cases hq : q h.key <;> simp

theorem distinct_mergeGroups {gs hs : List (Group σ)} (hgs : Distinct gs) (hhs : Distinct hs) :
    Distinct (mergeGroups ops gs hs) := by
  rw [mergeGroups_eq_mergeSpec ops hs gs hgs hhs]
  exact distinct_mergeSpec ops hgs hhs

theorem distinct_foldl_mergeGroups :
    ∀ (ss : List (List (Group σ))) (acc : List (Group σ)), Distinct acc →
      (∀ s ∈ ss, Distinct s) → Distinct (ss.foldl (mergeGroups ops) acc)
  | [], _, hacc, _ => hacc
  | s :: ss, acc, hacc, hss => by
    rw [List.foldl_cons]
    exact distinct_foldl_mergeGroups ss _ (distinct_mergeGroups ops hacc (hss s (by simp)))
      fun s' hs' => hss s' (by simp [hs'])

/-- Merging chunk states restricted to keys that satisfy `q` is restricting their merge. -/
theorem foldl_mergeGroups_filter (q : List GKey → Bool) :
    ∀ (ss : List (List (Group σ))) (acc : List (Group σ)), Distinct acc →
      (∀ s ∈ ss, Distinct s) →
      ss.foldl (fun a s => mergeGroups ops a (s.filter fun h => q h.key))
          (acc.filter fun g => q g.key) =
        (ss.foldl (mergeGroups ops) acc).filter fun g => q g.key
  | [], _, _, _ => rfl
  | s :: ss, acc, hacc, hss => by
    have hs : Distinct s := hss s (by simp)
    rw [List.foldl_cons, List.foldl_cons,
      mergeGroups_eq_mergeSpec ops _ _ (distinct_filter _ hacc) (distinct_filter _ hs),
      ← filter_mergeSpec, ← mergeGroups_eq_mergeSpec ops s acc hacc hs]
    exact foldl_mergeGroups_filter q ss _ (distinct_mergeGroups ops hacc hs)
      fun s' hs' => hss s' (by simp [hs'])

/-- **A partition's merge is the task-order merge restricted to the partition.** -/
theorem partMerge_eq (part : List GKey → Nat) (states : List (List (Group σ)))
    (hs : ∀ s ∈ states, Distinct s) (p : Nat) :
    partMerge ops part states p =
      (states.foldl (mergeGroups ops) []).filter fun g => part g.key == p :=
  foldl_mergeGroups_filter ops (fun k => part k == p) states [] distinct_nil hs

/-- Merging keeps the keys of the earlier groups, in their order, in front. -/
theorem keys_foldl_mergeGroups :
    ∀ (ss : List (List (Group σ))) (acc : List (Group σ)), Distinct acc →
      (∀ s ∈ ss, Distinct s) →
      ∃ rest, (ss.foldl (mergeGroups ops) acc).map (·.key) = acc.map (·.key) ++ rest
  | [], _, _, _ => ⟨[], by simp⟩
  | s :: ss, acc, hacc, hss => by
    have hs : Distinct s := hss s (by simp)
    obtain ⟨rest, h⟩ := keys_foldl_mergeGroups ss (mergeGroups ops acc s)
      (distinct_mergeGroups ops hacc hs) fun s' hs' => hss s' (by simp [hs'])
    refine ⟨(s.filter fun h => (lookup h.key acc).isNone).map (·.key) ++ rest, ?_⟩
    rw [List.foldl_cons, h, mergeGroups_eq_mergeSpec ops s acc hacc hs]
    simp [mergeSpec, List.map_map, Function.comp_def]

/-- Looking up the key of each group of `L` in `F` gives back `L`, when `F` holds `L`'s groups
and has distinct keys. -/
theorem filterMap_lookup_self {F : List (Group σ)} (hF : Distinct F) :
    ∀ (L : List (Group σ)), (∀ g ∈ L, g ∈ F) → L.filterMap (fun g => lookup g.key F) = L
  | [], _ => rfl
  | g :: L, hL => by
    rw [List.filterMap_cons, lookup_of_mem hF (hL g (by simp)) rfl]
    simp only [List.cons.injEq, true_and]
    exact filterMap_lookup_self hF L fun g' hg' => hL g' (by simp [hg'])

/-- The walk over the chunk states `ss`, looking groups up in their merge into `acc`, emits the
merged groups after `acc`'s, when `seen` (the earlier chunks) has the keys of `acc`. -/
theorem restore_foldl :
    ∀ (ss : List (List (Group σ))) (acc seen : List (Group σ)), Distinct acc →
      (∀ s ∈ ss, Distinct s) → (∀ k, (lookup k seen).isNone = (lookup k acc).isNone) →
      restore (fun k => lookup k (ss.foldl (mergeGroups ops) acc)) seen ss =
        (ss.foldl (mergeGroups ops) acc).drop acc.length
  | [], acc, _, _, _, _ => by simp [restore]
  | s :: ss, acc, seen, hacc, hss, hseen => by
    have hs : Distinct s := hss s (by simp)
    have hss' : ∀ s' ∈ ss, Distinct s' := fun s' hs' => hss s' (by simp [hs'])
    have hacc' : Distinct (mergeGroups ops acc s) := distinct_mergeGroups ops hacc hs
    have hmerge := mergeGroups_eq_mergeSpec ops s acc hacc hs
    -- `F` is the merge of all the chunks, `N` the groups of `s` with new keys.
    generalize hF : ss.foldl (mergeGroups ops) (mergeGroups ops acc s) = F
    have hFd : Distinct F := hF ▸ distinct_foldl_mergeGroups ops ss _ hacc' hss'
    generalize hN : (s.filter fun h => (lookup h.key acc).isNone) = N
    have hlen : (mergeGroups ops acc s).length = acc.length + N.length := by
      rw [hmerge, ← hN]
      simp [mergeSpec]
    have hseen' : ∀ k, (lookup k (seen ++ s)).isNone = (lookup k (mergeGroups ops acc s)).isNone := by
      intro k
      rw [hmerge, lookup_append]
      rcases hk : lookup k acc with _ | g
      · rw [lookup_mergeSpec_of_none ops s hk]
        have : lookup k seen = none := by
          rw [← Option.isNone_iff_eq_none, hseen k, hk]; rfl
        rw [this]
        rfl
      · rw [lookup_mergeSpec_of_some ops s hk]
        have : (lookup k seen).isNone = false := by rw [hseen k, hk]; rfl
        cases hl : lookup k seen with
        | none => rw [hl] at this; cases this
        | some _ => rfl
    have ih := restore_foldl ss (mergeGroups ops acc s) (seen ++ s) hacc' hss' hseen'
    rw [hF] at ih
    simp only [restore, List.foldl_cons]
    rw [hF, ih]
    have hfilt : (s.filter fun h => (lookup h.key seen).isNone) = N := by
      rw [← hN]
      exact List.filter_congr fun h _ => hseen h.key
    rw [hfilt]
    -- The keys of `F` start with those of `acc` and then those of `N`.
    obtain ⟨rest, hrest⟩ := keys_foldl_mergeGroups ops ss (mergeGroups ops acc s) hacc' hss'
    rw [hF, hmerge] at hrest
    have hkeys : ((F.drop acc.length).take N.length).map (·.key) = N.map (·.key) := by
      rw [List.map_take, List.map_drop, hrest, ← hN]
      simp [mergeSpec, List.map_map, Function.comp_def]
    have hmem : ∀ g ∈ (F.drop acc.length).take N.length, g ∈ F :=
      fun g hg => List.mem_of_mem_drop (List.mem_of_mem_take hg)
    have hfirst : N.filterMap (fun h => lookup h.key F) = (F.drop acc.length).take N.length := by
      have e1 : N.filterMap (fun h => lookup h.key F) =
          (N.map (·.key)).filterMap (fun k => lookup k F) := by
        rw [List.filterMap_map]; rfl
      have e2 : ((F.drop acc.length).take N.length).filterMap (fun g => lookup g.key F) =
          (((F.drop acc.length).take N.length).map (·.key)).filterMap (fun k => lookup k F) := by
        rw [List.filterMap_map]; rfl
      rw [e1, ← hkeys, ← e2, filterMap_lookup_self hFd _ hmem]
    rw [hfirst, hlen, ← List.drop_drop, List.take_append_drop]

/-- **The walk restores the task-order merge.** Merging each partition separately and then
emitting, in task order, every group whose key occurs in no earlier chunk, as its partition merged
it, gives exactly the merge of the chunk states in task order: the same groups, in the same order,
with the same representatives and accumulators. -/
theorem restore_partMerge (part : List GKey → Nat) (states : List (List (Group σ)))
    (hs : ∀ s ∈ states, Distinct s) :
    restore (fun k => lookup k (partMerge ops part states (part k))) [] states =
      states.foldl (mergeGroups ops) [] := by
  have hfind : (fun k => lookup k (partMerge ops part states (part k))) =
      fun k => lookup k (states.foldl (mergeGroups ops) []) := by
    funext k
    rw [partMerge_eq ops part states hs, lookup_filter (fun k' => part k' == part k)]
    simp
  rw [hfind, restore_foldl ops states [] [] distinct_nil hs fun _ => rfl]
  rfl

/-- Per-task restored owner segments (`PartialAggregateState::finish_segment`): task `i` emits
its groups whose key occurs in no earlier chunk, each as `find` returns its merged group. -/
def restoreSegments (find : List GKey → Option (Group σ)) (seen : List (Group σ)) :
    List (List (Group σ)) → List (List (Group σ))
  | [] => []
  | s :: ss =>
    ((s.filter fun h => (lookup h.key seen).isNone).filterMap (fun h => find h.key)) ::
      restoreSegments find (seen ++ s) ss

theorem restoreSegments_flatten (find : List GKey → Option (Group σ)) (seen : List (Group σ))
    (ss : List (List (Group σ))) :
    (restoreSegments find seen ss).flatten = restore find seen ss := by
  induction ss generalizing seen with
  | nil => rfl
  | cons s ss ih =>
    simp only [restoreSegments, restore, List.flatten_cons, ih]

end Group

theorem mapM_groupAcc_distinct {σ : Type} (ops : SumOps σ) (kinds : List AggKind) :
    ∀ (chunks : List (List (List Value × List Value))) (states : List (List (Group σ))),
      chunks.mapM (Group.groupAcc ops kinds) = .ok states → ∀ s ∈ states, Group.Distinct s
  | [], states, h => by
    cases h
    simp
  | c :: cs, states, h => by
    rw [List.mapM_cons] at h
    rcases hc : Group.groupAcc ops kinds c with e | s
    · rw [hc] at h; cases h
    · rcases hcs : cs.mapM (Group.groupAcc ops kinds) with e | ss
      · rw [hc, hcs] at h; cases h
      · rw [hc, hcs] at h
        cases h
        intro s' hs'
        rcases List.mem_cons.1 hs' with rfl | hs'
        · exact groupAcc_distinct ops kinds c _ hc
        · exact mapM_groupAcc_distinct ops kinds cs ss hcs s' hs'

open Group in
/-- **Partitioned parallel grouping also gives the sequential grouping** for all eight modelled
aggregates (COUNT(*), COUNT, SUM, AVG, family-partitioned MIN/MAX, FIRST, and LAST). -/
theorem groupAcc_chunks_partitioned {σ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (kinds : List AggKind) (part : List GKey → Nat)
    (chunks : List (List (List Value × List Value)))
    (hargs : ∀ c ∈ chunks, ∀ r ∈ c, r.2.length = kinds.length) :
    Group.groupAcc ops kinds chunks.flatten =
      (chunks.mapM (Group.groupAcc ops kinds)).map fun states =>
        restore (fun k => lookup k (partMerge ops part states (part k))) [] states := by
  rw [groupAcc_chunks ops hl kinds chunks hargs]
  rcases h : chunks.mapM (Group.groupAcc ops kinds) with e | states
  · rfl
  · exact congrArg Except.ok
      (restore_partMerge ops part states (mapM_groupAcc_distinct ops kinds chunks states h)).symm

open Group in
/-- **Fused partitioned grouping + lazy per-segment top-N.** Pruning each task's restored owner
segment in `finish_segment` with a bounded lazy top-N heap (`Sort.topNLazy`, avoiding full
segment materialization) and merging the per-segment candidates in task order with `Sort.topN`
equals sequential grouping followed by `ORDER BY ... LIMIT k`, including exact duplicate-key
tie-break order. -/
theorem topN_partitioned_groupAcc {σ γ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (kinds : List AggKind) (part : List GKey → Nat)
    (emit : Group σ → γ) (cmp : γ → γ → Ordering) (hcmp : Sort.Lawful cmp) (k : Nat)
    (chunks : List (List (List Value × List Value)))
    (hargs : ∀ c ∈ chunks, ∀ r ∈ c, r.2.length = kinds.length) :
    (Group.groupAcc ops kinds chunks.flatten).map (fun gs => Sort.topN cmp k (gs.map emit)) =
      (chunks.mapM (Group.groupAcc ops kinds)).map fun states =>
        let segs := restoreSegments (fun key => lookup key (partMerge ops part states (part key))) [] states
        Sort.topN cmp k ((segs.map fun seg => Sort.topNLazy cmp k (seg.map emit)).flatten) := by
  rw [groupAcc_chunks_partitioned ops hl kinds part chunks hargs]
  rcases h : chunks.mapM (Group.groupAcc ops kinds) with e | states
  · rfl
  · simp only [Except.map]
    congr 1
    let find := fun key => lookup key (partMerge ops part states (part key))
    have hlazy : ∀ seg : List (Group σ),
        Sort.topNLazy cmp k (seg.map emit) = Sort.topN cmp k (seg.map emit) := fun seg => by
      rw [Sort.topNLazy_eq_take hcmp, Sort.topN_eq_take hcmp]
    have hsegs : ((restoreSegments find [] states).map fun seg => Sort.topNLazy cmp k (seg.map emit)) =
        ((restoreSegments find [] states).map (List.map emit)).map (Sort.topN cmp k) := by
      rw [List.map_map]
      apply List.map_congr_left
      intro seg _
      exact hlazy seg
    rw [hsegs, Sort.topN_flatten hcmp, ← List.map_flatten, restoreSegments_flatten]

private theorem filter_not_append_filter_perm {α : Type} (p : α → Bool) :
    ∀ (l : List α), (l.filter (fun x => !p x) ++ l.filter p).Perm l
  | [] => by simp
  | a :: as => by
    simp only [List.filter_cons]
    cases hpa : p a with
    | false =>
      simp only [Bool.not_false, ↓reduceIte, Bool.false_eq_true, List.cons_append]
      exact (filter_not_append_filter_perm p as).cons a
    | true =>
      simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte]
      exact List.perm_middle.trans ((filter_not_append_filter_perm p as).cons a)

/-- Partitioning a list into `n` hash buckets (`0..n-1`) by any `f` bounded by `n` yields a
permutation of the original list. -/
theorem range_filter_flatten_perm {α : Type} (f : α → Nat) :
    ∀ (n : Nat) (l : List α), (∀ x ∈ l, f x < n) →
      ((List.range n).map fun p => l.filter fun x => f x == p).flatten.Perm l
  | 0, [], _ => by simp
  | 0, x :: _, h => absurd (h x List.mem_cons_self) (Nat.not_lt_zero _)
  | n + 1, l, h => by
    rw [List.range_succ, List.map_append, List.map_singleton, List.flatten_append,
      List.flatten_singleton]
    have hlt : ∀ x ∈ l.filter (fun x => !(f x == n)), f x < n := by
      intro x hx
      obtain ⟨hxm, hne⟩ := List.mem_filter.mp hx
      have hle := h x hxm
      have hne' : f x ≠ n := by simpa using hne
      omega
    have hfilt : ∀ p ∈ List.range n,
        (l.filter fun x => !(f x == n)).filter (fun x => f x == p) =
          l.filter (fun x => f x == p) := by
      intro p hp
      rw [List.filter_filter]
      apply List.filter_congr
      intro x _
      have hp' : p < n := List.mem_range.mp hp
      cases hfp : (f x == p) with
      | false => simp
      | true =>
        have : f x = p := by simpa using hfp
        have hne : (f x == n) = false := by
          simp [this]; omega
        simp [hne]
    have hmap : ((List.range n).map fun p => l.filter fun x => f x == p) =
        ((List.range n).map fun p => (l.filter fun x => !(f x == n)).filter fun x => f x == p) := by
      apply List.map_congr_left
      intro p hp
      exact (hfilt p hp).symm
    rw [hmap]
    have ih := range_filter_flatten_perm f n (l.filter fun x => !(f x == n)) hlt
    exact (ih.append_right _).trans (filter_not_append_filter_perm (fun x => f x == n) l)

open Group in
/-- **Per-partition fused top-N inside `merge_partition` (`merge_partition_top_n`).**
Instead of materializing all merged owners across tasks and running `finish_segment`, each
hash partition `p < numParts` merges its keys in `(task, group)` order (`partMerge`),
immediately runs a bounded lazy top-N heap (`Sort.topNLazy`) on its `≤ n / numParts` merged
groups while retaining each group's global first-occurrence ordinal, and drops the hash table
and owners. Restoring global first-occurrence order across the `≤ numParts · k` partition
survivors and running the final `Sort.topN` yields the exact sequential `GROUP BY ... ORDER BY
... LIMIT k` result, including tie-break order. -/
theorem topN_mergePartition_groupAcc {σ γ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (kinds : List AggKind) (numParts : Nat) (part : List GKey → Nat)
    (hpart : ∀ k, part k < numParts)
    (emit : Group σ → γ) (cmp : γ → γ → Ordering) (hcmp : Sort.Lawful cmp) (k : Nat)
    (chunks : List (List (List Value × List Value)))
    (hargs : ∀ c ∈ chunks, ∀ r ∈ c, r.2.length = kinds.length) :
    (Group.groupAcc ops kinds chunks.flatten).map (fun gs => Sort.topN cmp k (gs.map emit)) =
      (chunks.mapM (Group.groupAcc ops kinds)).map fun states =>
        let full := states.foldl (mergeGroups ops) []
        let buckets := (List.range numParts).map fun p =>
          (full.zipIdx 0).filter fun e => part e.1.key == p
        let pruned := (buckets.map fun b =>
          Sort.topNLazy (fun x y => cmp x.1 y.1) k (b.map fun e => (emit e.1, e.2))).flatten
        let restored := Sort.stableSort (fun x y => compare x.2 y.2) pruned
        Sort.topN cmp k (restored.map Prod.fst) := by
  rw [groupAcc_chunks ops hl kinds chunks hargs]
  rcases h : chunks.mapM (Group.groupAcc ops kinds) with e | states
  · rfl
  · simp only [Except.map]
    congr 1
    let full := states.foldl (mergeGroups ops) []
    let xs := full.map emit
    let ebuckets : List (List (γ × Nat)) :=
      (List.range numParts).map fun p =>
        ((full.zipIdx 0).filter fun e => part e.1.key == p).map fun e => (emit e.1, e.2)
    have hcf : Sort.Lawful (fun x y : γ × Nat => cmp x.1 y.1) := hcmp.comap Prod.fst
    have hlazy : ∀ b : List (γ × Nat),
        Sort.topNLazy (fun x y => cmp x.1 y.1) k b = Sort.topN (fun x y => cmp x.1 y.1) k b :=
      fun b => by rw [Sort.topNLazy_eq_take hcf, Sort.topN_eq_take hcf]
    have hpruned_eq :
        (((List.range numParts).map fun p =>
            (full.zipIdx 0).filter fun e => part e.1.key == p).map fun b =>
          Sort.topNLazy (fun x y => cmp x.1 y.1) k (b.map fun e => (emit e.1, e.2))).flatten =
        (ebuckets.map (Sort.topN (fun x y => cmp x.1 y.1) k)).flatten := by
      congr 1
      rw [List.map_map, List.map_map]
      apply List.map_congr_left
      intro p _
      exact hlazy _
    have hzip_map : (full.zipIdx 0).map (fun e => (emit e.1, e.2)) = xs.zipIdx 0 := by
      have hgen : ∀ (l : List (Group σ)) (n : Nat),
          (l.zipIdx n).map (fun e => (emit e.1, e.2)) = (l.map emit).zipIdx n := by
        intro l
        induction l with
        | nil => intro _; rfl
        | cons g gs ih =>
          intro n
          simp [List.zipIdx_cons, ih]
      exact hgen full 0
    have hperm : ebuckets.flatten.Perm (xs.zipIdx 0) := by
      have hraw : (((List.range numParts).map fun p =>
          (full.zipIdx 0).filter fun e => part e.1.key == p).flatten).Perm (full.zipIdx 0) :=
        range_filter_flatten_perm (fun e => part e.1.key) numParts (full.zipIdx 0)
          (fun e _ => hpart e.1.key)
      have hmap_flat : ebuckets.flatten =
          (((List.range numParts).map fun p =>
            (full.zipIdx 0).filter fun e => part e.1.key == p).flatten).map
            (fun e => (emit e.1, e.2)) := by
        simp only [ebuckets, List.map_flatten, List.map_map]
        rfl
      rw [hmap_flat, ← hzip_map]
      exact hraw.map _
    have hmono : ∀ b ∈ ebuckets, b.Pairwise (fun x y => x.2 < y.2) := by
      intro b hb
      obtain ⟨p, _, rfl⟩ := List.mem_map.mp hb
      have hsub := (Sort.zipIdx_pairwise_snd_lt full 0).sublist
        (List.filter_sublist (p := fun e => part e.1.key == p))
      exact List.pairwise_map.mpr hsub
    change Sort.topN cmp k xs =
      Sort.topN cmp k ((Sort.stableSort (fun x y => compare x.2 y.2)
        (((List.range numParts).map fun p =>
            (full.zipIdx 0).filter fun e => part e.1.key == p).map fun b =>
          Sort.topNLazy (fun x y => cmp x.1 y.1) k (b.map fun e => (emit e.1, e.2))).flatten).map Prod.fst)
    rw [hpruned_eq]
    exact (Sort.topN_partition_prune hcmp k xs ebuckets hperm hmono).symm

/-- In a list whose second coordinates strictly increase, the second coordinate uniquely
determines the element. -/
theorem pairwise_snd_lt_inj {α : Type} :
    ∀ {l : List (α × Nat)}, l.Pairwise (fun a b => a.2 < b.2) →
      ∀ a ∈ l, ∀ b ∈ l, a.2 = b.2 → a = b
  | [], _, _, ha, _, _, _ => nomatch ha
  | x :: xs, hp, a, ha, b, hb, heq => by
    obtain ⟨hhead, htail⟩ := List.pairwise_cons.mp hp
    rcases List.mem_cons.mp ha with rfl | ha' <;> rcases List.mem_cons.mp hb with rfl | hb'
    · rfl
    · exact absurd heq (Nat.ne_of_lt (hhead b hb'))
    · exact absurd heq.symm (Nat.ne_of_lt (hhead a ha'))
    · exact pairwise_snd_lt_inj htail a ha' b hb' heq

/-- Sorting any permutation of a list whose sequence numbers strictly increase by `compare`
on the sequence number recovers the exact original list. -/
theorem sortBySeq_eq_of_perm_strict {α : Type} {l m : List (α × Nat)}
    (hp : m.Perm l) (hstrict : l.Pairwise (fun a b => a.2 < b.2)) :
    Sort.stableSort (fun a b => compare a.2 b.2) m = l := by
  have hcmp : Sort.Lawful (fun a b : α × Nat => compare a.2 b.2) := Sort.Lawful.nat.comap Prod.snd
  have hperm : (Sort.stableSort (fun a b => compare a.2 b.2) m).Perm l :=
    (Sort.stableSort_perm _ m).trans hp
  have hsorted₁ := Sort.stableSort_sorted hcmp m
  have hsorted₂ : l.Pairwise (fun a b => compare a.2 b.2 ≠ .gt) :=
    hstrict.imp fun {a b} hlt => by rw [Nat.compare_ne_gt]; omega
  refine Sort.eq_of_perm_of_sorted hcmp ?_ hperm hsorted₁ hsorted₂
  intro a ha b hb hcmpEq
  have ha' : a ∈ l := hperm.mem_iff.mp ha
  have heq : a.2 = b.2 := Nat.compare_eq_eq.mp hcmpEq
  exact pairwise_snd_lt_inj hstrict a ha' b hb heq

namespace Group

/-- Global 0-based index of the first input row whose group key equals `k`. -/
def firstSeqIn (rows : List (List Value × List Value)) (k : List GKey) : Nat :=
  rows.findIdx (fun r => r.1.map gkey == k)

private theorem firstSeqIn_append_of_mem (pre suf : List (List Value × List Value))
    (k : List GKey) (h : ∃ r ∈ pre, r.1.map gkey = k) :
    firstSeqIn (pre ++ suf) k = firstSeqIn pre k := by
  induction pre with
  | nil => obtain ⟨_, hmem, _⟩ := h; cases hmem
  | cons r rs ih =>
    simp only [firstSeqIn, List.cons_append, List.findIdx_cons]
    cases heq : (r.1.map gkey == k) with
    | true => rfl
    | false =>
      have hne : r.1.map gkey ≠ k := by simpa using heq
      obtain ⟨r', hr', hk⟩ := h
      rcases List.mem_cons.mp hr' with rfl | hr''
      · exact absurd hk hne
      · simp only [firstSeqIn] at ih
        rw [ih ⟨r', hr'', hk⟩]

private theorem firstSeqIn_lt_length (pre : List (List Value × List Value)) (k : List GKey)
    (h : ∃ r ∈ pre, r.1.map gkey = k) : firstSeqIn pre k < pre.length := by
  obtain ⟨r, hr, hk⟩ := h
  exact List.findIdx_lt_length_of_exists ⟨r, hr, by simp [hk]⟩

private theorem firstSeqIn_append_singleton_new (pre : List (List Value × List Value))
    (r : List Value × List Value) (hnone : ∀ x ∈ pre, x.1.map gkey ≠ r.1.map gkey) :
    firstSeqIn (pre ++ [r]) (r.1.map gkey) = pre.length := by
  induction pre with
  | nil => simp [firstSeqIn]
  | cons x xs ih =>
    have hne : (x.1.map gkey == r.1.map gkey) = false := by
      simp [hnone x List.mem_cons_self]
    simp only [firstSeqIn, List.cons_append, List.findIdx_cons, hne, Bool.false_eq_true,
      ↓reduceIte, List.length_cons]
    simp only [firstSeqIn] at ih
    rw [ih (fun y hy => hnone y (List.mem_cons_of_mem _ hy))]

/-- Every group produced by `groupAcc` appears in the input at its `firstSeqIn`, and those
first-occurrence indices strictly increase in group-output order. -/
theorem firstSeqIn_inv {σ : Type} (ops : SumOps σ) (kinds : List AggKind) :
    ∀ (pre suf : List (List Value × List Value)) (gs gs' : List (Group σ)),
      Distinct gs →
      (∀ k, (∃ g ∈ gs, g.key = k) ↔ (∃ r ∈ pre, r.1.map gkey = k)) →
      (gs.map fun g => (g, firstSeqIn pre g.key)).Pairwise (fun a b => a.2 < b.2) →
      suf.foldlM (insertRow ops kinds) gs = .ok gs' →
      (gs'.map fun g => (g, firstSeqIn (pre ++ suf) g.key)).Pairwise (fun a b => a.2 < b.2)
  | pre, [], gs, gs', _, _, hpw, hok => by
    simp only [List.foldlM_nil] at hok
    have : gs = gs' := by simpa [pure, Except.pure] using hok
    subst this
    simpa using hpw
  | pre, r :: suf, gs, gs', hdist, hkeys, hpw, hok => by
    simp only [List.foldlM_cons] at hok
    cases hstep : insertRow ops kinds gs r with
    | error e => rw [hstep] at hok; cases hok
    | ok gs1 =>
      rw [hstep] at hok
      have hok' : suf.foldlM (insertRow ops kinds) gs1 = .ok gs' := by
        simpa [bind, Except.bind] using hok
      have hpre_eq : pre ++ r :: suf = (pre ++ [r]) ++ suf := by simp [List.append_assoc]
      rw [hpre_eq]
      rcases hl : lookup (r.1.map gkey) gs with _ | g0
      · -- New group appended at the end; its firstSeqIn is `pre.length`.
        rw [insertRow_of_lookup_none ops kinds gs r hl] at hstep
        cases hinit : stepAll ops (kinds.map (Acc.init ops)) r.2 with
        | error e => rw [hinit] at hstep; cases hstep
        | ok accs =>
          rw [hinit] at hstep
          have hgs1 : gs1 = gs ++ [⟨r.1.map gkey, r.1, accs⟩] := by
            simpa [Except.map] using hstep.symm
          subst hgs1
          have hdist1 : Distinct (gs ++ [⟨r.1.map gkey, r.1, accs⟩]) :=
            distinct_append_singleton hdist hl
          have hnone_pre : ∀ x ∈ pre, x.1.map gkey ≠ r.1.map gkey := by
            intro x hx hxe
            have : ∃ g ∈ gs, g.key = r.1.map gkey := (hkeys _).mpr ⟨x, hx, hxe⟩
            obtain ⟨g, hg, hgk⟩ := this
            exact lookup_eq_none_iff.mp hl g hg hgk
          have hkeys1 : ∀ k, (∃ g ∈ gs ++ [⟨r.1.map gkey, r.1, accs⟩], g.key = k) ↔
              (∃ x ∈ pre ++ [r], x.1.map gkey = k) := by
            intro k
            constructor
            · rintro ⟨g, hg, rfl⟩
              rcases List.mem_append.mp hg with hg | hg
              · obtain ⟨x, hx, hxk⟩ := (hkeys g.key).mp ⟨g, hg, rfl⟩
                exact ⟨x, List.mem_append_left _ hx, hxk⟩
              · simp at hg; subst hg
                exact ⟨r, List.mem_append_right _ List.mem_cons_self, rfl⟩
            · rintro ⟨x, hx, hxk⟩
              rcases List.mem_append.mp hx with hx | hx
              · obtain ⟨g, hg, hgk⟩ := (hkeys _).mpr ⟨x, hx, hxk⟩
                exact ⟨g, List.mem_append_left _ hg, hgk⟩
              · simp only [List.mem_singleton] at hx
                rw [hx] at hxk
                exact ⟨⟨r.1.map gkey, r.1, accs⟩, List.mem_append_right _ List.mem_cons_self, hxk⟩
          have hpw_pre : (gs.map fun g => (g, firstSeqIn (pre ++ [r]) g.key)).Pairwise
              (fun a b => a.2 < b.2) := by
            have heq : gs.map (fun g => (g, firstSeqIn (pre ++ [r]) g.key)) =
                gs.map (fun g => (g, firstSeqIn pre g.key)) := by
              apply List.map_congr_left
              intro g hg
              have hmem := (hkeys g.key).mp ⟨g, hg, rfl⟩
              rw [firstSeqIn_append_of_mem pre [r] g.key hmem]
            rw [heq]; exact hpw
          have hpw1 : ((gs ++ [Group.mk (r.1.map gkey) r.1 accs]).map
              fun g => (g, firstSeqIn (pre ++ [r]) g.key)).Pairwise (fun a b => a.2 < b.2) := by
            rw [List.map_append, List.map_singleton, List.pairwise_append]
            refine ⟨hpw_pre, List.pairwise_singleton _ _, ?_⟩
            intro a ha b hb
            simp only [List.mem_singleton] at hb; subst hb
            obtain ⟨g, hg, rfl⟩ := List.mem_map.mp ha
            have hmem := (hkeys g.key).mp ⟨g, hg, rfl⟩
            rw [firstSeqIn_append_of_mem pre [r] g.key hmem,
              firstSeqIn_append_singleton_new pre r hnone_pre]
            exact firstSeqIn_lt_length pre g.key hmem
          exact firstSeqIn_inv ops kinds (pre ++ [r]) suf _ gs' hdist1 hkeys1 hpw1 hok'
      · -- Existing group updated in place; keys and their positions are unchanged.
        rw [insertRow_of_lookup_some ops kinds gs r hdist hl] at hstep
        cases hst : stepAll ops g0.accs r.2 with
        | error e => rw [hst] at hstep; cases hstep
        | ok accs' =>
          rw [hst] at hstep
          have hgs1 : gs1 = gs.map (setAccs (r.1.map gkey) accs') := by
            simpa [Except.map] using hstep.symm
          subst hgs1
          have hdist1 : Distinct (gs.map (setAccs (r.1.map gkey) accs')) :=
            List.pairwise_map.mpr (hdist.imp fun {a b} h => by
              simpa [setAccs_key] using h)
          have hkeys_same : ∀ k, (∃ g ∈ gs.map (setAccs (r.1.map gkey) accs'), g.key = k) ↔
              (∃ g ∈ gs, g.key = k) := by
            intro k
            constructor
            · rintro ⟨g, hg, rfl⟩
              obtain ⟨g', hg', rfl⟩ := List.mem_map.mp hg
              exact ⟨g', hg', (setAccs_key _ _ _).symm⟩
            · rintro ⟨g, hg, rfl⟩
              exact ⟨setAccs (r.1.map gkey) accs' g, List.mem_map_of_mem hg, setAccs_key _ _ _⟩
          have hkeys1 : ∀ k, (∃ g ∈ gs.map (setAccs (r.1.map gkey) accs'), g.key = k) ↔
              (∃ x ∈ pre ++ [r], x.1.map gkey = k) := by
            intro k
            rw [hkeys_same, hkeys]
            constructor
            · rintro ⟨x, hx, hxk⟩; exact ⟨x, List.mem_append_left _ hx, hxk⟩
            · rintro ⟨x, hx, hxk⟩
              rcases List.mem_append.mp hx with hx | hx
              · exact ⟨x, hx, hxk⟩
              · simp at hx; subst hx
                exact (hkeys _).mp ⟨g0, (lookup_eq_some hl).1, (lookup_eq_some hl).2.trans hxk⟩
          have hpw1 : ((gs.map (setAccs (r.1.map gkey) accs')).map
              fun g => (g, firstSeqIn (pre ++ [r]) g.key)).Pairwise (fun a b => a.2 < b.2) := by
            have hpw_raw : gs.Pairwise (fun a b => firstSeqIn pre a.key < firstSeqIn pre b.key) := by
              simpa [List.pairwise_map] using hpw
            rw [List.map_map, List.pairwise_map]
            refine List.Pairwise.imp_of_mem ?_ hpw_raw
            intro a b ha hb hlt
            simp only [Function.comp_def, setAccs_key]
            rw [firstSeqIn_append_of_mem pre [r] a.key ((hkeys a.key).mp ⟨a, ha, rfl⟩),
              firstSeqIn_append_of_mem pre [r] b.key ((hkeys b.key).mp ⟨b, hb, rfl⟩)]
            exact hlt
          exact firstSeqIn_inv ops kinds (pre ++ [r]) suf _ gs' hdist1 hkeys1 hpw1 hok'

theorem firstSeqIn_strict_of_groupAcc {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (rows : List (List Value × List Value)) (gs : List (Group σ))
    (h : groupAcc ops kinds rows = .ok gs) :
    (gs.map fun g => (g, firstSeqIn rows g.key)).Pairwise (fun a b => a.2 < b.2) :=
  firstSeqIn_inv ops kinds [] rows [] gs distinct_nil (by simp) List.Pairwise.nil h

/-- **Recursive repartitioning of a hot partition.** Re-hashing a single spilled partition `p`
with a fresh salted hash function `part₂` into `numSub` sub-partitions and merging each
sub-partition produces a permutation of `partMerge ops part₁ states p` (the exact same merged
groups with identical representatives and accumulators). -/
theorem partMerge_repartition {σ : Type} (ops : SumOps σ)
    (part₁ part₂ : List GKey → Nat) (numSub : Nat)
    (hpart₂ : ∀ k, part₂ k < numSub)
    (states : List (List (Group σ))) (hs : ∀ s ∈ states, Distinct s) (p : Nat) :
    ((List.range numSub).map fun q =>
      partMerge ops part₂ (states.map fun s => s.filter fun g => part₁ g.key == p) q).flatten.Perm
      (partMerge ops part₁ states p) := by
  have hs_sub : ∀ s ∈ states.map (fun s => s.filter fun g => part₁ g.key == p), Distinct s := by
    intro s hs'
    obtain ⟨s0, hs0, rfl⟩ := List.mem_map.mp hs'
    exact distinct_filter _ (hs s0 hs0)
  have hfold_sub :
      (states.map fun s => s.filter fun g => part₁ g.key == p).foldl (mergeGroups ops) [] =
        partMerge ops part₁ states p := by
    rw [List.foldl_map]
    rfl
  have hmap : ((List.range numSub).map fun q =>
      partMerge ops part₂ (states.map fun s => s.filter fun g => part₁ g.key == p) q) =
      ((List.range numSub).map fun q =>
        (partMerge ops part₁ states p).filter fun g => part₂ g.key == q) := by
    apply List.map_congr_left
    intro q _
    rw [partMerge_eq ops part₂ _ hs_sub q, hfold_sub]
  rw [hmap]
  exact range_filter_flatten_perm (fun g => part₂ g.key) numSub
    (partMerge ops part₁ states p) (fun g _ => hpart₂ g.key)

end Group

private theorem mem_mapM_except_ok {ε α β : Type} {f : α → Except ε β} :
    ∀ {xs : List α} {ys : List β}, xs.mapM f = .ok ys → ∀ y ∈ ys, ∃ x ∈ xs, f x = .ok y
  | [], ys, h, y, hy => by
    have : ys = [] := by simpa [List.mapM_nil, pure, Except.pure] using h.symm
    subst this; cases hy
  | x :: xs, ys, h, y, hy => by
    simp only [List.mapM_cons] at h
    cases hx : f x with
    | error e => rw [hx] at h; simp [bind, Except.bind] at h
    | ok y0 =>
      rw [hx] at h
      cases hxs : xs.mapM f with
      | error e => rw [hxs] at h; simp [bind, Except.bind] at h
      | ok ys0 =>
        rw [hxs] at h
        have hys : ys = y0 :: ys0 := by simpa [bind, Except.bind, pure, Except.pure] using h.symm
        subst hys
        rcases List.mem_cons.mp hy with rfl | hy'
        · exact ⟨x, List.mem_cons_self, hx⟩
        · obtain ⟨x', hx', hfx'⟩ := mem_mapM_except_ok hxs y hy'
          exact ⟨x', List.mem_cons_of_mem _ hx', hfx'⟩

open Group in
/-- **Partitioned hash spill for `GROUP BY` equals sequential `GROUP BY`.**
Pre-aggregating memory-bounded chunks into partial states, partitioning spilled partial states
into `numParts` buckets via `part`, merging each partition independently in flush order
(`partMerge`), tagging each merged group with its first-seen ordinal (`firstSeqIn`), and
sorting all partition outputs by that ordinal yields the exact sequential `Group.groupAcc`
result — same groups, same representatives, same accumulators, and exact first-occurrence order.
Combined with `Sort.externalSort_eq_stableSort` and `Group.partMerge_repartition`, this covers
multi-pass external merge and arbitrary recursive repartitioning of skewed partitions. -/
theorem spillGroupBy_eq_groupAcc {σ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (kinds : List AggKind) (numParts : Nat) (part : List GKey → Nat)
    (hpart : ∀ k, part k < numParts)
    (chunks : List (List (List Value × List Value)))
    (hargs : ∀ c ∈ chunks, ∀ r ∈ c, r.2.length = kinds.length) :
    Group.groupAcc ops kinds chunks.flatten =
      (chunks.mapM (Group.groupAcc ops kinds)).map fun states =>
        let mergedParts := ((List.range numParts).map fun p =>
          (Group.partMerge ops part states p).map fun g =>
            (g, Group.firstSeqIn chunks.flatten g.key)).flatten
        (Sort.stableSort (fun a b => compare a.2 b.2) mergedParts).map Prod.fst := by
  have hchunks := groupAcc_chunks ops hl kinds chunks hargs
  rcases hm : chunks.mapM (Group.groupAcc ops kinds) with e | states
  · rw [hchunks, hm]; rfl
  · have hfull : Group.groupAcc ops kinds chunks.flatten = .ok (states.foldl (mergeGroups ops) []) := by
      rw [hchunks, hm]; rfl
    rw [hfull]
    simp only [Except.map, Except.ok.injEq]
    have hsd : ∀ s ∈ states, Distinct s := by
      intro s hs
      obtain ⟨c, _, hc⟩ := mem_mapM_except_ok hm s hs
      exact groupAcc_distinct ops kinds c s hc
    let full := states.foldl (mergeGroups ops) []
    let tagged := full.map fun g => (g, firstSeqIn chunks.flatten g.key)
    have hparts_eq :
        ((List.range numParts).map fun p =>
          (partMerge ops part states p).map fun g => (g, firstSeqIn chunks.flatten g.key)).flatten =
        ((List.range numParts).map fun p =>
          full.filter fun g => part g.key == p).flatten.map
          (fun g => (g, firstSeqIn chunks.flatten g.key)) := by
      rw [List.map_flatten, List.map_map]
      congr 1
      apply List.map_congr_left
      intro p _
      simp only [Function.comp_def, partMerge_eq ops part states hsd p, full]
    have hperm :
        (((List.range numParts).map fun p =>
          (partMerge ops part states p).map fun g => (g, firstSeqIn chunks.flatten g.key)).flatten).Perm
          tagged := by
      rw [hparts_eq]
      exact (range_filter_flatten_perm (fun g => part g.key) numParts full
        (fun g _ => hpart g.key)).map _
    have hstrict : tagged.Pairwise (fun a b => a.2 < b.2) :=
      firstSeqIn_strict_of_groupAcc ops kinds chunks.flatten full hfull
    rw [sortBySeq_eq_of_perm_strict hperm hstrict]
    simp [tagged, full, List.map_map, Function.comp_def]

/-! ## Verified `HAVING` group-key predicate pushdown below `GROUP BY`

Justifies `push_having_below_groupby` in `src/logical/optimizer.rs`:
when `GROUP BY` has explicit keys (initial group state `[]`), a pure predicate depends only
on group key equivalence (`keyPred : List GKey → Bool`), and every aggregate kind is total
(`countStar`, `count`, `min`, `max`, `first`, `last`, `countDistinct`), filtering groups
after `GROUP BY` equals filtering input rows before `GROUP BY`. -/

/-- Aggregates whose step function cannot fail on any input value. -/
def AggKind.isTotal : AggKind → Bool
  | .countStar | .count | .min | .max | .first | .last | .countDistinct => true
  | .sum | .avg | .sumDistinct | .avgDistinct => false

theorem Acc.step_total {σ : Type} (ops : SumOps σ) (a : Acc σ) (v : Value)
    (ht : (Acc.kindOf a).isTotal = true) : ∃ a', Acc.step ops a v = .ok a' := by
  cases a <;> simp [Acc.kindOf, AggKind.isTotal] at ht <;> simp [Acc.step]

theorem Group.stepAll_total {σ : Type} (ops : SumOps σ) (accs : List (Acc σ)) (vs : List Value)
    (hlen : accs.length = vs.length)
    (ht : ∀ a ∈ accs, (Acc.kindOf a).isTotal = true) :
    ∃ accs', Group.stepAll ops accs vs = .ok accs' ∧
      (∀ a ∈ accs', (Acc.kindOf a).isTotal = true) ∧ accs'.length = accs.length := by
  induction accs generalizing vs with
  | nil =>
    cases vs with
    | nil => exact ⟨[], rfl, (fun _ h => by cases h), rfl⟩
    | cons _ _ => simp at hlen
  | cons a as ih =>
    cases vs with
    | nil => simp at hlen
    | cons v vs =>
      simp only [List.length_cons, Nat.succ.injEq] at hlen
      obtain ⟨a', ha'⟩ := Acc.step_total ops a v (ht a (by simp))
      obtain ⟨as', has', htas', hlen'⟩ := ih vs hlen (fun x hx => ht x (by simp [hx]))
      refine ⟨a' :: as', ?_, ?_, ?_⟩
      · rw [Group.stepAll_cons, ha', has']; rfl
      · intro x hx
        simp only [List.mem_cons] at hx
        rcases hx with rfl | hx
        · rw [Acc.kindOf_step ops ha']; exact ht a (by simp)
        · exact htas' x hx
      · simp [hlen']

theorem Group.insertRow_total {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (gs : List (Group σ)) (row : List Value × List Value)
    (hkt : ∀ k ∈ kinds, k.isTotal = true)
    (hrow : row.2.length = kinds.length)
    (hgs : ∀ g ∈ gs, g.accs.length = kinds.length ∧ ∀ a ∈ g.accs, (Acc.kindOf a).isTotal = true) :
    ∃ gs', Group.insertRow ops kinds gs row = .ok gs' ∧
      (∀ g ∈ gs', g.accs.length = kinds.length ∧ ∀ a ∈ g.accs, (Acc.kindOf a).isTotal = true) := by
  induction gs with
  | nil =>
    have hinit_len : (kinds.map (Acc.init ops)).length = row.2.length := by simp [hrow]
    have hinit_tot : ∀ a ∈ kinds.map (Acc.init ops), (Acc.kindOf a).isTotal = true := by
      intro a ha
      rw [List.mem_map] at ha
      rcases ha with ⟨k, hk, rfl⟩
      rw [Acc.kindOf_init]; exact hkt k hk
    obtain ⟨accs', haccs', hta', hlen'⟩ := Group.stepAll_total ops _ row.2 hinit_len hinit_tot
    refine ⟨[⟨row.1.map gkey, row.1, accs'⟩], ?_, ?_⟩
    · rw [Group.insertRow_nil, haccs']; rfl
    · intro g hg
      simp only [List.mem_singleton] at hg
      subst hg
      exact ⟨by simpa using hlen', hta'⟩
  | cons g gs ih =>
    by_cases hk : g.key = row.1.map gkey
    · obtain ⟨hglen, hgtot⟩ := hgs g (by simp)
      obtain ⟨accs', haccs', hta', hlen'⟩ := Group.stepAll_total ops g.accs row.2 (by omega) hgtot
      refine ⟨{ g with accs := accs' } :: gs, ?_, ?_⟩
      · rw [Group.insertRow_cons_of_eq ops kinds g gs row hk, haccs']; rfl
      · intro g' hg'
        simp only [List.mem_cons] at hg'
        rcases hg' with rfl | hg'
        · exact ⟨by simpa [hglen] using hlen', hta'⟩
        · exact hgs g' (by simp [hg'])
    · obtain ⟨gs', hgs', hinv'⟩ := ih (fun x hx => hgs x (by simp [hx]))
      refine ⟨g :: gs', ?_, ?_⟩
      · rw [Group.insertRow_cons_of_ne ops kinds g gs row hk, hgs']; rfl
      · intro g' hg'
        simp only [List.mem_cons] at hg'
        rcases hg' with rfl | hg'
        · exact hgs g' (by simp)
        · exact hinv' g' hg'

theorem Group.insertRow_filter_keyPred_false {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (keyPred : List GKey → Bool) (gs gs' : List (Group σ)) (row : List Value × List Value)
    (hfalse : keyPred (row.1.map gkey) = false)
    (hins : Group.insertRow ops kinds gs row = .ok gs') :
    gs'.filter (fun g => keyPred g.key) = gs.filter (fun g => keyPred g.key) := by
  induction gs generalizing gs' with
  | nil =>
    rw [Group.insertRow_nil] at hins
    cases hstep : Group.stepAll ops (kinds.map (Acc.init ops)) row.2 with
    | error e => rw [hstep] at hins; cases hins
    | ok accs =>
      rw [hstep] at hins
      cases hins
      simp [hfalse]
  | cons g gs ih =>
    by_cases hk : g.key = row.1.map gkey
    · rw [Group.insertRow_cons_of_eq ops kinds g gs row hk] at hins
      cases hstep : Group.stepAll ops g.accs row.2 with
      | error e => rw [hstep] at hins; cases hins
      | ok accs =>
        rw [hstep] at hins
        cases hins
        simp [hk, hfalse]
    · rw [Group.insertRow_cons_of_ne ops kinds g gs row hk] at hins
      cases hrec : Group.insertRow ops kinds gs row with
      | error e => rw [hrec] at hins; cases hins
      | ok gs1 =>
        rw [hrec] at hins
        cases hins
        simp only [List.filter_cons]
        cases keyPred g.key <;> simp [ih gs1 hrec]

theorem Group.insertRow_filter_keyPred_true {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (keyPred : List GKey → Bool) (gs : List (Group σ)) (row : List Value × List Value)
    (htrue : keyPred (row.1.map gkey) = true) :
    (Group.insertRow ops kinds gs row).map (·.filter fun g => keyPred g.key) =
      Group.insertRow ops kinds (gs.filter fun g => keyPred g.key) row := by
  induction gs with
  | nil =>
    rw [List.filter_nil, Group.insertRow_nil]
    cases Group.stepAll ops (kinds.map (Acc.init ops)) row.2 with
    | error e => rfl
    | ok accs => simp [htrue]
  | cons g gs ih =>
    by_cases hk : g.key = row.1.map gkey
    · have hpg : keyPred g.key = true := by rw [hk]; exact htrue
      have hfl : (g :: gs).filter (fun x => keyPred x.key) =
          g :: gs.filter (fun x => keyPred x.key) := by simp [hpg]
      rw [hfl, Group.insertRow_cons_of_eq ops kinds g gs row hk,
        Group.insertRow_cons_of_eq ops kinds g _ row hk]
      cases Group.stepAll ops g.accs row.2 with
      | error e => rfl
      | ok accs => simp [hpg]
    · rw [Group.insertRow_cons_of_ne ops kinds g gs row hk]
      cases hpg : keyPred g.key with
      | true =>
        have hfl : (g :: gs).filter (fun x => keyPred x.key) =
            g :: gs.filter (fun x => keyPred x.key) := by simp [hpg]
        rw [hfl, Group.insertRow_cons_of_ne ops kinds g _ row hk, ← ih]
        cases Group.insertRow ops kinds gs row with
        | error e => rfl
        | ok gs1 => simp [hpg]
      | false =>
        have hfl : (g :: gs).filter (fun x => keyPred x.key) =
            gs.filter (fun x => keyPred x.key) := by simp [hpg]
        rw [hfl, ← ih]
        cases Group.insertRow ops kinds gs row with
        | error e => rfl
        | ok gs1 => simp [hpg]

private theorem foldlM_insertRow_filter_keyPred {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (keyPred : List GKey → Bool) (rows : List (List Value × List Value)) (gs : List (Group σ))
    (hkt : ∀ k ∈ kinds, k.isTotal = true)
    (hargs : ∀ r ∈ rows, r.2.length = kinds.length)
    (hgs : ∀ g ∈ gs, g.accs.length = kinds.length ∧ ∀ a ∈ g.accs, (Acc.kindOf a).isTotal = true) :
    (rows.foldlM (Group.insertRow ops kinds) gs).map (·.filter fun g => keyPred g.key) =
      (rows.filter fun r => keyPred (r.1.map gkey)).foldlM (Group.insertRow ops kinds)
        (gs.filter fun g => keyPred g.key) := by
  induction rows generalizing gs with
  | nil => rfl
  | cons r rs ih =>
    simp only [List.foldlM_cons, List.filter_cons]
    have hr_len : r.2.length = kinds.length := hargs r (by simp)
    have hrs_len : ∀ x ∈ rs, x.2.length = kinds.length := fun x hx => hargs x (by simp [hx])
    obtain ⟨gs1, hins, hgs1⟩ := Group.insertRow_total ops kinds gs r hkt hr_len hgs
    cases hpr : keyPred (r.1.map gkey) with
    | true =>
      have hcomm := Group.insertRow_filter_keyPred_true ops kinds keyPred gs r hpr
      rw [hins] at hcomm
      have hins_filt : Group.insertRow ops kinds (gs.filter fun g => keyPred g.key) r =
          .ok (gs1.filter fun g => keyPred g.key) := hcomm.symm
      simp only [hins, Bind.bind, Except.bind, ite_true, List.foldlM_cons, hins_filt]
      exact ih gs1 hrs_len hgs1
    | false =>
      have hsame := Group.insertRow_filter_keyPred_false ops kinds keyPred gs gs1 r hpr hins
      simp only [hins, Bind.bind, Except.bind, Bool.false_eq_true, ite_false]
      rw [ih gs1 hrs_len hgs1, hsame]

/-- **Verified `HAVING` group-key predicate pushdown below `GROUP BY`.**
When every aggregate is total (cannot fail on any input row, e.g. `COUNT(*)`, `COUNT`, `MIN`,
`MAX`, `FIRST`, `LAST`, `COUNT(DISTINCT)`), filtering groups by a group-key predicate after
`GROUP BY` returns the exact same groups, representatives, accumulators, and first-occurrence
order as filtering input rows before `GROUP BY`. -/
theorem groupAcc_filter_keyPred {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (keyPred : List GKey → Bool) (rows : List (List Value × List Value))
    (hkt : ∀ k ∈ kinds, k.isTotal = true)
    (hargs : ∀ r ∈ rows, r.2.length = kinds.length) :
    (Group.groupAcc ops kinds rows).map (·.filter fun g => keyPred g.key) =
      Group.groupAcc ops kinds (rows.filter fun r => keyPred (r.1.map gkey)) := by
  unfold Group.groupAcc
  simpa using foldlM_insertRow_filter_keyPred ops kinds keyPred rows [] hkt hargs
    (by intro _ h; cases h)

end Logq
