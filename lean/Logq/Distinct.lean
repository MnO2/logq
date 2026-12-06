import Logq.Query
import Logq.GroupMerge

/-!
# Parallel DISTINCT equals sequential DISTINCT

`SELECT DISTINCT` keeps the first occurrence of every distinct row (`dedup`, the semantics of
`DistinctStream` and of `BatchDistinctOperator`). The parallel pipeline computes it as a grouping
with no aggregates (`Node::try_build_parallel_distinct`, `src/execution/types/batch_paths.rs`): each worker
groups its contiguous chunk of the input by every projected column (`PartialAggregateState`), the
consumer merges the chunk states in task order (`PartialAggregateState::merge`), and the output
rows are the groups' representative key values (`PartialAggregateState::finish`).

## Results

* `dedup_eq_groupAcc`: DISTINCT is the representatives of grouping by the whole row with no
  aggregates, in order, for any accumulator arithmetic.
* `dedup_chunks`: for any split of the input into consecutive chunks, merging the chunk
  groupings in task order and taking the representatives is DISTINCT of the whole input. This is
  `groupAcc_chunks` with no aggregates, whose hypotheses then hold trivially: there is no SUM or
  AVG addition, no MIN or MAX, and every row carries its zero aggregate arguments. The theorem
  still takes lawful accumulator arithmetic, as `groupAcc_chunks` does (`intOps_lawful` provides
  it); no accumulator is ever stepped or merged, so the f64 accumulators of the Rust code, which
  are not lawful, play no part.
-/

namespace Logq

open Value

/-- One step of `dedup`: the rows kept so far and their keys. -/
def dedupStep (acc : List (List Value) × List (List GKey)) (vs : List Value) :
    List (List Value) × List (List GKey) :=
  if acc.2.contains (rowKey vs) then acc else (acc.1 ++ [vs], acc.2 ++ [rowKey vs])

theorem dedup_eq_foldl (rows : List (List Value)) :
    dedup rows = (rows.foldl dedupStep ([], [])).1 := rfl

/-- A row of DISTINCT as a grouping row: its values are the key, with no aggregate arguments. -/
def distinctRow (vs : List Value) : List Value × List Value := (vs, [])

namespace Group

variable {σ : Type} (ops : SumOps σ)

private theorem except_map_ok' {ε α β : Type} (f : α → β) (a : α) :
    (Except.ok a : Except ε α).map f = .ok (f a) := rfl

/-- With no accumulators, re-setting the accumulators of the group with key `k` changes
nothing. -/
theorem map_setAccs_nil (k : List GKey) (gs : List (Group σ)) (h : ∀ g ∈ gs, g.accs = []) :
    gs.map (setAccs k []) = gs := by
  conv => rhs; rw [← List.map_id gs]
  apply List.map_congr_left
  intro g hg
  have hg' := h g hg
  unfold setAccs
  split
  · rcases g with ⟨key, rep, accs⟩
    simp only at hg'
    subst hg'
    rfl
  · rfl

/-- The grouping states of DISTINCT: distinct keys, no accumulators, and the kept rows and keys
of `dedup` as representatives and keys. -/
structure DedupInv (gs : List (Group σ)) (acc : List (List Value) × List (List GKey)) : Prop where
  distinct : Distinct gs
  noAccs : ∀ g ∈ gs, g.accs = []
  reps : acc.1 = gs.map (·.rep)
  keys : acc.2 = gs.map (·.key)

/-- Inserting a row with no aggregates is a step of `dedup`. -/
theorem insertRow_dedupStep (gs : List (Group σ)) (acc : List (List Value) × List (List GKey))
    (vs : List Value) (hi : DedupInv gs acc) :
    ∃ gs', insertRow ops [] gs (distinctRow vs) = .ok gs' ∧ DedupInv gs' (dedupStep acc vs) := by
  rcases hl : lookup (vs.map gkey) gs with _ | g
  · refine ⟨gs ++ [⟨vs.map gkey, vs, []⟩], ?_, ?_⟩
    · rw [insertRow_of_lookup_none ops [] gs (distinctRow vs) hl]
      rfl
    · have hm : rowKey vs ∉ acc.2 := by
        rw [hi.keys, rowKey]
        intro hm
        obtain ⟨g, hg, hk⟩ := List.mem_map.1 hm
        exact lookup_eq_none_iff.1 hl g hg hk
      have hn : dedupStep acc vs = (acc.1 ++ [vs], acc.2 ++ [rowKey vs]) := by
        simp [dedupStep, hm]
      rw [hn]
      exact ⟨distinct_append_singleton hi.distinct hl,
        fun g hg => by
          rcases List.mem_append.1 hg with hg | hg
          · exact hi.noAccs g hg
          · simp at hg; subst hg; rfl,
        by simp [hi.reps], by simp [hi.keys, rowKey]⟩
  · refine ⟨gs, ?_, ?_⟩
    · rw [insertRow_of_lookup_some ops [] gs (distinctRow vs) hi.distinct hl]
      have hg : g.accs = [] := hi.noAccs g (lookup_eq_some hl).1
      simp only [distinctRow, hg, stepAll_nil_right, except_map_ok']
      rw [map_setAccs_nil (vs.map gkey) gs hi.noAccs]
    · have hm : rowKey vs ∈ acc.2 := by
        rw [hi.keys, rowKey]
        exact List.mem_map.2 ⟨g, (lookup_eq_some hl).1, (lookup_eq_some hl).2⟩
      have hs : dedupStep acc vs = acc := by simp [dedupStep, hm]
      rw [hs]
      exact hi

theorem foldlM_insertRow_dedup (rows : List (List Value)) :
    ∀ (gs : List (Group σ)) (acc : List (List Value) × List (List GKey)), DedupInv gs acc →
      ((rows.map distinctRow).foldlM (insertRow ops []) gs).map (·.map (·.rep)) =
        .ok (rows.foldl dedupStep acc).1 := by
  induction rows with
  | nil =>
    intro gs acc hi
    simp only [List.map_nil, List.foldlM_nil, List.foldl_nil, hi.reps]
    rfl
  | cons vs rows ih =>
    intro gs acc hi
    obtain ⟨gs', hgs', hi'⟩ := insertRow_dedupStep ops gs acc vs hi
    simp only [List.map_cons, List.foldlM_cons, List.foldl_cons, hgs']
    exact ih gs' (dedupStep acc vs) hi'

end Group

open Group in
/-- DISTINCT is grouping by the whole row with no aggregates: the groups' representatives, in
order of first occurrence, are the rows `dedup` keeps. -/
theorem dedup_eq_groupAcc {σ : Type} (ops : SumOps σ) (rows : List (List Value)) :
    (Group.groupAcc ops [] (rows.map distinctRow)).map (·.map (·.rep)) = .ok (dedup rows) := by
  rw [dedup_eq_foldl]
  exact foldlM_insertRow_dedup ops rows [] ([], [])
    ⟨distinct_nil, by simp, rfl, rfl⟩

private theorem except_map_map' {ε α β γ : Type} (f : α → β) (g : β → γ) (x : Except ε α) :
    (x.map f).map g = x.map (g ∘ f) := by
  cases x <;> rfl

private theorem mapM_map' {ε α β γ : Type} (f : α → β) (g : β → Except ε γ) (xs : List α) :
    (xs.map f).mapM g = xs.mapM (g ∘ f) := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp [List.mapM_cons, ih]

/-- Parallel DISTINCT: split the input into consecutive chunks, group each chunk by the whole row
with no aggregates, merge the chunk states in task order and take the representatives. The
result is DISTINCT of the whole input, with the same rows in the same order. -/
theorem dedup_chunks {σ : Type} (ops : SumOps σ) (hl : ops.Lawful)
    (chunks : List (List (List Value))) :
    (chunks.mapM fun c => Group.groupAcc ops [] (c.map distinctRow)).map
        (fun states => (states.foldl (Group.mergeGroups ops) []).map (·.rep)) =
      .ok (dedup chunks.flatten) := by
  rw [← dedup_eq_groupAcc ops, List.map_flatten,
    groupAcc_chunks ops hl [] (chunks.map (·.map distinctRow))
      (by simp [distinctRow]),
    except_map_map', mapM_map']
  rfl

end Logq
