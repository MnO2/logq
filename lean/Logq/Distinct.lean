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
* `dedup_groups_of_returned_keys`: DISTINCT does nothing to the rows of a grouping when each of them
  holds the group's keys, so the planner drops it (`SELECT DISTINCT k, count(*) ... GROUP BY k`).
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

/-- `dedup` keeps every row whose key is new. -/
private theorem foldl_dedupStep_of_new (rows : List (List Value)) :
    ∀ acc : List (List Value) × List (List GKey),
      rows.Pairwise (fun a b => rowKey a ≠ rowKey b) → (∀ r ∈ rows, rowKey r ∉ acc.2) →
      rows.foldl dedupStep acc = (acc.1 ++ rows, acc.2 ++ rows.map rowKey) := by
  induction rows with
  | nil => intro acc _ _; simp
  | cons r rows ih =>
    intro acc hp hn
    obtain ⟨hr, hp'⟩ := List.pairwise_cons.1 hp
    have hs : dedupStep acc r = (acc.1 ++ [r], acc.2 ++ [rowKey r]) := by
      simp [dedupStep, hn r List.mem_cons_self]
    rw [List.foldl_cons, hs, ih _ hp' ?_]
    · simp
    · intro x hx hm
      rcases List.mem_append.1 hm with hm | hm
      · exact hn x (List.mem_cons_of_mem _ hx) hm
      · exact hr x hx (List.mem_singleton.1 hm).symm

/-- **DISTINCT does nothing to the rows of a grouping that hold every key.** `row` is what the SELECT
list makes of a group, `pick` reads the group's key back from it, and `kept` are the groups that
HAVING keeps. Justifies `GroupedSelect::bind_clauses` (`src/logical/binding/grouping.rs`), which drops DISTINCT
from such a query, so that ORDER BY can use whatever a group has. -/
theorem dedup_groups_of_returned_keys {σ : Type} (ops : SumOps σ) (kinds : List AggKind)
    (rows : List (List Value × List Value)) (gs kept : List (Group σ))
    (h : Group.groupAcc ops kinds rows = .ok gs) (hk : kept.Sublist gs)
    (row : Group σ → List Value) (pick : List GKey → List GKey)
    (hpick : ∀ g ∈ kept, pick (rowKey (row g)) = g.key) :
    dedup (kept.map row) = kept.map row := by
  have hd : kept.Pairwise fun a b => a.key ≠ b.key := (groupAcc_distinct ops kinds rows gs h).sublist hk
  rw [dedup_eq_foldl, foldl_dedupStep_of_new]
  · simp
  · rw [List.pairwise_map]
    refine List.Pairwise.imp_of_mem (fun ha hb hne he => hne ?_) hd
    rw [← hpick _ ha, ← hpick _ hb, he]
  · simp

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

/-- One step of deduplicating sequence-tagged rows against a set of already-seen keys. -/
def dedupTaggedStep (acc : List (List Value × Nat) × List (List GKey)) (e : List Value × Nat) :
    List (List Value × Nat) × List (List GKey) :=
  if acc.2.contains (rowKey e.1) then acc else (acc.1 ++ [e], acc.2 ++ [rowKey e.1])

/-- Keep the first occurrence of every row in `tagged` whose key is not already in `seen`. -/
def dedupAfterKeys (seen : List (List GKey)) (tagged : List (List Value × Nat)) :
    List (List Value × Nat) :=
  (tagged.foldl dedupTaggedStep ([], seen)).1

private theorem foldl_dedupStep_append_acc (rows : List (List Value))
    (out : List (List Value)) (seen : List (List GKey)) :
    (rows.foldl dedupStep (out, seen)).1 = out ++ (rows.foldl dedupStep ([], seen)).1 ∧
    (rows.foldl dedupStep (out, seen)).2 = (rows.foldl dedupStep ([], seen)).2 := by
  induction rows generalizing out seen with
  | nil => simp
  | cons r rs ih =>
    simp only [List.foldl_cons, dedupStep, List.nil_append]
    split
    · exact ih out seen
    · have h1 := ih (out ++ [r]) (seen ++ [rowKey r])
      have h2 := ih [r] (seen ++ [rowKey r])
      constructor
      · rw [h1.1, h2.1, List.append_assoc]
      · rw [h1.2, h2.2]

private theorem foldl_dedupTaggedStep_append_acc (tagged : List (List Value × Nat))
    (out : List (List Value × Nat)) (seen : List (List GKey)) :
    (tagged.foldl dedupTaggedStep (out, seen)).1 =
      out ++ (tagged.foldl dedupTaggedStep ([], seen)).1 ∧
    (tagged.foldl dedupTaggedStep (out, seen)).2 =
      (tagged.foldl dedupTaggedStep ([], seen)).2 := by
  induction tagged generalizing out seen with
  | nil => simp
  | cons e es ih =>
    simp only [List.foldl_cons, dedupTaggedStep, List.nil_append]
    split
    · exact ih out seen
    · have h1 := ih (out ++ [e]) (seen ++ [rowKey e.1])
      have h2 := ih [e] (seen ++ [rowKey e.1])
      constructor
      · rw [h1.1, h2.1, List.append_assoc]
      · rw [h1.2, h2.2]

private theorem dedup_keys_eq_map_rowKey (rows : List (List Value))
    (out : List (List Value)) (seen : List (List GKey)) :
    ∀ k, (rows.foldl dedupStep (out, seen)).2.contains k =
      (seen.contains k || (rows.map rowKey).contains k) := by
  induction rows generalizing out seen with
  | nil => intro k; simp
  | cons r rs ih =>
    intro k
    simp only [List.foldl_cons, dedupStep, List.map_cons, List.contains_cons]
    cases hc : seen.contains (rowKey r) with
    | true =>
      simp only [↓reduceIte]
      rw [ih out seen k]
      cases hk : (k == rowKey r) with
      | false => simp
      | true =>
        have heq : k = rowKey r := by simpa using hk
        subst heq
        rw [hc]; simp
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      rw [ih (out ++ [r]) (seen ++ [rowKey r]) k]
      simp only [List.contains_append, List.contains_cons, List.contains_nil, Bool.or_false]
      cases seen.contains k <;> cases (k == rowKey r) <;> simp

private theorem foldl_dedupStep_eq_of_same_seen (rows : List (List Value))
    (seen₁ seen₂ : List (List GKey))
    (hsame : ∀ k, seen₁.contains k = seen₂.contains k) :
    (rows.foldl dedupStep ([], seen₁)).1 = (rows.foldl dedupStep ([], seen₂)).1 := by
  induction rows generalizing seen₁ seen₂ with
  | nil => rfl
  | cons r rs ih =>
    simp only [List.foldl_cons, dedupStep, List.nil_append, hsame (rowKey r)]
    split
    · exact ih seen₁ seen₂ hsame
    · rw [(foldl_dedupStep_append_acc rs [r] (seen₁ ++ [rowKey r])).1,
        (foldl_dedupStep_append_acc rs [r] (seen₂ ++ [rowKey r])).1]
      congr 1
      apply ih
      intro k
      rw [List.contains_append, List.contains_append, hsame k]

private theorem dedupTagged_map_fst (tagged : List (List Value × Nat))
    (seen : List (List GKey)) :
    (dedupAfterKeys seen tagged).map Prod.fst =
      ((tagged.map Prod.fst).foldl dedupStep ([], seen)).1 := by
  induction tagged generalizing seen with
  | nil => rfl
  | cons e es ih =>
    simp only [dedupAfterKeys, List.foldl_cons, dedupTaggedStep, List.map_cons, dedupStep,
      List.nil_append]
    split
    · exact ih seen
    · rw [(foldl_dedupTaggedStep_append_acc es [e] (seen ++ [rowKey e.1])).1,
        (foldl_dedupStep_append_acc (es.map Prod.fst) [e.1] (seen ++ [rowKey e.1])).1]
      simp only [List.map_append, List.map_singleton]
      congr 1
      exact ih (seen ++ [rowKey e.1])

private theorem dedup_split_afterKeys (prefixRows tailRows : List (List Value)) :
    dedup (prefixRows ++ tailRows) =
      dedup prefixRows ++ (dedupAfterKeys (prefixRows.map rowKey) (tailRows.zipIdx 0)).map Prod.fst := by
  rw [dedup_eq_foldl, List.foldl_append]
  have hp : prefixRows.foldl dedupStep ([], []) =
      ((prefixRows.foldl dedupStep ([], [])).1, (prefixRows.foldl dedupStep ([], [])).2) := rfl
  rw [hp, (foldl_dedupStep_append_acc tailRows _ _).1]
  have hpref : (prefixRows.foldl dedupStep ([], [])).1 = dedup prefixRows := rfl
  rw [hpref]
  congr 1
  have hsame : ∀ k, (prefixRows.foldl dedupStep ([], [])).2.contains k = (prefixRows.map rowKey).contains k := by
    intro k
    simpa using dedup_keys_eq_map_rowKey prefixRows [] [] k
  rw [foldl_dedupStep_eq_of_same_seen tailRows _ (prefixRows.map rowKey) hsame]
  rw [dedupTagged_map_fst, List.zipIdx_map_fst]

private theorem contains_filter_eq {α : Type} [BEq α] [LawfulBEq α] (q : α → Bool)
    (l : List α) (k : α) (hq : q k = true) :
    (l.filter q).contains k = l.contains k := by
  induction l with
  | nil => simp
  | cons x xs _ =>
    simp only [List.filter_cons, List.contains_cons]
    cases hqx : q x with
    | true => simp [hq]
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      have hne : (k == x) = false := by
        cases hkx : (k == x) with
        | false => rfl
        | true =>
          have : k = x := by simpa using hkx
          subst this
          rw [hq] at hqx; cases hqx
      simp [hne, hq]

/-- Restricting both the seen keys and the incoming tagged rows to keys matching `q` commutes
with `dedupAfterKeys`. -/
theorem dedupAfterKeys_filter_comm (q : List GKey → Bool) :
    ∀ (tagged : List (List Value × Nat)) (seen : List (List GKey)),
      dedupAfterKeys (seen.filter q) (tagged.filter fun e => q (rowKey e.1)) =
        (dedupAfterKeys seen tagged).filter fun e => q (rowKey e.1)
  | [], _ => rfl
  | e :: es, seen => by
    simp only [dedupAfterKeys, List.filter_cons, List.foldl_cons, dedupTaggedStep, List.nil_append]
    cases hqe : q (rowKey e.1) with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      cases hmem : seen.contains (rowKey e.1) with
      | true =>
        simp only [↓reduceIte]
        exact dedupAfterKeys_filter_comm q es seen
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        rw [(foldl_dedupTaggedStep_append_acc es [e] (seen ++ [rowKey e.1])).1]
        rw [List.filter_append, List.filter_cons, hqe]
        simp only [Bool.false_eq_true, ↓reduceIte, List.filter_nil, List.nil_append]
        have hseen : (seen ++ [rowKey e.1]).filter q = seen.filter q := by
          simp [List.filter_append, hqe]
        rw [← hseen]
        exact dedupAfterKeys_filter_comm q es (seen ++ [rowKey e.1])
    | true =>
      simp only [↓reduceIte, List.foldl_cons, dedupTaggedStep, List.nil_append,
        contains_filter_eq q seen (rowKey e.1) hqe]
      cases hmem : seen.contains (rowKey e.1) with
      | true =>
        simp only [↓reduceIte]
        exact dedupAfterKeys_filter_comm q es seen
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        rw [(foldl_dedupTaggedStep_append_acc _ [e] _).1,
          (foldl_dedupTaggedStep_append_acc es [e] (seen ++ [rowKey e.1])).1]
        rw [List.filter_append, List.filter_cons, hqe]
        simp only [↓reduceIte, List.filter_nil, List.singleton_append]
        congr 1
        have hseen : seen.filter q ++ [rowKey e.1] = (seen ++ [rowKey e.1]).filter q := by
          simp [List.filter_append, hqe]
        rw [hseen]
        exact dedupAfterKeys_filter_comm q es (seen ++ [rowKey e.1])

private theorem dedupAfterKeys_sublist :
    ∀ (tagged : List (List Value × Nat)) (seen : List (List GKey)),
      (dedupAfterKeys seen tagged).Sublist tagged
  | [], _ => List.Sublist.slnil
  | e :: es, seen => by
    simp only [dedupAfterKeys, List.foldl_cons, dedupTaggedStep, List.nil_append]
    split
    · exact List.Sublist.cons e (dedupAfterKeys_sublist es seen)
    · rw [(foldl_dedupTaggedStep_append_acc es [e] (seen ++ [rowKey e.1])).1]
      exact List.Sublist.cons_cons e (dedupAfterKeys_sublist es (seen ++ [rowKey e.1]))

/-- **Partitioned hash spill for `DISTINCT` equals sequential `DISTINCT`.**
When `BatchDistinctOperator` streams `dedup prefixRows` demand-driven in memory, then hits
its memory budget and partitions both the already-emitted keys and the sequence-tagged
remaining rows (`tailRows.zipIdx 0`) across `numParts` hash partitions via `part`,
deduplicates each partition independently against its partition of emitted keys, and merges
the surviving `(row, seq)` pairs across partitions by `seq`, the concatenated output equals
exact sequential `dedup (prefixRows ++ tailRows)` (preserving first-occurrence order). -/
theorem spillDistinct_eq_dedup (numParts : Nat) (part : List GKey → Nat)
    (hpart : ∀ k, part k < numParts)
    (prefixRows tailRows : List (List Value)) :
    dedup prefixRows ++
      (Sort.stableSort (fun a b => compare a.2 b.2)
        (((List.range numParts).map fun p =>
          let emittedP := (prefixRows.map rowKey).filter fun k => part k == p
          let tailP := (tailRows.zipIdx 0).filter fun e => part (rowKey e.1) == p
          dedupAfterKeys emittedP tailP).flatten)).map Prod.fst
      = dedup (prefixRows ++ tailRows) := by
  rw [dedup_split_afterKeys]
  congr 1
  congr 1
  let target := dedupAfterKeys (prefixRows.map rowKey) (tailRows.zipIdx 0)
  have hmap :
      ((List.range numParts).map fun p =>
        dedupAfterKeys ((prefixRows.map rowKey).filter fun k => part k == p)
          ((tailRows.zipIdx 0).filter fun e => part (rowKey e.1) == p)) =
      ((List.range numParts).map fun p =>
        target.filter fun e => part (rowKey e.1) == p) := by
    apply List.map_congr_left
    intro p _
    exact dedupAfterKeys_filter_comm (fun k => part k == p) (tailRows.zipIdx 0)
      (prefixRows.map rowKey)
  rw [hmap]
  have hperm := range_filter_flatten_perm (fun e : List Value × Nat => part (rowKey e.1))
    numParts target (fun e _ => hpart (rowKey e.1))
  have hstrict : target.Pairwise (fun a b => a.2 < b.2) :=
    (Sort.zipIdx_pairwise_snd_lt tailRows 0).sublist (dedupAfterKeys_sublist _ _)
  exact sortBySeq_eq_of_perm_strict hperm hstrict

end Logq
