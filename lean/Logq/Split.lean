/-!
# Newline-aligned file range partitioning

Models `aligned_range` (`src/execution/pipeline/source.rs`), the specification of
`FileRangeReader` for splitting a plain input file across parallel scan workers at arbitrary
byte offsets without memory-mapping or rescanning file suffixes.

## Results

* `alignedSlice_eq_nextLineStart`: for every input `bs` and cell `s ≤ e ≤ bs.length`,
  `alignedSlice bs s e` equals the contiguous slice `slice bs (nextLineStart bs s) (nextLineStart bs e)`.
* `alignedRange_partition_concat`: concatenating `alignedSlice` across any monotone sequence of
  cutpoints `0 = c₀ ≤ c₁ ≤ … ≤ cₖ = bs.length` yields `bs` verbatim (zero dropped bytes, zero
  duplicated bytes, even across lines spanning multiple cells or files without a trailing `\n`).
* `alignedRange_nonempty_boundaries`: every non-empty `alignedSlice` begins at byte `0` or
  immediately after a `\n`, and ends at EOF or immediately after a `\n`.
-/

namespace Logq.Split

/-- ASCII newline byte `b'\n'` (`0x0A`). -/
def nlByte : UInt8 := 10

/-- Contiguous byte slice `bs[a..b]`. -/
def slice (bs : List UInt8) (a b : Nat) : List UInt8 :=
  (bs.drop a).take (b - a)

/-- First index `k ≥ pos` with `k < bs.length` and `bs[k] = nlByte`, or `bs.length` if none. -/
def firstNewlineFrom (bs : List UInt8) (pos : Nat) : Nat :=
  if h : pos < bs.length then
    if bs[pos] == nlByte then pos else firstNewlineFrom bs (pos + 1)
  else
    bs.length
termination_by bs.length - pos

/-- Canonical line-aligned boundary for cutpoint `c`:
`0` if `c = 0`, `bs.length` if `c ≥ bs.length`, otherwise one byte past the first `\n` at or
after `c - 1` (or `bs.length` if no such `\n` exists). -/
def nextLineStart (bs : List UInt8) (c : Nat) : Nat :=
  if c = 0 then 0
  else if c ≥ bs.length then bs.length
  else if firstNewlineFrom bs (c - 1) < bs.length then firstNewlineFrom bs (c - 1) + 1
  else bs.length

/-- Direct transcription of `aligned_range(data, start, end)` in
`src/execution/pipeline/source.rs`. -/
def alignedRange (bs : List UInt8) (start end_ : Nat) : Nat × Nat :=
  let s := min start bs.length
  let e := min end_ bs.length
  if s ≥ e then
    (e, e)
  else
    let alignedStart :=
      if s = 0 then
        some 0
      else if firstNewlineFrom bs (s - 1) < e - 1 then
        some (firstNewlineFrom bs (s - 1) + 1)
      else
        none
    match alignedStart with
    | none => (e, e)
    | some a =>
      let b :=
        if e = bs.length then
          e
        else if firstNewlineFrom bs (e - 1) < bs.length then
          firstNewlineFrom bs (e - 1) + 1
        else
          bs.length
      (a, b)

/-- The bytes covered by `alignedRange bs start end_`. -/
def alignedSlice (bs : List UInt8) (start end_ : Nat) : List UInt8 :=
  let r := alignedRange bs start end_
  slice bs r.1 r.2

/-! ## Properties of `firstNewlineFrom` -/

theorem firstNewlineFrom_le_len (bs : List UInt8) (pos : Nat) :
    firstNewlineFrom bs pos ≤ bs.length := by
  unfold firstNewlineFrom
  split
  · split
    · omega
    · exact firstNewlineFrom_le_len bs (pos + 1)
  · exact Nat.le_refl _
termination_by bs.length - pos

theorem le_firstNewlineFrom (bs : List UInt8) (pos : Nat) (hpos : pos ≤ bs.length) :
    pos ≤ firstNewlineFrom bs pos := by
  unfold firstNewlineFrom
  split
  · split
    · exact Nat.le_refl _
    · have ih := le_firstNewlineFrom bs (pos + 1) (by omega)
      omega
  · omega
termination_by bs.length - pos

theorem firstNewlineFrom_is_nl (bs : List UInt8) (pos : Nat)
    (hlt : firstNewlineFrom bs pos < bs.length) :
    bs[firstNewlineFrom bs pos]'hlt = nlByte := by
  unfold firstNewlineFrom at hlt ⊢
  split at hlt
  · rename_i hpos
    simp only [hpos, ↓reduceDIte]
    split at hlt
    · rename_i hnl
      simp only [hnl, ↓reduceIte]
      exact beq_iff_eq.mp hnl
    · rename_i hnl
      simp only [hnl]
      exact firstNewlineFrom_is_nl bs (pos + 1) hlt
  · exact absurd hlt (Nat.lt_irrefl _)
termination_by bs.length - pos

theorem firstNewlineFrom_none_before (bs : List UInt8) (pos k : Nat)
    (hlo : pos ≤ k) (hhi : k < firstNewlineFrom bs pos) :
    ∀ hk : k < bs.length, bs[k]'hk ≠ nlByte := by
  intro hk
  unfold firstNewlineFrom at hhi
  split at hhi
  · rename_i hpos
    split at hhi
    · omega
    · rename_i hnl
      by_cases heq : k = pos
      · subst heq; exact beq_eq_false_iff_ne.mp (Bool.eq_false_iff.mpr hnl)
      · exact firstNewlineFrom_none_before bs (pos + 1) k (by omega) hhi hk
  · omega
termination_by bs.length - pos

private theorem firstNewlineFrom_step_of_lt (bs : List UInt8) (m : Nat)
    (hlt : m < firstNewlineFrom bs m) :
    firstNewlineFrom bs m = firstNewlineFrom bs (m + 1) := by
  unfold firstNewlineFrom at hlt
  split at hlt
  · rename_i hm
    split at hlt
    · omega
    · rename_i hnl
      conv => lhs; unfold firstNewlineFrom
      simp [hm, hnl]
  · omega

theorem firstNewlineFrom_eq_of_ge (bs : List UInt8) {p q : Nat} (hpq : p ≤ q)
    (hge : q ≤ firstNewlineFrom bs p) :
    firstNewlineFrom bs p = firstNewlineFrom bs q := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le hpq
  induction k with
  | zero => simp
  | succ k ih =>
    have hprev : firstNewlineFrom bs p = firstNewlineFrom bs (p + k) := ih (by omega) (by omega)
    rw [hprev] at hge ⊢
    rw [← Nat.add_assoc]
    exact firstNewlineFrom_step_of_lt bs (p + k) (by omega)

theorem firstNewlineFrom_mono (bs : List UInt8) {p q : Nat} (hpq : p ≤ q) :
    firstNewlineFrom bs p ≤ firstNewlineFrom bs q := by
  by_cases hlt : firstNewlineFrom bs p < q
  · by_cases hq : q ≤ bs.length
    · exact Nat.le_trans (Nat.le_of_lt hlt) (le_firstNewlineFrom bs q hq)
    · have hq_eq : firstNewlineFrom bs q = bs.length := by
        unfold firstNewlineFrom
        split
        · omega
        · rfl
      rw [hq_eq]
      exact firstNewlineFrom_le_len bs p
  · have heq := firstNewlineFrom_eq_of_ge bs hpq (by omega)
    omega

/-! ## Properties of `nextLineStart` and `slice` -/

theorem nextLineStart_zero (bs : List UInt8) : nextLineStart bs 0 = 0 := by
  simp [nextLineStart]

theorem nextLineStart_len (bs : List UInt8) : nextLineStart bs bs.length = bs.length := by
  unfold nextLineStart
  by_cases h0 : bs.length = 0 <;> simp [h0]

theorem nextLineStart_le_len (bs : List UInt8) (c : Nat) :
    nextLineStart bs c ≤ bs.length := by
  unfold nextLineStart
  split
  · omega
  · split
    · omega
    · split <;> omega

theorem le_nextLineStart (bs : List UInt8) (c : Nat) (hc : c ≤ bs.length) :
    c ≤ nextLineStart bs c := by
  unfold nextLineStart
  split
  · omega
  · split
    · omega
    · have hle := le_firstNewlineFrom bs (c - 1) (by omega)
      split <;> omega

theorem nextLineStart_mono (bs : List UInt8) {a b : Nat} (hab : a ≤ b) :
    nextLineStart bs a ≤ nextLineStart bs b := by
  by_cases ha0 : a = 0
  · subst ha0; simp [nextLineStart_zero]
  · have hb0 : b ≠ 0 := by omega
    by_cases hbl : b ≥ bs.length
    · have hb_eq : nextLineStart bs b = bs.length := by
        simp [nextLineStart, hb0, hbl]
      rw [hb_eq]
      exact nextLineStart_le_len bs a
    · have hal : ¬ (a ≥ bs.length) := by omega
      have hmono := firstNewlineFrom_mono bs (p := a - 1) (q := b - 1) (by omega)
      unfold nextLineStart
      simp only [ha0, hb0, hal, hbl, ↓reduceIte]
      split <;> split <;> omega

theorem slice_empty (bs : List UInt8) (a b : Nat) (h : b ≤ a) :
    slice bs a b = [] := by
  unfold slice
  have : b - a = 0 := by omega
  simp [this]

theorem slice_full (bs : List UInt8) : slice bs 0 bs.length = bs := by
  simp [slice]

theorem slice_append (bs : List UInt8) {a b c : Nat} (hab : a ≤ b) (hbc : b ≤ c) :
    slice bs a b ++ slice bs b c = slice bs a c := by
  unfold slice
  have h1 : b - a + (c - b) = c - a := by omega
  have h2 : bs.drop b = (bs.drop a).drop (b - a) := by
    rw [List.drop_drop]
    congr 1
    omega
  rw [h2, ← h1, List.take_add]

/-! ## Headline theorems -/

/-- **Equivalence with canonical line boundaries.** For any cell `[s, e)` with `s ≤ e ≤ bs.length`,
`alignedSlice bs s e` is the exact slice `bs[nextLineStart bs s .. nextLineStart bs e]`. -/
theorem alignedSlice_eq_nextLineStart (bs : List UInt8) {s e : Nat}
    (hse : s ≤ e) (he : e ≤ bs.length) :
    alignedSlice bs s e = slice bs (nextLineStart bs s) (nextLineStart bs e) := by
  unfold alignedSlice alignedRange
  have hminS : min s bs.length = s := Nat.min_eq_left (Nat.le_trans hse he)
  have hminE : min e bs.length = e := Nat.min_eq_left he
  simp only [hminS, hminE]
  by_cases hge : s ≥ e
  · have heq : s = e := by omega
    subst heq
    simp [slice_empty]
  · simp only [hge, ↓reduceIte]
    by_cases hs0 : s = 0
    · subst hs0
      simp only [↓reduceIte]
      have hstart : nextLineStart bs 0 = 0 := nextLineStart_zero bs
      rw [hstart]
      by_cases hel : e = bs.length
      · subst hel
        simp [nextLineStart_len]
      · have hne0 : e ≠ 0 := by omega
        have hnotge : ¬ (e ≥ bs.length) := by omega
        simp [hel, nextLineStart, hne0, hnotge]
    · simp only [hs0, ↓reduceIte]
      by_cases hlt : firstNewlineFrom bs (s - 1) < e - 1
      · simp only [hlt, ↓reduceIte]
        have hsnotge : ¬ (s ≥ bs.length) := by omega
        have hnl_lt : firstNewlineFrom bs (s - 1) < bs.length := by omega
        have hstart : nextLineStart bs s = firstNewlineFrom bs (s - 1) + 1 := by
          simp [nextLineStart, hs0, hsnotge, hnl_lt]
        rw [hstart]
        by_cases hel : e = bs.length
        · subst hel
          simp [nextLineStart_len]
        · have hne0 : e ≠ 0 := by omega
          have hnotge : ¬ (e ≥ bs.length) := by omega
          simp [hel, nextLineStart, hne0, hnotge]
      · simp only [hlt, ↓reduceIte]
        rw [slice_empty bs e e (Nat.le_refl _)]
        have hsnotge : ¬ (s ≥ bs.length) := by omega
        have hge_nl : e - 1 ≤ firstNewlineFrom bs (s - 1) := by omega
        have heq_nl : firstNewlineFrom bs (s - 1) = firstNewlineFrom bs (e - 1) :=
          firstNewlineFrom_eq_of_ge bs (by omega) hge_nl
        have hsame : nextLineStart bs s = nextLineStart bs e := by
          by_cases hel : e = bs.length
          · subst hel
            rw [nextLineStart_len]
            have hle_len := firstNewlineFrom_le_len bs (s - 1)
            unfold nextLineStart
            simp only [hs0, hsnotge, ↓reduceIte]
            split <;> omega
          · have hne0 : e ≠ 0 := by omega
            have henotge : ¬ (e ≥ bs.length) := by omega
            simp [nextLineStart, hs0, hsnotge, hne0, henotge, heq_nl]
        rw [hsame, slice_empty bs _ _ (Nat.le_refl _)]

/-- Concatenate `alignedSlice` across consecutive cutpoint pairs `[c₀, c₁, …, cₖ]`. -/
def concatRanges (bs : List UInt8) : List Nat → List UInt8
  | [] => []
  | [_] => []
  | c₀ :: c₁ :: rest => alignedSlice bs c₀ c₁ ++ concatRanges bs (c₁ :: rest)

/-- Monotone cutpoints bounded by `n`. -/
def MonotoneCuts (n : Nat) : List Nat → Prop
  | [] => True
  | [c] => c ≤ n
  | c₀ :: c₁ :: rest => c₀ ≤ c₁ ∧ MonotoneCuts n (c₁ :: rest)

private theorem monotoneCuts_head_le_bound {n : Nat} :
    ∀ {l : List Nat} {x : Nat}, MonotoneCuts n (x :: l) → x ≤ n
  | [], _, hx => hx
  | _ :: _, _, ⟨hxy, hrest⟩ => Nat.le_trans hxy (monotoneCuts_head_le_bound hrest)

private theorem monotoneCuts_head_le_last {n : Nat} :
    ∀ {l : List Nat} {x last : Nat},
      MonotoneCuts n (x :: l) → (x :: l).getLast? = some last → x ≤ last
  | [], _, _, _, hlast => by
    simp only [List.getLast?_singleton, Option.some.injEq] at hlast
    omega
  | y :: ys, _, last, ⟨hxy, hrest⟩, hlast => by
    have hlast' : (y :: ys).getLast? = some last := by
      simpa [List.getLast?_cons_cons] using hlast
    exact Nat.le_trans hxy (monotoneCuts_head_le_last hrest hlast')

private theorem concatRanges_eq_slice (bs : List UInt8) :
    ∀ (cuts : List Nat) (first last : Nat),
      cuts.head? = some first →
      cuts.getLast? = some last →
      MonotoneCuts bs.length cuts →
      concatRanges bs cuts = slice bs (nextLineStart bs first) (nextLineStart bs last)
  | [], _, _, hhead, _, _ => by simp at hhead
  | [c], first, last, hhead, hlast, _ => by
    simp only [List.head?_cons, Option.some.injEq] at hhead
    simp only [List.getLast?_singleton, Option.some.injEq] at hlast
    subst hhead; subst hlast
    simp [concatRanges, slice_empty]
  | c₀ :: c₁ :: rest, first, last, hhead, hlast, ⟨hle, hmono⟩ => by
    simp only [List.head?_cons, Option.some.injEq] at hhead
    subst hhead
    have hlast' : (c₁ :: rest).getLast? = some last := by
      simpa [List.getLast?_cons_cons] using hlast
    have ih := concatRanges_eq_slice bs (c₁ :: rest) c₁ last rfl hlast' hmono
    have hc1_le : c₁ ≤ bs.length := monotoneCuts_head_le_bound hmono
    have hc1_le_last : c₁ ≤ last := monotoneCuts_head_le_last hmono hlast'
    simp only [concatRanges]
    rw [alignedSlice_eq_nextLineStart bs hle hc1_le, ih]
    exact slice_append bs (nextLineStart_mono bs hle) (nextLineStart_mono bs hc1_le_last)

/-- **Exact byte-partitioning theorem (`FileRangeReader::aligned_range`).**
Concatenating `alignedSlice` across any monotone sequence of cutpoints from `0` to `bs.length`
recovers `bs` verbatim: no byte is dropped and no byte is read twice. -/
theorem alignedRange_partition_concat (bs : List UInt8) (cuts : List Nat)
    (hhead : cuts.head? = some 0)
    (hlast : cuts.getLast? = some bs.length)
    (hmono : MonotoneCuts bs.length cuts) :
    concatRanges bs cuts = bs := by
  rw [concatRanges_eq_slice bs cuts 0 bs.length hhead hlast hmono,
      nextLineStart_zero, nextLineStart_len, slice_full]

/-- A position `p` is a line boundary of `bs`: either `0`, `bs.length`, or immediately after `\n`. -/
def IsLineBoundary (bs : List UInt8) (p : Nat) : Prop :=
  p = 0 ∨ p = bs.length ∨ ∃ (h : p - 1 < bs.length), p > 0 ∧ bs[p - 1]'h = nlByte

theorem nextLineStart_isLineBoundary (bs : List UInt8) (c : Nat) :
    IsLineBoundary bs (nextLineStart bs c) := by
  unfold nextLineStart
  split
  · exact Or.inl rfl
  · split
    · exact Or.inr (Or.inl rfl)
    · split
      · rename_i hlt
        right; right
        refine ⟨hlt, by omega, ?_⟩
        simpa using firstNewlineFrom_is_nl bs (c - 1) hlt
      · exact Or.inr (Or.inl rfl)

/-- **Line-boundary theorem.** Whenever `alignedRange bs s e` returns a non-empty range `(a, b)`
for `s ≤ e ≤ bs.length`, `a < b ≤ bs.length` and both `a` and `b` are line boundaries of `bs`
(so no line is ever split across two workers). -/
theorem alignedRange_nonempty_boundaries (bs : List UInt8) {s e : Nat}
    (hse : s ≤ e) (he : e ≤ bs.length)
    (hnonempty : (alignedRange bs s e).1 < (alignedRange bs s e).2) :
    let r := alignedRange bs s e
    r.2 ≤ bs.length ∧ IsLineBoundary bs r.1 ∧ IsLineBoundary bs r.2 := by
  unfold alignedRange at hnonempty ⊢
  have hminS : min s bs.length = s := Nat.min_eq_left (Nat.le_trans hse he)
  have hminE : min e bs.length = e := Nat.min_eq_left he
  simp only [hminS, hminE] at hnonempty ⊢
  by_cases hge : s ≥ e
  · simp [hge] at hnonempty
  · simp only [hge, ↓reduceIte] at hnonempty ⊢
    by_cases hs0 : s = 0
    · subst hs0
      simp only [↓reduceIte] at hnonempty ⊢
      have hb_eq : (if e = bs.length then e else
          if firstNewlineFrom bs (e - 1) < bs.length then firstNewlineFrom bs (e - 1) + 1 else bs.length) =
          nextLineStart bs e := by
        by_cases hel : e = bs.length
        · subst hel; simp [nextLineStart_len]
        · have hne0 : e ≠ 0 := by omega
          have henotge : ¬ (e ≥ bs.length) := by omega
          simp [hel, nextLineStart, hne0, henotge]
      rw [hb_eq]
      exact ⟨nextLineStart_le_len bs e, Or.inl rfl, nextLineStart_isLineBoundary bs e⟩
    · simp only [hs0, ↓reduceIte] at hnonempty ⊢
      by_cases hlt : firstNewlineFrom bs (s - 1) < e - 1
      · simp only [hlt, ↓reduceIte] at hnonempty ⊢
        have hsnotge : ¬ (s ≥ bs.length) := by omega
        have hnl_lt : firstNewlineFrom bs (s - 1) < bs.length := by omega
        have ha_eq : firstNewlineFrom bs (s - 1) + 1 = nextLineStart bs s := by
          simp [nextLineStart, hs0, hsnotge, hnl_lt]
        have hb_eq : (if e = bs.length then e else
            if firstNewlineFrom bs (e - 1) < bs.length then firstNewlineFrom bs (e - 1) + 1 else bs.length) =
            nextLineStart bs e := by
          by_cases hel : e = bs.length
          · subst hel; simp [nextLineStart_len]
          · have hne0 : e ≠ 0 := by omega
            have henotge : ¬ (e ≥ bs.length) := by omega
            simp [hel, nextLineStart, hne0, henotge]
        rw [ha_eq, hb_eq]
        exact ⟨nextLineStart_le_len bs e, nextLineStart_isLineBoundary bs s, nextLineStart_isLineBoundary bs e⟩
      · simp [hlt] at hnonempty

end Logq.Split
