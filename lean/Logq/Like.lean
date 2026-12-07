/-!
# SQL `LIKE` in logq: specification, reference matcher, and the regex translation

logq evaluates every `LIKE` / `NOT LIKE` (row path `Formula::evaluate_impl` in
src/execution/types/expression.rs, batch path `BoundFormula::Like` in src/execution/batch_expression.rs,
and `try_dict_like_pushdown` in src/execution/batch_predicate.rs) by translating the pattern
with `like_pattern_to_regex` (src/execution/types/expression.rs), compiling it with `regex::Regex::new`
inside `with_like_regex`, and calling `Regex::is_match`.

This module contains:

* `Tok`, `tokenize`: the pattern translation, one token per pattern character.
* `Like`: the declarative SQL/PartiQL semantics (the partition definition of
  SQL:2016 §8.5 `<like predicate>`, without `ESCAPE`).
* `RegexMatch dotAll`: the language semantics of the translated, anchored regex, where `.`
  excludes `'\n'` unless `dotAll` (the `(?s)` flag) is set.
* `likeMatch`: an executable `O(|s|·|p|)` dynamic-programming matcher, proved sound and
  complete for `Like` (`likeMatch_iff`), and the `String` wrapper `likeString`.
* `regex_dotAll_iff`: compiled with `(?s)`, the translation is exactly SQL `LIKE`.
* `regex_default_iff`, `regex_default_counterexample`: with the regex crate defaults (the
  current code) the translation agrees with `LIKE` on newline-free strings, but not in
  general (`'a\nb' LIKE '%'` is wrongly false).
* Algebraic properties of `Like`: `%` matches everything, literal / prefix / suffix / infix
  patterns, `_`-only patterns, and the `%%` ↦ `%` collapse.
* `likePatternToRegex`, `readRegex`: a character-exact model of the emitted regex text,
  and a proof that it reads back as `tokenize` (the metacharacter escaping is complete).
-/

namespace Logq.Like

/-! ## Pattern tokens and the translation -/

/-- One element of a translated LIKE pattern: `any` is `%` (regex `.*`), `one` is `_`
(regex `.`), and `lit c` is any other character `c` (regex `c`, or `\c` when `c` is a
regex metacharacter). -/
inductive Tok where
  | any
  | one
  | lit (c : Char)
  deriving DecidableEq, Repr, Inhabited

/-- The characters that `like_pattern_to_regex` (src/execution/types/expression.rs) escapes with a
backslash. -/
def isRegexMeta (c : Char) : Bool :=
  c == '.' || c == '^' || c == '$' || c == '*' || c == '+' || c == '?' || c == '(' ||
  c == ')' || c == '[' || c == ']' || c == '{' || c == '}' || c == '|' || c == '\\'

/-- Translation of one pattern character; models one iteration of the `match ch` loop in
`like_pattern_to_regex` (src/execution/types/expression.rs), arm by arm. An escaped metacharacter `\c`
matches `c` literally, exactly like an ordinary character, so both arms give `lit c`;
`readRegex_likePatternToRegex` checks this against the emitted regex text. -/
def tokChar (c : Char) : Tok :=
  if c = '%' then .any                -- `.*`
  else if c = '_' then .one           -- `.`
  else if isRegexMeta c then .lit c   -- `\c`
  else .lit c                         -- `c`

/-- Models `like_pattern_to_regex` (src/execution/types/expression.rs) at the token level: the
pattern is translated character by character. -/
def tokenize (p : List Char) : List Tok :=
  p.map tokChar

/-! ## Declarative SQL `LIKE` -/

/-- `TokMatch t w`: the pattern element `t` matches the substring `w`. `%` matches any
sequence of characters (newlines included), `_` exactly one character, and `c` the
one-character string `c`. -/
inductive TokMatch : Tok → List Char → Prop where
  | any (w : List Char) : TokMatch .any w
  | one (c : Char) : TokMatch .one [c]
  | lit (c : Char) : TokMatch (.lit c) [c]

/-- SQL/PartiQL `s LIKE p` (no `ESCAPE` clause): `s` can be cut into as many consecutive
substrings as `p` has elements so that the `i`-th substring is matched by the `i`-th
pattern element (SQL:2016 §8.5). -/
inductive Like : List Char → List Tok → Prop where
  | nil : Like [] []
  | cons {t : Tok} {w s : List Char} {p : List Tok} :
      TokMatch t w → Like s p → Like (w ++ s) (t :: p)

theorem tokMatch_one_iff {w : List Char} : TokMatch .one w ↔ ∃ c, w = [c] := by
  constructor
  · intro h; cases h; exact ⟨_, rfl⟩
  · rintro ⟨c, rfl⟩; exact .one c

theorem tokMatch_lit_iff {c : Char} {w : List Char} : TokMatch (.lit c) w ↔ w = [c] := by
  constructor
  · intro h; cases h; rfl
  · rintro rfl; exact .lit c

theorem like_nil_iff {s : List Char} : Like s [] ↔ s = [] := by
  constructor
  · intro h; cases h; rfl
  · rintro rfl; exact .nil

theorem like_cons_iff {s : List Char} {t : Tok} {p : List Tok} :
    Like s (t :: p) ↔ ∃ w s', s = w ++ s' ∧ TokMatch t w ∧ Like s' p := by
  constructor
  · intro h
    cases h with
    | cons hw hs => exact ⟨_, _, rfl, hw, hs⟩
  · rintro ⟨w, s', rfl, hw, hs⟩
    exact .cons hw hs

theorem like_any_cons_iff {s : List Char} {p : List Tok} :
    Like s (.any :: p) ↔ ∃ w s', s = w ++ s' ∧ Like s' p := by
  rw [like_cons_iff]
  constructor
  · rintro ⟨w, s', rfl, -, hs⟩
    exact ⟨w, s', rfl, hs⟩
  · rintro ⟨w, s', rfl, hs⟩
    exact ⟨w, s', rfl, .any w, hs⟩

theorem like_one_cons_iff {s : List Char} {p : List Tok} :
    Like s (.one :: p) ↔ ∃ c s', s = c :: s' ∧ Like s' p := by
  rw [like_cons_iff]
  constructor
  · rintro ⟨w, s', rfl, hw, hs⟩
    obtain ⟨c, rfl⟩ := tokMatch_one_iff.1 hw
    exact ⟨c, s', rfl, hs⟩
  · rintro ⟨c, s', rfl, hs⟩
    exact ⟨[c], s', rfl, .one c, hs⟩

theorem like_lit_cons_iff {s : List Char} {c : Char} {p : List Tok} :
    Like s (.lit c :: p) ↔ ∃ s', s = c :: s' ∧ Like s' p := by
  rw [like_cons_iff]
  constructor
  · rintro ⟨w, s', rfl, hw, hs⟩
    obtain rfl := tokMatch_lit_iff.1 hw
    exact ⟨s', rfl, hs⟩
  · rintro ⟨s', rfl, hs⟩
    exact ⟨[c], s', rfl, .lit c, hs⟩

/-! ### Recursion equations of `Like` (used by the executable matcher) -/

theorem like_nil_any_iff {p : List Tok} : Like [] (.any :: p) ↔ Like [] p := by
  rw [like_any_cons_iff]
  constructor
  · rintro ⟨w, s', h, hs⟩
    obtain ⟨rfl, rfl⟩ := List.append_eq_nil_iff.1 h.symm
    exact hs
  · intro h
    exact ⟨[], [], rfl, h⟩

theorem not_like_nil_one {p : List Tok} : ¬ Like [] (.one :: p) := by
  rw [like_one_cons_iff]
  rintro ⟨c, s', h, -⟩
  cases h

theorem not_like_nil_lit {c : Char} {p : List Tok} : ¬ Like [] (.lit c :: p) := by
  rw [like_lit_cons_iff]
  rintro ⟨s', h, -⟩
  cases h

theorem not_like_cons_nil {c : Char} {s : List Char} : ¬ Like (c :: s) [] := by
  rw [like_nil_iff]
  exact List.cons_ne_nil c s

theorem like_cons_any_iff {c : Char} {s : List Char} {p : List Tok} :
    Like (c :: s) (.any :: p) ↔ Like (c :: s) p ∨ Like s (.any :: p) := by
  rw [like_any_cons_iff, like_any_cons_iff]
  constructor
  · rintro ⟨w, s', h, hs⟩
    rcases List.cons_eq_append_iff.1 h with ⟨rfl, rfl⟩ | ⟨w', rfl, rfl⟩
    · exact .inl hs
    · exact .inr ⟨w', s', rfl, hs⟩
  · rintro (h | ⟨w, s', rfl, hs⟩)
    · exact ⟨[], c :: s, rfl, h⟩
    · exact ⟨c :: w, s', rfl, hs⟩

theorem like_cons_one_iff {c : Char} {s : List Char} {p : List Tok} :
    Like (c :: s) (.one :: p) ↔ Like s p := by
  rw [like_one_cons_iff]
  constructor
  · rintro ⟨c', s', h, hs⟩
    obtain ⟨rfl, rfl⟩ := List.cons.inj h
    exact hs
  · intro h
    exact ⟨c, s, rfl, h⟩

theorem like_cons_lit_iff {c d : Char} {s : List Char} {p : List Tok} :
    Like (c :: s) (.lit d :: p) ↔ d = c ∧ Like s p := by
  rw [like_lit_cons_iff]
  constructor
  · rintro ⟨s', h, hs⟩
    obtain ⟨rfl, rfl⟩ := List.cons.inj h
    exact ⟨rfl, hs⟩
  · rintro ⟨rfl, h⟩
    exact ⟨s, rfl, h⟩

/-! ### Compositionality and properties of the specification -/

/-- Matching a concatenated pattern means splitting the string between the two parts. -/
theorem like_append_iff {s : List Char} {p q : List Tok} :
    Like s (p ++ q) ↔ ∃ u v, s = u ++ v ∧ Like u p ∧ Like v q := by
  induction p generalizing s with
  | nil =>
    simp only [List.nil_append, like_nil_iff]
    constructor
    · intro h
      exact ⟨[], s, rfl, rfl, h⟩
    · rintro ⟨u, v, rfl, rfl, h⟩
      exact h
  | cons t p ih =>
    rw [List.cons_append, like_cons_iff]
    constructor
    · rintro ⟨w, s', rfl, hw, hs⟩
      obtain ⟨u, v, rfl, hu, hv⟩ := ih.1 hs
      exact ⟨w ++ u, v, (List.append_assoc _ _ _).symm, .cons hw hu, hv⟩
    · rintro ⟨u, v, rfl, hu, hv⟩
      obtain ⟨w, u', rfl, hw, hu'⟩ := like_cons_iff.1 hu
      exact ⟨w, u' ++ v, List.append_assoc _ _ _, hw, ih.2 ⟨u', v, rfl, hu', hv⟩⟩

/-- The pattern `%` matches every string, including strings that contain newlines. -/
theorem like_any (s : List Char) : Like s [.any] := by
  have h := Like.cons (TokMatch.any s) Like.nil
  rwa [List.append_nil] at h

/-- A pattern made only of literal characters matches exactly the string it spells. -/
theorem like_lits_iff {s w : List Char} : Like s (w.map .lit) ↔ s = w := by
  induction w generalizing s with
  | nil => simp [like_nil_iff]
  | cons c w ih =>
    simp only [List.map_cons, like_lit_cons_iff, ih]
    constructor
    · rintro ⟨s', rfl, rfl⟩
      rfl
    · rintro rfl
      exact ⟨w, rfl, rfl⟩

/-- `w%` (literal characters followed by `%`) matches exactly the strings that start
with `w`. -/
theorem like_prefix_iff {s w : List Char} : Like s (w.map .lit ++ [.any]) ↔ w <+: s := by
  rw [like_append_iff]
  constructor
  · rintro ⟨u, v, rfl, hu, -⟩
    rw [like_lits_iff] at hu
    subst hu
    exact ⟨v, rfl⟩
  · rintro ⟨t, rfl⟩
    exact ⟨w, t, rfl, like_lits_iff.2 rfl, like_any t⟩

/-- `%w` (`%` followed by literal characters) matches exactly the strings that end
with `w`. -/
theorem like_suffix_iff {s w : List Char} : Like s ([.any] ++ w.map .lit) ↔ w <:+ s := by
  rw [like_append_iff]
  constructor
  · rintro ⟨u, v, rfl, -, hv⟩
    rw [like_lits_iff] at hv
    subst hv
    exact ⟨u, rfl⟩
  · rintro ⟨t, rfl⟩
    exact ⟨t, w, rfl, like_any t, like_lits_iff.2 rfl⟩

/-- `%w%` matches exactly the strings that contain `w` as a contiguous substring. -/
theorem like_infix_iff {s w : List Char} :
    Like s ([.any] ++ w.map .lit ++ [.any]) ↔ w <:+: s := by
  rw [like_append_iff]
  constructor
  · rintro ⟨u, v, rfl, hu, -⟩
    obtain ⟨a, b, rfl, -, hb⟩ := like_append_iff.1 hu
    rw [like_lits_iff] at hb
    subst hb
    exact ⟨a, v, rfl⟩
  · rintro ⟨a, b, rfl⟩
    exact ⟨a ++ w, b, rfl,
      like_append_iff.2 ⟨a, w, rfl, like_any a, like_lits_iff.2 rfl⟩, like_any b⟩

/-- A pattern of `k` underscores matches exactly the strings of length `k`. -/
theorem like_replicate_one_iff {s : List Char} {k : Nat} :
    Like s (List.replicate k .one) ↔ s.length = k := by
  induction k generalizing s with
  | zero => simp [like_nil_iff]
  | succ k ih =>
    rw [List.replicate_succ, like_one_cons_iff]
    constructor
    · rintro ⟨c, s', rfl, h⟩
      simp [ih.1 h]
    · intro h
      cases s with
      | nil => simp at h
      | cons c s' => exact ⟨c, s', rfl, ih.2 (by simpa using h)⟩

theorem like_any_any_iff {s : List Char} {q : List Tok} :
    Like s (.any :: .any :: q) ↔ Like s (.any :: q) := by
  rw [like_any_cons_iff, like_any_cons_iff]
  constructor
  · rintro ⟨a, s', rfl, h⟩
    obtain ⟨b, s'', rfl, h'⟩ := like_any_cons_iff.1 h
    exact ⟨a ++ b, s'', (List.append_assoc _ _ _).symm, h'⟩
  · rintro ⟨a, s', rfl, h⟩
    exact ⟨a, s', rfl, like_any_cons_iff.2 ⟨[], s', rfl, h⟩⟩

/-- Two adjacent `%` match exactly what a single `%` matches, anywhere in a pattern. -/
theorem like_collapse_any_iff {s : List Char} {p q : List Tok} :
    Like s (p ++ [.any, .any] ++ q) ↔ Like s (p ++ [.any] ++ q) := by
  simp only [List.append_assoc, List.cons_append, List.nil_append]
  rw [like_append_iff, like_append_iff]
  constructor
  · rintro ⟨u, v, rfl, hu, hv⟩
    exact ⟨u, v, rfl, hu, like_any_any_iff.1 hv⟩
  · rintro ⟨u, v, rfl, hu, hv⟩
    exact ⟨u, v, rfl, hu, like_any_any_iff.2 hv⟩

/-! ## Semantics of the translated regex -/

/-- Whether the regex `.` matches the character `c`. Models the `regex` crate: by default
`.` matches any Unicode scalar value except `'\n'`; with the `s` flag (`(?s)`,
`dotAll = true`) it matches every scalar value. -/
def dotMatches (dotAll : Bool) (c : Char) : Bool :=
  dotAll || c != '\n'

/-- The regular expressions that occur between `^` and `$` in the output of
`like_pattern_to_regex`: literals (`c` or `\c`), `.`, concatenation, and `*`. -/
inductive Re where
  | eps
  | chr (c : Char)
  | dot
  | cat (r₁ r₂ : Re)
  | star (r : Re)
  deriving Repr

/-- Standard language semantics of `Re` (Kleene star as an inductive closure), with `.`
interpreted by `dotMatches dotAll`. -/
inductive ReMatch (dotAll : Bool) : Re → List Char → Prop where
  | eps : ReMatch dotAll .eps []
  | chr (c : Char) : ReMatch dotAll (.chr c) [c]
  | dot {c : Char} : dotMatches dotAll c = true → ReMatch dotAll .dot [c]
  | cat {r₁ r₂ : Re} {u v : List Char} :
      ReMatch dotAll r₁ u → ReMatch dotAll r₂ v → ReMatch dotAll (.cat r₁ r₂) (u ++ v)
  | starNil {r : Re} : ReMatch dotAll (.star r) []
  | starCons {r : Re} {u v : List Char} :
      ReMatch dotAll r u → ReMatch dotAll (.star r) v → ReMatch dotAll (.star r) (u ++ v)

/-- The regex that `like_pattern_to_regex` emits for one token: `%` ↦ `.*`, `_` ↦ `.`,
`c` ↦ `c` (written `\c` when `c` is a metacharacter). -/
def tokRe : Tok → Re
  | .any => .star .dot
  | .one => .dot
  | .lit c => .chr c

/-- The regex between the `^` and `$` anchors: the concatenation of the token regexes. -/
def patRe : List Tok → Re
  | [] => .eps
  | t :: p => .cat (tokRe t) (patRe p)

/-- `RegexMatch dotAll s p` models `regex::Regex::is_match(s)` for the regex `^R$` that
`with_like_regex` compiles from `like_pattern_to_regex` (src/execution/types/expression.rs), where `R`
is the translation of the pattern tokens `p`. `dotAll = false` is the current code (regex
crate defaults); `dotAll = true` is the planned fix `(?s)^R$`. Because `^` and `$` (multi-line
mode off) match only at the very start and end of the haystack, `is_match` holds iff the
whole of `s` is in the language of `R`. -/
def RegexMatch (dotAll : Bool) (s : List Char) (p : List Tok) : Prop :=
  ReMatch dotAll (patRe p) s

theorem reMatch_eps_iff {d : Bool} {s : List Char} : ReMatch d .eps s ↔ s = [] := by
  constructor
  · intro h; cases h; rfl
  · rintro rfl; exact .eps

theorem reMatch_chr_iff {d : Bool} {c : Char} {s : List Char} :
    ReMatch d (.chr c) s ↔ s = [c] := by
  constructor
  · intro h; cases h; rfl
  · rintro rfl; exact .chr c

theorem reMatch_dot_iff {d : Bool} {s : List Char} :
    ReMatch d .dot s ↔ ∃ c, s = [c] ∧ dotMatches d c = true := by
  constructor
  · intro h
    cases h with
    | dot hc => exact ⟨_, rfl, hc⟩
  · rintro ⟨c, rfl, hc⟩
    exact .dot hc

theorem reMatch_cat_iff {d : Bool} {r₁ r₂ : Re} {s : List Char} :
    ReMatch d (.cat r₁ r₂) s ↔ ∃ u v, s = u ++ v ∧ ReMatch d r₁ u ∧ ReMatch d r₂ v := by
  constructor
  · intro h
    cases h with
    | cat h₁ h₂ => exact ⟨_, _, rfl, h₁, h₂⟩
  · rintro ⟨u, v, rfl, h₁, h₂⟩
    exact .cat h₁ h₂

/-- `.*` matches exactly the strings all of whose characters are matched by `.`. -/
theorem reMatch_star_dot_iff {d : Bool} {s : List Char} :
    ReMatch d (.star .dot) s ↔ ∀ c ∈ s, dotMatches d c = true := by
  constructor
  · intro h
    generalize hr : Re.star Re.dot = r at h
    induction h with
    | eps => cases hr
    | chr => cases hr
    | dot => cases hr
    | cat => cases hr
    | starNil => intro x hx; cases hx
    | starCons hu _ _ ihv =>
      cases hr
      obtain ⟨c, rfl, hc⟩ := reMatch_dot_iff.1 hu
      intro x hx
      rw [List.singleton_append, List.mem_cons] at hx
      rcases hx with rfl | hx
      · exact hc
      · exact ihv rfl x hx
  · intro h
    induction s with
    | nil => exact .starNil
    | cons c s ih =>
      rw [List.forall_mem_cons] at h
      exact ReMatch.starCons (u := [c]) (.dot h.1) (ih h.2)

theorem regexMatch_nil_iff {d : Bool} {s : List Char} : RegexMatch d s [] ↔ s = [] :=
  reMatch_eps_iff

theorem regexMatch_cons_iff {d : Bool} {s : List Char} {t : Tok} {p : List Tok} :
    RegexMatch d s (t :: p) ↔
      ∃ w s', s = w ++ s' ∧ ReMatch d (tokRe t) w ∧ RegexMatch d s' p :=
  reMatch_cat_iff

theorem reMatch_tokRe_sound {d : Bool} {t : Tok} {w : List Char} :
    ReMatch d (tokRe t) w → TokMatch t w := by
  cases t with
  | any => intro _; exact .any w
  | one =>
    intro h
    obtain ⟨c, rfl, -⟩ := reMatch_dot_iff.1 h
    exact .one c
  | lit c =>
    intro h
    rw [reMatch_chr_iff.1 h]
    exact .lit c

theorem reMatch_tokRe_complete {d : Bool} {t : Tok} {w : List Char}
    (hw : ∀ c ∈ w, dotMatches d c = true) : TokMatch t w → ReMatch d (tokRe t) w := by
  intro h
  cases h with
  | any => exact reMatch_star_dot_iff.2 hw
  | one c => exact .dot (hw c (List.mem_singleton_self c))
  | lit c => exact .chr c

/-- Whatever regex flags are used, the translated regex never accepts a string that SQL
`LIKE` rejects. -/
theorem regexMatch_sound {d : Bool} {s : List Char} {p : List Tok} :
    RegexMatch d s p → Like s p := by
  induction p generalizing s with
  | nil =>
    intro h
    rw [regexMatch_nil_iff.1 h]
    exact .nil
  | cons t p ih =>
    intro h
    obtain ⟨w, s', rfl, hw, hs⟩ := regexMatch_cons_iff.1 h
    exact .cons (reMatch_tokRe_sound hw) (ih hs)

/-- On strings all of whose characters are matched by `.`, the translated regex accepts
every string that SQL `LIKE` accepts. -/
theorem regexMatch_complete {d : Bool} {s : List Char} {p : List Tok}
    (hs : ∀ c ∈ s, dotMatches d c = true) : Like s p → RegexMatch d s p := by
  intro h
  induction h with
  | nil => exact ReMatch.eps
  | cons hw _ ih =>
    exact ReMatch.cat
      (reMatch_tokRe_complete (fun c hc => hs c (List.mem_append_left _ hc)) hw)
      (ih (fun c hc => hs c (List.mem_append_right _ hc)))

/-- On strings all of whose characters are matched by `.`, the translated regex and SQL
`LIKE` agree. -/
theorem regexMatch_iff_like {d : Bool} {s : List Char} {p : List Tok}
    (hs : ∀ c ∈ s, dotMatches d c = true) : RegexMatch d s p ↔ Like s p :=
  ⟨regexMatch_sound, regexMatch_complete hs⟩

/-- The fixed translation, compiled as `(?s)^…$`, accepts exactly the strings that SQL
`LIKE` accepts. -/
theorem regex_dotAll_iff {s : List Char} {p : List Tok} : RegexMatch true s p ↔ Like s p :=
  regexMatch_iff_like (fun _ _ => rfl)

/-- The current translation (regex crate defaults, `.` does not match `'\n'`) agrees with
SQL `LIKE` on every string that contains no newline. -/
theorem regex_default_iff {s : List Char} {p : List Tok} (h : '\n' ∉ s) :
    RegexMatch false s p ↔ Like s p := by
  refine regexMatch_iff_like (fun c hc => ?_)
  simp only [dotMatches, Bool.false_or, bne_iff_ne, ne_eq]
  rintro rfl
  exact h hc

/-- The current translation is not SQL `LIKE`: `'a\nb' LIKE '%'` holds, but the regex
`^.*$` does not match `"a\nb"` because `.` does not match the newline. -/
theorem regex_default_counterexample :
    Like ['a', '\n', 'b'] [.any] ∧ ¬ RegexMatch false ['a', '\n', 'b'] [.any] := by
  refine ⟨like_any _, fun h => ?_⟩
  obtain ⟨w, s', hsplit, hw, hs'⟩ := regexMatch_cons_iff.1 h
  rw [regexMatch_nil_iff] at hs'
  subst hs'
  rw [List.append_nil] at hsplit
  subst hsplit
  have hnl := reMatch_star_dot_iff.1 hw '\n' (by simp)
  simp [dotMatches] at hnl

/-! ## Executable matcher -/

/-- Reference recursion for `Like` (exponential in the worst case; only used to state the
invariant of the dynamic program `likeMatch`). -/
def likeRec : List Char → List Tok → Bool
  | [], [] => true
  | [], .any :: p => likeRec [] p
  | [], .one :: _ => false
  | [], .lit _ :: _ => false
  | _ :: _, [] => false
  | c :: s, .any :: p => likeRec (c :: s) p || likeRec s (.any :: p)
  | _ :: s, .one :: p => likeRec s p
  | c :: s, .lit d :: p => d == c && likeRec s p
termination_by s p => s.length + p.length

theorem likeRec_iff (s : List Char) (p : List Tok) : likeRec s p = true ↔ Like s p := by
  fun_induction likeRec s p <;>
    simp_all [Like.nil, like_nil_any_iff, not_like_nil_one, not_like_nil_lit,
      not_like_cons_nil, like_cons_any_iff, like_cons_one_iff, like_cons_lit_iff]

/-- First entry of a dynamic-programming row (rows are never empty). -/
def hd : List Bool → Bool
  | [] => false
  | b :: _ => b

@[simp] theorem hd_cons (b : Bool) (r : List Bool) : hd (b :: r) = b := rfl

/-- The row of the empty string: entry `j` says whether `[]` matches the `j`-th suffix
of the pattern (i.e. whether that suffix consists of `%` only). -/
def lastRow : List Tok → List Bool
  | [] => [true]
  | .any :: p => let r := lastRow p; hd r :: r
  | .one :: p => false :: lastRow p
  | .lit _ :: p => false :: lastRow p

/-- One dynamic-programming step: from the row `r` of a string `s` (entry `j` says whether
`s` matches the `j`-th suffix of `p`), compute the row of `c :: s`, in `O(|p|)`. -/
def stepRow (c : Char) : List Tok → List Bool → List Bool
  | [], _ => [false]
  | t :: p, r =>
    let r' := stepRow c p r.tail
    let b := match t with
      | .any => hd r' || hd r
      | .one => hd r.tail
      | .lit d => d == c && hd r.tail
    b :: r'

/-- Executable LIKE matcher: a dynamic program over (suffix of `s`) × (suffix of `p`),
processing `s` from the right one row at a time; `O(|s|·|p|)` time and `O(|p|)` live
row size. -/
def likeMatch (s : List Char) (p : List Tok) : Bool :=
  hd (s.foldr (fun c r => stepRow c p r) (lastRow p))

/-- The row the dynamic program should compute for the string `s`. -/
def rowSpec (s : List Char) : List Tok → List Bool
  | [] => [likeRec s []]
  | t :: p => likeRec s (t :: p) :: rowSpec s p

theorem hd_rowSpec (s : List Char) (p : List Tok) : hd (rowSpec s p) = likeRec s p := by
  cases p <;> rfl

theorem lastRow_eq (p : List Tok) : lastRow p = rowSpec [] p := by
  induction p with
  | nil => simp [lastRow, rowSpec, likeRec]
  | cons t p ih =>
    cases t <;> simp [lastRow, rowSpec, likeRec, ih, hd_rowSpec]

theorem stepRow_rowSpec (c : Char) (s : List Char) (p : List Tok) :
    stepRow c p (rowSpec s p) = rowSpec (c :: s) p := by
  induction p with
  | nil => simp [stepRow, rowSpec, likeRec]
  | cons t p ih =>
    cases t <;> simp [stepRow, ih, rowSpec, hd_rowSpec, likeRec]

theorem foldr_stepRow (s : List Char) (p : List Tok) :
    s.foldr (fun c r => stepRow c p r) (lastRow p) = rowSpec s p := by
  induction s with
  | nil => simp [lastRow_eq]
  | cons c s ih => simp [ih, stepRow_rowSpec]

theorem likeMatch_eq_likeRec (s : List Char) (p : List Tok) : likeMatch s p = likeRec s p := by
  simp [likeMatch, foldr_stepRow, hd_rowSpec]

/-- The executable matcher is sound and complete: it returns `true` exactly when the
string matches the pattern under SQL `LIKE` semantics. -/
theorem likeMatch_iff {s : List Char} {p : List Tok} : likeMatch s p = true ↔ Like s p := by
  rw [likeMatch_eq_likeRec]
  exact likeRec_iff s p

instance instDecidableLike (s : List Char) (p : List Tok) : Decidable (Like s p) :=
  decidable_of_iff _ likeMatch_iff

/-! ## `String` wrapper -/

/-- Reference semantics of the logq predicate `s LIKE pat` when both operands are strings
(`Formula::Like` in src/execution/types/expression.rs, `BoundFormula::Like` in
src/execution/batch_expression.rs, `try_dict_like_pushdown` in
src/execution/batch_predicate.rs); `s NOT LIKE pat` is its negation, and a NULL/MISSING
operand gives an unknown result before any matching happens. Characters are Unicode scalar
values, as with Rust's `str::chars`. -/
def likeString (s pat : String) : Bool :=
  likeMatch s.toList (tokenize pat.toList)

/-- Reference semantics of `s ILIKE pat` over ASCII / simple-lowercase-invariant text:
lowers both operands before applying `likeString`. -/
def ilikeString (s pat : String) : Bool :=
  likeString s.toLower pat.toLower

theorem likeString_iff {s pat : String} :
    likeString s pat = true ↔ Like s.toList (tokenize pat.toList) :=
  likeMatch_iff

/-- With the `(?s)` fix, logq's regex-based LIKE agrees with the reference semantics. -/
theorem likeString_iff_regex_dotAll {s pat : String} :
    likeString s pat = true ↔ RegexMatch true s.toList (tokenize pat.toList) := by
  rw [likeString_iff, regex_dotAll_iff]

/-- The current regex-based LIKE agrees with the reference semantics on every string value
without a newline. -/
theorem likeString_iff_regex_default {s pat : String} (h : '\n' ∉ s.toList) :
    likeString s pat = true ↔ RegexMatch false s.toList (tokenize pat.toList) := by
  rw [likeString_iff, regex_default_iff h]

/-! ## The emitted regex text -/

/-- Regex text emitted for one pattern character; models one iteration of the loop in
`like_pattern_to_regex` (src/execution/types/expression.rs). -/
def emitChar (c : Char) : List Char :=
  if c = '%' then ['.', '*']
  else if c = '_' then ['.']
  else if isRegexMeta c = true then ['\\', c]
  else [c]

/-- Models `like_pattern_to_regex` (src/execution/types/expression.rs) character for character:
`^`, the translation of each pattern character, then `$`. -/
def likePatternToRegex (p : List Char) : List Char :=
  '(' :: '?' :: 's' :: ')' :: '^' :: (p.flatMap emitChar ++ ['$'])

-- The unit test `test_like_pattern_to_regex` in src/execution/types/tests.rs.
example : likePatternToRegex "%".toList = "(?s)^.*$".toList := by decide
example : likePatternToRegex "_".toList = "(?s)^.$".toList := by decide
example : likePatternToRegex "%foo%".toList = "(?s)^.*foo.*$".toList := by decide
example : likePatternToRegex "foo_bar".toList = "(?s)^foo.bar$".toList := by decide
example : likePatternToRegex "hello".toList = "(?s)^hello$".toList := by decide
example : likePatternToRegex "a.b".toList = "(?s)^a\\.b$".toList := by decide
example : likePatternToRegex "a+b".toList = "(?s)^a\\+b$".toList := by decide

/-- Reads the regex text after `^`, for the fragment that `like_pattern_to_regex` produces.
It models how the `regex-syntax` parser (no flags set, outside character classes) reads
such text: `.*` is a star of `.`, `.` is `.`, `\c` is the literal `c` for an escapable
metacharacter `c`, a final `$` is the end anchor, and every character outside
`isRegexMeta` is a literal (regex-syntax's top-level special characters
`\ . + * ? ( ) | [ { ^ $` all lie in `isRegexMeta`). Anything else is rejected (`none`),
so a successful read pins down the parse. -/
def readBody : List Char → Option (List Tok)
  | [] => none
  | [c] => if c = '$' then some [] else none
  | c :: d :: rest =>
    if c = '.' then
      if d = '*' then (Tok.any :: ·) <$> readBody rest
      else (Tok.one :: ·) <$> readBody (d :: rest)
    else if c = '\\' then
      if isRegexMeta d = true then (Tok.lit d :: ·) <$> readBody rest else none
    else if isRegexMeta c = true then none
    else (Tok.lit c :: ·) <$> readBody (d :: rest)

/-- Reads a whole regex text of the `^…$` fragment (see `readBody`). -/
def readRegex : List Char → Option (Bool × List Tok)
  | '(' :: '?' :: 's' :: ')' :: '^' :: body => (true, ·) <$> readBody body
  | '^' :: body => (false, ·) <$> readBody body
  | _ => none

theorem emit_ne_star (p : List Char) :
    ∃ x rest, p.flatMap emitChar ++ ['$'] = x :: rest ∧ x ≠ '*' := by
  cases p with
  | nil => exact ⟨'$', [], rfl, by decide⟩
  | cons c p =>
    rw [List.flatMap_cons, List.append_assoc]
    unfold emitChar
    split
    · exact ⟨'.', _, rfl, by decide⟩
    split
    · exact ⟨'.', _, rfl, by decide⟩
    split
    · exact ⟨'\\', _, rfl, by decide⟩
    · next h =>
      refine ⟨c, _, rfl, ?_⟩
      rintro rfl
      exact h rfl

theorem emitChar_percent : emitChar '%' = ['.', '*'] := by decide
theorem emitChar_underscore : emitChar '_' = ['.'] := by decide
theorem tokChar_percent : tokChar '%' = .any := by decide
theorem tokChar_underscore : tokChar '_' = .one := by decide

theorem tokChar_of_ne {c : Char} (hp : c ≠ '%') (hu : c ≠ '_') : tokChar c = .lit c := by
  simp [tokChar, hp, hu]

theorem emitChar_of_meta {c : Char} (hp : c ≠ '%') (hu : c ≠ '_') (hm : isRegexMeta c = true) :
    emitChar c = ['\\', c] := by
  simp [emitChar, hp, hu, hm]

theorem emitChar_of_not_meta {c : Char} (hp : c ≠ '%') (hu : c ≠ '_')
    (hm : ¬ isRegexMeta c = true) : emitChar c = [c] := by
  simp [emitChar, hp, hu, hm]

theorem readBody_emit (p : List Char) :
    readBody (p.flatMap emitChar ++ ['$']) = some (tokenize p) := by
  induction p with
  | nil => rfl
  | cons c p ih =>
    rw [List.flatMap_cons, List.append_assoc]
    obtain ⟨x, rest, hxr, hx⟩ := emit_ne_star p
    have ih' : readBody (x :: rest) = some (tokenize p) := hxr ▸ ih
    simp only [tokenize, List.map_cons] at ih ih' ⊢
    by_cases hp : c = '%'
    · subst hp
      rw [emitChar_percent, tokChar_percent]
      simp [readBody, ih]
    by_cases hu : c = '_'
    · subst hu
      rw [emitChar_underscore, tokChar_underscore, hxr]
      simp [readBody, hx, ih']
    rw [tokChar_of_ne hp hu]
    by_cases hm : isRegexMeta c = true
    · rw [emitChar_of_meta hp hu hm]
      have h1 : ('\\' : Char) ≠ '.' := by decide
      simp [readBody, h1, hm, ih]
    · rw [emitChar_of_not_meta hp hu hm, hxr]
      have hdot : c ≠ '.' := by rintro rfl; exact hm rfl
      have hbs : c ≠ '\\' := by rintro rfl; exact hm rfl
      simp [readBody, hdot, hbs, hm, ih']

/-- The regex text emitted by `like_pattern_to_regex` reads back as the dot-matches-newline flag
and exactly the token list `tokenize p`: every metacharacter that would otherwise change the
regex is escaped, so the compiled regex is `(?s)^` followed by the token regexes `tokRe` and
`$`, whose language is SQL `LIKE` (`regex_dotAll_iff`). -/
theorem readRegex_likePatternToRegex (p : List Char) :
    readRegex (likePatternToRegex p) = some (true, tokenize p) := by
  simp [readRegex, likePatternToRegex, readBody_emit]

/-! ## Examples -/

#eval likeString "GET /index.html HTTP/1.1" "GET %"            -- true
#eval likeString "a\nb" "%"                                     -- true (old regex: false)
#eval likeString "a.b" "a.b"                                    -- true
#eval likeString "axb" "a.b"                                    -- false: `.` is literal
#eval likeString "abc" "a_c"                                    -- true
#eval likeString "ab" "a__"                                     -- false
#eval likeString (String.ofList (List.replicate 3000 'a')) "%a%a%a%a%a%a%a%a%b"  -- false

example : Like "a\nb".toList (tokenize "a%".toList) := by decide
example : ¬ Like "a\nb".toList (tokenize "a_".toList) := by decide

end Logq.Like
