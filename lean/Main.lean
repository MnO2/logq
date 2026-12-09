import Logq.Query
import Logq.MultiQuery

/-!
# `logq-model`: run queries through the reference interpreter

```
logq-model <casefile>
```

`tests/lean_differential.rs` generates random JSONL tables and queries, writes them in the
S-expression format below, runs this executable, and compares its answers with the logq
CLI's on the row, batch and parallel pipelines. The answers are computed by
`Logq.runQuery`, i.e. by the very definitions the theorems are about.

## Input

One table, then any number of queries, one per line:

```
(row (FIELD VALUE) …)                one line per JSONL record, in file order
(query QUERY)
```

Values: `(i N)` Int64, `(f HEX16)` Float64 (f64 bit pattern), `(b 0|1)`, `(s HEX…)` String (UTF-8
bytes in hex; `(s)` is the empty string), `null`, `missing`.

Expressions: `(col NAME)`, `(lit VALUE)`, `(+ E E)`, `(- E E)`, `(* E E)`, `(/ E E)`, `(% E E)`,
`(case (when C E) … (else E))`, `(coalesce E …)`, `(nullif E E)`,
`(cast E int|float|varchar|boolean)`, `(logic C)`.

Predicates: `(const 0|1)`, `(cmp eq|ne|lt|le|gt|ge E E)`, `(isnull E NEG)`,
`(ismissing E NEG)`, `(like E E NEG)`, `(in E NEG E …)`, `(truthy E)`, `(and C C)`,
`(or C C)`, `(not C)`; `NEG` is `0` or `1`.

Queries:

```
(scan DISTINCT (proj (NAME E) …) (where [C]) (order (NAME asc|desc) …) (limit [N]))
(agg (keys NAME …) (aggs (NAME countstar) (NAME count|sum|avg|min|max E) …)
     (where [C]) (order …) (limit [N]))
```

## Output

For every query, in order: `ok`, `cols NAME …`, one `row VALUE …` line per result row, and
`end`; or `error KIND` and `end`.
-/

open Logq Logq.Value

/-- S-expressions. -/
inductive SExp where
  | atom (s : String)
  | list (xs : List SExp)
  deriving Inhabited

/-- Split a line into parentheses and atoms. -/
def tokenize (s : String) : List String := Id.run do
  let mut out : Array String := #[]
  let mut cur : String := ""
  for c in s.toList do
    if c == '(' || c == ')' then
      if !cur.isEmpty then out := out.push cur; cur := ""
      out := out.push (String.singleton c)
    else if c.isWhitespace then
      if !cur.isEmpty then out := out.push cur; cur := ""
    else
      cur := cur.push c
  if !cur.isEmpty then out := out.push cur
  return out.toList

/-- Parse one S-expression from a token list; fuel bounds the recursion. -/
def parseSExp : Nat → List String → Except String (SExp × List String)
  | 0, _ => .error "expression too deep"
  | _, [] => .error "unexpected end of input"
  | fuel + 1, "(" :: rest => do
    let mut toks := rest
    let mut items : Array SExp := #[]
    for _ in [0:toks.length + 1] do
      match toks with
      | ")" :: rest' => return (.list items.toList, rest')
      | [] => throw "missing ')'"
      | _ =>
        let (x, rest') ← parseSExp fuel toks
        items := items.push x
        toks := rest'
    throw "missing ')'"
  | _, ")" :: _ => .error "unexpected ')'"
  | _, a :: rest => .ok (.atom a, rest)

def parseLine (s : String) : Except String SExp := do
  let toks := tokenize s
  let (x, rest) ← parseSExp (toks.length + 1) toks
  unless rest.isEmpty do throw s!"trailing input in: {s}"
  return x

def hexDigit (c : Char) : Option Nat :=
  if '0' ≤ c ∧ c ≤ '9' then some (c.toNat - '0'.toNat)
  else if 'a' ≤ c ∧ c ≤ 'f' then some (c.toNat - 'a'.toNat + 10)
  else none

def parseHexNat (s : String) : Except String Nat :=
  match s.toList.foldlM (fun acc c => (hexDigit c).map (acc * 16 + ·)) 0 with
  | some n => .ok n
  | none => .error s!"not hexadecimal: '{s}'"

def parseHexBytes (s : String) : Except String ByteArray := do
  let cs := s.toList
  unless cs.length % 2 == 0 do throw s!"odd-length hex string: '{s}'"
  let mut out := ByteArray.empty
  let mut i := 0
  while i < cs.length do
    let hi ← (hexDigit (cs.getD i '?')).elim (.error s!"bad hex: '{s}'") .ok
    let lo ← (hexDigit (cs.getD (i + 1) '?')).elim (.error s!"bad hex: '{s}'") .ok
    out := out.push (UInt8.ofNat (hi * 16 + lo))
    i := i + 2
  return out

def parseInt (s : String) : Except String Int :=
  match s.toInt? with
  | some i => .ok i
  | none => .error s!"not an integer: '{s}'"

def parseNat (s : String) : Except String Nat :=
  match s.toNat? with
  | some n => .ok n
  | none => .error s!"not a natural number: '{s}'"

def parseBool01 : String → Except String Bool
  | "0" => .ok false
  | "1" => .ok true
  | s => .error s!"not 0 or 1: '{s}'"

def parseValue : SExp → Except String Value
  | .atom "null" => .ok .null
  | .atom "missing" => .ok .missing
  | .list [.atom "i", .atom n] => (.int ·) <$> parseInt n
  | .list [.atom "f", .atom h] => do
    let n ← parseHexNat h
    unless n < 2 ^ 64 do throw s!"not an f64 bit pattern: '{h}'"
    return .float (UInt64.ofNat n)
  | .list [.atom "b", .atom b] => (.bool ·) <$> parseBool01 b
  | .list [.atom "s"] => .ok (.str "")
  | .list [.atom "s", .atom h] => do
    let bytes ← parseHexBytes h
    match String.fromUTF8? bytes with
    | some s => return .str s
    | none => throw s!"invalid UTF-8: '{h}'"
  | _ => .error "malformed value"

def parseRel : String → Except String Rel
  | "eq" => .ok .eq | "ne" => .ok .ne | "lt" => .ok .lt
  | "le" => .ok .le | "gt" => .ok .gt | "ge" => .ok .ge
  | s => .error s!"unknown relation '{s}'"

def parseCast : String → Except String CastType
  | "int" => .ok .int | "float" => .ok .float
  | "varchar" => .ok .varchar | "boolean" => .ok .boolean
  | s => .error s!"unknown cast type '{s}'"

mutual
def parseExpr : SExp → Except String Expr
  | .list [.atom "col", .atom n] => .ok (.col n)
  | .list [.atom "lit", v] => (.lit ·) <$> parseValue v
  | .list [.atom "neg", a] => (.neg ·) <$> parseExpr a
  | .list [.atom "+", a, b] => return .arith .add (← parseExpr a) (← parseExpr b)
  | .list [.atom "-", a, b] => return .arith .sub (← parseExpr a) (← parseExpr b)
  | .list [.atom "*", a, b] => return .arith .mul (← parseExpr a) (← parseExpr b)
  | .list [.atom "/", a, b] => return .arith .div (← parseExpr a) (← parseExpr b)
  | .list [.atom "%", a, b] => return .arith .mod (← parseExpr a) (← parseExpr b)
  | .list (.atom "case" :: bs) => (.caseWhen ·) <$> parseBranches bs
  | .list (.atom "coalesce" :: es) => (.coalesce ·) <$> parseExprs es
  | .list [.atom "nullif", a, b] => return .nullif (← parseExpr a) (← parseExpr b)
  | .list [.atom "cast", e, .atom t] => return .cast (← parseExpr e) (← parseCast t)
  | .list [.atom "logic", c] => (.logic ·) <$> parseCond c
  | _ => .error "malformed expression"

def parseBranches : List SExp → Except String Branches
  | [] => .ok (.done (.lit .null))
  | [.list [.atom "else", e]] => (.done ·) <$> parseExpr e
  | .list [.atom "when", c, e] :: rest =>
    return .cons (← parseCond c) (← parseExpr e) (← parseBranches rest)
  | _ => .error "malformed CASE"

def parseExprs : List SExp → Except String Exprs
  | [] => .ok .nil
  | e :: es => return .cons (← parseExpr e) (← parseExprs es)

def parseCond : SExp → Except String Cond
  | .list [.atom "const", .atom b] => (.const ·) <$> parseBool01 b
  | .list [.atom "cmp", .atom r, a, b] => return .cmp (← parseRel r) (← parseExpr a) (← parseExpr b)
  | .list [.atom "isnull", e, .atom n] => return .isNull (← parseExpr e) (← parseBool01 n)
  | .list [.atom "ismissing", e, .atom n] => return .isMissing (← parseExpr e) (← parseBool01 n)
  | .list [.atom "like", e, p, .atom n] => return .like (← parseExpr e) (← parseExpr p) (← parseBool01 n)
  | .list [.atom "ilike", e, p, .atom n] => return .ilike (← parseExpr e) (← parseExpr p) (← parseBool01 n)
  | .list (.atom "in" :: e :: .atom n :: items) =>
    return .inList (← parseExpr e) (← parseExprs items) (← parseBool01 n)
  | .list [.atom "truthy", e] => (.truthy ·) <$> parseExpr e
  | .list [.atom "and", a, b] => return .and (← parseCond a) (← parseCond b)
  | .list [.atom "or", a, b] => return .or (← parseCond a) (← parseCond b)
  | .list [.atom "not", c] => (.not ·) <$> parseCond c
  | _ => .error "malformed predicate"
end

def parseWhere : SExp → Except String (Option Cond)
  | .list [.atom "where"] => .ok none
  | .list [.atom "where", c] => some <$> parseCond c
  | _ => .error "malformed WHERE"

def parseOrder : SExp → Except String (List (String × Dir))
  | .list (.atom "order" :: items) => items.mapM fun
    | .list [.atom n, .atom "asc"] => .ok (n, .asc)
    | .list [.atom n, .atom "desc"] => .ok (n, .desc)
    | .list [.atom n, .atom "asc-nf"] => .ok (n, .ascNullsFirst)
    | .list [.atom n, .atom "desc-nl"] => .ok (n, .descNullsLast)
    | _ => .error "malformed ORDER BY item"
  | _ => .error "malformed ORDER BY"

def parseLimit : SExp → Except String (Option Nat)
  | .list [.atom "limit"] => .ok none
  | .list [.atom "limit", .atom n] => some <$> parseNat n
  | _ => .error "malformed LIMIT"

def parseAgg : SExp → Except String (String × AggCall)
  | .list [.atom n, .atom "countstar"] => .ok (n, .countStar)
  | .list [.atom n, .atom "count", e] => return (n, .count (← parseExpr e))
  | .list [.atom n, .atom "sum", e] => return (n, .sum (← parseExpr e))
  | .list [.atom n, .atom "avg", e] => return (n, .avg (← parseExpr e))
  | .list [.atom n, .atom "min", e] => return (n, .min (← parseExpr e))
  | .list [.atom n, .atom "max", e] => return (n, .max (← parseExpr e))
  | .list [.atom n, .atom "first", e] => return (n, .first (← parseExpr e))
  | .list [.atom n, .atom "last", e] => return (n, .last (← parseExpr e))
  | .list [.atom n, .atom "countdistinct", e] => return (n, .countDistinct (← parseExpr e))
  | .list [.atom n, .atom "sumdistinct", e] => return (n, .sumDistinct (← parseExpr e))
  | .list [.atom n, .atom "avgdistinct", e] => return (n, .avgDistinct (← parseExpr e))
  | _ => .error "malformed aggregate"

def parseOffset : SExp → Except String (Option Nat)
  | .list [.atom "offset"] => .ok none
  | .list [.atom "offset", .atom n] => some <$> parseNat n
  | _ => .error "malformed OFFSET"

def parseHaving : SExp → Except String (Option Cond)
  | .list [.atom "having"] => .ok none
  | .list [.atom "having", c] => some <$> parseCond c
  | _ => .error "malformed HAVING"

def parseHiddenAggs : SExp → Except String (List (String × AggCall))
  | .list (.atom "hidden" :: as) => as.mapM parseAgg
  | _ => .error "malformed hidden aggregates"

def parseQuery : SExp → Except String Query
  | .list [.atom "scan", .atom d, .list (.atom "proj" :: items), w, o, l] => do
    let proj ← items.mapM fun
      | .list [.atom n, e] => return (n, ← parseExpr e)
      | _ => throw "malformed projection"
    return .scan (← parseBool01 d) proj (← parseWhere w) (← parseOrder o) (← parseLimit l) none
  | .list [.atom "scan", .atom d, .list (.atom "proj" :: items), w, o, l, off] => do
    let proj ← items.mapM fun
      | .list [.atom n, e] => return (n, ← parseExpr e)
      | _ => throw "malformed projection"
    return .scan (← parseBool01 d) proj (← parseWhere w) (← parseOrder o) (← parseLimit l) (← parseOffset off)
  | .list [.atom "agg", .list (.atom "keys" :: ks), .list (.atom "aggs" :: as), w, o, l] => do
    let keys ← ks.mapM fun
      | .atom n => .ok n
      | _ => .error "malformed key"
    return .agg keys (← as.mapM parseAgg) (← parseWhere w) (← parseOrder o) (← parseLimit l) none
  | .list [.atom "agg", .list (.atom "keys" :: ks), .list (.atom "aggs" :: as), w, o, l, off] => do
    let keys ← ks.mapM fun
      | .atom n => .ok n
      | _ => .error "malformed key"
    return .agg keys (← as.mapM parseAgg) (← parseWhere w) (← parseOrder o) (← parseLimit l) (← parseOffset off)
  | .list [.atom "agg", .list (.atom "keys" :: ks), .list (.atom "aggs" :: as), w, o, l, off, hav, hid] => do
    let keys ← ks.mapM fun
      | .atom n => .ok n
      | _ => .error "malformed key"
    return .agg keys (← as.mapM parseAgg) (← parseWhere w) (← parseOrder o) (← parseLimit l) (← parseOffset off)
      (← parseHaving hav) (← parseHiddenAggs hid)
  | .list [.atom "agg-compound", .list (.atom "keys" :: ks), .list (.atom "aggs" :: as),
      .list (.atom "post" :: postItems), w, o, l, off, hav, hid] => do
    let keys ← ks.mapM fun
      | .atom n => .ok n
      | _ => .error "malformed key"
    let post ← postItems.mapM fun
      | .list [.atom n, e] => return (n, ← parseExpr e)
      | _ => throw "malformed compound post projection"
    return .agg keys (← as.mapM parseAgg) (← parseWhere w) (← parseOrder o) (← parseLimit l) (← parseOffset off)
      (← parseHaving hav) (← parseHiddenAggs hid) (some post)
  | .list [.atom "star", .list (.atom "cols" :: cs), w, o, l, off] => do
    let cols ← cs.mapM fun
      | .atom n => .ok n
      | _ => .error "malformed star col"
    return .star cols (← parseWhere w) (← parseOrder o) (← parseLimit l) (← parseOffset off)
  | _ => .error "malformed query"

def parseJoinKind : String → Except String JoinKind
  | "inner" => .ok .inner
  | "left" => .ok .left
  | "right" => .ok .right
  | "full" => .ok .full
  | s => .error s!"unknown join kind '{s}'"

def parseSetOpKind : String → Except String SetOpKind
  | "union-all" => .ok .unionAll
  | "union" => .ok .union
  | "intersect" => .ok .intersect
  | "intersect-all" => .ok .intersectAll
  | "except" => .ok .except
  | "except-all" => .ok .exceptAll
  | s => .error s!"unknown set op '{s}'"

def parseResidual : SExp → Except String (Option Cond)
  | .list [.atom "res"] => .ok none
  | .list [.atom "res", c] => some <$> parseCond c
  | _ => .error "malformed residual predicate"

partial def parseMultiQuery : SExp → Except String MultiQuery
  | .list [.atom "from", .atom tbl, q] => return .single tbl (← parseQuery q)
  | .list [.atom "join", .atom k, .atom lt, .atom rt, .list (.atom "keys" :: ks), res, body] => do
    let kind ← parseJoinKind k
    let keys ← ks.mapM fun
      | .list [.atom lk, .atom rk] => .ok (lk, rk)
      | _ => .error "malformed join key pair"
    return .join kind lt rt keys (← parseResidual res) (← parseQuery body)
  | .list [.atom "join3", .atom k1, .atom t1, .atom t2, .list (.atom "keys" :: ks1), res1,
      .atom k2, .atom t3, .list (.atom "keys" :: ks2), res2, body] => do
    let kind1 ← parseJoinKind k1
    let kind2 ← parseJoinKind k2
    let keys1 ← ks1.mapM fun
      | .list [.atom lk, .atom rk] => .ok (lk, rk)
      | _ => .error "malformed join3 key1 pair"
    let keys2 ← ks2.mapM fun
      | .list [.atom lk, .atom rk] => .ok (lk, rk)
      | _ => .error "malformed join3 key2 pair"
    return .join3 kind1 t1 t2 keys1 (← parseResidual res1) kind2 t3 keys2 (← parseResidual res2) (← parseQuery body)
  | .list [.atom "setop", .atom op, .atom lt, lq, .atom rt, rq] => do
    return .setOp (← parseSetOpKind op) lt (← parseQuery lq) rt (← parseQuery rq)
  | .list [.atom "ordered", inner, o, l, off] => do
    return .ordered (← parseMultiQuery inner) (← parseOrder o) (← parseLimit l) (← parseOffset off)
  | .list [.atom "cte", .atom name, defQ, body] => do
    return .cte name (← parseMultiQuery defQ) (← parseMultiQuery body)
  | .list [.atom "in-sub", .atom neg, .atom tbl, .atom col, sub, body] => do
    return .inSubquery (← parseBool01 neg) tbl col (← parseMultiQuery sub) (← parseQuery body)
  | .list [.atom "exists-sub", .atom neg, .atom tbl, sub, body] => do
    return .existsSubquery (← parseBool01 neg) tbl (← parseMultiQuery sub) (← parseQuery body)
  | .list [.atom "scalar-sub", .atom tbl, sub, body] => do
    return .scalarSubquery tbl (← parseMultiQuery sub) (← parseQuery body)
  | other => return .single "it" (← parseQuery other)

def parseRow : SExp → Except String Row
  | .list (.atom "row" :: fields) => fields.mapM fun
    | .list [.atom n, v] => return (n, ← parseValue v)
    | _ => throw "malformed field"
  | _ => .error "malformed row"

def appendTableRow (tables : List (String × Array Row)) (tbl : String) (r : Row) :
    List (String × Array Row) :=
  match tables with
  | [] => [(tbl, #[r])]
  | (name, arr) :: rest =>
    if name == tbl then (name, arr.push r) :: rest
    else (name, arr) :: appendTableRow rest tbl r

def hexByte (b : UInt8) : String :=
  let digits := Nat.toDigits 16 b.toNat
  String.ofList (List.replicate (2 - digits.length) '0' ++ digits)

def hex16 (x : UInt64) : String :=
  let digits := Nat.toDigits 16 x.toNat
  String.ofList (List.replicate (16 - digits.length) '0' ++ digits)

def showValue : Value → String
  | .int i => s!"(i {i})"
  | .float b => s!"(f {hex16 b})"
  | .bool b => s!"(b {if b then 1 else 0})"
  | .str s => if s.isEmpty then "(s)" else s!"(s {String.join (s.toUTF8.toList.map hexByte)})"
  | .null => "null"
  | .missing => "missing"

def showError : EvalError → String
  | .typeMismatch => "type-mismatch"
  | .invalidArguments => "invalid-arguments"
  | .numericOverflow => "numeric-overflow"
  | .invalidType => "invalid-type"
  | .subqueryRows => "subquery-rows"
  | .subqueryColumns => "subquery-columns"

def sliceChunks (rows : List Row) (cuts : List Nat) : List (List Row) :=
  let rec go (prev : Nat) : List Nat → List (List Row)
    | [] => [rows.drop prev]
    | c :: rest => ((rows.drop prev).take (c - prev)) :: go c rest
  go 0 cuts

def writeResult (stdout : IO.FS.Stream) (r : Except EvalError Result) : IO Unit := do
  match r with
  | .error e => stdout.putStrLn s!"error {showError e}"
  | .ok res =>
    stdout.putStrLn "ok"
    stdout.putStrLn (" ".intercalate ("cols" :: res.columns))
    for row in res.rows do
      stdout.putStrLn (" ".intercalate ("row" :: row.map showValue))
  stdout.putStrLn "end"

def main (args : List String) : IO UInt32 := do
  let [path] := args
    | IO.eprintln "usage: logq-model <casefile>"; return 2
  let text ← IO.FS.readFile path
  let stdout ← IO.getStdout
  let mut curTable : String := "it"
  let mut tables : List (String × Array Row) := []
  let mut lineNo := 0
  for line in text.splitOn "\n" do
    lineNo := lineNo + 1
    if line.trimAscii.isEmpty then continue
    match parseLine line with
    | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
    | .ok (.list [.atom "table", .atom name]) =>
      curTable := name
    | .ok (.list (.atom "row" :: fields)) =>
      match parseRow (.list (.atom "row" :: fields)) with
      | .ok r => tables := appendTableRow tables curTable r
      | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
    | .ok (.list [.atom "query", q]) =>
      match parseMultiQuery q with
      | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
      | .ok query =>
        let env : TableEnv := tables.map fun (n, arr) => (n, arr.toList)
        writeResult stdout (runMultiQuery env query)
    | .ok (.list [.atom "query-chunks", .list cutAtoms, q]) =>
      let parseCut : SExp → Except String Nat
        | .atom s => match s.toNat? with | some n => .ok n | none => .error s!"bad cut '{s}'"
        | _ => .error "bad cut"
      let cuts ← match cutAtoms.mapM parseCut with
        | .ok cs => pure cs
        | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
      match parseQuery q with
      | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
      | .ok query =>
        let rows := (tables.find? (·.1 == "it")).map (·.2.toList) |>.getD []
        writeResult stdout (runQueryChunked (sliceChunks rows cuts) query)
    | .ok (.list [.atom "query-multi-chunks", .list tblSpecs, q]) =>
      let parseCut : SExp → Except String Nat
        | .atom s => match s.toNat? with | some n => .ok n | none => .error s!"bad cut '{s}'"
        | _ => .error "bad cut"
      let parseTblSpec : SExp → Except String (String × List Nat)
        | .list (.atom tbl :: cutAtoms) => do
          let cs ← cutAtoms.mapM parseCut
          return (tbl, cs)
        | _ => .error "malformed table chunk spec"
      let specs ← match tblSpecs.mapM parseTblSpec with
        | .ok ss => pure ss
        | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
      match parseMultiQuery q with
      | .error e => IO.eprintln s!"line {lineNo}: {e}"; return 1
      | .ok query =>
        let env : TableEnv := tables.map fun (n, arr) => (n, arr.toList)
        let chunks : ChunkEnv := specs.map fun (n, cs) => (n, sliceChunks (env.get n) cs)
        writeResult stdout (runMultiQueryChunked env chunks query)
    | .ok _ => IO.eprintln s!"line {lineNo}: expected (table …), (row …), (query …), (query-chunks …), or (query-multi-chunks …)"; return 1
  return 0
