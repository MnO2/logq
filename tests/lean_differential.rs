//! Differential test against the Lean reference interpreter.
//!
//! The theorems in `lean/Logq` are about a model of logq's semantics, not about this crate's
//! code. This test ties the two together. It generates random JSONL tables with NULL, MISSING,
//! mixed numeric types, strings with line breaks and wildcards, and random queries over them
//! (projections, WHERE with three-valued logic, CASE, COALESCE, NULLIF, CAST, arithmetic,
//! LIKE, IN, BETWEEN, DISTINCT, GROUP BY with COUNT/SUM/AVG/MIN/MAX, ORDER BY on output and
//! input columns, LIMIT). Every
//! query runs through `logq-model` — the Lean interpreter compiled to a native executable,
//! evaluating the very definitions the theorems are about — and through the logq CLI on three
//! pipelines:
//!
//! * row: the table is piped through stdin (the row reader and row operators);
//! * batch: the table is one file read with one thread (typed batches, bitmap predicates);
//! * parallel: the table is split into shards read with four threads (worker-local scans and
//!   partial aggregation merged in task order).
//!
//! All three must return the model's answer: the same rows in the same order (or the same
//! multiset where SQL leaves the order open, as for GROUP BY without ORDER BY), or, when the
//! model reports an error, an error of the same kind (the CLI's message, mapped by
//! `error_kind`). When several rows fail, that is the error of the first failing row in input
//! order, on every pipeline. DISTINCT keeps the first occurrence of each row in input order on
//! every pipeline, so its results are compared in order; each table also gets four DISTINCT
//! queries over mostly plain columns, which the parallel pipeline groups in its scan workers,
//! and four `ORDER BY … LIMIT k` queries over duplicate-heavy keys, which the parallel pipeline
//! answers with a bounded top-N heap per scan task (`topN_merge` in `lean/Logq/Sort.lean`).
//! The top-N queries additionally run with two and eight threads, so the `(task, row)`
//! tie-break is checked across task-to-worker assignments.
//!
//! Every query that sorts its whole output (ORDER BY without LIMIT) additionally runs on the
//! three pipelines with the external merge sort forced: a sorted run is spilled every one to
//! three rows and merged with fan-in two, in several passes (`row-spill`, `batch-spill`,
//! `parallel-spill`; `kWayMerge_eq_stableSort` and `kWayMerge_passes` in `lean/Logq/Sort.lean`).
//!
//! The model receives each query as an explicit tree; the SQL text is printed with only the
//! parentheses that the parser's precedence requires, plus an occasional redundant pair, so
//! the test also checks how the parser groups operators: arithmetic under IS, LIKE, IN and
//! BETWEEN, chains of comparisons and predicates, NOT, AND and OR.
//!
//! Build the model first:
//!
//! ```text
//! (cd lean && lake build)
//! cargo test --test lean_differential -- --nocapture
//! ```
//!
//! If the executable is missing, the test is skipped (it passes with a notice) unless
//! `LOGQ_REQUIRE_LEAN_MODEL=1` is set. `LOGQ_LEAN_MODEL` may point to the executable,
//! `LOGQ_DIFF_SCENARIOS` sets the number of random tables (default 48, twenty queries each)
//! and `LOGQ_DIFF_SEED` the first seed.

use serde_json::Value as Json;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn model_path() -> Option<PathBuf> {
    let path = match std::env::var_os("LOGQ_LEAN_MODEL") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("lean/.lake/build/bin/logq-model"),
    };
    if path.is_file() {
        return Some(path);
    }
    if std::env::var_os("LOGQ_REQUIRE_LEAN_MODEL").is_some() {
        panic!("Lean model executable not found at {}", path.display());
    }
    eprintln!(
        "SKIPPED: Lean model executable not found at {} (run `lake build` in lean/)",
        path.display()
    );
    None
}

/// SplitMix64: small, fast, and reproducible across platforms.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` for `0 < n < 2^32`.
    fn below(&mut self, n: usize) -> usize {
        (((self.next() >> 32) * n as u64) >> 32) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }
}

/// A runtime value of the fragment. `Missing` is an absent field.
#[derive(Clone, Debug, PartialEq)]
enum V {
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
    Null,
    Missing,
}

/// Includes the f64 values that `2^53 + 1`, `-(2^53 + 1)`, and `i64::MAX` round to, so that
/// comparisons which rounded the integer through f64 would be wrong.
const NICE_FLOATS: [f64; 18] = [
    0.0,
    -0.0,
    0.5,
    1.0,
    1.5,
    -2.25,
    3.0,
    7.0,
    0.125,
    -8.5,
    2_147_483_648.0,
    9_007_199_254_740_992.0,
    -9_007_199_254_740_992.0,
    9_223_372_036_854_775_808.0,
    -9_223_372_036_854_775_808.0,
    1024.75,
    0.1,
    2.5e-3,
];
const BIG_INTS: [i64; 8] = [
    2_147_483_648,
    -2_147_483_649,
    9_007_199_254_740_992,
    9_007_199_254_740_993,
    -9_007_199_254_740_993,
    i64::MAX,
    i64::MIN,
    1_000_000,
];
const STRINGS: [&str; 18] = [
    "",
    "a",
    "ab",
    "abc",
    "a\nb",
    "error",
    "first line\nerror here",
    "%",
    "_x",
    "é",
    "日本",
    "Chrome/1",
    "it's",
    "say \"hi\"",
    "a\\d",
    "Error",
    "AbC",
    "CHROME/1",
];
const PATTERNS: [&str; 18] = [
    "%", "%error%", "a_b", "a%", "%b", "_", "", "%_%", "ab", "日%", "%/1", "%\n%", "%'%", "%\"%", "a\\_", "%ERROR%",
    "A_c", "chrome/%",
];

impl V {
    /// The JSON text logq reads back as exactly this value.
    fn json(&self) -> String {
        match self {
            V::Int(i) => i.to_string(),
            V::Float(f) => {
                let text = format!("{f:?}");
                assert_eq!(text.parse::<f64>().unwrap().to_bits(), f.to_bits());
                text
            }
            V::Bool(b) => b.to_string(),
            V::Str(s) => serde_json::to_string(s).unwrap(),
            V::Null => "null".into(),
            V::Missing => unreachable!("MISSING is an absent field"),
        }
    }

    /// The model's S-expression for this value.
    fn model(&self) -> String {
        match self {
            V::Int(i) => format!("(i {i})"),
            V::Float(f) => format!("(f {:016x})", f.to_bits()),
            V::Bool(b) => format!("(b {})", u8::from(*b)),
            V::Str(s) if s.is_empty() => "(s)".into(),
            V::Str(s) => {
                let mut out = String::from("(s ");
                for byte in s.as_bytes() {
                    write!(out, "{byte:02x}").unwrap();
                }
                out.push(')');
                out
            }
            V::Null => "null".into(),
            V::Missing => "missing".into(),
        }
    }

    /// A SQL literal for this value. A string's own quote character is written twice, and a
    /// backslash stands for itself.
    fn sql(&self, rng: &mut Rng) -> String {
        match self {
            V::Int(i) if *i < 0 => format!("({i})"),
            V::Int(i) => i.to_string(),
            V::Float(f) if f.is_sign_negative() => format!("({f:?})"),
            V::Float(f) => format!("{f:?}"),
            V::Bool(b) => b.to_string(),
            V::Str(s) if rng.chance(50) => format!("'{}'", s.replace('\'', "''")),
            V::Str(s) => format!("\"{}\"", s.replace('"', "\"\"")),
            V::Null => "null".into(),
            V::Missing => "missing".into(),
        }
    }
}

/// Scalar expressions.
#[derive(Clone, Debug)]
enum E {
    Col(&'static str),
    Lit(V),
    Neg(Box<E>),
    Arith(&'static str, Box<E>, Box<E>),
    Case(Vec<(C, E)>, Option<Box<E>>),
    Coalesce(Vec<E>),
    Nullif(Box<E>, Box<E>),
    Cast(Box<E>, &'static str),
    Logic(Box<C>),
}

/// Predicates.
#[derive(Clone, Debug)]
enum C {
    Const(bool),
    Cmp(&'static str, E, E),
    IsNull(E, bool),
    IsMissing(E, bool),
    Like(E, E, bool),
    ILike(E, E, bool),
    In(E, Vec<E>, bool),
    Truthy(E),
    Between(E, E, E, bool),
    And(Box<C>, Box<C>),
    Or(Box<C>, Box<C>),
    Not(Box<C>),
}

const RELS: [(&str, &str); 6] = [
    ("=", "eq"),
    ("!=", "ne"),
    ("<", "lt"),
    ("<=", "le"),
    (">", "gt"),
    (">=", "ge"),
];

fn rel_model(sql: &str) -> &'static str {
    RELS.iter().find(|(s, _)| *s == sql).unwrap().1
}

/// How tightly printed SQL binds, by the parser's precedence levels. A sub-expression in a
/// position that requires level `min` needs parentheses if its own level is lower. Every level
/// is left-associative.
mod level {
    pub const OR: u8 = 1;
    pub const AND: u8 = 2;
    /// A prefix NOT takes a whole comparison, so it binds looser than one: `(not a) = b`, but
    /// `not a and b`.
    pub const NOT: u8 = 3;
    /// `=` and `!=` bind looser than the other comparisons: `a = b < c` is `a = (b < c)`.
    pub const EQUALITY: u8 = 4;
    /// `<`, `<=`, `>`, `>=`.
    pub const RELATIONAL: u8 = 5;
    /// IS, LIKE, IN and BETWEEN: tighter than every comparison, looser than arithmetic.
    pub const PREDICATE: u8 = 6;
    pub const ADDITIVE: u8 = 7;
    pub const MULTIPLICATIVE: u8 = 8;
    pub const UNARY: u8 = 9;
    pub const ATOM: u8 = 10;
}

/// `text`, which binds at `strength`, in a position that requires `min`: parenthesized where
/// the parser needs it, and now and then redundantly.
fn parenthesize(rng: &mut Rng, text: String, strength: u8, min: u8) -> String {
    if strength < min || (strength < level::ATOM && rng.chance(10)) {
        format!("({text})")
    } else {
        text
    }
}

impl E {
    fn sql(&self, rng: &mut Rng) -> String {
        self.sql_at(rng, 0)
    }

    /// The SQL text in a position that requires binding level `min`.
    fn sql_at(&self, rng: &mut Rng, min: u8) -> String {
        match self {
            E::Col(name) => (*name).into(),
            E::Lit(v) => v.sql(rng),
            E::Neg(inner) => {
                let operand = inner.sql_at(rng, level::UNARY);
                // Avoid emitting `--` which starts a SQL line comment.
                let text = if operand.starts_with('-') {
                    format!("-({operand})")
                } else {
                    format!("-{operand}")
                };
                parenthesize(rng, text, level::UNARY, min)
            }
            E::Arith(op, a, b) => {
                let strength = if matches!(*op, "+" | "-") {
                    level::ADDITIVE
                } else {
                    level::MULTIPLICATIVE
                };
                let text = format!("{} {op} {}", a.sql_at(rng, strength), b.sql_at(rng, strength + 1));
                parenthesize(rng, text, strength, min)
            }
            E::Case(branches, otherwise) => {
                let mut out = String::from("case");
                for (c, e) in branches {
                    write!(out, " when {} then {}", c.sql(rng), e.sql(rng)).unwrap();
                }
                if let Some(e) = otherwise {
                    write!(out, " else {}", e.sql(rng)).unwrap();
                }
                out.push_str(" end");
                out
            }
            E::Coalesce(args) => {
                let args: Vec<_> = args.iter().map(|e| e.sql(rng)).collect();
                format!("coalesce({})", args.join(", "))
            }
            E::Nullif(a, b) => format!("nullif({}, {})", a.sql(rng), b.sql(rng)),
            E::Cast(e, t) => format!("cast({} as {t})", e.sql(rng)),
            E::Logic(c) => c.sql_at(rng, min),
        }
    }

    fn model(&self) -> String {
        match self {
            E::Col(name) => format!("(col {name})"),
            E::Lit(v) => format!("(lit {})", v.model()),
            E::Neg(a) => format!("(neg {})", a.model()),
            E::Arith(op, a, b) => format!("({op} {} {})", a.model(), b.model()),
            E::Case(branches, otherwise) => {
                let mut out = String::from("(case");
                for (c, e) in branches {
                    write!(out, " (when {} {})", c.model(), e.model()).unwrap();
                }
                if let Some(e) = otherwise {
                    write!(out, " (else {})", e.model()).unwrap();
                }
                out.push(')');
                out
            }
            E::Coalesce(args) => {
                let args: Vec<_> = args.iter().map(E::model).collect();
                format!("(coalesce {})", args.join(" "))
            }
            E::Nullif(a, b) => format!("(nullif {} {})", a.model(), b.model()),
            E::Cast(e, t) => format!("(cast {} {t})", e.model()),
            E::Logic(c) => format!("(logic {})", c.model()),
        }
    }
}

impl C {
    fn sql(&self, rng: &mut Rng) -> String {
        self.sql_at(rng, 0)
    }

    /// The SQL text in a position that requires binding level `min`. A left operand may bind
    /// as loosely as the operator itself (every level is left-associative); right operands,
    /// LIKE patterns and BETWEEN bounds must bind tighter.
    fn sql_at(&self, rng: &mut Rng, min: u8) -> String {
        let not = |negated: bool| if negated { "not " } else { "" };
        let p = level::PREDICATE;
        let (text, strength) = match self {
            C::Const(b) => (b.to_string(), level::ATOM),
            C::Truthy(e) => return e.sql_at(rng, min),
            C::Cmp(op, a, b) => {
                let strength = if matches!(*op, "=" | "!=") {
                    level::EQUALITY
                } else {
                    level::RELATIONAL
                };
                let printed = if *op == "!=" && rng.chance(50) { "<>" } else { *op };
                let text = format!("{} {printed} {}", a.sql_at(rng, strength), b.sql_at(rng, strength + 1));
                (text, strength)
            }
            C::IsNull(e, neg) => (format!("{} is {}null", e.sql_at(rng, p), not(*neg)), p),
            C::IsMissing(e, neg) => (format!("{} is {}missing", e.sql_at(rng, p), not(*neg)), p),
            C::Like(e, pattern, neg) => (
                format!("{} {}like {}", e.sql_at(rng, p), not(*neg), pattern.sql_at(rng, p + 1)),
                p,
            ),
            C::ILike(e, pattern, neg) => (
                format!("{} {}ilike {}", e.sql_at(rng, p), not(*neg), pattern.sql_at(rng, p + 1)),
                p,
            ),
            C::In(e, items, neg) => {
                let subject = e.sql_at(rng, p);
                let items: Vec<_> = items.iter().map(|i| i.sql(rng)).collect();
                (format!("{subject} {}in ({})", not(*neg), items.join(", ")), p)
            }
            C::Between(e, lo, hi, neg) => (
                format!(
                    "{} {}between {} and {}",
                    e.sql_at(rng, p),
                    not(*neg),
                    lo.sql_at(rng, p + 1),
                    hi.sql_at(rng, p + 1)
                ),
                p,
            ),
            C::And(a, b) => (
                format!("{} and {}", a.sql_at(rng, level::AND), b.sql_at(rng, level::AND + 1)),
                level::AND,
            ),
            C::Or(a, b) => (
                format!("{} or {}", a.sql_at(rng, level::OR), b.sql_at(rng, level::OR + 1)),
                level::OR,
            ),
            C::Not(c) => (format!("not {}", c.sql_at(rng, level::NOT)), level::NOT),
        };
        parenthesize(rng, text, strength, min)
    }

    fn model(&self) -> String {
        let neg = |n: bool| u8::from(n);
        match self {
            C::Const(b) => format!("(const {})", u8::from(*b)),
            C::Cmp(op, a, b) => format!("(cmp {} {} {})", rel_model(op), a.model(), b.model()),
            C::IsNull(e, n) => format!("(isnull {} {})", e.model(), neg(*n)),
            C::IsMissing(e, n) => format!("(ismissing {} {})", e.model(), neg(*n)),
            C::Like(e, pattern, n) => format!("(like {} {} {})", e.model(), pattern.model(), neg(*n)),
            C::ILike(e, pattern, n) => format!("(ilike {} {} {})", e.model(), pattern.model(), neg(*n)),
            C::In(e, items, n) => {
                let items: Vec<_> = items.iter().map(E::model).collect();
                format!("(in {} {} {})", e.model(), neg(*n), items.join(" "))
            }
            C::Truthy(e) => format!("(truthy {})", e.model()),
            // `desugar_expr`: x BETWEEN lo AND hi is x >= lo AND x <= hi; NOT BETWEEN is
            // x < lo OR x > hi.
            C::Between(e, lo, hi, false) => format!(
                "(and (cmp ge {x} {}) (cmp le {x} {}))",
                lo.model(),
                hi.model(),
                x = e.model()
            ),
            C::Between(e, lo, hi, true) => format!(
                "(or (cmp lt {x} {}) (cmp gt {x} {}))",
                lo.model(),
                hi.model(),
                x = e.model()
            ),
            C::And(a, b) => format!("(and {} {})", a.model(), b.model()),
            C::Or(a, b) => format!("(or {} {})", a.model(), b.model()),
            C::Not(c) => format!("(not {})", c.model()),
        }
    }
}

const AGG_FUNCS: [&str; 11] = [
    "countstar",
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "first",
    "last",
    "countdistinct",
    "sumdistinct",
    "avgdistinct",
];

fn agg_sql(agg: &Agg, rng: &mut Rng) -> String {
    match (&agg.arg, agg.func) {
        (None, _) => "count(*)".to_string(),
        (Some(e), "countdistinct") => format!("count(distinct {})", e.sql(rng)),
        (Some(e), "sumdistinct") => format!("sum(distinct {})", e.sql(rng)),
        (Some(e), "avgdistinct") => format!("avg(distinct {})", e.sql(rng)),
        (Some(e), func) => format!("{func}({})", e.sql(rng)),
    }
}

/// An aggregate call: function name and argument (`None` for `count(*)`).
#[derive(Clone, Debug)]
struct Agg {
    func: &'static str,
    arg: Option<E>,
}

/// How a result is compared with the model's.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Compare {
    /// Same rows in the same order.
    Exact,
    /// Same multiset of rows (SQL leaves the order open).
    Multiset,
}

#[derive(Clone, Debug)]
struct Query {
    sql: String,
    model: String,
    compare: Compare,
}

struct Gen<'a> {
    rng: &'a mut Rng,
}

impl Gen<'_> {
    fn value(&mut self, field: &str) -> V {
        let r = &mut *self.rng;
        let roll = r.below(100);
        match field {
            "k" => match roll {
                0..60 => V::Int(r.below(4) as i64),
                60..75 => V::Str(r.pick(&["a", "b"]).into()),
                75..85 => V::Null,
                85..95 => V::Missing,
                _ => V::Float(r.pick(&[1.0, 0.5])),
            },
            "x" => match roll {
                0..50 => V::Int(r.below(16) as i64 - 5),
                50..60 => V::Int(r.pick(&BIG_INTS)),
                60..75 => V::Float(r.pick(&NICE_FLOATS)),
                75..85 => V::Null,
                85..95 => V::Missing,
                _ => V::Str(r.pick(&["7", "bad"]).into()),
            },
            "y" => match roll {
                0..70 => V::Float(r.pick(&NICE_FLOATS)),
                70..80 => V::Int(r.below(10) as i64),
                80..90 => V::Null,
                _ => V::Missing,
            },
            "s" => match roll {
                0..70 => V::Str(r.pick(&STRINGS).into()),
                70..80 => V::Null,
                80..90 => V::Missing,
                _ => V::Int(7),
            },
            _ => match roll {
                0..60 => V::Bool(r.chance(50)),
                60..80 => V::Null,
                _ => V::Missing,
            },
        }
    }

    fn literal(&mut self) -> V {
        let r = &mut *self.rng;
        match r.below(10) {
            0..4 => V::Int(r.below(12) as i64 - 3),
            4 => V::Int(r.pick(&BIG_INTS)),
            5..7 => V::Float(r.pick(&NICE_FLOATS)),
            7..9 => V::Str(r.pick(&STRINGS).replace('\n', " ")),
            _ => V::Null,
        }
    }

    fn column(&mut self) -> E {
        E::Col(self.rng.pick(&["k", "x", "x", "y", "s", "b"]))
    }

    fn numeric(&mut self, depth: usize) -> E {
        match self.rng.below(if depth == 0 { 3 } else { 6 }) {
            0 => E::Col(self.rng.pick(&["x", "y", "k"])),
            1 => E::Lit(if self.rng.chance(60) {
                V::Int(self.rng.below(12) as i64 - 3)
            } else {
                V::Float(self.rng.pick(&NICE_FLOATS))
            }),
            2 => E::Lit(V::Int(self.rng.pick(&BIG_INTS))),
            3 => E::Neg(Box::new(self.numeric(depth - 1))),
            _ => E::Arith(
                self.rng.pick(&["+", "-", "*", "/", "%"]),
                Box::new(self.numeric(depth - 1)),
                Box::new(self.numeric(depth - 1)),
            ),
        }
    }

    fn expr(&mut self, depth: usize) -> E {
        let choice = if depth == 0 {
            self.rng.below(2)
        } else {
            self.rng.below(10)
        };
        match choice {
            0 => self.column(),
            1 => E::Lit(self.literal()),
            2 | 3 => self.numeric(depth),
            4 => {
                let branches = (0..1 + self.rng.below(2))
                    .map(|_| (self.cond(depth - 1), self.expr(depth - 1)))
                    .collect();
                let otherwise = self.rng.chance(70).then(|| Box::new(self.expr(depth - 1)));
                E::Case(branches, otherwise)
            }
            5 => E::Coalesce((0..2 + self.rng.below(2)).map(|_| self.expr(depth - 1)).collect()),
            6 => E::Nullif(Box::new(self.expr(depth - 1)), Box::new(self.expr(depth - 1))),
            7 => {
                let (e, t) = self
                    .rng
                    .pick(&[("s", "int"), ("x", "int"), ("b", "varchar"), ("s", "varchar")]);
                E::Cast(Box::new(E::Col(e)), t)
            }
            _ => self.logic(depth - 1),
        }
    }

    /// The value of a predicate.
    fn logic(&mut self, depth: usize) -> E {
        // A bare column used as a value is its value, not its truth value, so a top-level
        // truthiness test is spelled `not not b`.
        let c = match self.cond(depth) {
            c @ C::Truthy(_) => C::Not(Box::new(C::Not(Box::new(c)))),
            c => c,
        };
        E::Logic(Box::new(c))
    }

    fn cond(&mut self, depth: usize) -> C {
        let choice = if depth == 0 {
            self.rng.below(7)
        } else {
            self.rng.below(11)
        };
        match choice {
            0 | 1 => self.comparison(depth),
            2 => {
                let usual = self.column();
                let e = self.subject(depth, usual);
                if self.rng.chance(50) {
                    C::IsNull(e, self.rng.chance(50))
                } else {
                    C::IsMissing(e, self.rng.chance(50))
                }
            }
            3 => {
                let usual = if self.rng.chance(85) {
                    E::Col("s")
                } else {
                    self.column()
                };
                let e = self.subject(depth, usual);
                // Mostly a literal pattern; any other expression is a pattern too.
                let pattern = if self.rng.chance(85) {
                    E::Lit(V::Str(self.rng.pick(&PATTERNS).into()))
                } else {
                    self.expr(depth)
                };
                if self.rng.chance(40) {
                    C::ILike(e, pattern, self.rng.chance(30))
                } else {
                    C::Like(e, pattern, self.rng.chance(30))
                }
            }
            4 => {
                let usual = self.column();
                let e = self.subject(depth, usual);
                let items = (0..1 + self.rng.below(3)).map(|_| self.bound(depth)).collect();
                C::In(e, items, self.rng.chance(30))
            }
            5 => {
                let usual = E::Col(self.rng.pick(&["x", "y", "k"]));
                let e = self.subject(depth, usual);
                C::Between(e, self.bound(depth), self.bound(depth), self.rng.chance(30))
            }
            6 => {
                if self.rng.chance(80) {
                    C::Truthy(E::Col("b"))
                } else {
                    C::Const(self.rng.chance(50))
                }
            }
            7 | 8 => C::And(Box::new(self.cond(depth - 1)), Box::new(self.cond(depth - 1))),
            9 => C::Or(Box::new(self.cond(depth - 1)), Box::new(self.cond(depth - 1))),
            _ => C::Not(Box::new(self.cond(depth - 1))),
        }
    }

    /// A comparison. Its left operand may be a comparison or predicate itself, printed without
    /// parentheses where it binds at least as tightly: `a < b = c` is `(a < b) = c`, and
    /// `x is null = true` is `(x is null) = true`.
    fn comparison(&mut self, depth: usize) -> C {
        let (op, _) = self.rng.pick(&RELS);
        let left = match self.rng.below(10) {
            0..6 => self.column(),
            6..8 => self.expr(depth),
            8 if depth > 0 => E::Logic(Box::new(self.comparison(depth - 1))),
            9 if depth > 0 => self.logic(depth - 1),
            _ => self.column(),
        };
        let right = if self.rng.chance(70) {
            E::Lit(self.literal())
        } else {
            self.expr(depth)
        };
        C::Cmp(op, left, right)
    }

    /// The subject of IS, LIKE, IN or BETWEEN: usually `usual`, sometimes arithmetic or any
    /// other expression, including a comparison or predicate (`x + 1 is null`,
    /// `x = 1 is null`).
    fn subject(&mut self, depth: usize, usual: E) -> E {
        match self.rng.below(10) {
            0..7 => usual,
            7 | 8 => self.numeric(depth.max(1)),
            _ => self.expr(depth),
        }
    }

    /// A BETWEEN bound or an IN item: usually a literal, sometimes arithmetic.
    fn bound(&mut self, depth: usize) -> E {
        if self.rng.chance(70) {
            E::Lit(self.literal())
        } else {
            self.numeric(depth.max(1))
        }
    }

    fn where_clause(&mut self) -> Option<C> {
        self.rng.chance(75).then(|| self.cond(2))
    }

    fn limit(&mut self) -> Option<usize> {
        self.rng.chance(35).then(|| self.rng.below(5))
    }

    fn offset(&mut self) -> Option<usize> {
        self.rng.chance(30).then(|| self.rng.below(5))
    }

    fn query(&mut self) -> Query {
        if self.rng.chance(55) {
            self.scan_query()
        } else {
            self.aggregate_query()
        }
    }

    fn scan_query(&mut self) -> Query {
        let distinct = self.rng.chance(15);
        let columns: Vec<(String, E)> = (0..1 + self.rng.below(3))
            .map(|i| (format!("c{i}"), self.expr(2)))
            .collect();
        let filter = self.where_clause();
        // Every pipeline keeps the input order, and DISTINCT keeps the first occurrence of each
        // row in that order (the model's `dedup`), so results are compared exactly. DISTINCT
        // gets a LIMIT only under an ORDER BY over every output column: the model reads the
        // whole input for DISTINCT, whereas logq stops reading once LIMIT is satisfied.
        let (order, limit, offset) = if distinct {
            if self.rng.chance(60) {
                let order = self.distinct_order(&columns);
                (order, self.limit(), self.offset())
            } else {
                (Vec::new(), None, self.offset())
            }
        } else {
            let mut order = Vec::new();
            if self.rng.chance(45) {
                for (c, _) in &columns {
                    if self.rng.chance(70) {
                        order.push((c.clone(), random_order_dir(self.rng)));
                    }
                }
            }
            if self.rng.chance(30) {
                self.push_input_keys(&mut order);
            }
            (order, self.limit(), self.offset())
        };
        self.scan_sql(distinct, &columns, &filter, &order, limit, offset)
    }

    /// ORDER BY keys on input columns, which the outputs (`c0`, `c1`, …) never name: a key the
    /// SELECT list selects as a bare column reads that output, any other a hidden column
    /// (`runQuery_orderInput`).
    fn push_input_keys(&mut self, order: &mut Vec<(String, OrderDir)>) {
        for _ in 0..1 + self.rng.below(2) {
            let key = (
                self.rng.pick(&["k", "x", "y", "s", "b"]).to_string(),
                random_order_dir(self.rng),
            );
            let at = self.rng.below(order.len() + 1);
            order.insert(at, key);
        }
    }

    /// ORDER BY every output column of a DISTINCT scan, a bare column sometimes by its input name
    /// (`SELECT DISTINCT x AS c0 … ORDER BY x`), which reads the same output column.
    fn distinct_order(&mut self, columns: &[(String, E)]) -> Vec<(String, OrderDir)> {
        columns
            .iter()
            .map(|(c, e)| {
                let key = match e {
                    E::Col(name) if self.rng.chance(50) => (*name).to_string(),
                    _ => c.clone(),
                };
                (key, random_order_dir(self.rng))
            })
            .collect()
    }

    /// `SELECT DISTINCT` over mostly plain columns, the shape whose parallel pipeline groups
    /// the rows in the scan workers and merges the groups in input order.
    fn distinct_query(&mut self) -> Query {
        let columns: Vec<(String, E)> = (0..1 + self.rng.below(3))
            .map(|i| {
                let e = if self.rng.chance(70) {
                    self.column()
                } else {
                    self.expr(1)
                };
                (format!("c{i}"), e)
            })
            .collect();
        let filter = self.rng.chance(50).then(|| self.cond(1));
        let (order, limit, offset) = if self.rng.chance(30) {
            let order = self.distinct_order(&columns);
            (order, self.limit(), self.offset())
        } else {
            (Vec::new(), None, self.offset())
        };
        self.scan_sql(true, &columns, &filter, &order, limit, offset)
    }

    fn scan_sql(
        &mut self,
        distinct: bool,
        columns: &[(String, E)],
        filter: &Option<C>,
        order: &[(String, OrderDir)],
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Query {
        let rng = &mut *self.rng;
        let mut sql = String::from("select ");
        if distinct {
            sql.push_str("distinct ");
        }
        let items: Vec<_> = columns.iter().map(|(c, e)| format!("{} as {c}", e.sql(rng))).collect();
        sql.push_str(&items.join(", "));
        sql.push_str(" from it");
        if let Some(c) = filter {
            write!(sql, " where {}", c.sql(rng)).unwrap();
        }
        push_order_limit(&mut sql, rng, order, limit, offset);
        let proj: Vec<_> = columns.iter().map(|(c, e)| format!("({c} {})", e.model())).collect();
        let model = format!(
            "(scan {} (proj {}) {} {} {} {})",
            u8::from(distinct),
            proj.join(" "),
            where_model(filter),
            order_model(order),
            limit_model(limit),
            offset_model(offset)
        );
        Query {
            sql,
            model,
            compare: Compare::Exact,
        }
    }

    /// `ORDER BY … LIMIT k [OFFSET m]` over duplicate-heavy keys: the shape whose parallel
    /// pipeline keeps a bounded top-N heap per scan task (`m + k`) and merges at most `m + k`
    /// candidates per task on the consumer (`topN_merge` / `topN_offset_eq`).
    fn topn_query(&mut self) -> Query {
        if self.rng.chance(30) {
            return self.aggregate_topn_query();
        }
        let columns: Vec<(String, E)> = (0..1 + self.rng.below(3))
            .map(|i| {
                let e = if self.rng.chance(75) {
                    self.column()
                } else {
                    self.expr(1)
                };
                (format!("c{i}"), e)
            })
            .collect();
        let filter = self.rng.chance(40).then(|| self.cond(1));
        let keys = 1 + self.rng.below(columns.len());
        let mut order: Vec<_> = columns
            .iter()
            .take(keys)
            .map(|(c, _)| (c.clone(), random_order_dir(self.rng)))
            .collect();
        if self.rng.chance(35) {
            self.push_input_keys(&mut order);
        }
        let limit = Some(self.rng.pick(&[0usize, 1, 2, 3, 4, 5, 7, 50]));
        let offset = self.rng.chance(45).then(|| self.rng.pick(&[0usize, 1, 2, 3, 5, 50]));
        self.scan_sql(false, &columns, &filter, &order, limit, offset)
    }

    /// GROUP BY whose output is ordered by an aggregate with a LIMIT (and optional OFFSET): the
    /// parallel pipeline prunes each merged output batch to its top `m + k` before the consumer's
    /// heap (`topN_offset_eq`).
    fn aggregate_topn_query(&mut self) -> Query {
        let keys: Vec<&'static str> = if self.rng.chance(50) { vec!["k"] } else { vec!["k", "b"] };
        let aggs: Vec<(String, Agg)> = (0..1 + self.rng.below(2))
            .map(|i| {
                let func = self.rng.pick(&AGG_FUNCS);
                let arg = (func != "countstar").then(|| E::Col(self.rng.pick(&["x", "y", "k", "s", "b"])));
                (format!("a{i}"), Agg { func, arg })
            })
            .collect();
        let filter = self.rng.chance(40).then(|| self.cond(1));
        let mut columns: Vec<String> = Vec::new();
        // Aggregate outputs first: ordering by a COUNT of few distinct values leaves ties.
        columns.extend(aggs.iter().map(|(name, _)| name.clone()));
        columns.extend(keys.iter().map(|k| (*k).to_string()));
        let prefix = 1 + self.rng.below(columns.len());
        let order: Vec<_> = columns
            .iter()
            .take(prefix)
            .map(|c| (c.clone(), random_order_dir(self.rng)))
            .collect();
        let limit = Some(self.rng.pick(&[0usize, 1, 2, 3, 5, 50]));
        let offset = self.rng.chance(45).then(|| self.rng.pick(&[0usize, 1, 2, 3, 50]));
        let rng = &mut *self.rng;
        let mut items: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
        for (name, agg) in &aggs {
            items.push(format!("{} as {name}", agg_sql(agg, rng)));
        }
        let mut sql = format!("select {} from it", items.join(", "));
        if let Some(c) = &filter {
            write!(sql, " where {}", c.sql(rng)).unwrap();
        }
        write!(sql, " group by {}", keys.join(", ")).unwrap();
        push_order_limit(&mut sql, rng, &order, limit, offset);
        let aggs_model: Vec<_> = aggs
            .iter()
            .map(|(name, agg)| match &agg.arg {
                None => format!("({name} countstar)"),
                Some(e) => format!("({name} {} {})", agg.func, e.model()),
            })
            .collect();
        let model = format!(
            "(agg (keys {}) (aggs {}) {} {} {} {})",
            keys.join(" "),
            aggs_model.join(" "),
            where_model(&filter),
            order_model(&order),
            limit_model(limit),
            offset_model(offset)
        );
        Query {
            sql,
            model,
            compare: Compare::Exact,
        }
    }

    fn aggregate_query(&mut self) -> Query {
        let keys: Vec<&'static str> = match self.rng.below(4) {
            0 => Vec::new(),
            1 | 2 => vec!["k"],
            _ => vec!["k", "b"],
        };
        let agg_count = if !keys.is_empty() && self.rng.chance(15) {
            0
        } else {
            1 + self.rng.below(4)
        };
        let aggs: Vec<(String, Agg)> = (0..agg_count)
            .map(|i| {
                let func = self.rng.pick(&AGG_FUNCS);
                let arg = (func != "countstar").then(|| match self.rng.below(5) {
                    0..3 => E::Col(self.rng.pick(&["x", "y", "k", "s", "b"])),
                    _ => self.numeric(1),
                });
                (format!("a{i}"), Agg { func, arg })
            })
            .collect();
        let filter = self.where_clause();
        let mut columns: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
        columns.extend(aggs.iter().map(|(name, _)| name.clone()));
        let (order, limit, offset, compare) = if keys.is_empty() {
            (Vec::new(), None, None, Compare::Exact)
        } else if self.rng.chance(50) {
            let order: Vec<_> = columns
                .iter()
                .map(|c| (c.clone(), random_order_dir(self.rng)))
                .collect();
            (order, self.limit(), self.offset(), Compare::Exact)
        } else {
            (Vec::new(), None, None, Compare::Multiset)
        };
        let rng = &mut *self.rng;
        let mut items: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
        for (name, agg) in &aggs {
            items.push(format!("{} as {name}", agg_sql(agg, rng)));
        }
        let mut sql = format!("select {} from it", items.join(", "));
        if let Some(c) = &filter {
            write!(sql, " where {}", c.sql(rng)).unwrap();
        }
        if !keys.is_empty() {
            write!(sql, " group by {}", keys.join(", ")).unwrap();
        }
        push_order_limit(&mut sql, rng, &order, limit, offset);
        let aggs_model: Vec<_> = aggs
            .iter()
            .map(|(name, agg)| match &agg.arg {
                None => format!("({name} countstar)"),
                Some(e) => format!("({name} {} {})", agg.func, e.model()),
            })
            .collect();
        let model = format!(
            "(agg (keys {}) (aggs {}) {} {} {} {})",
            keys.join(" "),
            aggs_model.join(" "),
            where_model(&filter),
            order_model(&order),
            limit_model(limit),
            offset_model(offset)
        );
        Query { sql, model, compare }
    }

    /// Generate a `GROUP BY ... HAVING ...` query exercising:
    /// - pure group-key HAVING predicates on total aggregates (`push_having_below_groupby`),
    /// - fallible aggregates + group-key HAVING (`having_pushdown_sum_error_unsound`),
    /// - ungrouped HAVING (`having_pushdown_ungrouped_unsound`),
    /// - visible aggregate HAVING predicates and HAVING-only hidden aggregates (`src/logical/having/`),
    /// - optional `WHERE`, `ORDER BY`, `LIMIT`, and `OFFSET`.
    fn having_query(&mut self) -> Query {
        const TOTAL_AGGS: [&str; 7] = ["countstar", "count", "min", "max", "first", "last", "countdistinct"];
        const FALLIBLE_AGGS: [&str; 4] = ["sum", "avg", "sumdistinct", "avgdistinct"];

        let mode = self.rng.below(5);
        // mode 0: total aggregates + pure group-key HAVING (triggers `push_having_below_groupby`)
        // mode 1: total aggregates + pure group-key HAVING AND visible/hidden aggregate HAVING
        // mode 2: fallible aggregates + group-key HAVING (must NOT push down)
        // mode 3: ungrouped aggregate + HAVING (must NOT push down)
        // mode 4: general grouped HAVING with 1-2 hidden aggregates + optional ORDER BY / LIMIT / OFFSET
        let keys: Vec<&'static str> = if mode == 3 {
            Vec::new()
        } else if self.rng.chance(60) {
            vec!["k"]
        } else {
            vec!["k", "b"]
        };
        let agg_count = 1 + self.rng.below(2);
        let aggs: Vec<(String, Agg)> = (0..agg_count)
            .map(|i| {
                let func = match mode {
                    0 | 1 => self.rng.pick(&TOTAL_AGGS),
                    2 => {
                        if i == 0 {
                            self.rng.pick(&FALLIBLE_AGGS)
                        } else {
                            self.rng.pick(&AGG_FUNCS)
                        }
                    }
                    _ => self.rng.pick(&AGG_FUNCS),
                };
                let arg = (func != "countstar").then(|| E::Col(self.rng.pick(&["x", "y", "k", "s", "b"])));
                (format!("a{i}"), Agg { func, arg })
            })
            .collect();

        let filter = self.rng.chance(55).then(|| self.cond(1));

        // Build HAVING condition + optional hidden aggregates.
        let mut hidden: Vec<(String, Agg)> = Vec::new();
        let make_key_pure = |g: &mut Self, keys: &[&'static str]| -> C {
            let col = g.rng.pick(keys);
            match g.rng.below(5) {
                0 => C::Cmp("=", E::Col(col), E::Lit(g.literal())),
                1 => C::Cmp("!=", E::Col(col), E::Lit(g.literal())),
                2 => C::IsNull(E::Col(col), g.rng.chance(50)),
                3 => C::IsMissing(E::Col(col), g.rng.chance(50)),
                _ => {
                    let items = (0..1 + g.rng.below(3)).map(|_| E::Lit(g.literal())).collect();
                    C::In(E::Col(col), items, g.rng.chance(30))
                }
            }
        };

        // Helper: generate a HAVING predicate over an aggregate reference, returning
        // `(sql_text, model_cond)` because hidden aggregates print as SQL calls in HAVING
        // while the Lean model evaluates them via their hidden slot column `(col hN)`.
        let make_agg_hav = |g: &mut Self,
                            hidden: &mut Vec<(String, Agg)>,
                            allow_fallible_hidden: bool,
                            use_hidden: bool,
                            pure_rel_only: bool|
         -> (String, C) {
            let (sql_lhs, model_col): (String, &'static str) = if use_hidden {
                let slot_idx = hidden.len();
                let slot_name: &'static str = match slot_idx {
                    0 => "h0",
                    1 => "h1",
                    _ => "h2",
                };
                let func = if allow_fallible_hidden {
                    g.rng.pick(&AGG_FUNCS)
                } else {
                    g.rng.pick(&TOTAL_AGGS)
                };
                let arg = (func != "countstar").then(|| E::Col(g.rng.pick(&["x", "y", "k", "s", "b"])));
                let agg = Agg { func, arg };
                let sql_call = agg_sql(&agg, g.rng);
                hidden.push((slot_name.to_string(), agg));
                (sql_call, slot_name)
            } else {
                let alias: &'static str = if aggs.len() > 1 && g.rng.chance(40) { "a1" } else { "a0" };
                (alias.to_string(), alias)
            };
            let rels: &[&str] = if pure_rel_only {
                &["=", "!="]
            } else {
                &["=", "!=", "<", "<=", ">", ">="]
            };
            match g.rng.below(5) {
                0..3 => {
                    let rel = g.rng.pick(rels);
                    let rhs = if g.rng.chance(65) {
                        V::Int(g.rng.below(6) as i64 - 1)
                    } else {
                        g.literal()
                    };
                    let sql = format!("{sql_lhs} {rel} {}", rhs.sql(g.rng));
                    let model = C::Cmp(rel, E::Col(model_col), E::Lit(rhs));
                    (sql, model)
                }
                3 => {
                    let neg = g.rng.chance(50);
                    let sql = format!("{sql_lhs} is {}null", if neg { "not " } else { "" });
                    let model = C::IsNull(E::Col(model_col), neg);
                    (sql, model)
                }
                _ => {
                    let items: Vec<V> = (0..1 + g.rng.below(3)).map(|_| V::Int(g.rng.below(5) as i64)).collect();
                    let neg = g.rng.chance(30);
                    let items_sql: Vec<_> = items.iter().map(|v| v.sql(g.rng)).collect();
                    let sql = format!(
                        "{sql_lhs} {}in ({})",
                        if neg { "not " } else { "" },
                        items_sql.join(", ")
                    );
                    let model = C::In(E::Col(model_col), items.into_iter().map(E::Lit).collect(), neg);
                    (sql, model)
                }
            }
        };

        let (having_sql, having_model_cond): (String, C) = match mode {
            0 => {
                // Pure group-key predicate (1 or 2 conjuncts) on total aggregates -> pushdown fires!
                let c1 = make_key_pure(self, &keys);
                let c = if self.rng.chance(40) {
                    let c2 = make_key_pure(self, &keys);
                    C::And(Box::new(c1), Box::new(c2))
                } else {
                    c1
                };
                let sql = c.sql(self.rng);
                (sql, c)
            }
            1 => {
                // Pure group-key conjunct AND pure aggregate conjunct (partial pushdown!).
                let k_cond = make_key_pure(self, &keys);
                let k_sql = k_cond.sql(self.rng);
                let use_hidden = self.rng.chance(50);
                let (a_sql, a_cond) = make_agg_hav(self, &mut hidden, false, use_hidden, true);
                if self.rng.chance(50) {
                    (
                        format!("({k_sql}) and ({a_sql})"),
                        C::And(Box::new(k_cond), Box::new(a_cond)),
                    )
                } else {
                    (
                        format!("({a_sql}) and ({k_sql})"),
                        C::And(Box::new(a_cond), Box::new(k_cond)),
                    )
                }
            }
            2 => {
                // Fallible aggregate (`SUM`/`AVG`) + pure key predicate -> pushdown MUST NOT fire.
                let c = make_key_pure(self, &keys);
                let sql = c.sql(self.rng);
                (sql, c)
            }
            3 => {
                // Ungrouped aggregate + HAVING (`false`, `true`, visible agg, or hidden agg).
                match self.rng.below(4) {
                    0 => ("false".to_string(), C::Const(false)),
                    1 => ("true".to_string(), C::Const(true)),
                    2 => make_agg_hav(self, &mut hidden, true, false, false),
                    _ => make_agg_hav(self, &mut hidden, true, true, false),
                }
            }
            _ => {
                // Hidden aggregate(s) in HAVING, possibly combined with a group-key or visible-agg predicate.
                let (h1_sql, h1_cond) = make_agg_hav(self, &mut hidden, true, true, false);
                match self.rng.below(3) {
                    0 => (h1_sql, h1_cond),
                    1 => {
                        let use_hidden2 = self.rng.chance(60);
                        let (h2_sql, h2_cond) = make_agg_hav(self, &mut hidden, true, use_hidden2, false);
                        if self.rng.chance(65) {
                            (
                                format!("({h1_sql}) and ({h2_sql})"),
                                C::And(Box::new(h1_cond), Box::new(h2_cond)),
                            )
                        } else {
                            (
                                format!("({h1_sql}) or ({h2_sql})"),
                                C::Or(Box::new(h1_cond), Box::new(h2_cond)),
                            )
                        }
                    }
                    _ => {
                        let k_cond = make_key_pure(self, &keys);
                        let k_sql = k_cond.sql(self.rng);
                        (
                            format!("({h1_sql}) and ({k_sql})"),
                            C::And(Box::new(h1_cond), Box::new(k_cond)),
                        )
                    }
                }
            }
        };

        let mut columns: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
        columns.extend(aggs.iter().map(|(name, _)| name.clone()));
        let (order, limit, offset, compare) = if keys.is_empty() {
            (
                Vec::new(),
                self.rng.chance(30).then(|| self.rng.below(3)),
                None,
                Compare::Exact,
            )
        } else if self.rng.chance(65) {
            let order: Vec<_> = columns
                .iter()
                .map(|c| (c.clone(), random_order_dir(self.rng)))
                .collect();
            (order, self.limit(), self.offset(), Compare::Exact)
        } else {
            (Vec::new(), None, None, Compare::Multiset)
        };

        let rng = &mut *self.rng;
        let mut items: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
        for (name, agg) in &aggs {
            items.push(format!("{} as {name}", agg_sql(agg, rng)));
        }
        let mut sql = format!("select {} from it", items.join(", "));
        if let Some(c) = &filter {
            write!(sql, " where {}", c.sql(rng)).unwrap();
        }
        if !keys.is_empty() {
            write!(sql, " group by {}", keys.join(", ")).unwrap();
        }
        write!(sql, " having {having_sql}").unwrap();
        push_order_limit(&mut sql, rng, &order, limit, offset);

        let aggs_model: Vec<_> = aggs
            .iter()
            .map(|(name, agg)| match &agg.arg {
                None => format!("({name} countstar)"),
                Some(e) => format!("({name} {} {})", agg.func, e.model()),
            })
            .collect();
        let hidden_model: Vec<_> = hidden
            .iter()
            .map(|(name, agg)| match &agg.arg {
                None => format!("({name} countstar)"),
                Some(e) => format!("({name} {} {})", agg.func, e.model()),
            })
            .collect();
        let model = format!(
            "(agg (keys {}) (aggs {}) {} {} {} {} (having {}) (hidden {}))",
            keys.join(" "),
            aggs_model.join(" "),
            where_model(&filter),
            order_model(&order),
            limit_model(limit),
            offset_model(offset),
            having_model_cond.model(),
            hidden_model.join(" ")
        );
        Query { sql, model, compare }
    }

    /// Randomized coverage of modern SQL features added across Rounds 1–3:
    /// 0: `ORDER BY <expr>` with input-row name binding (`+ - * %`, unary `-`, SELECT alias shadowing `0 - x AS x`),
    /// 1: 1-based positional `ORDER BY` ordinals (`ORDER BY 2 DESC NULLS LAST, 1 ASC NULLS FIRST`) on scan and grouped queries,
    /// 2: `FROM it AS t` and `FROM it t` mixing qualified `t.col` and bare `col`,
    /// 3: `SELECT VALUE <col> FROM it ... ORDER BY <input_col> [NULLS FIRST/LAST]`,
    /// 4: Compound `SELECT` aggregate expression + `HAVING` referencing compound alias + `ORDER BY` compound alias,
    /// 5: `ORDER BY <expr>` referencing a pure `SELECT` alias (`select k, x + 1 as s ... order by (-s) * 2`).
    fn modern_sql_query(&mut self, variant: usize) -> Query {
        match variant % 6 {
            0 => {
                // `ORDER BY <arith_expr>` with optional shadowing alias `0 - x AS x`.
                let shadow = self.rng.chance(60);
                let col1 = if shadow {
                    (
                        "x".to_string(),
                        E::Arith("-", Box::new(E::Lit(V::Int(0))), Box::new(E::Col("x"))),
                    )
                } else {
                    ("c1".to_string(), self.expr(1))
                };
                let columns = [("c0".to_string(), self.column()), col1];
                let filter = self.rng.chance(45).then(|| self.cond(1));
                let base_arith = E::Arith(
                    self.rng.pick(&["+", "-", "*", "%"]),
                    Box::new(E::Col(self.rng.pick(&["x", "y"]))),
                    Box::new(E::Lit(V::Int(self.rng.below(5) as i64 - 1))),
                );
                let ord_expr = if self.rng.chance(40) {
                    E::Neg(Box::new(base_arith))
                } else {
                    base_arith
                };
                let ord_dir = random_order_dir(self.rng);
                let tie_col = self.rng.pick(&["k", "c0"]).to_string();
                let tie_dir = random_order_dir(self.rng);
                let limit = self.limit();
                let offset = self.offset();
                let rng = &mut *self.rng;
                let items: Vec<_> = columns.iter().map(|(c, e)| format!("{} as {c}", e.sql(rng))).collect();
                let mut sql = format!("select {} from it", items.join(", "));
                if let Some(c) = &filter {
                    write!(sql, " where {}", c.sql(rng)).unwrap();
                }
                write!(
                    sql,
                    " order by {} {}, {tie_col} {}",
                    ord_expr.sql(rng),
                    ord_dir.sql_explicit(),
                    tie_dir.sql_explicit()
                )
                .unwrap();
                if let Some(n) = limit {
                    write!(sql, " limit {n}").unwrap();
                }
                if let Some(n) = offset {
                    write!(sql, " offset {n}").unwrap();
                }
                let mut proj: Vec<_> = columns.iter().map(|(c, e)| format!("({c} {})", e.model())).collect();
                proj.push(format!("(__ok_0 {})", ord_expr.model()));
                let model_order = vec![("__ok_0".to_string(), ord_dir), (tie_col, tie_dir)];
                let model = format!(
                    "(scan 0 (proj {}) {} {} {} {})",
                    proj.join(" "),
                    where_model(&filter),
                    order_model(&model_order),
                    limit_model(limit),
                    offset_model(offset)
                );
                Query {
                    sql,
                    model,
                    compare: Compare::Exact,
                }
            }
            1 => {
                // 1-based positional `ORDER BY` ordinals on either a scan or GROUP BY query.
                let filter = self.rng.chance(45).then(|| self.cond(1));
                let limit = self.limit();
                let offset = self.offset();
                if self.rng.chance(50) {
                    let columns: Vec<(String, E)> = (0..3).map(|i| (format!("c{i}"), self.expr(1))).collect();
                    let pos1 = 1 + self.rng.below(3);
                    let pos2 = 1 + (pos1 % 3);
                    let dir1 = random_order_dir(self.rng);
                    let dir2 = random_order_dir(self.rng);
                    let rng = &mut *self.rng;
                    let items: Vec<_> = columns.iter().map(|(c, e)| format!("{} as {c}", e.sql(rng))).collect();
                    let mut sql = format!("select {} from it", items.join(", "));
                    if let Some(c) = &filter {
                        write!(sql, " where {}", c.sql(rng)).unwrap();
                    }
                    write!(
                        sql,
                        " order by {pos1} {}, {pos2} {}",
                        dir1.sql_explicit(),
                        dir2.sql_explicit()
                    )
                    .unwrap();
                    if let Some(n) = limit {
                        write!(sql, " limit {n}").unwrap();
                    }
                    if let Some(n) = offset {
                        write!(sql, " offset {n}").unwrap();
                    }
                    let proj: Vec<_> = columns.iter().map(|(c, e)| format!("({c} {})", e.model())).collect();
                    let model_order = vec![(columns[pos1 - 1].0.clone(), dir1), (columns[pos2 - 1].0.clone(), dir2)];
                    let model = format!(
                        "(scan 0 (proj {}) {} {} {} {})",
                        proj.join(" "),
                        where_model(&filter),
                        order_model(&model_order),
                        limit_model(limit),
                        offset_model(offset)
                    );
                    Query {
                        sql,
                        model,
                        compare: Compare::Exact,
                    }
                } else {
                    let agg_func = self.rng.pick(&["countstar", "count", "min", "max"]);
                    let arg = (agg_func != "countstar").then(|| E::Col(self.rng.pick(&["x", "y", "s"])));
                    let agg = Agg { func: agg_func, arg };
                    let dir1 = random_order_dir(self.rng);
                    let dir2 = random_order_dir(self.rng);
                    let agg_first = self.rng.chance(50);
                    let rng = &mut *self.rng;
                    let agg_text = agg_sql(&agg, rng);
                    let select_items = if agg_first {
                        format!("{agg_text} as a0, k")
                    } else {
                        format!("k, {agg_text} as a0")
                    };
                    let mut sql = format!("select {select_items} from it");
                    if let Some(c) = &filter {
                        write!(sql, " where {}", c.sql(rng)).unwrap();
                    }
                    write!(
                        sql,
                        " group by k order by 2 {}, 1 {}",
                        dir1.sql_explicit(),
                        dir2.sql_explicit()
                    )
                    .unwrap();
                    if let Some(n) = limit {
                        write!(sql, " limit {n}").unwrap();
                    }
                    if let Some(n) = offset {
                        write!(sql, " offset {n}").unwrap();
                    }
                    let agg_model = match &agg.arg {
                        None => "(a0 countstar)".to_string(),
                        Some(e) => format!("(a0 {} {})", agg.func, e.model()),
                    };
                    let model_order = if agg_first {
                        vec![("k".to_string(), dir1), ("a0".to_string(), dir2)]
                    } else {
                        vec![("a0".to_string(), dir1), ("k".to_string(), dir2)]
                    };
                    let model = format!(
                        "(agg (keys k) (aggs {agg_model}) {} {} {} {})",
                        where_model(&filter),
                        order_model(&model_order),
                        limit_model(limit),
                        offset_model(offset)
                    );
                    Query {
                        sql,
                        model,
                        compare: Compare::Exact,
                    }
                }
            }
            2 => {
                // `FROM it AS t` and `FROM it t` mixing bare columns and qualified `t.col`.
                let use_as = self.rng.chance(50);
                let c0_name = self.rng.pick(&["k", "x", "y", "s"]);
                let c1_name = self.rng.pick(&["k", "x", "y", "b"]);
                let ord_name = self.rng.pick(&["k", "x", "y", "s"]);
                let q0 = if self.rng.chance(50) {
                    format!("t.{c0_name}")
                } else {
                    c0_name.to_string()
                };
                let q1 = if self.rng.chance(50) {
                    format!("t.{c1_name}")
                } else {
                    c1_name.to_string()
                };
                let q_ord = if self.rng.chance(50) {
                    format!("t.{ord_name}")
                } else {
                    ord_name.to_string()
                };
                let filter_col = self.rng.pick(&["k", "x", "b"]);
                let filter_lit = self.literal();
                let use_filter = self.rng.chance(60);
                let filter_qual = if self.rng.chance(50) {
                    format!("t.{filter_col}")
                } else {
                    filter_col.to_string()
                };
                let filter = use_filter.then(|| C::Cmp("!=", E::Col(filter_col), E::Lit(filter_lit.clone())));
                let dir = random_order_dir(self.rng);
                let limit = self.limit();
                let rng = &mut *self.rng;
                let from = if use_as { "from it as t" } else { "from it t" };
                let mut sql = format!("select {q0} as c0, {q1} as c1 {from}");
                if use_filter {
                    write!(sql, " where {filter_qual} != {}", filter_lit.sql(rng)).unwrap();
                }
                write!(sql, " order by {q_ord} {}", dir.sql_explicit()).unwrap();
                if let Some(n) = limit {
                    write!(sql, " limit {n}").unwrap();
                }
                let model = format!(
                    "(scan 0 (proj (c0 (col {c0_name})) (c1 (col {c1_name}))) {} (order ({ord_name} {})) {} (offset))",
                    where_model(&filter),
                    dir.model(),
                    limit_model(limit)
                );
                Query {
                    sql,
                    model,
                    compare: Compare::Exact,
                }
            }
            3 => {
                // `SELECT VALUE <col> FROM it [WHERE ...] ORDER BY <input_col> [LIMIT ...]`.
                let val_col = self.rng.pick(&["k", "x", "y", "s", "b"]);
                let ord_col = self.rng.pick(&["k", "x", "y", "s", "b"]);
                let filter = self.rng.chance(50).then(|| self.cond(1));
                let dir = random_order_dir(self.rng);
                let limit = self.limit();
                let offset = self.offset();
                let rng = &mut *self.rng;
                let mut sql = format!("select value {val_col} from it");
                if let Some(c) = &filter {
                    write!(sql, " where {}", c.sql(rng)).unwrap();
                }
                write!(sql, " order by {ord_col} {}", dir.sql_explicit()).unwrap();
                if let Some(n) = limit {
                    write!(sql, " limit {n}").unwrap();
                }
                if let Some(n) = offset {
                    write!(sql, " offset {n}").unwrap();
                }
                let model = format!(
                    "(scan 0 (proj ({val_col} (col {val_col}))) {} (order ({ord_col} {})) {} {})",
                    where_model(&filter),
                    dir.model(),
                    limit_model(limit),
                    offset_model(offset)
                );
                Query {
                    sql,
                    model,
                    compare: Compare::Exact,
                }
            }
            4 => {
                // Compound aggregate in SELECT + HAVING referencing the compound alias + ORDER BY.
                let agg_func = self.rng.pick(&["countstar", "count", "sum", "avg"]);
                let agg_col = self.rng.pick(&["y", "x"]);
                let agg = Agg {
                    func: agg_func,
                    arg: (agg_func != "countstar").then_some(E::Col(agg_col)),
                };
                let delta = V::Int(self.rng.below(5) as i64 + 1);
                let op = self.rng.pick(&["+", "-", "*"]);
                let negate_compound = self.rng.chance(30);
                let filter = self.rng.chance(40).then(|| self.cond(1));
                let threshold = V::Int(self.rng.below(8) as i64 - 2);
                let rel = self.rng.pick(&[">", ">=", "<", "<=", "!="]);
                let use_null_hav = self.rng.chance(25);
                let dir_r = random_order_dir(self.rng);
                let dir_k = random_order_dir(self.rng);
                let limit = self.limit();
                let offset = self.offset();
                let rng = &mut *self.rng;
                let agg_text = agg_sql(&agg, rng);
                let compound_sql = if negate_compound {
                    format!("-({agg_text} {op} {})", delta.sql(rng))
                } else {
                    format!("{agg_text} {op} {}", delta.sql(rng))
                };
                let (hav_sql, hav_cond) = if use_null_hav {
                    let neg = rng.chance(50);
                    (
                        format!("r is {}null", if neg { "not " } else { "" }),
                        C::IsNull(E::Col("r"), neg),
                    )
                } else {
                    (
                        format!("r {rel} {}", threshold.sql(rng)),
                        C::Cmp(rel, E::Col("r"), E::Lit(threshold.clone())),
                    )
                };
                let mut sql = format!("select k, {compound_sql} as r from it");
                if let Some(c) = &filter {
                    write!(sql, " where {}", c.sql(rng)).unwrap();
                }
                write!(sql, " group by k having {hav_sql}").unwrap();
                let order = vec![("r".to_string(), dir_r), ("k".to_string(), dir_k)];
                push_order_limit(&mut sql, rng, &order, limit, offset);
                let agg_model = match &agg.arg {
                    None => "(_a0 countstar)".to_string(),
                    Some(e) => format!("(_a0 {} {})", agg.func, e.model()),
                };
                let base_post = E::Arith(op, Box::new(E::Col("_a0")), Box::new(E::Lit(delta)));
                let r_expr = if negate_compound {
                    E::Neg(Box::new(base_post))
                } else {
                    base_post
                };
                let model = format!(
                    "(agg-compound (keys k) (aggs {agg_model}) (post (k (col k)) (r {})) {} {} {} {} (having {}) (hidden))",
                    r_expr.model(),
                    where_model(&filter),
                    order_model(&order),
                    limit_model(limit),
                    offset_model(offset),
                    hav_cond.model(),
                );
                Query {
                    sql,
                    model,
                    compare: Compare::Exact,
                }
            }
            _ => {
                // `ORDER BY <expr>` referencing a pure SELECT alias (`alias_v` is not an input column).
                let base_col = self.rng.pick(&["x", "y"]);
                let addend = V::Int(self.rng.below(5) as i64 + 1);
                let alias_expr = E::Arith("+", Box::new(E::Col(base_col)), Box::new(E::Lit(addend)));
                let mul = V::Int(self.rng.pick(&[2, 3, -2]));
                let use_neg = self.rng.chance(50);
                let ord_alias_expr = if use_neg {
                    E::Arith(
                        "*",
                        Box::new(E::Neg(Box::new(E::Col("alias_v")))),
                        Box::new(E::Lit(mul.clone())),
                    )
                } else {
                    E::Arith("*", Box::new(E::Col("alias_v")), Box::new(E::Lit(mul.clone())))
                };
                let ord_model_expr = if use_neg {
                    E::Arith(
                        "*",
                        Box::new(E::Neg(Box::new(alias_expr.clone()))),
                        Box::new(E::Lit(mul)),
                    )
                } else {
                    E::Arith("*", Box::new(alias_expr.clone()), Box::new(E::Lit(mul)))
                };
                let filter = self.rng.chance(40).then(|| self.cond(1));
                let dir1 = random_order_dir(self.rng);
                let dir2 = random_order_dir(self.rng);
                let limit = self.limit();
                let offset = self.offset();
                let rng = &mut *self.rng;
                let mut sql = format!("select k, {} as alias_v from it", alias_expr.sql(rng));
                if let Some(c) = &filter {
                    write!(sql, " where {}", c.sql(rng)).unwrap();
                }
                write!(
                    sql,
                    " order by {} {}, k {}",
                    ord_alias_expr.sql(rng),
                    dir1.sql_explicit(),
                    dir2.sql_explicit()
                )
                .unwrap();
                if let Some(n) = limit {
                    write!(sql, " limit {n}").unwrap();
                }
                if let Some(n) = offset {
                    write!(sql, " offset {n}").unwrap();
                }
                let model_order = vec![("__ok_0".to_string(), dir1), ("k".to_string(), dir2)];
                let model = format!(
                    "(scan 0 (proj (k (col k)) (alias_v {}) (__ok_0 {})) {} {} {} {})",
                    alias_expr.model(),
                    ord_model_expr.model(),
                    where_model(&filter),
                    order_model(&model_order),
                    limit_model(limit),
                    offset_model(offset)
                );
                Query {
                    sql,
                    model,
                    compare: Compare::Exact,
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OrderDir {
    Asc,
    Desc,
    AscNullsFirst,
    DescNullsLast,
}

impl OrderDir {
    fn sql_explicit(self) -> &'static str {
        match self {
            OrderDir::Asc => "asc",
            OrderDir::Desc => "desc",
            OrderDir::AscNullsFirst => "asc nulls first",
            OrderDir::DescNullsLast => "desc nulls last",
        }
    }

    fn sql(self, rng: &mut Rng) -> &'static str {
        match self {
            OrderDir::Asc => match rng.below(3) {
                0 => "",
                1 => "asc",
                _ => "asc nulls last",
            },
            OrderDir::Desc => {
                if rng.chance(70) {
                    "desc"
                } else {
                    "desc nulls first"
                }
            }
            OrderDir::AscNullsFirst => {
                if rng.chance(70) {
                    "asc nulls first"
                } else {
                    "nulls first"
                }
            }
            OrderDir::DescNullsLast => "desc nulls last",
        }
    }

    fn model(self) -> &'static str {
        match self {
            OrderDir::Asc => "asc",
            OrderDir::Desc => "desc",
            OrderDir::AscNullsFirst => "asc-nf",
            OrderDir::DescNullsLast => "desc-nl",
        }
    }
}

trait IntoOrderDir {
    fn into_dir(self) -> OrderDir;
}

impl IntoOrderDir for OrderDir {
    fn into_dir(self) -> OrderDir {
        self
    }
}

impl IntoOrderDir for bool {
    fn into_dir(self) -> OrderDir {
        if self { OrderDir::Desc } else { OrderDir::Asc }
    }
}

fn random_order_dir(rng: &mut Rng) -> OrderDir {
    match rng.below(4) {
        0 => OrderDir::Asc,
        1 => OrderDir::Desc,
        2 => OrderDir::AscNullsFirst,
        _ => OrderDir::DescNullsLast,
    }
}

/// Emit SQL `ON` conjuncts matching `lean/Logq/Join.lean`'s `joinRowSpec`, which filters by
/// `keysMatch` (skipping `NULL`/`MISSING` equi-keys) before evaluating `residual`. Under `logq`'s
/// three-valued `AND`, `UNKNOWN AND err` surfaces `err`, so `HashJoin` extraction ahead of a
/// residual only matches `joinRowSpec` when both sides of each equi-key are guarded `IS NOT NULL`.
fn equi_on_sql_parts<I: IntoIterator<Item = (String, String)>>(pairs: I, has_residual: bool) -> Vec<String> {
    let mut parts = Vec::new();
    for (lhs, rhs) in pairs {
        parts.push(format!("{lhs} = {rhs}"));
        if has_residual {
            parts.push(format!("{lhs} is not null"));
            parts.push(format!("{rhs} is not null"));
        }
    }
    parts
}

fn push_order_limit<D: IntoOrderDir + Copy>(
    sql: &mut String,
    rng: &mut Rng,
    order: &[(String, D)],
    limit: Option<usize>,
    offset: Option<usize>,
) {
    if !order.is_empty() {
        let items: Vec<_> = order
            .iter()
            .map(|(c, d)| {
                let suffix = d.into_dir().sql(rng);
                if suffix.is_empty() {
                    c.clone()
                } else {
                    format!("{c} {suffix}")
                }
            })
            .collect();
        write!(sql, " order by {}", items.join(", ")).unwrap();
    }
    match (limit, offset) {
        (Some(n), Some(m)) => {
            if rng.chance(50) {
                write!(sql, " limit {n} offset {m}").unwrap();
            } else {
                write!(sql, " offset {m} limit {n}").unwrap();
            }
        }
        (Some(n), None) => write!(sql, " limit {n}").unwrap(),
        (None, Some(m)) => write!(sql, " offset {m}").unwrap(),
        (None, None) => {}
    }
}

fn where_model(filter: &Option<C>) -> String {
    match filter {
        Some(c) => format!("(where {})", c.model()),
        None => "(where)".into(),
    }
}

fn order_model<D: IntoOrderDir + Copy>(order: &[(String, D)]) -> String {
    let items: Vec<_> = order
        .iter()
        .map(|(c, d)| format!("({c} {})", d.into_dir().model()))
        .collect();
    format!("(order {})", items.join(" "))
}

fn limit_model(limit: Option<usize>) -> String {
    match limit {
        Some(n) => format!("(limit {n})"),
        None => "(limit)".into(),
    }
}

fn offset_model(offset: Option<usize>) -> String {
    match offset {
        Some(n) => format!("(offset {n})"),
        None => "(offset)".into(),
    }
}

/// A model result value, decoded from `logq-model` output.
#[derive(Clone, Debug, PartialEq)]
enum M {
    Int(i64),
    Float(u64),
    Bool(bool),
    Str(String),
    Null,
    Missing,
}

/// The model's answer to one query.
#[derive(Debug)]
enum Answer {
    Rows(Vec<String>, Vec<Vec<M>>),
    Error(String),
}

impl Answer {
    fn describe(&self) -> String {
        match self {
            Answer::Rows(columns, rows) => format!("columns {columns:?}, rows {rows:?}"),
            Answer::Error(kind) => format!("error ({kind})"),
        }
    }
}

fn decode_value(tokens: &mut std::iter::Peekable<std::slice::Iter<'_, String>>) -> M {
    match tokens.next().map(String::as_str) {
        Some("null") => M::Null,
        Some("missing") => M::Missing,
        Some("(") => {
            let tag = tokens.next().unwrap().clone();
            let value = if tokens.peek().map(|t| t.as_str()) == Some(")") {
                None
            } else {
                tokens.next().cloned()
            };
            assert_eq!(tokens.next().map(String::as_str), Some(")"));
            match (tag.as_str(), value) {
                ("i", Some(v)) => M::Int(v.parse().unwrap()),
                ("f", Some(v)) => M::Float(u64::from_str_radix(&v, 16).unwrap()),
                ("b", Some(v)) => M::Bool(v == "1"),
                ("s", None) => M::Str(String::new()),
                ("s", Some(v)) => {
                    let bytes: Vec<u8> = (0..v.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&v[i..i + 2], 16).unwrap())
                        .collect();
                    M::Str(String::from_utf8(bytes).unwrap())
                }
                other => panic!("unexpected model value {other:?}"),
            }
        }
        other => panic!("unexpected model token {other:?}"),
    }
}

fn parse_answers(text: &str) -> Vec<Answer> {
    let mut answers = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(kind) = line.strip_prefix("error ") {
            answers.push(Answer::Error(kind.into()));
            assert_eq!(lines.next(), Some("end"));
            continue;
        }
        assert_eq!(line, "ok", "unexpected model output line");
        let columns: Vec<String> = lines.next().unwrap().split(' ').skip(1).map(String::from).collect();
        let mut rows = Vec::new();
        for line in lines.by_ref() {
            if line == "end" {
                break;
            }
            let spaced = line.replace('(', " ( ").replace(')', " ) ");
            let tokens: Vec<String> = spaced.split_whitespace().map(String::from).collect();
            let mut tokens = tokens.iter().peekable();
            assert_eq!(tokens.next().map(String::as_str), Some("row"));
            let mut row = Vec::new();
            while tokens.peek().is_some() {
                row.push(decode_value(&mut tokens));
            }
            rows.push(row);
        }
        answers.push(Answer::Rows(columns, rows));
    }
    answers
}

/// Whether a JSON output value is the model's value. JSON cannot distinguish NULL from MISSING
/// (both are `null`) and renders NaN and infinities as `null`. Int64 values must serialize as
/// exact JSON integers and finite Float64 values as JSON floats matching the exact IEEE-754
/// binary64 bit pattern (including `-0.0`).
fn same_value(model: &M, json: &Json) -> bool {
    match model {
        M::Null | M::Missing => json.is_null(),
        M::Bool(b) => json.as_bool() == Some(*b),
        M::Str(s) => json.as_str() == Some(s.as_str()),
        M::Int(i) => json.is_i64() && json.as_i64() == Some(*i),
        M::Float(bits) => {
            let f = f64::from_bits(*bits);
            if !f.is_finite() {
                json.is_null()
            } else {
                json.is_f64() && json.as_f64().is_some_and(|x| x.to_bits() == *bits)
            }
        }
    }
}

/// For `SELECT *` over JSONL: `M::Missing` MUST be omitted from the JSON object, while `M::Null`
/// MUST be present with value `null` (and any extra nested field like `"meta"` is ignored here
/// and checked separately via exact byte-for-byte comparison with the row pipeline).
fn same_star_row(model: &[M], columns: &[String], json: &Json) -> bool {
    let Some(object) = json.as_object() else { return false };
    columns.iter().zip(model).all(|(col, expected)| match expected {
        M::Missing => !object.contains_key(col),
        M::Null => object.get(col) == Some(&Json::Null),
        other => object.get(col).is_some_and(|actual| same_value(other, actual)),
    })
}

fn same_row(model: &[M], columns: &[String], json: &Json) -> bool {
    let Some(object) = json.as_object() else { return false };
    let visible = columns.iter().filter(|c| !c.starts_with("__ok_")).count();
    object.len() == visible
        && columns
            .iter()
            .zip(model)
            .filter(|(c, _)| !c.starts_with("__ok_"))
            .all(|(c, m)| object.get(c).is_some_and(|j| same_value(m, j)))
}

/// Bipartite matching of output rows to model rows (Kuhn's algorithm).
fn same_multiset(model: &[Vec<M>], columns: &[String], actual: &[Json]) -> bool {
    if model.len() != actual.len() {
        return false;
    }
    let edges: Vec<Vec<usize>> = actual
        .iter()
        .map(|a| (0..model.len()).filter(|&m| same_row(&model[m], columns, a)).collect())
        .collect();
    let mut owner: Vec<Option<usize>> = vec![None; model.len()];
    fn augment(a: usize, edges: &[Vec<usize>], seen: &mut [bool], owner: &mut [Option<usize>]) -> bool {
        for &m in &edges[a] {
            if !seen[m] {
                seen[m] = true;
                if owner[m].is_none_or(|other| augment(other, edges, seen, owner)) {
                    owner[m] = Some(a);
                    return true;
                }
            }
        }
        false
    }
    (0..actual.len()).all(|a| augment(a, &edges, &mut vec![false; model.len()], &mut owner))
}

/// The model's name (`showError` in `lean/Main.lean`) for the error the CLI reported. A runtime
/// error's diagnostic starts with `error: MESSAGE`, where MESSAGE is the Display text of the
/// `ExpressionError` (`src/execution/types/error.rs`) or `AggregateError`
/// (`src/execution/types/aggregate.rs`). Rejected arguments are followed by the call they were
/// passed to, which the model does not name. Any other message, such as `Aggregate Error` or `Key Not Found`, has no model kind and never matches.
fn error_kind(stderr: &str) -> Option<&'static str> {
    let message = stderr.lines().next()?.strip_prefix("error: ")?;
    if message.starts_with("Invalid Arguments: ") {
        return Some("invalid-arguments");
    }
    match message {
        "Type Mismatch" => Some("type-mismatch"),
        "Numeric result exceeds the 64-bit integer range" => Some("numeric-overflow"),
        "Invalid Type" => Some("invalid-type"),
        "scalar subquery returned more than one row" => Some("subquery-rows"),
        "scalar subquery must return exactly one column" => Some("subquery-columns"),
        _ => None,
    }
}

/// Runs made on a `-spill` pipeline, to report and to notice if no query ever qualified.
static SPILL_RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Runs made on a `-hspill` pipeline (forced partitioned hash spill for GROUP BY & DISTINCT).
static HASH_SPILL_RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Runs made on a `-jspill` pipeline (forced Grace Hash Join & partitioned SetOp spill).
static JOIN_SPILL_RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// A pipeline named `<base>-spill` is `<base>` with the full sort forced through the external
/// merge sort: `LOGQ_SORT_RUN_ROWS` cuts a sorted run every one to three rows and
/// `LOGQ_SORT_FAN_IN=2` makes the merge take several passes (`kWayMerge_passes`).
/// A pipeline named `<base>-hspill` forces partitioned hash spill on GROUP BY and DISTINCT
/// (`LOGQ_SPILL_GROUP_ROWS=2`, `LOGQ_SPILL_DISTINCT_ROWS=2`, `LOGQ_SORT_FAN_IN=2`).
/// A pipeline named `<base>-jspill` forces Grace Hash Join and partitioned SetOp spill
/// (`LOGQ_SPILL_JOIN_ROWS=2`, `LOGQ_SPILL_SETOP_ROWS=2`, `LOGQ_SORT_FAN_IN=2`).
fn spill_base<'a>(command: &mut Command, sql: &str, pipeline: &'a str) -> &'a str {
    command
        .env_remove("LOGQ_SORT_RUN_ROWS")
        .env_remove("LOGQ_SORT_FAN_IN")
        .env_remove("LOGQ_SPILL_GROUP_ROWS")
        .env_remove("LOGQ_SPILL_DISTINCT_ROWS")
        .env_remove("LOGQ_SPILL_JOIN_ROWS")
        .env_remove("LOGQ_SPILL_SETOP_ROWS");
    if let Some(base) = pipeline.strip_suffix("-spill") {
        SPILL_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        command
            .env("LOGQ_SORT_RUN_ROWS", (1 + sql.len() % 3).to_string())
            .env("LOGQ_SORT_FAN_IN", "2");
        base
    } else if let Some(base) = pipeline.strip_suffix("-hspill") {
        HASH_SPILL_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        command
            .env("LOGQ_SPILL_GROUP_ROWS", "2")
            .env("LOGQ_SPILL_DISTINCT_ROWS", "2")
            .env("LOGQ_SORT_FAN_IN", "2");
        base
    } else if let Some(base) = pipeline.strip_suffix("-jspill") {
        JOIN_SPILL_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        command
            .env("LOGQ_SPILL_JOIN_ROWS", "2")
            .env("LOGQ_SPILL_SETOP_ROWS", "2")
            .env("LOGQ_SORT_FAN_IN", "2");
        base
    } else {
        pipeline
    }
}

/// Whether the query can be forced through exact partitioned hash spill (`DISTINCT`, or
/// `GROUP BY` without non-associative float `SUM`/`AVG`).
fn is_exact_hash_spill_query(sql: &str) -> bool {
    if sql.starts_with("select distinct ") {
        return true;
    }
    sql.contains(" group by ") && !sql.contains("sum(") && !sql.contains("avg(")
}

/// Whether the query sorts its whole output: an ORDER BY without LIMIT.
fn is_full_sort(sql: &str) -> bool {
    sql.contains(" order by ") && !sql.contains(" limit ")
}

/// One pipeline's result: rows, or the error message.
fn run_logq(dir: &Path, sql: &str, pipeline: &str) -> Result<Vec<Json>, String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.args(["query", "--output", "json"]);
    let full = dir.join("table.jsonl");
    let pipeline = spill_base(&mut command, sql, pipeline);
    match pipeline {
        "row" => {
            command.args(["--threads", "1", "--table", "it:jsonl=stdin"]);
            command.stdin(Stdio::from(std::fs::File::open(&full).unwrap()));
        }
        "batch" => {
            command.args(["--threads", "1", "--table"]);
            command.arg(format!("it:jsonl={}", full.display()));
            command.stdin(Stdio::null());
        }
        _ => {
            let threads = match pipeline.strip_prefix("parallel") {
                Some("") => "4",
                Some(threads) => threads,
                None => panic!("unknown pipeline {pipeline}"),
            };
            let shards: Vec<String> = (0..3)
                .map(|i| dir.join(format!("part-{i}.jsonl")).display().to_string())
                .collect();
            command.args(["--threads", threads, "--table"]);
            command.arg(format!("it:jsonl={}", shards.join(",")));
            command.stdin(Stdio::null());
        }
    }
    command.arg(sql);
    let output = command.output().unwrap();
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    match serde_json::from_slice::<Json>(&output.stdout) {
        Ok(Json::Array(rows)) => Ok(rows),
        other => Err(format!("unparseable output {other:?}")),
    }
}

/// DISTINCT queries per table, in addition to the general ones.
const DISTINCT_QUERIES: usize = 4;

/// `ORDER BY … LIMIT` queries per table; these also run at two and eight threads.
const TOPN_QUERIES: usize = 4;

/// `GROUP BY … HAVING …` queries per table (covering hidden aggregates and verified pushdown).
const HAVING_QUERIES: usize = 6;
/// Modern SQL feature queries per table (`ORDER BY` exprs/aliases & ordinals, `FROM it [AS] t`,
/// `SELECT VALUE ... ORDER BY`, compound aggregates + `HAVING` alias).
const MODERN_SQL_QUERIES: usize = 6;

/// Run the model on a table and queries; returns `(sequential_answers, chunked_answers)` where
/// `chunked_answers` models the exact 3-shard parallel task merge at `(cut1, cut2)` so even
/// non-associative IEEE-754 float `SUM`/`AVG` merges are checked bit-for-bit.
fn model_answers(
    model: &Path,
    path: &Path,
    rows: &[Vec<(&'static str, V)>],
    queries: &[Query],
    seed: u64,
) -> Vec<Answer> {
    let mut case = String::new();
    for row in rows {
        let fields: Vec<_> = row.iter().map(|(k, v)| format!("({k} {})", v.model())).collect();
        writeln!(case, "(row {})", fields.join(" ")).unwrap();
    }
    for q in queries {
        writeln!(case, "(query {})", q.model).unwrap();
    }
    std::fs::File::create(path).unwrap().write_all(case.as_bytes()).unwrap();
    let output = Command::new(model).arg(path).output().unwrap();
    assert!(
        output.status.success(),
        "model failed on seed {seed}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let answers = parse_answers(&String::from_utf8(output.stdout).unwrap());
    assert_eq!(answers.len(), queries.len(), "model answered every query");
    answers
}

/// Generate one table and its queries, run everything, and return a description of every
/// disagreement.
fn scenario(model: &Path, seed: u64, queries: usize) -> Vec<String> {
    let mut rng = Rng(seed);
    let dir = tempfile::Builder::new().prefix("logq-diff-").tempdir().unwrap();
    let rows = rng.below(40);
    let mut table: Vec<Vec<(&'static str, V)>> = Vec::new();
    {
        let mut generator = Gen { rng: &mut rng };
        for _ in 0..rows {
            let mut row = Vec::new();
            for field in ["k", "x", "y", "s", "b"] {
                let v = generator.value(field);
                if v != V::Missing {
                    row.push((field, v));
                }
            }
            table.push(row);
        }
    }
    // Shards: consecutive slices, so that path order is input order.
    let cut1 = rng.below(rows + 1);
    let cut2 = cut1 + rng.below(rows - cut1 + 1);
    let json_line = |row: &Vec<(&str, V)>| {
        let fields: Vec<_> = row.iter().map(|(k, v)| format!("\"{k}\": {}", v.json())).collect();
        format!("{{{}}}\n", fields.join(", "))
    };
    let mut full = String::new();
    for (i, range) in [0..cut1, cut1..cut2, cut2..rows].into_iter().enumerate() {
        let mut shard = String::new();
        for row in &table[range] {
            shard.push_str(&json_line(row));
        }
        full.push_str(&shard);
        std::fs::write(dir.path().join(format!("part-{i}.jsonl")), shard).unwrap();
    }
    std::fs::write(dir.path().join("table.jsonl"), &full).unwrap();

    let generated: Vec<Query> = {
        let mut generator = Gen { rng: &mut rng };
        let mut generated: Vec<Query> = (0..queries).map(|_| generator.query()).collect();
        // Drawn after the others, so that the queries above stay those of earlier versions.
        generated.extend((0..DISTINCT_QUERIES).map(|_| generator.distinct_query()));
        generated.extend((0..TOPN_QUERIES).map(|_| generator.topn_query()));
        generated.extend((0..HAVING_QUERIES).map(|_| generator.having_query()));
        generated.extend((0..MODERN_SQL_QUERIES).map(|v| generator.modern_sql_query(v)));
        generated
    };
    let answers = model_answers(model, &dir.path().join("case.txt"), &table, &generated, seed);

    let mut failures = Vec::new();
    for (index, (q, answer)) in generated.iter().zip(&answers).enumerate() {
        let mut pipelines = vec!["row", "batch", "parallel"];
        if index >= queries + DISTINCT_QUERIES && index < queries + DISTINCT_QUERIES + TOPN_QUERIES {
            pipelines.extend(["parallel2", "parallel8"]);
        }
        if is_full_sort(&q.sql) {
            pipelines.extend(["row-spill", "batch-spill", "parallel-spill"]);
        }
        if is_exact_hash_spill_query(&q.sql) {
            pipelines.extend(["batch-hspill", "parallel-hspill"]);
        }
        for pipeline in pipelines {
            let actual = run_logq(dir.path(), &q.sql, pipeline);
            let agree = match (answer, &actual) {
                (Answer::Error(kind), Err(stderr)) => error_kind(stderr) == Some(kind.as_str()),
                (Answer::Rows(columns, rows), Ok(json)) => match q.compare {
                    Compare::Exact => {
                        rows.len() == json.len() && rows.iter().zip(json).all(|(m, j)| same_row(m, columns, j))
                    }
                    Compare::Multiset => same_multiset(rows, columns, json),
                },
                _ => false,
            };
            if !agree {
                let kept = dir.path().to_path_buf();
                let rust = match &actual {
                    Ok(rows) => format!("{rows:?}"),
                    Err(stderr) => format!(
                        "error ({}) {:?}",
                        error_kind(stderr).unwrap_or("no model kind"),
                        stderr.lines().next().unwrap_or_default()
                    ),
                };
                failures.push(format!(
                    "diverge: seed {seed}, pipeline {pipeline}\n  sql:   {}\n  model: {}\n  lean:  {}\n  rust:  {rust}\n  table: {}",
                    q.sql,
                    q.model,
                    answer.describe(),
                    kept.display()
                ));
            }
        }
    }
    if !failures.is_empty() {
        // keep the inputs for inspection
        let _ = dir.keep();
    }
    failures
}

#[test]
fn logq_agrees_with_the_lean_model_on_every_pipeline() {
    let Some(model) = model_path() else { return };
    let scenarios: u64 = std::env::var("LOGQ_DIFF_SCENARIOS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(48);
    let first: u64 = std::env::var("LOGQ_DIFF_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get()).min(8) as u64;
    let failures: Vec<String> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|w| {
                let model = &model;
                scope.spawn(move || {
                    let mut failures = Vec::new();
                    let mut seed = first + w;
                    while seed < first + scenarios {
                        failures.extend(scenario(model, seed, 12));
                        seed += workers;
                    }
                    failures
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let spill_runs = SPILL_RUNS.load(std::sync::atomic::Ordering::Relaxed);
    let hash_spill_runs = HASH_SPILL_RUNS.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!(
        "lean differential: {scenarios} tables, {} queries, 3 pipelines each (top-N: 5), \
         {spill_runs} forced-spill sort runs, {hash_spill_runs} forced-hspill group/distinct runs, {} divergences",
        scenarios * (12 + (DISTINCT_QUERIES + TOPN_QUERIES + HAVING_QUERIES) as u64),
        failures.len()
    );
    assert!(
        scenarios < 48 || spill_runs > 0,
        "no generated query was a full sort: the forced-spill pipelines never ran"
    );
    assert!(
        scenarios < 48 || hash_spill_runs > 0,
        "no generated query qualified for forced hash spill"
    );
    assert!(
        failures.is_empty(),
        "{} divergences from the Lean model; first ones:\n{}",
        failures.len(),
        failures.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
    );
}

const LEFT_COLS: [&str; 5] = ["a.k", "a.x", "a.y", "a.s", "a.b"];
const RIGHT_COLS: [&str; 5] = ["b.k", "b.x", "b.y", "b.s", "b.b"];
const BOTH_COLS: [&str; 10] = ["a.k", "a.x", "a.y", "a.s", "a.b", "b.k", "b.x", "b.y", "b.s", "b.b"];

impl Gen<'_> {
    /// Expression referencing columns from the supplied pool (e.g. qualified join columns).
    fn scoped_expr(&mut self, cols: &[&'static str], depth: usize) -> E {
        if depth == 0 || self.rng.chance(65) {
            return match self.rng.below(4) {
                0..3 => E::Col(self.rng.pick(cols)),
                _ => E::Lit(self.literal()),
            };
        }
        match self.rng.below(5) {
            0 => {
                let op = self.rng.pick(&["+", "-", "*", "%"]);
                E::Arith(
                    op,
                    Box::new(self.scoped_expr(cols, depth - 1)),
                    Box::new(self.scoped_expr(cols, depth - 1)),
                )
            }
            1 => E::Coalesce(vec![
                self.scoped_expr(cols, depth - 1),
                self.scoped_expr(cols, depth - 1),
            ]),
            2 => E::Nullif(
                Box::new(self.scoped_expr(cols, depth - 1)),
                Box::new(self.scoped_expr(cols, depth - 1)),
            ),
            3 => E::Case(
                vec![(self.scoped_cond(cols, depth - 1), self.scoped_expr(cols, depth - 1))],
                Some(Box::new(self.scoped_expr(cols, depth - 1))),
            ),
            _ => E::Col(self.rng.pick(cols)),
        }
    }

    /// Predicate referencing columns from `cols` (used for join residuals and post-join WHERE).
    fn scoped_cond(&mut self, cols: &[&'static str], depth: usize) -> C {
        if depth > 0 && self.rng.chance(40) {
            return match self.rng.below(3) {
                0 => C::And(
                    Box::new(self.scoped_cond(cols, depth - 1)),
                    Box::new(self.scoped_cond(cols, depth - 1)),
                ),
                1 => C::Or(
                    Box::new(self.scoped_cond(cols, depth - 1)),
                    Box::new(self.scoped_cond(cols, depth - 1)),
                ),
                _ => C::Not(Box::new(self.scoped_cond(cols, depth - 1))),
            };
        }
        match self.rng.below(6) {
            0 | 1 => {
                let rel = self.rng.pick(&["=", "!=", "<", "<=", ">", ">="]);
                let lhs = E::Col(self.rng.pick(cols));
                let rhs = if self.rng.chance(55) {
                    E::Col(self.rng.pick(cols))
                } else {
                    E::Lit(self.literal())
                };
                C::Cmp(rel, lhs, rhs)
            }
            2 => C::IsNull(E::Col(self.rng.pick(cols)), self.rng.chance(50)),
            3 => C::IsMissing(E::Col(self.rng.pick(cols)), self.rng.chance(50)),
            4 => {
                let s_cols: Vec<&'static str> = cols.iter().copied().filter(|c| c.ends_with(".s")).collect();
                let subject = if s_cols.is_empty() {
                    E::Col(self.rng.pick(cols))
                } else {
                    E::Col(self.rng.pick(&s_cols))
                };
                C::Like(
                    subject,
                    E::Lit(V::Str(self.rng.pick(&PATTERNS).into())),
                    self.rng.chance(50),
                )
            }
            _ => C::Truthy(E::Col(self.rng.pick(cols))),
        }
    }

    /// Pure single-side predicate (guaranteed error-free `=`, `!=`, `IS [NOT] NULL`, `IS [NOT]
    /// MISSING`) so `push_filters_below_joins` is exercised heavily on INNER, LEFT, and RIGHT.
    fn pure_side_cond(&mut self, cols: &[&'static str]) -> C {
        match self.rng.below(4) {
            0 => C::Cmp("=", E::Col(self.rng.pick(cols)), E::Lit(self.literal())),
            1 => C::Cmp("!=", E::Col(self.rng.pick(cols)), E::Lit(self.literal())),
            2 => C::IsNull(E::Col(self.rng.pick(cols)), self.rng.chance(50)),
            _ => C::IsMissing(E::Col(self.rng.pick(cols)), self.rng.chance(50)),
        }
    }

    /// Generate a random JOIN query (`INNER`, `LEFT`, `RIGHT`, or `FULL OUTER`), either scan or GROUP BY.
    fn join_query(&mut self, kind: &'static str) -> Query {
        let (sql_kind, model_kind) = match kind {
            "inner" => ("inner join", "inner"),
            "left" => ("left join", "left"),
            "right" => ("right join", "right"),
            "full" => ("full outer join", "full"),
            _ => unreachable!(),
        };
        let equi_keys: Vec<(&'static str, &'static str)> = match self.rng.below(3) {
            0 | 1 => vec![("k", "k")],
            _ => vec![("k", "k"), ("b", "b")],
        };
        let residual: Option<C> = self.rng.chance(45).then(|| {
            // Mix cross-side comparisons and single-side checks in ON residual.
            let rel = self.rng.pick(&["=", "!=", "<", "<=", ">", ">="]);
            let lhs = E::Col(self.rng.pick(&LEFT_COLS));
            let rhs = E::Col(self.rng.pick(&RIGHT_COLS));
            let base = C::Cmp(rel, lhs, rhs);
            if self.rng.chance(30) {
                C::Or(Box::new(base), Box::new(self.pure_side_cond(&RIGHT_COLS)))
            } else {
                base
            }
        });
        // Post-join WHERE: deliberately mix pure left-only, pure right-only, and cross-side
        // conjuncts so the optimizer's `push_filters_below_joins` is fuzz-tested on INNER/LEFT/RIGHT.
        let post_where: Option<C> = match self.rng.below(6) {
            0 => None,
            1 => Some(self.pure_side_cond(&LEFT_COLS)),
            2 => Some(self.pure_side_cond(&RIGHT_COLS)),
            3 => Some(C::And(
                Box::new(self.pure_side_cond(&LEFT_COLS)),
                Box::new(self.pure_side_cond(&RIGHT_COLS)),
            )),
            4 => Some(C::And(
                Box::new(self.pure_side_cond(&LEFT_COLS)),
                Box::new(self.scoped_cond(&BOTH_COLS, 1)),
            )),
            _ => Some(self.scoped_cond(&BOTH_COLS, 1)),
        };

        let is_agg = self.rng.chance(45);
        let rng = &mut *self.rng;
        let mut on_parts = equi_on_sql_parts(
            equi_keys.iter().map(|(l, r)| (format!("a.{l}"), format!("b.{r}"))),
            residual.is_some(),
        );
        if let Some(res) = &residual {
            on_parts.push(format!("({})", res.sql(rng)));
        }
        let on_sql = on_parts.join(" and ");
        let keys_model: String = equi_keys
            .iter()
            .map(|(l, r)| format!("({l} {r})"))
            .collect::<Vec<_>>()
            .join(" ");
        let res_model = match &residual {
            Some(c) => format!("(res {})", c.model()),
            None => "(res)".into(),
        };

        if !is_agg {
            let distinct = self.rng.chance(25);
            let ncols = 2 + self.rng.below(3);
            let mut proj: Vec<(String, E)> = Vec::with_capacity(ncols);
            proj.push(("c0".into(), E::Col("a.k")));
            proj.push(("c1".into(), E::Col("b.k")));
            for i in 2..ncols {
                proj.push((format!("c{i}"), self.scoped_expr(&BOTH_COLS, 1)));
            }
            let mut order: Vec<(String, bool)> = if self.rng.chance(60) {
                let n = 1 + self.rng.below(proj.len());
                proj.iter()
                    .take(n)
                    .map(|(c, _)| (c.clone(), self.rng.chance(50)))
                    .collect()
            } else {
                Vec::new()
            };
            if distinct {
                // A selected column by its input path reads the same output column.
                for (key, _) in order.iter_mut() {
                    let input = match key.as_str() {
                        "c0" => "a.k",
                        "c1" => "b.k",
                        _ => continue,
                    };
                    if self.rng.chance(50) {
                        *key = input.to_string();
                    }
                }
            } else if self.rng.chance(30) {
                // Input columns of either side, selected or not (`runQuery_orderInput`).
                for _ in 0..1 + self.rng.below(2) {
                    let key = (self.rng.pick(&BOTH_COLS).to_string(), self.rng.chance(50));
                    let at = self.rng.below(order.len() + 1);
                    order.insert(at, key);
                }
            }
            let limit: Option<usize> = if self.rng.chance(45) {
                Some(self.rng.pick(&[0usize, 1, 2, 4, 8, 50]))
            } else {
                None
            };
            let offset: Option<usize> = if self.rng.chance(30) {
                Some(self.rng.pick(&[0usize, 1, 2, 4, 20]))
            } else {
                None
            };
            let rng = &mut *self.rng;
            let items: Vec<String> = proj.iter().map(|(n, e)| format!("{} as {n}", e.sql(rng))).collect();
            let mut sql = format!(
                "select {}{} from a {sql_kind} b on {on_sql}",
                if distinct { "distinct " } else { "" },
                items.join(", ")
            );
            if let Some(w) = &post_where {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let proj_model: Vec<String> = proj.iter().map(|(n, e)| format!("({n} {})", e.model())).collect();
            let body_model = format!(
                "(scan {} (proj {}) {} {} {} {})",
                u8::from(distinct),
                proj_model.join(" "),
                where_model(&post_where),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            let model = format!("(join {model_kind} a b (keys {keys_model}) {res_model} {body_model})");
            Query {
                sql,
                model,
                compare: Compare::Exact,
            }
        } else {
            // Distinct last-segment key names so output columns never collide in JSON objects.
            let group_keys: Vec<(&'static str, &'static str)> = match self.rng.below(3) {
                0 => vec![("a.k", "k")],
                1 => vec![("a.k", "k"), ("b.b", "b")],
                _ => vec![("b.k", "k"), ("a.b", "b")],
            };
            let aggs: Vec<(String, Agg)> = (0..1 + self.rng.below(3))
                .map(|i| {
                    let func = self.rng.pick(&AGG_FUNCS);
                    let arg = (func != "countstar").then(|| E::Col(self.rng.pick(&BOTH_COLS)));
                    (format!("a{i}"), Agg { func, arg })
                })
                .collect();
            let mut out_cols: Vec<String> = aggs.iter().map(|(n, _)| n.clone()).collect();
            out_cols.extend(group_keys.iter().map(|(_, alias)| (*alias).to_string()));
            let (order, limit, offset, compare) = if self.rng.chance(60) {
                let n = 1 + self.rng.below(out_cols.len());
                let order: Vec<_> = out_cols
                    .iter()
                    .take(n)
                    .map(|c| (c.clone(), self.rng.chance(50)))
                    .collect();
                let limit = self.rng.chance(55).then(|| self.rng.pick(&[0usize, 1, 2, 4, 20]));
                let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2, 10]));
                (order, limit, offset, Compare::Exact)
            } else {
                (Vec::new(), None, None, Compare::Multiset)
            };
            let rng = &mut *self.rng;
            let mut items: Vec<String> = group_keys.iter().map(|(k, _)| (*k).to_string()).collect();
            for (name, agg) in &aggs {
                items.push(format!("{} as {name}", agg_sql(agg, rng)));
            }
            let gk_sql: Vec<&str> = group_keys.iter().map(|(k, _)| *k).collect();
            let mut sql = format!("select {} from a {sql_kind} b on {on_sql}", items.join(", "));
            if let Some(w) = &post_where {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            write!(sql, " group by {}", gk_sql.join(", ")).unwrap();
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let aggs_model: Vec<String> = aggs
                .iter()
                .map(|(name, agg)| match &agg.arg {
                    None => format!("({name} countstar)"),
                    Some(e) => format!("({name} {} {})", agg.func, e.model()),
                })
                .collect();
            let body_model = format!(
                "(agg (keys {}) (aggs {}) {} {} {} {})",
                gk_sql.join(" "),
                aggs_model.join(" "),
                where_model(&post_where),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            let model = format!("(join {model_kind} a b (keys {keys_model}) {res_model} {body_model})");
            Query { sql, model, compare }
        }
    }

    /// Generate a `RIGHT JOIN` query referencing bare shared columns (`k`, `x`, `y`, `s`, `b`)
    /// alongside qualified `a.*`/`b.*` columns, differentially verifying `Join.scopedRightJoin_bare_eq`,
    /// `Join.scopedRightJoin_qualified_eq`, and `Join.gatherBarePreferLeft_eq_merge` across row,
    /// batch, parallel, left-build, and Grace hash join pipelines.
    fn right_join_bare_query(&mut self) -> Query {
        // Avoid bare `b` here because the right table itself is named `b` (bare `b` resolves to
        // table `b`'s scope object rather than its boolean column `b.b`).
        const BARE_AND_QUAL: [&str; 10] = ["k", "x", "y", "s", "a.k", "b.k", "a.x", "b.x", "a.s", "b.s"];
        let equi_keys: Vec<(&'static str, &'static str)> = if self.rng.chance(70) {
            vec![("k", "k")]
        } else {
            vec![("k", "k"), ("b", "b")]
        };
        let residual: Option<C> = self.rng.chance(40).then(|| {
            let rel = self.rng.pick(&["=", "!=", "<", "<=", ">", ">="]);
            C::Cmp(
                rel,
                E::Col(self.rng.pick(&LEFT_COLS)),
                E::Col(self.rng.pick(&RIGHT_COLS)),
            )
        });
        let post_where: Option<C> = match self.rng.below(4) {
            0 => None,
            1 => Some(C::IsNull(E::Col(self.rng.pick(&["k", "x", "s"])), self.rng.chance(50))),
            2 => Some(C::IsMissing(
                E::Col(self.rng.pick(&["k", "x", "s"])),
                self.rng.chance(50),
            )),
            _ => Some(self.scoped_cond(&BARE_AND_QUAL, 1)),
        };
        let is_agg = self.rng.chance(35);
        let rng = &mut *self.rng;
        let mut on_parts = equi_on_sql_parts(
            equi_keys.iter().map(|(l, r)| (format!("a.{l}"), format!("b.{r}"))),
            residual.is_some(),
        );
        if let Some(res) = &residual {
            on_parts.push(format!("({})", res.sql(rng)));
        }
        let on_sql = on_parts.join(" and ");
        let keys_model: String = equi_keys
            .iter()
            .map(|(l, r)| format!("({l} {r})"))
            .collect::<Vec<_>>()
            .join(" ");
        let res_model = match &residual {
            Some(c) => format!("(res {})", c.model()),
            None => "(res)".into(),
        };

        if !is_agg {
            let distinct = self.rng.chance(25);
            let proj: Vec<(String, E)> = vec![
                ("ak".into(), E::Col("a.k")),
                ("bk".into(), E::Col("b.k")),
                ("bare_k".into(), E::Col("k")),
                ("bare_x".into(), E::Col("x")),
                ("bare_s".into(), self.scoped_expr(&BARE_AND_QUAL, 1)),
            ];
            let order: Vec<(String, bool)> = if self.rng.chance(60) {
                vec![
                    ("bare_k".into(), self.rng.chance(50)),
                    ("ak".into(), self.rng.chance(50)),
                    ("bare_x".into(), self.rng.chance(50)),
                ]
            } else {
                Vec::new()
            };
            let limit: Option<usize> = self.rng.chance(40).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
            let offset: Option<usize> = self.rng.chance(25).then(|| self.rng.pick(&[0usize, 1, 2]));
            let rng = &mut *self.rng;
            let items: Vec<String> = proj.iter().map(|(n, e)| format!("{} as {n}", e.sql(rng))).collect();
            let mut sql = format!(
                "select {}{} from a right join b on {on_sql}",
                if distinct { "distinct " } else { "" },
                items.join(", ")
            );
            if let Some(w) = &post_where {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let proj_model: Vec<String> = proj.iter().map(|(n, e)| format!("({n} {})", e.model())).collect();
            let body_model = format!(
                "(scan {} (proj {}) {} {} {} {})",
                u8::from(distinct),
                proj_model.join(" "),
                where_model(&post_where),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            let model = format!("(join right a b (keys {keys_model}) {res_model} {body_model})");
            Query {
                sql,
                model,
                compare: Compare::Exact,
            }
        } else {
            let group_keys: Vec<&'static str> = if self.rng.chance(50) { vec!["k"] } else { vec!["k", "s"] };
            let aggs: Vec<(String, Agg)> = vec![
                (
                    "a0".into(),
                    Agg {
                        func: "countstar",
                        arg: None,
                    },
                ),
                (
                    "a1".into(),
                    Agg {
                        func: self.rng.pick(&["count", "min", "max", "countdistinct"]),
                        arg: Some(E::Col(self.rng.pick(&["x", "s", "a.x", "b.x"]))),
                    },
                ),
            ];
            let order: Vec<(String, bool)> = group_keys
                .iter()
                .map(|c| ((*c).to_string(), self.rng.chance(50)))
                .collect();
            let rng = &mut *self.rng;
            let mut items: Vec<String> = group_keys.iter().map(|k| (*k).to_string()).collect();
            for (name, agg) in &aggs {
                items.push(format!("{} as {name}", agg_sql(agg, rng)));
            }
            let mut sql = format!("select {} from a right join b on {on_sql}", items.join(", "));
            if let Some(w) = &post_where {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            write!(sql, " group by {}", group_keys.join(", ")).unwrap();
            push_order_limit(&mut sql, rng, &order, None, None);
            let aggs_model: Vec<String> = aggs
                .iter()
                .map(|(name, agg)| match &agg.arg {
                    None => format!("({name} countstar)"),
                    Some(e) => format!("({name} {} {})", agg.func, e.model()),
                })
                .collect();
            let body_model = format!(
                "(agg (keys {}) (aggs {}) {} {} (limit) (offset))",
                group_keys.join(" "),
                aggs_model.join(" "),
                where_model(&post_where),
                order_model(&order),
            );
            let model = format!("(join right a b (keys {keys_model}) {res_model} {body_model})");
            Query {
                sql,
                model,
                compare: Compare::Exact,
            }
        }
    }

    /// Generate a random SetOp query (`UNION ALL`, `UNION`, `INTERSECT`, `INTERSECT ALL`,
    /// `EXCEPT`, `EXCEPT ALL`) over tables `a` and `b`.
    fn setop_query(&mut self, op: &'static str) -> Query {
        let (sql_op, model_op) = match op {
            "union-all" => ("union all", "union-all"),
            "union" => ("union", "union"),
            "intersect" => ("intersect", "intersect"),
            "intersect-all" => ("intersect all", "intersect-all"),
            "except" => ("except", "except"),
            "except-all" => ("except all", "except-all"),
            _ => unreachable!(),
        };
        let ncols = 1 + self.rng.below(3);
        let col_choices: Vec<&'static str> = (0..ncols)
            .map(|i| match i {
                0 => "k",
                1 => self.rng.pick(&["x", "b", "s"]),
                _ => self.rng.pick(&["y", "s", "b"]),
            })
            .collect();
        let hetero_names = self.rng.chance(50);
        let left_prefix = if hetero_names { "l" } else { "c" };
        let right_prefix = if hetero_names { "r" } else { "c" };
        let make_branch = |g: &mut Gen<'_>, table: &str, prefix: &str, allow_order_limit: bool| -> (String, String) {
            let distinct = g.rng.chance(25);
            let proj: Vec<(String, E)> = col_choices
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let expr = if g.rng.chance(80) { E::Col(col) } else { g.expr(1) };
                    (format!("{prefix}{i}"), expr)
                })
                .collect();
            let filter = g.rng.chance(40).then(|| g.cond(1));
            let (order, limit, offset) = if allow_order_limit && g.rng.chance(30) {
                let order = vec![(format!("{prefix}0"), random_order_dir(g.rng))];
                let limit = g.rng.chance(60).then(|| g.rng.pick(&[0usize, 1, 3, 10]));
                let offset = g.rng.chance(30).then(|| g.rng.pick(&[0usize, 1, 2]));
                (order, limit, offset)
            } else {
                (Vec::new(), None, None)
            };
            let rng = &mut *g.rng;
            let items: Vec<String> = proj.iter().map(|(n, e)| format!("{} as {n}", e.sql(rng))).collect();
            let mut sql = format!(
                "select {}{} from {table}",
                if distinct { "distinct " } else { "" },
                items.join(", ")
            );
            if let Some(w) = &filter {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            let has_local_clause = !order.is_empty() || limit.is_some() || offset.is_some();
            push_order_limit(&mut sql, rng, &order, limit, offset);
            if has_local_clause {
                sql = format!("({sql})");
            }
            let proj_model: Vec<String> = proj.iter().map(|(n, e)| format!("({n} {})", e.model())).collect();
            let model = format!(
                "(scan {} (proj {}) {} {} {} {})",
                u8::from(distinct),
                proj_model.join(" "),
                where_model(&filter),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            (sql, model)
        };
        let (lsql, lmodel) = make_branch(self, "a", left_prefix, true);
        let (rsql, rmodel) = make_branch(self, "b", right_prefix, true);
        let mut sql = format!("{lsql} {sql_op} {rsql}");
        let mut model = format!("(setop {model_op} a {lmodel} b {rmodel})");
        if self.rng.chance(60) {
            let dir = random_order_dir(self.rng);
            let outer_model_order = vec![(format!("{left_prefix}0"), dir)];
            let outer_sql_order = if self.rng.chance(50) {
                vec![("1".to_string(), dir)]
            } else {
                outer_model_order.clone()
            };
            let outer_limit = self.rng.chance(60).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
            let outer_offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2]));
            push_order_limit(&mut sql, self.rng, &outer_sql_order, outer_limit, outer_offset);
            model = format!(
                "(ordered {model} {} {} {})",
                order_model(&outer_model_order),
                limit_model(outer_limit),
                offset_model(outer_offset)
            );
        }
        Query {
            sql,
            model,
            compare: Compare::Exact,
        }
    }

    /// Generate a random CTE (`WITH ...`) query: filtered scan CTE, aggregated CTE,
    /// or two CTEs joined together.
    fn cte_query(&mut self) -> Query {
        const BARE_COLS: [&str; 5] = ["k", "x", "y", "s", "b"];
        match self.rng.below(3) {
            0 => {
                // Single filtered scan CTE -> outer filtered/ordered scan.
                let w2 = self.rng.chance(60).then(|| self.pure_side_cond(&["k", "x", "s"]));
                let distinct = self.rng.chance(25);
                let order = if self.rng.chance(55) {
                    vec![("c0".to_string(), self.rng.chance(50))]
                } else {
                    Vec::new()
                };
                let limit = self.rng.chance(45).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
                let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2]));
                // Rust inlines non-materialized CTEs lazily, so an unordered positive LIMIT
                // stops pulling from `defQ` once satisfied; keep `w1` error-free in that case,
                // while still fuzzing failing `w1` for LIMIT 0, unbounded, and ordered queries.
                let w1 = if order.is_empty() && matches!(limit, Some(n) if n > 0) {
                    self.rng.chance(60).then(|| self.pure_side_cond(&BARE_COLS))
                } else {
                    self.rng.chance(60).then(|| self.cond(1))
                };
                let rng = &mut *self.rng;
                let mut def_sql = String::from("select k, x, s from a");
                if let Some(w) = &w1 {
                    write!(def_sql, " where {}", w.sql(rng)).unwrap();
                }
                let mut body_sql = format!(
                    "select {}k as c0, x as c1, s as c2 from c",
                    if distinct { "distinct " } else { "" }
                );
                if let Some(w) = &w2 {
                    write!(body_sql, " where {}", w.sql(rng)).unwrap();
                }
                push_order_limit(&mut body_sql, rng, &order, limit, offset);
                let sql = format!("with c as ({def_sql}) {body_sql}");
                let def_model = format!(
                    "(from a (scan 0 (proj (k (col k)) (x (col x)) (s (col s))) {} (order) (limit) (offset)))",
                    where_model(&w1)
                );
                let body_model = format!(
                    "(from c (scan {} (proj (c0 (col k)) (c1 (col x)) (c2 (col s))) {} {} {} {}))",
                    u8::from(distinct),
                    where_model(&w2),
                    order_model(&order),
                    limit_model(limit),
                    offset_model(offset)
                );
                Query {
                    sql,
                    model: format!("(cte c {def_model} {body_model})"),
                    compare: Compare::Exact,
                }
            }
            1 => {
                // Aggregated CTE (`GROUP BY k` with COUNT(*) + COUNT(DISTINCT x)) -> outer query.
                let w1 = self.rng.chance(50).then(|| self.pure_side_cond(&BARE_COLS));
                let w2 = self.rng.chance(50).then(|| {
                    C::Cmp(
                        self.rng.pick(&["=", "!=", ">", ">="]),
                        E::Col("cnt"),
                        E::Lit(V::Int(self.rng.below(4) as i64)),
                    )
                });
                let limit = self.rng.chance(40).then(|| self.rng.pick(&[0usize, 1, 2, 5]));
                let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2]));
                let order = vec![("k".to_string(), self.rng.chance(50))];
                let rng = &mut *self.rng;
                let mut def_sql = String::from("select k, count(*) as cnt, count(distinct x) as dc from a");
                if let Some(w) = &w1 {
                    write!(def_sql, " where {}", w.sql(rng)).unwrap();
                }
                def_sql.push_str(" group by k");
                let mut body_sql = String::from("select k, cnt, dc from c");
                if let Some(w) = &w2 {
                    write!(body_sql, " where {}", w.sql(rng)).unwrap();
                }
                push_order_limit(&mut body_sql, rng, &order, limit, offset);
                let sql = format!("with c as ({def_sql}) {body_sql}");
                let def_model = format!(
                    "(from a (agg (keys k) (aggs (cnt countstar) (dc countdistinct (col x))) {} (order) (limit) (offset)))",
                    where_model(&w1)
                );
                let body_model = format!(
                    "(from c (scan 0 (proj (k (col k)) (cnt (col cnt)) (dc (col dc))) {} {} {} {}))",
                    where_model(&w2),
                    order_model(&order),
                    limit_model(limit),
                    offset_model(offset)
                );
                Query {
                    sql,
                    model: format!("(cte c {def_model} {body_model})"),
                    compare: Compare::Exact,
                }
            }
            _ => {
                // Two CTEs joined together (`ca INNER/LEFT JOIN cb`).
                let wa = self.rng.chance(55).then(|| self.pure_side_cond(&BARE_COLS));
                let wb = self.rng.chance(55).then(|| self.pure_side_cond(&BARE_COLS));
                let is_left = self.rng.chance(45);
                let (sql_join, model_join) = if is_left {
                    ("left join", "left")
                } else {
                    ("inner join", "inner")
                };
                let order = vec![
                    ("c0".to_string(), true),
                    ("c1".to_string(), true),
                    ("c2".to_string(), true),
                ];
                let limit = self.rng.chance(40).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
                let rng = &mut *self.rng;
                let mut def_a = String::from("select k, x from a");
                if let Some(w) = &wa {
                    write!(def_a, " where {}", w.sql(rng)).unwrap();
                }
                let mut def_b = String::from("select k, x from b");
                if let Some(w) = &wb {
                    write!(def_b, " where {}", w.sql(rng)).unwrap();
                }
                let mut body_sql =
                    format!("select ca.k as c0, cb.k as c1, ca.x as c2 from ca {sql_join} cb on ca.k = cb.k");
                push_order_limit(&mut body_sql, rng, &order, limit, None);
                let sql = format!("with ca as ({def_a}), cb as ({def_b}) {body_sql}");
                let ma = format!(
                    "(from a (scan 0 (proj (k (col k)) (x (col x))) {} (order) (limit) (offset)))",
                    where_model(&wa)
                );
                let mb = format!(
                    "(from b (scan 0 (proj (k (col k)) (x (col x))) {} (order) (limit) (offset)))",
                    where_model(&wb)
                );
                let join_model = format!(
                    "(join {model_join} ca cb (keys (k k)) (res) (scan 0 (proj (c0 (col ca.k)) (c1 (col cb.k)) (c2 (col ca.x))) (where) {} {} (offset)))",
                    order_model(&order),
                    limit_model(limit)
                );
                Query {
                    sql,
                    model: format!("(cte ca {ma} (cte cb {mb} {join_model}))"),
                    compare: Compare::Exact,
                }
            }
        }
    }

    /// Generate a random `WHERE col [NOT] IN (SELECT ...)` query against `b`, exercising
    /// empty subqueries, NULL/MISSING 3-valued logic, Int/Float/String matching, and LIMIT 0.
    fn in_subquery_query(&mut self, negated: bool) -> Query {
        const BARE_COLS: [&str; 5] = ["k", "x", "y", "s", "b"];
        let outer_col = self.rng.pick(&BARE_COLS);
        let sub_col = if self.rng.chance(70) {
            outer_col
        } else {
            self.rng.pick(&BARE_COLS)
        };
        let sub_distinct = self.rng.chance(30);
        // Deliberately include always-false filters (`k = -999`) to fuzz empty-subquery 3VL
        // (`NULL NOT IN () = TRUE`, `NULL IN () = FALSE`).
        let sub_where: Option<C> = match self.rng.below(4) {
            0 => None,
            1 => Some(C::Cmp("=", E::Col("k"), E::Lit(V::Int(-999)))),
            2 => {
                // Filter out both NULL and MISSING on `sub_col` so NOT IN exercises the
                // non-null subquery path as well as the null/missing subquery path.
                Some(C::And(
                    Box::new(C::IsNull(E::Col(sub_col), true)),
                    Box::new(C::IsMissing(E::Col(sub_col), true)),
                ))
            }
            _ => Some(self.pure_side_cond(&BARE_COLS)),
        };
        let extra_where: Option<C> = self.rng.chance(45).then(|| self.pure_side_cond(&BARE_COLS));
        let is_agg = self.rng.chance(35);
        let op = if negated { "not in" } else { "in" };
        let neg01 = u8::from(negated);

        let rng = &mut *self.rng;
        let mut sub_sql = format!(
            "select {}{sub_col} as v from b",
            if sub_distinct { "distinct " } else { "" }
        );
        if let Some(w) = &sub_where {
            write!(sub_sql, " where {}", w.sql(rng)).unwrap();
        }
        let sub_model = format!(
            "(from b (scan {} (proj (v (col {sub_col}))) {} (order) (limit) (offset)))",
            u8::from(sub_distinct),
            where_model(&sub_where)
        );

        let where_sql = match &extra_where {
            Some(w) => format!("{outer_col} {op} ({sub_sql}) and ({})", w.sql(rng)),
            None => format!("{outer_col} {op} ({sub_sql})"),
        };

        if !is_agg {
            let order = if self.rng.chance(55) {
                vec![("c0".to_string(), self.rng.chance(50))]
            } else {
                Vec::new()
            };
            let limit = self.rng.chance(45).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
            let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2]));
            let rng = &mut *self.rng;
            let mut sql = format!("select k as c0, x as c1, s as c2 from a where {where_sql}");
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let body_model = format!(
                "(scan 0 (proj (c0 (col k)) (c1 (col x)) (c2 (col s))) {} {} {} {})",
                where_model(&extra_where),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            Query {
                sql,
                model: format!("(in-sub {neg01} a {outer_col} {sub_model} {body_model})"),
                compare: Compare::Exact,
            }
        } else {
            let order = vec![("k".to_string(), true)];
            let limit = self.rng.chance(40).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
            let rng = &mut *self.rng;
            let mut sql =
                format!("select k, count(*) as cnt, count(distinct x) as dc from a where {where_sql} group by k");
            push_order_limit(&mut sql, rng, &order, limit, None);
            let body_model = format!(
                "(agg (keys k) (aggs (cnt countstar) (dc countdistinct (col x))) {} {} {} (offset))",
                where_model(&extra_where),
                order_model(&order),
                limit_model(limit)
            );
            Query {
                sql,
                model: format!("(in-sub {neg01} a {outer_col} {sub_model} {body_model})"),
                compare: Compare::Exact,
            }
        }
    }

    /// Generate a scalar subquery `(SELECT …)` over `b`, used as a value in the WHERE or the
    /// SELECT list of a query over `a`. `b` has `a`'s column names, so an unqualified column in
    /// the subquery must name `b`'s column and never the outer row's (finding #21). The subquery
    /// has one row (an ungrouped aggregate, or `LIMIT 1`), none (an always-false filter), or
    /// possibly several (an error). In the model the value is the outer rows' field `__sq`.
    fn scalar_subquery_query(&mut self) -> Query {
        const BARE_COLS: [&str; 5] = ["k", "x", "y", "s", "b"];
        let sub_col = self.rng.pick(&BARE_COLS);
        let sub_where: Option<C> = match self.rng.below(4) {
            0 => None,
            1 => Some(C::Cmp("=", E::Col("k"), E::Lit(V::Int(-999)))),
            _ => Some(self.pure_side_cond(&BARE_COLS)),
        };
        let shape = self.rng.below(3);
        let aggregate = self.rng.pick(&["max", "min", "count"]);
        let in_where = self.rng.chance(65);
        let outer_col = self.rng.pick(&BARE_COLS);
        let (rel, _) = self.rng.pick(&RELS);
        let extra_where: Option<C> = self.rng.chance(45).then(|| self.pure_side_cond(&BARE_COLS));
        let order = if self.rng.chance(55) {
            vec![("c0".to_string(), self.rng.chance(50))]
        } else {
            Vec::new()
        };
        let limit = self.rng.chance(40).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
        let offset = self.rng.chance(25).then(|| self.rng.pick(&[0usize, 1, 2]));

        let rng = &mut *self.rng;
        let (mut sub_sql, sub_body) = match shape {
            0 => (
                format!("select {aggregate}({sub_col}) as v from b"),
                format!("(agg (keys) (aggs (v {aggregate} (col {sub_col}))) {{where}} (order) (limit) (offset))"),
            ),
            _ => (
                format!("select {sub_col} as v from b"),
                format!("(scan 0 (proj (v (col {sub_col}))) {{where}} (order) {{limit}} (offset))"),
            ),
        };
        if let Some(w) = &sub_where {
            write!(sub_sql, " where {}", w.sql(rng)).unwrap();
        }
        if shape == 1 {
            sub_sql.push_str(" limit 1");
        }
        let sub_model = format!(
            "(from b {})",
            sub_body
                .replace("{where}", &where_model(&sub_where))
                .replace("{limit}", &limit_model((shape == 1).then_some(1)))
        );

        let (projection_sql, projection_model, where_sql, where_model_text) = if in_where {
            let scalar_sql = format!("{outer_col} {rel} ({sub_sql})");
            let scalar_model = format!("(cmp {} (col {outer_col}) (col __sq))", rel_model(rel));
            let (sql, model) = match &extra_where {
                Some(w) => (
                    format!(" where {scalar_sql} and ({})", w.sql(rng)),
                    format!("(where (and {scalar_model} {}))", w.model()),
                ),
                None => (format!(" where {scalar_sql}"), format!("(where {scalar_model})")),
            };
            (
                "k as c0, x as c1".to_string(),
                "(c0 (col k)) (c1 (col x))".to_string(),
                sql,
                model,
            )
        } else {
            let sql = match &extra_where {
                Some(w) => format!(" where {}", w.sql(rng)),
                None => String::new(),
            };
            (
                format!("k as c0, ({sub_sql}) as c1"),
                "(c0 (col k)) (c1 (col __sq))".to_string(),
                sql,
                where_model(&extra_where),
            )
        };
        let mut sql = format!("select {projection_sql} from a{where_sql}");
        push_order_limit(&mut sql, rng, &order, limit, offset);
        let body_model = format!(
            "(scan 0 (proj {projection_model}) {where_model_text} {} {} {})",
            order_model(&order),
            limit_model(limit),
            offset_model(offset)
        );
        Query {
            sql,
            model: format!("(scalar-sub a {sub_model} {body_model})"),
            compare: Compare::Exact,
        }
    }

    /// Generate a random `WHERE [NOT] EXISTS (SELECT ...)` query against `b`.
    fn exists_subquery_query(&mut self, negated: bool) -> Query {
        const BARE_COLS: [&str; 5] = ["k", "x", "y", "s", "b"];
        let sub_where: Option<C> = match self.rng.below(3) {
            0 => None,
            1 => Some(C::Cmp("=", E::Col("k"), E::Lit(V::Int(-999)))),
            _ => Some(self.pure_side_cond(&BARE_COLS)),
        };
        let extra_where: Option<C> = self.rng.chance(50).then(|| self.cond(1));
        let order = if self.rng.chance(55) {
            vec![("c0".to_string(), self.rng.chance(50))]
        } else {
            Vec::new()
        };
        let limit = self.rng.chance(45).then(|| self.rng.pick(&[0usize, 1, 3, 10]));
        let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2]));
        let rng = &mut *self.rng;
        let mut sub_sql = String::from("select k from b");
        if let Some(w) = &sub_where {
            write!(sub_sql, " where {}", w.sql(rng)).unwrap();
        }
        let exists_sql = if negated {
            format!("not exists ({sub_sql})")
        } else {
            format!("exists ({sub_sql})")
        };
        let where_sql = match &extra_where {
            Some(w) => format!("{exists_sql} and ({})", w.sql(rng)),
            None => exists_sql,
        };
        let mut sql = format!("select k as c0, x as c1 from a where {where_sql}");
        push_order_limit(&mut sql, rng, &order, limit, offset);
        let sub_model = format!(
            "(from b (scan 0 (proj (k (col k))) {} (order) (limit) (offset)))",
            where_model(&sub_where)
        );
        let body_model = format!(
            "(scan 0 (proj (c0 (col k)) (c1 (col x))) {} {} {} {})",
            where_model(&extra_where),
            order_model(&order),
            limit_model(limit),
            offset_model(offset)
        );
        Query {
            sql,
            model: format!("(exists-sub {} a {sub_model} {body_model})", u8::from(negated)),
            compare: Compare::Exact,
        }
    }

    /// Generate a 3-table left-deep chained join `((a <kind1> b) <kind2> c)` mixing
    /// `INNER`/`LEFT`/`RIGHT`, colliding field names (`k`, `x`, `y`, `s`, `b`) across all 3
    /// tables, optional residuals on both stages, post-join `WHERE`, and either `scan` or
    /// `GROUP BY` (exercising `ColumnScope` and `chainedHashJoin_eq_chainedJoinSpec`).
    fn join3_query(&mut self, kind1: &'static str, kind2: &'static str) -> Query {
        const THIRD_COLS: [&str; 5] = ["c.k", "c.x", "c.y", "c.s", "c.b"];
        const ALL3_COLS: [&str; 15] = [
            "a.k", "a.x", "a.y", "a.s", "a.b", "b.k", "b.x", "b.y", "b.s", "b.b", "c.k", "c.x", "c.y", "c.s", "c.b",
        ];
        let sql_kind = |k: &str| match k {
            "inner" => "inner join",
            "left" => "left join",
            "right" => "right join",
            "full" => "full outer join",
            _ => unreachable!(),
        };
        let keys1: Vec<(&'static str, &'static str)> = if self.rng.chance(70) {
            vec![("k", "k")]
        } else {
            vec![("k", "k"), ("b", "b")]
        };
        let left2_prefix = if self.rng.chance(55) { "a" } else { "b" };
        let keys2: Vec<(&'static str, &'static str)> = if self.rng.chance(75) {
            vec![(if left2_prefix == "a" { "a.k" } else { "b.k" }, "k")]
        } else {
            vec![
                (if left2_prefix == "a" { "a.k" } else { "b.k" }, "k"),
                (if left2_prefix == "a" { "a.b" } else { "b.b" }, "b"),
            ]
        };
        let res1: Option<C> = self.rng.chance(35).then(|| {
            let rel = self.rng.pick(&["=", "!=", "<", "<=", ">", ">="]);
            C::Cmp(
                rel,
                E::Col(self.rng.pick(&LEFT_COLS)),
                E::Col(self.rng.pick(&RIGHT_COLS)),
            )
        });
        let res2: Option<C> = self.rng.chance(35).then(|| {
            let rel = self.rng.pick(&["=", "!=", "<", "<=", ">", ">="]);
            C::Cmp(
                rel,
                E::Col(self.rng.pick(&BOTH_COLS)),
                E::Col(self.rng.pick(&THIRD_COLS)),
            )
        });
        let post_where: Option<C> = match self.rng.below(6) {
            0 => None,
            1 => Some(self.pure_side_cond(&LEFT_COLS)),
            2 => Some(self.pure_side_cond(&RIGHT_COLS)),
            3 => Some(self.pure_side_cond(&THIRD_COLS)),
            4 => Some(C::And(
                Box::new(self.pure_side_cond(&LEFT_COLS)),
                Box::new(self.pure_side_cond(&THIRD_COLS)),
            )),
            _ => Some(self.scoped_cond(&ALL3_COLS, 1)),
        };

        let is_agg = self.rng.chance(40);
        let rng = &mut *self.rng;
        let mut on1_parts = equi_on_sql_parts(
            keys1.iter().map(|(l, r)| (format!("a.{l}"), format!("b.{r}"))),
            res1.is_some(),
        );
        if let Some(r1) = &res1 {
            on1_parts.push(format!("({})", r1.sql(rng)));
        }
        let mut on2_parts = equi_on_sql_parts(
            keys2.iter().map(|(l, r)| (l.to_string(), format!("c.{r}"))),
            res2.is_some(),
        );
        if let Some(r2) = &res2 {
            on2_parts.push(format!("({})", r2.sql(rng)));
        }
        let keys1_model = keys1
            .iter()
            .map(|(l, r)| format!("({l} {r})"))
            .collect::<Vec<_>>()
            .join(" ");
        let keys2_model = keys2
            .iter()
            .map(|(l, r)| format!("({l} {r})"))
            .collect::<Vec<_>>()
            .join(" ");
        let res1_model = match &res1 {
            Some(c) => format!("(res {})", c.model()),
            None => "(res)".into(),
        };
        let res2_model = match &res2 {
            Some(c) => format!("(res {})", c.model()),
            None => "(res)".into(),
        };
        let from_sql = format!(
            "from a {} b on {} {} c on {}",
            sql_kind(kind1),
            on1_parts.join(" and "),
            sql_kind(kind2),
            on2_parts.join(" and "),
        );

        if !is_agg {
            let distinct = self.rng.chance(25);
            let mut proj: Vec<(String, E)> = vec![
                ("c0".into(), E::Col("a.k")),
                ("c1".into(), E::Col("b.k")),
                ("c2".into(), E::Col("c.k")),
            ];
            if self.rng.chance(70) {
                proj.push(("c3".into(), self.scoped_expr(&ALL3_COLS, 1)));
            }
            let order: Vec<(String, bool)> = if self.rng.chance(55) {
                let n = 1 + self.rng.below(proj.len());
                proj.iter()
                    .take(n)
                    .map(|(c, _)| (c.clone(), self.rng.chance(50)))
                    .collect()
            } else {
                Vec::new()
            };
            let limit = self.rng.chance(45).then(|| self.rng.pick(&[0usize, 1, 2, 4, 10]));
            let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2, 5]));
            let rng = &mut *self.rng;
            let items: Vec<String> = proj.iter().map(|(n, e)| format!("{} as {n}", e.sql(rng))).collect();
            let mut sql = format!(
                "select {}{} {from_sql}",
                if distinct { "distinct " } else { "" },
                items.join(", ")
            );
            if let Some(w) = &post_where {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let proj_model: Vec<String> = proj.iter().map(|(n, e)| format!("({n} {})", e.model())).collect();
            let body_model = format!(
                "(scan {} (proj {}) {} {} {} {})",
                u8::from(distinct),
                proj_model.join(" "),
                where_model(&post_where),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            let model = format!(
                "(join3 {kind1} a b (keys {keys1_model}) {res1_model} {kind2} c (keys {keys2_model}) {res2_model} {body_model})"
            );
            Query {
                sql,
                model,
                compare: Compare::Exact,
            }
        } else {
            let group_keys: Vec<(&'static str, &'static str)> = match self.rng.below(3) {
                0 => vec![("a.k", "k"), ("c.b", "b")],
                1 => vec![("b.k", "k"), ("c.s", "s")],
                _ => vec![("c.k", "k"), ("a.b", "b")],
            };
            let aggs: Vec<(String, Agg)> = (0..1 + self.rng.below(2))
                .map(|i| {
                    let func = self.rng.pick(&AGG_FUNCS);
                    let arg = (func != "countstar").then(|| E::Col(self.rng.pick(&ALL3_COLS)));
                    (format!("a{i}"), Agg { func, arg })
                })
                .collect();
            let mut out_cols: Vec<String> = aggs.iter().map(|(n, _)| n.clone()).collect();
            out_cols.extend(group_keys.iter().map(|(_, alias)| (*alias).to_string()));
            let (order, limit, offset, compare) = if self.rng.chance(60) {
                let n = 1 + self.rng.below(out_cols.len());
                let order: Vec<_> = out_cols
                    .iter()
                    .take(n)
                    .map(|c| (c.clone(), self.rng.chance(50)))
                    .collect();
                let limit = self.rng.chance(50).then(|| self.rng.pick(&[0usize, 1, 2, 4, 20]));
                let offset = self.rng.chance(30).then(|| self.rng.pick(&[0usize, 1, 2]));
                (order, limit, offset, Compare::Exact)
            } else {
                (Vec::new(), None, None, Compare::Multiset)
            };
            let rng = &mut *self.rng;
            let mut items: Vec<String> = group_keys.iter().map(|(k, _)| (*k).to_string()).collect();
            for (name, agg) in &aggs {
                items.push(format!("{} as {name}", agg_sql(agg, rng)));
            }
            let mut sql = format!("select {} {from_sql}", items.join(", "));
            if let Some(w) = &post_where {
                write!(sql, " where {}", w.sql(rng)).unwrap();
            }
            let gb_keys: Vec<&str> = group_keys.iter().map(|(k, _)| *k).collect();
            write!(sql, " group by {}", gb_keys.join(", ")).unwrap();
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let aggs_model: Vec<String> = aggs
                .iter()
                .map(|(name, agg)| match &agg.arg {
                    None => format!("({name} countstar)"),
                    Some(e) => format!("({name} {} {})", agg.func, e.model()),
                })
                .collect();
            let body_model = format!(
                "(agg (keys {}) (aggs {}) {} {} {} {})",
                gb_keys.join(" "),
                aggs_model.join(" "),
                where_model(&post_where),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            let model = format!(
                "(join3 {kind1} a b (keys {keys1_model}) {res1_model} {kind2} c (keys {keys2_model}) {res2_model} {body_model})"
            );
            Query { sql, model, compare }
        }
    }
}

fn run_logq_multi(dir: &Path, sql: &str, pipeline: &str) -> Result<Vec<Json>, String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.args(["query", "--output", "json"]);
    let full_a = dir.join("a.jsonl");
    let full_b = dir.join("b.jsonl");
    let full_c = dir.join("c.jsonl");
    let pipeline = spill_base(&mut command, sql, pipeline);
    // `-left`: every INNER/LEFT hash join builds its table on its left input whatever the sizes
    // of the tables (`src/execution/join_build.rs`), and the workers emit it in morsels of one to
    // three candidate pairs; without it the sizes decide and a small join is one morsel.
    command
        .env_remove("LOGQ_JOIN_BUILD")
        .env_remove("LOGQ_JOIN_MORSEL_PAIRS");
    let pipeline = match pipeline.strip_suffix("-left") {
        Some(base) => {
            command
                .env("LOGQ_JOIN_BUILD", "left")
                .env("LOGQ_JOIN_MORSEL_PAIRS", (1 + sql.len() % 3).to_string());
            base
        }
        None => pipeline,
    };
    match pipeline {
        "row" => {
            command.args(["--threads", "1", "--table", "a:jsonl=stdin", "--table"]);
            command.arg(format!("b:jsonl={}", full_b.display()));
            command.arg("--table");
            command.arg(format!("c:jsonl={}", full_c.display()));
            command.stdin(Stdio::from(std::fs::File::open(&full_a).unwrap()));
        }
        "batch" => {
            command.args(["--threads", "1", "--table"]);
            command.arg(format!("a:jsonl={}", full_a.display()));
            command.arg("--table");
            command.arg(format!("b:jsonl={}", full_b.display()));
            command.arg("--table");
            command.arg(format!("c:jsonl={}", full_c.display()));
            command.stdin(Stdio::null());
        }
        "parallel" => {
            let shards_a: Vec<String> = (0..3)
                .map(|i| dir.join(format!("a-part-{i}.jsonl")).display().to_string())
                .collect();
            let shards_b: Vec<String> = (0..3)
                .map(|i| dir.join(format!("b-part-{i}.jsonl")).display().to_string())
                .collect();
            let shards_c: Vec<String> = (0..3)
                .map(|i| dir.join(format!("c-part-{i}.jsonl")).display().to_string())
                .collect();
            command.args(["--threads", "4", "--table"]);
            command.arg(format!("a:jsonl={}", shards_a.join(",")));
            command.arg("--table");
            command.arg(format!("b:jsonl={}", shards_b.join(",")));
            command.arg("--table");
            command.arg(format!("c:jsonl={}", shards_c.join(",")));
            command.stdin(Stdio::null());
        }
        other => panic!("unknown multi-table pipeline {other}"),
    }
    command.arg(sql);
    let output = command.output().unwrap();
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    match serde_json::from_slice::<Json>(&output.stdout) {
        Ok(Json::Array(rows)) => Ok(rows),
        other => Err(format!("unparseable output {other:?}")),
    }
}

fn multi_table_scenario(model: &Path, seed: u64) -> Vec<String> {
    let mut rng = Rng(seed ^ 0xA5A5_5A5A_1234_5678);
    let dir = tempfile::Builder::new().prefix("logq-diff-multi-").tempdir().unwrap();
    let gen_table = |rng: &mut Rng, max_rows: usize| -> Vec<Vec<(&'static str, V)>> {
        let count = rng.below(max_rows);
        let mut table = Vec::with_capacity(count);
        let mut generator = Gen { rng };
        for _ in 0..count {
            let mut row = Vec::new();
            for field in ["k", "x", "y", "s", "b"] {
                let v = generator.value(field);
                if v != V::Missing {
                    row.push((field, v));
                }
            }
            table.push(row);
        }
        table
    };
    let table_a = gen_table(&mut rng, 28);
    let table_b = gen_table(&mut rng, 22);
    let table_c = gen_table(&mut rng, 18);

    let write_sharded = |prefix: &str, table: &[Vec<(&str, V)>], rng: &mut Rng| -> (usize, usize) {
        let rows = table.len();
        let cut1 = rng.below(rows + 1);
        let cut2 = cut1 + rng.below(rows - cut1 + 1);
        let mut full = String::new();
        for (i, range) in [0..cut1, cut1..cut2, cut2..rows].into_iter().enumerate() {
            let mut shard = String::new();
            for row in &table[range] {
                let fields: Vec<_> = row.iter().map(|(k, v)| format!("\"{k}\": {}", v.json())).collect();
                writeln!(shard, "{{{}}}", fields.join(", ")).unwrap();
            }
            full.push_str(&shard);
            std::fs::write(dir.path().join(format!("{prefix}-part-{i}.jsonl")), shard).unwrap();
        }
        std::fs::write(dir.path().join(format!("{prefix}.jsonl")), &full).unwrap();
        (cut1, cut2)
    };
    let _ = write_sharded("a", &table_a, &mut rng);
    let _ = write_sharded("b", &table_b, &mut rng);
    let _ = write_sharded("c", &table_c, &mut rng);

    let generated: Vec<Query> = {
        let mut generator = Gen { rng: &mut rng };
        let mut qs = Vec::with_capacity(31);
        for kind in ["inner", "inner", "left", "left", "right", "right", "full", "full"] {
            qs.push(generator.join_query(kind));
        }
        qs.push(generator.right_join_bare_query());
        qs.push(generator.right_join_bare_query());
        for (k1, k2) in [
            ("inner", "inner"),
            ("inner", "left"),
            ("left", "inner"),
            ("left", "left"),
            ("right", "inner"),
            ("left", "right"),
            ("full", "left"),
            ("left", "full"),
            ("full", "full"),
        ] {
            qs.push(generator.join3_query(k1, k2));
        }
        for op in [
            "union-all",
            "union",
            "intersect",
            "intersect-all",
            "except",
            "except-all",
        ] {
            qs.push(generator.setop_query(op));
        }
        qs.push(generator.cte_query());
        qs.push(generator.in_subquery_query(false));
        qs.push(generator.in_subquery_query(true));
        let neg_exists = generator.rng.chance(50);
        qs.push(generator.exists_subquery_query(neg_exists));
        qs.push(generator.scalar_subquery_query());
        qs.push(generator.scalar_subquery_query());
        qs
    };

    let mut case = String::new();
    writeln!(case, "(table a)").unwrap();
    for row in &table_a {
        let fields: Vec<_> = row.iter().map(|(k, v)| format!("({k} {})", v.model())).collect();
        writeln!(case, "(row {})", fields.join(" ")).unwrap();
    }
    writeln!(case, "(table b)").unwrap();
    for row in &table_b {
        let fields: Vec<_> = row.iter().map(|(k, v)| format!("({k} {})", v.model())).collect();
        writeln!(case, "(row {})", fields.join(" ")).unwrap();
    }
    writeln!(case, "(table c)").unwrap();
    for row in &table_c {
        let fields: Vec<_> = row.iter().map(|(k, v)| format!("({k} {})", v.model())).collect();
        writeln!(case, "(row {})", fields.join(" ")).unwrap();
    }
    for q in &generated {
        writeln!(case, "(query {})", q.model).unwrap();
    }
    let case_path = dir.path().join("case.txt");
    std::fs::write(&case_path, case.as_bytes()).unwrap();
    let output = Command::new(model).arg(&case_path).output().unwrap();
    assert!(
        output.status.success(),
        "model failed on multi-table seed {seed}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let answers = parse_answers(&String::from_utf8(output.stdout).unwrap());
    assert_eq!(answers.len(), generated.len(), "model answered every multi-table query");

    let mut failures = Vec::new();
    for (q, answer) in generated.iter().zip(&answers) {
        let mut pipelines = vec!["row", "batch", "parallel"];
        if is_full_sort(&q.sql) {
            pipelines.extend(["row-spill", "batch-spill", "parallel-spill"]);
        }
        if is_exact_hash_spill_query(&q.sql) {
            pipelines.extend(["batch-hspill", "parallel-hspill"]);
        }
        // `Join.bucketJoin_eq_joinSpec`: the build side of INNER/LEFT/RIGHT hash joins is not observable.
        if q.sql.contains(" inner join ") || q.sql.contains(" left join ") || q.sql.contains(" right join ") {
            pipelines.extend(["batch-left", "parallel-left"]);
        }
        // `Join.graceHashJoin_eq_joinSpec` & `SetOp.partitioned{Intersect,Except}_eq_*`:
        // force Grace Hash Join and partitioned SetOp spill on every join/intersect/except query.
        if q.sql.contains(" join ") || q.sql.contains(" intersect") || q.sql.contains(" except") {
            pipelines.extend(["batch-jspill", "parallel-jspill"]);
        }
        for pipeline in pipelines {
            let actual = run_logq_multi(dir.path(), &q.sql, pipeline);
            let agree = match (answer, &actual) {
                (Answer::Error(kind), Err(stderr)) => error_kind(stderr) == Some(kind.as_str()),
                (Answer::Rows(columns, rows), Ok(json)) => match q.compare {
                    Compare::Exact => {
                        rows.len() == json.len() && rows.iter().zip(json).all(|(m, j)| same_row(m, columns, j))
                    }
                    Compare::Multiset => same_multiset(rows, columns, json),
                },
                _ => false,
            };
            if !agree {
                let kept = dir.path().to_path_buf();
                let rust = match &actual {
                    Ok(rows) => format!("{rows:?}"),
                    Err(stderr) => format!(
                        "error ({}) {:?}",
                        error_kind(stderr).unwrap_or("no model kind"),
                        stderr.lines().next().unwrap_or_default()
                    ),
                };
                failures.push(format!(
                    "multi-table diverge: seed {seed}, pipeline {pipeline}\n  sql:   {}\n  model: {}\n  lean:  {}\n  rust:  {rust}\n  dir:   {}",
                    q.sql,
                    q.model,
                    answer.describe(),
                    kept.display()
                ));
            }
        }
    }
    if !failures.is_empty() {
        let _ = dir.keep();
    }
    failures
}

#[test]
fn logq_agrees_with_the_lean_model_on_joins_and_set_operations() {
    let Some(model) = model_path() else { return };
    let scenarios: u64 = std::env::var("LOGQ_DIFF_SCENARIOS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(48);
    let first: u64 = std::env::var("LOGQ_DIFF_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get()).min(8) as u64;
    let failures: Vec<String> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|w| {
                let model = &model;
                scope.spawn(move || {
                    let mut failures = Vec::new();
                    let mut seed = first + w;
                    while seed < first + scenarios {
                        failures.extend(multi_table_scenario(model, seed));
                        seed += workers;
                    }
                    failures
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let join_spill_runs = JOIN_SPILL_RUNS.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!(
        "lean multi-table differential: {scenarios} table triples, {} join/join3/setop/CTE/subquery queries, \
         {join_spill_runs} forced-jspill runs (Grace Hash Join + SetOp spill), {} divergences",
        scenarios * 31,
        failures.len()
    );
    assert!(
        scenarios < 48 || join_spill_runs > 0,
        "no generated multi-table query ran forced Grace Hash Join / SetOp spill"
    );
    assert!(
        failures.is_empty(),
        "{} multi-table divergences from the Lean model; first ones:\n{}",
        failures.len(),
        failures.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
    );
}

/// Run a `SELECT *` query returning raw stdout bytes (so clean-line zero-DOM vs fallback DOM
/// serialization can be compared byte-for-byte across `row`, `batch`, and `parallel`).
fn run_logq_star_raw(dir: &Path, sql: &str, pipeline: &str, output_fmt: &str) -> Result<Vec<u8>, String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.args(["query", "--output", output_fmt]);
    let full = dir.join("table.jsonl");
    let pipeline = spill_base(&mut command, sql, pipeline);
    match pipeline {
        "row" => {
            command.args(["--threads", "1", "--table", "it:jsonl=stdin"]);
            command.stdin(Stdio::from(std::fs::File::open(&full).unwrap()));
        }
        "batch" => {
            command.args(["--threads", "1", "--table"]);
            command.arg(format!("it:jsonl={}", full.display()));
            command.stdin(Stdio::null());
        }
        "parallel" => {
            let shards: Vec<String> = (0..3)
                .map(|i| dir.join(format!("part-{i}.jsonl")).display().to_string())
                .collect();
            command.args(["--threads", "4", "--table"]);
            command.arg(format!("it:jsonl={}", shards.join(",")));
            command.stdin(Stdio::null());
        }
        other => panic!("unknown star pipeline {other}"),
    }
    command.arg(sql);
    let output = command.output().unwrap();
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    Ok(output.stdout)
}

/// Render a JSON value using canonical `serde_json` formatting so clean lines exercise the
/// zero-DOM `canonical_json_bytes` fast path in `src/execution/star_scan.rs`.
fn canonical_json_value(v: &V) -> String {
    match v {
        V::Int(i) => i.to_string(),
        V::Float(f) => serde_json::to_string(f).unwrap(),
        V::Bool(b) => b.to_string(),
        V::Str(s) => serde_json::to_string(s).unwrap(),
        V::Null => "null".into(),
        V::Missing => unreachable!("MISSING is an absent field"),
    }
}

/// Build one JSONL line (either clean canonical or deliberately dirty non-canonical) AND the
/// exact decoded `Row` fields for the Lean model.
fn generate_star_line(rng: &mut Rng) -> (String, Vec<(&'static str, V)>) {
    let mut generator = Gen { rng };
    let mut row: Vec<(&'static str, V)> = Vec::new();
    for field in ["k", "x", "y", "s", "b"] {
        let v = generator.value(field);
        if v != V::Missing {
            row.push((field, v));
        }
    }
    let dirty_kind = rng.below(10);
    // 50% clean canonical JSON (zero spaces, canonical escapes/floats) -> zero-DOM fast path!
    if dirty_kind < 5 {
        let mut fields: Vec<String> = row
            .iter()
            .map(|(k, v)| format!("\"{k}\":{}", canonical_json_value(v)))
            .collect();
        if rng.chance(30) {
            fields.push("\"meta\":{\"a\":1,\"b\":\"ok\"}".to_string());
        }
        return (format!("{{{}}}\n", fields.join(",")), row);
    }
    // 50% dirty non-canonical JSON variants -> must fall back cleanly & match row oracle byte-for-byte!
    match dirty_kind {
        5 => {
            // Extra interior & exterior whitespace.
            let fields: Vec<String> = row
                .iter()
                .map(|(k, v)| format!(" \"{k}\" : {} ", canonical_json_value(v)))
                .collect();
            (format!("  {{ {} }}  \n", fields.join(" , ")), row)
        }
        6 => {
            // Duplicate key (last wins in RecordDecoder; model receives the final value).
            let mut fields: Vec<String> = Vec::new();
            if let Some((first_k, _)) = row.first() {
                fields.push(format!("\"{first_k}\":999999"));
            }
            for (k, v) in &row {
                fields.push(format!("\"{k}\":{}", canonical_json_value(v)));
            }
            (format!("{{{}}}\n", fields.join(",")), row)
        }
        7 => {
            // Non-canonical string escapes (`\u0061` for `a`, `\/` for `/`).
            let mut fields: Vec<String> = Vec::new();
            for (k, v) in &row {
                if *k == "s" {
                    if let V::Str(s) = v {
                        let escaped = canonical_json_value(v).replace('a', "\\u0061").replace('/', "\\/");
                        fields.push(format!("\"s\":{escaped}"));
                        let _ = s;
                        continue;
                    }
                }
                fields.push(format!("\"{k}\":{}", canonical_json_value(v)));
            }
            (format!("{{{}}}\n", fields.join(",")), row)
        }
        8 => {
            // Non-canonical numeric spellings (`-0` -> `-0.0`, `1e2` -> `100.0`, `1.00` -> `1.0`).
            let (raw_num, model_val) = match rng.below(3) {
                0 => ("-0", V::Float(-0.0)),
                1 => ("1e2", V::Float(100.0)),
                _ => ("1.00", V::Float(1.0)),
            };
            row.retain(|(k, _)| *k != "y");
            row.push(("y", model_val));
            let mut fields: Vec<String> = Vec::new();
            for (k, v) in &row {
                if *k == "y" {
                    fields.push(format!("\"y\":{raw_num}"));
                } else {
                    fields.push(format!("\"{k}\":{}", canonical_json_value(v)));
                }
            }
            (format!("{{{}}}\n", fields.join(",")), row)
        }
        _ => {
            // Nested object with duplicate inner key (canonical_json_bytes must reject & fall back).
            let mut fields: Vec<String> = row
                .iter()
                .map(|(k, v)| format!("\"{k}\":{}", canonical_json_value(v)))
                .collect();
            fields.push("\"meta\":{\"a\":1,\"a\":2}".to_string());
            (format!("{{{}}}\n", fields.join(",")), row)
        }
    }
}

fn star_scenario(model: &Path, seed: u64) -> Vec<String> {
    let mut rng = Rng(seed ^ 0x57A4_57A4_9E37_79B9);
    let dir = tempfile::Builder::new().prefix("logq-diff-star-").tempdir().unwrap();
    let rows = rng.below(36);
    let mut lines: Vec<String> = Vec::with_capacity(rows);
    let mut table: Vec<Vec<(&'static str, V)>> = Vec::with_capacity(rows);
    for _ in 0..rows {
        let (line, row) = generate_star_line(&mut rng);
        lines.push(line);
        table.push(row);
    }
    let cut1 = rng.below(rows + 1);
    let cut2 = cut1 + rng.below(rows - cut1 + 1);
    let mut full = String::new();
    for (i, range) in [0..cut1, cut1..cut2, cut2..rows].into_iter().enumerate() {
        let mut shard = String::new();
        for line in &lines[range] {
            shard.push_str(line);
        }
        full.push_str(&shard);
        std::fs::write(dir.path().join(format!("part-{i}.jsonl")), shard).unwrap();
    }
    std::fs::write(dir.path().join("table.jsonl"), &full).unwrap();

    let generated: Vec<Query> = {
        let mut generator = Gen { rng: &mut rng };
        let mut qs = Vec::with_capacity(10);
        for i in 0..10 {
            let filter = if i == 0 {
                None
            } else {
                generator.rng.chance(80).then(|| generator.cond(1))
            };
            let order: Vec<(String, OrderDir)> = if i % 2 == 1 {
                let n = 1 + generator.rng.below(3);
                ["k", "x", "s"]
                    .iter()
                    .take(n)
                    .map(|c| ((*c).to_string(), random_order_dir(generator.rng)))
                    .collect()
            } else {
                Vec::new()
            };
            let limit = generator
                .rng
                .chance(55)
                .then(|| generator.rng.pick(&[0usize, 1, 3, 7, 50]));
            let offset = generator.rng.chance(35).then(|| generator.rng.pick(&[0usize, 1, 2, 5]));
            let rng = &mut *generator.rng;
            let from_clause = match rng.below(3) {
                0 => "from it",
                1 => "from it as alias_t",
                _ => "from it alias_t",
            };
            let mut sql = format!("select * {from_clause}");
            if let Some(c) = &filter {
                write!(sql, " where {}", c.sql(rng)).unwrap();
            }
            push_order_limit(&mut sql, rng, &order, limit, offset);
            let model_str = format!(
                "(star (cols k x y s b) {} {} {} {})",
                where_model(&filter),
                order_model(&order),
                limit_model(limit),
                offset_model(offset)
            );
            qs.push(Query {
                sql,
                model: model_str,
                compare: Compare::Exact,
            });
        }
        qs
    };

    let seq_answers = model_answers(model, &dir.path().join("case.txt"), &table, &generated, seed);

    let mut failures = Vec::new();
    for (q, answer) in generated.iter().zip(&seq_answers) {
        let mut pipelines = vec!["row", "batch", "parallel"];
        if is_full_sort(&q.sql) {
            pipelines.extend(["batch-spill", "parallel-spill"]);
        }
        for output_fmt in ["json", "ndjson"] {
            let mut row_bytes_ref: Option<Vec<u8>> = None;
            for &pipeline in &pipelines {
                let raw = run_logq_star_raw(dir.path(), &q.sql, pipeline, output_fmt);
                if pipeline == "row" {
                    if let Ok(bytes) = &raw {
                        row_bytes_ref = Some(bytes.clone());
                    }
                } else if let (Some(expected_bytes), Ok(actual_bytes)) = (&row_bytes_ref, &raw) {
                    if actual_bytes != expected_bytes {
                        failures.push(format!(
                            "star byte diverge ({output_fmt}): seed {seed}, pipeline {pipeline}\n  sql:   {}\n  row:   {:?}\n  pipe:  {:?}\n  dir:   {}",
                            q.sql,
                            String::from_utf8_lossy(expected_bytes),
                            String::from_utf8_lossy(actual_bytes),
                            dir.path().display()
                        ));
                    }
                }
                let parsed: Result<Vec<Json>, String> = match raw {
                    Err(e) => Err(e),
                    Ok(bytes) if output_fmt == "json" => match serde_json::from_slice::<Json>(&bytes) {
                        Ok(Json::Array(rows)) => Ok(rows),
                        other => Err(format!("unparseable json output {other:?}")),
                    },
                    Ok(bytes) => {
                        let text = String::from_utf8_lossy(&bytes);
                        let mut rows = Vec::new();
                        let mut bad = None;
                        for line in text.lines() {
                            if line.is_empty() {
                                continue;
                            }
                            match serde_json::from_str::<Json>(line) {
                                Ok(v) => rows.push(v),
                                Err(e) => {
                                    bad = Some(format!("unparseable ndjson line {line:?}: {e}"));
                                    break;
                                }
                            }
                        }
                        match bad {
                            Some(e) => Err(e),
                            None => Ok(rows),
                        }
                    }
                };
                let agree = match (answer, &parsed) {
                    (Answer::Error(kind), Err(stderr)) => error_kind(stderr) == Some(kind.as_str()),
                    (Answer::Rows(columns, rows), Ok(json)) => {
                        rows.len() == json.len() && rows.iter().zip(json).all(|(m, j)| same_star_row(m, columns, j))
                    }
                    _ => false,
                };
                if !agree {
                    failures.push(format!(
                        "star diverge ({output_fmt}): seed {seed}, pipeline {pipeline}\n  sql:   {}\n  model: {}\n  lean:  {}\n  rust:  {parsed:?}\n  dir:   {}",
                        q.sql,
                        q.model,
                        answer.describe(),
                        dir.path().display()
                    ));
                }
            }
        }
    }
    if !failures.is_empty() {
        let _ = dir.keep();
    }
    failures
}

#[test]
fn logq_agrees_with_the_lean_model_on_select_star() {
    let Some(model) = model_path() else { return };
    let scenarios: u64 = std::env::var("LOGQ_DIFF_SCENARIOS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(48);
    let first: u64 = std::env::var("LOGQ_DIFF_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get()).min(8) as u64;
    let failures: Vec<String> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|w| {
                let model = &model;
                scope.spawn(move || {
                    let mut failures = Vec::new();
                    let mut seed = first + w;
                    while seed < first + scenarios {
                        failures.extend(star_scenario(model, seed));
                        seed += workers;
                    }
                    failures
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    eprintln!(
        "lean SELECT * differential: {scenarios} mixed clean/dirty tables, {} queries (json + ndjson, byte-exact vs row oracle), {} divergences",
        scenarios * 10,
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} SELECT * divergences from the Lean model / row oracle; first ones:\n{}",
        failures.len(),
        failures.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
    );
}

/// Randomized differential parity across fixed-format (`elb`, `squid`) files, `stdin`, and
/// multi-file shards (with `--threads 1`, `--threads 4`, `--max-memory 256KiB`, `LIMIT`,
/// `OFFSET`, `COUNT(*)`, `WHERE`, `GROUP BY`, `ORDER BY ... NULLS FIRST/LAST`, and malformed rows).
#[test]
fn logq_fixed_format_parity_across_file_stdin_and_shards() {
    let scenarios: u64 = std::env::var("LOGQ_DIFF_SCENARIOS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16)
        .min(24);
    let first: u64 = std::env::var("LOGQ_DIFF_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);

    let mut failures = Vec::new();
    for offset in 0..scenarios {
        let seed = first + offset;
        let mut rng = Rng(seed ^ 0xF1ED_F04A_7711_55AA);
        let dir = tempfile::Builder::new().prefix("logq-diff-fixed-").tempdir().unwrap();
        let use_elb = rng.chance(55);
        let format = if use_elb { "elb" } else { "squid" };
        let rows = 3 + rng.below(24);
        let inject_bad = rng.chance(40);
        let bad_idx = if inject_bad { Some(rng.below(rows)) } else { None };
        let mut lines = Vec::with_capacity(rows);
        for i in 0..rows {
            if use_elb {
                let status = rng.pick(&["200", "404", "500", "503"]);
                let bytes = if bad_idx == Some(i) {
                    "NOTANINT".to_string()
                } else {
                    (rng.below(5000) as i64).to_string()
                };
                let sec = i % 59;
                lines.push(format!(
                    "2025-11-07T18:45:{sec:02}Z my-elb 10.0.0.1:1234 10.0.0.2:80 0.001 0.002 0.003 {status} 200 10 {bytes} \"GET http://example.com/{i} HTTP/1.1\" \"Agent-{status}\" - -\n"
                ));
            } else {
                let bytes = if bad_idx == Some(i) {
                    "BADBYTES".to_string()
                } else {
                    (rng.below(5000) as i64).to_string()
                };
                let code = rng.pick(&["TCP_MISS/200", "TCP_HIT/200", "TCP_DENIED/403"]);
                let method = rng.pick(&["GET", "POST", "HEAD"]);
                lines.push(format!(
                    "170000000{i}.000 12 10.0.0.1 {code} {bytes} {method} http://example.com/{i} - DIRECT/10.0.0.2 text/plain\n"
                ));
            }
        }
        let cut1 = rng.below(rows + 1);
        let cut2 = cut1 + rng.below(rows - cut1 + 1);
        let mut full = String::new();
        for (idx, range) in [0..cut1, cut1..cut2, cut2..rows].into_iter().enumerate() {
            let chunk: String = lines[range].concat();
            full.push_str(&chunk);
            std::fs::write(dir.path().join(format!("s{idx}.log")), chunk).unwrap();
        }
        let full_path = dir.path().join("all.log");
        std::fs::write(&full_path, &full).unwrap();

        let queries: Vec<String> = if use_elb {
            let lim = rng.pick(&[0usize, 1, 3, 5, 12]);
            let off = rng.pick(&[0usize, 1, 2]);
            vec![
                "select count(*) as n from it".into(),
                format!("select elb_status_code, sent_bytes from it limit {lim}"),
                format!(
                    "select elb_status_code, sent_bytes from it where elb_status_code = '200' limit {lim} offset {off}"
                ),
                format!(
                    "select elb_status_code, count(*) as c, sum(sent_bytes) as s from it group by elb_status_code order by elb_status_code asc"
                ),
                format!(
                    "select elb_status_code, sent_bytes from it order by sent_bytes desc nulls last, elb_status_code asc limit {lim}"
                ),
                format!("select * from it as x limit {lim}"),
            ]
        } else {
            let lim = rng.pick(&[0usize, 1, 3, 5, 12]);
            vec![
                "select count(*) as n from it".into(),
                format!("select method, bytes from it limit {lim}"),
                format!("select method, bytes from it where method ilike 'get' limit {lim}"),
                format!("select method, sum(bytes) as total from it group by method order by method asc"),
                format!("select * from it limit {lim}"),
            ]
        };

        let file_spec = format!("it:{format}={}", full_path.display());
        let shards_spec = format!(
            "it:{format}={}",
            (0..3)
                .map(|i| dir.path().join(format!("s{i}.log")).display().to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        let stdin_spec = format!("it:{format}=stdin");

        let run_case =
            |spec: &str, use_stdin: bool, force_row: bool, extra: &[&str], sql: &str| -> (bool, Vec<u8>, String) {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
                cmd.args(["query", "--output", "ndjson"]);
                cmd.args(extra);
                cmd.args(["--table", spec, sql]);
                if force_row {
                    cmd.env("LOGQ_STDIN_ROW_READER", "1");
                } else {
                    cmd.env_remove("LOGQ_STDIN_ROW_READER");
                }
                if use_stdin {
                    cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
                    let mut child = cmd.spawn().unwrap();
                    child.stdin.take().unwrap().write_all(full.as_bytes()).unwrap();
                    let out = child.wait_with_output().unwrap();
                    (
                        out.status.success(),
                        out.stdout,
                        String::from_utf8_lossy(&out.stderr).into_owned(),
                    )
                } else {
                    let out = cmd.output().unwrap();
                    (
                        out.status.success(),
                        out.stdout,
                        String::from_utf8_lossy(&out.stderr).into_owned(),
                    )
                }
            };

        for sql in &queries {
            let (ref_ok, ref_out, ref_err) = run_case(&file_spec, false, false, &["--threads", "1"], sql);
            let ref_err_prefix = ref_err.lines().next().unwrap_or("").split(':').next().unwrap_or("");
            let configs: &[(&str, &str, bool, bool, &[&str])] = &[
                ("file-4t", &file_spec, false, false, &["--threads", "4"]),
                ("stdin-row", &stdin_spec, true, true, &["--threads", "1"]),
                ("stdin-1t", &stdin_spec, true, false, &["--threads", "1"]),
                ("stdin-4t", &stdin_spec, true, false, &["--threads", "4"]),
                ("shards-1t", &shards_spec, false, false, &["--threads", "1"]),
                ("shards-4t", &shards_spec, false, false, &["--threads", "4"]),
                (
                    "shards-1t-256k",
                    &shards_spec,
                    false,
                    false,
                    &["--threads", "1", "--max-memory", "256KiB"],
                ),
            ];
            for &(label, spec, use_stdin, force_row, extra) in configs {
                let (ok, out, err) = run_case(spec, use_stdin, force_row, extra, sql);
                let err_prefix = err.lines().next().unwrap_or("").split(':').next().unwrap_or("");
                let mismatch = if ok != ref_ok {
                    true
                } else if ok {
                    out != ref_out
                } else {
                    error_kind(&ref_err) != error_kind(&err) || ref_err_prefix != err_prefix
                };
                if mismatch {
                    failures.push(format!(
                        "fixed-format parity diverge ({format}, seed {seed}, {label}):\n  sql: {sql}\n  ref: ok={ref_ok} out={:?} err={ref_err:?}\n  got: ok={ok} out={:?} err={err:?}",
                        String::from_utf8_lossy(&ref_out),
                        String::from_utf8_lossy(&out)
                    ));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} fixed-format parity divergences; first ones:\n{}",
        failures.len(),
        failures.iter().take(6).cloned().collect::<Vec<_>>().join("\n")
    );
}

/// Differential check for **unguarded** `INNER`/`LEFT`/`RIGHT`/`FULL` equi-joins with fallible
/// residual predicates over tables containing `NULL`, `MISSING`, and mixed-type values (including
/// optional `LIMIT`). The Lean model's `joinRowSpec` filters equi-keys ahead of `residual` (so the
/// main suite guards equi-keys with `IS NOT NULL`); here every `HashJoin` pipeline (`row`,
/// `batch`, `parallel`, and forced Grace spill `-jspill`) is checked directly against pairwise
/// nested-loop evaluation (`(a.k = b.k OR FALSE)`).
#[test]
fn logq_unguarded_join_residuals_match_pairwise_nested_loop() {
    let mut failures = Vec::new();
    let mut queries_checked = 0usize;

    for seed in 0..8u64 {
        let mut rng = Rng(seed ^ 0x5EED_CAFE_0042_0001);
        let dir = tempfile::Builder::new()
            .prefix("logq-diff-unguarded-")
            .tempdir()
            .unwrap();
        let gen_table = |rng: &mut Rng, count: usize| -> Vec<Vec<(&'static str, V)>> {
            let mut table = Vec::with_capacity(count);
            for _ in 0..count {
                let mut row = Vec::new();
                for field in ["k", "b", "x", "y", "s"] {
                    let v = match field {
                        "k" => match rng.below(6) {
                            0 => V::Int(1),
                            1 => V::Int(2),
                            2 => V::Float(1.0),
                            3 => V::Null,
                            4 => V::Missing,
                            _ => V::Str("1".into()),
                        },
                        "b" => match rng.below(4) {
                            0 => V::Int(10),
                            1 => V::Int(20),
                            2 => V::Null,
                            _ => V::Missing,
                        },
                        "x" | "y" => match rng.below(5) {
                            0 => V::Int(1),
                            1 => V::Int(5),
                            2 => V::Str("oops".into()),
                            3 => V::Null,
                            _ => V::Missing,
                        },
                        "s" => match rng.below(4) {
                            0 => V::Str("1".into()),
                            1 => V::Str("bad".into()),
                            2 => V::Null,
                            _ => V::Missing,
                        },
                        _ => unreachable!(),
                    };
                    if v != V::Missing {
                        row.push((field, v));
                    }
                }
                table.push(row);
            }
            table
        };

        let len_a = 1 + rng.below(6);
        let len_b = 1 + rng.below(6);
        let table_a = gen_table(&mut rng, len_a);
        let table_b = gen_table(&mut rng, len_b);
        let write_sharded = |prefix: &str, table: &[Vec<(&str, V)>], rng: &mut Rng| {
            let rows = table.len();
            let cut1 = rng.below(rows + 1);
            let cut2 = cut1 + rng.below(rows - cut1 + 1);
            let mut full = String::new();
            for (i, range) in [0..cut1, cut1..cut2, cut2..rows].into_iter().enumerate() {
                let mut shard = String::new();
                for row in &table[range] {
                    let fields: Vec<_> = row.iter().map(|(k, v)| format!("\"{k}\": {}", v.json())).collect();
                    writeln!(shard, "{{{}}}", fields.join(", ")).unwrap();
                }
                full.push_str(&shard);
                std::fs::write(dir.path().join(format!("{prefix}-part-{i}.jsonl")), shard).unwrap();
            }
            std::fs::write(dir.path().join(format!("{prefix}.jsonl")), &full).unwrap();
        };
        write_sharded("a", &table_a, &mut rng);
        write_sharded("b", &table_b, &mut rng);
        write_sharded("c", &[], &mut rng);

        for join_kw in ["inner join", "left join", "right join", "full outer join"] {
            let two_key = rng.chance(40);
            let residual = match rng.below(4) {
                0 => "a.x < b.y",
                1 => "a.y >= b.x",
                2 => "cast(b.s as int) = 1",
                _ => "(a.x = 1 or cast(b.s as int) = 1)",
            };
            let limit_sql = match rng.below(3) {
                0 => "",
                1 => " limit 1",
                _ => " limit 3",
            };
            let hash_on = if two_key {
                format!("a.k = b.k and a.b = b.b and {residual}")
            } else {
                format!("a.k = b.k and {residual}")
            };
            let nl_on = if two_key {
                format!("(a.k = b.k or false) and (a.b = b.b or false) and {residual}")
            } else {
                format!("(a.k = b.k or false) and {residual}")
            };
            let hash_sql =
                format!("select a.k as ak, b.k as bk, a.x as ax, b.y as by from a {join_kw} b on {hash_on}{limit_sql}");
            let nl_sql =
                format!("select a.k as ak, b.k as bk, a.x as ax, b.y as by from a {join_kw} b on {nl_on}{limit_sql}");

            let oracle = run_logq_multi(dir.path(), &nl_sql, "row");
            queries_checked += 1;
            for pipeline in [
                "row",
                "batch",
                "parallel",
                "row-jspill",
                "batch-jspill",
                "parallel-jspill",
            ] {
                let actual = run_logq_multi(dir.path(), &hash_sql, pipeline);
                let agree = match (&oracle, &actual) {
                    (Ok(exp), Ok(got)) => exp == got,
                    (Err(e1), Err(e2)) => error_kind(e1) == error_kind(e2),
                    _ => false,
                };
                if !agree {
                    failures.push(format!(
                        "unguarded join diverge (seed {seed}, {pipeline}):\n  hash:   {hash_sql}\n  oracle: {nl_sql}\n  exp:    {oracle:?}\n  got:    {actual:?}"
                    ));
                }
            }
        }
    }
    assert!(queries_checked >= 32);
    assert!(
        failures.is_empty(),
        "{} unguarded join residual divergences across {queries_checked} queries; first ones:\n{}",
        failures.len(),
        failures.iter().take(6).cloned().collect::<Vec<_>>().join("\n")
    );
}
