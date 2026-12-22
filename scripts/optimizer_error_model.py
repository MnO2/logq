"""Queries that may fail, and what has to be seen of each: the rows before the first error, and the error.

A case is a tree and the lines of two tables. SQL text is only ever rendered from the tree, which also
gives the column of whatever can fail. `run` evaluates the tree over the lines one row at a time, in the order
that the language defines, so rows and errors come from the data and never from an engine, from a plan
or from another query. The rules are few:

  FROM      a join reads its right table first, to the end, and then takes the left one row by row.
            Each pair is tested in that order. LEFT JOIN returns a row without a match once.
  WHERE     AND stops at false and OR at true. NULL stops neither, so what follows can still fail.
  SELECT    the items of a row that passes, from left to right.
  GROUP BY  reads every row first. Aggregates of SELECT, then those of HAVING, take each row in turn.
            Groups come in the order of their first row, and HAVING tests one after the other.
  ORDER BY  reads every row first, so an error leaves no output.
  LIMIT     asks for no row after the last that it returns, and LIMIT 0 for none at all.
  UNION     returns the left branch, then the right one. Without ALL, a repeated row is left out.

A CAST of text that is no number fails, a product fails outside of 64 bits, SUM fails on text, and so
does a line that is no JSON when it is read. Their messages differ, so a query with two of them shows
which one came first.
`expected_rules` says which of the three pushdown rules has to rewrite the query and which has to leave
it alone, by the contract in docs/architecture.md.

Only what these rules define is generated: small integers (but for the factor of such a product), text that is a number or not, NULL and
missing fields in `k` only, and an ORDER BY that covers every column. Requires Python 3.9+.
"""

import itertools
import json
import random
import re
from collections import Counter
from dataclasses import dataclass, field, fields, is_dataclass, replace
from typing import Dict, Iterator, List, NamedTuple, Optional, Tuple, Union

TABLES = ("a", "b")
MASKS = tuple("".join(digits) for digits in itertools.product("01", repeat=3))
RULES = ("limit", "having", "filters")  # the digits of a mask, in this order
MAX_INT = 2**63 - 1


class Invalid(ValueError):
    """Not a query of the rules above, or not a case of its scenario."""


class GenerationError(RuntimeError):
    """No valid case within MAX_DRAWS."""


# --- Queries -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Col:
    table: str
    name: str


@dataclass(frozen=True)
class Const:
    value: int


@dataclass(frozen=True)
class Cast:
    """CAST(... AS INT). `site` tells one of them from another."""

    source: "Expr"
    site: int


@dataclass(frozen=True)
class Product:
    """`id * N`, for an N that leaves 64 bits as soon as the id is `first` or more (2 at least)."""

    source: Col
    first: int
    site: int

    @property
    def factor(self) -> int:
        return MAX_INT // (self.first - 1)


@dataclass(frozen=True)
class Arith:
    """A sum or a difference of small numbers. It never fails here, but a rule cannot know that."""

    op: str
    left: "Expr"
    right: "Expr"


@dataclass(frozen=True)
class Agg:
    """SUM of a column of text always fails. It has a `site`, and no other aggregate has one."""

    function: str
    argument: Optional["Expr"] = None  # count(*)
    site: Optional[int] = None


Expr = Union[Col, Const, Cast, Product, Arith, Agg]


@dataclass(frozen=True)
class Cmp:
    op: str
    left: Expr
    right: Expr


@dataclass(frozen=True)
class IsNull:
    column: Col
    negated: bool = False


@dataclass(frozen=True)
class In:
    column: Col
    values: Tuple[int, ...]
    negated: bool = False


@dataclass(frozen=True)
class Not:
    operand: "Cond"


@dataclass(frozen=True)
class And:
    left: "Cond"
    right: "Cond"


@dataclass(frozen=True)
class Or:
    left: "Cond"
    right: "Cond"


Cond = Union[Cmp, IsNull, In, Not, And, Or]


@dataclass(frozen=True)
class Item:
    expr: Expr
    alias: str


@dataclass(frozen=True)
class Join:
    """`a` with `b`, in this order."""

    kind: str  # comma, cross, inner or left
    on: Optional[Cond] = None


@dataclass(frozen=True)
class Block:
    items: Tuple[Item, ...]
    table: str = "a"
    join: Optional[Join] = None
    where: Optional[Cond] = None
    keys: Tuple[Col, ...] = ()
    having: Optional[Cond] = None
    qualified: bool = False  # names the table of a column where there is one table only


@dataclass(frozen=True)
class Query:
    branches: Tuple[Block, ...]
    distinct: bool = False  # UNION instead of UNION ALL
    wrap: Optional[str] = None  # cte or derived: the query is read by another one
    outer_where: Optional[Cond] = None  # of that other one, on columns of `q`
    order: Tuple[Tuple[str, bool], ...] = ()  # (output name, descending)
    limit: Optional[int] = None
    offset: int = 0

    @property
    def names(self) -> Tuple[str, ...]:
        return tuple(item.alias for item in self.branches[0].items)


def nodes(tree) -> Iterator:
    """Every dataclass node of a tree, a parent before its children and those from left to right."""
    if is_dataclass(tree):
        yield tree
        for part in fields(tree):
            yield from nodes(getattr(tree, part.name))
    elif isinstance(tree, tuple):
        for part in tree:
            yield from nodes(part)


def conjuncts(cond: Optional[Cond]) -> List[Cond]:
    if cond is None:
        return []
    if isinstance(cond, And):
        return conjuncts(cond.left) + conjuncts(cond.right)
    return [cond]


def conjunction(conds) -> Optional[Cond]:
    found = None
    for cond in conds:
        found = cond if found is None else And(found, cond)
    return found


# --- Rendering ---------------------------------------------------------------------------------


class _Writer:
    def __init__(self):
        self.text = ""
        self.columns: Dict[int, int] = {}  # site -> column of the CAST, `*` or SUM, counted from 1

    def write(self, *parts):
        for part in parts:
            if isinstance(part, str):
                self.text += part
            else:
                part()

    def list(self, parts, write, separator=", "):
        for index, part in enumerate(parts):
            self.write(separator if index else "")
            write(part)

    def expr(self, expr, qualified, nested=False):
        if isinstance(expr, Col):
            self.write(f"{expr.table}.{expr.name}" if qualified else expr.name)
        elif isinstance(expr, Const):
            self.write(str(expr.value))
        elif isinstance(expr, Cast):
            self.columns[expr.site] = len(self.text) + 1
            self.write("cast(")
            self.expr(expr.source, qualified)
            self.write(" as int)")
        elif isinstance(expr, Product):
            self.expr(expr.source, qualified)
            self.write(" ")
            self.columns[expr.site] = len(self.text) + 1
            self.write(f"* {expr.factor}")
        elif isinstance(expr, Agg):
            if expr.site is not None:
                self.columns[expr.site] = len(self.text) + 1
            self.write(expr.function, "(")
            if expr.argument is None:
                self.write("*")
            else:
                self.expr(expr.argument, qualified)
            self.write(")")
        else:
            self.write("(" if nested else "")
            self.expr(expr.left, qualified, True)
            self.write(f" {expr.op} ")
            self.expr(expr.right, qualified, True)
            self.write(")" if nested else "")

    def cond(self, cond, qualified):
        def side(inner, *in_parentheses):
            around = isinstance(inner, in_parentheses)
            self.write("(" if around else "")
            self.cond(inner, qualified)
            self.write(")" if around else "")

        if isinstance(cond, Cmp):
            self.expr(cond.left, qualified, True)
            self.write(f" {cond.op} ")
            self.expr(cond.right, qualified, True)
        elif isinstance(cond, IsNull):
            self.expr(cond.column, qualified)
            self.write(" is not null" if cond.negated else " is null")
        elif isinstance(cond, In):
            self.expr(cond.column, qualified)
            self.write(" not in (" if cond.negated else " in (", ", ".join(map(str, cond.values)), ")")
        elif isinstance(cond, Not):
            self.write("not ")
            side(cond.operand, object)
        elif isinstance(cond, And):
            side(cond.left, Or)
            self.write(" and ")
            side(cond.right, Or, And)
        else:
            side(cond.left)
            self.write(" or ")
            side(cond.right, Or)

    def block(self, block):
        qualified = block.qualified or block.join is not None

        def item(it):
            self.expr(it.expr, qualified)
            self.write(f" as {it.alias}")

        self.write("select ")
        self.list(block.items, item)
        self.write(f" from {block.table}")
        if block.join:
            words = {"comma": ", b", "cross": " cross join b", "inner": " join b", "left": " left join b"}
            self.write(words[block.join.kind])
            if block.join.on is not None:
                self.write(" on ")
                self.cond(block.join.on, True)
        if block.where is not None:
            self.write(" where ")
            self.cond(block.where, qualified)
        if block.keys:
            self.write(" group by ")
            self.list(block.keys, lambda key: self.expr(key, qualified))
        if block.having is not None:
            self.write(" having ")
            self.cond(block.having, qualified)

    def query(self, query):
        def inner():
            self.list(query.branches, self.block, " union " if query.distinct else " union all ")

        outer = ", ".join(f"q.{name} as {name}" for name in query.names)
        if query.wrap == "cte":
            self.write("with q as (", inner, f") select {outer} from q")
        elif query.wrap == "derived":
            self.write(f"select {outer} from (", inner, ") as q")
        else:
            inner()
        if query.outer_where is not None:
            self.write(" where ")
            self.cond(query.outer_where, True)
        if query.order:
            self.write(" order by ")
            self.list(query.order, lambda term: self.write(term[0], " desc" if term[1] else ""))
        if query.limit is not None:
            self.write(f" limit {query.limit}")
        if query.offset:
            self.write(f" offset {query.offset}")


def render(query: Query) -> Tuple[str, Dict[int, int]]:
    writer = _Writer()
    writer.query(query)
    return writer.text, writer.columns


# --- Data --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Row:
    """One line. A field that is missing is not in `held`; NULL is None."""

    held: Tuple[Tuple[str, Union[int, str, None]], ...]

    def __getitem__(self, name):
        return dict(self.held).get(name)

    def but(self, **changes) -> "Row":
        return Row(tuple((name, changes.get(name, value)) for name, value in self.held))


@dataclass(frozen=True)
class Damaged:
    """One line that is no JSON."""

    text: str


Lines = Tuple[Union[Row, Damaged], ...]
Data = Dict[str, Lines]


def as_bytes(lines: Lines) -> bytes:
    def text(line):
        if isinstance(line, Damaged):
            return line.text
        return json.dumps(dict(line.held), separators=(",", ":"))

    return "".join(text(line) + "\n" for line in lines).encode()


# --- Evaluation --------------------------------------------------------------------------------


class Fault(Exception):
    """The query fails here: `cast`, `overflow` or `sum` with a site, or `json` with a table and a line."""

    def __init__(self, *what):
        super().__init__(*what)
        self.what = what


class Seen(NamedTuple):
    """All that a query shows: the rows in their order, and why it ended early."""

    rows: List[dict]
    fault: Optional[tuple]


def _is_bad(value) -> bool:
    """Text that is no number. A CAST of it fails."""
    return isinstance(value, str) and not (value.isascii() and value.isdigit())


ARITHMETIC = {"+": lambda a, b: a + b, "-": lambda a, b: a - b}
COMPARE = {
    "=": lambda a, b: a == b,
    "<>": lambda a, b: a != b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
}


def _value(expr, env):
    """`env` holds a row for each table, and the values of the aggregates of a group."""
    if isinstance(expr, Const):
        return expr.value
    if isinstance(expr, Col):
        return env[expr.table][expr.name]
    if isinstance(expr, Agg):
        return env[expr]
    if isinstance(expr, Cast):
        value = _value(expr.source, env)
        if _is_bad(value):
            raise Fault("cast", expr.site)
        return value if value is None else int(value)
    if isinstance(expr, Product):
        value = _value(expr.source, env)
        if value is not None and value * expr.factor > MAX_INT:
            raise Fault("overflow", expr.site)
        return value if value is None else value * expr.factor
    left, right = _value(expr.left, env), _value(expr.right, env)
    return None if left is None or right is None else ARITHMETIC[expr.op](left, right)


def _holds(cond, env) -> Optional[bool]:
    """True, False, or None for unknown."""
    if isinstance(cond, IsNull):
        return (_value(cond.column, env) is None) != cond.negated
    if isinstance(cond, In):
        value = _value(cond.column, env)
        return None if value is None else (value in cond.values) != cond.negated
    if isinstance(cond, Not):
        inner = _holds(cond.operand, env)
        return None if inner is None else not inner
    if isinstance(cond, (And, Or)):
        ends = isinstance(cond, Or)  # the value that decides alone
        left = _holds(cond.left, env)
        if left is ends:
            return ends
        right = _holds(cond.right, env)
        if right is ends:
            return ends
        return None if left is None or right is None else not ends
    left, right = _value(cond.left, env), _value(cond.right, env)
    return None if left is None or right is None else COMPARE[cond.op](left, right)


def _scan(table, data) -> Iterator[Row]:
    for number, line in enumerate(data[table], 1):
        if isinstance(line, Damaged):
            raise Fault("json", table, number)
        yield line


def _joined(block, data) -> Iterator[dict]:
    if block.join is None:
        yield from ({block.table: row} for row in _scan(block.table, data))
        return
    others = list(_scan("b", data))
    for row in _scan("a", data):
        matched = False
        for other in others:
            env = {"a": row, "b": other}
            if block.join.on is None or _holds(block.join.on, env) is True:
                matched = True
                yield env
        if block.join.kind == "left" and not matched:
            yield {"a": row, "b": Row(())}


AGGREGATES = {"count": len, "sum": sum, "min": min, "max": max}


def aggregates(block: Block) -> Tuple[Agg, ...]:
    """Each one once, in the order in which a row reaches them."""
    found = [node for node in nodes((block.items, block.having)) if isinstance(node, Agg)]
    return tuple(dict.fromkeys(found))


def _grouped(block, envs) -> Iterator[dict]:
    computed = aggregates(block)
    groups: Dict[tuple, tuple] = {}
    for env in envs:
        key = tuple(_value(column, env) for column in block.keys)
        _, taken = groups.setdefault(key, (env, {agg: [] for agg in computed}))
        for agg in computed:
            value = 1 if agg.argument is None else _value(agg.argument, env)
            if agg.function == "sum" and isinstance(value, str):
                raise Fault("sum", agg.site)
            if value is not None:
                taken[agg].append(value)
    for env, taken in groups.values():
        yield {
            **env,
            **{
                agg: AGGREGATES[agg.function](values) if values or agg.function == "count" else None
                for agg, values in taken.items()
            },
        }


def _rows_of_block(block, data) -> Iterator[tuple]:
    envs = _joined(block, data)
    if block.where is not None:
        envs = (env for env in envs if _holds(block.where, env) is True)
    if block.keys:
        envs = _grouped(block, envs)
        if block.having is not None:
            envs = (env for env in envs if _holds(block.having, env) is True)
    return (tuple(_value(item.expr, env) for item in block.items) for env in envs)


def _rows(query, data) -> Iterator[tuple]:
    rows = itertools.chain.from_iterable(_rows_of_block(block, data) for block in query.branches)
    if query.distinct:
        seen: set = set()
        rows = (row for row in rows if not (row in seen or seen.add(row)))
    if query.outer_where is not None:
        named = ((row, {"q": Row(tuple(zip(query.names, row)))}) for row in rows)
        rows = (row for row, env in named if _holds(query.outer_where, env) is True)
    if query.order:
        rows = list(rows)
        for name, descending in reversed(query.order):
            at = query.names.index(name)
            if any(not isinstance(row[at], int) for row in rows):
                raise Invalid("ORDER BY has to compare integers")
            rows.sort(key=lambda row: row[at], reverse=descending)
    return iter(rows)


def run(query: Query, data: Data) -> Seen:
    seen: List[dict] = []
    if query.limit == 0:
        return Seen(seen, None)
    end = None if query.limit is None else query.offset + query.limit
    try:
        # islice stops at the last row and does not ask whether there is another one.
        for row in itertools.islice(_rows(query, data), query.offset, end):
            seen.append(dict(zip(query.names, row)))
    except Fault as fault:
        return Seen(seen, fault.what)
    return Seen(seen, None)


def validate(query: Query) -> None:
    def require(condition, what):
        if not condition:
            raise Invalid(what)

    for block in query.branches:
        names = [item.alias for item in block.items]
        require(names and len(set(names)) == len(names), "output names are not distinct")
        require(len(names) == len(query.names), "branches have another number of columns")
        require(block.join is None or block.table == "a", "a join starts at `a`")
        tables = TABLES if block.join else (block.table,)
        parts = (block.items, block.join, block.where, block.keys, block.having)
        used = [node for node in nodes(parts) if isinstance(node, Col)]
        require(all(column.table in tables for column in used), "a column of no table")
        require(block.having is None or block.keys, "HAVING without GROUP BY")
        grouped = [node for node in nodes((block.items, block.having)) if isinstance(node, (Col, Agg))]
        inside = [node for agg in grouped if isinstance(agg, Agg) for node in nodes(agg.argument)]
        outside = Counter(node for node in grouped if isinstance(node, Col))
        outside.subtract(node for node in inside if isinstance(node, Col))
        if block.keys:
            require(all(column in block.keys for column in +outside), "a column that is no key")
        else:
            require(not aggregates(block), "an aggregate without GROUP BY")
    require(len(query.branches) in (1, 2), "one block or two")
    require(not query.distinct or len(query.branches) == 2, "DISTINCT is of UNION only")
    require(query.outer_where is None or query.wrap, "no outer query")
    require(query.limit is not None or not query.offset, "OFFSET without LIMIT")
    require(
        not query.order or sorted(name for name, _ in query.order) == sorted(query.names),
        "ORDER BY leaves ties",
    )
    sites = [node.site for node in _fallible(query)]
    require(len(set(sites)) == len(sites), "two operations of one site")
    require(all(node.first > 1 for node in nodes(query) if isinstance(node, Product)), "no such factor")


# --- What the rules have to do -------------------------------------------------------------------


def _is_plain(expr):
    return isinstance(expr, (Col, Const))


def cannot_fail(cond: Cond) -> bool:
    """Conditions whose operands have a value for every row, whatever its type."""
    if isinstance(cond, (IsNull, In)):
        return True
    if isinstance(cond, Not):
        return cannot_fail(cond.operand)
    if isinstance(cond, (And, Or)):
        return cannot_fail(cond.left) and cannot_fail(cond.right)
    return cond.op in ("=", "<>") and _is_plain(cond.left) and _is_plain(cond.right)


def _is_never_unknown(cond):
    if isinstance(cond, Not):
        return _is_never_unknown(cond.operand)
    if isinstance(cond, (And, Or)):
        return _is_never_unknown(cond.left) and _is_never_unknown(cond.right)
    return isinstance(cond, IsNull)


def _tests_one_column(cond):
    """A comparison with constants only, which NULL makes unknown: it can go below in part."""
    if isinstance(cond, In):
        return True
    return isinstance(cond, Cmp) and {type(cond.left), type(cond.right)} == {Col, Const}


def _tables_of(cond):
    return {node.table for node in nodes(cond) if isinstance(node, Col)}


def _is_total(agg):
    return agg.function != "sum" and (agg.argument is None or _is_plain(agg.argument))


def _having_moves(block: Block) -> Tuple[str, List[Cond]]:
    if not block.keys or block.having is None:
        return "idle", []
    conds = conjuncts(block.having)

    def total(cond):
        if cannot_fail(cond):
            return True
        if isinstance(cond, Cmp):
            sides = (cond.left, cond.right)
            return all(isinstance(s, Const) or (isinstance(s, Agg) and s.function == "count") for s in sides)
        if isinstance(cond, Not):
            return total(cond.operand)
        return isinstance(cond, (And, Or)) and total(cond.left) and total(cond.right)

    if not all(map(_is_total, aggregates(block))) or not all(map(total, conds)):
        return "refused", []
    on_keys = [c for c in conds if _tables_of(c) and not any(isinstance(node, Agg) for node in nodes(c))]
    return ("rewrote" if on_keys else "refused"), on_keys


def _is_key_pair(cond):
    if not (isinstance(cond, Cmp) and cond.op == "="):
        return False
    sides = (cond.left, cond.right)
    return all(isinstance(side, Col) for side in sides) and {side.table for side in sides} == set(TABLES)


def _filters_move(block: Block, from_having: List[Cond]) -> str:
    if block.join is None:
        return "idle"
    conds = conjuncts(block.where)
    residual = [cond for cond in conjuncts(block.join.on) if not _is_key_pair(cond)]
    if block.join.kind == "comma":
        # The parser makes the leading `a.k = b.k` the key of a hash join. If a later condition can
        # fail and NULL keys are not excluded, all the others become a part of that join.
        safe = list(itertools.takewhile(cannot_fail, conds))
        pairs = [cond for cond in safe if _is_key_pair(cond)]
        not_null = {cond.column for cond in safe if isinstance(cond, IsNull) and cond.negated}
        if len(safe) == len(conds) or all({pair.left, pair.right} <= not_null for pair in pairs):
            conds = [cond for cond in conds if cond not in pairs]
        elif pairs:
            conds, residual = [], [cond for cond in conds if cond not in pairs]
    conds = conds + from_having
    if not conds:
        return "idle"
    if not all(map(cannot_fail, residual)):
        return "refused"
    all_safe = all(map(cannot_fail, conds))
    for cond in itertools.takewhile(cannot_fail, conds):
        tables = _tables_of(cond)
        if len(tables) != 1 or (tables == {"b"} and block.join.kind == "left"):
            continue
        if all_safe or _is_never_unknown(cond) or _tests_one_column(cond):
            return "rewrote"
    return "refused"


def expected_rules(query: Query, mask: str) -> Dict[str, str]:
    """off, idle (nothing there to rewrite), refused or rewrote, for each rule."""
    on = {rule: digit == "1" for rule, digit in zip(RULES, mask)}
    done = {rule: ["idle"] for rule in RULES}
    if query.limit is not None and len(query.branches) == 2:
        free = query.limit and not (query.distinct or query.order or query.outer_where)
        done["limit"].append("rewrote" if free else "refused")
    for block in query.branches:
        moved, conds = _having_moves(block)
        done["having"].append(moved)
        done["filters"].append(_filters_move(block, conds if on["having"] else []))
    strongest = ("rewrote", "refused", "idle")
    return {
        rule: next(what for what in strongest if what in done[rule]) if on[rule] else "off" for rule in RULES
    }


# --- Cases -------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Answer:
    """What a run has to show. The error is KIND:COLUMN, `json:TABLE:LINE` or empty."""

    exit: int
    stdout: bytes
    error: str


@dataclass(frozen=True)
class Case:
    seed: int
    index: int
    scenario: str
    query: Query
    data: Data = field(hash=False)
    redraws: int = 0

    @property
    def sql(self) -> str:
        return render(self.query)[0]

    @property
    def tables(self) -> Dict[str, bytes]:
        return {name: as_bytes(self.data[name]) for name in TABLES}

    @property
    def answer(self) -> Answer:
        rows, fault = run(self.query, self.data)
        stdout = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows).encode()
        if fault is None:
            return Answer(0, stdout, "")
        kind, *where = fault
        if kind != "json":
            where = [render(self.query)[1][where[0]]]
        return Answer(1, stdout, ":".join([kind, *map(str, where)]))


def structure(query: Query) -> str:
    """The query without constants."""
    return re.sub(r"\d+", "#", render(query)[0])


def make_case(seed, index, scenario, query, data, redraws=0) -> Case:
    """Refuses a query without one answer, and one that does not show what its scenario is about."""
    validate(query)
    for table, fault in ((t, line) for t in TABLES for line in data[t]):
        if table not in TABLES or not isinstance(fault, (Row, Damaged)):
            raise Invalid("not a line")
    if not SCENARIOS[scenario](query, data):
        raise Invalid(f"not a case of {scenario}")
    return Case(seed, index, scenario, query, data, redraws)


def _repaired(query, data, fault) -> Tuple[Query, Data]:
    """Without the value, the line or the factor that makes the query fail with `fault`."""
    kind, *where = fault
    if kind == "json":
        table, number = where
        return query, {**data, table: data[table][: number - 1] + data[table][number:]}
    failed = next(node for node in _fallible(query) if node.site == where[0])
    if kind == "overflow":
        return _with(query, failed, replace(failed, first=MAX_INT)), data
    if kind == "sum":
        return _with(query, failed, Agg("count", failed.argument)), data
    column = next(node for node in nodes(failed) if isinstance(node, Col))
    for at, line in enumerate(data[column.table]):
        if isinstance(line, Row) and _is_bad(line[column.name]):
            fixed = line.but(**{column.name: "1"})
            return query, {
                **data,
                column.table: (*data[column.table][:at], fixed, *data[column.table][at + 1 :]),
            }
    raise Invalid("nothing to repair")


def _with(tree, old, new):
    """The tree with another node in the place of `old`."""
    if tree == old:
        return new
    if is_dataclass(tree):
        return replace(
            tree, **{part.name: _with(getattr(tree, part.name), old, new) for part in fields(tree)}
        )
    return tuple(_with(part, old, new) for part in tree) if isinstance(tree, tuple) else tree


def _casts(tree):
    return [node for node in nodes(tree) if isinstance(node, Cast)]


def _fallible(tree):
    """What can fail on a value, in the order of the text."""
    return [node for node in nodes(tree) if getattr(node, "site", None) is not None]


def _unlimited(query):
    return replace(query, limit=None, offset=0)


def _is_join(query, data):
    seen = run(query, data)
    return query.branches[0].join is not None and not _casts(query) and seen.fault is None and seen.rows


def _is_guard(query, data):
    """Only the conditions in front of the CAST keep it from failing."""
    block = query.branches[0]
    if block.join is None or run(query, data).fault or not run(query, data).rows:
        return False
    casts = [cond for cond in _leaves(block.where) if _casts(cond)]
    alone = replace(query, branches=(replace(block, where=conjunction(casts)),))
    return bool(casts) and run(_unlimited(alone), data).fault is not None


def _leaves(cond):
    if isinstance(cond, (And, Or)):
        return _leaves(cond.left) + _leaves(cond.right)
    return [] if cond is None else [cond]


def _is_reverse(query, data):
    """The CAST stands in front of the condition that would have kept it from failing."""
    block = query.branches[0]
    conds = conjuncts(block.where)
    at = next((i for i, cond in enumerate(conds) if _casts(cond)), None)
    if block.join is None or at is None or not run(query, data).fault or not run(query, data).rows:
        return False
    turned = conjunction(conds[:at] + conds[at + 1 :] + [conds[at]])
    turned = replace(query, branches=(replace(block, where=turned),))
    return run(turned, data).fault is None


def _is_empty(query, data):
    """A CAST that would fail has no pair to work on."""
    seen = run(query, data)
    read = {column for cast in _casts(query) for column in nodes(cast) if isinstance(column, Col)}
    bad = any(
        isinstance(line, Row) and _is_bad(line[column.name]) for column in read for line in data[column.table]
    )
    return query.branches[0].join is not None and seen == Seen([], None) and bad


def _is_first(query, data):
    """Without the first error there is another one."""
    fault = run(query, data).fault
    if fault is None:
        return False
    after = run(*_repaired(query, data, fault)).fault
    return after is not None and (after != fault or fault[0] == "json")


def _is_having(query, data):
    seen = run(query, data)
    return any(block.having for block in query.branches) and seen.fault is None and bool(seen.rows)


def _is_aggregate(query, data):
    return any(block.having for block in query.branches) and _is_value_fault(query, data)


def _is_union(query, data):
    """LIMIT ends in front of an error of the right branch."""
    if len(query.branches) != 2 or not query.limit or run(query, data).fault:
        return False
    fault = run(_unlimited(query), data).fault
    return fault is not None and _in_right(query, data, fault)


def _in_right(query, data, fault):
    left = replace(query, branches=query.branches[:1], distinct=False)
    return run(_unlimited(left), data).fault is None and fault is not None


def _is_branch(query, data):
    """The error of the right branch comes after every row of the left one."""
    fault = run(query, data).fault
    return len(query.branches) == 2 and not query.order and _in_right(query, data, fault)


def _is_value_fault(query, data):
    fault = run(query, data).fault
    return fault is not None and fault[0] != "json"


def _is_stream(query, data):
    return not query.order and not query.branches[0].keys and _is_value_fault(query, data)


def _is_sort(query, data):
    """Rows came before the error, and ORDER BY held them back."""
    before = run(replace(query, order=(), limit=None, offset=0), data)
    return bool(query.order and before.rows) and _is_value_fault(query, data)


def _is_limit(query, data):
    if query.limit is None or run(query, data).fault:
        return False
    fault = run(_unlimited(query), data).fault
    return fault is not None and fault[0] == "json"


def _is_read(query, data):
    fault = run(query, data).fault
    return fault is not None and fault[0] == "json"


SCENARIOS = {
    "join": _is_join,
    "guard": _is_guard,
    "reverse": _is_reverse,
    "empty": _is_empty,
    "first": _is_first,
    "having": _is_having,
    "aggregate": _is_aggregate,
    "union": _is_union,
    "branch": _is_branch,
    "stream": _is_stream,
    "sort": _is_sort,
    "limit": _is_limit,
    "read": _is_read,
}


# --- Generation --------------------------------------------------------------------------------

MAX_DRAWS = 4000
DAMAGE = ("broken", '{"id":3', '{"id":3,"k":}', '{"id" 3}')


class _Draw:
    """One attempt at a case. `turn` counts the cases of a scenario, so that each variant has its turn."""

    def __init__(self, rng: random.Random, turn: int):
        self.rng = rng
        self.turn = turn
        self.sites = itertools.count()

    # Parts of a query.

    def variant(self, *variants):
        return variants[self.turn % len(variants)]

    def maybe(self, chance=0.5):
        return self.rng.random() < chance

    def cast(self, column) -> Expr:
        return Cast(column, next(self.sites))

    def test_of_cast(self, table, name=None) -> Cond:
        """True for most numbers."""
        cast = self.cast(Col(table, name or self.rng.choice("su")))
        if self.maybe(0.2):
            cast = Arith("+", cast, Const(self.rng.randint(1, 3)))
        op, bound = self.rng.choice(
            ((">", 0), (">=", 1), ("<", 1000), ("<>", 0), (">", self.rng.randint(1, 30)))
        )
        return Cmp(op, cast, Const(bound))

    def test_of_product(self, table) -> Cond:
        """True up to some id, and an error from there on."""
        return Cmp(">", self.product(table), Const(0))

    def product(self, table) -> Expr:
        return Product(Col(table, "id"), self.rng.randint(2, 5), next(self.sites))

    def another_test(self, table, name) -> Cond:
        """A second thing that can fail. Mostly with another message, so that the first error is known."""
        return self.test_of_product(table) if self.maybe(0.7) else self.test_of_cast(table, name)

    def safe(self, table, depth=1) -> Cond:
        """A condition on one table that cannot fail."""
        kind = self.rng.randrange(7 if depth else 5)
        k, value = Col(table, "k"), self.rng.randint(1, 3)
        if kind == 0:
            return Cmp(self.rng.choice(("=", "<>")), k, Const(value))
        if kind == 1:
            return IsNull(k, self.maybe(0.7))
        if kind == 2:
            return In(k, tuple(sorted(self.rng.sample((1, 2, 3), 2))), self.maybe(0.3))
        if kind == 3:
            return Cmp(self.rng.choice(("=", "<>")), Col(table, "id"), Const(value))
        if kind == 4:
            return In(Col(table, "id"), tuple(range(1, self.rng.randint(3, 6))))
        if kind == 5:
            return Or(self.safe(table, 0), self.safe(table, 0))
        return Not(self.safe(table, 0))

    def shuffled(self, conds):
        return conjunction(self.rng.sample(conds, len(conds)))

    def key_pair(self) -> Cond:
        sides = [Col("a", "k"), Col("b", "k")]
        return Cmp("=", *self.rng.sample(sides, 2))

    def join(self, *kinds) -> Join:
        kind = self.rng.choice(kinds or ("comma", "comma", "cross", "cross", "inner", "left"))
        return Join(kind, self.key_pair() if kind in ("inner", "left") else None)

    def items(self, *tables, casts=0, products=0) -> Tuple[Item, ...]:
        """One to three columns with names of their own, and what can fail among them."""
        found = [Col(self.rng.choice(tables), "id")]
        if len(tables) > 1 and self.maybe():
            found.append(Col(tables[1], self.rng.choice(("id", "k"))))
        if self.maybe(0.3):
            found.append(Arith(self.rng.choice("+-"), Col(tables[0], "id"), Const(self.rng.randint(2, 9))))
        found += [self.cast(Col(tables[0], name)) for name in "su"[:casts]]
        found += [self.product(tables[0]) for _ in range(products)]
        self.rng.shuffle(found)
        return tuple(Item(expr, alias) for expr, alias in zip(found, self.rng.sample("vwxyz", len(found))))

    def limits(self, chance=0.5) -> dict:
        if not self.maybe(chance):
            return {}
        return {"limit": self.rng.randint(1, 8), "offset": self.rng.choice((0, 0, 1, 2))}

    def near_the_error(self, query, data) -> Query:
        """A LIMIT that ends just before, at or just after the row that fails."""
        rows, fault = run(_unlimited(query), data)
        if fault is None:
            return query
        offset = self.rng.choice((0, 0, 1, 2)) if len(rows) > 2 else 0
        return replace(query, limit=max(1, len(rows) - offset + self.rng.randint(-1, 1)), offset=offset)

    def wrapped(self, chance=0.3) -> dict:
        return {"wrap": self.rng.choice(("cte", "derived"))} if self.maybe(chance) else {}

    def order(self, query: Query) -> Query:
        names = self.rng.sample(query.names, len(query.names))
        return replace(query, order=tuple((name, self.maybe()) for name in names))

    # Lines.

    def lines(self, count, bad=(), columns="su") -> List[Row]:
        """Rows with ids that do not fall, some of them twice; `columns` hold no number in `bad` rows."""
        rows, number = [], 0
        for at in range(count):
            number += at == 0 or self.maybe(0.85)
            held = [("id", number)]
            k = self.rng.choice((1, 1, 1, 2, 2, 3, None, "missing"))
            if k != "missing":
                held.append(("k", k))
            for name in "su":
                is_bad = at in bad and name in columns
                held.append(
                    (name, self.rng.choice(("bad", "x", "")) if is_bad else str(self.rng.randint(1, 99)))
                )
            rows.append(Row(tuple(held)))
        return rows

    def tables(self, bad=0, columns="su", of="a") -> Data:
        """Both tables. `bad` rows of `of` do not hold numbers."""
        counts = {"a": self.rng.randint(2, 7), "b": self.rng.randint(1, 4)}
        counts[of] = max(counts[of], 2, bad)
        where = set(self.rng.sample(range(counts[of]), bad))
        return {
            name: tuple(self.lines(counts[name], where if name == of else (), columns)) for name in TABLES
        }

    def damaged(self, data, table) -> Data:
        at = self.rng.randint(0, len(data[table]))
        broken = Damaged(self.rng.choice(DAMAGE))
        return {**data, table: (*data[table][:at], broken, *data[table][at:])}

    # Scenarios. Each returns a query and its data; whether they fit is decided afterwards.

    def draw_join(self):
        kind = self.variant(("comma",), ("inner",), ("left",), ("cross",), ("left",), ("comma", "inner"))
        join = self.join(*kind)
        tables = [self.variant("a", "b", "a", "b", "b", "a")] + self.rng.choices(
            "ab", k=self.rng.randint(0, 2)
        )
        if self.turn % 6 in (2, 4):  # LEFT JOIN: conditions on its left table move, on the right they stay
            tables = [tables[0]] * len(tables)
        conds = [self.safe(table) for table in tables]
        if join.kind in ("comma", "cross") and self.maybe(0.4):
            conds.append(self.key_pair() if self.maybe() else Cmp("<>", Col("a", "id"), Col("b", "id")))
        block = Block(self.items("a", "b"), join=join, where=self.shuffled(conds))
        return Query((block,), **self.wrapped(), **self.limits(0.4)), self.tables()

    def draw_guard(self):
        table = self.variant("a", "a", "b", "a", "b")
        data = self.tables(1, "su", table)
        bad = next(line for line in data[table] if _is_bad(line["s"]))
        k, number = Col(table, "k"), Col(table, "id")
        outside = self.variant("equal", "order", "null", "or", "in")
        if outside == "equal":
            guard = Cmp("<>", number, Const(bad["id"]))
        elif outside == "order":
            guard = Cmp(self.rng.choice("<>"), number, Const(bad["id"]))
        elif outside == "null":
            guard = IsNull(k, negated=bad["k"] is None)
        elif outside == "in":
            guard = In(number, (bad["id"],), negated=True)
        else:
            guard = Or(Cmp("=", number, Const(bad["id"])), self.test_of_cast(table))
        conds = [guard] + ([] if outside == "or" else [self.test_of_cast(table)])
        if self.maybe(0.4):
            conds.insert(self.rng.randint(0, len(conds)), self.safe(self.rng.choice("ab")))
        block = Block(self.items("a", "b"), join=self.join(), where=conjunction(conds))
        return Query((block,), **self.wrapped(), **self.limits(0.3)), data

    def draw_reverse(self):
        table = self.variant("a", "a", "b")
        data = self.tables(1, "su", table)
        bad = next(line for line in data[table] if _is_bad(line["s"]))
        number = Col(table, "id")
        guard = self.rng.choice(
            (
                Cmp("<", number, Const(bad["id"])),
                Cmp("<>", number, Const(bad["id"])),
                Not(In(number, (bad["id"],))),
            )
        )
        conds = [self.test_of_cast(table), guard]
        if self.variant(False, True):  # a condition that can move stands in front, and the row passes it
            conds.insert(0, self.safe(self.rng.choice("ab")))
        elif self.maybe(0.4):
            conds.append(self.safe(self.rng.choice("ab")))
        block = Block(self.items("a", "b"), join=self.join("comma", "cross"), where=conjunction(conds))
        return Query((block,), **self.wrapped(0.2), **self.limits(0.2)), data

    def draw_empty(self):
        side = self.variant("b", "a", "none")
        data = self.tables(1, "su", "a" if side != "a" else "b")
        if side != "none":
            data = {**data, side: ()}
        conds = [self.test_of_cast("a" if side != "a" else "b")]
        if side == "none":  # no row of `b` passes, though there are some
            conds.insert(0, Cmp("=", Col("b", "id"), Const(9)))
        elif self.maybe():
            conds.insert(self.rng.randint(0, 1), self.safe(self.rng.choice("ab")))
        block = Block(self.items("a", "b"), join=self.join(), where=conjunction(conds))
        return Query((block,), **self.wrapped(0.2), **self.limits(0.2)), data

    def draw_first(self):
        kind = self.variant("where", "items", "both", "json", "group")
        data = self.tables(self.rng.randint(1, 3))
        block = Block(self.items("a"), qualified=self.maybe(0.3))
        if kind == "where":
            join = self.join() if self.maybe() else None
            conds = [self.test_of_cast("a", "s"), self.another_test("a", "u")]
            if join and self.maybe():  # the errors are in different tables
                conds[0] = self.test_of_cast("b", "s")
                data = {"a": data["a"], "b": self.tables(1, of="b")["b"]}
            block = replace(block, join=join, where=self.shuffled(conds))
        elif kind == "items":
            block = replace(block, items=self.items("a", casts=1 + self.maybe(0.3), products=1))
        else:
            where = self.another_test("a", self.rng.choice("su"))
            block = replace(block, items=self.items("a", casts=1), where=where)
            # The columns fail in rows of their own, so the item may fail first though WHERE is first.
            rows = zip(self.tables(1, "s")["a"], self.tables(1, "u")["a"])
            data = {**data, "a": tuple(one.but(u=other["u"]) for one, other in rows)}
            if kind == "json":
                data = self.damaged(data, "a")
            if kind == "group":
                key = Col("a", "k")
                items = (Item(key, "g"), Item(Agg("sum", self.cast(Col("a", "s"))), "n"))
                other = self.product("a") if self.maybe(0.7) else self.cast(Col("a", "u"))
                having = Cmp(">", Agg("max", other), Const(0))
                block = replace(block, items=items, keys=(key,), having=having, where=None)
        return Query((block,), **self.limits(0.2)), data

    def grouped(self, join, aggs, having, where=None) -> Block:
        keys = [Col("a", "k")]
        if self.maybe(0.3):
            keys.append(Col("b", "id") if join else Col("a", "id"))
        items = [Item(key, alias) for key, alias in zip(self.rng.sample(keys, len(keys)), "gh")]
        items += [Item(agg, alias) for agg, alias in zip(aggs, "nm")]
        self.rng.shuffle(items)
        return Block(tuple(items), join=join, where=where, keys=tuple(keys), having=having)

    def key_test(self) -> Cond:
        """A condition on the key `a.k` that cannot fail."""
        while True:
            cond = self.safe("a")
            if all(node.name == "k" for node in nodes(cond) if isinstance(node, Col)):
                return cond

    def total_agg(self) -> Agg:
        return self.rng.choice(
            (Agg("count"), Agg("count", Col("a", "s")), Agg("min", Col("a", "u")), Agg("max", Col("a", "s")))
        )

    def draw_having(self):
        kind = self.variant("join", "plain", "count", "join", "order", "or", "where")
        join = self.join() if kind in ("join", "where") else None
        aggs = [self.total_agg() for _ in range(self.rng.randint(1, 2))]
        conds = [self.key_test()]
        if kind in ("count", "or") or self.maybe(0.3):
            conds.append(Cmp(self.rng.choice((">", ">=", "<")), Agg("count"), Const(self.rng.randint(1, 3))))
        if kind == "order":  # `<` can fail on other types, so nothing may move
            conds.append(Cmp("<", Col("a", "k"), Const(3)))
        having = Or(*conds) if kind == "or" else self.shuffled(conds)
        where = self.shuffled([self.safe("a"), self.safe("b")]) if kind == "where" else None
        block = self.grouped(join, aggs, having, where)
        return Query((block,), **self.wrapped(), **self.limits(0.3)), self.tables()

    def rejects(self, line) -> Cond:
        """A condition on the key that this row does not pass."""
        k, held = Col("a", "k"), line["k"]
        if held is None:
            return self.rng.choice((IsNull(k, True), Cmp("<>", k, Const(9)), In(k, (1, 2, 3))))
        return self.rng.choice((Cmp("<>", k, Const(held)), Not(In(k, (held,))), IsNull(k)))

    def draw_aggregate(self):
        kind = self.variant("sum", "having", "min", "text", "join", "text")
        data = self.tables(1)
        bad = next(line for line in data["a"] if _is_bad(line["s"]))
        join = self.join() if kind == "join" else None
        # Below the GROUP BY, the first of these would keep the error from being seen.
        having = [self.rejects(bad) if self.maybe(0.85) else self.key_test()]
        if kind == "having":  # one group after the other is tested, so earlier ones are printed
            aggs = [Agg("count"), self.total_agg()]
            having.insert(self.maybe(0.3), Cmp(">", self.cast(Agg("max", Col("a", "s"))), Const(0)))
        elif kind == "text":
            aggs = [Agg("sum", Col("a", self.rng.choice("su")), next(self.sites))]
            having = [self.rng.choice((Cmp("=", Col("a", "k"), Const(9)), In(Col("a", "k"), (8, 9))))]
        else:
            cast = self.product("a") if self.maybe(0.2) else self.cast(Col("a", self.rng.choice("su")))
            aggs = [Agg("sum" if kind != "min" else self.rng.choice(("min", "max", "count")), cast)]
            aggs += [self.total_agg()] * self.maybe(0.4)
        where = self.safe("a") if self.maybe(0.3) else None
        block = self.grouped(join, aggs, conjunction(having), where)
        return Query((block,), **self.wrapped(0.2), **self.limits(0.2)), data

    def union(self, casts=True, repeats=False) -> Query:
        """Rows of `a`, some of them alike, then of `b`, whose column is a cast."""
        columns = self.rng.randint(1, 2)
        names = self.rng.sample("vwxyz", columns)
        left = self.rng.sample([Col("a", "id"), Col("a", "k")], 2)[:columns]
        if repeats:
            names, columns, left = names[:1], 1, [Col("a", "k")]
        right = [self.cast(Col("b", "s")) if casts else Col("b", "id"), Col("b", "id")][:columns]
        others = names if self.maybe() else self.rng.sample("vwxyz", columns)  # the left names count
        return Query(
            (
                Block(tuple(map(Item, left, names)), "a", where=self.safe("a") if self.maybe(0.4) else None),
                Block(
                    tuple(map(Item, right, others)),
                    "b",
                    where=self.rng.choice((None, None, self.safe("b"), self.another_test("b", "u"))),
                ),
            )
        )

    def around_union(self, query, kind) -> Query:
        """What stands between the UNION and its LIMIT."""
        if kind in ("cte", "derived"):
            return replace(query, wrap=kind)
        if kind == "distinct":
            return replace(query, distinct=True)
        if kind == "filter":
            bound = Cmp(">=", Col("q", query.names[0]), Const(self.rng.randint(1, 3)))
            return replace(query, wrap=self.rng.choice(("cte", "derived")), outer_where=bound)
        return query

    def draw_union(self):
        kind = self.variant("plain", "distinct", "cte", "filter", "derived", "plain")
        query = self.around_union(self.union(repeats=kind == "distinct"), kind)
        offset = self.rng.choice((0, 0, 1, 2))
        return replace(query, limit=self.rng.randint(1, 6), offset=offset), self.tables(1, "su", "b")

    def draw_branch(self):
        kind = self.variant("plain", "derived", "distinct", "plain", "filter", "cte")
        query = self.around_union(self.union(repeats=kind == "distinct"), kind)
        if self.turn % 4 != 3:
            query = replace(query, limit=self.rng.randint(2, 11), offset=self.rng.choice((0, 0, 1)))
        return query, self.tables(1, "su", "b")

    def draw_stream(self):
        kind = self.variant("where", "items", "unknown", "guarded", "both")
        if kind == "unknown":
            return self.unknown()
        block = Block(self.items("a", casts=kind in ("items", "both")), qualified=self.maybe(0.3))
        conds = [self.another_test("a", "u")] if kind != "items" else []
        if kind == "guarded":  # the guard does not cover every bad row
            conds = [Or(self.safe("a", 0), conds[0])] if self.maybe() else [self.safe("a", 0), conds[0]]
        elif self.maybe(0.3):
            conds.append(self.safe("a"))
        query = Query((replace(block, where=conjunction(conds)),), **self.wrapped(), **self.limits(0.4))
        return query, self.tables(self.rng.randint(1, 2), self.rng.choice(("s", "u", "su")))

    def unknown(self) -> Tuple[Query, Data]:
        """NULL in front of a CAST does not stop AND, so a row that does not pass fails."""
        data = self.tables(1, "s")
        rows = [line.but(k=None) if _is_bad(line["s"]) else line for line in data["a"]]
        k = Col("a", "k")
        front = self.rng.choice(
            (Cmp("=", k, Const(1)), Cmp("<>", k, Const(2)), In(k, (1, 2)), In(k, (3,), True))
        )
        conds = [front, self.test_of_cast("a", "s")]
        block = Block(
            self.items("a", "b"), join=self.join("comma", "cross", "left"), where=conjunction(conds)
        )
        return Query((block,), **self.wrapped(0.2), **self.limits(0.2)), {**data, "a": tuple(rows)}

    def draw_sort(self):
        kind = self.variant("union", "plain", "top", "join")
        if kind == "union":
            query = replace(self.union(), limit=self.rng.randint(1, 6))
            return self.order(query), self.tables(1, "su", "b")
        join = self.join() if kind == "join" else None
        conds = [self.another_test("a", "s")] + [self.safe("a")] * self.maybe(0.4)
        block = Block(self.items(*("ab" if join else "a")), join=join, where=self.shuffled(conds))
        query = Query((block,), **self.wrapped(), **self.limits(1 if kind == "top" else 0.3))
        return self.order(query), self.tables(1)

    def reader(self, kind) -> Tuple[Query, Data]:
        """A query without a CAST over a table with a line that cannot be read."""
        data = self.tables()
        if kind in ("left", "right"):
            conds = [self.safe(self.rng.choice("ab"))] * self.maybe(0.6)
            block = Block(self.items("a", "b"), join=self.join(), where=conjunction(conds))
            return Query((block,), **self.wrapped(0.2)), self.damaged(data, "a" if kind == "left" else "b")
        if kind == "union":
            table = self.rng.choice("ab")
            return self.around_union(
                self.union(casts=False), self.rng.choice(("plain", "cte"))
            ), self.damaged(data, table)
        where = self.rng.choice((None, self.safe("a"), self.test_of_cast("a")))
        block = Block(self.items("a"), where=where, qualified=self.maybe(0.3))
        return Query((block,), **self.wrapped(0.2)), self.damaged(data, "a")

    def draw_limit(self):
        query, data = self.reader(self.variant("plain", "left", "union", "zero"))
        limit = 0 if self.turn % 4 == 3 else self.rng.randint(1, 5)
        return replace(query, limit=limit, offset=self.rng.choice((0, 0, 1))), data

    def draw_read(self):
        kind = self.variant("plain", "left", "union", "right", "group", "sort")
        query, data = self.reader(kind)
        if kind == "group":
            key = Col("a", "k")
            block = Block((Item(key, "g"), Item(Agg("count"), "n")), keys=(key,), having=self.key_test())
            query = Query((block,))
        elif kind == "sort":
            query = self.order(query)
        return replace(query, **self.limits(0.4)), data


def generate(seed: int, index: int) -> Case:
    """The same case for the same seed and index, whatever else is generated."""
    names = list(SCENARIOS)
    scenario, turn = names[index % len(names)], index // len(names)
    rng = random.Random(f"optimizer-error/{seed}/{index}")
    for redraws in range(MAX_DRAWS):
        draw = _Draw(rng, turn)
        query, data = getattr(draw, f"draw_{scenario}")()
        if query.limit and not query.order and draw.maybe(0.6):
            query = draw.near_the_error(query, data)
        try:
            return make_case(seed, index, scenario, query, data, redraws)
        except Invalid:
            continue
    raise GenerationError(f"seed {seed} index {index} ({scenario}): no case in {MAX_DRAWS} draws")


def boundary(query: Query, data: Data) -> Optional[str]:
    """Where the first error stands from the last row that LIMIT asks for."""
    if not query.limit or run(_unlimited(query), data).fault is None:
        return None
    if run(query, data).fault is None:
        next_row = replace(query, limit=query.limit + 1)
        return "error just after the limit" if run(next_row, data).fault else "error far after the limit"
    before = replace(query, limit=query.limit - 1)
    return "error before the limit" if query.limit > 1 and run(before, data).fault else "error at the limit"


def features(case: Case) -> List[str]:
    """What a run has covered, by name."""
    query, found = case.query, []
    seen = run(query, case.data)
    found.append("no error" if seen.fault is None else f"{seen.fault[0]} error")
    try:
        after = run(*_repaired(query, case.data, seen.fault)).fault if seen.fault else None
    except Invalid:  # ORDER BY cannot compare what the query without the error returns
        after = None
    if after and after[0] != seen.fault[0]:
        found.append(f"{seen.fault[0]} error before {after[0]} error")
    if seen.fault and seen.rows:
        found.append("rows before the error")
    if not seen.rows:
        found.append("no rows")
    rows = [tuple(row.items()) for row in seen.rows]
    found += ["repeated rows"] * (len(set(rows)) < len(rows))
    found += [f"{block.join.kind} join" for block in query.branches if block.join]
    found += [f"empty {table}" for table in TABLES if not case.data[table]]
    found += [name for kind, name in ((Or, "or"), (Not, "not"), (IsNull, "is null")) if _has(query, kind)]
    if len(query.branches) == 2:
        found.append("union" if query.distinct else "union all")
    found += [name for name in ("wrap", "order", "offset") if getattr(query, name)]
    found += ["limit"] * (query.limit is not None)
    where = boundary(query, case.data)
    return found + [where] * bool(where)


def _has(query, kind):
    return any(isinstance(node, kind) for node in nodes(query))
