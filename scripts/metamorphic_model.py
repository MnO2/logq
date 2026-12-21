"""Pairs of equivalent grouped queries, and their answers worked out from the input rows.

A query is a small tree. SQL text is only ever rendered from it, a relation changes named nodes of
it, and `answer` groups and sorts the rows itself. So the expected rows come from the data and from
the rules below, never from an engine, from the other query of the pair or from another pipeline.

What a bare name means in a SELECT item of a block that groups rows, first match first:

  1. a name that GROUP BY gives a key                  GROUP BY o.p AS p
  2. a key that is a column of that name               GROUP BY id
  3. an alias that SELECT gives a key                  SELECT id AS a, a + 1 AS r
  4. the last name of the path of exactly one key      GROUP BY o.p, read as p

An item is an alias of a key only if it returns the key as 1 or 2 names it, or by its path. ORDER BY
reads a name that is a whole sort key from the output columns first, then as above without 3.

Only what these rules define is generated: small integers, named items, distinct output names, one
table, and an ORDER BY that covers every key. Requires Python 3.9+.
"""

import json
import random
from dataclasses import dataclass, field, replace
from typing import ClassVar, Dict, FrozenSet, List, Optional, Tuple, Union

TABLE = "it"
Path = Tuple[str, ...]


class Invalid(ValueError):
    """The query, or the transformation of it, is outside the rules above."""


class GenerationError(RuntimeError):
    """No valid case within MAX_DRAWS."""


@dataclass(frozen=True)
class Field:
    """A path into a row of the input. `site` tells one mention of a path from another."""

    path: Path
    site: int
    qualified: bool = False


@dataclass(frozen=True)
class Name:
    """A name that the query itself defines: an alias, or the implied name of a key."""

    text: str


@dataclass(frozen=True)
class Const:
    value: int


@dataclass(frozen=True)
class Arith:
    op: str
    left: "Expr"
    right: "Expr"


@dataclass(frozen=True)
class Aggregate:
    function: str
    argument: Optional[Field] = None  # count(*)


Expr = Union[Field, Name, Const, Arith, Aggregate]


@dataclass(frozen=True)
class Item:
    expr: Expr
    alias: str


@dataclass(frozen=True)
class Key:
    field: Field
    as_name: Optional[str] = None


@dataclass(frozen=True)
class Term:
    expr: Union[Field, Name]
    descending: bool = False


@dataclass(frozen=True)
class Query:
    items: Tuple[Item, ...]
    keys: Tuple[Key, ...]
    order: Tuple[Term, ...]
    table_alias: Optional[str] = None

    @property
    def qualifier(self) -> str:
        return self.table_alias or TABLE

    @property
    def aliases(self) -> Tuple[str, ...]:
        return tuple(item.alias for item in self.items)

    @property
    def key_paths(self) -> Tuple[Path, ...]:
        return tuple(key.field.path for key in self.keys)


# --- Rendering ---------------------------------------------------------------------------------


def _expr_tokens(query, expr, nested=False):
    if isinstance(expr, Field):
        path = (query.qualifier, *expr.path) if expr.qualified else expr.path
        for index, part in enumerate(path):
            if index:
                yield "text", "."
            yield "name", part
    elif isinstance(expr, Name):
        yield "name", expr.text
    elif isinstance(expr, Const):
        yield "number", str(expr.value)
    elif isinstance(expr, Aggregate):
        yield "text", expr.function + "("
        if expr.argument is None:
            yield "text", "*"
        else:
            yield from _expr_tokens(query, expr.argument)
        yield "text", ")"
    else:
        yield "text", "(" if nested else ""
        yield from _expr_tokens(query, expr.left, True)
        yield "text", f" {expr.op} "
        yield from _expr_tokens(query, expr.right, True)
        yield "text", ")" if nested else ""


def tokens(query):
    """The query as (kind, spelling): `name` and `number` tokens, and `text` for all else."""
    for index, item in enumerate(query.items):
        yield "text", ", " if index else "select "
        yield from _expr_tokens(query, item.expr)
        yield "text", " as "
        yield "name", item.alias
    yield "text", " from "
    yield "name", TABLE
    if query.table_alias:
        yield "text", " as "
        yield "name", query.table_alias
    for index, key in enumerate(query.keys):
        yield "text", ", " if index else " group by "
        yield from _expr_tokens(query, key.field)
        if key.as_name:
            yield "text", " as "
            yield "name", key.as_name
    for index, term in enumerate(query.order):
        yield "text", ", " if index else " order by "
        yield from _expr_tokens(query, term.expr)
        if term.descending:
            yield "text", " desc"


def render(query: Query) -> str:
    return "".join(spelling for _, spelling in tokens(query))


def structure(base: Query, variant: Query) -> str:
    """The pair without spelling and constants. Names that are equal in the pair stay equal."""
    numbers: Dict[str, int] = {}
    parts = []
    for query in (base, variant):
        for kind, spelling in tokens(query):
            if kind == "name":
                spelling = f"n{numbers.setdefault(spelling, len(numbers))}"
            elif kind == "number":
                spelling = "#"
            parts.append(spelling)
        parts.append("\n")
    return "".join(parts)


# --- What names mean ---------------------------------------------------------------------------


def expr_parts(expr):
    """The expression and all that it is made of."""
    yield expr
    if isinstance(expr, Arith):
        yield from expr_parts(expr.left)
        yield from expr_parts(expr.right)
    elif isinstance(expr, Aggregate) and expr.argument is not None:
        yield expr.argument


def fields(query):
    """Every mention of a path into the input."""
    exprs = [item.expr for item in query.items] + [term.expr for term in query.order]
    exprs += [key.field for key in query.keys]
    return [part for expr in exprs for part in expr_parts(expr) if isinstance(part, Field)]


def names_read(query):
    """The names that SELECT items read, without what an aggregate reads."""
    parts = (part for item in query.items for part in expr_parts(item.expr))
    return [part.text for part in parts if isinstance(part, Name)]


def key_itself(query: Query, expr: Expr) -> Optional[Path]:
    """The key that an item returns as it is, so that its alias is a name of the key."""
    if isinstance(expr, Field):
        return expr.path if expr.path in query.key_paths else None
    if isinstance(expr, Name):
        for key in query.keys:
            if key.as_name == expr.text:
                return key.field.path
        return (expr.text,) if (expr.text,) in query.key_paths else None
    return None


def aliased_key(query: Query, name: str) -> Optional[Path]:
    """The key that has the alias `name` in SELECT."""
    for item in query.items:
        if item.alias == name:
            return key_itself(query, item.expr)
    return None


def _implied_key(query, name):
    ending = [key for key in query.keys if key.as_name is None and key.field.path[-1] == name]
    return ending[0].field.path if len(ending) == 1 else None


def read_name(query: Query, name: str) -> Tuple[str, Path]:
    """The rule that gives `name` its meaning in a SELECT item, and the key that it is."""
    for key in query.keys:
        if key.as_name == name:
            return "GROUP BY name", key.field.path
    if (name,) in query.key_paths:
        return "path", (name,)
    aliased = aliased_key(query, name)
    if aliased is not None:
        return "alias", aliased
    implied = _implied_key(query, name)
    if implied is not None:
        return "implied name", implied
    raise Invalid(f"no key is called {name}")


def meaning(query: Query, expr: Expr):
    """A SELECT item as a tree over key paths, without any name that the query defines."""
    if isinstance(expr, Field):
        if expr.path not in query.key_paths:
            raise Invalid(f"{expr.path} is not a key")
        return "key", expr.path
    if isinstance(expr, Name):
        return "key", read_name(query, expr.text)[1]
    if isinstance(expr, Const):
        return "const", expr.value
    if isinstance(expr, Aggregate):
        return expr.function, expr.argument and expr.argument.path
    return expr.op, meaning(query, expr.left), meaning(query, expr.right)


def sort_meaning(query: Query, expr: Union[Field, Name]):
    """What ORDER BY sorts by if `expr` is a whole sort key."""
    name = expr.text if isinstance(expr, Name) else None
    if isinstance(expr, Field) and not expr.qualified and len(expr.path) == 1:
        name = expr.path[0]
    if name is None:
        return meaning(query, expr)
    for item in query.items:
        if item.alias == name:
            return meaning(query, item.expr)
    return "key", read_name(query, name)[1]


def validate(query: Query) -> None:
    """Refuse a query in which a name could mean something that the rules do not say."""

    def distinct(values, what):
        if len(set(values)) != len(values):
            raise Invalid(f"{what} are not distinct")

    as_names = [key.as_name for key in query.keys if key.as_name]
    distinct(query.aliases, "output names")
    distinct(query.key_paths, "keys")
    distinct(as_names, "GROUP BY names")
    if not query.items or not query.keys:
        raise Invalid("nothing is selected or grouped")
    roots = {mention.path[0] for mention in fields(query)}
    # A name of the query beside an input column of that name, other than that column itself, would
    # make the bare name depend on what the planner takes for a column of the input.
    for item in query.items:
        if item.alias in roots and key_itself(query, item.expr) != (item.alias,):
            raise Invalid(f"alias {item.alias} hides an input column")
    for key in query.keys:
        if key.as_name in roots and key.field.path != (key.as_name,):
            raise Invalid(f"GROUP BY name {key.as_name} hides an input column")
    used = {part for mention in fields(query) for part in mention.path}
    if query.qualifier in used | set(query.aliases) | set(as_names):
        raise Invalid(f"{query.qualifier} is a table and something else")


# --- Answers -----------------------------------------------------------------------------------


def value(row: dict, path: Path) -> int:
    for part in path:
        row = row[part]
    return row


def numbers(row: dict) -> List[int]:
    return [n for v in row.values() for n in (numbers(v) if isinstance(v, dict) else [v])]


ARITHMETIC = {"+": lambda a, b: a + b, "-": lambda a, b: a - b, "*": lambda a, b: a * b}
AGGREGATES = {"sum": sum, "min": min, "max": max}


def _evaluate(tree, key_values, rows):
    kind = tree[0]
    if kind == "key":
        return key_values[tree[1]]
    if kind == "const":
        return tree[1]
    if kind == "count":
        return len(rows)
    if kind in AGGREGATES:
        return AGGREGATES[kind](value(row, tree[1]) for row in rows)
    return ARITHMETIC[kind](*(_evaluate(side, key_values, rows) for side in tree[1:]))


def check_order(query: Query) -> None:
    """Refuse an ORDER BY that leaves ties: the order of the rows would not be defined."""
    sorted_by = {sort_meaning(query, term.expr) for term in query.order}
    if not {("key", path) for path in query.key_paths} <= sorted_by:
        raise Invalid("ORDER BY does not cover every key")


def answer(query: Query, rows) -> List[dict]:
    """The rows that the query returns, in order, from the input rows alone."""
    validate(query)
    check_order(query)
    items = [(item.alias, meaning(query, item.expr)) for item in query.items]
    order = [(sort_meaning(query, term.expr), term.descending) for term in query.order]
    groups: Dict[tuple, list] = {}
    for row in rows:
        groups.setdefault(tuple(value(row, path) for path in query.key_paths), []).append(row)
    found = []
    for group, members in groups.items():
        key_values = dict(zip(query.key_paths, group))
        sort_key = [_evaluate(tree, key_values, members) * (-1 if desc else 1) for tree, desc in order]
        found.append((sort_key, {name: _evaluate(tree, key_values, members) for name, tree in items}))
    found.sort(key=lambda entry: entry[0])
    return [row for _, row in found]


# --- Relations ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class PermuteItems:
    """Put the SELECT items in another order."""

    order: Path
    relation: ClassVar[str] = "permute-items"
    precondition: ClassVar[str] = (
        "Output names are distinct, no clause counts positions, and every item is deterministic."
        " The columns change their order, the rows stay."
    )

    def apply(self, query: Query) -> Query:
        return replace(query, items=tuple(sorted(query.items, key=lambda i: self.order.index(i.alias))))


@dataclass(frozen=True)
class AddAlias:
    """Return a key once more, under a new name, before the first item that is in `followers`."""

    alias: str
    field: Field
    followers: Path
    relation: ClassVar[str] = "add-key-alias"
    precondition: ClassVar[str] = (
        "The key is returned already, and nothing in the query reads or defines the new name."
        " The new column equals the one that returned the key, the others stay."
    )

    def apply(self, query: Query) -> Query:
        places = [i for i, item in enumerate(query.items) if item.alias in self.followers]
        at = places[0] if places else len(query.items)
        added = (Item(self.field, self.alias),)
        return replace(query, items=query.items[:at] + added + query.items[at:])


@dataclass(frozen=True)
class RenameTable:
    """Give the table another alias, in FROM and in every path that it qualifies."""

    table_alias: str
    relation: ClassVar[str] = "rename-table"
    precondition: ClassVar[str] = (
        "The new name is no column, path part, alias or GROUP BY name of the query. The result stays."
    )

    def apply(self, query: Query) -> Query:
        return replace(query, table_alias=self.table_alias)


@dataclass(frozen=True)
class QualifyPaths:
    """Write the table before some paths that stand without it."""

    sites: FrozenSet[int]
    relation: ClassVar[str] = "qualify-paths"
    precondition: ClassVar[str] = (
        "There is one table, no column has its name, and only paths into the input are qualified,"
        " never a name that the query defines. The result stays."
    )

    def apply(self, query: Query) -> Query:
        def qualify(expr):
            if isinstance(expr, Field):
                return replace(expr, qualified=expr.qualified or expr.site in self.sites)
            if isinstance(expr, Arith):
                return replace(expr, left=qualify(expr.left), right=qualify(expr.right))
            if isinstance(expr, Aggregate) and expr.argument is not None:
                return replace(expr, argument=qualify(expr.argument))
            return expr

        return replace(
            query,
            items=tuple(replace(item, expr=qualify(item.expr)) for item in query.items),
            keys=tuple(replace(key, field=qualify(key.field)) for key in query.keys),
            order=tuple(replace(term, expr=qualify(term.expr)) for term in query.order),
        )


@dataclass(frozen=True)
class PermuteKeys:
    """Put the GROUP BY keys in another order."""

    order: Tuple[Path, ...]
    relation: ClassVar[str] = "permute-keys"
    precondition: ClassVar[str] = (
        "The keys are distinct, no name belongs to two of them, and ORDER BY covers all."
        " The groups and the result stay."
    )

    def apply(self, query: Query) -> Query:
        return replace(query, keys=tuple(sorted(query.keys, key=lambda k: self.order.index(k.field.path))))


Change = Union[PermuteItems, AddAlias, RenameTable, QualifyPaths, PermuteKeys]

# Which situation a pair is about, and the relation that makes it.
SCENARIOS = {
    "permute": "permute-items",
    "duplicate": "add-key-alias",
    "qualified": "add-key-alias",
    "explicit": "permute-items",
    "rename": "rename-table",
    "path": "qualify-paths",
    "keys": "permute-keys",
}


def _aliases_of(query, path):
    return [item.alias for item in query.items if key_itself(query, item.expr) == path]


def _require(condition, message):
    if not condition:
        raise Invalid(message)


def _check_clash(scenario, base, variant, rows):
    """An item reads a name that two keys go by, and the pair swaps the aliases of one of them."""
    readings = {name: read_name(base, name) for name in names_read(base)}
    rule = "alias" if scenario == "permute" else "GROUP BY name"
    for name, (tier, path) in readings.items():
        if tier != rule:
            continue
        if scenario == "permute":
            other = _implied_key(base, name)
            first = _aliases_of(base, path)[0] != _aliases_of(variant, path)[0]
        else:
            other, first = aliased_key(base, name), True
        if first and other not in (None, path):
            _require(
                all(value(row, path) != value(row, other) for row in rows),
                f"the two meanings of {name} have one value",
            )
            break
    else:
        raise Invalid("no name is read that two keys go by")
    if scenario == "explicit":
        _require(all(tier != "alias" for tier, _ in readings.values()), "an item reads an alias")


def _check_scenario(scenario, base, change, variant, rows):
    _require(change.relation == SCENARIOS[scenario], f"{scenario} is not made by {change.relation}")
    if scenario in ("permute", "explicit"):
        _check_clash(scenario, base, variant, rows)
    elif scenario in ("duplicate", "qualified"):
        path = change.field.path
        _require(("alias", path) in [read_name(base, n) for n in names_read(base)], "no item reads an alias")
        key = next(key for key in base.keys if key.field.path == path)
        _require(key.field.qualified == (scenario == "qualified"), f"the key is not {scenario}")
    elif scenario == "rename":
        _require(base.table_alias and any(f.qualified for f in fields(base)), "nothing to rename")


@dataclass(frozen=True)
class Case:
    """Two queries that have to agree, and the rows that they read."""

    seed: int
    index: int
    scenario: str
    base: Query
    change: Change
    variant: Query
    rows: Tuple[dict, ...]
    answers: Tuple[List[dict], List[dict]] = field(repr=False)
    column_map: Tuple[Tuple[str, str], ...]  # column of the base, column of the variant
    added: Tuple[Tuple[str, str], ...]  # column of the variant, column of the base with its values
    redraws: int = 0

    @property
    def relation(self) -> str:
        return self.change.relation

    @property
    def precondition(self) -> str:
        return self.change.precondition

    @property
    def structure(self) -> str:
        return structure(self.base, self.variant)

    @property
    def jsonl(self) -> str:
        return "".join(json.dumps(row) + "\n" for row in self.rows)

    def query(self, side: str) -> Query:
        return {"base": self.base, "variant": self.variant}[side]

    def sql(self, side: str) -> str:
        return render(self.query(side))

    def expected(self, side: str) -> List[dict]:
        return self.answers[("base", "variant").index(side)]


def make_case(seed, index, scenario, base, change, rows, redraws=0) -> Case:
    """Transform `base` and work out both answers, or raise Invalid if a precondition does not hold."""
    _require(rows, "no rows")
    validate(base)
    variant = change.apply(base)
    validate(variant)
    _require(variant != base, "nothing is changed")
    added = ()
    if isinstance(change, AddAlias):
        holders = _aliases_of(base, change.field.path)
        _require(holders, "the key is not returned yet")
        added = ((change.alias, holders[0]),)
    # What is there before means the same after, name by name.
    after = {item.alias: meaning(variant, item.expr) for item in variant.items}
    before = {item.alias: meaning(base, item.expr) for item in base.items}
    _require(all(after[alias] == tree for alias, tree in before.items()), "an item changes its meaning")
    _require(
        [sort_meaning(base, t.expr) for t in base.order]
        == [sort_meaning(variant, t.expr) for t in variant.order],
        "a sort key changes its meaning",
    )
    _check_scenario(scenario, base, change, variant, rows)
    answers = (answer(base, rows), answer(variant, rows))
    column_map = tuple((alias, alias) for alias in base.aliases)
    new = dict(added)
    if [{**row, **{z: row[a] for z, a in new.items()}} for row in answers[0]] != answers[1]:
        raise AssertionError(f"the two answers disagree: {render(base)} / {render(variant)}")
    return Case(
        seed, index, scenario, base, change, variant, tuple(rows), answers, column_map, added, redraws
    )


# --- Random cases ------------------------------------------------------------------------------

MAX_DRAWS = 200
# No name is a keyword or a function of logq. The pools only share names that are meant to clash.
ROOTS = ("id", "uid", "code", "shard")
OBJECTS = ("o", "doc", "meta", "req")
INNER = ("sub", "ext")
LEAVES = ("p", "q", "lvl", "kind", "id")
MEASURES = ("v", "bytes")
ALIASES = ("a", "b", "c", "d", "e", "f", "g", "h", "w", "x", "y", "z", "alpha", "beta", "gamma")
TABLES = ("t", "u", "src", "tbl", "s1")
VALUES = range(-50, 51)


class _Draw:
    """The random choices of one query and its rows."""

    def __init__(self, rng, scenario):
        self.rng = rng
        self.scenario = scenario
        self.site = 0
        self.taken = set()

    def chance(self, probability):
        return self.rng.random() < probability

    def field(self, path):
        self.site += 1
        return Field(path, self.site, self.chance(self.qualified))

    def fresh(self):
        name = self.rng.choice([name for name in ALIASES if name not in self.taken])
        self.taken.add(name)
        return name

    def alias(self, clashes, probability):
        """A new name, or one of `clashes`: names that mean something else already."""
        free = [name for name in clashes if name not in self.taken]
        if free and self.chance(probability):
            name = self.rng.choice(free)
            self.taken.add(name)
            return name
        return self.fresh()

    def paths(self):
        """The main key first. It has several values of the others beside each of its own."""
        rng, scenario = self.rng, self.scenario
        needs_two = scenario in ("permute", "explicit", "keys")
        count = rng.choice((2, 2, 3) if needs_two else (1, 2, 2, 3))
        roots, objects = rng.sample(ROOTS, count), rng.sample(OBJECTS, 2)
        found = []
        for index in range(count):
            nested = index == 1 if scenario in ("permute", "explicit") and index < 2 else self.chance(0.5)
            path = (roots[index],)
            while nested and (len(path) == 1 or path in found):
                inner = (rng.choice(INNER),) if self.chance(0.2) else ()
                path = (rng.choice(objects), *inner, rng.choice(LEAVES))
            found.append(path)
        return found

    def query(self):
        rng, scenario = self.rng, self.scenario
        self.qualified = 0.0
        table_alias = None
        if scenario == "rename" or self.chance(0.4):
            table_alias = rng.choice(TABLES)
        if scenario != "duplicate":
            self.qualified = {"rename": 0.7, "path": 0.3}.get(scenario, rng.choice((0.0, 0.5)))
        paths = self.paths()
        main, others = paths[0], paths[1:]
        roots = {path[0] for path in paths}
        leaves = [path[-1] for path in paths if len(path) > 1 and path[-1] not in roots]
        clash = others[0][-1] if scenario in ("permute", "explicit") else None
        if clash:
            _require(clash in leaves, "the clash would hide an input column")
            self.taken.add(clash)

        # GROUP BY
        keys = []
        for path in paths:
            as_name = None
            if clash and path == others[0]:
                as_name = clash if scenario == "explicit" else None
            elif self.chance(0.2):
                as_name = self.alias([path[-1]] if path[-1] in leaves else [], 0.5)
            key = Key(self.field(path), as_name)
            if path == main and scenario == "qualified":
                key = replace(key, field=replace(key.field, qualified=True))
            keys.append(key)

        # The items that return a key
        items = []
        for key in keys:
            path = key.field.path
            if path == main:
                count = rng.randint(2 if scenario == "permute" else 1, 3)
            else:
                count = rng.choice((0, 0, 1, 1, 1, 2))
            for number in range(count):
                if path == main and clash and number == 0:
                    alias = clash
                elif path == main and len(path) == 1 and path[0] not in self.taken and self.chance(0.1):
                    alias = path[0]
                    self.taken.add(alias)
                else:
                    alias = self.alias(leaves, 0.25)
                by_name = key.as_name and self.chance(0.3)
                items.append(Item(Name(key.as_name) if by_name else self.field(path), alias))
        aliased = Query(tuple(items), tuple(keys), (), table_alias)

        # The items that read one
        def readable(name):
            try:
                tier, _ = read_name(aliased, name)
            except Invalid:
                return False
            return scenario != "explicit" or tier != "alias"

        as_names = [key.as_name for key in keys if key.as_name]
        names = sorted(filter(readable, {*aliased.aliases, *as_names, *leaves}))
        needed = [clash] if clash else []
        if scenario in ("duplicate", "qualified"):
            needed = [
                rng.choice([name for name in names if read_name(aliased, name) == ("alias", main)] or names)
            ]
        for number in range(rng.randint(1, 3)):
            source = self.read(names, paths)
            if number < len(needed):
                source = Name(needed[number])
            expr = self.compute(source, names, paths)
            if key_itself(aliased, expr):  # not one more alias of the key
                expr = Arith("+", expr, Const(1))
            items.append(Item(expr, self.alias(leaves, 0.1)))
        measure = rng.choice(MEASURES)
        for function in rng.sample(("count", "sum", "min", "max"), rng.choice((0, 0, 1, 1, 2))):
            argument = None if function == "count" else self.field((measure,))
            items.append(Item(Aggregate(function, argument), self.fresh()))

        rng.shuffle(items)
        rng.shuffle(keys)
        query = Query(tuple(items), tuple(keys), (), table_alias)
        return main, measure, replace(query, order=self.order(query))

    def read(self, names, paths):
        if names and self.chance(0.8):
            return Name(self.rng.choice(names))
        return self.field(self.rng.choice(paths))

    def compute(self, source, names, paths):
        def const():
            return Const(self.rng.randint(1, 9))

        op, form = self.rng.choice("+-*"), self.rng.randrange(8)
        if form == 0:
            return source
        if form == 1:
            return Arith(op, const(), source)
        if form == 2:
            return Arith(op, Arith("+", source, const()), const())
        if form == 3:
            return Arith(op, source, self.read(names, paths))
        return Arith(op, source, const())

    def order(self, query):
        rng, terms = self.rng, []
        as_names = [key.as_name for key in query.keys if key.as_name]
        for path in query.key_paths:
            spellings = []
            for name in sorted({*query.aliases, *as_names, path[-1]}):
                try:
                    if sort_meaning(query, Name(name)) == ("key", path):
                        spellings.append(Name(name))
                except Invalid:
                    pass
            expr = rng.choice(spellings) if spellings and self.chance(0.5) else self.field(path)
            terms.append(Term(expr, self.chance(0.35)))
        rng.shuffle(terms)
        computed = [i.alias for i in query.items if key_itself(query, i.expr) is None]
        if computed and self.chance(0.25):
            terms.insert(0, Term(Name(rng.choice(computed)), self.chance(0.35)))
        return tuple(terms)

    def change(self, query, main):
        rng, scenario = self.rng, self.scenario

        def shuffled(values):
            values = list(values)
            rng.shuffle(values)
            return tuple(values)

        if scenario in ("permute", "explicit"):
            return PermuteItems(shuffled(query.aliases))
        if scenario in ("duplicate", "qualified"):
            leaves = [path[-1] for path in query.key_paths if len(path) > 1]
            followers = query.aliases[rng.randint(0, len(query.items)) :]
            return AddAlias(self.alias(leaves, 0.15), self.field(main), followers)
        if scenario == "rename":
            return RenameTable(rng.choice([name for name in TABLES if name != query.table_alias]))
        if scenario == "path":
            bare = [mention.site for mention in fields(query) if not mention.qualified]
            return QualifyPaths(frozenset(rng.sample(bare, rng.randint(1, len(bare))) if bare else ()))
        return PermuteKeys(shuffled(query.key_paths))

    def rows(self, query, main, measure, change):
        """Rows in which each wrong reading of a name has another value than the right one."""
        rng = self.rng
        paths = [main] + sorted(path for path in query.key_paths if path != main)
        groups = [()]
        for depth in range(len(paths)):
            longer = []
            for number, group in enumerate(groups):
                count = rng.randint(2, 4) if depth == 0 else rng.randint(1, 3 if depth == 1 else 2)
                if depth and number == 0:
                    count = max(count, 2)
                free = [n for n in VALUES if n not in group]
                longer += [(*group, n) for n in rng.sample(free, count)]
            groups = longer
        roots = {path[0] for path in paths} | {measure}
        others = [f.path[0] for f in fields(query)]
        clashing = {*query.aliases, *(key.as_name for key in query.keys if key.as_name)}
        clashing |= {path[-1] for path in paths}
        clashing |= {change.alias} if isinstance(change, AddAlias) else set()
        decoys = sorted(clashing - roots - set(others)) if self.chance(0.5) else []
        layout = [*paths, (measure,), *((name,) for name in decoys)]
        rng.shuffle(layout)
        rows = []
        for number, group in enumerate(groups):
            for _ in range(max(rng.randint(1, 3), 2 if number == 0 else 1)):
                held = dict(zip(paths, group))
                row: dict = {}
                for path in layout:
                    at = row
                    for part in path[:-1]:
                        at = at.setdefault(part, {})
                    if path not in held:
                        held[path] = rng.choice([n for n in VALUES if n not in group])
                    at[path[-1]] = held[path]
                rows.append(row)
        rng.shuffle(rows)
        return rows


def generate(seed: int, index: int) -> Case:
    """The case `index` of `seed`. It depends on nothing else, so any case can be made alone."""
    scenario = list(SCENARIOS)[index % len(SCENARIOS)]
    rng = random.Random(f"{seed}/{index}")
    reason = None
    for redraws in range(MAX_DRAWS):
        draw = _Draw(rng, scenario)
        try:
            main, measure, base = draw.query()
            change = draw.change(base, main)
            rows = draw.rows(base, main, measure, change)
            return make_case(seed, index, scenario, base, change, rows, redraws)
        except Invalid as exc:
            reason = exc
    raise GenerationError(f"{scenario} seed={seed} index={index}: {MAX_DRAWS} draws, last: {reason}")


def features(case: Case) -> List[str]:
    """What the pair exercises, for coverage counts."""
    query = case.base
    found = {f"keys={len(query.keys)}"}
    found.add(f"aliases={max(len(_aliases_of(query, path)) for path in query.key_paths)}")
    found |= {f"reads {read_name(query, name)[0]}" for name in names_read(query)}
    computed = [i.expr for i in query.items if key_itself(query, i.expr) is None]
    if any(isinstance(p, Field) for e in computed if not isinstance(e, Aggregate) for p in expr_parts(e)):
        found.add("reads path")
    nested = [path for path in query.key_paths if len(path) > 1]
    names = {*query.aliases, *(key.as_name for key in query.keys if key.as_name)}
    names |= {alias for alias, _ in case.added}
    for feature, holds in (
        ("qualified path", any(f.qualified for f in fields(query))),
        ("GROUP BY ... AS", any(key.as_name for key in query.keys)),
        ("key not returned", any(not _aliases_of(query, path) for path in query.key_paths)),
        ("aggregate", any(isinstance(item.expr, Aggregate) for item in query.items)),
        ("descending", any(term.descending for term in query.order)),
        ("sorted by a computed column", len(query.order) > len(query.keys)),
        ("input field named like an alias", names & set(case.rows[0]) - {f.path[0] for f in fields(query)}),
        (
            "alias named like another key's path",
            any(
                path[-1] == a and aliased_key(case.variant, a) not in (None, path)
                for a in names
                for path in nested
            ),
        ),
    ):
        if holds:
            found.add(feature)
    return sorted(found)
