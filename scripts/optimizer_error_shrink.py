"""Make a failing case smaller, as long as it fails in the same way.

A candidate is a case like any other: its SQL is rendered again, so every CAST has a new column, its
answer is worked out again from the lines that are left, and it still has to be a case of its scenario.
It is accepted only if it has the signature of the original: the same kind of failure in the same modes
and masks, the same kind of expected error, and the same rules that rewrite it. Requires Python 3.9+.
"""

import json
from dataclasses import dataclass, fields, is_dataclass, replace
from typing import Callable, Iterator, Tuple

from optimizer_error_model import (
    TABLES,
    And,
    Arith,
    Block,
    Case,
    Col,
    Const,
    Damaged,
    In,
    Invalid,
    Not,
    Or,
    Product,
    Query,
    Row,
    make_case,
    nodes,
)


@dataclass(frozen=True)
class Reduction:
    case: Case
    attempts: int  # candidates that were run
    accepted: int
    complete: bool  # nothing smaller is left to try


def size(case: Case) -> Tuple[int, int]:
    """Every accepted step makes this smaller, so shrinking ends."""
    lines = [line for table in TABLES for line in case.data[table]]
    held = [value for line in lines if isinstance(line, Row) for _, value in line.held]
    parts = len(list(nodes(case.query))) + len(case.query.order) + sum(not part for part in case.query.names)
    more = [bool(case.query.wrap), case.query.distinct, bool(case.query.offset), case.query.limit is not None]
    more += [descending for _, descending in case.query.order]
    more += [block.qualified for block in case.query.branches]
    text = _numbers(case.query) + sum(
        len(str(value)) + (value if isinstance(value, int) else 0) for value in held
    )
    text += sum(int(value) for value in held if isinstance(value, str) and value.isdigit())
    text += sum(len(line.text) for line in lines if isinstance(line, Damaged))
    return len(lines) + len(held) + parts + sum(more), text


def _numbers(tree) -> int:
    """The constants of a query. The site of an operation is none, and stays as it is."""
    if is_dataclass(tree):
        return sum(_numbers(getattr(tree, part.name)) for part in fields(tree) if part.name != "site")
    if isinstance(tree, tuple):
        return sum(map(_numbers, tree))
    return tree if isinstance(tree, int) and not isinstance(tree, bool) else 0


def measures(case: Case) -> dict:
    return {
        "lines": sum(len(case.data[table]) for table in TABLES),
        "input_bytes": sum(map(len, case.tables.values())),
        "sql_chars": len(case.sql),
        "query_nodes": len(list(nodes(case.query))),
    }


def _simpler(node) -> Iterator:
    """What can stand in the place of one node."""
    if isinstance(node, (And, Or, Arith)):
        yield node.left
        yield node.right
    elif isinstance(node, Not):
        yield node.operand
    elif isinstance(node, Const):
        yield from (
            Const(value) for value in (0, 1, node.value // 2, node.value - 1) if 0 <= value < node.value
        )
    elif isinstance(node, Product):
        yield from (replace(node, first=first) for first in range(2, node.first))
    elif isinstance(node, In):
        if len(node.values) > 1:
            yield from (
                replace(node, values=node.values[:at] + node.values[at + 1 :])
                for at in range(len(node.values))
            )
    elif isinstance(node, Block):
        for name in ("where", "having"):
            if getattr(node, name) is not None:
                yield replace(node, **{name: None})
        if node.qualified:
            yield replace(node, qualified=False)
        for at in range(len(node.keys)):
            yield replace(node, keys=node.keys[:at] + node.keys[at + 1 :])


def _variants(tree) -> Iterator:
    """The tree with one of its nodes made simpler, the outer ones first."""
    yield from _simpler(tree)
    if is_dataclass(tree):
        for part in fields(tree):
            for smaller in _variants(getattr(tree, part.name)):
                yield replace(tree, **{part.name: smaller})
    elif isinstance(tree, tuple):
        for at, part in enumerate(tree):
            for smaller in _variants(part):
                yield (*tree[:at], smaller, *tree[at + 1 :])


def _without_column(query: Query, at: int) -> Query:
    name = query.names[at]
    branches = tuple(
        replace(block, items=block.items[:at] + block.items[at + 1 :]) for block in query.branches
    )
    return replace(query, branches=branches, order=tuple(term for term in query.order if term[0] != name))


def _smaller_queries(query: Query) -> Iterator[Query]:
    if query.wrap:
        yield replace(query, wrap=None, outer_where=None)
    if query.outer_where is not None:
        yield replace(query, outer_where=None)
    if query.distinct:
        yield replace(query, distinct=False)
    if len(query.names) > 1:
        yield from (_without_column(query, at) for at in range(len(query.names)))
    if query.order:
        yield replace(query, order=())
        for at, (name, descending) in enumerate(query.order):
            if descending:
                yield replace(query, order=(*query.order[:at], (name, False), *query.order[at + 1 :]))
    if query.limit is not None:
        yield replace(query, limit=None, offset=0)
        yield from (replace(query, limit=limit) for limit in range(query.limit))
    yield from (replace(query, offset=offset) for offset in range(query.offset))
    yield from _variants(query)


def _fewer_lines(lines) -> Iterator[tuple]:
    """Without all, a half, a quarter, ... of the lines, down to one of them."""
    length = len(lines)
    while length:
        for start in range(0, len(lines), length):
            yield (*lines[:start], *lines[start + length :])
        length //= 2


def _smaller_lines(line) -> Iterator:
    if isinstance(line, Damaged):
        if line.text != "x":
            yield Damaged("x")
        return
    for at, (name, value) in enumerate(line.held):
        if isinstance(value, int):
            simple = [1] if value > 1 else []
        elif isinstance(value, str) and value.isdigit():
            simple = ["1"] if value != "1" else []
        else:
            simple = ["x"] if value not in ("x", "", None) else []
        yield from (Row((*line.held[:at], (name, new), *line.held[at + 1 :])) for new in simple)


def _smaller_data(case: Case) -> Iterator[dict]:
    data = case.data
    read = {(node.table, node.name) for node in nodes(case.query) if isinstance(node, Col)}
    for table in TABLES:
        lines = data[table]
        yield from ({**data, table: fewer} for fewer in _fewer_lines(lines))
        for name in ("id", "k", "s", "u"):
            if (table, name) not in read:
                yield {
                    **data,
                    table: tuple(
                        Row(tuple(part for part in line.held if part[0] != name))
                        if isinstance(line, Row)
                        else line
                        for line in lines
                    ),
                }
        for at, line in enumerate(lines):
            for smaller in _smaller_lines(line):
                yield {**data, table: (*lines[:at], smaller, *lines[at + 1 :])}


def _candidates(case: Case) -> Iterator[tuple]:
    yield from ((case.query, data) for data in _smaller_data(case))
    yield from ((query, case.data) for query in _smaller_queries(case.query))


def shrink(case: Case, wanted, signature_of: Callable[[Case], object], max_attempts: int) -> Reduction:
    """The smallest case that `max_attempts` runs lead to and that has the signature `wanted`."""
    attempts = accepted = 0
    seen = set()
    progress = True
    while progress:
        progress = False
        for query, data in _candidates(case):
            try:
                candidate = make_case(case.seed, case.index, case.scenario, query, data, case.redraws)
            except Invalid:
                continue
            identity = json.dumps([candidate.sql, *(candidate.tables[name].decode() for name in TABLES)])
            if size(candidate) >= size(case) or identity in seen:
                continue
            if attempts == max_attempts:
                return Reduction(case, attempts, accepted, False)
            seen.add(identity)
            attempts += 1
            if signature_of(candidate) == wanted:
                case, accepted, progress = candidate, accepted + 1, True
                break
    return Reduction(case, attempts, accepted, True)
