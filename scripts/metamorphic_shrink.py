"""Make a failing pair of queries smaller, as long as it fails in the same way.

A candidate is a case like any other: the relation is applied again to the smaller query, its
preconditions are checked again, and both answers are worked out again from the rows that are left.
It is accepted only if every mode and side then has the verdict that it had in the original, and the
same error where that was a rejection. Requires Python 3.9+.
"""

import copy
import json
from dataclasses import dataclass, replace
from typing import Callable, Iterator, Tuple

from metamorphic_model import (
    AddAlias,
    Aggregate,
    Arith,
    Case,
    Const,
    Field,
    Invalid,
    Term,
    fields,
    key_itself,
    make_case,
    numbers,
    sort_meaning,
    tokens,
    value,
)


@dataclass(frozen=True)
class Reduction:
    case: Case
    attempts: int  # candidates that were run
    accepted: int
    complete: bool  # nothing smaller is left to try


def size(case: Case) -> Tuple[int, int]:
    """Every accepted step makes this smaller, so shrinking ends."""
    spelled = [token for side in ("base", "variant") for token in tokens(case.query(side)) if token[1]]
    constants = sum(int(spelling) for kind, spelling in spelled if kind == "number")
    held = [n for row in case.rows for n in numbers(row)]
    return len(case.rows) + len(held) + len(spelled), constants + sum(abs(n) + (n < 0) for n in held)


def measures(case: Case) -> dict:
    return {
        "rows": len(case.rows),
        "jsonl_bytes": len(case.jsonl.encode()),
        "items": len(case.base.items),
        "keys": len(case.base.keys),
        "base_sql_chars": len(case.sql("base")),
        "variant_sql_chars": len(case.sql("variant")),
    }


def _smaller_exprs(expr) -> Iterator:
    """The operands first, then the expression with one operand made smaller."""
    if isinstance(expr, Const):
        if expr.value > 1:
            yield Const(1)
    elif isinstance(expr, Field):
        if expr.qualified:
            yield replace(expr, qualified=False)
    elif isinstance(expr, Aggregate):
        if expr.argument is not None:
            yield Aggregate("count")
            yield from (replace(expr, argument=argument) for argument in _smaller_exprs(expr.argument))
    elif isinstance(expr, Arith):
        yield from (side for side in (expr.left, expr.right) if not isinstance(side, Const))
        if not isinstance(expr.right, Const):
            yield replace(expr, right=Const(1))
        yield from (replace(expr, left=left) for left in _smaller_exprs(expr.left))
        yield from (replace(expr, right=right) for right in _smaller_exprs(expr.right))


def _fewer_rows(case):
    """Without a half, a quarter, ... of the rows, down to one of them."""
    rows, length = case.rows, len(case.rows) // 2
    while length:
        for start in range(0, len(rows), length):
            yield replace(case, rows=rows[:start] + rows[start + length :])
        length //= 2


def _smaller_queries(case):
    query = case.base
    for index, item in enumerate(query.items):
        order = tuple(
            # A sort key that is lost with its column is written as the path of the key again.
            Term(Field(sort_meaning(query, term.expr)[1], -1 - at), term.descending)
            if getattr(term.expr, "text", None) == item.alias and key_itself(query, item.expr)
            else term
            for at, term in enumerate(query.order)
            if getattr(term.expr, "text", None) != item.alias or key_itself(query, item.expr)
        )
        yield replace(query, items=query.items[:index] + query.items[index + 1 :], order=order)
    for index, key in enumerate(query.keys):
        path = key.field.path
        rest = replace(
            query,
            items=tuple(item for item in query.items if key_itself(query, item.expr) != path),
            keys=query.keys[:index] + query.keys[index + 1 :],
            order=tuple(term for term in query.order if sort_meaning(query, term.expr) != ("key", path)),
        )
        yield rest
        if key.as_name:
            yield replace(
                query, keys=query.keys[:index] + (replace(key, as_name=None),) + query.keys[index + 1 :]
            )
        for smaller in _smaller_exprs(key.field):
            yield replace(
                query, keys=query.keys[:index] + (replace(key, field=smaller),) + query.keys[index + 1 :]
            )
    for index, term in enumerate(query.order):
        rest = query.order[:index], query.order[index + 1 :]
        yield replace(query, order=rest[0] + rest[1])
        if term.descending:
            yield replace(query, order=rest[0] + (replace(term, descending=False),) + rest[1])
        for smaller in _smaller_exprs(term.expr):
            yield replace(query, order=rest[0] + (replace(term, expr=smaller),) + rest[1])
    for index, item in enumerate(query.items):
        for smaller in _smaller_exprs(item.expr):
            yield replace(
                query, items=query.items[:index] + (replace(item, expr=smaller),) + query.items[index + 1 :]
            )
    if query.table_alias:
        yield replace(query, table_alias=None)


def _without(row, path):
    row = copy.deepcopy(row)
    at = row
    for part in path[:-1]:
        at = at[part]
    del at[path[-1]]
    return row


def _paths(row, prefix=()):
    for name, held in row.items():
        yield from _paths(held, (*prefix, name)) if isinstance(held, dict) else [(*prefix, name)]


def _smaller_data(case):
    read = {mention.path for side in ("base", "variant") for mention in fields(case.query(side))}
    paths = list(_paths(case.rows[0]))
    for path in paths:
        if path not in read:
            yield replace(case, rows=tuple(_without(row, path) for row in case.rows))
    for path in paths:
        for old in sorted({value(row, path) for row in case.rows}, key=abs, reverse=True):
            for new in range(min(abs(old) + (old < 0), 4)):
                rows = copy.deepcopy(case.rows)
                for row in rows:
                    at = row
                    for part in path[:-1]:
                        at = at[part]
                    if at[path[-1]] == old:
                        at[path[-1]] = new
                yield replace(case, rows=rows)


def _smaller_changes(case):
    if isinstance(case.change, AddAlias) and case.change.field.qualified:
        yield replace(case, change=replace(case.change, field=replace(case.change.field, qualified=False)))


def _candidates(case) -> Iterator[Case]:
    yield from _fewer_rows(case)
    yield from (replace(case, base=query) for query in _smaller_queries(case))
    yield from _smaller_changes(case)
    yield from _smaller_data(case)


def shrink(case: Case, wanted, evaluate: Callable, max_attempts: int) -> Reduction:
    """The smallest case that `max_attempts` runs of `evaluate` lead to and that fails as `wanted`."""
    attempts = accepted = 0
    seen = set()
    progress = True
    while progress:
        progress = False
        for draft in _candidates(case):
            try:
                candidate = make_case(
                    case.seed, case.index, case.scenario, draft.base, draft.change, draft.rows, case.redraws
                )
            except Invalid:
                continue
            identity = json.dumps([candidate.sql("base"), candidate.sql("variant"), candidate.jsonl])
            if size(candidate) >= size(case) or identity in seen:
                continue
            if attempts == max_attempts:
                return Reduction(case, attempts, accepted, False)
            seen.add(identity)
            attempts += 1
            if evaluate(candidate).signature == wanted:
                case, accepted, progress = candidate, accepted + 1, True
                break
    return Reduction(case, attempts, accepted, True)
