"""Make a failing case smaller, as long as it fails in the same way.

A candidate is a case like any other: its boundary is worked out again from the rows that are left, or
measured again, and its fault looks for its event again, so it is never the number of an event that is
kept. It is accepted only if it has the signature of the original: the same operator and boundary, the same
kind of fault, and the same failures on the same sides. A boundary that is lost on the way is a failure of
its own, so such a candidate has another signature. Requires Python 3.9+.
"""

from dataclasses import dataclass, replace
from typing import Callable, Iterator, Tuple

from fault_boundary_model import KIB, PARALLEL, POSITIONS, Case, Invalid, Row, check


@dataclass(frozen=True)
class Reduction:
    case: Case
    attempts: int  # candidates that were run
    accepted: int
    complete: bool  # nothing smaller is left to try


def size(case: Case) -> tuple:
    """Every accepted step makes this smaller, so shrinking ends."""
    rows = (*case.a, *case.b)
    places = (*POSITIONS, "each")
    return (
        len(rows),
        sum(len(row.s) for row in rows),
        len(case.faults),
        case.threads + case.worker,
        case.budget,
        case.ending is not None,
        sum(places.index(fault.at) + (fault.lane[1] if fault.lane else 0) for fault in case.faults),
        sum(row.k + row.id for row in rows),
    )


def _fewer(rows: Tuple[Row, ...]) -> Iterator[Tuple[Row, ...]]:
    """Without all, a half, a quarter, ... of the rows, down to one of them."""
    length = len(rows)
    while length:
        for start in range(0, len(rows), length):
            yield (*rows[:start], *rows[start + length :])
        length //= 2


def _candidates(case: Case) -> Iterator[Case]:
    if len(case.faults) > 1:
        yield from (replace(case, faults=(fault,)) for fault in case.faults)
    yield from (replace(case, a=rows) for rows in _fewer(case.a))
    yield from (replace(case, b=rows) for rows in _fewer(case.b))
    if case.ending:
        yield replace(case, ending=None)
    # The number at the head of a text tells it from the others.
    longest = max((len(row.s) for row in (*case.a, *case.b)), default=0)
    for length in (4, longest // 4, longest // 2):
        cut = {
            name: tuple(row._replace(s=row.s[:length]) for row in getattr(case, name)) for name in ("a", "b")
        }
        yield replace(case, **cut)
    if case.boundary in PARALLEL:
        yield replace(case, threads=2, worker=min(case.worker, 2))
    elif case.budget > 256 * KIB:
        yield replace(case, budget=256 * KIB)
    for at, fault in enumerate(case.faults):
        simpler = [replace(fault, at=place) for place in POSITIONS]
        if fault.lane:
            simpler.append(replace(fault, lane=(fault.lane[0], 0)))
        yield from (replace(case, faults=(*case.faults[:at], one, *case.faults[at + 1 :])) for one in simpler)
    # Numbers from 1, in the order in which they come. Two tables have some in common.
    keys = {key: number for number, key in enumerate(dict.fromkeys(row.k for row in (*case.a, *case.b)), 1)}
    ids = {key: number for number, key in enumerate(dict.fromkeys(row.id for row in (*case.a, *case.b)), 1)}
    for names in ({"k": keys}, {"id": ids}):
        renamed = {
            name: tuple(
                row._replace(**{field: held[getattr(row, field)] for field, held in names.items()})
                for row in getattr(case, name)
            )
            for name in ("a", "b")
        }
        yield replace(case, **renamed)


def shrink(case: Case, wanted, signature_of: Callable[[Case], object], max_attempts: int) -> Reduction:
    """The smallest case that `max_attempts` runs lead to and that has the signature `wanted`."""
    attempts = accepted = 0
    seen = set()
    progress = True
    while progress:
        progress = False
        for candidate in _candidates(case):
            if size(candidate) >= size(case) or candidate in seen:
                continue
            try:
                check(candidate)
            except Invalid:
                continue
            if attempts == max_attempts:
                return Reduction(case, attempts, accepted, False)
            seen.add(candidate)
            attempts += 1
            if signature_of(candidate) == wanted:
                case, accepted, progress = candidate, accepted + 1, True
                break
    return Reduction(case, attempts, accepted, True)
