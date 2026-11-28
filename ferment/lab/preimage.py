"""Preimages: synthetic answers to a workload's outbound calls, built from the
tables those calls fill.

A copy of prod taken after a run holds what the run's outbound calls (a
payments API, say) produced: totals, events, cached models. Rewind
the data and replay the run, and it asks the same questions again; instead
of fetching prod's answers (later, so drifted, and slow), a preimage
answers from the copy's rows. Any answer that makes the service write the
same rows will do: it doesn't have to be the response prod gave.

A preimage is one kind of call:

    class Payments(Preimage):
        name = "payments"
        method, path = "GET", r"api/v3/accounts/(?P<account>\\w+)/payments"

        def prepare(self, source, **params):  # from the copy, before the rewind (params as diff templates get them)
            ...
        def answer(self, call):      # one call -> an Answer, or None to leave it to prod
            ...

and an experiment lists them, as it lists its diff templates:

    PREIMAGES = [Payments(...)]
    for p in PREIMAGES:
        p.prepare(source, cycle=CYCLE, since=run_started)   # at the copy
    made = synthesize(fermenter, RECORDING, PREIMAGES, misses)   # each attempt's misses
    made.require_all()   # or: fetch what no preimage answered (made.declined) from prod

Answers are stored in the recording like fetched ones (content-addressed,
in its manifest), marked `synthetic: <preimage name>`, so a control run and
an experiment run on the same recording see the same answers.

A call about many things at once (a search that takes a block of
accounts, where how a service blocks them changes from run to run) is a
`Units` preimage instead: it gives each thing's own part of the answer, its
unit (per account and window, say), all at once after `prepare`, and the
egress cache composes whatever block is asked for from them as it's asked
(ferment.egress's compositions). They're published, not synthesized:

    publish(fermenter, RECORDING, PREIMAGES)   # after prepare, before the rewind's replay

Either way the answers come from the copy as prod's run left it, read
before the rewind deletes what that run made.
"""

from __future__ import annotations

import abc
import dataclasses
import json
import re
from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Any, ClassVar
from urllib.parse import parse_qsl

from ferment.egress import COMPLETE, unit_key
from ferment.lab.fermenter import Fermenter, Recording
from ferment.lab.outcome import NeedsChange

STORE_BATCH = 500


@dataclasses.dataclass(frozen=True)
class Call:
    """An outbound call as the egress cache keyed it (and kept it, missed)."""

    key: str  # `METHOD path?sorted-query[ #bodyhash]`
    method: str
    path: str
    query: tuple[tuple[str, str], ...]
    body: str = ""
    match: dict[str, str] = dataclasses.field(default_factory=dict)  # the preimage's path groups

    @classmethod
    def from_miss(cls, miss: dict[str, Any]) -> Call:
        method, _, rest = miss["key"].partition(" ")
        rest = rest.split(" #", 1)[0]
        path, _, query = rest.partition("?")
        return cls(miss["key"], method, path, tuple(parse_qsl(query)), miss.get("body") or "")

    def params(self, name: str) -> list[str]:
        """Every value of query parameter `name` (repeated ones, like a `filter` given twice)."""
        return [v for k, v in self.query if k == name]


@dataclasses.dataclass(frozen=True)
class Answer:
    body: Any  # JSON-able (dumped), or a str (as is)
    status: int = 200
    content_type: str = "application/json"

    def text(self) -> str:
        return self.body if isinstance(self.body, str) else json.dumps(self.body, separators=(",", ":"))


class Preimage(abc.ABC):
    """One kind of outbound call, answered from tables. Subclass, give it a
    `name`, the `method` and `path` (a regex over the call's path, its named
    groups handed to `answer` as `call.match`), and the two methods."""

    name: ClassVar[str]
    method: ClassVar[str]
    path: ClassVar[str]

    def matches(self, call: Call) -> Call | None:
        if call.method != self.method:
            return None
        m = re.fullmatch(self.path, call.path)
        return None if m is None else dataclasses.replace(call, match=m.groupdict())

    @abc.abstractmethod
    def prepare(self, source: Any, **params: Any) -> None:
        """Read what the answers come from (a client for the copy's databases:
        the tables as the run left them), before the data is rewound. `params`:
        the experiment's, as its diff templates get them (cycle, groups,
        since: when the run being replayed started)."""

    @abc.abstractmethod
    def answer(self, call: Call) -> Answer | None:
        """The answer to `call`, or None to leave it to prod (precache)."""

    def foresee(self) -> Iterable[dict[str, Any]]:
        """Calls it knows will come (once prepared), as the egress cache lists a
        miss ({"key": ...}), to answer before the run makes them: a call a job
        doesn't retry (one that fails its whole batch, say) costs a whole
        attempt per batch of misses otherwise."""
        return ()


class Units(Preimage):
    """A call about many items at once (in its body), answered from each item's
    unit by the egress cache. Give `items` (how the body lists them: "csv" or
    "json"), `by` (the query parameters that pick a unit, e.g. a window), the
    paging parameters if it pages, and `units`; `complete` names the windows
    whose items without a unit have none (e.g. no events that day). `path`
    is the literal upstream path."""

    items: ClassVar[str] = "csv"
    by: ClassVar[tuple[str, ...]] = ()
    page: ClassVar[str | None] = None
    page_size: ClassVar[str | None] = None

    @abc.abstractmethod
    def units(self) -> Iterable[tuple[dict[str, str], str, list[Any]]]:
        """(the `by` parameters' values, item, its part of the answer: a list)."""

    def complete(self) -> Iterable[dict[str, str]]:
        """The `by` values (windows) every unit of which `units` gives."""
        return ()

    def answer(self, call: Call) -> Answer | None:
        return None  # the cache composes these; a miss is a unit nobody gave

    def spec(self) -> dict[str, Any]:
        return {"items": self.items, "by": list(self.by), "page": self.page, "page_size": self.page_size}


def publish(
    fermenter: Fermenter, recording: Recording, preimages: Sequence[Preimage], *, replace: bool = True
) -> dict[str, int]:
    """Put the `Units` preimages' units (and how to compose them) in `recording`;
    how many each gave.

    `replace` (the default): each preimage's units are all its composed read
    has afterwards. A unit published earlier (for an item the data no longer
    has, from another world) is dropped first instead of being served on.
    `replace=False` only adds and overwrites."""

    out: dict[str, int] = {}
    for p in preimages:
        if not isinstance(p, Units):
            continue
        if replace:
            fermenter.egress.clear(recording, unit_of=(p.method, p.path))
        fermenter.http.put("/egress/compositions", {"cache_name": recording.name, "method": p.method,
                                                    "path": p.path, "spec": p.spec()})  # fmt: skip
        entries = [_entry(unit_key(p.method, p.path, by, item), part, p.name) for by, item, part in p.units()]
        out[p.name] = len(entries)
        entries += [_entry(unit_key(p.method, p.path, by, COMPLETE), [], p.name) for by in p.complete()]
        for i in range(0, len(entries), STORE_BATCH):
            fermenter.http.post(
                "/egress/cache/put_many", {"cache_name": recording.name, "entries": entries[i : i + STORE_BATCH]}
            )
    return out


def _entry(key: str, body: Any, name: str) -> dict[str, Any]:
    return {"key": key, "status_code": 200, "body": json.dumps(body, separators=(",", ":")),
            "content_type": "application/json", "meta": {"synthetic": name}}  # fmt: skip


@dataclasses.dataclass
class Synthesis:
    answered: dict[str, int] = dataclasses.field(default_factory=dict)  # preimage -> calls answered
    declined: list[str] = dataclasses.field(default_factory=list)  # keys no preimage answered

    @property
    def total(self) -> int:
        return sum(self.answered.values())

    def shapes(self) -> dict[str, int]:
        """The declined calls by shape (`METHOD path`, ids in the path as {id}), most first."""
        paths = (k.split(" #", 1)[0].split("?", 1)[0] for k in self.declined)
        n = Counter(re.sub(r"/[0-9A-Z]{13}(?=/|$)", "/{id}", p) for p in paths)
        return dict(n.most_common())

    def require_all(self) -> None:
        """Raise unless every call was answered: for an experiment that makes all
        of its outside world (so a call nothing answers is a preimage to write,
        not something to fetch)."""
        if self.declined:
            raise Unanswered(self.shapes())


class Unanswered(NeedsChange):
    what = "a preimage for calls nothing answers"

    def __init__(self, shapes: dict[str, int]) -> None:
        super().__init__("no preimage answers: " + ", ".join(f"{k} ({n})" for k, n in shapes.items()))
        self.shapes = shapes


def synthesize(
    fermenter: Fermenter, recording: Recording, preimages: Sequence[Preimage], misses: Iterable[dict[str, Any]]
) -> Synthesis:
    """Answer what it can of `misses` (the egress cache's, as /misses lists
    them) with `preimages`, storing the answers in `recording`. What's left
    (`declined`) is for prod."""
    out, entries = Synthesis(), []
    for miss in misses:
        call = Call.from_miss(miss)
        for p in preimages:
            matched = p.matches(call)
            answer = p.answer(matched) if matched is not None else None
            if answer is not None:
                entries.append({"key": call.key, "status_code": answer.status, "body": answer.text(),
                                "content_type": answer.content_type, "meta": {"synthetic": p.name}})  # fmt: skip
                out.answered[p.name] = out.answered.get(p.name, 0) + 1
                break
        else:
            out.declined.append(call.key)
    for i in range(0, len(entries), STORE_BATCH):
        fermenter.http.post(
            "/egress/cache/put_many", {"cache_name": recording.name, "entries": entries[i : i + STORE_BATCH]}
        )
    return out
