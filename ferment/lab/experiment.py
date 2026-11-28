"""An experiment: a function that runs on the fermenter and returns a JSON
report, and the comparisons it reports.

    @experiment(stack=STACK)
    def replay_prod_cycle(x: Experiment):
        ...
        differing = x.diff(DIFF_TEMPLATES, prod=prods, fermenter=replays)
        return x.report(cycle=CYCLE, differing=differing.labelled(merchant=...))

A `DiffTemplate` says what to read on each side and how to match rows:
`keys` and `ignore` are lambdas over the row type, so the typechecker sees
the field names; the names themselves are read by calling the lambdas on a
proxy that records which attributes they touch. The first key is what
results are grouped by (e.g. the billing entity).

Rows come from the consumer's data client: a row type is a dataclass or pydantic model
whose class names its table as `__table__` and its database as
`__database__` (`DiffTemplate.table`); an aggregate declared in the script
is read by `DiffTemplate.query` with its own SQL. Reading them is the env's
job (`FERM.query(template, **params)` runs `template.sql` on
`template.database` and returns `template.row`s).
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import decimal
import enum
import sys
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any

from ferment.lab import preflight as preflight_mod
from ferment.lab.fermenter import fermenter
from ferment.lab.stack import Stack
from ferment.lab.stage import SERVICE
from ferment.needs import Need


class _Recorder:
    """Stands in for a row: remembers which fields a key/ignore lambda reads."""

    def __init__(self) -> None:
        self.names: list[str] = []

    def __getattr__(self, name: str) -> None:
        self.names.append(name)


def field_names[R](pick: Callable[[R], Any]) -> list[str]:
    rec = _Recorder()
    pick(rec)  # type: ignore[arg-type]
    return rec.names


def fields(row: object) -> dict[str, Any]:
    """A row's fields: a dataclass, a pydantic model or a mapping."""
    if dataclasses.is_dataclass(row) and not isinstance(row, type):
        return {f.name: getattr(row, f.name) for f in dataclasses.fields(row)}
    if hasattr(row, "model_dump"):
        return row.model_dump()  # type: ignore[no-any-return]
    if isinstance(row, Mapping):
        return dict(row)
    return dict(vars(row))


@dataclasses.dataclass(frozen=True)
class DiffTemplate[R]:
    name: str
    database: Any  # the consumer's database name (a str or StrEnum)
    row: type[R]
    sql: str
    keys: list[str]
    ignore: list[str] = dataclasses.field(default_factory=list)

    @classmethod
    def query(
        cls,
        name: str,
        database: Any,
        *,
        row: type[R],
        keys: Callable[[R], tuple[Any, ...]],
        sql: str,
        ignore: Callable[[R], tuple[Any, ...]] | None = None,
    ) -> DiffTemplate[R]:
        return cls(name, database, row, sql, field_names(keys), field_names(ignore) if ignore else [])

    @classmethod
    def table(
        cls,
        name: str,
        row: type[R],
        *,
        keys: Callable[[R], tuple[Any, ...]],
        where: str | None = None,
        ignore: Callable[[R], tuple[Any, ...]] | None = None,
    ) -> DiffTemplate[R]:
        table, database = getattr(row, "__table__", None), getattr(row, "__database__", None)
        if table is None or database is None:
            raise TypeError(f"{row.__name__} names no __table__/__database__: give the row type both")
        sql = f"SELECT * FROM {table}" + (f" WHERE {where}" if where else "")
        return cls(name, database, row, sql, field_names(keys), field_names(ignore) if ignore else [])

    def key(self, row: R) -> tuple[Any, ...]:
        f = fields(row)
        return tuple(f[k] for k in self.keys)

    def compared(self, row: R) -> dict[str, Any]:
        skip = set(self.keys) | set(self.ignore)
        return {k: v for k, v in fields(row).items() if k not in skip}


@dataclasses.dataclass(frozen=True)
class Difference:
    template: str
    group: Any  # the first key's value
    keys: dict[str, Any]
    only_in: str | None = None  # "prod" | "fermenter": the row is missing on the other side
    # field -> {prod, fermenter}: those that differ; for a row on one side only, all its
    # compared fields (the other side None), so a reader sees what that side had
    fields: dict[str, dict[str, Any]] = dataclasses.field(default_factory=dict)

    def as_json(self) -> dict[str, Any]:
        return {**self.keys, **({"only_in": self.only_in} if self.only_in else {}), **self.fields}


class Differing(list[Difference]):
    """Differences, grouped by the first key (`group`) when labelled."""

    def groups(self) -> list[Any]:
        return list(dict.fromkeys(d.group for d in self))

    def labelled(self, **labels: Mapping[Any, Any]) -> list[dict[str, Any]]:
        """One entry per group: its value, each label's for it, its differences per template."""
        out: dict[Any, dict[str, Any]] = {}
        for d in self:
            entry = out.setdefault(
                d.group,
                {"group": d.group, **{n: m.get(d.group) for n, m in labels.items()}, "diffs": {}},
            )
            entry["diffs"].setdefault(d.template, []).append(d.as_json())
        return list(out.values())


def diff[R](template: DiffTemplate[R], prod: Iterable[R], fermenter_rows: Iterable[R]) -> list[Difference]:
    """Rows matched on the template's keys; unmatched ones and unequal fields reported."""

    def index(rows: Iterable[R], side: str) -> dict[tuple[Any, ...], R]:
        out: dict[tuple[Any, ...], R] = {}
        for r in rows:
            k = template.key(r)
            if k in out:
                keys = dict(zip(template.keys, k, strict=True))
                raise ValueError(f"{template.name}: two {side} rows with keys {keys}")
            out[k] = r
        return out

    a, b = index(prod, "prod"), index(fermenter_rows, "fermenter")
    found = []
    for k in sorted(a.keys() | b.keys(), key=repr):
        keys = dict(zip(template.keys, k, strict=True))
        if k not in b or k not in a:
            side, other = ("prod", "fermenter") if k in a else ("fermenter", "prod")
            had = template.compared((a if k in a else b)[k])
            found.append(Difference(template.name, k[0], keys, only_in=side,
                                    fields={f: {side: v, other: None} for f, v in sorted(had.items())}))  # fmt: skip
            continue
        pa, fb = template.compared(a[k]), template.compared(b[k])
        unequal = {
            f: {"prod": pa.get(f), "fermenter": fb.get(f)} for f in pa.keys() | fb.keys() if pa.get(f) != fb.get(f)
        }
        if unequal:
            found.append(Difference(template.name, k[0], keys, fields=dict(sorted(unequal.items()))))
    return found


class Experiment:
    """What a running experiment has to hand: notes along the way, its
    variants, the diff, the report."""

    def __init__(self, name: str, variants: Mapping[str, Stack] | None = None):
        self.name = name
        self.started = dt.datetime.now(dt.UTC)
        self.notes: list[dict[str, Any]] = []
        self._variants = dict(variants or {})

    def variants(self) -> Iterator[tuple[str, Stack]]:
        """Each variant's name and stack (@experiment(variants=...)), in order.
        While the loop body runs, that stack's pins count toward every stage's
        fingerprint, as a single `stack`'s do; putting its code on the
        fermenter is the body's (control.apply_stack, say)."""
        for name, stack in self._variants.items():
            stack_inputs(stack)
            self.note(variant=name, stack=stack.name)
            try:
                yield name, stack
            finally:
                stack_inputs(None)

    def note(self, **facts: Any) -> None:
        """Something to keep (and show now): it goes in the report, in order."""
        entry = {"at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"), **facts}
        self.notes.append(entry)
        print(f"{self.name}: " + ", ".join(f"{k}={v}" for k, v in facts.items()), file=sys.stderr, flush=True)

    def diff(
        self,
        templates: Sequence[DiffTemplate[Any]],
        *,
        prod: Mapping[str, Iterable[Any]],
        fermenter: Mapping[str, Iterable[Any]],
    ) -> Differing:
        out = Differing()
        for t in templates:
            out.extend(diff(t, prod[t.name], fermenter[t.name]))
        return out

    def report(self, **results: Any) -> dict[str, Any]:
        finished = dt.datetime.now(dt.UTC)
        return to_json(
            {
                "experiment": self.name,
                "started": self.started,
                "finished": finished,
                "seconds": round((finished - self.started).total_seconds()),
                "inputs": dict(fermenter.inputs),
                **results,
                "notes": self.notes,
            }
        )


def to_json(v: Any) -> Any:
    """Report values as JSON: dates as ISO strings, Decimals as strings (exact), enums by value."""
    if isinstance(v, Mapping):
        return {str(k): to_json(x) for k, x in v.items()}
    if isinstance(v, list | tuple | set | frozenset):
        return [to_json(x) for x in v]
    if isinstance(v, dt.date | dt.datetime | dt.time):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, enum.Enum):
        return to_json(v.value)
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        return to_json(fields(v))
    if hasattr(v, "model_dump"):
        return to_json(v.model_dump())
    return v


_running: ExperimentFn | None = None


def stack_inputs(stack: Stack | None) -> None:
    """What `stack` adds to stages' fingerprints (None: nothing): its pins as one
    (`stack`, for stages that use it) and each service's apart (lab.stage.SERVICE,
    for a stage that doesn't but runs that service: Stage.runs)."""
    for key in [k for k in fermenter.inputs if k == "stack" or k.startswith(SERVICE)]:
        del fermenter.inputs[key]
    if stack is None:
        return
    fermenter.inputs["stack"] = f"{stack.name}#{stack.fingerprint[:16]}"
    for name, service in stack.services.items():
        fermenter.inputs[SERVICE + name] = service.model_dump_json()


def running() -> ExperimentFn | None:
    """The experiment running in this process, if any."""
    return _running


@dataclasses.dataclass
class ExperimentFn:
    name: str
    run_fn: Callable[[Experiment], dict[str, Any]]
    stack: Stack | None = None
    needs: frozenset[Need] = frozenset()
    variants: dict[str, Stack] = dataclasses.field(default_factory=dict)
    # report -> the run's web page (ferment.lab.page), rendered when it succeeds
    page: Callable[[dict[str, Any]], Any] | None = None

    def _resolved(self, before: Stack) -> Stack:
        """`before` with its LATEST repos made commits, here and in the script's own names for it."""
        if not before.unresolved:
            return before
        after = before.resolved(fermenter.commit_of)
        names = self.run_fn.__globals__
        for k, v in list(names.items()):
            if v is before:
                names[k] = after
        return after

    def resolve(self) -> None:
        """Make the stacks' LATEST repos commits (each branch's newest, through the
        attachment point), here and in the script's own names for them, so
        stages, builds and the report all use the commits this run got."""
        if self.stack is not None:
            self.stack = self._resolved(self.stack)
        self.variants = {name: self._resolved(stack) for name, stack in self.variants.items()}

    def set_inputs(self) -> None:
        """What this experiment adds to every stage's fingerprint (its stack's pins;
        a variant's are added while its turn runs: Experiment.variants)."""
        self.resolve()
        if self.stack is not None:
            stack_inputs(self.stack)

    def preflight(self) -> preflight_mod.Preflight:
        """Once it passes: waits for someone to attach, fails on what the script must change."""
        return preflight_mod.passed(preflight_mod.module_of(self.run_fn), self.needs)

    def run(self) -> dict[str, Any]:
        """Run it here (on the fermenter, under the runner), once
        its preflight passes: the stack's pins count toward every stage's
        fingerprint."""
        global _running
        self.preflight()
        self.set_inputs()
        _running = self
        try:
            report = self.run_fn(Experiment(self.name, self.variants))
        finally:
            _running = None
        if isinstance(report, dict) and self.stack is not None:
            report.setdefault("stack", self.stack.commits)  # what it ran, LATEST included as the commit it was
        if isinstance(report, dict) and self.variants:
            report.setdefault("variants", {name: stack.commits for name, stack in self.variants.items()})
        return report


def experiment(
    *,
    stack: Stack | None = None,
    needs: Iterable[Need] = (),
    variants: Mapping[str, Stack] | None = None,
    page: Callable[[dict[str, Any]], Any] | None = None,
) -> Callable[[Callable[[Experiment], dict[str, Any]]], ExperimentFn]:
    """`stack`: the code (pinned commits) the experiment runs on. `variants`:
    instead, several stacks to compare (name -> stack), each run in turn by the
    script (`for name, stack in x.variants()`) and reported by name. `needs`:
    what it needs from near its person (ferment.needs), e.g. PROD_DATA = Need("data:prod", "PROD_DATA", ...)
    for prod data; checked before it starts, and the steps it calls must
    need nothing else. `page`: the report (as JSON) -> a lab.page.Page, the
    run's results as a web page (page.html beside report.json; attach saves it
    under docs/experiments/<script>/<id>.html)."""
    if stack is not None and variants:
        raise TypeError("give an experiment a stack or variants, not both")

    def wrap(fn: Callable[[Experiment], dict[str, Any]]) -> ExperimentFn:
        return ExperimentFn(fn.__name__, fn, stack, frozenset(needs), dict(variants or {}), page)

    return wrap
