"""Define an experiment as a structure: named arms of one flow, and what is predicted of their results.

    from flows import pool_contention as flow  # The experiment's one flow, so its parts read flow.X.

    @dataclasses.dataclass(frozen=True, kw_only=True)
    class PoolEnforcement(ExperimentStructure):
        v2: flow.PoolContention  # Prod's line, where the pool was exceeded.
        v3: flow.PoolContention  # The same fan and pool, on Airflow 3.

        def predict(self) -> list[Prediction]:
            return [Predicate(lenses.airflow.PoolPeak, on=self.v3, claim="never more than 1 at once", check=...)]

    @structure.experiment()
    def pool_enforcement() -> PoolEnforcement:
        v2 = flow.PoolContention(stack=stacks.AirflowStack(version=2, ...), ...)
        v3 = dataclasses.replace(v2, stack=stacks.AirflowStack(version=3, ...))
        return PoolEnforcement(v2=v2, v3=v3)

An experiment holds everything fixed but what it varies, and says beforehand
what that will do to the results. Each experiment subclasses
`ExperimentStructure`, a frozen keyword-only dataclass, and its fields say
what it is made of:

- **Arms**: each field holding a `Flow` is an arm, named for the field. A
  **flow** is a recipe with typed parameters: a frozen dataclass whose fields
  are everything a run depends on, and whose `run` drives the workload through
  the flow's milestones (ferment.flow.milestones). Make each arm from
  another with `dataclasses.replace(...)`. The report lists every flow field
  that isn't the same in all arms: what the experiment varied.
- **Sweeps**: a field holding a `Sweep` (from `vary`) is a group of arms, one
  per value of one flow field, named `field[key]`: `windows[heartbeat_s=10]`.
- **Anything else** (an answer given before the run, say) is plain data that
  `predict` may read. The report lists it under `given`.

`predict(self)` returns the predictions (ferment.flow.predict). They point
at arms as `self.v3`, so the type checker rejects an arm the experiment
doesn't have. The run judges each one.

The function under `@structure.experiment()` builds the structure from the
run's params, if it takes any. It must not touch the fermenter: `check` calls
it to learn what the experiment requires.

An arm runs on one fermenter, start to finish, and leaves a `Trail`: the hash
of what each lens saw at each milestone. The trail is recorded as a claim
under the arm's fingerprint (ferment.blobs), which is how arms are both
split and reused:

- Run every arm on one fermenter, one after another, or place some on
  others (`--place v3=fermenter-b` when the consumer's CLI starts the run).
  No arm waits for another. The home fermenter (the one the run was sent to, which
  runs every arm not placed elsewhere) compares the trails once it can read
  them all: at once when the fermenters share a shelf, otherwise when someone
  is attached to all of them.
- An arm whose fingerprint already has a complete trail isn't run again
  (unless `reuse=False`). Its fingerprint covers the flow's code, every
  field, and the stack's commits, and nothing else: not the fermenter, not
  the time, not the arm's name.
"""

from __future__ import annotations

import abc
import dataclasses
import datetime as dt
import enum
import functools
import hashlib
import inspect
import json
import platform
import socket
import sys
import time
import typing
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, ClassVar, cast

from pydantic import BaseModel

from ferment import requires as requires_mod
from ferment.blobs import Ref
from ferment.flow import params as params_mod
from ferment.flow.experiment import FlowExperiment, FlowExperimentFn
from ferment.flow.milestones import Milestones, Seen, Trail
from ferment.flow.predict import Judgement, OnRefuted, Prediction, Same, overall
from ferment.flow.stack import StackSpec
from ferment.flow.stage import Fingerprinted, Handoff, bring_back, current, digest, note, stage
from ferment.lab import outcome
from ferment.lab import preflight as preflight_mod
from ferment.lab import store as store_mod
from ferment.lab.experiment import Experiment, to_json
from ferment.lab.fermenter import FermenterError, fermenter
from ferment.lab.lens import Lens, Reading, observe
from ferment.lab.stack import Stack
from ferment.requires import Requirement

POLL_S = 30.0


# ---------------------------------------------------------------------------
# Flows: recipes with typed parameters
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class Flow(abc.ABC):
    """Describe one run of a recipe. Subclass it as a frozen dataclass: its fields are the run's parameters.

    Give the subclass two fields by these names:
    - `stack`: the code the run deploys (a ferment.flow.stack.StackSpec).
    - `milestones`: the flow's milestones, and what to observe at each (ferment.flow.milestones.Milestones).

    List in `code` the modules whose stages the flow calls beyond its own module's: they count in an
    arm's fingerprint.
    """

    code: ClassVar[tuple[object, ...]] = ()

    @abc.abstractmethod
    def run(self, arm: Arm) -> None:
        """Drive the workload through the flow, calling `arm.reach(milestone, state)` at each milestone.

        The arm has deployed `self.stack` already.
        """

    def spec(self) -> StackSpec:
        return cast(StackSpec, getattr(self, "stack"))  # noqa: B009

    def requires(self) -> frozenset[Requirement]:
        """Collect what the flow's parts require: its stack, its data, anything else among its fields."""
        return requires_mod.of(*(getattr(self, f.name) for f in dataclasses.fields(self)))

    def fingerprint(self, stack: Stack) -> str:
        """Identify this run by everything it depends on: the flow's code, its fields, and `stack`'s commits.

        `stack` is the flow's stack with every branch made a commit.
        """
        own = sys.modules[type(self).__module__]
        fields = {f.name: identity(getattr(self, f.name)) for f in dataclasses.fields(self) if f.name != "stack"}
        whole = {"flow": type(self).__qualname__, "code": digest(own, *self.code), "fields": fields,
                 "stack": stack.fingerprint}  # fmt: skip
        return hashlib.sha256(json.dumps(whole, sort_keys=True, default=str).encode()).hexdigest()


def milestones_of(flow: Flow) -> Milestones:
    """Return the flow's `milestones` field, which every Flow subclass declares with its own type."""
    return cast(Milestones, getattr(flow, "milestones"))  # noqa: B009


def identity(v: Any) -> Any:
    """Reduce a flow's field to JSON that changes exactly when the field's meaning does."""
    if isinstance(v, Fingerprinted):
        return v.__fingerprint__()
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        fields = {f.name: identity(getattr(v, f.name)) for f in dataclasses.fields(v)}
        return {"type": type(v).__qualname__, **fields}
    if isinstance(v, BaseModel):
        return {"type": type(v).__qualname__, **v.model_dump(mode="json")}
    if isinstance(v, Mapping):
        return {str(k): identity(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set, frozenset)):
        return [identity(x) for x in v]
    if isinstance(v, enum.Enum):
        return v.value
    if isinstance(v, type):
        return v.__qualname__
    return to_json(v)


def differences(arms: Mapping[str, Any], path: str = "") -> list[dict[str, Any]]:
    """List the fields that aren't the same in every arm: each one's path, and its value in each arm by name."""
    values = list(arms.values())
    all_dataclasses = all(dataclasses.is_dataclass(v) and not isinstance(v, type) for v in values)
    if all_dataclasses and len({type(v) for v in values}) == 1:
        found = []
        for f in dataclasses.fields(values[0]):
            found += differences({n: getattr(v, f.name) for n, v in arms.items()}, f"{path}.{f.name}".strip("."))
        return found
    if len({json.dumps(identity(v), sort_keys=True, default=str) for v in values}) == 1:
        return []
    return [{"field": path, "values": {n: _shown(v) for n, v in arms.items()}}]


class Sweep[F](Mapping[str, F]):
    """Hold a group of arms, by key: one field of an ExperimentStructure. Make one with `vary`."""

    def __init__(self, arms: Mapping[str, F]):
        self._arms = dict(arms)

    def __getitem__(self, key: str) -> F:
        return self._arms[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._arms)

    def __len__(self) -> int:
        return len(self._arms)

    def __repr__(self) -> str:
        return f"Sweep({', '.join(self._arms)})"


def vary[F: Flow](base: F, **field: Sequence[Any]) -> Sweep[F]:
    """Make one arm per value of one field of `base`, each keyed `field=value`: `vary(base, heartbeat_s=(10, 20))`."""
    if len(field) != 1:
        raise TypeError(f"vary takes one field and its values, not {', '.join(field) or 'none'}")
    [(name, values)] = field.items()
    return Sweep({f"{name}={v}": dataclasses.replace(base, **{name: v}) for v in values})


def _shown(v: Any) -> Any:
    """Write a field's value for a person: each part by its own name and arguments."""
    if isinstance(v, (list, tuple)):
        return [_shown(x) for x in v]
    return repr(v) if isinstance(v, Fingerprinted) or dataclasses.is_dataclass(v) else to_json(v)


# ---------------------------------------------------------------------------
# An arm: one run of a flow on one fermenter
# ---------------------------------------------------------------------------


class Observed(BaseModel):
    """Record what a lens saw: the ref of its reading in the store, and how many entries."""

    lens: str
    ref: str
    count: int


@stage("observed-{lens.name}", reads=True)
def observed(of: Handoff, lens: Lens[Any, Any]) -> Observed:
    """Read the workload in state `of` through `lens`, keep the reading in the store, and return its ref."""
    reading = observe(lens)
    return Observed(lens=lens.name, ref=str(store_mod.keep(reading.content)), count=reading.count)


class Diverged(Exception):
    """Raised inside a flow to stop an arm at the milestone where it was seen to diverge from another."""

    def __init__(self, point: str, lens: str):
        super().__init__(f"the arms diverged at {point} in {lens}")
        self.point, self.lens = point, lens


def key_of(fingerprint: str) -> str:
    """Name the claim that holds an arm's trail."""
    return f"arm-{fingerprint[:40]}"


class Arm:
    """Run one arm of an experiment: observe and snapshot at each point the flow reaches, and keep the trail."""

    def __init__(self, name: str, flow: Flow, stack: Stack, watch: Mapping[str, frozenset[str]] | None = None):
        self.name = name
        self.flow = flow
        self.stack = stack
        self.key = key_of(flow.fingerprint(stack))
        # Other arms' claim keys -> lens names: stop at the first milestone where one of those arms saw one of
        # those lenses differently, or stopped there itself.
        self.watch = dict(watch or {})
        self.trail = Trail(ran_on={"host": socket.gethostname(), "machine": platform.machine(),
                                   "server": fermenter.http.base_url}, stack=dict(stack.commits))  # fmt: skip

    def snapshot_at(self, point: str) -> bool:
        """Does the experiment want a snapshot at `point`? Pass the answer to `stage.checkpointed`."""
        return milestones_of(self.flow)[point].snapshot

    def reach(self, point: str, state: Handoff) -> None:
        """Record that the flow reached `point`, leaving the workload in `state`.

        Read each lens the experiment asked for there and add what it saw to the trail. Make sure the
        point has a snapshot if the experiment asked for one. Then publish the trail so far, and stop
        (Diverged) if the other arm is seen to have diverged here.
        """
        observe = milestones_of(self.flow)[point]
        for lens in observe.lenses:
            saw = observed(state, lens)
            self.trail.seen.append(Seen(point=point, lens=saw.lens, ref=saw.ref, count=saw.count))
            note(arm=self.name, point=point, lens=saw.lens, ref=Ref.parse(saw.ref).short, entries=saw.count)
        if observe.snapshot:
            self.trail.snapshots[point] = self._snapshot(point, state)
        self.publish()
        if (diverged := self._diverged(point)) is not None:
            if point not in self.trail.snapshots:  # Keep the state to dig into, whatever the experiment asked.
                self.trail.snapshots[point] = self._snapshot(point, state)
            raise Diverged(point, diverged)

    def publish(self, complete: bool = False) -> None:
        self.trail.complete = complete
        store_mod.local().claim(self.key, self.trail.model_dump(mode="json"))

    def _snapshot(self, point: str, state: Handoff) -> int:
        """Return the checkpoint that holds `state`: the stage's own, else one taken now."""
        o = state.origin
        if o.stage.checkpoint:
            found = fermenter.http.get(f"/stages/{o.name}", params={"fingerprint": o.fingerprint})
            if found:
                return int(found[0]["id"])
        bring_back(current(), state)
        return int(fermenter.snapshot(message=f"{self.name} arm at {point} ({self.key})")["id"])

    def _diverged(self, point: str) -> str | None:
        """Name a lens a watched arm saw differently at `point`, or that it stopped on here."""
        for peer, lenses in self.watch.items():
            try:
                claim = store_mod.claimed(peer)
            except Exception:  # noqa: BLE001 - an unreachable hub must never stop an arm
                continue
            if claim is None:
                continue
            theirs = Trail.model_validate(claim)
            for lens in sorted(lenses):
                mine, other = self.trail.at(point, lens), theirs.at(point, lens)
                if mine is not None and other is not None and mine.ref != other.ref:
                    return lens
            if theirs.stopped_at == point:
                return min(lenses)
        return None


# ---------------------------------------------------------------------------
# The experiment's structure: named arms and what is predicted of them
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True, kw_only=True)
class ExperimentStructure(abc.ABC):
    """Hold an experiment's structure. Subclass it per experiment, as `@dataclasses.dataclass(frozen=True,
    kw_only=True)`: a field per arm (a Flow) or group of arms (a Sweep), plus anything `predict` reads."""

    reuse: bool = True  # Don't run an arm whose fingerprint already has a complete trail.

    @abc.abstractmethod
    def predict(self) -> Sequence[Prediction]:
        """Say what the run will show, pointing at arms by their fields: `Same(Actions, between=(self.a, self.b))`."""

    @functools.cached_property
    def arms(self) -> dict[str, Flow]:
        """Every arm, by name: a Flow field by its own name, a Sweep's arms as `field[key]`."""
        found: dict[str, Flow] = {}
        for f in dataclasses.fields(self):
            v = getattr(self, f.name)
            if isinstance(v, Flow):
                found[f.name] = v
            elif isinstance(v, Sweep):
                found |= {f"{f.name}[{key}]": arm for key, arm in v.items()}
        return found

    @functools.cached_property
    def predictions(self) -> tuple[Prediction, ...]:
        return tuple(self.predict())

    def given(self) -> dict[str, Any]:
        """Return the fields that aren't arms, as a person reads them: what `predict` was given besides."""
        return {f.name: _shown(getattr(self, f.name)) for f in dataclasses.fields(self)
                if f.name != "reuse" and not isinstance(getattr(self, f.name), (Flow, Sweep))}  # fmt: skip

    def described(self) -> list[str]:
        return [p.describe(self.arms) for p in self.predictions]

    def __post_init__(self) -> None:
        if not dataclasses.is_dataclass(self) or "__dataclass_fields__" not in type(self).__dict__:
            raise TypeError(f"decorate {type(self).__name__} with @dataclasses.dataclass(frozen=True, kw_only=True)")
        if taken := {f.name for f in dataclasses.fields(self)} & {"arms", "predictions", "given", "described"}:
            raise TypeError(f"{', '.join(sorted(taken))}: ExperimentStructure uses that name; call the field else")
        names = list(self.arms)
        if len(names) < 2:
            raise ValueError("an experiment compares arms: give at least two")
        if bad := [n for n in names if any(c in n for c in ", ")]:  # --place lists them, by commas.
            raise ValueError(f"arm names can't hold commas or spaces: {', '.join(map(repr, bad))}")
        if len({type(f) for f in self.arms.values()}) != 1:
            raise TypeError("every arm runs the same flow: make each from another with dataclasses.replace")
        if not self.predictions:
            raise ValueError("an experiment predicts something: give at least one prediction")
        seen: dict[str, str] = {}
        for name, flow in self.arms.items():
            twin = seen.setdefault(json.dumps(identity(flow), sort_keys=True, default=str), name)
            if twin != name:
                raise ValueError(f"arms {twin} and {name} are identical: each arm must differ from the others")
        for p in self.predictions:
            about = p.about(self.arms)
            if blind := [n for n in about if p.lens.name not in milestones_of(self.arms[n]).lenses()]:
                raise ValueError(f"{p.describe(self.arms)}: arm {', '.join(blind)} observes {p.lens.name} at no "
                                 "milestone: add it to `milestones`")  # fmt: skip

    def varied(self) -> list[dict[str, Any]]:
        return differences(self.arms)

    def requires(self) -> frozenset[Requirement]:
        return frozenset().union(*(flow.requires() for flow in self.arms.values()))

    def watch(self, name: str) -> dict[str, frozenset[str]]:
        """Say which other arms `name` watches as it goes, and through which lenses: those `Same(on_refuted=Stop)`
        compares it with."""
        found: dict[str, set[str]] = {}
        for p in self.predictions:
            if isinstance(p, Same) and p.on_refuted is OnRefuted.STOP:
                pair = p.about(self.arms)
                if name in pair:
                    other = pair[1] if pair[0] == name else pair[0]
                    found.setdefault(other, set()).add(p.lens.name)
        return {other: frozenset(lenses) for other, lenses in found.items()}


class Placement(BaseModel):
    """Say which arms this run executes, and whether it compares them afterwards (the run's `place` map)."""

    run: tuple[str, ...] | None = None  # Only these arms; None for every arm not in `skip`.
    skip: tuple[str, ...] = ()  # Arms another fermenter runs.
    compare: bool = True

    def runs(self, names: Sequence[str]) -> list[str]:
        """Pick the arms to run here, in order, or fail naming an arm the experiment doesn't have."""
        if unknown := [n for n in (*(self.run or ()), *self.skip) if n not in names]:
            raise ValueError(f"placed {', '.join(unknown)}, which the experiment doesn't have: {', '.join(names)}")
        return [n for n in names if (self.run is None or n in self.run) and n not in self.skip]


class RequirementsUnmet(outcome.NeedsChange):
    what = "something the experiment requires that waiting won't provide"


@dataclasses.dataclass
class StructuredExperimentFn[P](FlowExperimentFn[P]):
    """Run an experiment from its structure: check its requirements, run the arms placed here, compare, judge."""

    structure_fn: Callable[..., ExperimentStructure] | None = None
    placement: Placement = dataclasses.field(default_factory=Placement)
    derived_requirements: ClassVar[bool] = True  # lab.control skips its per-step check: see `preflight`.

    def structure(self) -> ExperimentStructure:
        assert self.structure_fn is not None
        return self.structure_fn() if self.params_type is None else self.structure_fn(self.params)

    def placed(self, placement: Mapping[str, Any] | None) -> StructuredExperimentFn[P]:
        self.placement = Placement.model_validate(placement or {})
        return self

    def check(self) -> requires_mod.Checked:
        """Evaluate every arm's requirements against the fermenter as it is now."""
        structure = self.structure()
        try:
            sessions = fermenter.http.get("/sessions")
        except FermenterError:
            sessions = []
        stacks = [flow.spec().build() for flow in structure.arms.values()]
        built = preflight_mod.built_here(fermenter, stacks)
        return requires_mod.check(structure.requires(), requires_mod.world_of(sessions, _where, built))

    def preflight(self) -> Any:
        """Check every requirement before any compute. Fail on what needs a change, wait for the rest."""
        self.needs = requires_mod.needs(self.structure().requires())
        checked = self.check()
        print(f"requirements\n{checked.report()}", file=sys.stderr, flush=True)
        if checked.needs_change:
            raise RequirementsUnmet(checked.report())
        if checked.waiting:
            names = "; ".join(r.describe() for r, _ in checked.waiting)
            with outcome.waiting(names):
                while (checked := self.check()).waiting:
                    if checked.needs_change:
                        raise RequirementsUnmet(checked.report())
                    time.sleep(preflight_mod.POLL_S)
            print(f"requirements\n{checked.report()}", file=sys.stderr, flush=True)
        return checked


def _where(ref: Ref) -> str | None:
    """Say where a blob is: "here", "the hub", or None if nobody reachable has it."""
    if store_mod.local().has(ref):
        return "here"
    return "the hub" if store_mod.hub().has(ref) else None


def _load(seen: Seen) -> Reading:
    ref = Ref.parse(seen.ref)
    return Reading.of(seen.lens, store_mod.need(ref, f"the {seen.lens} reading at {seen.point}").read(ref))


def run_arm(x: FlowExperiment, name: str, flow: Flow, stack: Stack, watch: Mapping[str, frozenset[str]],
            reuse: bool) -> Trail:  # fmt: skip
    """Run one arm here, or reuse the complete trail some fermenter already recorded for its fingerprint."""
    arm = Arm(name, flow, stack, watch)
    if reuse and (claim := store_mod.claimed(arm.key)) is not None and claim.get("complete"):
        trail = Trail.model_validate(claim)
        x.note(arm=name, reused=arm.key, ran_on=trail.ran_on.get("host"))
        return trail
    x.note(arm=name, key=arm.key, commits=stack.commits)
    with x.on_stack(stack, name) as code:
        flow.spec().deploy(code, flow.requires())
        try:
            flow.run(arm)
        except Diverged as d:
            arm.trail.stopped_at = d.point
            x.note(arm=name, stopped_at=d.point, diverged_in=d.lens)
    arm.publish(complete=True)
    return arm.trail


def await_trail(key: str, name: str) -> Trail:
    """Wait until the arm run elsewhere has recorded its complete trail, and return it."""
    what = f"the {name} arm's results ({key})"
    while True:
        claim = store_mod.await_claim(key, what)
        if claim.get("complete"):
            return Trail.model_validate(claim)
        with outcome.waiting(f"{what}: that arm is still running"):
            time.sleep(POLL_S)


def run(x: FlowExperiment, structure: ExperimentStructure, placement: Placement) -> dict[str, Any]:
    """Run the arms placed here, get the others' trails, judge the predictions, and report."""
    names = list(structure.arms)
    here = placement.runs(names)
    stacks: dict[str, Stack] = {}
    for name, flow in structure.arms.items():
        built = flow.spec().build()
        stacks[name] = built.resolved(fermenter.commit_of) if built.unresolved else built
    keys = {name: key_of(flow.fingerprint(stacks[name])) for name, flow in structure.arms.items()}
    x.note(varied=structure.varied(), given=structure.given(), predictions=structure.described())
    trails: dict[str, Trail] = {}
    for name in here:
        watch = {keys[other]: lenses for other, lenses in structure.watch(name).items()}
        trails[name] = run_arm(x, name, structure.arms[name], stacks[name], watch, structure.reuse)
    report: dict[str, Any] = {
        "arms": {name: identity(flow) for name, flow in structure.arms.items()},
        "varied": structure.varied(),
        "given": structure.given(),
        "predictions": structure.described(),
        "keys": keys,
        "variants": {name: stacks[name].commits for name in names},
    }
    if not placement.compare:
        return x.report(**report, trails=trails, compared=False)
    for name in names:
        if name not in trails:
            trails[name] = await_trail(keys[name], name)
    judgements: list[Judgement] = [p.judge(structure.arms, trails, _load) for p in structure.predictions]
    machines = {t.ran_on.get("machine") for t in trails.values()}
    return x.report(
        **report,
        trails=trails,
        compared=True,
        judgements=judgements,
        verdict=overall(judgements),
        # The machine is a variable nobody chose: say when the arms ran on different kinds.
        same_machine=len(machines) == 1,
        judged=dt.datetime.now(dt.UTC),
    )


def experiment[P](
    *, page: Callable[[dict[str, Any]], Any] | None = None
) -> Callable[[Callable[..., ExperimentStructure]], StructuredExperimentFn[P]]:
    """Turn `fn(p) -> AnExperimentStructure` (or `fn() -> ...`, without params) into an experiment.

    `fn` only builds the structure: it must not touch the fermenter. The check phase
    calls it to learn what the experiment requires, before anything runs.
    """

    def wrap(fn: Callable[..., ExperimentStructure]) -> StructuredExperimentFn[P]:
        names = list(inspect.signature(fn).parameters)
        p_type = typing.get_type_hints(fn).get(names[0]) if names else None
        if p_type is not None:
            params_mod.fields(p_type)  # Fail at import time unless it's a dataclass or a pydantic model.

        def run_fn(_: Experiment) -> dict[str, Any]:
            return run(FlowExperiment(out.name, {}, None), out.structure(), out.placement)

        out: StructuredExperimentFn[P] = StructuredExperimentFn(
            getattr(fn, "__name__", "experiment"), run_fn, page=page or default_page, params_type=p_type,
            script_fn=fn, structure_fn=fn,
        )  # fmt: skip
        return out

    return wrap


def default_page(report: dict[str, Any]) -> Any:
    """Render a structured experiment's report: what varied, each prediction's verdict, and the differences."""
    from ferment.lab.page import Fact, Facts, Page, Table, Text

    judgements = report.get("judgements", [])
    names = list(report.get("arms") or {})
    blocks: list[Any] = [
        Facts(
            [Fact(str(report.get("verdict", "not compared")), "overall")]
            + [Fact(j["verdict"], j["prediction"]) for j in judgements]
        ),  # fmt: skip
        Table(
            ["what varied", *names],
            [[v["field"], *(varied_values(v).get(n) for n in names)] for v in report.get("varied", [])],
            heading="What the arms vary",
        ),  # fmt: skip
    ]
    if given := report.get("given"):
        blocks.append(Table(["given", "value"], [[k, json.dumps(v)] for k, v in given.items()], heading="Given"))
    if report.get("compared") and not report.get("same_machine", True):
        blocks.append(Text("The arms ran on different kinds of machine: an uncontrolled variable.", heading="Caveat"))
    for j in judgements:
        rows = [[json.dumps(d.get("key")), d.get("only_in", "both"), json.dumps(d.get("changed") or d.get("value"))]
                for d in j.get("deltas", [])[:200]]  # fmt: skip
        if rows:
            first = f"; first seen at {j['first_divergence']}" if j.get("first_divergence") else ""
            blocks.append(Table(["key", "arm", "what"], rows,
                                heading=f"{j['prediction']}: {j['verdict']} ({j['why']}{first})"))  # fmt: skip
        if j.get("points"):
            blocks.append(Table(["arm", "x", "y"], [[p["arm"], p["x"], p["y"]] for p in j["points"]],
                                heading=f"{j['prediction']}: {j['verdict']}", numeric=[1, 2]))  # fmt: skip
    trail_rows = [[side, s["point"], s["lens"], s["count"], s["ref"][:19]]
                  for side, t in (report.get("trails") or {}).items() for s in t.get("seen", [])]  # fmt: skip
    blocks.append(Table(["arm", "point", "lens", "entries", "hash"], trail_rows, heading="Trails", numeric=[3]))
    return Page(title=str(report.get("experiment", "experiment")), blocks=blocks,
                subtitle="; ".join(report.get("predictions", [])))  # fmt: skip


def varied_values(row: Mapping[str, Any]) -> dict[str, Any]:
    """Return a `varied` row's value in each arm, by name. Reports from before named arms said control/experimental."""
    return dict(row.get("values") or {k: row[k] for k in ("control", "experimental") if k in row})
