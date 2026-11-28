import dataclasses
from collections.abc import Callable, Iterable, Sequence

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from ferment import requires
from ferment.blobs import Ref, Store
from ferment.flow import milestones, structure
from ferment.flow.experiment import FlowExperiment
from ferment.flow.milestones import Observe
from ferment.flow.predict import (
    Differs,
    Predicate,
    Prediction,
    Same,
    Stop,
    Trend,
    Unchanged,
    linear,
    monotonic,
)
from ferment.flow.stack import StackSpec
from ferment.flow.stage import Handoff, Progress, stage, use
from ferment.flow.structure import Arm, ExperimentStructure, Flow, Placement, Sweep, differences, vary
from ferment.lab import Fermenter, fermenter
from ferment.lab.lens import Entry, Lens
from ferment.lab.stack import Build, Stack, pinned
from ferment.needs import Need
from ferment.requires import Attached, Blob, Requirement, Runtime, World

SHA = "a" * 40
GIT = Need("fetch:git.example.com", "GIT", for_builds=True)
DATA = Need("data:prod", "DATA")
deployed: list[tuple[Stack, frozenset[Requirement]]] = []


@dataclasses.dataclass(frozen=True)
class Part:
    commit: str = SHA


@dataclasses.dataclass(frozen=True)
class ToyStack:
    """A consumer's stack, as flows see it (StackSpec)."""

    name: str
    worker: Part = Part()
    version: int = 3

    def requires(self) -> frozenset[Requirement]:
        return frozenset({Attached(GIT), Runtime(f"the worker on v{self.version}", self.version >= 3, "no recipe")})

    def build(self) -> Stack:
        worker = pinned(
            "git@example.com:acme/worker.git", self.worker.commit, build=Build(command=f"make V={self.version}")
        )
        return Stack(name=self.name, services={"worker": worker})

    def deploy(self, stack: Stack, requirements: frozenset[Requirement]) -> None:
        deployed.append((stack, requirements))


WORLD: dict[str, int] = {}  # What the toy workload holds: the lens reads it, the stages write it.
ran: list[str] = []


@dataclasses.dataclass(frozen=True, order=True)
class Name:
    name: str


@dataclasses.dataclass(frozen=True)
class Amount:
    amount: int


@dataclasses.dataclass(frozen=True)
class Bills(Lens[Name, Amount]):
    name = "bills"

    def read(self) -> Iterable[Entry[Name, Amount]]:
        return [Entry(Name(k), Amount(v)) for k, v in WORLD.items()]


class Billed(Handoff):
    upto: str


@stage("billed-{upto}")
def bill(upto: str, surcharge: int) -> Billed:
    """Bill one more merchant. Only the second one's bill depends on `surcharge`."""
    ran.append(upto)
    if upto == "first":
        WORLD.clear()
        WORLD["m1"] = 10
    else:
        WORLD["m2"] = 20 + surcharge
    return Billed(upto=upto)


@dataclasses.dataclass(frozen=True)
class ToyMilestones(milestones.Milestones):
    first: Observe = Observe()
    second: Observe = Observe()


@dataclasses.dataclass(frozen=True)
class Toy(Flow):
    stack: ToyStack
    surcharge: int = 0
    milestones: ToyMilestones = ToyMilestones(first=Observe(Bills()), second=Observe(Bills()))

    def run(self, arm: Arm) -> None:
        for upto in self.milestones.names():
            arm.reach(upto, bill.checkpointed(arm.snapshot_at(upto))(upto, self.surcharge))


STACK = ToyStack(name="toy")


def fake_fermenter() -> tuple[Fermenter, list[dict]]:
    app, cps = FastAPI(), []

    @app.post("/checkpoints")
    def checkpoint(body: dict):
        cps.append({"id": len(cps) + 1, **body})
        return cps[-1]

    @app.get("/stages/{name}")
    def stages(name: str, fingerprint: str | None = None):
        return [c for c in reversed(cps) if c.get("stage") == name and fingerprint in (None, c.get("fingerprint"))]

    @app.post("/checkpoints/{ref}/restore")
    def restore(ref: str):
        return {}

    @app.put("/egress/recording")
    def recording(body: dict):
        return {}

    @app.get("/sessions")
    def sessions():
        return []

    return Fermenter("http://f", TestClient(app, base_url="http://f")), cps


@pytest.fixture
def lab(tmp_path, monkeypatch):
    """Stand in for one fermenter: a fake server, a store of its own, no hub, and builds that do nothing."""
    WORLD.clear()
    ran.clear()
    f, cps = fake_fermenter()
    monkeypatch.setattr(fermenter, "http", f.http)
    monkeypatch.setenv("FMNT_STORE", str(tmp_path / "store"))
    monkeypatch.setenv("FMNT_HUB_URL", "http://127.0.0.1:9")  # Nobody attached.
    deployed.clear()
    use(Progress(f))
    yield Store(tmp_path / "store"), cps
    use(None)


def run(experiment: ExperimentStructure, placement: Placement | None = None) -> dict:
    return structure.run(FlowExperiment("toy", {}, None), experiment, placement or Placement())


@dataclasses.dataclass(frozen=True, kw_only=True)
class Pair(ExperimentStructure):
    """Two arms, and predictions made outside: they point at the same Toy objects the arms hold."""

    old: Toy
    new: Toy
    predicted: tuple[Prediction, ...]

    def predict(self) -> Sequence[Prediction]:
        return self.predicted


def pair(old: Toy, new: Toy, *predict: Prediction) -> Pair:
    return Pair(old=old, new=new, predicted=predict)


@dataclasses.dataclass(frozen=True, kw_only=True)
class Surcharges(ExperimentStructure):
    """A base arm and a sweep of surcharges: a Trend across the sweep, and the base against the first of it."""

    base: Toy
    sweep: Sweep[Toy]
    shape: Callable[[Sequence[tuple[float, float]]], bool]

    def predict(self) -> list[Prediction]:
        return [
            Trend(Bills, among=self.sweep, x=lambda arm: arm.surcharge, y=total, claim="the shape", check=self.shape),
            Same(Bills, between=(self.base, self.sweep["surcharge=5"])),
        ]


def test_arms_that_bill_the_same_confirm_same(lab):
    old = Toy(STACK)
    # A change that shouldn't matter to bills: other code, the same surcharge.
    new = dataclasses.replace(old, stack=ToyStack(name="toy", worker=Part("b" * 40)))
    report = run(pair(old, new, Same(Bills)))
    assert report["verdict"] == "confirmed"
    assert [v["field"] for v in report["varied"]] == ["stack.worker.commit"]
    assert ran == ["first", "second", "first", "second"]


def test_a_refuted_same_names_where_the_arms_first_differ_and_how(lab):
    old = Toy(STACK)
    report = run(pair(old, dataclasses.replace(old, surcharge=5), Same(Bills)))
    [j] = report["judgements"]
    assert (report["verdict"], j["first_divergence"], j["differences"]) == ("refuted", "second", 1)
    assert j["deltas"] == [{"key": {"name": "m2"}, "changed": {"amount": {"old": 20, "new": 25}}}]


def test_differs_is_confirmed_by_a_difference_and_refuted_by_none(lab):
    old = Toy(STACK)
    changed = run(pair(old, dataclasses.replace(old, surcharge=5), Differs(Bills)))
    assert changed["verdict"] == "confirmed" and changed["judgements"][0]["differences"] == 1
    other_code = dataclasses.replace(old, stack=ToyStack(name="toy", worker=Part("b" * 40)))
    assert run(pair(old, other_code, Differs(Bills)))["verdict"] == "refuted"


def test_a_predicate_judges_one_arms_final_result(lab):
    old = Toy(STACK)
    new = dataclasses.replace(old, surcharge=5)
    cheap = Predicate(Bills, on=new, claim="no bill over 22",
                      check=lambda es: all(e.value.amount <= 22 for e in es))  # fmt: skip
    report = run(pair(old, new, cheap))
    assert report["predictions"] == ["bills (new): no bill over 22"]
    assert report["verdict"] == "refuted" and report["judgements"][0]["compared_at"] == "second"


@dataclasses.dataclass(frozen=True)
class ThreeMilestones(milestones.Milestones):
    first: Observe = Observe(Bills())
    second: Observe = Observe(Bills())
    third: Observe = Observe(Bills())


def test_a_predicate_at_a_milestone_judges_the_reading_there(lab):
    old = Toy(STACK)
    new = dataclasses.replace(old, surcharge=5)
    one = Predicate(Bills, on=new, claim="one bill", check=lambda es: len(es) == 1, at="first")
    report = run(pair(old, new, one))
    assert report["predictions"] == ["bills (new) at first: one bill"]
    assert report["verdict"] == "confirmed" and report["judgements"][0]["compared_at"] == "first"


def test_unchanged_compares_one_arm_with_itself_at_two_milestones(lab):
    old = Toy(STACK, milestones=ThreeMilestones())  # type: ignore[arg-type]
    new = dataclasses.replace(old, surcharge=5)
    report = run(pair(old, new, Unchanged(Bills, on=new, between=("second", "third")),
                      Unchanged(Bills, on=new, between=("first", "second"))))  # fmt: skip
    held, moved = report["judgements"]
    assert held["verdict"] == "confirmed" and held["arms"] == ["new"]
    assert moved["verdict"] == "refuted" and moved["differences"] == 1 and moved["compared_at"] == "second"
    assert moved["deltas"][0]["key"] == {"name": "m2"}


def test_stop_ends_the_arm_at_the_first_point_it_diverges_and_snapshots_it(lab):
    _store, cps = lab
    old = Toy(STACK, milestones=ThreeMilestones())  # type: ignore[arg-type]
    report = run(pair(old, dataclasses.replace(old, surcharge=5), Same(Bills, on_refuted=Stop)))
    stopped = report["trails"]["new"]
    assert stopped["stopped_at"] == "second" and "second" in stopped["snapshots"]
    assert ran == ["first", "second", "third", "first", "second"]  # The new arm never ran the third.
    assert report["verdict"] == "refuted" and report["judgements"][0]["compared_at"] == "second"
    assert any("new arm at second" in c.get("message", "") for c in cps)


def test_an_arm_already_run_is_not_run_again(lab):
    old = Toy(STACK)
    experiment = pair(old, dataclasses.replace(old, surcharge=5), Differs(Bills))
    first = run(experiment)
    ran.clear()
    again = run(experiment)
    assert ran == [] and again["judgements"] == first["judgements"]
    run(dataclasses.replace(experiment, reuse=False))
    assert ran == ["first", "second", "first", "second"]


def test_arms_run_apart_are_compared_by_whoever_can_read_both_trails(lab):
    store, _ = lab
    old = Toy(STACK)
    experiment = pair(old, dataclasses.replace(old, surcharge=5), Same(Bills))
    away = run(experiment, Placement(run=("new",), compare=False))  # As on another fermenter, shared shelf.
    assert away["compared"] is False and "judgements" not in away
    assert store.claimed(away["keys"]["new"])["complete"] is True
    ran.clear()
    home = run(experiment, Placement(skip=("new",)))
    assert ran == ["first", "second"] and home["verdict"] == "refuted"


def test_an_arms_fingerprint_follows_its_fields_and_its_commits_only(lab):
    a = Toy(STACK)
    built = STACK.build()
    assert a.fingerprint(built) == Toy(STACK).fingerprint(built)
    assert a.fingerprint(built) != dataclasses.replace(a, surcharge=1).fingerprint(built)
    other = ToyStack(name="toy", worker=Part("b" * 40)).build()
    assert a.fingerprint(built) != a.fingerprint(other)


def test_an_experiment_must_vary_something_and_observe_what_it_predicts(lab):
    old = Toy(STACK)
    with pytest.raises(ValueError, match="identical"):
        pair(old, old, Same(Bills))
    blind = dataclasses.replace(old, milestones=ToyMilestones())
    with pytest.raises(ValueError, match="observes bills at no milestone"):
        pair(blind, dataclasses.replace(blind, surcharge=1), Same(Bills))
    with pytest.raises(ValueError, match="at least one prediction"):
        pair(old, dataclasses.replace(old, surcharge=1))
    with pytest.raises(ValueError, match="at least two"):
        Surcharges(base=old, sweep=Sweep({}), shape=linear())


@dataclasses.dataclass(frozen=True, kw_only=True)
class Three(ExperimentStructure):
    a: Toy
    b: Toy
    c: Toy

    def predict(self) -> list[Prediction]:
        return [Same(Bills)]  # Which two? Among three arms, a Same needs `between`.


def test_predictions_point_at_arms_the_experiment_has():
    old = Toy(STACK)
    stranger = dataclasses.replace(old, surcharge=9)
    with pytest.raises(ValueError, match="isn't one of the experiment's"):
        pair(old, dataclasses.replace(old, surcharge=1), Predicate(Bills, on=stranger, claim="", check=bool))
    three = Surcharges(base=old, sweep=vary(old, surcharge=(5, 10)), shape=linear())
    assert list(three.arms) == ["base", "sweep[surcharge=5]", "sweep[surcharge=10]"]
    with pytest.raises(ValueError, match="compares two arms"):
        Three(a=old, b=dataclasses.replace(old, surcharge=1), c=dataclasses.replace(old, surcharge=2))
    with pytest.raises(ValueError, match="doesn't have"):
        Placement(run=("sweep[surcharge=9]",)).runs(list(three.arms))


def test_a_structure_must_be_a_keyword_only_dataclass():
    class Undecorated(ExperimentStructure):
        def predict(self) -> list[Prediction]:
            return []

    with pytest.raises(TypeError, match="decorate Undecorated"):
        Undecorated()


def test_vary_names_one_arm_per_value():
    arms = vary(Toy(STACK), surcharge=(0, 5))
    assert {n: a.surcharge for n, a in arms.items()} == {"surcharge=0": 0, "surcharge=5": 5}
    with pytest.raises(TypeError, match="one field"):
        vary(Toy(STACK), surcharge=(0,), stack=(STACK,))


def total(entries) -> float:  # noqa: ANN001
    return sum(e.value.amount for e in entries)


def test_a_trend_across_a_sweep_judges_the_shape_of_the_arms_results(lab):
    base = Toy(STACK)
    sweep = vary(base, surcharge=(5, 10, 20))
    rising = run(Surcharges(base=base, sweep=sweep, shape=linear(min_r2=0.99)))
    trend, same = rising["judgements"]
    sweep_names = [f"sweep[{k}]" for k in sweep]
    assert trend["verdict"] == "confirmed" and trend["arms"] == sweep_names
    assert [(p["x"], p["y"]) for p in trend["points"]] == [(5, 35), (10, 40), (20, 50)]
    assert same["verdict"] == "refuted" and same["arms"] == ["base", "sweep[surcharge=5]"]
    assert [v["field"] for v in rising["varied"]] == ["surcharge"]
    assert rising["varied"][0]["values"] == {"base": 0, **dict(zip(sweep_names, (5, 10, 20), strict=True))}
    falling = run(Surcharges(base=base, sweep=sweep, shape=monotonic(increasing=False)))
    assert falling["judgements"][0]["verdict"] == "refuted"


def test_a_line_through_two_points_is_undecided(lab):
    base = Toy(STACK)
    report = run(Surcharges(base=base, sweep=vary(base, surcharge=(5, 10)), shape=linear()))
    assert report["judgements"][0]["verdict"] == "undecided" and "three" in report["judgements"][0]["why"]


def test_a_flow_rejects_a_milestone_it_does_not_have():
    with pytest.raises(KeyError, match="first, second"):
        ToyMilestones()["third"]


def test_differences_name_the_fields_that_vary():
    v2 = ToyStack(name="s", version=2)
    found = differences({"v2": Toy(v2), "v3": Toy(dataclasses.replace(v2, version=3), surcharge=2)})
    assert [d["field"] for d in found] == ["stack.version", "surcharge"]
    assert found[1]["values"] == {"v2": 0, "v3": 2}


def test_a_toy_stack_is_a_stack_spec_and_each_arm_deploys_its_own_with_the_flows_requirements(lab):
    assert isinstance(STACK, StackSpec)
    run(pair(Toy(STACK), Toy(STACK, surcharge=5), Differs(Bills)))
    assert [s.services["worker"].commit for s, _ in deployed] == [SHA, SHA]
    assert all(Attached(GIT) in r for _, r in deployed)


# --- Requirements -----------------------------------------------------------


def world(served: set[str] = frozenset(), relays: set[str] = frozenset(), blobs: dict | None = None,
          built: bool = False) -> World:  # fmt: skip
    return World(frozenset(served), frozenset(relays), (blobs or {}).get, built)


def test_a_flows_requirements_follow_from_its_parts():
    found = requires.of(Toy(ToyStack(name="s", version=2)))
    assert Attached(GIT) in found
    assert [(r.built, r.missing) for r in found if isinstance(r, Runtime)] == [(False, "no recipe")]
    assert requires.needs(found) == {GIT}


def test_unmet_requirements_are_sorted_into_waiting_and_needing_a_change():
    ref = Ref("c" * 64)
    checked = requires.check(
        [Attached(GIT), Blob(ref, "the save state"), Runtime("the DAGs on airflow2", False, "no recipe")],
        world(blobs={}),
    )
    assert [type(r).__name__ for r, _ in checked.waiting] == ["Attached", "Blob"]
    assert [type(r).__name__ for r, _ in checked.needs_change] == ["Runtime"]
    assert "MISSING a way to run the DAGs on airflow2: no recipe" in checked.report()
    assert requires.check([Blob(ref, "the save state")], world(blobs={ref: "the hub"})).ok


def test_builds_already_here_need_nobody_attached():
    assert Attached(GIT).check(world(built=True)).ok  # GIT is for builds: met by the builds being here
    assert not Attached(GIT, for_builds=False).check(world(built=True)).ok
    assert not Attached(DATA).check(world(built=True)).ok
    assert Attached(DATA).check(world(served={"data:prod"})).ok


def test_the_most_spans_open_at_once():
    from datetime import UTC, datetime

    from ferment.lenses.airflow import peak

    def t(minute: int) -> datetime:
        return datetime(2026, 12, 1, 0, minute, tzinfo=UTC)

    assert peak([]) == 0
    assert peak([(t(0), t(5)), (t(5), t(9))]) == 1  # One ends as the next starts: the pool held.
    assert peak([(t(0), t(5)), (t(1), t(6)), (t(2), t(3))]) == 3  # Three at once: what prod saw.
