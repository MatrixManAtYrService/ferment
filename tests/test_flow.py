import dataclasses
import datetime as dt
import sys

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from ferment import flow
from ferment.flow import Answers, FlowError, Handoff, Outside, params, stage
from ferment.flow.stack import Repo
from ferment.flow.stage import Progress, current, use
from ferment.lab import Fermenter, Recording
from ferment.lab.stack import Build, Stack

calls: list[str] = []
outside: list[str] = []


def record(what: str) -> None:
    calls.append(what)


class Loaded(Handoff):
    dataset: str


class BackedOut(Handoff):
    run_started: dt.datetime


class Replayed(Handoff):
    gate: str


@stage("loaded-{dataset}", checkpoint=True, uses_stack=False)
def load(dataset: str) -> Loaded:
    record(f"load {dataset}")
    return Loaded(dataset=dataset)


@stage("rewound-{cycle}", uses_stack=False)  # No checkpoint: flow re-runs it whenever a stage starts from it.
def rewound(start: Loaded, cycle: dt.date) -> BackedOut:
    record(f"rewind {cycle}")
    return BackedOut(run_started=dt.datetime(2026, 11, 1, 11, tzinfo=dt.UTC))


@stage("replay-{cycle}@{gate}", checkpoint=True)
def replay_to(start: BackedOut | Replayed, cycle: dt.date, gate: str) -> Replayed:
    record(f"replay {gate}")
    return Replayed(gate=gate)


@stage("prod-side-{cycle}")
def prod_side(start: Loaded, cycle: dt.date) -> dict[str, int]:
    record("read prod side")
    return {"actions": 3}


def fake_fermenter() -> tuple[Fermenter, list[str]]:
    app, cps, restored = FastAPI(), [], []

    @app.post("/checkpoints")
    def checkpoint(body: dict):
        cps.append({"id": len(cps) + 1, "value": None, **body})
        return cps[-1]

    @app.get("/stages/{name}")
    def stages(name: str, fingerprint: str | None = None):
        return [c for c in reversed(cps) if c.get("stage") == name and fingerprint in (None, c["fingerprint"])]

    @app.get("/checkpoints")
    def listing(limit: int = 50):
        return cps[-limit:]

    @app.post("/checkpoints/{ref}/stage")
    def adopt(ref: str, body: dict):
        cp = next(c for c in cps if str(c["id"]) == ref)
        cp.update(body)
        return cp

    @app.post("/checkpoints/{ref}/restore")
    def restore(ref: str):
        restored.append(ref)
        return {}

    @app.put("/egress/recording")
    def use(body: dict):
        outside.append(f"egress {body['name']}")
        return {}

    @app.post("/jobs/profile")
    def profile(body: dict):
        outside.append(f"jobs after {body['after']}")
        return {}

    @app.post("/jobs/plan")
    def plan(body: dict):
        outside.append(f"plan {body['endpoint']}")
        return {}

    return Fermenter("http://f", TestClient(app, base_url="http://f")), restored


@pytest.fixture
def ferm():
    calls.clear()
    outside.clear()
    f, restored = fake_fermenter()
    use(Progress(f))
    yield f, restored
    use(None)


CYCLE = dt.date(2026, 11, 1)


def test_a_chain_runs_in_the_order_its_data_flows(ferm):
    loaded = load("prod-2026-11-02")
    backed = rewound(loaded, CYCLE)
    out = replay_to(backed, CYCLE, "advance")
    assert calls == ["load prod-2026-11-02", "rewind 2026-11-01", "replay advance"]
    assert out == Replayed(gate="advance") and out.origin.name == "replay-2026-11-01@advance"


def test_a_reused_checkpoint_is_restored_only_when_a_stage_starts_from_it(ferm):
    f, restored = ferm
    load("p")
    use(Progress(f))  # Start a second run of the experiment.
    calls.clear()
    again = load("p")
    assert calls == [] and restored == [] and again.dataset == "p"  # The stored value, nothing restored.
    rewound(again, CYCLE)
    assert restored == ["1"] and calls == ["rewind 2026-11-01"]


def test_a_chain_of_reused_stages_costs_one_restore(ferm):
    f, restored = ferm
    backed = rewound(load("p"), CYCLE)
    at = replay_to(replay_to(backed, CYCLE, "advance"), CYCLE, "posting")
    use(Progress(f))  # A second run: every checkpointed stage is reused.
    calls.clear()
    at = replay_to(replay_to(rewound(load("p"), CYCLE), CYCLE, "advance"), CYCLE, "posting")
    # Only the rewind runs (it has no checkpoint), restoring loaded to start from. The two gates are
    # reused without restoring either.
    assert calls == ["rewind 2026-11-01"] and restored == ["1"]
    prod_side(load("p"), CYCLE)  # Starting from loaded again restores its snapshot once more.
    assert restored == ["1", "1"]
    assert at.gate == "posting"


def test_a_stage_starting_from_elsewhere_brings_the_workload_back(ferm):
    _, restored = ferm
    loaded = load("p")
    backed = rewound(loaded, CYCLE)
    replay_to(backed, CYCLE, "advance")  # Move the workload past the back-out.
    calls.clear()
    replay_to(backed, CYCLE, "invoice")  # Start from the back-out again; flow re-runs it (no checkpoint).
    assert restored == ["1"]  # Flow restored loaded's checkpoint to re-run it.
    assert calls == ["rewind 2026-11-01", "replay invoice"]


def test_a_read_only_stage_leaves_the_workload_where_it_was(ferm):
    loaded = load("p")
    assert prod_side(loaded, CYCLE) == {"actions": 3}
    calls.clear()
    rewound(loaded, CYCLE)  # The read left the workload at loaded: no restore, no re-run.
    assert calls == ["rewind 2026-11-01"]


def test_the_fingerprint_is_the_arguments_not_module_constants():
    a = rewound.fingerprint({"start": None, "cycle": CYCLE})
    assert a != rewound.fingerprint({"start": None, "cycle": dt.date(2026, 10, 1)})
    assert replay_to.fingerprint({"start": None, "cycle": CYCLE, "gate": "a"}, {"stack": "1"}) != replay_to.fingerprint(
        {"start": None, "cycle": CYCLE, "gate": "a"}, {"stack": "2"}
    )
    assert rewound.fingerprint({"start": None, "cycle": CYCLE}, {"stack": "1"}) == rewound.fingerprint(
        {"start": None, "cycle": CYCLE}, {"stack": "2"}
    )  # uses_stack=False ignores the stack pins.


def test_a_stage_takes_one_state_at_most():
    with pytest.raises(TypeError, match="one state"):

        @stage("x")
        def both(a: Loaded, b: BackedOut) -> None: ...


def test_a_name_names_arguments():
    with pytest.raises(TypeError, match="not arguments"):

        @stage("x-{cycle}")
        def f(day: dt.date) -> None: ...


def test_an_argument_that_isnt_data_says_what_counts():
    class Prepared:
        def __fingerprint__(self) -> str:
            return "prepared v1"

    @stage("p")
    def uses(p: Prepared) -> None: ...

    assert uses.fingerprint({"p": Prepared()})
    with pytest.raises(TypeError, match="isn't data"):
        uses.fingerprint({"p": object()})


def test_a_handoff_not_made_by_a_stage_has_no_origin():
    with pytest.raises(FlowError):
        _ = Loaded(dataset="x").origin


@dataclasses.dataclass(frozen=True)
class P:
    cycle: dt.date
    groups: tuple[str, ...] = ("C",)
    dry: bool = False


def test_params_from_the_command_line_and_prompts():
    asked = []
    got = params.gather(P, ["groups=C,D"], ask=lambda q: asked.append(q) or "2026-11-01")
    assert got == {"cycle": "2026-11-01", "groups": ["C", "D"], "dry": False}
    assert asked == ["cycle (date): "]
    assert params.load(P, got) == P(dt.date(2026, 11, 1), ("C", "D"))
    with pytest.raises(ValueError, match="needs cycle"):
        params.gather(P, [])
    with pytest.raises(ValueError, match="has cycle, groups, dry"):
        params.gather(P, ["cylce=1"])


def test_an_experiment_runs_with_its_params_and_reports_them(ferm, monkeypatch):
    @flow.experiment()
    def exp(x, p: P) -> dict:
        loaded = load(f"prod-{p.cycle}")
        return x.report(dataset=loaded.dataset)

    monkeypatch.setattr(type(exp), "preflight", lambda self: None)
    f, _ = ferm
    monkeypatch.setattr(sys.modules["ferment.lab.fermenter"], "fermenter", f)
    with pytest.raises(ValueError, match="run it with params"):
        exp.run()
    report = exp.with_params({"cycle": "2026-11-01"}).run()
    assert report["params"] == {"cycle": "2026-11-01", "groups": ["C"], "dry": False}
    assert report["dataset"] == "prod-2026-11-01"
    assert report["stages"][0] == {"stage": "loaded-prod-2026-11-01", "ran": "checkpointing"}


@stage("run-{cycle}")
def run_day(start: BackedOut, outside: Outside, cycle: dt.date) -> Replayed:
    record(f"run {cycle}")
    flow.restore(start)  # Start a second attempt.
    return Replayed(gate="done")


@dataclasses.dataclass(frozen=True)
class Jobs:
    """A fake job service (a flow.Fake): every job succeeds after `after`, but those `failing`."""

    after: str = "2s"
    failing: tuple[str, ...] = ()

    def apply(self, f: Fermenter) -> None:
        f.http.post("/jobs/profile", {"after": self.after})
        for endpoint in self.failing:
            f.http.post("/jobs/plan", {"endpoint": endpoint})


def test_a_stage_sees_the_outside_its_given_again_after_each_restore(ferm):
    backed = rewound(load("p"), CYCLE)
    world = Outside(answers=Answers(Recording("r")), fakes=(Jobs(failing=("summarize",)),))
    outside.clear()
    run_day(backed, world, CYCLE)
    # Flow applies the outside before the steps. Their restore re-runs the back-out (no checkpoint),
    # which sees nothing; flow then re-applies the whole outside, because the fakes restarted empty.
    assert outside == ["egress r", "jobs after 2s", "plan summarize", "egress flow-nothing"] + outside[:3]


def test_the_outside_counts_in_the_fingerprint():
    def fp(o: Outside) -> str:
        return run_day.fingerprint({"start": None, "outside": o, "cycle": CYCLE})

    assert fp(Outside(answers=Answers(Recording("r")))) != fp(Outside(answers=Answers(Recording("s"))))
    assert fp(Outside(fakes=(Jobs(),))) != fp(Outside(fakes=(Jobs(after="5s"),)))
    assert fp(Outside()) == fp(Outside())


def test_a_stage_sees_one_outside():
    with pytest.raises(TypeError, match="one outside"):

        @stage("x")
        def two(a: Outside, b: Outside) -> None: ...


def test_a_stage_without_an_outside_sees_nothing(ferm):
    load("p")
    assert outside == ["egress flow-nothing"]  # Its reads fail closed instead of using an earlier recording.


def test_a_stage_made_again_inside_another_leaves_it_its_outside(ferm):
    backed = rewound(load("p"), CYCLE)  # No checkpoint: flow re-runs it when run_day needs it.
    load("q")  # Move the workload elsewhere.
    outside.clear()
    run_day(backed, Outside(answers=Answers(Recording("r"))), CYCLE)
    # Flow re-runs the back-out (nothing), then applies r; the steps' restore repeats both.
    assert outside == ["egress flow-nothing", "egress r"] * 2


def test_a_ref_is_a_commit_or_a_branch():
    from ferment.flow.stack import Commit, Latest, ref

    assert ref("42fa60f6bbb9865f0fd71694940c400ea51097e5") == Commit("42fa60f6bbb9865f0fd71694940c400ea51097e5")
    assert ref("fix/backout-keyset") == Latest("fix/backout-keyset")
    with pytest.raises(ValueError, match="full sha"):
        Commit("42fa60f6")


class Events(Repo):
    name = "events"
    url = "git@example.com:acme/events.git"


class Dags(Repo):
    name = "dags"
    url = "git@example.com:acme/dags.git"


def test_a_repo_says_which_repo_a_commit_belongs_to():
    sha = "42fa60f6bbb9865f0fd71694940c400ea51097e5"
    assert Events.parse(sha) == Events(commit=sha) != Dags(commit=sha)
    assert Events.parse("development") == Events(branch="development")
    assert Events(commit=sha).service().repo == "git@example.com:acme/events.git"
    assert Events(branch="main").service(build=Build(command="make")).ref == "main"
    assert repr(Events(branch="main")) == "Events(branch='main')"
    with pytest.raises(ValueError, match="not both or neither"):
        Events()


def test_a_stack_marked_data_only_counts_only_its_data():
    from typing import Annotated

    from ferment.flow import DataOnly

    def stack(sha: str) -> Stack:
        return Stack(name="s", services={"events": Events(commit=sha).service(build=Build(command="make"))})

    @stage("pull")
    def pull(stack: Annotated[Stack, DataOnly]) -> None: ...

    @stage("build")
    def build(stack: Stack) -> None: ...

    a, b = stack("1" * 40), stack("2" * 40)
    assert pull.fingerprint({"stack": a}) == pull.fingerprint({"stack": b})
    assert build.fingerprint({"stack": a}) != build.fingerprint({"stack": b})  # Unmarked, every pin counts.


def test_stages_start_from_a_checkpoint_taken_by_hand_or_another_experiments_stage(ferm):
    f, restored = ferm
    load("p")  # Make stage loaded-p (checkpoint 1).
    start = flow.checkpoint("day-1025-start")
    assert start.checkpoint == "day-1025-start" and restored[-1] == "day-1025-start"
    assert flow.newest("loaded-p").checkpoint == "1"
    with pytest.raises(FlowError, match="no snapshot of stage nope"):
        flow.newest("nope")


def test_an_experiment_without_params_runs_with_none(ferm, monkeypatch):
    @flow.experiment()
    def bare(x) -> dict:
        return x.report(ok=True)

    monkeypatch.setattr(type(bare), "preflight", lambda self: None)
    monkeypatch.setattr(sys.modules["ferment.lab.fermenter"], "fermenter", ferm[0])
    report = bare.run()
    assert report["ok"] is True and "params" not in report


def test_on_stack_counts_a_stack_in_fingerprints_only_inside_the_with(monkeypatch):
    from ferment.flow import FlowExperiment

    lab_fermenter = sys.modules["ferment.lab.fermenter"].fermenter
    monkeypatch.setattr(lab_fermenter, "inputs", {})
    x = FlowExperiment("e")
    s = Stack(name="v", services={"events": Events(commit="1" * 40).service(build=Build(command="make"))})
    with x.on_stack(s, "variant") as resolved:
        assert resolved is s and "stack" in lab_fermenter.inputs
    assert "stack" not in lab_fermenter.inputs
    assert x.notes[0]["stack"] == "variant"


type StartState = Loaded | BackedOut


def test_a_type_alias_of_handoffs_is_a_start_state(ferm):
    @stage("from-alias")
    def from_alias(start: StartState) -> None:
        record("ran")

    _, restored = ferm
    loaded = load("p")
    load("q")  # Move the workload elsewhere.
    from_alias(loaded)
    assert restored == ["1"]  # Flow brought the workload back to loaded first.


def test_a_stage_adopts_a_checkpoint_made_another_way(ferm):
    f, restored = ferm
    f.http.post("/checkpoints", {"message": "by hand", "stage": "lab-loaded", "fingerprint": "lab", "value": None})
    current().adopt = {"loaded-p": {"checkpoint": "1", "value": {"dataset": "p"}}}
    loaded = load("p")
    assert calls == [] and restored == [] and loaded == Loaded(dataset="p")  # Adopted: nothing ran or moved.
    assert current().log[-1]["adopted"] == 1
    assert current().log[-1]["was"] == {"stage": "lab-loaded", "fingerprint": "lab", "value": None}
    rewound(loaded, CYCLE)  # Starting from it restores the adopted checkpoint.
    assert restored == ["1"] and calls == ["rewind 2026-11-01"]
    use(Progress(f))  # A later run finds it as the stage's own snapshot.
    assert load("p").origin.fingerprint == loaded.origin.fingerprint and current().log[-1]["reused"] == 1


def test_an_experiment_takes_params_and_adoptions_as_submitted(ferm, monkeypatch):
    @flow.experiment()
    def exp(x, p: P) -> dict:
        return x.report(dataset=load(f"prod-{p.cycle}").dataset)

    monkeypatch.setattr(type(exp), "preflight", lambda self: None)
    f, _ = ferm
    monkeypatch.setattr(sys.modules["ferment.lab.fermenter"], "fermenter", f)
    f.http.post("/checkpoints", {"message": "by hand"})
    adopt = {"loaded-prod-2026-11-01": {"checkpoint": "1", "value": {"dataset": "prod-2026-11-01"}}}
    report = exp.submitted(["cycle=2026-11-01", "groups=B"], adopt).run()
    assert report["params"]["groups"] == ["B"] and report["stages"][0]["adopted"] == 1
    with pytest.raises(ValueError, match="needs cycle"):
        exp.submitted([], {})


def _module_from(tmp_path, name: str, source: str):
    import importlib.util

    path = tmp_path / f"{name}.py"
    path.write_text(source)
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_docstrings_comments_and_formatting_dont_count_in_a_fingerprint_but_code_does(tmp_path):
    base = 'def f(x):\n    """Add one."""\n    return x + 1\n'
    variants = {
        "docstring": 'def f(x):\n    """Add one, now explained at length."""\n    return x + 1\n',
        "comment": 'def f(x):\n    """Add one."""\n    return x + 1  # the successor\n',
        "formatting": 'def f(x):\n    """Add one."""\n    return (x\n            + 1)\n',
        "code": 'def f(x):\n    """Add one."""\n    return x + 2\n',
    }
    same = flow.digest(_module_from(tmp_path, "base", base))
    got = {k: flow.digest(_module_from(tmp_path, f"m_{k}", v)) == same for k, v in variants.items()}
    assert got == {"docstring": True, "comment": True, "formatting": True, "code": False}


def test_data_made_with_one_stack_is_keyed_by_that_stack_not_the_arms():
    def stack(sha: str) -> Stack:
        return Stack(name="s", services={"events": Events(commit=sha).service(build=Build(command="make"))})

    @stage("world-{seed}", checkpoint=True, uses_stack=False)
    def world(seed: int, stack: Stack) -> None: ...

    @stage("served-{seed}", checkpoint=True)
    def served(seed: int) -> None: ...

    maker, other = stack("1" * 40), stack("2" * 40)
    as_arm = {"stack": "arm-1"}, {"stack": "arm-2"}
    made = [world.fingerprint({"seed": 1, "stack": maker}, a) for a in as_arm]
    assert made[0] == made[1]  # The arm's stack doesn't count...
    assert world.fingerprint({"seed": 1, "stack": other}, as_arm[0]) != made[0]  # ...the maker's does.
    serving = [served.fingerprint({"seed": 1}, a) for a in as_arm]
    assert serving[0] != serving[1]  # From here on, the arm's own code counts.
