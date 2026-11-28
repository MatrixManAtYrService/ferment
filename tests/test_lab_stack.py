import pytest
from pydantic import ValidationError

from ferment import template
from ferment.lab import control, stage
from ferment.lab.stack import LATEST, Build, Recipe, Stack, pinned, pinned_input

BUILD = Build(command="make", artifact="out/app")
DAGS = pinned("git@example.com:acme/dags.git", "9" * 40, inputs={"lib": pinned_input("git@example.com:acme/lib.git",
              "7" * 40)}, prepare=["x"], build=BUILD)  # fmt: skip
STACK = Stack(name="s", services={"worker": pinned("git@example.com:acme/worker.git", "8" * 40, build=BUILD),
                                  "dags": DAGS})  # fmt: skip


def test_a_stack_pins_everything_and_is_a_template(tmp_path):
    with pytest.raises(ValidationError):  # neither a commit nor LATEST
        Stack(name="s", services={"dags": pinned("r", "9" * 40, build=BUILD, inputs={"lib": {"repo": "r"}})})
    path = tmp_path / "t.json"
    path.write_text(STACK.as_template_json())
    loaded = template.load(path)  # what a consumer's apply reads
    assert loaded.services["dags"].inputs["lib"].commit == "7" * 40


def test_a_service_without_a_build_takes_its_registered_recipe(monkeypatch):
    with pytest.raises(ValidationError, match="no recipe for worker"):
        Stack(name="s", services={"worker": pinned("r", "8" * 40)})
    monkeypatch.setitem(template.RECIPES, "worker", Recipe(build=BUILD, prepare=["codemod"], run={"cmd": "x"}))
    stack = Stack(name="s", services={"worker": pinned("r", "8" * 40, prepare=["mine"])})
    assert stack.build_for("worker").command == "codemod && mine && make"
    assert stack.runs("worker")


def test_inputs_are_fetched_from_their_checkout():
    command = STACK.build_for("dags").command
    assert 'GIT_CONFIG_KEY_0="url.file://${FERMENT_INPUT_LIB}.insteadOf"' in command
    assert command.endswith("x && make")


def test_a_stack_goes_to_its_step_as_json_and_comes_back_a_stack(monkeypatch):
    from ferment.lab import steps

    got = []

    @steps.step()
    def apply_it(stack: Stack) -> None:
        got.append(stack)

    sent = {}
    monkeypatch.setattr(control, "run", lambda dag_id, conf, http=None: sent.update(conf=conf))
    control.remote(apply_it)(STACK)
    steps.call("apply_it", sent["conf"])
    assert got == [STACK]


PINNED = STACK


def test_a_stage_that_names_the_stack_is_made_again_when_a_pin_moves(monkeypatch):
    @stage("ready")
    def ready() -> None:
        print(PINNED)

    before = ready.fingerprint()
    moved = STACK.model_copy(update={"services": {**STACK.services, "worker": pinned("w", "1" * 40, build=BUILD)}})
    monkeypatch.setitem(ready.steps.__globals__, "PINNED", moved)
    assert ready.fingerprint() != before


def test_latest_is_a_branch_until_the_experiment_resolves_it_and_then_the_commit_everywhere(monkeypatch):
    from ferment.lab.experiment import ExperimentFn

    floating = Stack(name="f", services={
        "events": pinned("git@example.com:acme/events.git", LATEST, branch="development", build=BUILD),
        "dags": pinned("git@example.com:acme/dags.git", LATEST, build=BUILD,
                       inputs={"lib": pinned_input("git@example.com:acme/lib.git", "7" * 40)}),
    })  # fmt: skip
    assert floating.unresolved == ["events", "dags"]
    asked = []

    def commit_of(label, repo, branch):
        asked.append((label, repo.rsplit("/", 1)[-1], branch))
        return {"events": "e" * 40, "dags": "a" * 40}[label]

    pinned_stack = floating.resolved(commit_of)
    assert asked == [("events", "events.git", "development"), ("dags", "dags.git", "main")]
    assert pinned_stack.unresolved == [] and pinned_stack.commits == {
        "events": "e" * 40, "dags": "a" * 40, "dags.lib": "7" * 40,
    }  # fmt: skip
    assert pinned_stack.fingerprint != floating.fingerprint
    assert '"ref"' not in pinned_stack.as_template_json()  # what apply builds: commits only

    module_globals: dict = {"STACK": floating}  # the script's module: its STACK is what stages and steps read
    exec("def run(x):\n    return {'stack_seen': STACK.commits['events']}", module_globals)
    exp = ExperimentFn("e", module_globals["run"], floating)
    from ferment.lab.fermenter import fermenter

    monkeypatch.setattr(fermenter, "commit_of", commit_of)
    exp.set_inputs()
    assert module_globals["STACK"] is exp.stack and exp.stack.commits["events"] == "e" * 40
