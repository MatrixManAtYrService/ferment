import importlib.util
import pickle
import sys
import types

import pytest

from ferment.lab import control, preflight, steps
from ferment.lab.experiment import ExperimentFn, running
from ferment.needs import Need, about

GIT = Need("fetch:git.example.com", "GIT", serves="the code under test", for_builds=True)
MIRROR = Need("relay:mirror.example.com:443", "MIRROR", serves="packages for builds", for_builds=True)
DATA = Need("data:needs-test", "DATA", serves="prod data", runs="the data server near the person",
            person="browser sign-ins on that machine")  # fmt: skip


@steps.step(GIT, MIRROR)
def build_it(stack: object) -> None: ...


@steps.step()
def load_it(dataset: object) -> None: ...


@steps.step(DATA)
def fetch_it(dataset: object) -> None: ...


def test_a_need_is_its_capability_and_says_what_it_takes():
    assert DATA == "data:needs-test" and DATA in {"data:needs-test"} and repr(DATA) == "Need.DATA"
    assert about("data:needs-test") is DATA and about(DATA).person == "browser sign-ins on that machine"
    unknown = about("fetch:elsewhere")
    assert unknown.name == "fetch:elsewhere" and "fetches from elsewhere" in unknown.runs
    assert pickle.loads(pickle.dumps(DATA)).person == DATA.person


SCRIPT = """
from ferment.lab import control, experiment
from ferment.lab.control import load_it as load

def ready():
    control.build_it(None)
    load(None)

def run(x):
    control.fetch_it(None)
"""


def _module(source: str) -> types.ModuleType:
    mod = types.ModuleType("exp_script")
    mod.__file__ = "exp_script.py"
    exec(compile(source.replace("from ferment.lab.control import load_it as load", "load = print"), "exp_script.py",
                 "exec"), mod.__dict__)  # fmt: skip
    sys.modules["exp_script"] = mod
    import linecache

    linecache.cache["exp_script.py"] = (len(source), None, source.splitlines(True), "exp_script.py")
    return mod


class Sessions:
    def __init__(self, sessions):
        self.http = types.SimpleNamespace(get=lambda path: sessions)


def test_preflight_finds_the_steps_a_script_calls_and_what_they_need():
    mod = _module(SCRIPT)
    assert preflight.steps_used(mod) == {"build_it", "load_it", "fetch_it"}
    served = [{"fetches": ["git.example.com"], "relays": ["mirror.example.com:443"], "provides": []}]
    pf = preflight.check(mod, frozenset({GIT, MIRROR}), Sessions(served))
    assert pf.undeclared == {DATA: ["fetch_it"]} and not pf.ok
    assert "add Need.DATA" in pf.report()
    pf = preflight.check(mod, frozenset({GIT, MIRROR, DATA}), Sessions(served))
    assert pf.missing == [DATA] and "nobody attached serves DATA" in pf.report()
    served[0]["provides"] = ["data:needs-test"]
    pf = preflight.check(mod, frozenset({GIT, MIRROR, DATA}), Sessions(served))
    assert pf.ok and DATA.person in pf.report()  # says what it'll ask of the person


def test_an_experiment_wont_start_when_its_preflight_fails_and_steps_check_their_needs(monkeypatch):
    mod = _module(SCRIPT)
    fetch = control.remote(fetch_it)

    def body(x):
        fetch(None)  # needs DATA: not declared

    body.__module__ = mod.__name__
    exp = ExperimentFn("e", body, needs=frozenset({GIT}))
    monkeypatch.setattr(preflight, "fermenter", Sessions([]))
    with pytest.raises(preflight.PreflightFailed, match="add Need.DATA"):  # the script's: a change, not a wait
        exp.run()

    ok = preflight.Preflight(frozenset(), {}, frozenset())
    monkeypatch.setattr(ExperimentFn, "preflight", lambda self: ok)
    with pytest.raises(control.UndeclaredNeed, match="control.fetch_it needs Need.DATA; e doesn't declare it"):
        exp.run()
    assert running() is None  # cleared after


def test_stacks_already_built_here_need_nobody_attached(tmp_path):
    from ferment.lab.fermenter import FermenterError

    built = {("ledger", "1" * 40), ("worker", "2" * 40)}

    class Http:
        def get(self, path, **kw):
            return []  # nobody attached

        def post(self, path, body=None, **kw):
            assert path == "/builds/find"
            if (body["name"], body["commit"]) not in built:
                raise FermenterError("no build", 404)
            return {"id": 1}

    f = types.SimpleNamespace(http=Http())

    def script(stacks: str):
        path = tmp_path / f"s{abs(hash(stacks))}.py"
        path.write_text("from ferment.lab.stack import LATEST, Build, Stack, pinned\nB = Build(command='make')\n"
                        + stacks)  # fmt: skip
        spec = importlib.util.spec_from_file_location(path.stem, path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    before = ('BEFORE = Stack(name="b", services={"ledger": pinned("r/ledger", "1" * 40, build=B), '
              '"worker": pinned("r/worker", "2" * 40, build=B)})\n')  # fmt: skip
    declared = frozenset({GIT, MIRROR})
    pf = preflight.check(script(before), declared, f)
    assert pf.built and pf.missing == [] and "built here" in pf.report()

    after = 'AFTER = Stack(name="a", services={{"ledger": pinned("r/ledger", {}, build=B)}})\n'
    unbuilt = before + after.format('"3" * 40')
    assert preflight.check(script(unbuilt), declared, f).missing == sorted([GIT, MIRROR])
    latest = before + after.format("LATEST")
    assert not preflight.check(script(latest), declared, f).built  # LATEST: only a fetch says which commit
    assert not preflight.check(script("X = 1\n"), declared, f).built  # no stacks: nothing says it's all built
    assert preflight.check(script(before), frozenset({GIT, DATA}), f).missing == [DATA]  # not a build's: still waits
