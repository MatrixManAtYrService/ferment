import json
import types

from fastapi import FastAPI
from fastapi.testclient import TestClient

from ferment import experiments
from ferment.lab import fermenter, runner

OK = """
from ferment.lab import Experiment, experiment

@experiment()
def answer(x: Experiment):
    x.note(step="thinking")
    return x.report(answer=42)
"""

NEEDS_PROD = """
from ferment.lab import Experiment, Need, experiment

PROD = Need("data:prod", "PROD", serves="prod data")

@experiment(needs=[PROD])
def wants_prod(x: Experiment):
    return x.report()
"""

UNDECLARED = """
from ferment.lab import Experiment, Need, control, experiment, steps

PROD = Need("data:prod", "PROD", serves="prod data")

@steps.step(PROD)
def fetch_prod() -> None: ...

@experiment()
def fetches_quietly(x: Experiment):
    control.fetch_prod  # needs PROD, which it doesn't declare
    return x.report()
"""


def _service(tmp_path, monkeypatch, sessions=(), checked=None):
    """The router with a launcher that runs the runner right away, in-process."""
    from ferment.lab import checks

    monkeypatch.setattr(checks, "check", checked or (lambda script: None))  # ruff and ty: tests of their own
    alive = {"v": False}
    asked = iter(sessions) if callable(getattr(sessions, "__next__", None)) else None
    monkeypatch.setattr(fermenter, "http", types.SimpleNamespace(
        get=lambda path, **kw: list(next(asked) if asked else sessions)))  # fmt: skip
    app = FastAPI()
    app.include_router(experiments.experiments_router(tmp_path, runner.run, lambda run: alive["v"], lambda run: None))
    return TestClient(app), alive


def test_an_experiment_runs_and_leaves_its_report(tmp_path, monkeypatch):
    (tmp_path / "deployed.json").write_text('{"myproject": "abc"}')
    client, _ = _service(tmp_path, monkeypatch)
    meta = client.post("/experiments", json={"name": "answer.py", "script": OK, "who": "me"}).json()
    assert meta["deployed"] == {"myproject": "abc"} and meta["unit"] == "fermenter-experiment-1"
    done = client.get("/experiments/1").json()
    assert done["state"] == "succeeded" and done["report"]["answer"] == 42
    assert done["report"]["notes"][0]["step"] == "thinking"
    assert [r["id"] for r in client.get("/experiments").json()] == [1]


def test_nobody_attached_is_a_wait_not_a_failure(tmp_path, monkeypatch):
    from ferment.lab import preflight

    monkeypatch.setattr(preflight, "POLL_S", 0)
    states = []
    real = runner._status
    monkeypatch.setattr(runner, "_status", lambda run, **st: (states.append(st), real(run, **st)))
    prod = [{"provides": ["data:prod"]}]
    client, _ = _service(tmp_path, monkeypatch, sessions=iter([[], [], prod, prod]))  # attaches on the third look
    client.post("/experiments", json={"name": "wants_prod.py", "script": NEEDS_PROD})
    done = client.get("/experiments/1").json()
    assert done["state"] == "succeeded"
    waits = [st for st in states if st["state"] == "waiting"]
    assert len(waits) == 1 and "serving PROD" in waits[0]["waiting"]
    assert [st["state"] for st in states] == ["running", "waiting", "running", "succeeded"]


def test_an_undeclared_need_fails_as_needing_a_change(tmp_path, monkeypatch):
    client, _ = _service(tmp_path, monkeypatch, sessions=[])
    client.post("/experiments", json={"name": "fetches_quietly.py", "script": UNDECLARED})
    done = client.get("/experiments/1").json()
    assert done["state"] == "failed" and done["needs_change"] and done["report"] is None
    assert done["error"].startswith("needs a change: the script's declared needs") and "Need.PROD" in done["error"]


def test_scripts_are_checked_on_receipt(tmp_path, monkeypatch):
    client, _ = _service(tmp_path, monkeypatch)
    assert client.post("/experiments", json={"name": "x.py", "script": "def ("}).status_code == 422
    assert client.post("/experiments", json={"name": "../x.py", "script": OK}).status_code == 422
    assert client.get("/experiments/1").status_code == 404


def test_a_runner_that_vanished_without_a_word_died(tmp_path, monkeypatch):
    client, alive = _service(tmp_path, monkeypatch)
    monkeypatch.setattr(runner, "run", lambda run: None)
    run = tmp_path / "experiments" / "1"
    run.mkdir(parents=True)
    (run / "meta.json").write_text(json.dumps({"id": 1, "name": "x.py", "who": "me", "submitted_at": "t"}))
    (run / "status.json").write_text('{"state": "running"}')
    alive["v"] = True
    assert client.get("/experiments/1").json()["state"] == "running"
    alive["v"] = False
    assert client.get("/experiments/1").json()["state"] == "died"


def test_a_log_is_read_from_an_offset(tmp_path, monkeypatch):
    client, _ = _service(tmp_path, monkeypatch)
    client.post("/experiments", json={"name": "answer.py", "script": OK})
    log = tmp_path / "experiments" / "1" / "log"
    log.write_text("one\ntwo\n")
    first = client.get("/experiments/1/log").json()
    assert first["text"] == "one\ntwo\n" and first["state"] == "succeeded"
    assert client.get("/experiments/1/log", params={"offset": first["offset"]}).json()["text"] == ""


def test_a_script_that_fails_its_checks_never_runs(tmp_path, monkeypatch):
    from ferment.lab import checks

    def failing(script):
        raise checks.CheckFailed(f"{script.name}:\nty:\nunresolved-attribute")

    client, _ = _service(tmp_path, monkeypatch, checked=failing)
    client.post("/experiments", json={"name": "answer.py", "script": OK})
    done = client.get("/experiments/1").json()
    assert done["state"] == "failed" and done["error"].startswith("needs a change: the script doesn't pass its checks")
    assert "unresolved-attribute" in done["error"]
    assert not (tmp_path / "experiments" / "1" / "log").exists() or "thinking" not in (
        tmp_path / "experiments" / "1" / "log").read_text()  # fmt: skip


WITH_PAGE = """
from ferment.lab import Experiment, experiment
from ferment.lab.page import Chart, Charts, Page, Series, Table

def page(report):
    return Page(title=TITLE, blocks=[
        Charts("Answers", [Chart("by try", [Series("answer", [1, 2], [report["answer"], 43])])]),
        Table(["answer"], [[report["answer"]]]),
    ])

TITLE = "The answer"

@experiment(page=page)
def answer(x: Experiment):
    return x.report(answer=42)
"""


def test_an_experiment_with_a_page_renders_it_and_it_can_be_rendered_again(tmp_path, monkeypatch):
    client, _ = _service(tmp_path, monkeypatch)
    client.post("/experiments", json={"name": "answer.py", "script": WITH_PAGE, "who": "me"})
    row = client.get("/experiments").json()[0]
    assert row["state"] == "succeeded" and row["page"] is True
    html = client.get("/experiments/1/page").text
    assert "<title>The answer</title>" in html and '"y": [42, 43]' in html and "Experiment 1 (answer.py)" in html

    # The page function changed after the run: rendered again from the same report, no re-run.
    newer = WITH_PAGE.replace('TITLE = "The answer"', 'TITLE = "Still 42"')
    assert client.post("/experiments/1/page", json={"script": newer}).json()["page"] is True
    assert "<title>Still 42</title>" in client.get("/experiments/1/page").text
    assert "The answer" in (tmp_path / "experiments" / "1" / "answer.py").read_text()  # the run's script stays as run

    client.post("/experiments", json={"name": "answer.py", "script": OK, "who": "me"})  # no page=
    assert client.get("/experiments/2").json()["page"] is False
    assert client.get("/experiments/2/page").status_code == 404


def test_a_page_renders_the_same_from_the_report_here_as_on_the_fermenter(tmp_path, monkeypatch):
    client, _ = _service(tmp_path, monkeypatch)
    client.post("/experiments", json={"name": "answer.py", "script": WITH_PAGE, "who": "me"})
    served = client.get("/experiments/1/page").text
    meta = client.get("/experiments/1").json()
    exp = runner.load(tmp_path / "experiments" / "1" / "answer.py")
    assert runner.page_html(exp, meta["report"], meta) == served  # what `fmnt experiment page --here` writes


WITH_PROSE = """
from pathlib import Path

from ferment.lab import Experiment, experiment
from ferment.lab.page import Table, markdown

def page(report):
    return markdown(Path(__file__).with_suffix(".md").read_text(), {"answer": report["answer"]},
                    {"table": Table(["answer"], [[report["answer"]]])})

@experiment(page=page)
def answer(x: Experiment):
    return x.report(answer=42)
"""


def test_a_page_written_in_markdown_travels_with_its_script_and_can_be_reworded(tmp_path, monkeypatch):
    client, _ = _service(tmp_path, monkeypatch)
    prose = "# The answer is {answer}\n\nIt was asked.\n\n{{table}}\n"
    client.post("/experiments", json={"name": "answer.py", "script": WITH_PROSE, "who": "me", "prose": prose})
    assert client.get("/experiments/1").json()["page"] is True
    assert "<title>The answer is 42</title>" in client.get("/experiments/1/page").text

    # Reworded after the run: rendered again with the run's own script, no re-run.
    reworded = prose.replace("It was asked.", "Nobody remembers the question.")
    assert client.post("/experiments/1/page", json={"prose": reworded}).json()["page"] is True
    assert "Nobody remembers the question." in client.get("/experiments/1/page").text
    assert "It was asked." in (tmp_path / "experiments" / "1" / "answer.md").read_text()  # the run's words stay
