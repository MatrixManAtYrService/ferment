import dataclasses
import datetime as dt

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from ferment.egress import EgressCache, create_egress_app
from ferment.lab import Fermenter, FermenterError, Recording, stage

CYCLE = dt.date(2026, 10, 24)
calls: list[str] = []


def record(what: str) -> None:  # not a constant: a list the steps named would be part of their fingerprint
    calls.append(what)


@dataclasses.dataclass(frozen=True)
class BackedOut:
    run_started: dt.datetime
    unposted: dict[str, int]


@stage("ready")
def ready() -> None:
    record("ready")


@stage("backout", after=ready)
def backed_out() -> BackedOut:
    record(f"backout {CYCLE}")
    return BackedOut(dt.datetime(2026, 10, 24, 11, 13, tzinfo=dt.UTC), {"r1": 3})


def fake_fermenter() -> tuple[Fermenter, list[str]]:
    """The checkpoint and stage endpoints, as ferment's server answers them."""
    app, cps, restored = FastAPI(), [], []

    @app.post("/checkpoints")
    def checkpoint(body: dict):
        cps.append({"id": len(cps) + 1, "value": None, **body})
        return cps[-1]

    @app.get("/stages/{name}")
    def stages(name: str, fingerprint: str | None = None):
        return [c for c in reversed(cps) if c.get("stage") == name and fingerprint in (None, c["fingerprint"])]

    @app.post("/checkpoints/{ref}/stage")
    def adopt(ref: str, body: dict):
        cps.append({"id": int(ref), **body})
        return cps[-1]

    @app.post("/checkpoints/{ref}/restore")
    def restore(ref: str):
        restored.append(ref)
        return {}

    return Fermenter("http://f", TestClient(app, base_url="http://f")), restored


def test_a_stage_is_made_once_then_restored_with_what_it_returned():
    calls.clear()
    f, restored = fake_fermenter()
    made = f.restore(backed_out)
    assert calls == ["ready", "backout 2026-10-24"] and restored == []  # made from scratch, `after` first
    again = f.restore(backed_out)
    assert calls == ["ready", "backout 2026-10-24"] and restored == ["2"]  # its snapshot, steps not rerun
    assert again == made and again.run_started.tzinfo is not None  # typed as returned


def test_changed_inputs_make_a_stage_again():
    calls.clear()
    f, _ = fake_fermenter()
    f.restore(backed_out)
    f.inputs["stack"] = "other commits"
    f.restore(backed_out)
    assert calls == ["ready", "backout 2026-10-24"] * 2


def test_the_fingerprint_counts_the_constants_the_steps_name_and_what_they_start_after():
    global CYCLE
    before, ready_before = backed_out.fingerprint(), ready.fingerprint()
    CYCLE, saved = dt.date(2026, 10, 25), CYCLE
    try:
        assert backed_out.fingerprint() != before
        assert ready.fingerprint() == ready_before  # ready doesn't name CYCLE
    finally:
        CYCLE = saved
    assert backed_out.fingerprint() == before
    assert backed_out.fingerprint({"stack": "x"}) != before


def test_errors_raise_with_the_servers_detail():
    app = FastAPI()

    @app.post("/time")
    def time():
        from fastapi import HTTPException

        raise HTTPException(409, "workload busy")

    f = Fermenter("http://f", TestClient(app, base_url="http://f"))
    with pytest.raises(FermenterError, match="409 workload busy"):
        f.restart_with_new_system_datetime(dt.datetime(2026, 10, 24, tzinfo=dt.UTC))


def test_egress_attempts_and_the_recording_used(tmp_path):
    egress = create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter")
    app = FastAPI()
    app.mount("/egress", egress)
    f = Fermenter("http://f", TestClient(app, base_url="http://f"))
    rec = Recording("cycle-1024")
    f.egress.use(rec)
    assert f.egress.recording() == "cycle-1024"
    mark = f.egress.seq()
    client = TestClient(egress)
    client.post("/cache/put", json={"key": "GET cos/v1/a", "status_code": 200, "body": "a"})
    client.get("/proxy/na/cos/v1/a")
    client.get("/proxy/na/cos/v1/b")
    assert [m["key"] for m in f.egress.misses(after=mark)] == ["GET cos/v1/b"]
    used = rec.used(f.egress.hits(after=mark))
    assert (
        used["matches_pinned"] is None
        and Recording("cycle-1024", used["manifest"]).used(f.egress.hits())["matches_pinned"]
    )


def test_a_checkpoint_taken_by_hand_can_be_adopted_as_a_stage():
    calls.clear()
    f, restored = fake_fermenter()
    value = BackedOut(dt.datetime(2026, 10, 24, 11, 13, tzinfo=dt.UTC), {})
    f.adopt(ready, 6, None)
    f.adopt(backed_out, 28, value)
    assert f.restore(backed_out) == value and restored == ["28"] and calls == []


def test_a_datasets_manifest_is_its_fragments_whatever_their_order():
    from ferment.lab.fermenter import dataset_manifest

    a = {"key": {"table": "a", "database": "d"}, "sha256": "1"}
    b = {"key": {"database": "d", "table": "b"}, "sha256": "2"}
    assert dataset_manifest([a, b]) == dataset_manifest([b, a])
    assert dataset_manifest([a, {**b, "sha256": "3"}]) != dataset_manifest([a, b])


def test_restores_and_clock_moves_say_what_happened(capsys):
    app = FastAPI()

    @app.post("/checkpoints/{ref}/restore")
    def restore(ref: str, restore_clock: bool | None = None):
        # `clock_restored` is what the server did: on a fermenter whose date
        # isn't driven it leaves the clock alone, and saying otherwise is how a
        # run comes to report a duration that ran backwards.
        return {"restored": {"id": 9}, "previous": {"id": 40}, "fake_now": "2026-10-25T01:04:45+00:00",
                "ready": True, "clock_restored": ref != "untimed"}  # fmt: skip

    @app.post("/time")
    def time_():
        return {"fake_now": "2026-10-24T11:13:00+00:00", "ready": False, "checkpoint": {"id": 41}}

    @app.get("/status")
    def status():  # ready by the time it's asked: a clock move the server gave up waiting on
        return {"workload": [{"name": "mysql", "ready": True}]}

    f = Fermenter("http://f", TestClient(app, base_url="http://f"))
    f.restore("day-1025-start")
    f.restart_with_new_system_datetime(dt.datetime(2026, 10, 24, 11, 13, tzinfo=dt.UTC))
    err = capsys.readouterr().err
    assert "restoring checkpoint day-1025-start" in err and "clock 2026-10-25T01:04:45, workload ready" in err
    assert "where it was: checkpoint 40" in err and "workload NOT ready; where it was: checkpoint 41" in err
    assert "workload ready after another" in err  # and then it waited until it was

    f.restore("untimed")  # the clock stayed where it was: don't claim a time it isn't at
    untimed = capsys.readouterr().err
    assert "workload ready" in untimed and "clock 2026-10-25" not in untimed


@stage("replayed", after=backed_out)
def replayed_from_backout() -> int:
    started = fermenter_under_test.value(backed_out).run_started  # names another stage
    return started.hour


fermenter_under_test: Fermenter


def test_a_stage_that_names_another_is_reused_and_reads_its_value_without_restoring_it():
    global fermenter_under_test
    calls.clear()
    f, restored = fake_fermenter()
    fermenter_under_test = f
    assert f.restore(replayed_from_backout) == 11
    first = replayed_from_backout.fingerprint(f.inputs)
    assert first == replayed_from_backout.fingerprint(f.inputs)  # no function address in it
    assert "Stage('backout')" in "".join(replayed_from_backout._inputs({}))
    restored.clear()
    assert f.restore(replayed_from_backout) == 11 and restored == ["3"]  # its snapshot: not made again
    with pytest.raises(FermenterError, match="hasn't been made"):
        f.value(ready.__class__("never", ready.steps))


def test_a_stage_dropped_for_good_is_made_again_not_restored():
    calls.clear()
    f, restored = fake_fermenter()
    f.restore(backed_out)
    f.http.get("/stages/backout")  # the fake's checkpoints don't say `parts`: usable
    stages = f.http.get("/stages/backout")
    assert stages and all(c.get("parts", True) for c in stages)
    from ferment.lab.fermenter import _usable

    assert _usable([{"id": 1, "parts": {}, "archive": None}, {"id": 2, "parts": {}, "archive": {"prefix": "x"}}]) == [
        {"id": 2, "parts": {}, "archive": {"prefix": "x"}}
    ]


@stage("copy", uses_stack=False)
def a_copy() -> None:
    record("copy")


@stage("replay", after=a_copy)
def a_replay() -> None:
    record("replay")


def test_a_stage_that_doesnt_use_the_stack_is_reused_when_the_code_changes():
    calls.clear()
    f, _ = fake_fermenter()
    f.inputs["stack"] = "billing-stack#aaa"
    f.restore(a_replay)
    f.inputs["stack"] = "billing-stack#bbb"  # a variation: other code
    f.restore(a_replay)
    assert calls == ["copy", "replay", "replay"]  # the copy reused, the replay made again


STACK_FOR_LOAD: object = None


@stage("load", uses_stack=False)
def load_with_a_stack() -> None:
    record(str(STACK_FOR_LOAD))


def test_a_stage_that_doesnt_use_the_stack_counts_a_stack_it_names_by_its_data_only(monkeypatch):
    from ferment.lab.stack import Build, Stack, pinned

    class DataStack(Stack):  # a consumer's: its template says what data to load too
        data: dict[str, list[str]] | None = None

    one = DataStack(name="s", services={"worker": pinned("r", "1" * 40, build=Build(command="make"))},
                    data={"x": ["t"]})  # fmt: skip
    two = one.model_copy(update={"services": {"worker": pinned("r", "2" * 40, build=Build(command="make"))}})
    monkeypatch.setitem(globals(), "STACK_FOR_LOAD", one)
    fp1 = load_with_a_stack.fingerprint({})
    monkeypatch.setitem(globals(), "STACK_FOR_LOAD", two)
    assert load_with_a_stack.fingerprint({}) == fp1  # other commits, same data: the same snapshot
    monkeypatch.setitem(globals(), "STACK_FOR_LOAD", two.model_copy(update={"data": {"y": ["t"]}}))
    assert load_with_a_stack.fingerprint({}) != fp1


def test_a_scripts_restores_and_clock_changes_keep_no_checkpoint_of_where_they_were_unless_asked():
    import datetime as dt

    from ferment.lab.fermenter import Fermenter

    sent = []

    class Http:
        def request(self, method, path, **kw):
            sent.append((path, kw.get("params"), kw.get("json")))
            return {"restored": {"id": 7}, "previous": None, "ready": True, "fake_now": "2026-11-01T00:00:00"}

        def post(self, path, body=None, **kw):
            return self.request("POST", path, json=body, **kw)

    f = Fermenter()
    f.http = Http()
    f.restore("loaded")
    f.restore("loaded", keep_where_it_was=True)
    f.restart_with_new_system_datetime(dt.datetime(2026, 11, 1, tzinfo=dt.UTC))
    assert [s[1] for s in sent[:2]] == [{"checkpoint_first": False}, {"checkpoint_first": True}]
    assert sent[2][0] == "/time" and sent[2][2]["checkpoint_first"] is False


def test_a_restore_the_server_gave_up_on_waits_until_the_workload_is_ready():
    import sys

    from ferment.lab.fermenter import Fermenter, FermenterError

    fermenter_mod = sys.modules["ferment.lab.fermenter"]  # (ferment.lab.fermenter, the name, is the instance)

    statuses = iter([[{"name": "ledger", "ready": False}, {"name": "mysql", "ready": True}],
                     [{"name": "ledger", "ready": True}, {"name": "mysql", "ready": True}]])  # fmt: skip

    class Http:
        def request(self, method, path, **kw):
            return {"restored": {"id": 7}, "previous": None, "ready": False, "fake_now": "2026-11-01T00:00:00"}

        def get(self, path, **kw):
            assert path == "/status"
            return {"workload": next(statuses)}

    f = Fermenter()
    f.http = Http()
    sleeps = []
    import pytest

    mp = pytest.MonkeyPatch()
    mp.setattr(fermenter_mod.time, "sleep", sleeps.append)
    try:
        f.restore("loaded")  # not ready when the server answered: waits, then goes on
        assert sleeps == [10.0]
        statuses = iter([[{"name": "ledger", "ready": False}]] * 1000)
        with pytest.raises(FermenterError, match="not ready after .* ledger"):
            f.await_ready(timeout_s=-1)
    finally:
        mp.undo()


def test_an_item_step_combines_in_the_dag_when_some_items_return_none(monkeypatch):
    """Airflow keeps no XCom for a mapped task that returns None: each item's
    result is wrapped, so combine gets one per item (survey_changes_since's
    tables with no changes return None)."""
    from ferment.lab import steps

    class Sql:
        def sql(self, sql: str, database: str | None = None):
            if "information_schema.tables" in sql:
                return []
            return [{"c": "3", "m": "0"}] if "`b`" in sql else [{"c": "0", "m": "0"}]

    monkeypatch.setattr(steps, "_fermenter", lambda: Sql())
    monkeypatch.setattr(
        steps, "_tables_with", lambda f, dbs, cols: {("db", t): ["created_timestamp"] for t in ("a", "b", "c")}
    )
    conf = {"databases": ["db"], "since": "2026-11-01T00:31:00+00:00"}
    entries = steps.plan_items("survey_changes_since", conf)
    results = [steps.each_item("survey_changes_since", conf, e["item"]) for e in entries]
    pushed = [r for r in results if r is not None]  # what Airflow hands combine
    out = steps.combine_items("survey_changes_since", conf, [e["item"] for e in entries], pushed)
    assert list(out["tables"]) == ["db.b"] and out["tables"]["db.b"]["created"] == 3


def test_a_stage_off_the_stack_still_counts_the_services_it_runs_and_the_code_it_relies_on(monkeypatch):
    """A back-out doesn't use the code under test but runs the ledger's backout jobs
    and the rewind's rules: a new ledger or new rules make it again, new DAGs
    don't, and a stage after it fingerprints it the same way it does."""
    import inspect
    import types

    from ferment.lab.stage import SERVICE

    rules = types.ModuleType("rules")
    real = inspect.getsource
    monkeypatch.setattr(inspect, "getsource", lambda o: rules.__dict__["src"] if o is rules else real(o))
    rules.src = "def rule(): pass\n"

    @stage("copy", uses_stack=False)
    def copy() -> None: ...

    @stage("backed-out", after=copy, uses_stack=False, runs=["ledger"], code=[rules])
    def backed_out() -> None: ...

    @stage("replayed", after=backed_out)
    def replayed() -> None: ...

    def inputs(bookkeeper: str, airflow: str) -> dict[str, str]:
        return {"stack": f"s#{bookkeeper}{airflow}", SERVICE + "ledger": bookkeeper,
                SERVICE + "dags": airflow}  # fmt: skip

    base = inputs("b1", "a1")
    assert copy.fingerprint(base) == copy.fingerprint(inputs("b2", "a2"))  # a data copy: no code counts
    assert backed_out.fingerprint(base) == backed_out.fingerprint(inputs("b1", "a2"))  # other services don't
    assert backed_out.fingerprint(base) != backed_out.fingerprint(inputs("b2", "a1"))  # the one it runs does
    assert replayed.fingerprint(base) != replayed.fingerprint(inputs("b1", "a2"))  # the stack counts for it
    before = backed_out.fingerprint(base)
    rules.src = "def rule(): return 1\n"
    assert backed_out.fingerprint(base) != before  # and its rules' source


def test_a_run_goes_on_past_a_failure_prod_went_on_past_and_only_that(monkeypatch):
    import datetime as dt

    from ferment.lab import airflow

    since = dt.datetime(2026, 11, 1, 0, 30, tzinfo=dt.UTC)

    class Http:
        def __init__(self, failed):
            self.failed, self.calls = failed, []

        def get(self, path, params=None):
            return {"task_instances": self.failed}

        def request(self, method, path, json=None, params=None):
            self.calls.append((method, path, json))

        def post(self, path, body):
            self.calls.append(("POST", path, body))

    def ti(task, run_after="2026-11-01T00:38:43Z"):
        return {"dag_id": "core_B", "dag_run_id": "r1", "task_id": task, "run_after": run_after}

    allowed = ["summarize.validate"]
    old = ti("other", run_after="2026-10-24T11:14:05Z")  # an earlier run's failure, in the snapshot: ignored
    http = Http([ti("summarize.validate"), old])
    assert airflow.carry_on(allowed, since, http) == ["core_B | summarize.validate"]
    assert http.calls == [
        ("PATCH", "/airflow/api/v2/dags/core_B/dagRuns/r1/taskInstances/summarize.validate", {"new_state": "success"}),
        ("POST", "/airflow/api/v2/dags/core_B/clearTaskInstances",
         {"dry_run": False, "dag_run_id": "r1", "only_failed": True, "reset_dag_runs": True}),
    ]  # fmt: skip
    http = Http([ti("summarize.validate"), ti("posting.post")])  # something else failed too: leave it
    assert airflow.carry_on(allowed, since, http) == [] and http.calls == []


def test_a_gate_restored_mid_poke_is_cleared_to_wait_again():
    import datetime as dt

    from ferment.lab import airflow

    class Http:
        calls: list = []

        def get(self, path, params=None):
            def ti(dag, run, task, after):
                return {"dag_id": dag, "dag_run_id": run, "task_id": task, "run_after": after}

            return {"task_instances": [
                ti("core_B", "r1", "ferment_gate_advance", "2026-11-01T00:48:17Z"),
                ti("core_C", "old", "ferment_gate_advance", "2026-10-24T11:00:00Z"),
                ti("core_B", "r1", "posting.post", "2026-11-01T00:48:17Z"),
            ]}  # fmt: skip

        def post(self, path, body):
            self.calls.append((path, body))

    http = Http()
    revived = airflow.revive_gates(["ferment_gate_advance"], dt.datetime(2026, 11, 1, 0, 30, tzinfo=dt.UTC), http)
    assert revived == ["core_B | ferment_gate_advance"]  # not another task, not an earlier run's
    clear = {"dry_run": False, "dag_run_id": "r1", "only_failed": True, "reset_dag_runs": True}
    assert http.calls == [("/airflow/api/v2/dags/core_B/clearTaskInstances", clear)]


class _Airflow:
    """Answer as Airflow `major` does through the fermenter's proxy, and record the calls."""

    def __init__(self, major, failed=()):
        self.major, self.failed, self.calls = major, list(failed), []

    def get(self, path, **kw):
        self.calls.append(("GET", path, kw.get("params")))
        if path == "/airflow/api/v2/version" and self.major == 2:
            raise FermenterError("GET: 404", 404)
        if path.endswith("/taskInstances"):
            return {"task_instances": self.failed}
        return {"dag_runs": [], "dags": []}

    def request(self, method, path, **kw):
        self.calls.append((method, path, kw.get("json")))
        return {}

    def post(self, path, body):
        self.calls.append(("POST", path, body))
        return {}


@pytest.mark.asks_airflow
def test_the_airflow_helpers_speak_whichever_major_is_running():
    from ferment.lab import airflow

    since = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
    two = _Airflow(2, failed=[{"dag_id": "core_B", "dag_run_id": "r1", "task_id": "t",
                               "execution_date": "2026-12-01T00:30:00+00:00"}])  # fmt: skip
    assert airflow.api(two) is airflow.V2
    assert airflow.carry_on(["t"], since, two) == ["core_B | t"]
    assert ("PATCH", "/airflow/api/v1/dags/core_B/dagRuns/r1/taskInstances/t",
            {"new_state": "success", "dry_run": False}) in two.calls  # fmt: skip
    airflow.runs("d", two)
    assert two.calls[-1] == ("GET", "/airflow/api/v1/dags/d/dagRuns", {"limit": 100, "order_by": "execution_date"})
    assert [c for c in two.calls if c[1].endswith("/version")] == [("GET", "/airflow/api/v2/version", None)]  # Once.

    three = _Airflow(3)
    assert airflow.api(three) is airflow.V3
    airflow.runs("d", three)
    assert three.calls[-1] == ("GET", "/airflow/api/v2/dags/d/dagRuns", {"limit": 100, "order_by": "run_after"})
