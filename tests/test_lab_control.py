import datetime as dt
from typing import Any

import pytest

from ferment.lab import control, steps
from ferment.lab.steps import AwaitedRun, RunState

T0 = dt.datetime(2026, 10, 24, 11, 13, tzinfo=dt.UTC)


def table(header: list[Any], *rows: list[Any]) -> str:
    """As `mysql --batch --table` prints a result: border, header, border, rows, border."""
    cells = [list(map(str, r)) for r in (header, *rows)]
    widths = [max(len(r[i]) for r in cells) for i in range(len(header))]
    border = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    line = lambda r: "| " + " | ".join(v.ljust(w) for v, w in zip(r, widths, strict=True)) + " |"  # noqa: E731
    return "\n".join([border, line(cells[0]), border, *map(line, cells[1:]), border]) + "\n"


class FakeHttp:
    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def get(self, path, **kw):
        self.calls.append(("GET", path, kw.get("params")))
        return self.answer("GET", path, kw)

    def post(self, path, body=None, **kw):
        self.calls.append(("POST", path, body))
        return self.answer("POST", path, {"json": body, **kw})

    def request(self, method, path, **kw):
        self.calls.append((method, path, kw.get("json")))
        return self.answer(method, path, kw)


def use(monkeypatch, http):
    from ferment.lab.fermenter import Fermenter

    f = Fermenter("http://f")
    f.http = http
    http.base_url = "http://f"
    monkeypatch.setattr(steps, "_fermenter", lambda: f)


class NoTask:
    def __init__(self, *_a, **_kw):
        self.updates: list[dict] = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return None

    def update(self, **kw):
        self.updates.append(kw)


def test_deletes_go_by_key_range_or_in_batches_per_table_and_skip_the_binlog(monkeypatch):
    monkeypatch.setattr(steps, "DELETE_BATCH", 2)
    monkeypatch.setattr(steps, "PK_SPAN", 10)
    # plan_action: ids 100.. made since (25 of them: 3 ranges of 10); fee_ctd: no integer key, batches
    left = {"plan_action": 25, "fee_ctd": 1}
    sqls = []

    def answer(method, path, kw):
        sql = kw["json"]["sql"]
        sqls.append(sql)
        if "column_key = 'PRI'" in sql:
            pk = ["id", "bigint", "auto_increment"] if "'plan_action'" in sql else ["uuid", "char", ""]
            return {"output": table(["c", "t", "e"], pk)}
        if "information_schema" in sql:
            assert "'billing_bookkeeper'" in sql and "'created_timestamp'" in sql
            return {"output": table(["db", "t", "c"],
                                    ["billing_bookkeeper", "fee_ctd", "created_timestamp"],
                                    ["billing_bookkeeper", "plan_action", "created_timestamp"])}  # fmt: skip
        assert "'2026-10-24 11:13:00'" in sql and kw["json"]["database"] == "billing_bookkeeper"
        if sql.startswith("SELECT MIN("):
            return {"output": table(["lo", "hi"], [100, 124])}
        assert "SET sql_log_bin = 0" in sql
        name = sql.split("`")[1] if "DELETE FROM `" not in sql else sql.split("DELETE FROM `")[1].split("`")[0]
        n = min(10 if name == "plan_action" else 2, left[name])
        left[name] -= n
        return {"output": table(["n"], [n])}

    use(monkeypatch, FakeHttp(answer))
    out = steps.call("delete_rows_created_since", {"databases": ["billing_bookkeeper"], "since": T0.isoformat()})
    assert out == {"billing_bookkeeper.fee_ctd": 1, "billing_bookkeeper.plan_action": 25} and left == {
        "plan_action": 0, "fee_ctd": 0}  # fmt: skip
    ranges = [q for q in sqls if "`id` >= " in q]
    assert len(ranges) == 3 and "`id` >= 120 AND `id` < 130" in ranges[-1]  # one scan for the ids, then by key


def test_await_dag_takes_the_run_at_the_logical_date_or_a_new_one(monkeypatch):
    monkeypatch.setattr(steps, "POLL_S", 0)
    polls = iter([
        [{"dag_run_id": "old", "logical_date": None, "state": "success"}],  # there before: not it
        [{"dag_run_id": "new", "logical_date": None, "state": "running"},
         {"dag_run_id": "old", "logical_date": None, "state": "success"}],
        [{"dag_run_id": "new", "logical_date": None, "state": "success"}],
    ])  # fmt: skip
    first = next(polls)

    def answer(method, path, kw):
        if path.endswith("/dags/~/dagRuns"):
            return {"dag_runs": []}
        if kw["params"].get("order_by"):
            return {"dag_runs": next(polls)}
        return {"dag_runs": first}

    use(monkeypatch, FakeHttp(answer))
    out = steps.call("await_dag", {"dag_id": "after_merchant_cycles", "logical_date": T0.isoformat()})
    assert AwaitedRun.model_validate(out) == AwaitedRun(dag_id="after_merchant_cycles", run_id="new",
                                                       state=RunState.SUCCESS)  # fmt: skip


def test_await_dag_gives_up_when_another_run_fails(monkeypatch):
    monkeypatch.setattr(steps, "POLL_S", 0)
    failed = iter([[{"dag_id": "x", "dag_run_id": "earlier"}],
                   [{"dag_id": "x", "dag_run_id": "earlier"},
                    {"dag_id": "merchant_cycle_core_A", "dag_run_id": "r1"}]])  # fmt: skip

    def answer(method, path, kw):
        if path.endswith("/dags/~/dagRuns"):
            return {"dag_runs": next(failed)}
        return {"dag_runs": []}

    use(monkeypatch, FakeHttp(answer))
    out = steps.call("await_dag", {"dag_id": "after_merchant_cycles", "logical_date": T0.isoformat()})
    assert (out["state"], out["failed"]) == ("failed", ["merchant_cycle_core_A/r1"])


def test_remote_sends_json_conf_and_returns_the_steps_type(monkeypatch):
    sent = {}

    def run(dag_id, conf, http=None):
        sent.update(dag_id=dag_id, conf=conf)
        return {"dag_id": "d", "run_id": "r", "state": "success", "failed": []}

    monkeypatch.setattr(control, "run", run)
    got = control.await_dag("d", logical_date=T0)
    when = T0.isoformat().replace("+00:00", "Z")
    assert sent == {"dag_id": "await_dag", "conf": {"dag_id": "d", "logical_date": when, "timeout_h": 12.0}}
    assert got == AwaitedRun(dag_id="d", run_id="r", state=RunState.SUCCESS)


def test_a_failed_control_run_raises_with_its_log():
    def answer(method, path, kw):
        if method == "POST":
            return {"dag_run_id": "r1"}
        if path.endswith("/taskInstances"):
            return {"task_instances": [{"task_id": "run", "state": "failed", "try_number": 1, "map_index": -1}]}
        if "/logs/" in path:
            return {"content": [{"event": "$ fmnt data load nope"}, {"event": "Error 404: Not Found"}]}
        return {"state": "failed"}

    with pytest.raises(control.StepFailed, match="(?s)data_load r1 failed.*Error 404"):
        control.run("data_load", {"dataset": {"name": "nope"}}, http=FakeHttp(answer))


def test_an_item_steps_failure_names_the_item_that_failed():
    asked = []

    def answer(method, path, kw):
        if method == "POST":
            return {"dag_run_id": "r1"}
        if path.endswith("/taskInstances"):
            return {"task_instances": [
                {"task_id": "plan", "state": "success", "try_number": 1, "map_index": -1},
                {"task_id": "each", "state": "success", "try_number": 1, "map_index": 0, "rendered_map_index": "a"},
                {"task_id": "each", "state": "failed", "try_number": 2, "map_index": 1,
                 "rendered_map_index": "PostAppSubActions J0AN8D"},
                {"task_id": "run", "state": "upstream_failed", "try_number": 0, "map_index": -1}]}  # fmt: skip
        if "/logs/" in path:
            asked.append((path, kw.get("params")))
            return {"content": [{"event": "RuntimeError: backout ended FAILED"}]}
        return {"state": "failed"}

    with pytest.raises(control.StepFailed, match=r"(?s)\[PostAppSubActions J0AN8D\].*backout ended FAILED"):
        control.run("unpost", {"jobs": []}, http=FakeHttp(answer))
    assert asked == [("/control/airflow/api/v2/dags/unpost/dagRuns/r1/taskInstances/each/logs/2",
                      {"full_content": True, "map_index": 1})]  # fmt: skip


def test_digests_sum_each_columns_checksums_over_what_was_written(monkeypatch):
    seen = []

    def answer(method, path, kw):
        sql = kw["json"]["sql"]
        seen.append(sql)
        if "column_name IN" in sql:
            return {"output": table(["db", "t", "c"], ["billing_bookkeeper", "plan_action", "created_timestamp"],
                                    ["billing_bookkeeper", "plan_action", "modified_timestamp"])}  # fmt: skip
        if "ordinal_position" in sql:
            return {"output": table(["c"], ["id"], ["fee_code"])}
        assert "`created_timestamp` >= '2026-10-24 11:13:00' OR `modified_timestamp` >= '2026-10-24 11:13:00'" in sql
        return {"output": table(["<rows>", "id", "fee_code"], [3, 111, 222])}

    use(monkeypatch, FakeHttp(answer))
    out = steps.call("digest_rows_written_since", {"databases": ["billing_bookkeeper"], "since": T0.isoformat()})
    assert out == {"billing_bookkeeper.plan_action": {"rows": 3, "columns": {"id": "111", "fee_code": "222"}}}
