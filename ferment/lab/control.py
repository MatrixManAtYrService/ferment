"""The control VM's Airflow, from an experiment script: each step in
ferment.lab.steps, called here with the same signature, triggers its
DAG there and blocks until it finishes (humans watch it at /control/airflow),
then returns its result typed as the step declares. A failed run raises,
with the end of its log.

A consumer's own steps get the same treatment in its own module:

    # myproject/control.py
    from ferment.lab.control import *  # noqa: F403  (ferment's steps, as control.<step>)
    from ferment.lab.control import remote
    from myproject import steps

    apply = remote(steps.apply)

Preflight finds the steps a script calls as `control.<step>`, whichever
module `control` is.
"""

from __future__ import annotations

import functools
import inspect
import time
import typing
from collections.abc import Callable
from typing import Any

from pydantic import TypeAdapter

from ferment.lab import steps
from ferment.lab.experiment import running
from ferment.lab.fermenter import FermenterError, Http, fermenter

API = "/control/airflow/api/v2"
POLL_S = 5.0
SAY_EVERY_S = 300.0


class StepFailed(RuntimeError):
    pass


class UndeclaredNeed(RuntimeError):
    """A step needs something from near the person that the experiment didn't declare."""


def run(dag_id: str, conf: dict[str, Any], http: Http | None = None) -> Any:
    """Trigger control DAG `dag_id` with `conf`, wait for it; its result (JSON)."""
    http = http or fermenter.http
    http.request("PATCH", f"{API}/dags/{dag_id}", json={"is_paused": False})
    r = http.post(f"{API}/dags/{dag_id}/dagRuns", {"logical_date": None, "conf": conf})
    run_id = r["dag_run_id"]
    print(f"control: {dag_id} {run_id} (watch: /control/airflow/dags/{dag_id}/runs/{run_id})", flush=True)
    path = f"{API}/dags/{dag_id}/dagRuns/{run_id}"
    started, said = time.monotonic(), time.monotonic()
    while (state := http.get(path)["state"]) not in ("success", "failed"):
        if time.monotonic() - said >= SAY_EVERY_S:  # a line now and then, so a long step doesn't look stalled
            print(f"control: {dag_id} {state} ({(time.monotonic() - started) / 60:.0f}m)", flush=True)
            said = time.monotonic()
        time.sleep(POLL_S)
    print(f"control: {dag_id} {state} after {(time.monotonic() - started) / 60:.0f}m", flush=True)
    if state == "failed":
        raise StepFailed(f"{dag_id} {run_id} failed:\n{_log_tail(http, path)}")
    try:
        xcom = http.get(f"{path}/taskInstances/run/xcomEntries/return_value", params={"deserialize": True})
    except FermenterError as e:
        if e.status == 404:
            return None  # Airflow keeps no XCom for a task that returned None
        raise
    return xcom["value"]


def _log_tail(http: Http, path: str, lines: int = 40) -> str:
    """The end of the log of each task that failed in the run (an item step's
    failing item, by name), else of `run`."""
    try:
        tis = http.get(f"{path}/taskInstances")["task_instances"]
    except (FermenterError, KeyError, TypeError) as e:
        return f"(no log: {e})"
    failed = [ti for ti in tis if ti.get("state") == "failed"] or [ti for ti in tis if ti.get("task_id") == "run"]
    out = []
    for ti in failed:
        where = f"{path}/taskInstances/{ti['task_id']}/logs/{ti.get('try_number') or 1}"
        params: dict[str, Any] = {"full_content": True}
        if (ti.get("map_index") or -1) >= 0:
            params["map_index"] = ti["map_index"]
        name = ti.get("rendered_map_index") or ti["task_id"]
        try:
            content = http.get(where, params=params).get("content", "")
        except FermenterError as e:
            out.append(f"[{name}] (no log: {e})")
            continue
        if isinstance(content, list):  # Airflow 3: structured log events
            content = "\n".join(str(e.get("event", e)) if isinstance(e, dict) else str(e) for e in content)
        out.append(f"[{name}]\n" + "\n".join(str(content).splitlines()[-lines:]))
    return "\n".join(out) or "(no failed task found)"


def remote[**P, R](fn: Callable[P, R]) -> Callable[P, R]:
    """`fn` (a step), run as its control DAG: same arguments, same return type."""
    sig = inspect.signature(fn)
    returns = TypeAdapter(typing.get_type_hints(fn).get("return", Any))

    @functools.wraps(fn)
    def call(*args: P.args, **kwargs: P.kwargs) -> R:
        exp = running()
        # An experiment that derives its requirements from its parts checked them all before it started.
        derived = getattr(exp, "derived_requirements", False)
        if exp is not None and not derived and (undeclared := steps.STEP_NEEDS[fn.__name__] - exp.needs):
            names = ", ".join(f"Need.{n.name}" for n in sorted(undeclared))
            raise UndeclaredNeed(f"control.{fn.__name__} needs {names}; {exp.name} doesn't declare it")
        bound = sig.bind(*args, **kwargs)
        bound.apply_defaults()
        conf = {k: TypeAdapter(Any).dump_python(v, mode="json") for k, v in bound.arguments.items()}
        return returns.validate_python(run(fn.__name__, conf))

    return call


await_dag = remote(steps.await_dag)
await_task = remote(steps.await_task)
await_quiet = remote(steps.await_quiet)
survey_changes_since = remote(steps.survey_changes_since)
delete_rows_created_since = remote(steps.delete_rows_created_since)
digest_rows_written_since = remote(steps.digest_rows_written_since)
