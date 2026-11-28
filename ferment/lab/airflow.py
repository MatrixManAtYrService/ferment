"""The workload's Airflow (the DAGs under test), through the fermenter's
/airflow proxy: quick calls only. Waiting on a run is a control step
(`control.await_dag`).

The workload runs Airflow 2 or 3, whichever its stack built.
Their REST APIs differ in prefix and in a few names; `api()` asks the running
Airflow which it is, and every call here goes through what it returns.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import time
from typing import Any

from ferment.lab.fermenter import FermenterError, Http, fermenter


@dataclasses.dataclass(frozen=True)
class Api:
    """Name what differs between Airflow 2's REST API and Airflow 3's."""

    major: int
    prefix: str  # Every path starts here.
    due: str  # The field a run sorts by, and a run or task instance reports its due time in.
    queued_events: str  # Under /dags/{dag}/: the asset (in 2: dataset) events queued for the DAG.

    def __str__(self) -> str:
        return self.prefix

    def due_of(self, item: dict[str, Any]) -> str | None:
        """Return when a run or task instance was due, by whichever name this Airflow gives it."""
        return item.get(self.due) or item.get("logical_date")


V3 = Api(major=3, prefix="/airflow/api/v2", due="run_after", queued_events="assets/queuedEvents")
V2 = Api(major=2, prefix="/airflow/api/v1", due="execution_date", queued_events="datasets/queuedEvent")
API = V3.prefix  # Airflow 3's prefix, for callers that only run on 3 (the replay job's timeline).

ASK_AGAIN_S = 60.0  # A deploy can swap the Airflow major; believe an answer this long.
_asked: dict[int, tuple[float, Api]] = {}


def api(http: Http | None = None) -> Api:
    """Ask the workload's Airflow which major it is, and return that major's API.

    Airflow 3 answers /api/v2/version; Airflow 2 has no /api/v2 and answers 404.
    """
    http = http or fermenter.http
    asked = _asked.get(id(http))
    if asked is not None and time.monotonic() - asked[0] < ASK_AGAIN_S:
        return asked[1]
    try:
        http.get(f"{V3.prefix}/version")
        found = V3
    except FermenterError as e:
        if e.status != 404:
            raise
        found = V2
    _asked[id(http)] = (time.monotonic(), found)
    return found


def unpause(pattern: str, http: Http | None = None) -> list[str]:
    """Unpause every DAG whose id matches `pattern` (Airflow's: SQL LIKE, `%` for any); their ids."""
    http = http or fermenter.http
    API = api(http)
    r = http.request(
        "PATCH", f"{API}/dags", params={"dag_id_pattern": pattern, "update_mask": "is_paused"},
        json={"is_paused": False},
    )  # fmt: skip
    return [d["dag_id"] for d in r["dags"]]


def trigger(dag: str, logical_date: dt.datetime, http: Http | None = None) -> str:
    """Start a run of `dag` (unpaused first) at `logical_date`; its run id."""
    http = http or fermenter.http
    API = api(http)
    http.request("PATCH", f"{API}/dags/{dag}", json={"is_paused": False})
    r = http.post(f"{API}/dags/{dag}/dagRuns", {"logical_date": logical_date.isoformat()})
    return r["dag_run_id"]


def emit_asset_event(uri: str, http: Http | None = None) -> None:
    """Record an event on the asset (in Airflow 2: dataset) at `uri`, as a producing task's outlet would.

    The scheduler then starts a run of each DAG scheduled on the asset, unless it is paused. Such a run
    is due when the event arrives (by the workload's clock), as it is in prod.
    """
    http = http or fermenter.http
    API = api(http)
    if API.major == 2:
        http.post(f"{API}/datasets/events", {"dataset_uri": uri, "extra": {}})
        return
    found = [a for a in http.get(f"{API}/assets", params={"uri_pattern": uri})["assets"] if a["uri"] == uri]
    if not found:
        raise FermenterError(f"no asset {uri}: no parsed DAG names it")
    http.post(f"{API}/assets/events", {"asset_id": found[0]["id"], "extra": {}})


def pause(dag: str, paused: bool = True, http: Http | None = None) -> None:
    """Pause `dag` (or, with `paused=False`, let it go on). The scheduler starts no run and no task of a
    paused DAG, and keeps the asset events queued for it until it is unpaused."""
    http = http or fermenter.http
    http.request("PATCH", f"{api(http)}/dags/{dag}", params={"update_mask": "is_paused"}, json={"is_paused": paused})


def set_variable(key: str, value: str, http: Http | None = None) -> None:
    """Set an Airflow Variable (it is in Airflow's database: snapshots keep it)."""
    http = http or fermenter.http
    API = api(http)
    try:
        http.request("PATCH", f"{API}/variables/{key}", json={"key": key, "value": value})
    except FermenterError as e:
        if e.status != 404:
            raise
        http.post(f"{API}/variables", {"key": key, "value": value})


def await_run(dag: str, states: tuple[str, ...] = ("success",), timeout_s: float = 600.0,
              http: Http | None = None) -> dict:  # fmt: skip
    """Wait (minutes at most) until `dag`'s newest run is in one of `states`, and return it.

    `states=()` waits only for a run to exist. Raise if the run fails instead, or none comes in time.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        found = runs(dag, http)
        if found and (not states or found[-1]["state"] in states):
            return found[-1]
        if found and found[-1]["state"] == "failed" and "failed" not in states:
            raise FermenterError(f"{dag} {found[-1]['dag_run_id']} failed")
        if time.monotonic() > deadline:
            raise FermenterError(f"{dag}: no run in {states or 'any state'} after {timeout_s:.0f}s")
        time.sleep(2)


def await_task(dag: str, run_id: str, task_id: str, states: tuple[str, ...], timeout_s: float = 900.0,
               http: Http | None = None) -> str:  # fmt: skip
    """Wait (minutes at most) until a task instance is in one of `states`, and return the state."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            state = task_state(dag, run_id, task_id, http)
        except FermenterError as e:
            if e.status != 404:
                raise
            state = None
        if state in states:
            return str(state)
        if state in ("failed", "upstream_failed"):
            raise FermenterError(f"{dag} {task_id} is {state}")
        if time.monotonic() > deadline:
            raise FermenterError(f"{dag} {task_id} is {state}, not in {states}, after {timeout_s:.0f}s")
        time.sleep(2)


def failed_tasks(http: Http | None = None) -> list[str]:
    """Every task instance that failed (not those only upstream of one), as
    `dag | task`: what a run that failed without wanting anything from outside
    failed on."""
    http = http or fermenter.http
    API = api(http)
    r = http.get(f"{API}/dags/~/dagRuns/~/taskInstances", params={"state": "failed", "limit": 100})
    return sorted(f"{t['dag_id']} | {t['task_id']}" for t in r["task_instances"])


def carry_on(task_ids: list[str], since: dt.datetime, http: Http | None = None) -> list[str]:
    """Go on past failures prod's own run went on past: if every task that failed in
    a run due at or after `since` is one of `task_ids`, mark each successful and
    clear what failed upstream of it (only_failed: its upstream_failed downstream),
    so the run carries on as prod's did. What the task itself wrote stays (e.g. a
    validation it rejected). Those marked, as `dag | task`; none (nothing done) if
    another task failed too, or nothing did."""
    http = http or fermenter.http
    API = api(http)
    r = http.get(f"{API}/dags/~/dagRuns/~/taskInstances", params={"state": "failed", "limit": 100})
    failed = [t for t in r["task_instances"] if _at_or_after(API.due_of(t), since)]
    if not failed or any(t["task_id"] not in task_ids for t in failed):
        return []
    for t in failed:
        run = f"{API}/dags/{t['dag_id']}/dagRuns/{t['dag_run_id']}"
        # Airflow 2 only pretends to set a state unless told otherwise; Airflow 3 refuses the field.
        really = {"dry_run": False} if API.major == 2 else {}
        http.request("PATCH", f"{run}/taskInstances/{t['task_id']}", json={"new_state": "success", **really})
        clear = {"dry_run": False, "dag_run_id": t["dag_run_id"], "only_failed": True, "reset_dag_runs": True}
        http.post(f"{API}/dags/{t['dag_id']}/clearTaskInstances", clear)
    return sorted(f"{t['dag_id']} | {t['task_id']}" for t in failed)


def revive_gates(task_ids: list[str], since: dt.datetime, http: Http | None = None) -> list[str]:
    """Clear the gate tasks (`task_ids`) that failed in runs due at or after `since`,
    and what failed behind them, so they wait at their gate again. A snapshot
    taken while a gate was poking restores that poke as a task nobody runs, and
    Airflow then fails it: the run can't get past the gate. Those cleared, as `dag | task`."""
    http = http or fermenter.http
    API = api(http)
    r = http.get(f"{API}/dags/~/dagRuns/~/taskInstances", params={"state": "failed", "limit": 100})
    dead = [t for t in r["task_instances"] if t["task_id"] in task_ids and _at_or_after(API.due_of(t), since)]
    for t in dead:
        clear = {"dry_run": False, "dag_run_id": t["dag_run_id"], "only_failed": True, "reset_dag_runs": True}
        http.post(f"{API}/dags/{t['dag_id']}/clearTaskInstances", clear)
    return sorted(f"{t['dag_id']} | {t['task_id']}" for t in dead)


def _at_or_after(iso: str | None, since: dt.datetime) -> bool:
    return iso is not None and dt.datetime.fromisoformat(iso.replace("Z", "+00:00")) >= since


# Gates (a build-time codemod adds them to the DAGs: a sensor per gate that pokes
# Variable ferment_hold_<gate>): points a run can be held at. A hold is
# an Airflow Variable, so it's in Airflow's database and in every snapshot:
# a run restored at a gate is still held there until it's released.


def hold(gate: str, http: Http | None = None) -> None:
    """Runs that reach gate `gate` wait there (until `release`)."""
    http = http or fermenter.http
    API = api(http)
    key = f"ferment_hold_{gate}"
    try:
        http.request("PATCH", f"{API}/variables/{key}", json={"key": key, "value": "held"})
    except FermenterError as e:
        if e.status != 404:
            raise
        http.post(f"{API}/variables", {"key": key, "value": "held"})


def release(gate: str, http: Http | None = None) -> None:
    """Runs waiting at gate `gate` go on (within a poke: ~10 s), and later ones pass it."""
    http = http or fermenter.http
    API = api(http)
    try:
        http.request("DELETE", f"{API}/variables/ferment_hold_{gate}")
    except FermenterError as e:
        if e.status != 404:
            raise


def ensure_parsed(dag: str, task_ids: list[str], timeout_s: float = 300.0, http: Http | None = None) -> None:
    """Wait until Airflow serves `dag` with `task_ids` (e.g. a build's gates): after a
    deploy or a restore it serves what its database had until it parses the files."""
    http = http or fermenter.http
    API = api(http)
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            have = {t["task_id"] for t in http.get(f"{API}/dags/{dag}/tasks")["tasks"]}
        except FermenterError as e:
            if e.status != 404:
                raise
            have = set()
        missing = sorted(set(task_ids) - have)
        if not missing:
            return
        if time.monotonic() > deadline:
            raise FermenterError(f"Airflow still serves {dag} without {missing} after {timeout_s:.0f}s")
        time.sleep(10)


def dags(tag: str, http: Http | None = None) -> list[str]:
    """The ids of the DAGs tagged `tag` (e.g. `cycle=daily`)."""
    http = http or fermenter.http
    API = api(http)
    return sorted(d["dag_id"] for d in http.get(f"{API}/dags", params={"tags": tag, "limit": 1000})["dags"])


def runs(dag: str, http: Http | None = None) -> list[dict]:
    """`dag`'s runs, oldest first: run_id, state, logical_date, start_date, end_date, run_type."""
    http = http or fermenter.http
    API = api(http)
    return http.get(f"{API}/dags/{dag}/dagRuns", params={"limit": 100, "order_by": API.due})["dag_runs"]


def run_at(dag: str, logical_date: dt.datetime, http: Http | None = None) -> dict | None:
    """`dag`'s run at `logical_date` (a scheduled run's), if there is one."""
    for r in runs(dag, http):
        if (
            r.get("logical_date")
            and dt.datetime.fromisoformat(r["logical_date"].replace("Z", "+00:00")) == logical_date
        ):
            return r
    return None


def task_state(dag: str, run_id: str, task_id: str, http: Http | None = None) -> str | None:
    """A task instance's state (None: not yet scheduled)."""
    http = http or fermenter.http
    API = api(http)
    return http.get(f"{API}/dags/{dag}/dagRuns/{run_id}/taskInstances/{task_id}")["state"]


def task_states(dag: str, run_id: str, http: Http | None = None) -> dict[str, str | None]:
    """Every task instance of a run: task_id -> state."""
    http = http or fermenter.http
    API = api(http)
    r = http.get(f"{API}/dags/{dag}/dagRuns/{run_id}/taskInstances", params={"limit": 1000})
    return {t["task_id"]: t["state"] for t in r["task_instances"]}


def clear_failed(dag: str, run_id: str, http: Http | None = None) -> list[str]:
    """Rerun a run's failed tasks (and what they hold up), as `Clear` on its failed
    tasks does in the UI; the tasks cleared."""
    http = http or fermenter.http
    API = api(http)
    r = http.post(f"{API}/dags/{dag}/clearTaskInstances",
                  {"dag_run_id": run_id, "only_failed": True, "dry_run": False, "reset_dag_runs": True})  # fmt: skip
    return sorted(t["task_id"] for t in r.get("task_instances", []))


def forget(dag_ids: list[str], since: dt.datetime | None = None, http: Http | None = None) -> int:
    """Delete every run of `dag_ids` (failing the unfinished first) and the asset
    events they have queued: as if those DAGs had never run (an experiment's start, on whatever Airflow history
    the snapshot it starts from had). How many runs went.

    With `since`, delete only the runs due then or later, and keep the earlier ones.
    """
    http = http or fermenter.http
    API = api(http)
    gone = 0
    for dag in dag_ids:
        for r in runs(dag, http):
            if since is not None and not _at_or_after(API.due_of(r), since):
                continue
            path = f"{API}/dags/{dag}/dagRuns/{r['dag_run_id']}"
            if r["state"] in ("queued", "running"):  # Airflow deletes only finished runs
                http.request("PATCH", path, json={"state": "failed"})
            http.request("DELETE", path)
            gone += 1
        try:  # every one: Airflow's default is those queued before now, and a rewound
            # clock (an experiment run again from the same fake time) leaves later ones
            http.request("DELETE", f"{API}/dags/{dag}/{API.queued_events}", params={"before": "9999-12-31T00:00:00Z"})
        except FermenterError as e:
            if e.status != 404:  # none queued
                raise
    return gone


def ensure_pool(name: str, slots: int, include_deferred: bool = False, http: Http | None = None) -> None:
    """Pool `name` exists with `slots` (and `include_deferred`): pools are made by hand
    in each Composer environment, so a DAG that names one waits forever ("scheduled")
    in an Airflow that lacks it. It's in Airflow's database: snapshots keep it."""
    http = http or fermenter.http
    API = api(http)
    body = {"name": name, "slots": slots, "include_deferred": include_deferred}
    try:
        http.request("PATCH", f"{API}/pools/{name}", json=body)
    except FermenterError as e:
        if e.status != 404:
            raise
        http.post(f"{API}/pools", body)
