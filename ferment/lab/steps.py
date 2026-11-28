"""Experiment steps that take longer than a minute, as they run on the
control VM: each is a DAG of the same name in the control VM's Airflow
(ferment.lab.harness: `dags()`), which the script triggers and blocks on
(ferment.lab.control) while humans watch there. A consumer adds its own
steps with `@step` in a module the control VM's DAG file imports.

Each is a typed function: its DAG run's conf is validated into the
arguments, and what it returns (as JSON) is the run's result. Steps reach
the fermenter over its HTTP API (FMNT_SERVER_URL, the server beside them);
what they print is the task log.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import enum
import os
import time
import typing
from collections.abc import Callable
from typing import Any

from pydantic import BaseModel, TypeAdapter, validate_call

from ferment.lab import airflow
from ferment.lab.fermenter import Fermenter, FermenterError
from ferment.needs import Need


class RunState(enum.StrEnum):
    """Airflow's terminal DAG-run states (and the ones on the way)."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


class AwaitedRun(BaseModel):
    dag_id: str
    run_id: str | None
    state: RunState
    failed: list[str] = []  # other runs that failed meanwhile ("dag_id/run_id"): why it never came


STEPS: dict[str, Callable[..., Any]] = {}
# What each step needs from near the person (ferment.needs): an experiment
# that calls it must declare these, and someone attached must serve them.
STEP_NEEDS: dict[str, frozenset[Need]] = {}


@dataclasses.dataclass(frozen=True)
class Items:
    """A step that works through many items (tables, jobs), in parts, so its
    DAG shows each item as a task of its own (ferment.lab.harness):

    - `plan(**args)`: the items (JSON-able);
    - `each(item, **args)`: one item's result;
    - `combine(items, results, **args)`: the step's result from them all;
    - `label(item)`: an item's name in the DAG;
    - `parallel`: how many items at once (1: in order, one at a time).

    Each part takes the step's own arguments. Called directly (a script on
    the same machine, a test), the step runs the parts in order (`sequentially`)."""

    plan: Callable[..., list[Any]]
    each: Callable[..., Any]
    combine: Callable[..., Any]
    label: Callable[[Any], str]
    parallel: int = 1


ITEMS: dict[str, Items] = {}


def step[F: Callable[..., Any]](*needs: Need, items: Items | None = None) -> Callable[[F], F]:
    def register(fn: F) -> F:
        STEPS[fn.__name__] = fn
        STEP_NEEDS[fn.__name__] = frozenset(needs)
        if items is not None:
            ITEMS[fn.__name__] = items
        return fn

    return register


def _json(value: Any, hint: Any = Any) -> Any:
    return TypeAdapter(hint).dump_python(value, mode="json")


def _returns(fn: Callable[..., Any]) -> Any:
    return typing.get_type_hints(fn).get("return", Any)


def call(name: str, conf: dict[str, Any]) -> Any:
    """Run step `name` with a DAG run's conf; its result as JSON."""
    fn = STEPS[name]
    return _json(validate_call(fn)(**conf), _returns(fn))


def sequentially(name: str, **args: Any) -> Any:
    """An item step's parts, one item after another: its result (typed)."""
    spec = ITEMS[name]
    found = spec.plan(**args)
    return spec.combine(found, [spec.each(item, **args) for item in found], **args)


# The parts on their own, from a DAG run's conf and the parts before them (JSON
# in and out: what Airflow passes between tasks).


def plan_items(name: str, conf: dict[str, Any]) -> list[dict[str, Any]]:
    """`[{"item": ..., "label": ...}]` for the DAG's mapped task."""
    spec = ITEMS[name]
    found = validate_call(spec.plan)(**conf)
    return [{"item": _json(item, _item_type(spec)), "label": spec.label(item)} for item in found]


def each_item(name: str, conf: dict[str, Any], item: Any) -> dict[str, Any]:
    """`{"result": ...}`, never a bare result: Airflow keeps no XCom for a mapped
    task that returns None, so combine would get fewer results than items."""
    spec = ITEMS[name]
    return {"result": _json(validate_call(spec.each)(item, **conf), _returns(spec.each))}


def combine_items(name: str, conf: dict[str, Any], items: list[Any], results: list[dict[str, Any]]) -> Any:
    spec = ITEMS[name]
    unwrapped = [r["result"] for r in results]
    return _json(validate_call(spec.combine)(items, unwrapped, **conf), _returns(STEPS[name]))


def _item_type(spec: Items) -> Any:
    (first, *_) = typing.get_type_hints(spec.each).values()  # each's first parameter: the item
    return first


def _fermenter() -> Fermenter:
    return Fermenter(os.environ.get("FMNT_SERVER_URL", "http://127.0.0.1:8400"))


# -- the workload's Airflow ----------------------------------------------------------

POLL_S = 30.0
# Task-instance states that mean work is under way or about to be.
BUSY = ("running", "queued", "scheduled", "deferred", "up_for_retry", "restarting")
# Quiet this many polls in a row: an asset event or a message in flight shows up within one.
QUIET_POLLS = 3


@step()
def await_dag(dag_id: str, logical_date: dt.datetime, timeout_h: float = 12.0) -> AwaitedRun:
    """Wait for a run of `dag_id` in the workload's Airflow to finish: the one at
    `logical_date`, or else the first one that appears after this starts
    (asset-triggered runs have no logical date of their own). Returns early,
    failed, if any other run fails meanwhile (the awaited one would never come)."""
    http = _fermenter().http
    api = airflow.api(http)

    def runs(path: str, **params: Any) -> list[dict[str, Any]]:
        return http.get(f"{api}/dags/{path}/dagRuns", params={"limit": 100, **params})["dag_runs"]

    seen = {r["dag_run_id"] for r in runs(dag_id)}
    # newest first: a copy of prod has more old failed runs than a page holds (see _runs)
    failed_before = {f"{r['dag_id']}/{r['dag_run_id']}" for r in runs("~", state="failed", order_by=f"-{api.due}")}
    deadline = time.monotonic() + timeout_h * 3600
    while time.monotonic() < deadline:
        mine = [
            r
            for r in runs(dag_id, order_by=f"-{api.due}")
            if _same_time(r.get("logical_date"), logical_date) or r["dag_run_id"] not in seen
        ]
        if mine and mine[0]["state"] in (RunState.SUCCESS, RunState.FAILED):
            r = mine[0]
            print(f"{dag_id} {r['dag_run_id']}: {r['state']}", flush=True)
            return AwaitedRun(dag_id=dag_id, run_id=r["dag_run_id"], state=RunState(r["state"]))
        failed = sorted(
            {f"{r['dag_id']}/{r['dag_run_id']}" for r in runs("~", state="failed", order_by=f"-{api.due}")}
            - failed_before
        )
        if failed:
            print(f"failed meanwhile: {', '.join(failed)}", flush=True)
            return AwaitedRun(dag_id=dag_id, run_id=mine[0]["dag_run_id"] if mine else None,
                              state=RunState.FAILED, failed=failed)  # fmt: skip
        print(f"{dag_id}: {mine[0]['state'] if mine else 'not started'}", flush=True)
        time.sleep(POLL_S)
    raise TimeoutError(f"{dag_id} didn't finish in {timeout_h}h")


class AwaitedTask(BaseModel):
    dag_id: str
    run_id: str | None  # None: no run at that logical date appeared
    task_id: str
    state: str | None  # the task's state when the step ended
    reached: bool  # it got to one of the states asked for
    held: bool  # ...and was still in them `stay_s` later
    seen: list[str] = []  # every state it was seen in, in order


@step()
def await_task(
    dag_id: str, logical_date: dt.datetime, task_id: str, states: list[str], stay_s: float = 0.0, timeout_h: float = 1.0
) -> AwaitedTask:
    """Wait for task `task_id` of `dag_id`'s run at `logical_date` (a scheduled run:
    it may not exist yet) to be in one of `states`, then watch it for `stay_s` more:
    `held` says it never left them meanwhile. Doesn't raise when it isn't reached:
    the result says what it saw, for the experiment to judge."""
    f = _fermenter()
    api = airflow.api(f.http)
    deadline = time.monotonic() + timeout_h * 3600
    run_id, state, seen = None, None, []

    def look() -> str | None:
        nonlocal run_id
        if run_id is None:
            r = next((r for r in _dag_runs(f, dag_id) if _same_time(r.get("logical_date"), logical_date)), None)
            if r is None:
                return None
            run_id = r["dag_run_id"]
        try:
            return f.http.get(f"{api}/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}")["state"]
        except FermenterError as e:
            if e.status != 404:
                raise
            return None

    def saw(now: str | None) -> None:
        if not seen or seen[-1] != str(now):
            print(f"{dag_id} {run_id or '(no run yet)'} {task_id}: {now}", flush=True)
            seen.append(str(now))

    while time.monotonic() < deadline:
        state = look()
        saw(state)
        if state in states:
            break
        time.sleep(5)
    else:
        return AwaitedTask(dag_id=dag_id, run_id=run_id, task_id=task_id, state=state, reached=False, held=False,
                           seen=seen)  # fmt: skip
    until = time.monotonic() + stay_s
    while time.monotonic() < until:
        time.sleep(5)
        state = look()
        saw(state)
        if state not in states:
            return AwaitedTask(dag_id=dag_id, run_id=run_id, task_id=task_id, state=state, reached=True, held=False,
                               seen=seen)  # fmt: skip
    return AwaitedTask(dag_id=dag_id, run_id=run_id, task_id=task_id, state=state, reached=True, held=True,
                       seen=seen)  # fmt: skip


class Quiet(BaseModel):
    runs: dict[str, str]  # every run of the DAGs looked at, "dag_id/run_id" -> state
    waiting: list[str] = []  # runs left running because a task of theirs was deferred (`allow_deferred`)


@step()
def await_quiet(
    tag: str, allow_deferred: bool = False, holding: list[str] | None = None, timeout_h: float = 2.0
) -> Quiet:
    """Wait until no run of the DAGs tagged `tag` is queued or running, and none of them
    holds a queued asset event, QUIET_POLLS polls in a row: whatever the runs were going
    to do, they've done (a failed task holds up the rest of its fan, so this is how a
    stuck fan looks once settled). A queued event is a run about to be made (between
    one DAG finishing and the next it triggers starting, nothing is running), unless
    the DAG waits for more (an AssetAll, e.g. the fan's after DAG while a group is stuck):
    name those in `holding`. With `allow_deferred`, a run whose only live tasks are
    deferred counts as quiet (e.g. a before run waiting on the previous fan)."""
    f = _fermenter()
    api = airflow.api(f.http)
    dag_ids = sorted(d["dag_id"] for d in f.http.get(f"{api}/dags", params={"tags": tag, "limit": 1000})["dags"])
    deadline, quiet = time.monotonic() + timeout_h * 3600, 0
    while time.monotonic() < deadline:
        busy, waiting, everything = [], [], {}
        for dag in dag_ids:
            for r in _dag_runs(f, dag):
                key = f"{dag}/{r['dag_run_id']}"
                everything[key] = r["state"]
                if r["state"] not in ("queued", "running"):
                    continue
                if allow_deferred and r["state"] == "running":
                    tis = f.http.get(f"{api}/dags/{dag}/dagRuns/{r['dag_run_id']}/taskInstances",
                                     params={"limit": 1000})["task_instances"]  # fmt: skip
                    live = {t["state"] for t in tis if t["state"] in BUSY}
                    if live == {"deferred"}:
                        waiting.append(key)
                        continue
                busy.append(f"{key} ({r['state']})")
            if dag not in (holding or []):
                try:
                    queued = f.http.get(f"{api}/dags/{dag}/{api.queued_events}")["queued_events"]
                except FermenterError as e:
                    if e.status != 404:
                        raise
                    queued = []
                if queued:
                    busy.append(f"{dag} ({len(queued)} queued asset event(s))")
        quiet = quiet + 1 if not busy else 0
        print(f"busy: {', '.join(busy)}" if busy else f"quiet ({quiet}/{QUIET_POLLS})", flush=True)
        if quiet >= QUIET_POLLS:
            return Quiet(runs=everything, waiting=waiting)
        time.sleep(POLL_S if busy else 10)
    raise TimeoutError(f"the DAGs tagged {tag} didn't settle in {timeout_h}h")


def _runs(f: Fermenter, **params: Any) -> list[dict[str, Any]]:
    """The workload's DAG runs, newest first (a page of 100: a copy of prod has more
    old failed runs than that, and a run that failed now must be in the page)."""
    api = airflow.api(f.http)
    return f.http.get(f"{api}/dags/~/dagRuns", params={"limit": 100, "order_by": f"-{api.due}", **params})["dag_runs"]


def _dag_runs(f: Fermenter, dag_id: str) -> list[dict[str, Any]]:
    return f.http.get(f"{airflow.api(f.http)}/dags/{dag_id}/dagRuns", params={"limit": 100})["dag_runs"]


def _same_time(iso: str | None, at: dt.datetime) -> bool:
    return iso is not None and dt.datetime.fromisoformat(iso.replace("Z", "+00:00")) == at


# -- the database ----------------------------------------------------------------------

DELETE_BATCH = 10_000


def _tables_with(f: Fermenter, databases: list[str], columns: tuple[str, ...]) -> dict[tuple[str, str], list[str]]:
    """(database, table) -> which of `columns` it has, for every table in `databases` with any."""
    cols = ", ".join(f"'{c}'" for c in columns)
    dbs = ", ".join(f"'{d}'" for d in databases)
    out: dict[tuple[str, str], list[str]] = {}
    for r in f.sql(
        "SELECT table_schema AS db, table_name AS t, column_name AS c FROM information_schema.columns "
        f"WHERE table_schema IN ({dbs}) AND column_name IN ({cols}) ORDER BY 1, 2, 3"
    ):
        out.setdefault((r["db"] or "", r["t"] or ""), []).append(r["c"] or "")
    return out


def _at(since: dt.datetime) -> str:
    return since.astimezone(dt.UTC).strftime("%Y-%m-%d %H:%M:%S")


# Deleting is no reason to log the rows into the binlog (only checkpoint diffs read
# it: a back-out's deletes aren't worth one), and the binlog keeps every deleted
# row's image (several GB for a month-start run's rows, on a volume that fills).
QUIET = "SET sql_log_bin = 0; SET FOREIGN_KEY_CHECKS = 0;"
PK_SPAN = 20_000  # ids per delete when walking a table by its primary key


def _int_pk(f: Fermenter, database: str, table: str) -> str | None:
    """The table's primary key, if it's one auto-increment integer column."""
    rows = f.sql(
        "SELECT column_name AS c, data_type AS t, extra AS e FROM information_schema.columns "
        f"WHERE table_schema = '{database}' AND table_name = '{table}' AND column_key = 'PRI'"
    )
    if len(rows) == 1 and "int" in (rows[0]["t"] or "") and "auto_increment" in (rows[0]["e"] or ""):
        return rows[0]["c"]
    return None


class TableItem(BaseModel):
    """One table a per-table step works on, and which of its columns it goes by."""

    database: str
    table: str
    columns: list[str]


def _table_items(databases: list[str], columns: tuple[str, ...]) -> list[TableItem]:
    have = _tables_with(_fermenter(), databases, columns)
    return [TableItem(database=d, table=t, columns=cols) for (d, t), cols in have.items()]


def _table_label(item: TableItem) -> str:
    return f"{item.database}.{item.table}"


def _delete_plan(
    databases: list[str], since: dt.datetime, columns: tuple[str, ...] = ("created_timestamp",)
) -> list[TableItem]:
    return _table_items(databases, columns)


def _delete_each(
    item: TableItem, databases: list[str], since: dt.datetime, columns: tuple[str, ...] = ("created_timestamp",)
) -> int:
    n = _delete_since(_fermenter(), item.database, item.table, item.columns, since, lambda total: None)
    print(f"{item.database}.{item.table}: {n} rows", flush=True)
    return n


def _delete_combine(
    items: list[TableItem],
    results: list[int],
    databases: list[str],
    since: dt.datetime,
    columns: tuple[str, ...] = ("created_timestamp",),
) -> dict[str, int]:
    return {_table_label(i): n for i, n in zip(items, results, strict=True) if n}


@step(items=Items(plan=_delete_plan, each=_delete_each, combine=_delete_combine, label=_table_label, parallel=4))
def delete_rows_created_since(
    databases: list[str], since: dt.datetime, columns: tuple[str, ...] = ("created_timestamp",)
) -> dict[str, int]:
    """Delete every row created at or after `since`, in every table of
    `databases` that has one of `columns`; returns rows deleted per
    `database.table`. Per table (four at once): one with an auto-increment
    key is scanned once for the lowest id made since, then deleted by key
    range from there (rows only ever get higher ids; each range still checks
    the timestamp); others in batches by the timestamp. Not into the binlog."""
    return sequentially("delete_rows_created_since", databases=databases, since=since, columns=columns)


def _delete_since(
    f: Fermenter, database: str, table: str, have: list[str], since: dt.datetime, progress: Callable[[int], None]
) -> int:
    """One table's rows made since `since`; how many. `progress(rows so far)` now and then."""
    total = 0
    when = " OR ".join(f"`{c}` >= '{_at(since)}'" for c in have)
    pk = _int_pk(f, database, table)
    if pk is not None:
        (row,) = f.sql(f"SELECT MIN(`{pk}`) AS lo, MAX(`{pk}`) AS hi FROM `{table}` WHERE {when}", database)
        if row["lo"] is None:
            return 0
        lo, hi = int(row["lo"]), int(row["hi"] or row["lo"])
        for start in range(lo, hi + 1, PK_SPAN):
            (row,) = f.sql(
                f"{QUIET} DELETE FROM `{table}` WHERE `{pk}` >= {start} AND `{pk}` < {start + PK_SPAN} "
                f"AND ({when}); SELECT ROW_COUNT() AS n;",
                database,
            )
            total += int(row["n"] or 0)
            progress(total)
    else:
        while True:
            (row,) = f.sql(
                f"{QUIET} DELETE FROM `{table}` WHERE {when} LIMIT {DELETE_BATCH}; SELECT ROW_COUNT() AS n;",
                database,
            )
            n = int(row["n"] or 0)
            total += n
            progress(total)
            if n < DELETE_BATCH:
                break
    return total


class TableChanges(BaseModel):
    created: int  # rows made at or after `since`
    changed: int  # rows made before it, modified at or after it: in place, which deleting can't undo
    columns: list[str]  # which of created/modified_timestamp it has


class Survey(BaseModel):
    since: dt.datetime
    tables: dict[str, TableChanges]  # database.table, only those with any
    unwatched: dict[str, int]  # database.table -> rows, for tables with neither column: changes there can't be seen


def _survey_plan(databases: list[str], since: dt.datetime) -> list[TableItem]:
    return _table_items(databases, WRITTEN)


def _survey_each(item: TableItem, databases: list[str], since: dt.datetime) -> TableChanges | None:
    at = _at(since)
    cols = item.columns
    created = f"`created_timestamp` >= '{at}'" if "created_timestamp" in cols else "FALSE"
    changed = f"`modified_timestamp` >= '{at}' AND NOT ({created})" if "modified_timestamp" in cols else "FALSE"
    (row,) = _fermenter().sql(f"SELECT SUM({created}) AS c, SUM({changed}) AS m FROM `{item.table}`", item.database)
    c, m = int(row["c"] or 0), int(row["m"] or 0)
    print(f"{_table_label(item)}: {c} created, {m} changed in place", flush=True)
    return TableChanges(created=c, changed=m, columns=cols) if c or m else None


def _survey_combine(
    items: list[TableItem], results: list[TableChanges | None], databases: list[str], since: dt.datetime
) -> Survey:
    tables = {_table_label(i): r for i, r in zip(items, results, strict=True) if r is not None}
    seen = {(i.database, i.table) for i in items}
    dbs = ", ".join(f"'{d}'" for d in databases)
    unwatched = {
        f"{r['db']}.{r['t']}": int(r["n"] or 0)
        for r in _fermenter().sql(
            "SELECT table_schema AS db, table_name AS t, table_rows AS n FROM information_schema.tables "
            f"WHERE table_schema IN ({dbs}) AND table_type = 'BASE TABLE'"
        )
        if ((r["db"] or ""), (r["t"] or "")) not in seen
    }
    return Survey(since=since, tables=tables, unwatched=unwatched)


@step(items=Items(plan=_survey_plan, each=_survey_each, combine=_survey_combine, label=_table_label, parallel=8))
def survey_changes_since(databases: list[str], since: dt.datetime) -> Survey:
    """What happened to the data at or after `since` (a run's start), per table:
    rows made then (a back-out deletes them) and older rows modified then (each
    needs a rule to put it back). Tables with no timestamp to tell by are listed
    apart, with their sizes."""
    return sequentially("survey_changes_since", databases=databases, since=since)


class TableDigest(BaseModel):
    rows: int
    columns: dict[str, str]  # column -> an order-insensitive checksum of its values in those rows


WRITTEN = ("created_timestamp", "modified_timestamp")


def _digest_plan(databases: list[str], since: dt.datetime, columns: tuple[str, ...] = WRITTEN) -> list[TableItem]:
    return _table_items(databases, columns)


def _digest_each(
    item: TableItem, databases: list[str], since: dt.datetime, columns: tuple[str, ...] = WRITTEN
) -> TableDigest | None:
    f = _fermenter()
    names = [
        r["c"] or ""
        for r in f.sql(
            "SELECT column_name AS c FROM information_schema.columns "
            f"WHERE table_schema = '{item.database}' AND table_name = '{item.table}' ORDER BY ordinal_position"
        )
    ]
    when = " OR ".join(f"`{c}` >= '{_at(since)}'" for c in item.columns)
    sums = ", ".join(f"COALESCE(SUM(CRC32(COALESCE(CAST(`{c}` AS CHAR), '<null>'))), 0) AS `{c}`" for c in names)
    (row,) = f.sql(f"SELECT COUNT(*) AS `<rows>`, {sums} FROM `{item.table}` WHERE {when}", item.database)
    rows = int(row.pop("<rows>") or 0)
    if not rows:
        return None
    print(f"{_table_label(item)}: {rows} rows written", flush=True)
    return TableDigest(rows=rows, columns={c: v or "0" for c, v in row.items()})


def _digest_combine(
    items: list[TableItem],
    results: list[TableDigest | None],
    databases: list[str],
    since: dt.datetime,
    columns: tuple[str, ...] = WRITTEN,
) -> dict[str, TableDigest]:
    return {_table_label(i): r for i, r in zip(items, results, strict=True) if r is not None}


@step(items=Items(plan=_digest_plan, each=_digest_each, combine=_digest_combine, label=_table_label, parallel=8))
def digest_rows_written_since(
    databases: list[str], since: dt.datetime, columns: tuple[str, ...] = WRITTEN
) -> dict[str, TableDigest]:
    """What was written at or after `since` (rows created or modified then,
    by `columns`), in every table of `databases` that says: per table, the
    row count and, per column, the sum of CRC32 of its values over those
    rows. Order-insensitive, so two runs that wrote the same rows in a
    different order agree; a column whose sums differ holds different values
    (generated ids and timestamps, or a real difference)."""
    return sequentially("digest_rows_written_since", databases=databases, since=since, columns=columns)
