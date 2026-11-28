"""See how Airflow enforced a pool: how many of its task instances ran at once."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime
from typing import Any

from ferment.lab import airflow
from ferment.lab.fermenter import fermenter
from ferment.lab.lens import Entry, Lens


@dataclasses.dataclass(frozen=True, order=True)
class PoolKey:
    pool: str


@dataclasses.dataclass(frozen=True)
class Occupancy:
    task_instances: int  # How many task instances ran in the pool.
    peak: int  # The most that held a slot at one moment, each from its start to its end, deferred time included.
    wanted: int  # The most that wanted a slot at one moment, each from when it could have started to its end.


type PoolPeakEntries = Sequence[Entry[PoolKey, Occupancy]]  # What a check on PoolPeak's reading gets.


def peak(spans: Iterable[tuple[datetime, datetime]]) -> int:
    """Count the most spans open at one moment. A span that ends when another starts doesn't overlap it."""
    edges = sorted([(start, 1) for start, _ in spans] + [(end, -1) for _, end in spans], key=lambda e: (e[0], e[1]))
    most = now = 0
    for _, step in edges:
        now += step
        most = max(most, now)
    return most


@dataclasses.dataclass(frozen=True)
class PoolPeak(Lens[PoolKey, Occupancy]):
    """Measure the most task instances that occupied `pool` at once, over every run Airflow has.

    A task instance occupies the pool from its start to its end. With the pool counting deferred
    tasks, that whole span holds a slot, so a pool of N slots should never show a peak above N.

    `wanted` says whether the pool was put to the test. A task instance wants a slot from the moment
    the tasks upstream of it have ended, whether or not it gets one. A peak within the slots means
    the pool held only if more task instances than that wanted it at once.
    """

    name = "pool_peak"
    pool: str

    def read(self) -> Iterable[Entry[PoolKey, Occupancy]]:
        api, http = airflow.api(), fermenter.http
        found = http.get(f"{api}/dags/~/dagRuns/~/taskInstances", params={"pool": self.pool, "limit": 100})
        ran = [t for t in found["task_instances"] if t.get("start_date") and t.get("end_date")]
        held = [(_at(t["start_date"]), _at(t["end_date"])) for t in ran]
        wanted = [(min(self._ready(t), _at(t["start_date"])), _at(t["end_date"])) for t in ran]
        return [Entry(PoolKey(self.pool), Occupancy(task_instances=len(ran), peak=peak(held), wanted=peak(wanted)))]

    @staticmethod
    def _ready(ti: dict[str, Any]) -> datetime:
        """Return when `ti` could have started: when the last task upstream of it in its run ended."""
        api, http = airflow.api(), fermenter.http
        tasks = http.get(f"{api}/dags/{ti['dag_id']}/tasks")["tasks"]
        upstream = {t["task_id"] for t in tasks if ti["task_id"] in t.get("downstream_task_ids", [])}
        run = f"{api}/dags/{ti['dag_id']}/dagRuns/{ti['dag_run_id']}"
        others = http.get(f"{run}/taskInstances", params={"limit": 100})["task_instances"]
        ended = [_at(t["end_date"]) for t in others if t["task_id"] in upstream and t.get("end_date")]
        return max(ended, default=_at(ti["start_date"]))


# Checks on PoolPeak's reading, for a Predicate:
#     Predicate(PoolPeak, on=self.v3, claim=..., check=lenses.airflow.pool_limit_enforced(slots))


def pool_oversubscribed(slots: int) -> Callable[[PoolPeakEntries], bool]:
    """Make the check: did more task instances want the pool at once than its `slots`? (Was it put to the test?)

    A task instance wants a slot once every task upstream of it has ended (Occupancy.wanted), whether or not
    Airflow has scheduled it. Without this, a pool that never saw more demand than slots passes
    `pool_limit_enforced` without having enforced anything.
    """

    def check(entries: PoolPeakEntries) -> bool:
        return any(e.value.wanted > slots for e in entries)

    return check


def pool_limit_enforced(slots: int) -> Callable[[PoolPeakEntries], bool]:
    """Make the check: was the pool seen? Did the task instances holding it always fit within its `slots`?"""

    def check(entries: PoolPeakEntries) -> bool:
        return bool(entries) and all(e.value.peak <= slots for e in entries)

    return check


@dataclasses.dataclass(frozen=True, order=True)
class TaskKey:
    task_id: str


@dataclasses.dataclass(frozen=True)
class Ended:
    state: str | None  # How the task instance ended: success, skipped, failed (None: it never started).


type TaskStatesEntries = Sequence[Entry[TaskKey, Ended]]  # What a check on TaskStates' reading gets.


@dataclasses.dataclass(frozen=True)
class TaskStates(Lens[TaskKey, Ended]):
    """Read how each task of `dag`'s newest run ended.

    A gate (a ShortCircuitOperator) that lets the run go on ends in `success`, and so does one that
    stops it: what differs is the tasks after it, which end `skipped`.
    """

    name = "task_states"
    dag: str

    def read(self) -> Iterable[Entry[TaskKey, Ended]]:
        found = airflow.runs(self.dag)
        if not found:
            return []
        states = airflow.task_states(self.dag, found[-1]["dag_run_id"])
        return [Entry(TaskKey(task), Ended(state)) for task, state in sorted(states.items())]


def ended(entries: TaskStatesEntries, prefix: str) -> set[str | None]:
    """Return the states the tasks whose ids start with `prefix` ended in (empty: there are none)."""
    return {e.value.state for e in entries if e.key.task_id.startswith(prefix)}


def _at(iso: str) -> datetime:
    return datetime.fromisoformat(iso.replace("Z", "+00:00"))
