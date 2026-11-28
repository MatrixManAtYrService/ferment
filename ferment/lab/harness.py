"""The harness: one DAG per experiment step (ferment.lab.steps), for the
control VM's Airflow. A script triggers a step's DAG with its arguments as
conf and blocks on it (ferment.lab.control); the return value of its task
`run` (the step's result, as JSON) is what the script gets back. Never
scheduled.

The control VM's DAG file imports the modules that define steps, then makes
their DAGs:

    # dags/harness.py
    import myproject.steps  # noqa: F401  (registers its @step functions)
    from ferment.lab import harness

    harness.dags()

A step that works through many items (steps.Items: tables, jobs) shows each
as a task of its own: `plan` lists them, `each` is mapped over them (a task
per item, named by it; `parallel` of them at once, one at a time if 1), and
`run` combines their results."""

from __future__ import annotations

import datetime as dt
from typing import Any

from ferment.lab import steps


def _conf() -> dict[str, Any]:
    from airflow.sdk import get_current_context

    return dict(get_current_context()["dag_run"].conf or {})


def harness_dag(name: str) -> None:
    from airflow.sdk import dag, get_current_context, task

    fn = steps.STEPS[name]
    spec = steps.ITEMS.get(name)

    @dag(
        dag_id=name,
        schedule=None,
        start_date=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=False,
        tags=["harness"],
        doc_md=fn.__doc__,
    )
    def harness() -> None:
        if spec is None:

            @task(task_id="run")
            def run():  # noqa: ANN202
                return steps.call(name, _conf())

            run()
            return

        @task(task_id="plan")
        def plan():  # noqa: ANN202
            return steps.plan_items(name, _conf())

        # Named by its item in the grid (map_index_template, set from the context).
        @task(task_id="each", map_index_template="{{ item_label }}", max_active_tis_per_dagrun=spec.parallel)
        def each(entry: dict[str, Any]):  # noqa: ANN202
            get_current_context()["item_label"] = entry["label"]  # type: ignore[typeddict-unknown-key]
            return steps.each_item(name, _conf(), entry["item"])

        # Also when there was nothing to do (no items: `each` is skipped).
        @task(task_id="run", trigger_rule="none_failed")
        def combine(entries: list[dict[str, Any]], results: list[Any]):  # noqa: ANN202
            return steps.combine_items(name, _conf(), [e["item"] for e in entries], list(results or []))

        entries = plan()
        combine(entries, each.expand(entry=entries))

    harness()


def dags() -> None:
    """A DAG for every registered step."""
    for name in steps.STEPS:
        harness_dag(name)
