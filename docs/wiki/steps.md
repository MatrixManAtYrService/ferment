# Long steps

Most stage work is quick HTTP calls to the fermenter. Some isn't: building a
stack, loading gigabytes of reference data, waiting out a job that takes an
hour. Those run as **steps**, each a DAG in the control VM's Airflow. The
experiment triggers the DAG and blocks until it finishes, while people
watch its progress and logs at `/control/airflow`.

```python
# myproject/steps.py
from ferment.lab.steps import step

@step(WEIGHTS)                                   # what it needs from near the person
def load_reference_data(data: Ref, collections: list[str]) -> dict[str, int]:
    """Load each collection of `data` into the document store; rows loaded, by collection."""
    ...

# myproject/control.py
from ferment.lab.control import *  # noqa: F403    (ferment's own steps, as control.<step>)
from ferment.lab.control import remote
from myproject import steps

load_reference_data = remote(steps.load_reference_data)

# in a stage
rows = control.load_reference_data(DATA, ["catalogue", "templates"])
```

- **A step is a typed function.** The DAG run's conf is validated into its
  arguments (pydantic), and its return value comes back to the script as
  JSON, validated into the declared return type. A pydantic model or a
  `Stack` goes there and back intact.
- **`remote(step)`** gives you the same signature, but runs the step as its
  DAG. A failed run raises `StepFailed` with the end of the failing task's
  log.
- **Called directly** (in a test, or a script on the control VM) a step just
  runs.
- **Needs.** `@step(*needs)` declares what the step needs. Preflight reads a
  script's source for `control.<step>` calls and refuses one whose needs
  aren't declared ([needs-and-requirements.md](needs-and-requirements.md)).

## Items: one task per thing

A step that works through many things (collections, tables, a corpus in
shards) can show each as its own task, run some at once, and retry just the
one that failed:

```python
from ferment.lab.steps import Items, step

def _plan(data: Ref, collections: list[str]) -> list[str]: return collections
def _each(collection: str, data: Ref, collections: list[str]) -> int: ...
def _combine(items, results, data, collections) -> dict[str, int]: return dict(zip(items, results))

@step(WEIGHTS, items=Items(plan=_plan, each=_each, combine=_combine, label=str, parallel=4))
def load_reference_data(data: Ref, collections: list[str]) -> dict[str, int]: ...
```

Each part takes the step's own arguments. `each` takes the item first.

## The DAGs

The control VM's Airflow needs a DAG file that imports your steps and makes
their DAGs:

```python
# control/dags/harness.py
import myproject.steps  # noqa: F401   (registers its @step functions)
from ferment.lab import harness

harness.dags()
```

Each step becomes an unscheduled DAG named for the step, tagged `harness`.
A plain step has one task, `run`. An item step has `plan`, `each` (mapped,
one task per item, labelled by `label(item)`) and `run`.

## Steps ferment has

| Step | Does |
|---|---|
| `await_dag(dag_id, logical_date)` | waits for a run of the workload's own DAG, failing early if another run fails |
| `await_task(dag_id, logical_date, task_id, states, stay_s=)` | waits for a task to reach a state and stay there |
| `await_quiet(tag)` | waits until no run of the DAGs tagged `tag` is busy, several polls in a row |
| `survey_changes_since(databases, since)` | per table, how many rows were created or changed since a time |
| `digest_rows_written_since(databases, since)` | a digest of the rows written since a time, for comparing two runs |
| `delete_rows_created_since(databases, since)` | removes them again |

The first three are about a workload that runs Airflow itself. The last
three are about one that runs MySQL. A stack with a document store or files
writes its own equivalents. A "digest of what each service wrote while
answering the corpus" makes a good lens for a rewrite.
