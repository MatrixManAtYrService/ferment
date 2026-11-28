# Your project

ferment is a library. A project that uses it (a *consumer*) supplies the
workload and the commands. This page is the list of what that takes for the
experiment workflow.

## Layout

A consumer repo usually looks like this:

```
myproject/
  stacks/        StackSpec types: the reference's, the candidate's
  flows/         one module per flow: the Flow, its Milestones, its stages
  lenses/        what a run is read through
  experiments/   ExperimentStructure scripts, one experiment each
  pages/         page functions more than one experiment uses
  myproject/
    steps.py     @step functions (long work, as control-VM DAGs)
    control.py   remote(...) wrappers, plus ferment's own steps
    needs.py     the Need constants
    server.py    the fermenter's server: ferment's app plus your routes
    cli.py       send, attach, place, read results
  control/dags/harness.py
```

Each experiment imports its flow module as `flow`, and refers to lenses and
stacks by module (`lenses.service.Answers`), so a reader can see what kind of
thing a name is where it's used.

## What to provide

| Piece | What it is | ferment's part |
|---|---|---|
| Stack specs | `requires()`, `build()`, `deploy()` per kind of stack | `ferment.flow.stack.StackSpec`, `Repo`, `ferment.lab.stack.Stack` |
| Recipes | default builds, and how each service runs | `ferment.template.RECIPES` |
| Apply | turns a built `Stack` into processes under process-compose on the workload VM | builds (`ferment.server.builds`), `ferment.procompose` |
| Needs | the capabilities your stack and data want | `ferment.needs.Need` |
| Steps | long work, as `@step` functions | `ferment.lab.steps`, `control`, `harness` |
| Fakes | stand-in services with behaviour | `ferment.flow.Fake` |
| Server routes | `experiments_router(state, launch, alive, stop)`, and a proxy to each service your lenses talk to | `ferment.experiments`, `ferment.server.proxy.proxy_router` |
| CLI | `experiment run` (send the script, `--param`, `--place`), attach (start the hub, serve needs), and fetch reports and pages | `ferment.client`, `ferment.attachments`, `ferment.hub` |

## Reaching the services from a lens

A lens runs on the control VM and reaches the workload through the
fermenter's server. Mount a proxy for each service a lens talks to:

```python
from ferment.server.proxy import proxy_router

app.include_router(proxy_router("/gateway", f"http://{workload_host}:{GATEWAY_PORT}"))
```

A lens then calls `fermenter.http.post("/gateway/api/...", body)`. The same
path works from an attached laptop, through the tunnel attach holds.

## The control VM's Airflow

Long steps need an Airflow on the control VM (real time, its own SQLite,
outside the workload's snapshots), served by the fermenter at
`/control/airflow`, with the DAG folder holding your `harness.py`. ferment
doesn't install it for you yet. A consumer runs `airflow standalone` from
its own environment as a systemd unit on the control VM, with
`AIRFLOW__CORE__DAGS_FOLDER` pointing at `control/dags` and `FMNT_SERVER_URL`
set so steps reach the fermenter.

## Checking before sending

Run ruff and ty over experiment scripts in your CLI before sending them
(`ferment.lab.checks.check(path)`). The runner checks again on the
fermenter, so a script that arrived some other way is checked too.

## Moving an existing project onto this

[../lab-and-flow.md](../lab-and-flow.md) maps the names of the copy these
modules came from onto ferment's.
