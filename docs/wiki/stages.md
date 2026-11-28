# Stages

A stage is one step of a trial: a function that takes its inputs as
arguments and returns its result. Calling it runs it, unless an earlier run
with the same inputs left a checkpoint, in which case it's restored.

```python
import datetime as dt
from ferment.flow import Handoff, stage

class Seeded(Handoff):              # the workload now holds the reference data
    collections: dict[str, int]     # rows per collection, for the report

class Warm(Handoff):                # every service answered its health check
    loaded_at: dt.datetime

@stage("seeded-{data.short}", checkpoint=True, uses_stack=False)
def seed(data: Ref, stack: Stack) -> Seeded: ...

@stage("warm", checkpoint=True)
def warm(start: Seeded) -> Warm: ...

@stage("answers-{corpus}")
def answer(start: Warm, corpus: str) -> Answered: ...
```

## Handoffs

A `Handoff` is a result that also marks a workload state. By returning one, a
stage says "I changed the workload, and this is where I left it". A stage
that takes a handoff starts from that state. If the workload has moved on
since then, flow brings it back, either by restoring the handoff's checkpoint
or, when there is none, by re-running the stage that made it (back to the
nearest checkpoint).

- A stage takes at most one handoff, because the workload is in one state at
  a time.
- A stage that returns something other than a handoff must only read.
- The data flow replaces ordering: `warm(seed(...))` says what follows what.

## Fingerprints

Flow fingerprints a stage from its arguments and nothing else:

- each argument's value, serialized by its type annotation (pydantic);
- the stage's code, and that of everything listed in `code=`, as syntax
  trees without docstrings, so comments and formatting don't count;
- the run's stack pins, unless `uses_stack=False`, plus the pins of any
  services named in `runs=`.

A module constant the stage reads but doesn't receive doesn't count, so
pass it in. An argument that isn't plain data (prepared preimages, say) gives
its type a `__fingerprint__()`.

## Checkpoints

`checkpoint=True` snapshots the workload after the stage and restores it
next time. Snapshots are instant and copy-on-write, but they pin disk, so ask
only for stages that are slow and that later stages start from more than
once. Loading reference data and warming models are the usual candidates.

A flow switches a stage's checkpoint on or off for one call with
`stage.checkpointed(flag)`. Milestones use this
([flows-and-milestones.md](flows-and-milestones.md)).

## Inside a stage

| Call | What it does |
|---|---|
| `flow.restore(handoff)` | Back to that state, even if already there (to start an attempt over) |
| `flow.restart_at(when)` | Restart the workload with its clock at `when`, keeping the data |
| `flow.note(**facts)` | Print facts now, and keep them in the report's `stages` |
| `flow.checkpoint("name-or-id")` | Start from a checkpoint someone took by hand (`Restored`) |
| `flow.newest("stage-name")` | Start from the newest snapshot of a stage, whatever made it |

Each of these re-applies the stage's outside afterwards, since a fake
service may come back empty ([outside.md](outside.md)).

## Made with one stack, run on another

The data a trial starts from is often made by running code, and that code
needn't be the code under test. A reference and a candidate should start
from the same reference data, loaded by the same loader. Key that stage by
the stack that makes the data, not by the arm's own:

```python
LOADER = ReferenceStack(core=Core(commit="3721bc97..."))   # the same in every arm

@stage("seeded-{data.short}", checkpoint=True, uses_stack=False)
def seed(data: Ref, stack: Stack) -> Seeded: ...           # called as seed(DATA, LOADER.build())
```

- `uses_stack=False` means the arm's pins don't count.
- `stack: Stack` as an argument means the loader's pins do.
- Every arm on a fermenter then reuses one seeded checkpoint, and a change to
  the loader makes it again.

Name whatever the made data is served by after the code that computes it (an
egress recording, say). Otherwise a reused name keeps serving the old data.

## Adopting a checkpoint

When a checkpoint was made some other way (by hand, or by an older script),
a run can adopt it as a stage's: the run is submitted with
`adopt={"seeded-…": {"checkpoint": 42, "value": {...}}}`. The stage then
returns that value and restores that checkpoint, as if it had made both.
