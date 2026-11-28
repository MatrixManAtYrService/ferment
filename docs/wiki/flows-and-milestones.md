# Flows and milestones

A **flow** is the recipe for one trial. It's a frozen dataclass whose fields
are everything a run depends on, and whose `run(arm)` drives the workload
through the trial. Every arm of an experiment is a value of the same flow, so
the arms differ only in their fields.

```python
# flows/equivalence.py
import dataclasses
from ferment import flow
from ferment.flow import Observe
from ferment.flow.structure import Arm, Flow

from myproject import stages                 # the stages this flow calls

@dataclasses.dataclass(frozen=True)
class Milestones(flow.Milestones):           # the points this flow reaches, in order
    seeded: Observe = Observe()              # reference data loaded
    warm: Observe = Observe()                # every model loaded, every service healthy
    answered: Observe = Observe()            # the corpus sent, every answer back
    searched: Observe = Observe()            # a bounded search run on a fixed target set

@dataclasses.dataclass(frozen=True)
class Equivalence(Flow):
    stack: ReferenceStack | CandidateStack   # the code under test (a StackSpec)
    data: Ref                                # the reference data, as a blob
    corpus: str = "cases-v3"                 # which request corpus
    search_s: int = 30                       # the search's wall-clock budget
    milestones: Milestones = Milestones()

    code = (stages,)                         # modules whose stages count in the arm's fingerprint

    def run(self, arm: Arm) -> None:
        seeded = stages.seed.checkpointed(arm.snapshot_at("seeded"))(self.data, LOADER.build())
        arm.reach("seeded", seeded)
        warm = stages.warm.checkpointed(arm.snapshot_at("warm"))(seeded)
        arm.reach("warm", warm)
        answered = stages.answer(warm, self.corpus)
        arm.reach("answered", answered)
        arm.reach("searched", stages.search(answered, self.search_s))
```

The rules:

- **Two fields have fixed names.** `stack` is the code the run deploys (a
  `StackSpec`, see [stacks.md](stacks.md)), and `milestones` is what to
  observe at each milestone.
- **Everything the run depends on is a field.** The arm's fingerprint
  covers every field, the flow's own module, the modules in `code`, and the
  stack's commits. A value the run reads that isn't a field won't make the
  arm run again when it changes.
- **`run` calls `arm.reach(milestone, state)`** at each milestone, in the
  declared order, with the handoff that marks the workload state there.
- **The arm has already deployed `self.stack`** by the time `run` starts.

## Milestones

A flow declares its milestones as a `Milestones` subclass with one field per
milestone, in order. The flow defaults each to an empty `Observe()`. The
experiment fills in what to look at:

```python
Equivalence(..., milestones=Milestones(
    warm=Observe(lenses.Health()),
    answered=Observe(lenses.Answers("cases-v3"), lenses.Errors(), snapshot=True),
    searched=Observe(lenses.RouteProperties(targets="t20")),
))
```

`Observe(*lenses, snapshot=False)` asks for two kinds of thing:

- **Lenses** (analytical). Each lens is read, and only the hash of what it
  saw is kept, along with the reading itself in the blob store. Reading is
  cheap, so read wherever a difference might first show. Two arms' hashes at
  the same milestone say at once whether they still agree.
- **`snapshot=True`** (operational). Also take a btrfs snapshot: a later run
  can start from it, and a person can restore it and look around. Snapshots
  pin disk, so ask for few. The flow passes `arm.snapshot_at(name)` to
  `stage.checkpointed(...)`, which is how the experiment's choice reaches the
  stage.

A milestone the flow doesn't have is a `KeyError` naming the ones it does.
A prediction about a lens that no milestone observes is refused before the
run.

## Trails

Each arm leaves a `Trail`, which lists what each lens saw at each milestone
(`Seen(point, lens, ref, count)`), along with the snapshots it took, where it
ran, and its stack's commits. The trail is published as the arm goes, under
the arm's fingerprint, so:

- another fermenter comparing against it can read it before the arm
  finishes (`Same(..., on_refuted=Stop)` relies on that);
- an arm whose fingerprint already has a complete trail somewhere isn't run
  again ([across-fermenters.md](across-fermenters.md)).

## Choosing milestones for a rewrite

Put a milestone after each phase that could go wrong on its own. Then the
first divergence names a phase rather than "the end".

| Milestone | What a difference there means |
|---|---|
| `seeded` | The loader or its data differed: not the code under test at all. It should never differ, and the experiment can predict that it doesn't |
| `warm` | A service failed to come up, or reports a different model, version or configuration |
| `answered` | The rewrite answers some request differently. This is the main comparison |
| `searched` | Deterministic parts of a search differ (with a stubbed expander), or a property fails |
