# Experiment structures

An experiment is two parts: a class that says what its arms are and what is
predicted of them, and a function that builds them.

```python
# experiments/rewrite_matches.py
import dataclasses
from ferment.flow import structure
from ferment.flow.predict import Differs, Predicate, Same, Stop
from ferment.flow.structure import ExperimentStructure

from flows import equivalence as flow        # the experiment's one flow, so its parts read as flow.X
import lenses.service

@dataclasses.dataclass(frozen=True, kw_only=True)
class RewriteMatches(ExperimentStructure):
    reference: flow.Equivalence              # The original, on x86_64.
    candidate: flow.Equivalence              # The rewrite at its newest commit.
    broken: flow.Equivalence                 # The rewrite with a known fault: the comparison must see it.

    def predict(self):
        return [
            Same(lenses.service.Health, between=(self.reference, self.candidate)),
            Same(lenses.service.Answers, between=(self.reference, self.candidate), on_refuted=Stop),
            Differs(lenses.service.Answers, between=(self.reference, self.broken)),
            Predicate(lenses.service.RouteProperties, on=self.candidate,
                      claim="every route ends in purchasable leaves", check=self.leaves_buyable),
        ]

    @staticmethod
    def leaves_buyable(entries: lenses.service.RouteEntries) -> bool:
        return bool(entries) and all(e.value.unbuyable_leaves == 0 for e in entries)


@structure.experiment()
def rewrite_matches() -> RewriteMatches:
    # Controlled:
    reference = flow.Equivalence(
        stack=ReferenceStack(core=Core(commit="3721bc97...")),
        data=Ref.parse("sha256:9f2c..."),    # the reference collections, exported once
        milestones=flow.Milestones(
            warm=Observe(lenses.service.Health()),
            answered=Observe(lenses.service.Answers("cases-v3"), snapshot=True),
            searched=Observe(lenses.service.RouteProperties("t20")),
        ),
    )
    # Varied:
    candidate = dataclasses.replace(reference, stack=CandidateStack(rewrite=Rewrite(branch="main")))
    broken = dataclasses.replace(candidate, stack=CandidateStack(rewrite=Rewrite(branch="main"), fault="drop-last"))
    return RewriteMatches(reference=reference, candidate=candidate, broken=broken)
```

## What the fields are

- **Arms.** Each field that holds a `Flow` is an arm, named for the field.
  Predictions refer to arms as `self.reference`, so a mistyped arm is a type
  error.
- **Sweeps.** A field that holds a `Sweep` (made by `vary`) is a group of
  arms, one per value of one flow field. The arms are named
  `field[key]`, e.g. `workers[workers=4]`:

  ```python
  workers: Sweep[flow.Equivalence]                 # in the class (the flow has a `workers` field)
  workers=vary(candidate, workers=(1, 2, 4, 8))    # in the function
  ```

- **Anything else** is plain data that `predict` may read: an answer given
  before the run, a tolerance. The report lists it under `given`.

## Rules that keep an experiment honest

- **Make each arm from another** with `dataclasses.replace(...)`, or several
  at once with `vary`. Whatever is replaced is what the experiment varies,
  and the report lists exactly those fields. An arm built from scratch hides
  accidental differences, and this report is how you'd notice one.
- **Build the first arm in full** under a `# Controlled:` comment, then the
  rest from it under `# Varied:`. A value that two fields share is a local
  variable.
- **Name arms for what they are** (`reference`/`candidate`,
  `pinned`/`newest`), with a comment on each field. Placement and the report
  use the names.
- **Predict before running.** `ExperimentStructure` refuses fewer than two
  arms, identical arms, no prediction, a prediction about an arm built
  outside the structure, and a prediction about a lens that no milestone of
  that arm observes.
- **Write checks as static methods** on the class, typed by the lens's
  entries, and pass them by reference (`check=self.leaves_buyable`). Name a
  check for what it confirms, so the prediction reads as a sentence. A check
  that several experiments use goes beside its lens, as a function that
  returns the check.
- **The function only builds.** It must not touch the fermenter, because
  checking the experiment calls it to learn what it requires.

## Params

The function may take a params type, a frozen dataclass or a pydantic model.
The run's `--param name=value` texts are parsed as the field's type
(`ferment.flow.params`):

```python
@dataclasses.dataclass(frozen=True)
class Params:
    rewrite: str = "main"            # a branch or a full sha
    corpus: str = "cases-v3"

@structure.experiment()
def rewrite_matches(p: Params) -> RewriteMatches:
    ...stack=CandidateStack(rewrite=Rewrite.parse(p.rewrite))...
```

`gather` tries JSON first, then a comma-separated list for a sequence field,
then pydantic (dates, numbers, enums). The values are kept in the report's
`params`.

## Reuse, and turning it off

An arm whose fingerprint already has a complete trail isn't run again. A
second run of `rewrite_matches` with the reference unchanged runs only the
candidate and the broken arm. To force everything to run, construct the
structure with `reuse=False`.

## Experiments without arms

`ferment.flow.experiment` (`@flow.experiment(stack=..., needs=[...])`) is the
plain form: one function that takes `x: FlowExperiment` and its params, calls
stages, and returns `x.report(...)`. Use it for chores like exporting
reference data or warming a cache. Use the structure for anything that
compares.
