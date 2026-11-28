# The workflow

An experiment is a Python script that runs **on the fermenter**. A client
sends the script there (your project's CLI), and the fermenter's server runs it
in a systemd unit of its own, so it survives the client detaching. The run
leaves behind a log, a status, a JSON report and an HTML page.

## From script to verdict

```
write ──► check ──► requirements ──► place arms ──► run each arm ──► judge ──► report + page
          ruff,ty    wait / fail     here / there    stages, milestones   predictions
```

1. **Write.** The experiment says which arms it has and what it predicts
   about them ([experiments.md](experiments.md)). Each arm is a value of one
   flow ([flows-and-milestones.md](flows-and-milestones.md)).
2. **Check.** ruff and ty run over the script before anything else
   (`ferment.lab.checks`). A misspelt field or the wrong lens type fails in a
   second, not three hours in.
3. **Requirements.** Every part of the experiment says what it needs from
   outside the fermenter: an attached client that can fetch the code, a blob
   of reference data, a runtime the fermenter knows how to run
   ([needs-and-requirements.md](needs-and-requirements.md)). Some unmet
   requirements are fixed by waiting for someone to attach, and the run waits.
   Others need a change to the script or the stack, and the run fails at once,
   saying which.
4. **Place.** Each arm runs on one fermenter. By default every arm runs on the
   fermenter the script was sent to. A placement sends some arms elsewhere,
   which is how the x86_64-only reference arm runs on the amd64 box while the
   candidate runs on a laptop ([across-fermenters.md](across-fermenters.md)).
5. **Run an arm.** The arm's stack is built and deployed, and then its flow
   runs. The flow is a chain of stages ([stages.md](stages.md)). Stages whose
   inputs haven't changed are restored from a checkpoint instead of run again.
   At each milestone the arm reads its lenses and records what it saw as hashes
   in its trail.
   - If a fermenter has already recorded a complete trail for an arm (the same
     code, the same fields, the same stack commits), the arm isn't run at all.
     An unchanged reference arm costs nothing the second time.
6. **Judge.** Once every arm's trail is readable, each prediction is judged:
   *confirmed*, *refuted* or *undecided*, with the first milestone where the
   arms diverged and what differed there ([predictions.md](predictions.md)).
7. **Report.** `report.json` holds what varied between the arms, the
   verdicts, and what differed. The page renders it ([pages.md](pages.md)).

## Rewrite equivalence, step by step

| Question | Where the answer lives |
|---|---|
| Is this the same trial for both? | One flow, two arms made with `dataclasses.replace(reference, stack=candidate_stack)`. The report lists every field that differs between arms, so an accidental difference shows. |
| Do both start from the same reference data? | A stage keyed by the stack that *makes* the data, not by the arm's stack ([stages.md](stages.md#made-with-one-stack-run-on-another)) |
| Can either side reach the internet? | Not during a run: outbound reads are answered from a recording, or fail closed ([outside.md](outside.md)) |
| What does "the same answer" mean? | Whatever the lens keeps. It canonicalizes identifiers, rounds scores to the tolerance, and drops what's allowed to differ ([lenses.md](lenses.md)) |
| Where did they first disagree? | The trail: each lens is read at each milestone, so a divergence is pinned to the first milestone it shows at |
| Does the comparison catch anything? | A negative arm: the candidate with a deliberate fault, predicted `Differs` ([predictions.md](predictions.md#a-negative-arm)) |
| What about results that aren't deterministic? | `Predicate` on each arm, testing a property instead of sameness ([predictions.md](predictions.md)) |

## What runs where

- **The client** (your laptop): sends the script, attaches to the fermenter
  (tunnels, and fetching code the fermenter can't reach), and shows the board.
  It never runs the experiment.
- **The control VM**: real time. The ferment server, builds, the experiment
  runner, and an Airflow that runs long steps ([steps.md](steps.md)).
- **The workload VM**: your stack, at whatever date its clock is set to.
  Checkpoints are btrfs snapshots of its data.
