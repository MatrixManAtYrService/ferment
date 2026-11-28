"""Write experiments as named arms of one flow, built from typed stages.

- `structure`: an experiment is named arms of one flow, and predictions about
  how their results relate (`ExperimentStructure`, `Flow`, `Sweep`, `vary`,
  `experiment`).
- `milestones`: a flow's milestones, and what to observe or snapshot at each
  (`Milestones`, `Observe`, `Trail`).
- `predict`: the predictions and their verdicts (`Same`, `Differs`,
  `Predicate`, `Trend`).
- `stage`: stages take their inputs as arguments and return handoffs.
- `stack`, `outside`: the code a run deploys (`StackSpec`), and what it sees
  beyond it (`Outside`: recorded answers, fakes).
"""

from ferment.flow.experiment import FlowExperiment, FlowExperimentFn, experiment
from ferment.flow.milestones import Milestones, Observe, Seen, Trail
from ferment.flow.outside import Answers, Fake, Outside
from ferment.flow.stack import StackSpec
from ferment.flow.stage import (
    DataOnly,
    Fingerprinted,
    FlowError,
    FlowStage,
    Handoff,
    Progress,
    Restored,
    checkpoint,
    digest,
    newest,
    note,
    restart_at,
    restore,
    stage,
)

__all__ = [
    "Answers",
    "DataOnly",
    "Fake",
    "Fingerprinted",
    "FlowError",
    "FlowExperiment",
    "FlowExperimentFn",
    "FlowStage",
    "Handoff",
    "Milestones",
    "Observe",
    "Outside",
    "Progress",
    "Restored",
    "Seen",
    "StackSpec",
    "Trail",
    "checkpoint",
    "digest",
    "experiment",
    "newest",
    "note",
    "restart_at",
    "restore",
    "stage",
]
