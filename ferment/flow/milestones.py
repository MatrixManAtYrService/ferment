"""Name a flow's milestones, and say what to observe at each.

    @dataclasses.dataclass(frozen=True)
    class Milestones(flow.Milestones):  # in flows/monthly_billing.py: the milestones this flow reaches
        advanced: Observe = Observe()
        posted: Observe = Observe()
        done: Observe = Observe()

    MonthlyBilling(..., milestones=Milestones(  # in an experiment: what to observe at each
        posted=Observe(Actions(cycle, groups)),
        done=Observe(*BILLING_LENSES, snapshot=True),
    ))

A flow reaches its milestones in order, and each flow has its own. The flow
declares them as the fields of a `Milestones` dataclass. The experimenter
fills in an `Observe` for each one that matters, and the type checker rejects
a milestone the flow doesn't have.

An `Observe` can ask for two kinds of checkpoint, or both:

- **lenses** (analytical): read the workload through each lens and keep only
  the hash of what the lens saw. Nobody can restore to it, but two arms'
  hashes at the same milestone say at once whether the arms still agree. It is
  cheap, so ask for it wherever a difference might first show.
- **`snapshot`** (operational): take a btrfs snapshot. A later run can start
  from it, and a person can go back to it and look around. It pins disk, so
  ask for few.

The flow reports reaching a milestone with `arm.reach(name, state)` and
doesn't care what the experiment observes there. A run's `Trail` lists what
each lens saw at each milestone, in order (as `point`, in the stored trail).
"""

from __future__ import annotations

import dataclasses
from typing import Any

from pydantic import BaseModel

from ferment.lab.lens import Lens


@dataclasses.dataclass(frozen=True, init=False)
class Observe:
    """Say what to observe when a flow reaches one of its milestones: `Observe(lens, ..., snapshot=True)`."""

    lenses: tuple[Lens[Any, Any], ...]  # Read through each of these lenses and keep the hashes.
    snapshot: bool  # Also take a snapshot that a later run, or a person, can restore.

    def __init__(self, *lenses: Lens[Any, Any], snapshot: bool = False) -> None:
        object.__setattr__(self, "lenses", lenses)
        object.__setattr__(self, "snapshot", snapshot)


@dataclasses.dataclass(frozen=True)
class Milestones:
    """Hold one `Observe` per milestone. Subclass it per flow, with a field for each milestone, in order."""

    def names(self) -> tuple[str, ...]:
        """List the flow's milestones, in the order the flow reaches them."""
        return tuple(f.name for f in dataclasses.fields(self))

    def __getitem__(self, name: str) -> Observe:
        """Return what to observe at milestone `name`, or fail naming the flow's milestones."""
        if name not in self.names():
            raise KeyError(f"{type(self).__qualname__} has no milestone {name!r}: it has {', '.join(self.names())}")
        return getattr(self, name)

    def lenses(self) -> dict[str, Lens[Any, Any]]:
        """Collect every lens any milestone observes through, by name."""
        return {lens.name: lens for name in self.names() for lens in self[name].lenses}


class Seen(BaseModel):
    """Record what one lens saw at one milestone: the hash of its reading, kept in the store."""

    point: str  # The milestone.
    lens: str
    ref: str  # sha256:<hex> of the reading (ferment.blobs).
    count: int  # How many entries the lens yielded.


class Trail(BaseModel):
    """Record one arm's run: what each lens saw at each milestone reached, in order."""

    seen: list[Seen] = []
    snapshots: dict[str, int] = {}  # Milestone -> the checkpoint taken there, on the fermenter that ran the arm.
    complete: bool = False  # False while the arm is still running: the trail so far.
    stopped_at: str | None = None  # The milestone at which the arm stopped early, if it did.
    ran_on: dict[str, Any] = {}  # The fermenter and machine that ran the arm.
    stack: dict[str, str | None] = {}  # The commits the arm ran.

    def at(self, point: str, lens: str) -> Seen | None:
        return next((s for s in self.seen if s.point == point and s.lens == lens), None)

    def last(self, lens: str) -> Seen | None:
        """Return the last thing `lens` saw: the arm's final result through it."""
        return next((s for s in reversed(self.seen) if s.lens == lens), None)

    def points(self, lens: str) -> list[str]:
        return [s.point for s in self.seen if s.lens == lens]


def first_divergence(lens: str, one: Trail, other: Trail) -> str | None:
    """Name the first milestone at which both arms observed `lens` and saw different things."""
    for point in one.points(lens):
        a, b = one.at(point, lens), other.at(point, lens)
        if a is not None and b is not None and a.ref != b.ref:
            return point
    return None
