"""Declare what a stage sees beyond the stack, as a single stage argument.

    Outside(answers=Answers(Recording("replay-2026-11-01"), preimages=[Payments()]))
    Outside(fakes=(Jobs(after="2s", fail=("summarize",)),))

An Outside combines two kinds of stand-in:
- `Answers` serves fixed answers to outbound reads from a recording in
  ferment's egress cache. A miss fails closed. The recording can be filled
  through the attachment point, by hand, or by `preimages`, which derive
  answers from tables and can also answer the calls an attempt missed.
- `fakes`: services with behaviour (a job can fail twice and then succeed),
  the consumer's own (`Fake`: anything with `apply(fermenter)` and a stable
  repr or `__fingerprint__`).

A stage receives its Outside as an argument, so the Outside counts toward the
stage's fingerprint. A stage that declares none gets NOTHING: an empty
recording. Any outbound read it makes then fails closed and appears in the
miss list, instead of being served whatever an earlier stage left in place.

Flow applies the Outside before the stage's steps run. It applies it again
after every restore or restart the steps make through flow (`flow.restore`,
`flow.restart_at`): the egress cache keeps its recording across restarts, but
a fake service may come back empty, so flow loads it again. Steering fakes
while the steps run stays in the steps, because that is behaviour rather than
declaration.
"""

from __future__ import annotations

import dataclasses
import sys
from collections.abc import Iterable
from typing import Any, Protocol, runtime_checkable

from ferment.flow.stage import digest
from ferment.lab import preimage as preimage_mod
from ferment.lab.fermenter import Fermenter, Recording
from ferment.lab.preimage import Preimage, Synthesis, publish, synthesize


@dataclasses.dataclass
class Answers:
    """Serve fixed answers from an egress recording, and derive more with preimages.

    The preimages must already be prepared; `made_from` names the workload state they read.
    """

    recording: Recording
    preimages: list[Preimage] = dataclasses.field(default_factory=list)
    made_from: str = ""

    def __fingerprint__(self) -> str:
        """Identify the recording, the state the preimages read, and the code that makes their answers.

        Count whole modules, not just the preimage classes: lab.preimage, and each module that defines
        one of the preimages, so a change to a base class or a helper there makes the stage again.
        """
        modules = {sys.modules[type(p).__module__] for p in self.preimages} | {preimage_mod}
        code = digest(*sorted(modules, key=lambda m: m.__name__)) if self.preimages else ""
        return f"{self.recording.name}#{self.recording.manifest}|{self.made_from}|{code}"

    def apply(self, f: Fermenter) -> None:
        """Make the egress cache serve from this recording."""
        f.egress.use(self.recording)

    def publish(self, f: Fermenter) -> dict[str, int]:
        """Publish the preimages' units into the recording, before the run asks for them."""
        return publish(f, self.recording, self.preimages)

    def answer(self, f: Fermenter, calls: Iterable[dict[str, Any]]) -> Synthesis:
        """Answer `calls` (misses, as the cache lists them) with the preimages and store the answers."""
        return synthesize(f, self.recording, self.preimages, calls)

    def foreseen(self) -> list[dict[str, Any]]:
        """List the calls the preimages expect the run to make."""
        return [c for p in self.preimages for c in p.foresee()]

    def attempt(self, f: Fermenter) -> Attempt:
        """Start tracking what egress serves and misses from this point on."""
        return Attempt(f, f.egress.seq(), self.recording)


@dataclasses.dataclass(frozen=True)
class Attempt:
    """Report what egress served and missed since `mark`, the sequence number when the attempt began."""

    f: Fermenter
    mark: int
    recording: Recording

    def misses(self) -> list[dict[str, Any]]:
        """List the calls this attempt missed."""
        return self.f.egress.misses(after=self.mark)

    def served(self) -> dict[str, Any]:
        """Summarize what this attempt was served, in the report's form: {name, manifest, matches_pinned}."""
        return self.recording.used(self.f.egress.hits(after=self.mark))


@runtime_checkable
class Fake(Protocol):
    """A fake service a stage loads: put it in place on the fermenter.

    Its fingerprint is `__fingerprint__()` if it has one, else its repr (a frozen dataclass's is stable).
    """

    def apply(self, f: Fermenter) -> None: ...


def _fingerprint(x: object) -> str:
    fp = getattr(x, "__fingerprint__", None)
    return fp() if callable(fp) else repr(x)


@dataclasses.dataclass
class Outside:
    """Combine a stage's fixed answers and fakes."""

    answers: Answers | None = None
    fakes: tuple[Fake, ...] = ()

    def __fingerprint__(self) -> str:
        """Identify the answers and the fakes."""
        a = self.answers.__fingerprint__() if self.answers else "-"
        return f"answers={a};fakes=({', '.join(_fingerprint(x) for x in self.fakes)})"

    def apply(self, f: Fermenter) -> None:
        """Put the answers and the fakes in place on the fermenter."""
        if self.answers is not None:
            self.answers.apply(f)
        for fake in self.fakes:
            fake.apply(f)


# Give a stage that declares no outside an empty recording, so its outbound reads fail closed.
# Leave fakes as they are: they have no fail-closed state to switch to.
NOTHING = Outside(answers=Answers(Recording("flow-nothing")))
