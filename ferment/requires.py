"""Say what a part of an experiment requires, so the whole experiment can check before it starts.

    stack_spec.requires()            # someone attached who fetches its code
    Blob(ref, "the seed").requires() # that blob, from wherever it is

Each part of an experiment (a stack, a data ref, a flow) knows what it needs
from outside the fermenter. An experiment's requirements are the union of its
parts', so nobody declares them by hand and none goes undeclared. `check`
evaluates every one before the first minute of compute and sorts the unmet
into two kinds:

- **waits**: attaching the right machine fixes it. The run waits, and says
  what for.
- **needs a change**: no amount of waiting fixes it (a runtime nobody has
  built, say). The run fails at once, saying what.

A consumer adds its own kinds by subclassing `Requirement`.
"""

from __future__ import annotations

import abc
import dataclasses
from collections.abc import Iterable
from typing import Any, Protocol, runtime_checkable

import httpx

from ferment.blobs import Ref
from ferment.needs import Need, about, offered


@dataclasses.dataclass(frozen=True)
class Met:
    """Report one requirement's state: met, or unmet and whether waiting can fix it."""

    ok: bool
    detail: str
    waits: bool = True  # When unmet: True if someone attaching fixes it, False if only a change does.


@dataclasses.dataclass(frozen=True)
class World:
    """Hold what `check` looked up once for every requirement: who is attached, and the stores."""

    served: frozenset[str]  # Capabilities some attached session serves now.
    relays: frozenset[str]  # host:port pairs some attached session relays.
    has_blob: Any  # (Ref) -> "here" | "hub" | None
    built: bool = False  # Every stack the experiment names is already built on this fermenter.
    get: Any = httpx.get  # For requirements that probe something (tests swap it).


class Requirement(abc.ABC):
    """Describe one thing an experiment needs from outside the fermenter."""

    @abc.abstractmethod
    def check(self, world: World) -> Met: ...

    @abc.abstractmethod
    def describe(self) -> str: ...


@runtime_checkable
class Requires(Protocol):
    """Mark a part of an experiment that has requirements."""

    def requires(self) -> frozenset[Requirement]: ...


@dataclasses.dataclass(frozen=True)
class Attached(Requirement):
    """Require someone attached who serves `need` (ferment.needs)."""

    need: Need
    # Only builds use it: met without anyone when everything is built. None: as the need says (Need.for_builds).
    for_builds: bool | None = None

    def describe(self) -> str:
        return f"{about(self.need).name}: {about(self.need).serves}"

    def check(self, world: World) -> Met:
        if self.need in world.served:
            return Met(True, "served by someone attached")
        if (self.need.for_builds if self.for_builds is None else self.for_builds) and world.built:
            return Met(True, "not needed: every build is here already")
        return Met(False, f"nobody attached serves it: needs {about(self.need).runs}")


@dataclasses.dataclass(frozen=True)
class Blob(Requirement):
    """Require a blob by its hash: here already, or obtainable through the hub."""

    ref: Ref
    what: str

    def describe(self) -> str:
        return f"{self.what} {self.ref.short}"

    def check(self, world: World) -> Met:
        where = world.has_blob(self.ref)
        if where == "here":
            return Met(True, "here")
        if where is not None:
            return Met(True, f"will be fetched ({where} has it)")
        return Met(False, "not here, and nobody reachable has it: attach a machine that has it pinned, or that is "
                          "also attached to a fermenter that has it")  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Runtime(Requirement):
    """Require the fermenter to know how to run something. Unmet means code is missing, so it never waits."""

    name: str
    built: bool
    missing: str = ""

    def describe(self) -> str:
        return f"a way to run {self.name}"

    def check(self, world: World) -> Met:
        return Met(True, "known") if self.built else Met(False, self.missing, waits=False)


def of(*parts: object) -> frozenset[Requirement]:
    """Collect the requirements of `parts`, and of every field of a part that is a dataclass."""
    found: set[Requirement] = set()
    for part in parts:
        if isinstance(part, Requires):
            found |= part.requires()
        elif dataclasses.is_dataclass(part) and not isinstance(part, type):
            found |= of(*(getattr(part, f.name) for f in dataclasses.fields(part)))
        elif isinstance(part, (tuple, list, frozenset)):
            found |= of(*part)
    return frozenset(found)


def needs(requirements: Iterable[Requirement]) -> frozenset[Need]:
    """List the attached services `requirements` name, as lab's steps check them (ferment.needs)."""
    return frozenset(r.need for r in requirements if isinstance(r, Attached))


@dataclasses.dataclass(frozen=True)
class Checked:
    """Hold every requirement's state, in a fixed order."""

    results: tuple[tuple[Requirement, Met], ...]

    @property
    def needs_change(self) -> list[tuple[Requirement, Met]]:
        return [(r, m) for r, m in self.results if not m.ok and not m.waits]

    @property
    def waiting(self) -> list[tuple[Requirement, Met]]:
        return [(r, m) for r, m in self.results if not m.ok and m.waits]

    @property
    def ok(self) -> bool:
        return all(m.ok for _, m in self.results)

    def report(self) -> str:
        lines = []
        for r, m in self.results:
            state = "ok     " if m.ok else "WAITING" if m.waits else "MISSING"
            lines.append(f"{state} {r.describe()}: {m.detail}")
        return "\n".join(lines)


def check(requirements: Iterable[Requirement], world: World) -> Checked:
    """Evaluate every requirement against `world`."""
    ordered = sorted(requirements, key=lambda r: (type(r).__name__, r.describe()))
    return Checked(tuple((r, r.check(world)) for r in ordered))


def world_of(sessions: list[dict[str, Any]], has_blob: Any, built: bool = False) -> World:
    """Build the World from the fermenter's attached sessions (GET /sessions) and a blob lookup."""
    served = frozenset(c for s in sessions for c in offered(s))
    relays = frozenset(r for s in sessions for r in s.get("relays", []))
    return World(served=served, relays=relays, has_blob=has_blob, built=built)
