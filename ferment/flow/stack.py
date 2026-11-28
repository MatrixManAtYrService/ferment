"""The code an arm deploys, as the consumer describes it.

A flow's `stack` field holds a `StackSpec`: the consumer's own description of
its stack (named parts, each pinned to a commit or LATEST), which says what it
requires from outside the fermenter, builds the pinned `ferment.lab.stack.Stack`
the fermenter applies, and deploys it:

    @dataclasses.dataclass(frozen=True)
    class OrdersStack:
        orders: str = LATEST                    # a commit, or LATEST
        worker: str = LATEST

        def requires(self) -> frozenset[Requirement]:
            return frozenset({Attached(GIT, for_builds=True)})

        def build(self) -> Stack:
            return Stack(name="orders", services={"orders": pinned(REPO, self.orders), ...})

        def deploy(self, stack: Stack, requirements: frozenset[Requirement]) -> None:
            control.apply(stack)                # the consumer's own control step

`Repo` helps describe the parts: a subclass names one repo, and an instance
pins it to a commit or a branch (`Orders(commit=sha)`, `Orders.parse(text)` for
a `--param`), with a stable repr for fingerprints.

`stack` passed to `deploy` is what `build` gave, with every LATEST made a
commit. `requirements` are the whole flow's (ferment.requires), for a deploy
that does more or less depending on them.
"""

from __future__ import annotations

import dataclasses
import re
from typing import ClassVar, Protocol, Self, runtime_checkable

from ferment.lab.stack import Stack
from ferment.requires import Requirement
from ferment.template import Build, Service, Source


@runtime_checkable
class StackSpec(Protocol):
    """Describe the code an arm runs: what it requires, the pinned stack, and how to deploy it."""

    def requires(self) -> frozenset[Requirement]: ...

    def build(self) -> Stack: ...

    def deploy(self, stack: Stack, requirements: frozenset[Requirement]) -> None: ...


@dataclasses.dataclass(frozen=True)
class Commit:
    """Pin a repo to an exact commit."""

    sha: str  # Pin the repo to this full sha.

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[0-9a-f]{40}", self.sha):
            raise ValueError(f"Commit({self.sha!r}): give a full sha (or Latest(branch))")


@dataclasses.dataclass(frozen=True)
class Latest:
    """Pin a repo to a branch's newest commit, resolved when the experiment starts."""

    branch: str  # Pin the repo to this branch's newest commit when the experiment starts.


type Ref = Commit | Latest


def ref(text: str) -> Ref:
    """Parse a ref from text: a full sha becomes a Commit, anything else a Latest(branch)."""
    return Commit(text) if re.fullmatch(r"[0-9a-f]{40}", text) else Latest(text)


class Repo:
    """Point at one repo, at a commit or a branch's newest commit.

    Subclasses name the repo (`url`); `name` is also the stack's service name for it.

        class Orders(Repo):
            name = "orders"
            url = "git@example.com:acme/orders.git"
    """

    name: ClassVar[str]
    url: ClassVar[str]

    def __init__(self, commit: str | None = None, *, branch: str | None = None) -> None:
        if (commit is None) == (branch is None):
            raise ValueError(f"{type(self).__name__}: give commit= or branch=, not both or neither")
        self.at: Ref = Commit(commit) if commit is not None else Latest(branch or "")

    @classmethod
    def parse(cls, text: str) -> Self:
        """Read a full sha as a commit, and anything else as a branch."""
        at = ref(text)
        return cls(commit=at.sha) if isinstance(at, Commit) else cls(branch=at.branch)

    def __eq__(self, other: object) -> bool:
        return type(other) is type(self) and other.at == self.at  # type: ignore[attr-defined]

    def __hash__(self) -> int:
        return hash((type(self), self.at))

    def __repr__(self) -> str:
        where = f"commit={self.at.sha!r}" if isinstance(self.at, Commit) else f"branch={self.at.branch!r}"
        return f"{type(self).__name__}({where})"

    def __fingerprint__(self) -> str:
        return repr(self)

    def source(self) -> Source:
        """The template's Source for this repo."""
        commit, branch = (self.at.sha, None) if isinstance(self.at, Commit) else (None, self.at.branch)
        return Source(repo=self.url, commit=commit, ref=branch)

    def service(
        self, inputs: dict[str, Source] | None = None, prepare: list[str] | None = None, build: Build | None = None
    ) -> Service:
        """The template's Service for this repo. `build`: instead of the recipe's."""
        src = self.source()
        return Service(
            repo=src.repo, commit=src.commit, ref=src.ref, inputs=inputs or {}, prepare=prepare or [], build=build
        )
