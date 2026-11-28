"""The code an experiment runs, pinned in the script itself: every service
and every input at a full commit sha (or LATEST), so the experiment builds the
same code wherever it's run. The code is fetched through the attachment point
(an attached client that can reach the repo), never by the machine running the
script.

    STACK = Stack(name="orders-1025", services={
        "orders": pinned("git@example.com:acme/orders.git", "3721bc97758765f9417635506b2f38bf8c0f3473"),
        "worker": pinned("git@example.com:acme/worker.git", LATEST, branch="development"),
    })

A consumer with one git host usually wraps `pinned` (`acme("orders", sha)`).
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from typing import Literal

from pydantic import model_validator

from ferment.template import Build, Recipe, Service, Source, Template

# Instead of a commit: the branch's newest, looked up when the experiment starts
# (through the attachment point), so each run says which commit that was.
LATEST = "latest"


def _at(commit: str, branch: str) -> dict[str, str]:
    return {"ref": branch} if commit == LATEST else {"commit": commit}


def pinned(
    repo: str,
    commit: str,
    *,
    branch: str = "main",
    inputs: dict[str, Source] | None = None,
    prepare: list[str] | None = None,
    build: Build | None = None,
) -> Service:
    """`repo` at `commit` (a full sha), or LATEST: `branch`'s newest commit when the experiment starts."""
    return Service(repo=repo, **_at(commit, branch), inputs=inputs or {}, prepare=prepare or [], build=build)


def pinned_input(repo: str, commit: str, *, branch: str = "main") -> Source:
    return Source(repo=repo, **_at(commit, branch))


class Stack(Template):
    """A template whose code is pinned: every repo at a commit, or LATEST (a
    branch, made a commit by `resolved` before the experiment does anything)."""

    version: Literal[1] = 1

    @model_validator(mode="after")
    def _pinned(self) -> Stack:
        loose = [label for label, src in self._sources() if src.commit is None and not src.ref]
        if loose:
            raise ValueError(f"pin every repo to a commit or LATEST: {', '.join(loose)}")
        return self

    def _sources(self) -> list[tuple[str, Source]]:
        return [
            (label, src)
            for name, svc in self.services.items()
            for label, src in [(name, svc), *((f"{name}.{i}", s) for i, s in svc.inputs.items())]
        ]

    @property
    def unresolved(self) -> list[str]:
        """What's still LATEST (a branch, not yet a commit)."""
        return [label for label, src in self._sources() if src.commit is None]

    def resolved(self, commit_of: Callable[[str, str, str], str]) -> Stack:
        """This stack with every LATEST made a commit: `commit_of(label, repo, branch)`."""
        services = {}
        for name, svc in self.services.items():
            inputs = {
                i: src
                if src.commit
                else src.model_copy(update={"ref": None, "commit": commit_of(f"{name}.{i}", src.repo, src.ref or "")})
                for i, src in svc.inputs.items()
            }
            update: dict = {"inputs": inputs}
            if svc.commit is None:
                update |= {"ref": None, "commit": commit_of(name, svc.repo, svc.ref or "")}
            services[name] = svc.model_copy(update=update)
        return self.model_copy(update={"services": services})

    @property
    def commits(self) -> dict[str, str | None]:
        """label -> commit, for a report."""
        return {label: src.commit for label, src in self._sources()}

    def as_template_json(self) -> str:
        """What the consumer's apply reads (a template file)."""
        return self.model_dump_json(by_alias=True, exclude_none=True, indent=2)

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256(self.as_template_json().encode()).hexdigest()


__all__ = ["LATEST", "Build", "Recipe", "Stack", "pinned", "pinned_input"]
