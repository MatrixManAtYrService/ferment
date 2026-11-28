"""Two ways an experiment doesn't just run, kept apart because they ask
different things of its person:

- it needs a change: the script, its stack, a preimage. Nothing will get
  better by waiting, so it fails at once, saying what (`NeedsChange`; the
  runner's status says "needs a change: ...").
- it's waiting: for someone to attach, for a sign-in on the attach board,
  for the fermenter's server to come back. It isn't failed, and it carries on
  by itself once that happens (`waiting`; the run's state is "waiting", with
  what it's waiting on, until then).

    with waiting("someone attached serving PROD_DATA (attach from the machine that can reach it)"):
        while not served():
            time.sleep(10)
"""

from __future__ import annotations

import contextlib
import sys
from collections.abc import Callable, Generator
from typing import ClassVar


class NeedsChange(RuntimeError):
    """A failure only a change fixes. Subclasses say what kind of change."""

    what: ClassVar[str] = "a change to the experiment"


# The runner's: told what the run waits on (None: running again).
_report: Callable[[str | None], None] = lambda _on: None  # noqa: E731
_on: list[str] = []  # what it waits on, innermost last


def report_to(fn: Callable[[str | None], None]) -> None:
    global _report
    _report = fn


@contextlib.contextmanager
def waiting(on: str) -> Generator[None]:
    """The run is waiting on `on` (something near its person, not a fault)
    until the block exits."""
    print(f"waiting on {on}", file=sys.stderr, flush=True)
    _on.append(on)
    _report(on)
    try:
        yield
    finally:
        _on.pop()
        _report(_on[-1] if _on else None)
