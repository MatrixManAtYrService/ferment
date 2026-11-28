"""Before an experiment's first minute of compute: does it declare what it
needs from near its person (ferment.needs), and is someone attached
serving each of those now?

An undeclared need is the script's to fix (PreflightFailed: it needs a
change). Nobody attached serving a declared one is only a wait: the run
waits (outcome.waiting) until someone is, e.g. while attach re-registers
after the fermenter's server restarts.

The steps it calls are read from its source (calls to `control.<step>`,
stages included), so a step that needs something undeclared is caught
here, not hours in; `control` also refuses one at run time, for what the
source doesn't show.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import sys
import time
from types import ModuleType

from ferment.lab.fermenter import Fermenter, FermenterError, fermenter
from ferment.lab.outcome import NeedsChange, waiting
from ferment.lab.steps import STEP_NEEDS
from ferment.needs import Need, about, offered

CONTROL = "ferment.lab.control"


POLL_S = 10.0


class PreflightFailed(NeedsChange):
    what = "the script's declared needs (@experiment(needs=...))"


def steps_used(module: ModuleType) -> set[str]:
    """Control steps the module's code calls: `control.<step>` (however
    `control` was imported), or a step imported from it by name."""
    tree = ast.parse(inspect.getsource(module))
    aliases, direct = {"control"}, {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "ferment.lab":
            aliases |= {a.asname or a.name for a in node.names if a.name == "control"}
        elif isinstance(node, ast.ImportFrom) and node.module == CONTROL:
            direct |= {a.asname or a.name: a.name for a in node.names if a.name in STEP_NEEDS}
        elif isinstance(node, ast.Import):
            aliases |= {a.asname for a in node.names if a.name == CONTROL and a.asname}
    used = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in aliases:
            if node.attr in STEP_NEEDS:
                used.add(node.attr)
        elif isinstance(node, ast.Name) and node.id in direct:
            used.add(direct[node.id])
    return used


@dataclasses.dataclass(frozen=True)
class Preflight:
    declared: frozenset[Need]
    used: dict[str, frozenset[Need]]  # step -> what it needs
    served: frozenset[str]  # capabilities someone attached serves now
    built: bool = False  # every stack the script names is built here: what building needs is served by that

    @property
    def undeclared(self) -> dict[Need, list[str]]:
        out: dict[Need, list[str]] = {}
        for step, needs in sorted(self.used.items()):
            for n in needs - self.declared:
                out.setdefault(n, []).append(step)
        return out

    @property
    def missing(self) -> list[Need]:
        return sorted(n for n in self.declared if n not in self.served)

    @property
    def ok(self) -> bool:
        return not self.undeclared and not self.missing

    def report(self) -> str:
        lines = []
        for need, steps in self.undeclared.items():
            lines.append(f"undeclared: {', '.join(f'control.{s}' for s in steps)} needs {need.name} "
                         f"({about(need).serves}): add Need.{need.name} to @experiment(needs=...)")  # fmt: skip
        for need in self.missing:
            a = about(need)
            lines.append(f"nobody attached serves {need.name} ({a.serves}): needs {a.runs}")
        for need in sorted(self.declared):
            a = about(need)
            built = self.built and about(need).for_builds
            state = "built here" if built else "served" if need in self.served else "NOT served"
            asks = f"; asks for {a.person}" if a.person else ""
            lines.append(f"{need.name:<9} {state:<10} {a.serves}{asks}")
        return "\n".join(lines)


def stacks_of(module: ModuleType) -> list:
    """The stacks a script defines (module constants)."""
    from ferment.lab.stack import Stack

    return [v for v in vars(module).values() if isinstance(v, Stack)]


def built_here(f: Fermenter, stacks: list) -> bool:
    """Is every service of every stack pinned to a commit and built on this
    fermenter already? Then applying them fetches and builds nothing, so they
    need nobody attached (applying them reuses the builds)."""
    if not stacks:
        return False
    for stack in stacks:
        if stack.unresolved:  # LATEST: only a fetch says which commit that is
            return False
        for name, svc in stack.services.items():
            build = stack.build_for(name)
            body = {"name": name, "commit": svc.commit, "command": build.command, "artifact": build.artifact,
                    "inputs": {i: src.commit for i, src in svc.inputs.items()}}  # fmt: skip
            try:
                f.http.post("/builds/find", body)
            except FermenterError:  # 404: not built here (or a server too old to say)
                return False
    return True


def check(module: ModuleType, declared: frozenset[Need], f: Fermenter | None = None) -> Preflight:
    """Who's attached serving what, now (nothing, while the fermenter's server
    doesn't answer: it may be restarting). Builds already here serve what
    building would need (`built_here`)."""
    f = f or fermenter
    used = {s: STEP_NEEDS[s] for s in steps_used(module)}
    try:
        sessions = f.http.get("/sessions")
    except FermenterError:
        sessions = []
    served = frozenset(c for s in sessions for c in offered(s))
    for_builds = frozenset(n for n in declared if about(n).for_builds)  # what only building needs
    built = bool(for_builds - served) and built_here(f, stacks_of(module))
    if built:
        served |= for_builds
    return Preflight(declared, used, served, built)


def passed(module: ModuleType, declared: frozenset[Need], f: Fermenter | None = None) -> Preflight:
    """The preflight once it passes: fails at once on what needs a change
    (an undeclared need), waits for what someone attaching gives."""
    pf = check(module, declared, f)
    print(f"preflight\n{pf.report()}", file=sys.stderr, flush=True)
    if pf.undeclared:
        raise PreflightFailed(pf.report())
    if pf.missing:
        names = ", ".join(n.name for n in pf.missing)
        with waiting(f"someone attached serving {names} (attach a machine that serves them)"):
            while (pf := check(module, declared, f)).missing:
                time.sleep(POLL_S)
        print(f"preflight\n{pf.report()}", file=sys.stderr, flush=True)
    return pf


def module_of(fn: object) -> ModuleType:
    return sys.modules[fn.__module__]  # type: ignore[attr-defined]
