"""Define stages that take their inputs as arguments and return their results.

    class Loaded(Handoff):                       # The workload now holds the copy.
        run_started: dt.datetime

    @stage("loaded-{dataset}", checkpoint=True, uses_stack=False)
    def load(dataset: str) -> Loaded: ...

    @stage("rewound-{cycle}", checkpoint=True, uses_stack=False, runs=("ledger",), code=(rewind,))
    def rewound(start: Loaded, cycle: dt.date) -> BackedOut: ...

    @stage("prod-side-{cycle}")
    def prod_side(start: Loaded, cycle: dt.date) -> ProdRows: ...    # Reads only.

    loaded = load("prod-2026-11-02")
    backed = rewound(loaded, CYCLE)

Calling a stage runs it. With `checkpoint=True`, flow first looks for a
snapshot the stage made from the same inputs. If it finds one, flow returns
the value the stage returned then, without restoring anything: it restores
the snapshot only when a later stage starts from that handoff. So a chain of
reused stages costs one restore, for the stage that actually runs. Code in an
experiment's body that touches the workload directly must therefore go
through a stage, or call `flow.restore(handoff)` first.

Flow fingerprints a stage from its arguments and nothing else:
- the argument values, serialized by their type annotations;
- the code of the stage and of everything listed in its `code`: its syntax
  tree without docstrings, so editing comments, docstrings or formatting
  doesn't make a stage again;
- the run's stack pins, filtered by `uses_stack` and `runs` as lab.stage does.
A module constant the stage reads without receiving it as an argument does
not count, so pass it in.

A `Handoff` is a result that also marks a workload state. By returning one, a
stage declares: "I changed the workload, and this is where I left it." A stage
that takes a handoff starts from that state. If another stage has moved the
workload since, flow brings it back: it restores the handoff's checkpoint, or,
when there is none, re-runs the stage that made it (back to the nearest
checkpoint). The data flow therefore replaces `after=`. A stage takes at most
one handoff, because the workload is in one state at a time. A stage that
returns anything else must only read, leaving the workload where it found it.

**Made with one stack, run on another.** Data an experiment starts from
(a synthetic world, say) is often made by running code too, and that code
needn't be the code under test: arms that compare two versions should start
from the same data. Key such a stage by the stack that makes it, not by the
arm's: declare `uses_stack=False` (the run's pins don't count) and take the
maker's stack as an argument (`stack: Stack`, so its pins do):

    @stage("world-{seed}", checkpoint=True, uses_stack=False)
    def world(seed: int, stack: Stack) -> World: ...   # stack: MAKER.build(), the same in every arm

    @stage("served-{seed}", checkpoint=True)            # from here on, the arm's own code
    def served(start: World) -> Served: ...

Every arm then reuses one world, and a change to the maker's code makes it
again. Name anything the made data is served by after the code that computes
it (an egress recording, say), or a reused name keeps serving the old data.

Checkpoints consume disk. Request them only for stages that are slow to run
and that later stages start from more than once: a loaded copy, a back-out,
each gate of a replay.
"""

from __future__ import annotations

import ast
import dataclasses
import datetime as dt
import hashlib
import inspect
import json
import re
import string
import sys
import textwrap
import types
import typing
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, PrivateAttr, TypeAdapter

from ferment.lab.fermenter import Fermenter, _usable
from ferment.lab.stage import SERVICE


class Handoff(BaseModel):
    """Carry a stage's result, and mark the workload state the stage left behind."""

    model_config = ConfigDict(frozen=True)
    _origin: Origin | None = PrivateAttr(default=None)

    def __eq__(self, other: object) -> bool:  # Compare results only, ignoring which stage call made them.
        return type(other) is type(self) and self.model_dump() == other.model_dump()  # type: ignore[union-attr]

    def __hash__(self) -> int:
        return hash((type(self), self.model_dump_json()))

    @property
    def origin(self) -> Origin:
        """Return the stage call that made this handoff."""
        if self._origin is None:
            raise FlowError(f"{type(self).__name__} wasn't made by a stage: nothing says what state it is")
        return self._origin


@runtime_checkable
class Fingerprinted(Protocol):
    """Describe an argument that isn't plain data (e.g. prepared preimages) for the stage's fingerprint."""

    def __fingerprint__(self) -> str: ...


@dataclasses.dataclass(frozen=True)
class Origin:
    """Record the stage call that made a handoff, so flow can find its checkpoint or re-run it."""

    stage: FlowStage[..., Any]
    name: str
    fingerprint: str
    args: Mapping[str, Any]


class FlowError(Exception):
    """Raised when flow can't put the workload in the state a stage needs."""


class Progress:
    """Track the workload's current state and the fermenter that stages run on.

    The experiment creates one Progress per run.
    """

    def __init__(self, fermenter: Fermenter | None = None) -> None:
        self.fermenter = fermenter or sys.modules["ferment.lab.fermenter"].fermenter  # Use lab's current fermenter.
        self.at: str | None = None  # Fingerprint of the handoff the workload is in; None if unknown.
        self.outside: Any = None  # The running stage's Outside, which flow re-applies after restarts.
        self.log: list[dict[str, Any]] = []  # Record each stage call: ran, restored, or remade.
        # Map a stage name to {"checkpoint": id or name, "value": JSON}: a checkpoint made another way
        # (by hand, or by a lab script) that the stage would make. See FlowStage._adopt.
        self.adopt: dict[str, Mapping[str, Any]] = {}

    def say(self, **facts: Any) -> None:
        """Print `facts` now and append them to the log the report includes."""
        self.log.append(facts)
        print("flow: " + ", ".join(f"{k}={v}" for k, v in facts.items()), file=sys.stderr, flush=True)


_flow: Progress | None = None


def current() -> Progress:
    """Return this run's Progress, creating one on lab's fermenter if needed."""
    global _flow
    if _flow is None:
        _flow = Progress()
    return _flow


def use(flow: Progress | None) -> None:
    """Run subsequent stages on `flow`. Pass None to create a fresh Progress on first use."""
    global _flow
    _flow = flow


@dataclasses.dataclass(frozen=True, eq=False)
class FlowStage[**P, T]:
    name: str  # Format this template with the stage's arguments, e.g. "rewound-{cycle}".
    fn: Callable[P, T]
    checkpoint: bool = False
    uses_stack: bool = True
    runs: tuple[str, ...] = ()
    code: tuple[types.ModuleType | Callable[..., Any], ...] = ()
    reads: bool = False  # Only read the workload: leave the outside (answers, fakes) as the caller has it.
    _handoff_param: str | None = dataclasses.field(init=False, default=None)
    _outside_param: str | None = dataclasses.field(init=False, default=None)

    def __post_init__(self) -> None:
        hints = typing.get_type_hints(self.fn)
        handoffs = [n for n, h in hints.items() if n != "return" and _is_handoff(h)]
        if len(handoffs) > 1:
            raise TypeError(f"{_label(self.fn)} takes {', '.join(handoffs)}: a stage starts from one state at most")
        object.__setattr__(self, "_handoff_param", handoffs[0] if handoffs else None)
        outsides = [n for n, h in hints.items() if n != "return" and _is_outside(h)]
        if len(outsides) > 1:
            raise TypeError(f"{_label(self.fn)} takes {', '.join(outsides)}: a stage sees one outside")
        object.__setattr__(self, "_outside_param", outsides[0] if outsides else None)
        fields = {re.split(r"[.\[]", f)[0] for _, f, _, _ in string.Formatter().parse(self.name) if f}
        missing = fields - set(inspect.signature(self.fn).parameters)
        if missing:
            raise TypeError(f"stage name {self.name!r} names {', '.join(sorted(missing))}, not arguments")

    @property
    def _returns(self) -> TypeAdapter[T]:
        hint = typing.get_type_hints(self.fn).get("return", Any)
        return TypeAdapter(typing.cast(Any, type(None) if hint is None else hint))

    def checkpointed(self, checkpoint: bool) -> FlowStage[P, T]:
        """Return this stage with its snapshot switched on or off for one call.

        A flow uses this where the experimenter decides which milestones get a snapshot
        (ferment.flow.milestones.Observe.snapshot).
        """
        return self if checkpoint == self.checkpoint else dataclasses.replace(self, checkpoint=checkpoint)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        flow = current()
        bound = inspect.signature(self.fn).bind(*args, **kwargs)
        bound.apply_defaults()
        given = dict(bound.arguments)
        name = self.name.format(**given)
        fp = self.fingerprint(given, flow.fermenter.inputs)
        f = flow.fermenter
        if self.checkpoint:
            found = _usable(f.http.get(f"/stages/{name}", params={"fingerprint": fp}))
            if found:  # Return the stored value; a later stage that starts from it restores the snapshot.
                flow.say(stage=name, reused=found[0]["id"])
                value = self._returns.validate_python(found[0]["value"])
                if isinstance(value, Handoff):
                    value._origin = Origin(self, name, fp, given)
                return value
            if name in flow.adopt:
                return self._adopt(flow, name, fp, given, flow.adopt[name])
        start = given.get(self._handoff_param) if self._handoff_param else None
        if isinstance(start, Handoff):
            bring_back(flow, start)
        flow.say(stage=name, ran="checkpointing" if self.checkpoint else "no checkpoint")
        was, flow.at = flow.at, None  # Mark the state unknown while the stage changes it.
        outside_was = flow.outside
        if not self.reads:
            flow.outside = given[self._outside_param] if self._outside_param else _nothing()
            flow.outside.apply(f)
        try:
            with f.mark(f"stage {name}"):
                value = self.fn(*bound.args, **bound.kwargs)
        finally:
            if not self.reads:
                flow.outside = outside_was
                if outside_was is not None:  # Re-apply the enclosing stage's outside after a nested re-run.
                    outside_was.apply(f)
        flow.at = was  # Restore the state: a stage without a handoff only reads. (_done handles handoffs.)
        if self.checkpoint:
            dumped = self._returns.dump_python(value, mode="json")
            cp = f.http.post("/checkpoints", {"message": f"stage {name}", "stage": name, "fingerprint": fp,
                                              "value": dumped})  # fmt: skip
            flow.say(stage=name, checkpoint=cp["id"])
        return self._done(flow, name, fp, given, value)

    def _adopt(self, flow: Progress, name: str, fp: str, given: dict[str, Any], how: Mapping[str, Any]) -> T:
        """Make checkpoint `how["checkpoint"]` this call's snapshot instead of running the stage.

        `how["value"]` is what the stage would have returned. Adopt only a checkpoint the stage's code
        would make from these inputs. A checkpoint is one stage's: adopting replaces the tag it had
        (a lab stage's, say), so the log records that tag to put it back if needed. The workload
        stays where it is; a later stage that starts from the result restores the checkpoint.
        """
        f = flow.fermenter
        value = self._returns.validate_python(how["value"])
        ref = str(how["checkpoint"])
        cps = f.http.get("/checkpoints", params={"limit": 100_000})
        was = next((c for c in cps if ref in (str(c["id"]), c.get("name"))), None)
        if was is None:
            raise FlowError(f"no checkpoint {ref} to adopt as stage {name}")
        dumped = self._returns.dump_python(value, mode="json")
        f.http.post(f"/checkpoints/{ref}/stage", {"stage": name, "fingerprint": fp, "value": dumped})
        flow.say(stage=name, adopted=was["id"], fingerprint=fp,
                 was={k: was.get(k) for k in ("stage", "fingerprint", "value")})  # fmt: skip
        if isinstance(value, Handoff):
            value._origin = Origin(self, name, fp, given)
        return value

    def _done(self, flow: Progress, name: str, fp: str, given: dict[str, Any], value: T) -> T:
        if isinstance(value, Handoff):
            value._origin = Origin(self, name, fp, given)
            flow.at = fp
        return value

    def fingerprint(self, given: Mapping[str, Any], extra: Mapping[str, str] | None = None) -> str:
        h = hashlib.sha256()
        for part in self._inputs(given, extra or {}):
            h.update(part.encode())
            h.update(b"\0")
        return h.hexdigest()

    def _inputs(self, given: Mapping[str, Any], extra: Mapping[str, str]) -> Iterator[str]:
        yield f"stage={self.name}"
        yield _code(self.fn)
        for c in self.code:
            yield f"code:{_label(c)}={_digest(_code(c))}"
        hints = typing.get_type_hints(self.fn, include_extras=True)
        for k in sorted(given):
            v, hint = given[k], hints.get(k, Any)
            if DataOnly in getattr(hint, "__metadata__", ()):  # Count only the stack's data section, if any.
                v, hint = getattr(v, "data", None), Any
            yield f"{k}={_arg(v, hint)}"
        for k, v in sorted(extra.items()):
            if k.startswith(SERVICE):
                if k.removeprefix(SERVICE) in self.runs:
                    yield f"{k}={v}"
            elif self.uses_stack or k != "stack":
                yield f"{k}={v}"


class DataOnly:
    """Mark a Stack argument whose code doesn't matter to the stage: `stack: Annotated[Stack, DataOnly]`.

    The fingerprint then counts only the stack's data section (a consumer's Template subclass adds a
    `data` field; none: nothing), so a run on other code reuses the stage (e.g. a stage that only pulls
    and loads data). Without the marker, every pin counts.
    """


class Restored(Handoff):
    """Mark the workload state of a checkpoint the experiment didn't make itself."""

    checkpoint: str  # The checkpoint's id or name.
    clock: dt.datetime | None  # The workload's clock once restored.


def _restored(f: Fermenter, ref: str) -> Restored:
    out = f._restore(ref)
    now = out.get("fake_now")
    return Restored(checkpoint=str((out.get("restored") or {}).get("id", ref)),
                    clock=dt.datetime.fromisoformat(now) if now else None)  # fmt: skip


def note(**facts: Any) -> None:
    """Print `facts` now and keep them, in order, in the report's `stages`."""
    current().say(**facts)


def digest(*code: object) -> str:
    """Hash the code of `code` (classes, functions or modules) for use in a __fingerprint__: see _code."""
    return _digest("\0".join(_code(c) for c in code))


def restore(state: Handoff) -> None:
    """Return the workload to `state`, even if it's already marked as there.

    Use this inside a stage to start an attempt over. Flow restores the
    handoff's checkpoint, or re-runs the stage that made it, then re-applies
    the running stage's outside (a fake service may restart empty).
    """
    flow = current()
    # A re-run stage re-applies the enclosing outside itself as it finishes.
    if bring_back(flow, state, again=True) == "restored" and flow.outside is not None:
        flow.outside.apply(flow.fermenter)


def restart_at(when: dt.datetime) -> dict[str, Any]:
    """Restart the workload with its clock at `when`, then re-apply the running stage's outside."""
    flow = current()
    out = flow.fermenter.restart_with_new_system_datetime(when)
    if flow.outside is not None:
        flow.outside.apply(flow.fermenter)
    return out


def bring_back(flow: Progress, state: Handoff, *, again: bool = False) -> str:
    """Move the workload to `state` and report how: "there", "restored" or "remade".

    Do nothing if the workload is already there (unless `again`). Otherwise
    restore the handoff's checkpoint, or re-run the stage that made it.
    """
    o = state.origin
    if flow.at == o.fingerprint and not again:
        return "there"
    if o.stage.checkpoint:
        found = _usable(flow.fermenter.http.get(f"/stages/{o.name}", params={"fingerprint": o.fingerprint}))
        if not found:
            raise FlowError(f"stage {o.name}'s checkpoint is gone (dropped?): make it again")
        flow.say(stage=o.name, back_to=found[0]["id"])
        flow.fermenter._restore(str(found[0]["id"]))
        flow.at = o.fingerprint
        return "restored"
    flow.say(stage=o.name, remade="no checkpoint to restore")
    again = o.stage(**o.args)
    if isinstance(again, Handoff) and again != state:
        raise FlowError(f"stage {o.name} made again returned {again!r}, not {state!r}: it isn't repeatable")
    return "remade"


def stage[**P, T](
    name: str,
    *,
    checkpoint: bool = False,
    uses_stack: bool = True,
    runs: Sequence[str] = (),
    code: Sequence[types.ModuleType | Callable[..., Any]] = (),
    reads: bool = False,
) -> Callable[[Callable[P, T]], FlowStage[P, T]]:
    """Turn a function into a stage.

    - `name`: a template over the stage's arguments. Other experiments use it to find the stage's checkpoints.
    - `checkpoint`: snapshot the result and restore it next time. See the module docstring for when.
    - `uses_stack=False`: declare that the result doesn't depend on the code under test, so runs on other
      code reuse it.
    - `runs`: name services whose code the stage runs regardless (their pins count).
    - `code`: list modules and helpers the stage relies on beyond its own source.
    - `reads=True`: the stage only reads the workload, so leave the outside (answers, fakes) as the caller
      has it. Without this a stage that names no Outside switches egress to an empty recording, which a
      stack with no egress cache can't do.
    """

    def wrap(fn: Callable[P, T]) -> FlowStage[P, T]:
        return FlowStage(name, fn, checkpoint, uses_stack, tuple(runs), tuple(code), reads)

    return wrap


def _label(o: object) -> str:
    return getattr(o, "__qualname__", None) or getattr(o, "__name__", repr(o))


def _nothing() -> Any:
    from ferment.flow.outside import NOTHING

    return NOTHING


def _unalias(hint: Any) -> Any:
    """Look through `type X = ...` aliases to what they name."""
    while isinstance(hint, typing.TypeAliasType):
        hint = hint.__value__
    return hint


def _is_outside(hint: Any) -> bool:
    from ferment.flow.outside import Outside  # Import late: outside imports this module.

    return _unalias(hint) is Outside


def _is_handoff(hint: Any) -> bool:
    """Is `hint` a Handoff, or a union of Handoffs (one of several start states)?"""
    hint = _unalias(hint)
    if typing.get_origin(hint) in (types.UnionType, typing.Union):
        return all(_is_handoff(a) for a in typing.get_args(hint))
    return isinstance(hint, type) and issubclass(hint, Handoff)


def _arg(v: Any, hint: Any) -> str:
    if isinstance(v, Handoff):
        return f"<{v.origin.fingerprint}>"  # Identify a handoff by the call that made it.
    if isinstance(v, Fingerprinted):
        return v.__fingerprint__()
    try:
        dumped = TypeAdapter(hint).dump_python(v, mode="json")
    except Exception as e:
        raise TypeError(f"stage argument {v!r} isn't data: give its type __fingerprint__") from e
    return json.dumps(dumped, sort_keys=True, separators=(",", ":"))


def _code(o: object) -> str:
    """Return what counts of `o`'s source: its syntax tree, without docstrings.

    Comments, docstrings and formatting don't change what code does, so editing them doesn't make a
    stage again (a docstring edit to lab/backouts.py would otherwise remake every back-out). The tree's
    dump can change between Python versions, which then makes every stage again.
    """
    tree = ast.parse(textwrap.dedent(inspect.getsource(typing.cast(Any, o))))
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            first = node.body[0] if node.body else None
            if isinstance(first, ast.Expr) and isinstance(getattr(first.value, "value", None), str):
                node.body = node.body[1:] or [ast.Pass()]
    return ast.dump(tree)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


@stage("checkpoint-{ref}")
def checkpoint(ref: str) -> Restored:
    """Restore a checkpoint someone took by hand (by id or name), so later stages can start from it."""
    return _restored(current().fermenter, ref)


@stage("newest-{name}")
def newest(name: str) -> Restored:
    """Restore the newest snapshot of stage `name` (another experiment's, say), whatever inputs made it."""
    f = current().fermenter
    found = _usable(f.http.get(f"/stages/{name}"))
    if not found:
        raise FlowError(f"no snapshot of stage {name} here: run the experiment that makes it first")
    return _restored(f, str(found[0]["id"]))
