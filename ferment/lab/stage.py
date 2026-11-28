"""A stage: a named snapshot and the steps that make it.

    @stage("day-1024-ready")
    def copy_after_prod_run() -> None: ...

    @stage("backout-2026-10-24-start", after=copy_after_prod_run)
    def backed_out() -> BackedOut: ...

`fermenter.restore(backed_out)` restores the snapshot if this fermenter made
one from the same inputs, else restores `after` (making it first if need be),
runs the steps and snapshots the result. The inputs are summed up as a
fingerprint: the steps' source, the values of the module's constants they
name (a cycle date, a stack template, a dataset), the fingerprint of the
stage it starts `after`, and what the run adds (`extra`, e.g. the stack's
commits). A stage that doesn't use the stack still counts what it says it
runs (`runs`: services' pins) and relies on (`code`: modules' source).
Whatever the steps return is kept with the snapshot (as JSON, by the return
annotation), so a run that skips them still has it.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import decimal
import enum
import hashlib
import inspect
import textwrap
import types
import typing
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from pydantic import BaseModel, TypeAdapter

# Module constants whose values count as a stage's inputs: plain data, not
# clients, functions or modules (their code is the steps' business).
# fermenter.inputs keys for the stack's services, one each: SERVICE + its name -> its pin.
SERVICE = "service:"
_DATA = (str, int, float, bool, bytes, dt.date, dt.datetime, dt.time, decimal.Decimal, enum.Enum, types.NoneType)


@dataclasses.dataclass(frozen=True, eq=False)
class Stage[T]:
    name: str
    steps: Callable[[], T]
    after: Stage[Any] | None = None
    # False: what it makes doesn't depend on the code under test (a data copy, a
    # back-out), so a run on other code reuses it: the stack isn't in its fingerprint.
    uses_stack: bool = True
    # Services whose code the steps run all the same (a back-out runs the ledger's
    # backout jobs): their pins count even when the stack doesn't.
    runs: tuple[str, ...] = ()
    # Modules the steps rely on beyond their own source (the rules a back-out applies):
    # their source counts, so changing them makes the stage again.
    code: tuple[types.ModuleType, ...] = ()

    def __call__(self) -> T:
        return self.steps()

    @property
    def _returns(self) -> TypeAdapter[T]:
        hint = typing.get_type_hints(self.steps).get("return", Any)
        return TypeAdapter(type(None) if hint is None else hint)

    def dump(self, value: T) -> Any:
        return self._returns.dump_python(value, mode="json")

    def load(self, stored: Any) -> T:
        return self._returns.validate_python(stored)

    def fingerprint(self, extra: Mapping[str, str] | None = None) -> str:
        h = hashlib.sha256()
        for part in self._inputs(extra or {}):
            h.update(part.encode())
            h.update(b"\0")
        return h.hexdigest()

    def _inputs(self, extra: Mapping[str, str]) -> list[str]:
        raw = extra
        # A service's pin (SERVICE + its name, set beside the stack's) counts only for a
        # stage that says it runs it; the stack's pins, only for one that uses the stack.
        extra = {
            k: v for k, v in extra.items()
            if (k.removeprefix(SERVICE) in self.runs if k.startswith(SERVICE) else self.uses_stack or k != "stack")
        }  # fmt: skip
        source = textwrap.dedent(inspect.getsource(self.steps))
        named = _names(self.steps.__code__)
        module = self.steps.__globals__
        constants = [
            f"{n}={_data_repr(_code_free(module[n]) if not self.uses_stack else module[n])}"
            for n in sorted(named)
            if n in module and _is_data(module[n])
        ]
        modules = [f"code:{m.__name__}={_digest(inspect.getsource(m))}" for m in self.code]
        before = [f"after={self.after.fingerprint(raw)}"] if self.after else []  # it takes what it counts itself
        return [
            f"stage={self.name}",
            source,
            *constants,
            *modules,
            *before,
            *(f"{k}={v}" for k, v in sorted(extra.items())),
        ]


def stage[T](
    name: str,
    after: Stage[Any] | None = None,
    *,
    uses_stack: bool = True,
    runs: Sequence[str] = (),
    code: Sequence[types.ModuleType] = (),
) -> Callable[[Callable[[], T]], Stage[T]]:
    """`uses_stack=False` for a stage whose result doesn't depend on the code under
    test: other code reuses its snapshot (a stage after it that does use the
    stack still counts it). Name what it does depend on all the same: `runs`, the
    services whose code its steps run (e.g. a back-out's "ledger"),
    and `code`, the modules its steps rely on (e.g. lab.rewind's rules)."""

    def wrap(steps: Callable[[], T]) -> Stage[T]:
        return Stage(name, steps, after, uses_stack, tuple(runs), tuple(code))

    return wrap


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _names(code: types.CodeType) -> set[str]:
    """Global names a function's code refers to, nested functions included."""
    out = set(code.co_names)
    for c in code.co_consts:
        if isinstance(c, types.CodeType):
            out |= _names(c)
    return out


def _is_data(v: object) -> bool:
    if isinstance(v, _DATA):
        return True
    if isinstance(v, tuple | list | frozenset | set):
        return all(_is_data(x) for x in v)
    if isinstance(v, dict):
        return all(_is_data(k) and _is_data(x) for k, x in v.items())
    return (dataclasses.is_dataclass(v) or isinstance(v, BaseModel)) and not isinstance(v, type)


def _code_free(v: object) -> object:
    """For a stage that doesn't use the stack: a stack it names counts by its data
    section (which tables it takes; a consumer's Template subclass adds `data`), not its commits."""
    from ferment.template import Template

    if isinstance(v, Template):
        return getattr(v, "data", None)
    return v


def _data_repr(v: object) -> str:
    if isinstance(v, Stage):  # another stage the steps restore or read: by name (its repr has a function's address)
        return f"Stage({v.name!r})"
    if isinstance(v, BaseModel):  # e.g. a Stack: its pins, in a fixed form
        return v.model_dump_json()
    if isinstance(v, set | frozenset):
        return repr(sorted(map(_data_repr, v)))
    return repr(v)
