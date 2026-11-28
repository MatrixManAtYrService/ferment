"""Define an experiment's parameters as a dataclass or pydantic model.

    @dataclasses.dataclass(frozen=True)
    class Params:
        cycle: dt.date
        groups: tuple[str, ...] = ("C",)

    mycli experiment run experiments/replay.py --param cycle=2026-11-01 --param groups=C,D

`gather` parses each `--param name=value` as its field's type. It tries JSON
first (so `[1,2]` and `"x"` work), then splits a comma-separated list for a
sequence field, and otherwise passes the text to pydantic, which reads dates,
numbers and enums. When a required field has no value, `gather` prompts for
it if someone can answer. The fermenter validates the values again before
the run starts, and keeps them in the run's meta.json and report.json
(`params`).
"""

from __future__ import annotations

import dataclasses
import json
import typing
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from pydantic import BaseModel, TypeAdapter


@dataclasses.dataclass(frozen=True)
class Field:
    """Describe one parameter: its name, type and default."""

    name: str
    hint: Any
    default: Any = dataclasses.MISSING  # Leave as MISSING to make the field required.

    @property
    def required(self) -> bool:
        return self.default is dataclasses.MISSING

    def describe(self) -> str:
        """Format the field for a prompt or an error, e.g. "groups (tuple[str, ...]) [('B',)]"."""
        t = getattr(self.hint, "__name__", None) or str(self.hint).replace("typing.", "")
        return f"{self.name} ({t})" + ("" if self.required else f" [{self.default!r}]")


def fields(params: type) -> list[Field]:
    """List the fields of a params dataclass or pydantic model; raise TypeError for anything else."""
    hints = typing.get_type_hints(params)
    if dataclasses.is_dataclass(params):
        out = []
        for f in dataclasses.fields(params):
            default = f.default
            if f.default_factory is not dataclasses.MISSING:
                default = f.default_factory()
            out.append(Field(f.name, hints[f.name], default))
        return out
    if issubclass(params, BaseModel):
        return [
            Field(n, hints[n], dataclasses.MISSING if f.is_required() else f.get_default(call_default_factory=True))
            for n, f in params.model_fields.items()
        ]
    raise TypeError(f"{params.__name__}: an experiment's params are a dataclass or a pydantic model")


def read(field: Field, text: str) -> Any:
    """Parse `text` from the command line or a prompt as `field`'s type."""
    adapter = TypeAdapter(field.hint)
    try:
        return adapter.validate_python(json.loads(text))
    except (json.JSONDecodeError, ValueError):
        pass
    origin = typing.get_origin(field.hint)
    if origin in (tuple, list, set, frozenset, Sequence) and "," in text:
        return adapter.validate_python([p.strip() for p in text.split(",") if p.strip()])
    if origin in (tuple, list, set, frozenset, Sequence):
        return adapter.validate_python([text] if text else [])
    return adapter.validate_python(text)


def gather(params: type, given: Sequence[str], ask: Callable[[str], str] | None = None) -> dict[str, Any]:
    """Collect values for `params` from `--param name=value` arguments, as JSON to send with the script.

    Prompt through `ask` (e.g. `input`) for each required field not given. Without `ask`, raise instead.
    """
    known = {f.name: f for f in fields(params)}
    values: dict[str, Any] = {}
    for g in given:
        name, sep, text = g.partition("=")
        if not sep:
            raise ValueError(f"--param {g!r}: give it as name=value")
        if name not in known:
            raise ValueError(f"--param {name}: {params.__name__} has {', '.join(known)}")
        values[name] = read(known[name], text)
    for f in known.values():
        if f.name in values or not f.required:
            continue
        if ask is None:
            raise ValueError(f"{params.__name__} needs {f.describe()}: give --param {f.name}=...")
        while True:
            text = ask(f"{f.describe()}: ")
            try:
                values[f.name] = read(f, text)
                break
            except ValueError as e:
                print(f"  not a {f.describe()}: {e}")
    return TypeAdapter(params).dump_python(TypeAdapter(params).validate_python(values), mode="json")


def load[P](params: type[P], stored: Mapping[str, Any]) -> P:
    """Validate the JSON params a run was submitted with into an instance of `params`."""
    return TypeAdapter(params).validate_python(dict(stored))
