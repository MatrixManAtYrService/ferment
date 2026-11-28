"""Write a lens's entries as one Arrow table: the key's fields, then the value's, one row per entry.

    schema(JobRuns)                    # pa.Schema, from JobRuns' key and value types
    table(JobRuns, entries)            # pa.Table, ready for Parquet or DuckDB

One lens makes one table. Its columns are the key's fields followed by the
value's fields; a key field and a value field may not share a name. The
schema comes from the types alone, so Parquet on disk, DuckDB in Python and
DuckDB-Wasm in the browser all see the same columns.

Values stay exact, as the lens's JSON-lines codec keeps them:
- A Decimal field declares its digits and places with pydantic,
  `Annotated[Decimal, Field(max_digits=18, decimal_places=2)]`, and becomes
  decimal128. A Decimal without them is an error here, never a float.
- A date is date32; a datetime is timestamp[us] in UTC, without a zone (as
  job-execution writes them): an aware one is converted to UTC. A zone in
  the column would make DuckDB need pytz to hand rows back to Python.
- A StrEnum is its string; X | None is a nullable X.

pyarrow is imported when used: only the machines that write tables need it
(`uv sync --group track`).
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import enum
import types
import typing
from collections.abc import Iterable
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from ferment.lab.lens import Entry, Lens

if TYPE_CHECKING:
    import pyarrow as pa


class SchemaError(TypeError):
    """Raised when a lens's types can't be written as one table exactly."""


@dataclasses.dataclass(frozen=True)
class Column:
    """One column: its name, where it comes from (key or value), and its Arrow type."""

    name: str
    part: typing.Literal["key", "value"]
    arrow: Any  # pa.DataType
    nullable: bool


def columns(lens: type[Lens[Any, Any]]) -> list[Column]:
    """Return `lens`'s columns: its key's fields, then its value's. Raise SchemaError on a clash or an inexact type."""
    key, value = lens.types()
    out: list[Column] = []
    for part, cls in (("key", key), ("value", value)):
        if not dataclasses.is_dataclass(cls):
            raise SchemaError(
                f"{lens.__name__}'s {part} type {cls!r} isn't a dataclass: it has no fields to be columns"
            )
        hints = typing.get_type_hints(cls, include_extras=True)
        for f in dataclasses.fields(cls):
            arrow, nullable = _arrow(hints[f.name], f"{lens.__name__}.{part}.{f.name}")
            out.append(Column(f.name, part, arrow, nullable))  # type: ignore[arg-type]
    seen: set[str] = set()
    for c in out:
        if c.name in seen:
            raise SchemaError(f"{lens.__name__}: key and value both have a field {c.name!r}; one table can't hold both")
        seen.add(c.name)
    return out


def schema(lens: type[Lens[Any, Any]]) -> pa.Schema:
    """Return the Arrow schema of `lens`'s table."""
    import pyarrow as pa

    return pa.schema([pa.field(c.name, c.arrow, nullable=c.nullable) for c in columns(lens)])


def table(lens: type[Lens[Any, Any]], entries: Iterable[Entry[Any, Any]]) -> pa.Table:
    """Return `entries` as `lens`'s table, one row per entry, in the order given."""
    import pyarrow as pa

    cols = columns(lens)
    data: dict[str, list[Any]] = {c.name: [] for c in cols}
    for e in entries:
        for c in cols:
            data[c.name].append(_cell(getattr(e.key if c.part == "key" else e.value, c.name)))
    return pa.table({c.name: pa.array(data[c.name], type=c.arrow) for c in cols}, schema=schema(lens))


def _cell(v: Any) -> Any:
    if isinstance(v, enum.Enum):
        return v.value
    if isinstance(v, dt.datetime) and v.tzinfo is not None:
        return v.astimezone(dt.UTC).replace(tzinfo=None)
    return v


def _arrow(hint: Any, where: str, meta: tuple[Any, ...] = ()) -> tuple[Any, bool]:
    """Map one field's type hint to (Arrow type, nullable)."""
    import pyarrow as pa

    if typing.get_origin(hint) is typing.Annotated:
        hint, *rest = typing.get_args(hint)
        meta = (*meta, *rest)
    origin = typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):
        args = [a for a in typing.get_args(hint) if a is not type(None)]
        if len(args) != 1:
            raise SchemaError(f"{where}: a union of {args} has no one column type")
        arrow, _ = _arrow(args[0], where, meta)
        return arrow, True
    if hint is bool:
        return pa.bool_(), False
    if hint is int:
        return pa.int64(), False
    if hint is float:
        return pa.float64(), False
    if hint is str:
        return pa.string(), False
    if hint is dt.datetime:
        return pa.timestamp("us"), False
    if hint is dt.date:
        return pa.date32(), False
    if isinstance(hint, type) and issubclass(hint, enum.Enum):
        if not all(isinstance(m.value, str) for m in hint):
            raise SchemaError(f"{where}: {hint.__name__} isn't a string enum")
        return pa.string(), False
    if hint is Decimal:
        digits = places = None
        for m in meta:
            for c in getattr(m, "metadata", [m]):  # pydantic's Field(...) keeps its constraints in .metadata
                digits = getattr(c, "max_digits", digits)
                places = getattr(c, "decimal_places", places)
        if digits is None or places is None:
            raise SchemaError(
                f"{where}: a Decimal needs Field(max_digits=..., decimal_places=...) to be stored exactly"
            )
        return pa.decimal128(digits, places), False
    raise SchemaError(f"{where}: no column type for {hint!r}")
