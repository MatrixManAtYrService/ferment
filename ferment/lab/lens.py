"""Read a workload through a lens, and compare two readings with one generic diff.

    @dataclasses.dataclass(frozen=True, order=True)
    class ActionKey:
        billing_entity_uuid: str
        kind: str
        fee_code: str

    @dataclasses.dataclass(frozen=True)
    class ActionTotals:
        n: int
        units: int
        amount: Decimal

    class Actions(Lens[ActionKey, ActionTotals]):
        name = "actions"
        def read(self) -> Iterator[Entry[ActionKey, ActionTotals]]: ...

    a = observe(Actions(cycle))   # on one run
    b = observe(Actions(cycle))   # on another
    diff(Actions, a.entries(), b.entries())

A lens decides what "the same" means for one kind of result. It yields
entries, each a key and a value:

- The key identifies the entry in every run that produces it. Build it from
  what the run was given (a billing entity, a fee code, a date), never from
  what the run generated (a row's uuid, an auto-increment id).
- The value holds only the fields that count. A lens leaves uuids and
  timestamps out of its value type, so two runs that differ only there
  produce equal entries.

`observe` reads a lens, sorts its entries by key, and reduces them to a
content hash. Two observations with the same hash saw the same results, so
comparing two runs costs nothing until a hash differs. `diff` then walks the
two sorted readings once and yields what each side has that the other lacks,
and what changed.

A lens reads the fermenter it runs on unless told otherwise. A lens that
reads only through `ferment.lenses.sql` can read prod too: it sets `portable = True`,
and whoever reads it picks the source:

    with reading_from(prod):   # any Source: something with .rows(database, sql)
        entries = list(JobRuns(cycle).read())
"""

from __future__ import annotations

import abc
import contextlib
import contextvars
import dataclasses
import hashlib
import json
import typing
from collections.abc import Generator, Iterable, Iterator
from typing import Any, ClassVar, Literal, Protocol, Self

from pydantic import TypeAdapter


class Ordered(Protocol):
    """Describe a key: comparable with its own kind, so entries have one order in every run."""

    def __lt__(self, other: Self, /) -> bool: ...


@dataclasses.dataclass(frozen=True)
class Entry[K: Ordered, V]:
    """Pair one result's key with the fields that count."""

    key: K
    value: V


class Lens[K: Ordered, V](abc.ABC):
    """Read one kind of result from the workload as it is now.

    Subclass with the key and value types, give it a `name`, and implement `read`. Make the subclass a
    frozen dataclass when it takes arguments (a cycle, the processing groups): they then count in the
    fingerprint of whatever observes through it.
    """

    name: ClassVar[str]
    # True when the lens reads only through ferment.lenses.sql, so it reads whatever source is current (prod too).
    # False (the default) when it also reads the fermenter's own APIs (Airflow, fake services, the clock).
    portable: ClassVar[bool] = False

    @abc.abstractmethod
    def read(self) -> Iterable[Entry[K, V]]:
        """Yield every entry, in any order. `observe` sorts them and rejects two with the same key."""

    @classmethod
    def types(cls) -> tuple[Any, Any]:
        """Return the key and value types this lens was declared with."""
        for base in getattr(cls, "__orig_bases__", ()):
            if typing.get_origin(base) is Lens:
                key, value = typing.get_args(base)
                return key, value
        raise TypeError(f"{cls.__name__} must subclass Lens[Key, Value] with both types given")

    @classmethod
    def codec(cls) -> Codec[K, V]:
        """Build the codec that writes this lens's entries as canonical lines and reads them back."""
        key, value = cls.types()
        return Codec(TypeAdapter(key), TypeAdapter(value))

    def __fingerprint__(self) -> str:
        """Identify this lens for a stage's fingerprint: its class, its code, and its arguments."""
        from ferment.flow.stage import digest  # Import late: flow imports lab.

        fields = dict(vars(self)) if dataclasses.is_dataclass(self) else {}
        args = json.dumps(TypeAdapter(Any).dump_python(fields, mode="json"), sort_keys=True, default=str)
        return f"{type(self).__qualname__}#{digest(type(self))}|{args}"


@dataclasses.dataclass(frozen=True)
class Codec[K: Ordered, V]:
    """Write entries as canonical JSON lines, and read them back as typed entries.

    One entry is one line, `[key, value]`, with sorted object keys and no spaces. Decimals and dates
    are written as text, so a value survives the trip exactly.
    """

    key: TypeAdapter[K]
    value: TypeAdapter[V]

    def line(self, entry: Entry[K, V]) -> bytes:
        both = [self.key.dump_python(entry.key, mode="json"), self.value.dump_python(entry.value, mode="json")]
        return json.dumps(both, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"

    def entry(self, line: bytes) -> Entry[K, V]:
        key, value = json.loads(line)
        return Entry(self.key.validate_python(key), self.value.validate_python(value))


class DuplicateKey(ValueError):
    """Raised when a lens yields two entries with the same key: the key doesn't identify a result."""


class Source(Protocol):
    """Describe where a lens's SQL goes: anything with `rows(database, sql)`.

    The consumer supplies them (prod through someone attached, say).
    """

    def rows(self, database: str, sql: str) -> list[dict[str, Any]]: ...


_source: contextvars.ContextVar[Source | None] = contextvars.ContextVar("lens_source", default=None)


def current_source() -> Source | None:
    """Return the source lenses read now, or None for the fermenter this runs on."""
    return _source.get()


class NotPortable(TypeError):
    """Raised when a lens that reads the fermenter's own APIs is read from another source."""


@contextlib.contextmanager
def reading_from(source: Source | None) -> Generator[None]:
    """Make lenses read `source` (None: the fermenter) inside the block."""
    token = _source.set(source)
    try:
        yield
    finally:
        _source.reset(token)


def read_from[K: Ordered, V](lens: Lens[K, V], source: Source | None) -> list[Entry[K, V]]:
    """Read `lens` from `source` (None: the fermenter). Raise NotPortable if it can only read a fermenter."""
    if source is not None and not lens.portable:
        raise NotPortable(f"lens {lens.name} reads the fermenter's own APIs, so it can't read {source!r}")
    with reading_from(source):
        return list(lens.read())


@dataclasses.dataclass(frozen=True)
class Reading:
    """Hold what one lens saw: its entries as canonical lines in key order, and their hash."""

    lens: str
    sha256: str
    count: int
    lines: tuple[bytes, ...]

    def entries[K: Ordered, V](self, lens: type[Lens[K, V]]) -> Iterator[Entry[K, V]]:
        """Decode the lines as `lens`'s entries, in key order."""
        codec = lens.codec()
        return (codec.entry(line) for line in self.lines)

    @property
    def content(self) -> bytes:
        """Return the reading as one blob, the bytes its hash covers."""
        return b"".join(self.lines)

    @classmethod
    def of(cls, lens: str, content: bytes) -> Reading:
        """Rebuild a reading from its blob."""
        lines = tuple(content.splitlines(keepends=True))
        return cls(lens, hashlib.sha256(content).hexdigest(), len(lines), lines)


def observe[K: Ordered, V](lens: Lens[K, V]) -> Reading:
    """Read `lens`, sort its entries by key, and hash them.

    Raise DuplicateKey when two entries share a key.
    """
    entries = sorted(lens.read(), key=lambda e: e.key)
    for a, b in zip(entries, entries[1:], strict=False):
        if not a.key < b.key:
            raise DuplicateKey(f"lens {lens.name}: two entries with key {a.key!r}")
    codec = type(lens).codec()
    lines = tuple(codec.line(e) for e in entries)
    return Reading(lens.name, hashlib.sha256(b"".join(lines)).hexdigest(), len(lines), lines)


Side = Literal["a", "b"]  # Which of the two readings `diff` walked: the first or the second.


@dataclasses.dataclass(frozen=True)
class OnlyIn[K: Ordered, V]:
    """Report an entry that one side has and the other lacks."""

    side: Side
    key: K
    value: V


@dataclasses.dataclass(frozen=True)
class Changed[K: Ordered, V]:
    """Report an entry both sides have, with different values."""

    key: K
    a: V
    b: V

    def fields(self) -> dict[str, tuple[Any, Any]]:
        """Name the value's fields that differ, each with its (a, b) pair."""
        a, b = _fields(self.a), _fields(self.b)
        return {f: (a.get(f), b.get(f)) for f in sorted(a.keys() | b.keys()) if a.get(f) != b.get(f)}


type Delta[K: Ordered, V] = OnlyIn[K, V] | Changed[K, V]


def diff[K: Ordered, V](
    lens: type[Lens[K, V]], a: Iterable[Entry[K, V]], b: Iterable[Entry[K, V]]
) -> Iterator[Delta[K, V]]:
    """Walk two readings, each sorted by key, and yield where they differ, in key order.

    `lens` only fixes the types: the type checker rejects readings of two different lenses.
    """
    xs, ys = iter(a), iter(b)
    x, y = next(xs, None), next(ys, None)
    while x is not None or y is not None:
        if y is None or (x is not None and x.key < y.key):
            assert x is not None
            yield OnlyIn("a", x.key, x.value)
            x = next(xs, None)
        elif x is None or y.key < x.key:
            yield OnlyIn("b", y.key, y.value)
            y = next(ys, None)
        else:
            if x.value != y.value:
                yield Changed(x.key, x.value, y.value)
            x, y = next(xs, None), next(ys, None)


def as_json(delta: Delta[Any, Any], names: tuple[str, str] = ("a", "b")) -> dict[str, Any]:
    """Write one delta for a report: its key, and either the side that has it or the fields that changed.

    `names` names the two readings `diff` walked, in order: the arms they came from, say.
    """
    key = _fields(delta.key)
    side = dict(zip(("a", "b"), names, strict=True))
    if isinstance(delta, OnlyIn):
        return {"key": key, "only_in": side[delta.side], "value": _fields(delta.value)}
    return {"key": key, "changed": {f: {names[0]: x, names[1]: y} for f, (x, y) in delta.fields().items()}}


def _fields(v: Any) -> dict[str, Any]:
    """Return a key's or value's fields as JSON, or {"value": v} for a plain one."""
    dumped = TypeAdapter(type(v)).dump_python(v, mode="json")
    return dumped if isinstance(dumped, dict) else {"value": dumped}
