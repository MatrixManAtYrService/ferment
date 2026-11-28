"""Read a lens's entries with one SELECT, from the current source (ferment.lab.lens.reading_from).

The source is the fermenter's MySQL unless the reader picked another (prod, through someone attached).
A lens that reads only through here can set `portable = True`.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from typing import Any

from pydantic import TypeAdapter
from pymysql.converters import escape_item

from ferment.lab.fermenter import fermenter
from ferment.lab.lens import Entry, Ordered, current_source

_PLACEHOLDER = re.compile(r"%\((\w+)\)s")


def render(sql: str, params: Mapping[str, Any]) -> str:
    """`sql` with each `%(name)s` replaced by `params[name]` as a MySQL literal (a sequence: a parenthesized list)."""

    def literal(m: re.Match[str]) -> str:
        value = params[m.group(1)]
        if isinstance(value, (list, tuple, set, frozenset)):
            return "(" + ", ".join(escape_item(v, "utf8mb4") for v in value) + ")"
        return escape_item(value, "utf8mb4")

    return _PLACEHOLDER.sub(literal, sql)


def rows(database: str, sql: str, **params: Any) -> list[dict[str, Any]]:
    """Run `sql` against `database` on the current source and return its rows. `%(name)s` placeholders take `params`."""
    statement = render(sql, params)
    source = current_source()
    if source is None:
        return fermenter.sql(statement, str(database))
    return source.rows(str(database), statement)


def select[K: Ordered, V](
    key: type[K], value: type[V], database: str, sql: str, **params: Any
) -> Iterator[Entry[K, V]]:
    """Run `sql` and split each row into a key and a value by the fields of `key` and `value`.

    The SELECT must name every field of both types as a column. `%(name)s` placeholders take `params`.
    """
    keys, values = TypeAdapter(key), TypeAdapter(value)
    for row in rows(database, sql, **params):
        yield Entry(keys.validate_python(row), values.validate_python(row))
