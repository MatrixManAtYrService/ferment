# Lenses

A lens reads the workload as entries, each a `(key, value)` pair. `observe`
sorts the entries by key, refuses two with the same key, serializes them one
per line, and hashes the result. The hash is what a trail keeps. The reading
itself goes into the blob store, so a refuted prediction can list exactly
what differed.

```python
import dataclasses
from collections.abc import Iterable, Sequence
from decimal import Decimal
from ferment.lab.fermenter import fermenter
from ferment.lab.lens import Entry, Lens

@dataclasses.dataclass(frozen=True, order=True)
class Case:
    endpoint: str
    case: str                           # the corpus case's id: the same in every run

@dataclasses.dataclass(frozen=True)
class Answer:
    top: tuple[str, ...]                # the first k results, as canonical identifiers
    scores: tuple[Decimal, ...]         # rounded to the tolerance (see below)
    error: str | None = None            # the error's kind, not its message

type AnswerEntries = Sequence[Entry[Case, Answer]]

@dataclasses.dataclass(frozen=True)
class Answers(Lens[Case, Answer]):
    """Send every case of `corpus` through the gateway and keep what's comparable of each answer."""

    name = "answers"
    corpus: str

    def read(self) -> Iterable[Entry[Case, Answer]]:
        for case in load_corpus(self.corpus):
            got = fermenter.http.post(f"/gateway{case.endpoint}", case.body)
            yield Entry(Case(case.endpoint, case.id), comparable(got))
```

- **The key identifies a result in every run that produces it**, so build it
  from what the run was given: a case id, an endpoint, an input. Never from
  an id the service generated. Keys must be orderable
  (`@dataclass(frozen=True, order=True)`). A duplicate key means the key is
  too coarse.
- **The value holds only the fields that count.** Leave out request ids,
  timestamps, timings and hostnames. Don't read them and then ignore them,
  because a lens that never reads them can't be fooled by them.
- **`name` is a ClassVar**, and it's what reports and predictions call the
  lens. Its other fields are dataclass fields, so `Answers("cases-v3")` and
  `Answers("cases-v4")` are different instances of the same lens.
- **Typing entries as `type XEntries = Sequence[Entry[K, V]]`** lets a check
  be typed by its lens, so ty rejects a check written for another one.

## What "the same" means

`Same` compares hashes, so it's exact over whatever the lens keeps. Decide
equivalence in the lens:

| Difference | Put in the lens |
|---|---|
| Two libraries spell one structure differently | Canonicalize identifiers, and key on the canonical form |
| Float noise below the tolerance (a converted model's logits, say) | Round to the tolerance: `Decimal(x).quantize(Decimal("1e-4"))` |
| Equal scores in a different order | Sort ties by a canonical key before taking the top k |
| A cut-off that lands one item later | Compare the items above the cut, plus how many there were |
| An error message's wording | Keep the error's kind, not its text |
| A field that is allowed to differ | Leave it out |

Rounding has edges. Two values on either side of a rounding boundary differ
by less than the tolerance and still round apart. When a refuted `Same` shows
a delta of exactly one unit in the last place, that's what happened.
Compare ranks or sets for that field instead, or widen the tolerance, and
add a negative arm aimed at it ([predictions.md](predictions.md#a-negative-arm)).

Several lenses are better than one. With `Answers` (top k), `Ranks` (full
order) and `Errors` (which cases fail, and how) as separate lenses, a refuted
prediction says which aspect differs, and each can carry its own prediction:
a rewrite may be predicted to match the answers exactly while only `Errors`
is expected to differ.

## A lens reads, and changes nothing

A milestone reads its lenses in order, and later milestones expect the
workload to be where the stage left it. A lens that sends requests to a
service that caches answers changes what the next milestone sees. Either:

- read only things that answering doesn't change (a stateless endpoint, or a
  cache the next stage clears anyway); or
- send the requests in a **stage** that keeps the responses (on the workload,
  or as a blob via `ferment.lab.store.keep`), and have the lens read those.

The second form also gives you the raw responses to look at when a
prediction is refuted.

## SQL lenses, and reading from elsewhere

`ferment.lenses.sql` reads entries with one SELECT:

```python
from ferment.lenses import sql

@dataclasses.dataclass(frozen=True)
class Collections(Lens[Coll, Count]):
    name = "collections"
    portable = True          # reads only through sql: any source will do

    def read(self):
        return sql.select(Coll, Count, "refdata",
                          "SELECT name, COUNT(*) AS rows FROM docs GROUP BY name")
```

By default the SQL goes to the workload's MySQL. `reading_from(source)` points
portable lenses at another source (anything with `rows(database, sql)`), so
the same lens can read a production copy or another fermenter. A lens that
also reads the fermenter's own APIs (as `Answers` does) is not portable, and
reading it from another source raises `NotPortable`.

## Lenses ferment has

`ferment.lenses.airflow`: `PoolPeak(pool)` (how many task instances held a
pool at once, and how many wanted it) and `TaskStates(dag)` (how each task
of a DAG's newest run ended), with checks beside them
(`pool_limit_enforced(slots)`, `pool_oversubscribed(slots)`).

## Tables

`ferment.lab.tables` turns a lens's entries into an Arrow table, the key's
fields followed by the value's, so a page can query a reading with
DuckDB-Wasm ([pages.md](pages.md)).
