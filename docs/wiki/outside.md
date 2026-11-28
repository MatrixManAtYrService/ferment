# Outside the stack

A stack rarely stands alone. Its services fetch from public APIs, download
files, and call services that aren't part of the stack. During a run
**nothing reaches the real thing**: what a stage sees beyond its stack is
declared as one argument, an `Outside`, and it counts toward the stage's
fingerprint.

```python
from ferment.flow import Answers, Outside
from ferment.lab.fermenter import Recording

@stage("answers-{corpus}")
def answer(start: Warm, corpus: str, outside: Outside) -> Answered: ...

answer(warm, "cases-v3", Outside(answers=Answers(Recording("vendor-api-2026-11"))))
```

An `Outside` holds two kinds of stand-in.

## Answers: a recording, failing closed

The workload's outbound HTTP goes through ferment's egress cache
(`ferment.egress`), which stands where the services expect their outbound
proxy. During a run it serves **only** what's recorded:

- A read it has an answer for is served from the recording, and counted.
- A read it hasn't is a **miss**. It fails (HTTP 511) and is listed, with its
  body, so you can see what the run wanted.
- A write is never sent. It gets a 200 with no body and is counted, so the
  run shows what it tried to change. The exception is POSTs under a
  configured prefix (`read_posts`), which are queries that carry their
  arguments in the body: those are cached and served like reads.

A stage that declares no `Outside` gets `NOTHING`, an empty recording. Its
outbound reads fail closed instead of being served whatever an earlier stage
left in place.

A recording is filled through an attached client that can reach the real
service (a precache step run before the experiment), by hand, or from
preimages. Its **manifest** (a hash over what a run was served) pins it: a
run served other answers says so in its report.

`Answers(...).attempt(f)` marks the start of an attempt.
`attempt.misses()` and `attempt.served()` report what happened after it,
which is how a stage retries once its misses have been filled.

For a rewrite, a recording gives both arms identical answers from the
outside world. That matters when the reference calls a public lookup
service whose answers drift from week to week.

## Preimages: answers made from data

A preimage answers one kind of outbound call from data instead of from a
recording: from the tables a run left behind, or from the reference data.
Any answer that makes the service do the same thing will do. It doesn't
have to be the bytes the real service returned.

```python
from ferment.lab.preimage import Preimage, Units

class PriceLookup(Units):
    """Answer the catalogue's batch price lookups from the reference data, item by item."""
    name, method, path = "prices", "POST", "catalogue/v2/prices"
    items, by = "json", ()

    def prepare(self, source, **params): self.prices = read_prices(source)
    def units(self): return [({}, item, [price]) for item, price in self.prices.items()]
```

- A `Preimage` answers single calls: `answer(call) -> Answer | None`.
  `None` leaves the call to the recording.
- A `Units` preimage answers calls about many items at once. It gives each
  item's own part of the answer, and the egress cache composes whatever
  batch is asked for, however the service happens to batch its items.
- `Answers(recording, preimages=[...])` publishes them before the stage runs.
  **Publishing replaces** a composed read's earlier units, so units from an
  earlier world aren't served on. Pass `replace=False` to `publish` to add
  to them instead.
- Name the recording after the code that computes its answers. A reused
  name keeps serving another world's answers.

## Fakes: stand-ins with behaviour

A fake is a service you run in place of a real one, with behaviour you
choose: a job that fails twice and then succeeds, or an expansion service
that returns a fixed set of expansions for each input.

```python
@dataclasses.dataclass(frozen=True)
class FixedExpander:
    """Answer every one-step expansion from a table, so a search's tree is the same on any machine."""
    table: str = "expansions-t20"

    def apply(self, f: Fermenter) -> None:
        f.http.post("/fakes/expander/load", {"table": self.table})

Outside(fakes=(FixedExpander(),))
```

Anything with `apply(fermenter)` is a `Fake`. Its fingerprint is
`__fingerprint__()` if it has one, else its repr, and a frozen dataclass's
repr is stable.

This is how something non-deterministic becomes comparable. A tree search
bounded by wall-clock time can't be compared between a fast and a slow
implementation. The same search over a fixed expander, bounded by number of
expansions instead of by time, can: its tree is decided by the expansions
and the search's own logic, and that logic is what the rewrite has to match.

Flow applies the `Outside` before the stage's steps, and again after every
`flow.restore` or `flow.restart_at` inside them, because a fake may restart
empty. Steering a fake while the steps run (making the next call fail, say)
stays in the steps: that's behaviour, not declaration.
