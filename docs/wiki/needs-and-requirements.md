# Needs and requirements

A fermenter often can't reach things the experiment needs: a private git
host, a package mirror behind a VPN, a data source that wants someone's
sign-in. A client attached to the fermenter can. ferment's answer is that
work which needs such a thing **waits** for someone attached who serves it,
and says what it's waiting for, rather than failing.

## Needs

A `Need` is a capability, in the same terms attached sessions advertise:

| Capability | Served by |
|---|---|
| `fetch:<git host>` | a client that fetches code from that host for the fermenter |
| `relay:<host>:<port>` | a client the fermenter reaches that host:port through |
| `data:<source>` | a client that gets data from that source for the fermenter |

Your project declares its own needs, saying what each one asks of a person:

```python
from ferment.needs import Need

UPSTREAM_GIT = Need("fetch:git.example.org", "UPSTREAM_GIT", serves="the reference's source",
                    runs="an attached client that can clone from git.example.org", for_builds=True)
WEIGHTS = Need("data:model-files", "WEIGHTS", serves="model weights too big for git",
               runs="the weights server on the machine that holds them",
               person="a sign-in to the file store, on that machine")
```

- A `Need` *is* its capability string, so it compares equal to what sessions
  advertise.
- `for_builds=True` means only building uses it. Once every build an
  experiment names is already on the fermenter, the need is met with nobody
  attached, and a re-run on unchanged commits needs no one at all.

Steps declare the needs they use (`@step(UPSTREAM_GIT)`, see
[steps.md](steps.md)). A plain `@experiment(needs=[...])` declares its own,
and preflight refuses an experiment that calls a step whose needs it didn't
declare.

## Requirements

A structured experiment doesn't declare its needs by hand. Each part says
what it requires, and the experiment's requirements are the union of its
parts', collected from the fields of its flows (`ferment.requires.of`).

| Requirement | Met when | Unmet means |
|---|---|---|
| `Attached(need)` | someone attached serves it (or, for a build need, every build is here) | wait |
| `Blob(ref, what)` | the blob is here, or reachable through the hub | wait |
| `Runtime(name, built, missing)` | the fermenter knows how to run it | **needs a change** |

Your stack spec's `requires()` returns these. So does anything else that's a
flow field and has a `requires()`, such as a data reference:

```python
@dataclasses.dataclass(frozen=True)
class RefData:
    ref: Ref
    def requires(self): return frozenset({Blob(self.ref, "the reference collections")})
```

Before the first minute of compute, `check` evaluates every requirement once
and sorts the unmet ones into two kinds:

- **waits**: attaching the right machine fixes it. The run's state is
  `waiting`, it says on what, and it carries on by itself once that's met.
- **needs a change**: no amount of waiting will fix it. The run fails at
  once, and its error starts with "needs a change:".

Add your own kinds by subclassing `Requirement` (`check(world) -> Met`,
`describe()`). A package index that must or mustn't be used, or a GPU the
arm needs, both fit there.

## Architecture, and where requirements are checked

The home fermenter checks every arm's requirements, including those of arms
placed elsewhere. So a requirement that depends on the machine an arm runs
on (its architecture, a GPU) can't be judged by the home fermenter yet.
Until it can, check such a thing where the arm starts. Have the reference
stack's `deploy()` (or its first stage) read the fermenter's architecture
and raise `ferment.lab.outcome.NeedsChange` with "place `reference` on an
x86_64 fermenter". The run then fails at once, saying so, instead of a build
failing twenty minutes in.
