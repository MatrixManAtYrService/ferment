# Stacks

A stack is the code one arm runs: each service, at an exact commit. It has
two layers:

- **`ferment.lab.stack.Stack`** is what the fermenter builds: a validated
  template (`ferment.template.Template`) whose every repo is pinned to a commit
  or to `LATEST`.
- **A `StackSpec`** (`ferment.flow.stack`) is your project's own description
  of a stack. It names its parts, says what they require, builds the `Stack`,
  and deploys it. A flow's `stack` field holds one.

## The pinned stack

```python
from ferment.lab.stack import LATEST, Build, Stack, pinned, pinned_input

REFERENCE = Stack(name="reference", services={
    "gateway": pinned("git@example.com:org/core.git", "3721bc97758765f9417635506b2f38bf8c0f3473"),
    "ranker": pinned("git@example.com:org/ranker.git", "9f2c...", inputs={
        "weights": pinned_input("git@example.com:org/model-files.git", "77aa..."),
    }),
})

CANDIDATE = Stack(name="candidate", services={
    "candidate": pinned("git@example.com:me/rewrite.git", LATEST, branch="main",
                        build=Build(command="nix build .#server", artifact="result/bin/server")),
})
```

- `commit` is a full sha. `LATEST` means the branch's newest commit, resolved
  once when the experiment starts, so the report says which commit it was.
- `inputs` are other repos the build uses. They're checked out beside it, and
  the build finds each at `$FERMENT_INPUT_<NAME>`. git is told to fetch those
  repos from there, so a flake input or a uv source resolves to the pinned
  checkout.
- `prepare` is a list of shell commands run in the checkout before the build.
  They change this run without changing the repo.
- `build` says how to build the service. Without it, the service's recipe
  does.

Builds run on the control VM, on real time, with `SOURCE_DATE_EPOCH` set to
the commit's time. They're cached per (source, commit, command), so a second
arm on the same commits builds nothing.

## Recipes

A recipe gives a service its default build, and how your project runs it:

```python
from ferment.template import RECIPES, Build, Recipe

RECIPES["ranker"] = Recipe(
    build=Build(command="nix build .#ranker-env", artifact="result"),
    inputs=["weights"],             # a stack without these is rejected
    run={"command": "{artifact}/bin/serve --port {ports.http}", "ports": {"http": 9100}},
)
```

`run` is opaque to ferment. Your project's apply step reads it and turns it
into a process under the workload's process-compose.

If you need fields ferment doesn't have (which databases to load, say),
subclass `Template` or `Stack` and add them. A stage that's marked as
counting only a stack's data counts the `data` field of such a subclass
([stages.md](stages.md)).

## The spec: your project's stack

```python
import dataclasses
from ferment.flow.stack import Repo
from ferment.lab.stack import Stack
from ferment.requires import Attached, Requirement

class Core(Repo):
    name = "gateway"
    url = "git@example.com:org/core.git"

class Rewrite(Repo):
    name = "candidate"
    url = "git@example.com:me/rewrite.git"

@dataclasses.dataclass(frozen=True)
class ReferenceStack:
    core: Core
    modules: tuple[str, ...] = ("ranker", "expander")  # which services to stand up

    def requires(self) -> frozenset[Requirement]:
        return frozenset({Attached(GIT)})          # someone attached who can fetch the repos

    def build(self) -> Stack:
        return Stack(name="reference", services={"gateway": self.core.service(), ...})

    def deploy(self, stack: Stack, requirements: frozenset[Requirement]) -> None:
        control.apply(stack)                       # your project's own control step
```

- A `Repo` subclass names one repo. An instance pins it with
  `Core(commit=sha)` or `Core(branch="main")`, and `Core.parse(text)` reads
  either from a `--param`. Its repr is stable, so it fingerprints well.
- `build()` must not touch the fermenter. It's called while checking the
  experiment, before anything runs.
- `deploy()` is called once per arm, with `build()`'s stack after every
  `LATEST` has become a commit, and with the flow's requirements (so a deploy
  can, for instance, skip a relay nobody needs).

A reference and a candidate are usually two spec types. The flow's `stack`
field is typed as their union, or as a common base class.

## What counts toward an arm's identity

An arm's fingerprint covers its flow's code, every field of the flow, and
the resolved stack's commits. It doesn't cover the fermenter or the time. So:

- Moving a pin makes the arm new. Rebuilding the same commits doesn't.
- A change to `prepare` or `build` changes the stack, so it makes the arm new
  too.
