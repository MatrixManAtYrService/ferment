"""Templates: the code a fermenter builds and runs, in one validated file.

Validated up front (pydantic models; `schema()` exports JSON Schema for
editors), so a typo fails in a second, not twenty minutes into a build.
Unknown keys are errors.

    {
      "version": 1,
      "name": "orders-dev",
      "services": {
        "orders": {"repo": "git@example.com:acme/orders.git", "ref": "main"}
      }
    }

A service without its own `build` takes its recipe's: a consumer registers
recipes by service name (`RECIPES["orders"] = Recipe(build=Build(...))`).
How a built service then runs under the fake clock is the consumer's (a
recipe's `run` is kept opaque here). A consumer that loads data too
subclasses `Template` and adds its own field for it.
"""

from __future__ import annotations

import json
import re
import shlex
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, model_validator


class Build(BaseModel):
    model_config = ConfigDict(extra="forbid")

    command: str = Field(description="Shell command, run in the checkout.")
    artifact: str | None = Field(
        default=None, description="Glob (relative to the checkout) that must match exactly one file: the result."
    )


class Recipe(BaseModel):
    """How to build a known service, and (opaque here) how the consumer runs it."""

    build: Build
    run: Any = None  # the consumer's: how the built artifact runs as a workload process; None: it doesn't
    inputs: list[str] = []  # other sources the build needs (template: services.<name>.inputs)
    # Commands run in the checkout before every build of it, ahead of the
    # template's own `prepare`: changes the harness needs in the code under
    # test (a codemod, say), never switches added to that code.
    prepare: list[str] = []


# Recipes by service name, registered by the consumer at import.
RECIPES: dict[str, Recipe] = {}


ServiceName = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]*$")]


class Source(BaseModel):
    model_config = ConfigDict(extra="forbid")

    repo: str = Field(description="Where the code lives (git URL or local path). Fetched by the client, not the VM.")
    ref: str | None = Field(
        default=None,
        description="Branch or tag; resolved to a commit when the template is applied. Give this or `commit`.",
    )
    commit: str | None = Field(
        default=None, pattern=r"^[0-9a-f]{40}$", description="Exact commit (full sha). Give this or `ref`."
    )

    @model_validator(mode="after")
    def _one_version(self) -> Source:
        if (self.ref is None) == (self.commit is None):
            raise ValueError("give exactly one of `ref` (branch/tag) or `commit` (full sha)")
        return self


class Service(Source):
    inputs: dict[ServiceName, Source] = Field(
        default={},
        description=(
            "Other code the build uses (e.g. a library the service's flake takes as an input), checked out "
            "beside it; the build finds each at $FERMENT_INPUT_<NAME>, and git (so uv, pip, ...) fetches its repo "
            "from there. Its recipe says which it needs."
        ),
    )
    prepare: list[str] = Field(
        default=[],
        description=(
            "Shell commands run in the checkout before the build, to change this run without changing the repo, "
            "e.g. `uv add --group airflow3 'sqlalchemy==2.0.51'` to pin a dependency. Part of what makes two "
            "builds the same."
        ),
    )
    build: Build | None = Field(
        default=None, description="How to build it. Defaults to the recipe for this service name."
    )
    run: bool = Field(
        default=True,
        description="After a successful build, run it on the fermenter (needs a recipe that says how).",
    )


class Template(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    schema_ref: str | None = Field(
        default=None, alias="$schema", description="Path or URL of this schema (for editors)."
    )
    version: Literal[1] = Field(description="Template format version.")
    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9._-]{0,63}$", description="What this setup is called.")
    services: dict[ServiceName, Service] = Field(min_length=1, description="Services to build, by name.")

    @model_validator(mode="after")
    def _buildable(self) -> Template:
        unknown = [n for n, s in self.services.items() if s.build is None and n not in RECIPES]
        if unknown:
            known = ", ".join(sorted(RECIPES)) or "none"
            raise ValueError(f"no recipe for {', '.join(unknown)} (known: {known}); give `build` explicitly")
        for name, svc in self.services.items():
            needed = RECIPES[name].inputs if svc.build is None else []
            missing = [i for i in needed if i not in svc.inputs]
            if missing:
                raise ValueError(f"{name} needs inputs: {', '.join(missing)} (each a repo with a ref or commit)")
        return self

    def build_for(self, name: str) -> Build:
        """The build as the fermenter runs it: git told to fetch each input's
        repo from its checkout, then `prepare`, then the build command."""
        svc = self.services[name]
        build = svc.build or RECIPES[name].build
        recipe_prepare = RECIPES[name].prepare if name in RECIPES else []
        steps = [*recipe_prepare, *svc.prepare, build.command]
        redirects = [
            (f"file://${{{input_variable(i)}}}", url) for i, src in svc.inputs.items() for url in _urls(src.repo)
        ]
        if redirects:
            env = [f"GIT_CONFIG_COUNT={len(redirects)}"]
            for n, (local, url) in enumerate(redirects):
                env += [f'GIT_CONFIG_KEY_{n}="url.{local}.insteadOf"', f"GIT_CONFIG_VALUE_{n}={shlex.quote(url)}"]
            steps.insert(0, "export " + " ".join(env))
        if len(steps) == 1:
            return build
        return build.model_copy(update={"command": " && ".join(steps)})

    def runs(self, name: str) -> bool:
        recipe = RECIPES.get(name)
        return self.services[name].run and recipe is not None and recipe.run is not None


def input_variable(name: str) -> str:
    """Where a build finds input `name` (ferment.server.builds sets it)."""
    return "FERMENT_INPUT_" + "".join(c if c.isalnum() else "_" for c in name.upper())


def _urls(repo: str) -> list[str]:
    """The spellings tools use for a repo: git@host:path and ssh://git@host/path."""
    m = re.match(r"^([^@/]+)@([^:/]+):(.+)$", repo)
    if m:
        user, host, path = m.groups()
        return [repo, f"ssh://{user}@{host}/{path}"]
    m = re.match(r"^ssh://([^@/]+)@([^/]+)/(.+)$", repo)
    if m:
        user, host, path = m.groups()
        return [repo, f"{user}@{host}:{path}"]
    return [repo]


class TemplateError(ValueError):
    pass


def load(path: Path) -> Template:
    """Parse and validate; errors name the exact location of each problem."""
    try:
        raw = json.loads(path.read_text())
    except OSError as e:
        raise TemplateError(f"{path}: {e.strerror}")
    except json.JSONDecodeError as e:
        raise TemplateError(f"{path}:{e.lineno}:{e.colno}: not valid JSON: {e.msg}")
    try:
        return Template.model_validate(raw)
    except ValidationError as e:
        lines = []
        for err in e.errors():
            where = ".".join(str(p) for p in err["loc"]) or "(top level)"
            lines.append(f"  {where}: {re.sub(r'^Value error, ', '', err['msg'])}")
        raise TemplateError(f"{path} is not a valid template:\n" + "\n".join(lines))


def schema() -> dict:
    s = Template.model_json_schema(by_alias=True)
    s["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    s["title"] = "ferment template"
    return s


def schema_text() -> str:
    return json.dumps(schema(), indent=2) + "\n"
