"""Define an experiment that takes parameters and runs flow stages.

    @flow.experiment(stack=stack_for, needs=[PROD_DATA])
    def replay_prod_cycle(x: FlowExperiment, p: Params) -> dict[str, Any]:
        loaded = load(p.dataset)
        ...
        return x.report(...)

`stack` takes a Stack, or a function that builds one from the params, which
lets the code under test be a parameter too. The body reads the resolved
stack as `x.stack`.

Underneath, this is lab's ExperimentFn: the runner, preflight, checks and
pages treat it as an ordinary experiment. It adds three things:
- params, set before the run starts (`with_params`) and copied into the report;
- a fresh Progress per run, whose log tells the report what each stage did
  (ran, restored, re-ran, or adopted);
- adoptions: checkpoints made another way that stages take as theirs.

The runner passes what the CLI that started the run was given to `submitted`:

    mycli experiment run experiments/x_flow.py --param cycle=2026-11-01 --adopt adopt.json

where adopt.json maps stage names to {"checkpoint": id or name, "value": what the stage returns}.
"""

from __future__ import annotations

import contextlib
import dataclasses
import inspect
import typing
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from typing import Any

from ferment.flow import params as params_mod
from ferment.flow.stage import Progress, use
from ferment.lab import preflight as preflight_mod
from ferment.lab.experiment import Experiment, ExperimentFn, stack_inputs, to_json
from ferment.lab.fermenter import fermenter
from ferment.lab.stack import Stack
from ferment.needs import Need


class FlowExperiment(Experiment):
    """Extend lab's Experiment with the run's stack, with LATEST already resolved to commits."""

    def __init__(self, name: str, variants: Mapping[str, Stack] | None = None, stack: Stack | None = None):
        super().__init__(name, variants)
        self.stack = stack

    @contextlib.contextmanager
    def on_stack(self, stack: Stack, label: str) -> Generator[Stack]:
        """Count `stack` in the fingerprints of stages run inside the `with`, and yield it with LATEST resolved.

        Use this to compare several stacks in one run. Deploying the stack stays the caller's job
        (control.apply_stack). `label` names the stack in the report's notes.
        """
        resolved = stack.resolved(fermenter.commit_of) if stack.unresolved else stack
        stack_inputs(resolved)
        self.note(stack=label, commits=resolved.commits)
        try:
            yield resolved
        finally:
            stack_inputs(self.stack)


@dataclasses.dataclass
class FlowExperimentFn[P](ExperimentFn):
    """Extend lab's ExperimentFn with params, a stack derived from them, and a Progress per run."""

    params_type: type[P] | None = None
    stack_for: Callable[[P], Stack] | None = None
    params: P | None = None
    script_fn: Callable[..., Any] | None = None  # Keep the script's own function: preflight reads its module.
    adopt: Mapping[str, Mapping[str, Any]] = dataclasses.field(default_factory=dict)  # See Progress.adopt.

    def _resolved(self, before: Stack) -> Stack:
        if not before.unresolved:
            return before
        after = before.resolved(fermenter.commit_of)
        names = self._script.__globals__
        for k, v in list(names.items()):
            if v is before:
                names[k] = after
        return after

    def preflight(self) -> preflight_mod.Preflight:
        return preflight_mod.passed(preflight_mod.module_of(self._script), self.needs)

    @property
    def _script(self) -> Any:
        return self.script_fn or self.run_fn

    def with_params(self, stored: Mapping[str, Any]) -> FlowExperimentFn[P]:
        """Set the params to run with, from the run's meta.json `params`, and derive the stack from them."""
        assert self.params_type is not None
        self.params = params_mod.load(self.params_type, stored)
        if self.stack_for is not None:
            self.stack = self.stack_for(self.params)
        return self

    def submitted(self, params: Sequence[str], adopt: Mapping[str, Mapping[str, Any]]) -> FlowExperimentFn[P]:
        """Take what the run was submitted with: `--param name=value` texts, and checkpoints to adopt."""
        if self.params_type is not None:
            self.with_params(params_mod.gather(self.params_type, params))
        elif params:
            raise ValueError(f"{self.name} takes no params (got {', '.join(params)})")
        self.adopt = dict(adopt)
        return self

    def run(self) -> dict[str, Any]:
        """Run the experiment on a fresh Progress, and add its params and stage log to the report."""
        if self.params_type is not None and self.params is None:
            raise ValueError(f"{self.name} takes {self.params_type.__name__}: run it with params")
        flow = Progress()
        flow.adopt = dict(self.adopt)
        use(flow)
        try:
            report = super().run()
        finally:
            use(None)
        if isinstance(report, dict):
            if self.params is not None:
                report.setdefault("params", to_json(self.params))
            report.setdefault("stages", to_json(flow.log))
        return report


def experiment[P](
    *,
    stack: Stack | Callable[[P], Stack] | None = None,
    needs: Iterable[Need] = (),
    page: Callable[[dict[str, Any]], Any] | None = None,
) -> Callable[[Callable[..., dict[str, Any]]], FlowExperimentFn[P]]:
    """Turn `fn(x, p)`, or `fn(x)` for an experiment without params, into an experiment.

    `stack` is a Stack, or a function that builds one from the params.
    """

    def wrap(fn: Callable[..., dict[str, Any]]) -> FlowExperimentFn[P]:
        names = list(inspect.signature(fn).parameters)  # Read the params type from the second parameter.
        p_type = typing.get_type_hints(fn).get(names[1]) if len(names) > 1 else None
        if p_type is not None:
            params_mod.fields(p_type)  # Fail at import time unless it's a dataclass or a pydantic model.

        def run_fn(x: Experiment) -> dict[str, Any]:
            x = FlowExperiment(out.name, out.variants, out.stack)
            return fn(x) if p_type is None else fn(x, typing.cast(P, out.params))

        out: FlowExperimentFn[P] = FlowExperimentFn(
            getattr(fn, "__name__", "experiment"), run_fn, needs=frozenset(needs), page=page,
            params_type=p_type, script_fn=fn,
        )  # fmt: skip
        if isinstance(stack, Stack):
            out.stack = stack
        elif stack is not None:
            out.stack_for = stack
        return out

    return wrap
