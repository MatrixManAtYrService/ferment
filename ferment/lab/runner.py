"""Runs one experiment on the fermenter, in its own systemd unit
(ferment.experiments starts it): loads the script, finds its
@experiment, runs it (preflight first), and leaves in the run's directory
`log` (everything it printed), `status.json` and `report.json`. A flow
experiment (ferment.flow) also gets the run's `params` (`--param` texts)
and `adopt` map from meta.json.

A run that fails because it needs a change (outcome.NeedsChange: its checks,
its declared needs, a preimage to write) says so first in its error;
"waiting" (and on what) is its state while it waits on someone near its
person (outcome.waiting), not a failure.

    python -m ferment.lab.runner ~/ferment/state/experiments/3
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
import os
import signal
import sys
import traceback
from pathlib import Path

from ferment.flow import FlowExperimentFn
from ferment.flow.structure import StructuredExperimentFn
from ferment.lab import checks, outcome
from ferment.lab.experiment import ExperimentFn
from ferment.lab.fermenter import fermenter


def _now() -> str:
    return dt.datetime.now(dt.UTC).isoformat(timespec="seconds")


def _status(run: Path, **status: object) -> None:
    tmp = run / "status.json.tmp"
    tmp.write_text(json.dumps(status, indent=2) + "\n")
    tmp.replace(run / "status.json")


def load(script: Path) -> ExperimentFn:
    name = f"experiment_{script.stem}"
    spec = importlib.util.spec_from_file_location(name, script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses (and the preflight) look their module up
    spec.loader.exec_module(module)
    found = [v for v in vars(module).values() if isinstance(v, ExperimentFn)]
    if len(found) != 1:
        raise ValueError(f"{script.name} should define exactly one @experiment (found {len(found)})")
    return found[0]


def run(run_dir: Path) -> int:
    meta = json.loads((run_dir / "meta.json").read_text())
    script = run_dir / meta["name"]
    started = _now()
    _status(run_dir, state="running", started=started)
    outcome.report_to(
        lambda on: (
            _status(run_dir, state="running", started=started)
            if on is None
            else _status(run_dir, state="waiting", started=started, waiting=on)
        )
    )
    try:
        checks.check(script)  # again here: it may not have come through the CLI
        exp = load(script)
        params, adopt = meta.get("params") or [], meta.get("adopt") or {}
        if isinstance(exp, FlowExperimentFn):
            exp.submitted(params, adopt)
            if isinstance(exp, StructuredExperimentFn):
                exp.placed(meta.get("arms"))
        elif params or adopt:
            raise ValueError(f"{script.name} isn't a flow experiment: it takes no --param or --adopt")
        print(f"experiment {meta['id']}: {exp.name} from {script.name}", flush=True)
        with fermenter.mark(f"experiment {meta['id']} ({exp.name})") as mark:
            if isinstance(mark, dict):  # what the VMs use meanwhile: ferment.measure, also when it fails
                print(f"measured as mark {mark['id']}", flush=True)
            report = exp.run()
        if isinstance(report, dict):
            report["measured"] = fermenter.measured(mark)  # per VM: peak, p95, mean of each number
    except outcome.NeedsChange as e:
        print(f"needs a change: {e.what}\n{e}", flush=True)
        _status(run_dir, state="failed", started=started, finished=_now(), needs_change=True,
                error=f"needs a change: {e.what}\n{e}")  # fmt: skip
        return 1
    except SystemExit as e:
        _status(run_dir, state="stopped", started=started, finished=_now(), error=str(e))
        return 1
    except BaseException as e:  # noqa: BLE001 - everything goes in the status
        traceback.print_exc()
        _status(run_dir, state="failed", started=started, finished=_now(), error=f"{type(e).__name__}: {e}")
        return 1
    (run_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if exp.page is not None:
        try:
            write_page(run_dir, exp, meta)
        except Exception:  # noqa: BLE001 - the run succeeded; a page that won't render is fixed and re-rendered
            print("couldn't render the page (fix the script's page function, then rerender it):",
                  flush=True)  # fmt: skip
            traceback.print_exc()
    _status(run_dir, state="succeeded", started=started, finished=_now())
    print(f"experiment {meta['id']}: done", flush=True)
    return 0


def page_html(exp: ExperimentFn, report: dict, meta: dict) -> str:
    """A run's page: its script's `page` over its report, as one HTML file."""
    from ferment.lab.page import render

    assert exp.page is not None
    footer = (f"Experiment {meta['id']} ({meta['name']}), run by {meta.get('who', '?')}, "
              f"finished {report.get('finished', '?')}.")  # fmt: skip
    return render(exp.page(report), footer=footer)


def write_page(run_dir: Path, exp: ExperimentFn, meta: dict) -> Path:
    """The run's page (its script's `page` over its report) as page.html."""
    report = json.loads((run_dir / "report.json").read_text())
    out = run_dir / "page.html"
    out.write_text(page_html(exp, report, meta))
    print(f"experiment {meta['id']}: page rendered ({out.name})", flush=True)
    return out


def rerender(run_dir: Path, script: Path | None = None) -> int:
    """Render a finished run's page again, from its report and its script's
    `page` (or `script`'s: a page function changed since the run)."""
    meta = json.loads((run_dir / "meta.json").read_text())
    exp = load(script or run_dir / meta["name"])
    if exp.page is None:
        print(f"{meta['name']} has no page (@experiment(page=...))", file=sys.stderr)
        return 1
    write_page(run_dir, exp, meta)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args and args[0] == "page":  # python -m ferment.lab.runner page RUN_DIR [SCRIPT]
        return rerender(Path(args[1]), Path(args[2]) if len(args) > 2 else None)
    run_dir = Path(args[0])
    log = (run_dir / "log").open("a", buffering=1)
    os.dup2(log.fileno(), 1)
    os.dup2(log.fileno(), 2)
    sys.stdout = sys.stderr = log

    def stopped(_sig: int, _frame: object) -> None:  # the run stopped (systemctl stop)
        raise SystemExit("stopped")

    signal.signal(signal.SIGTERM, stopped)
    return run(run_dir)


if __name__ == "__main__":
    sys.exit(main())
