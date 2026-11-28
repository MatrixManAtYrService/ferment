"""Experiments run on the fermenter (a consumer CLI's `experiment run PATH` posts it).

The client sends the script; the server keeps it under
state/experiments/<id>/ and starts it in a systemd unit of its own on the
control VM (ferment.lab.runner), so it outlives the client detaching,
the server restarting (a self-deploy), anything but the VM going down. The
runner preflights it, runs it, and leaves beside the script its log, its
status and its report (JSON). What the script imports from this repo is
the deployed revision (`deployed.json`), recorded with each run.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

UNIT_PREFIX = "fermenter-experiment-"
SCRIPT_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.py$")

# (run dir) -> None: start the runner on it. alive(run dir) -> is it still running?
Launch = Callable[[Path], None]
Alive = Callable[[Path], bool]


class Rerender(BaseModel):
    script: str | None = None  # a newer version of the run's script (its page function); None: the run's own
    prose: str | None = None  # a newer version of the markdown beside it (<script>.md); None: the run's own


class NewExperiment(BaseModel):
    name: str  # the script's file name, e.g. repeat_day.py
    script: str
    who: str = "unknown"
    prose: str | None = None  # the markdown beside the script (<script>.md), which its page may read
    params: list[str] = []  # a flow experiment's `--param name=value`s, parsed by the runner
    adopt: dict[str, dict[str, Any]] = {}  # stage name -> {checkpoint, value}: ferment.flow.stage.Progress.adopt
    # Which arms this run executes and whether it compares them: ferment.flow.structure.Placement.
    arms: dict[str, Any] | None = None


def _unit(run: Path) -> str:
    return f"{UNIT_PREFIX}{run.name}"


def systemd_launch(repo: Path, runtime: Path, server_url: str) -> tuple[Launch, Alive, Callable[[Path], None]]:
    """Start/check/stop the runner as a transient systemd unit (as bootstrap starts the server)."""

    def ids(flag: str) -> str:
        return subprocess.run(["id", flag], capture_output=True, text=True, check=True).stdout.strip()

    def launch(run: Path) -> None:
        unit = _unit(run)
        subprocess.run(["sudo", "systemctl", "reset-failed", f"{unit}.service"], capture_output=True)
        nix = subprocess.run(["bash", "-c", "command -v nix"], capture_output=True, text=True).stdout.strip() or "nix"
        subprocess.run(
            ["sudo", "systemd-run", "--quiet", "--collect", f"--unit={unit}",
             f"--uid={ids('-u')}", f"--gid={ids('-g')}", f"--working-directory={repo}",
             f"--setenv=HOME={Path.home()}", "--setenv=PATH=/run/wrappers/bin:/run/current-system/sw/bin",
             f"--setenv=FMNT_SERVER_URL={server_url}",
             nix, "--extra-experimental-features", "nix-command flakes", "develop", str(runtime), "--command",
             str(repo / ".venv" / "bin" / "python"), "-m", "ferment.lab.runner", str(run)],
            check=True, capture_output=True, text=True,
        )  # fmt: skip

    def alive(run: Path) -> bool:
        r = subprocess.run(["systemctl", "is-active", f"{_unit(run)}.service"], capture_output=True, text=True)
        return r.stdout.strip() in ("active", "activating")

    def stop(run: Path) -> None:
        subprocess.run(["sudo", "systemctl", "stop", f"{_unit(run)}.service"], capture_output=True)

    return launch, alive, stop


def read_status(run: Path, alive: Alive) -> dict:
    """The runner's status; one it left `running` but whose unit is gone died without saying."""
    path = run / "status.json"
    status = json.loads(path.read_text()) if path.exists() else {"state": "starting"}
    if status["state"] in ("starting", "running", "waiting") and not alive(run):
        status = {**status, "state": "died", "error": "the runner exited without saying how (see its log)"}
    return status


def experiments_router(
    state: Path, launch: Launch, alive: Alive, stop: Callable[[Path], None], render_cwd: Path | None = None
) -> APIRouter:
    """`render_cwd`: where a page re-render runs (the repo, so the script's imports resolve as in a run)."""
    router = APIRouter()
    root = state / "experiments"
    deployed = state / "deployed.json"

    def run_dir(exp_id: int) -> Path:
        run = root / str(exp_id)
        if not (run / "meta.json").exists():
            raise HTTPException(404, f"no experiment {exp_id}")
        return run

    def summary(run: Path) -> dict:
        meta = json.loads((run / "meta.json").read_text())
        return {**meta, **read_status(run, alive), "page": (run / "page.html").exists()}

    @router.post("/experiments", status_code=202)
    def submit(req: NewExperiment):
        if not SCRIPT_NAME.match(req.name):
            raise HTTPException(422, f"name the script like a module, e.g. repeat_day.py (got {req.name!r})")
        try:
            compile(req.script, req.name, "exec")
        except SyntaxError as e:
            raise HTTPException(422, f"{req.name}:{e.lineno}: {e.msg}")
        root.mkdir(parents=True, exist_ok=True)
        exp_id = max((int(p.name) for p in root.iterdir() if p.name.isdigit()), default=0) + 1
        run = root / str(exp_id)
        run.mkdir()
        (run / req.name).write_text(req.script)
        if req.prose is not None:
            (run / req.name).with_suffix(".md").write_text(req.prose)
        meta = (
            {
                "id": exp_id,
                "name": req.name,
                "who": req.who,
                "submitted_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
                "deployed": json.loads(deployed.read_text()) if deployed.exists() else None,
                "unit": _unit(run),
            }
            | ({"params": req.params} if req.params else {})
            | ({"adopt": req.adopt} if req.adopt else {})
            | ({"arms": req.arms} if req.arms else {})
        )
        (run / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
        try:
            launch(run)
        except subprocess.CalledProcessError as e:
            (run / "status.json").write_text(json.dumps({"state": "failed", "error": f"couldn't start: {e.stderr}"}))
            raise HTTPException(500, f"couldn't start experiment {exp_id}: {e.stderr}")
        return meta

    @router.get("/experiments")
    def listing(limit: int = 20):
        runs = (
            sorted((p for p in root.glob("*") if p.name.isdigit()), key=lambda p: -int(p.name)) if root.exists() else []
        )
        return [summary(r) for r in runs[:limit]]

    @router.get("/experiments/{exp_id}")
    def one(exp_id: int):
        run = run_dir(exp_id)
        report = run / "report.json"
        return {**summary(run), "report": json.loads(report.read_text()) if report.exists() else None}

    @router.get("/experiments/{exp_id}/log")
    def log(exp_id: int, offset: int = 0):
        run = run_dir(exp_id)
        text = ""
        if (run / "log").exists():
            with (run / "log").open("rb") as f:
                f.seek(offset)
                data = f.read(1 << 20)
            text = data.decode(errors="replace")
            offset += len(data)
        st = read_status(run, alive)
        return {"text": text, "offset": offset, "state": st["state"]}

    @router.get("/experiments/{exp_id}/page")
    def page(exp_id: int):
        """The run's results as a web page (its script's @experiment(page=...))."""
        path = run_dir(exp_id) / "page.html"
        if not path.exists():
            raise HTTPException(404, f"experiment {exp_id} has no page (yet, or its script makes none)")
        return HTMLResponse(path.read_text())

    @router.post("/experiments/{exp_id}/page")
    def rerender_page(exp_id: int, req: Rerender):
        """Render a finished run's page again from its report: with its own script's
        page function, or `script`'s (the page changed since the run)."""
        run = run_dir(exp_id)
        if not (run / "report.json").exists():
            raise HTTPException(409, f"experiment {exp_id} has no report to render")
        cmd = [sys.executable, "-m", "ferment.lab.runner", "page", str(run)]
        with tempfile.TemporaryDirectory() as tmp:
            if req.script is not None or req.prose is not None:  # render from a copy, with what changed
                name = json.loads((run / "meta.json").read_text())["name"]
                script, prose = Path(tmp) / name, (Path(tmp) / name).with_suffix(".md")
                script.write_text(req.script if req.script is not None else (run / name).read_text())
                ran = (run / name).with_suffix(".md")
                if req.prose is not None:
                    prose.write_text(req.prose)
                elif ran.exists():
                    prose.write_text(ran.read_text())
                cmd.append(str(script))
            done = subprocess.run(cmd, capture_output=True, text=True, timeout=300, cwd=render_cwd)
        if done.returncode != 0:
            raise HTTPException(
                422, f"couldn't render experiment {exp_id}'s page:\n{(done.stderr or done.stdout)[-3000:]}"
            )
        return summary(run)

    @router.post("/experiments/{exp_id}/stop")
    def stop_one(exp_id: int):
        run = run_dir(exp_id)
        stop(run)
        return summary(run)

    return router
