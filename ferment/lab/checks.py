"""An experiment script checked before it runs: ruff (lint) and ty (types).

Both are dependencies of this package, run from the environment it's
installed in (the same Python's scripts directory), not looked up on PATH:
whoever can start a run or the fermenter's runner has them. The CLI's `experiment
run` checks before sending; the runner checks again on the fermenter, for
scripts that arrived some other way. A misspelt field is then a type error
before the first minute of compute, not a crash at hour three.
"""

from __future__ import annotations

import os
import subprocess
import sys
import sysconfig
from pathlib import Path

from ferment.lab.outcome import NeedsChange

PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"


class CheckFailed(NeedsChange):
    what = "the script doesn't pass its checks (ruff, ty)"


def _bin(name: str, scripts: Path | None = None) -> list[str]:
    """How to run `name` from beside this Python. On the fermenter (NixOS) the
    wheels' generic-Linux binaries go through the runtime's loader
    (FERMENT_LOADER, vm/flake.nix), so both ends run uv.lock's versions."""
    where = scripts or Path(sysconfig.get_path("scripts"))
    path = where / name
    if not path.exists():
        raise CheckFailed(f"{name} isn't installed beside this Python ({where}): reinstall ebb-ferment (uv sync)")
    loader = os.environ.get("FERMENT_LOADER")
    if loader:
        return [loader, "--library-path", os.environ.get("FERMENT_LOADER_LIBRARY_PATH", ""), str(path)]
    return [str(path)]


def problems(script: Path, scripts: Path | None = None, ignore: tuple[str, ...] = ()) -> list[str]:
    """What ruff and ty find in `script` (empty: it passes). ty resolves its
    imports against this Python, so `ferment.lab` and its row types are
    known; `ignore`: ty rules not to report (e.g. unresolved-import here)."""
    found = []
    # This repo's rules, wherever the script sits (on the fermenter it's under state/experiments/).
    config = ["--config", str(PYPROJECT)] if PYPROJECT.exists() else []
    ruff = subprocess.run(
        [*_bin("ruff", scripts), "check", "--quiet", *config, str(script)], capture_output=True, text=True
    )
    if ruff.returncode != 0:
        found.append(f"ruff:\n{(ruff.stdout + ruff.stderr).strip()}")
    ty = subprocess.run(
        [
            *_bin("ty", scripts),
            "check",
            "--python",
            sys.executable,
            "--output-format",
            "concise",
            *(arg for rule in ignore for arg in ("--ignore", rule)),
            str(script),
        ],  # fmt: skip
        capture_output=True,
        text=True,
    )
    if ty.returncode != 0:
        found.append(f"ty:\n{(ty.stdout + ty.stderr).strip()}")
    return found


def check(script: Path, scripts: Path | None = None, ignore: tuple[str, ...] = ()) -> None:
    found = problems(script, scripts, ignore)
    if found:
        raise CheckFailed(f"{script.name}:\n" + "\n".join(found))
