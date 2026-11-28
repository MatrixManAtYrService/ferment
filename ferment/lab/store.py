"""Reach this fermenter's store of blobs and claims from an experiment, and get what it lacks.

    ref = store.keep(reading.content)      # put a result where other fermenters can find it
    store.need(Ref.parse("sha256:..."))    # make sure a required blob is here, waiting if it must
    store.claimed("arm-3f9a...")           # what some fermenter computed for these inputs, if any did

A blob this fermenter lacks comes through the hub (ferment.hub): from the
attaching machine's pinned store, or from another fermenter attached to the
same machine. The hub answers only while someone is attached. `need` and
`await_claim` therefore wait, and the run's state says what for; nothing
fails because a laptop was closed.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

from ferment.blobs import HUB_VM_PORT, Ref, Remote, Store
from ferment.lab.outcome import waiting
from ferment.vm.base import CACHE_MOUNT

POLL_S = 30.0
# The server's state directory on the fermenter, when FMNT_STATE doesn't say (relative to home).
VM_STATE = "ferment/state"


def local() -> Store:
    """Open this fermenter's store: FMNT_STORE if set, the shelf's when there is a shelf, else its state's
    (FMNT_STATE, else ~/ferment/state)."""
    if os.environ.get("FMNT_STORE"):
        return Store(Path(os.environ["FMNT_STORE"]))
    shelf = Path(CACHE_MOUNT) / "shelf"
    state = Path(os.environ["FMNT_STATE"]) if os.environ.get("FMNT_STATE") else Path.home() / VM_STATE
    return Store((shelf if shelf.is_dir() else state) / "store")


def hub() -> Remote:
    """Reach the hub through whichever attach carries its port."""
    return Remote(os.environ.get("FMNT_HUB_URL", f"http://127.0.0.1:{HUB_VM_PORT}"))


def keep(content: bytes) -> Ref:
    return local().put_bytes(content)


def need(ref: Ref, what: str = "data") -> Store:
    """Make sure this fermenter has `ref`, and return the store that holds it.

    Wait for the hub to supply it when it's missing.
    """
    here, there = local(), hub()
    if here.has(ref):
        return here
    with waiting(f"{what} {ref.short}: someone attached whose hub has it pinned, or who is attached to a fermenter "
                 "that has it"):  # fmt: skip
        while not here.has(ref):
            if not there.copy(ref, here):
                time.sleep(POLL_S)
    return here


def claimed(key: str) -> dict[str, Any] | None:
    """Return what computing `key` produced, if this fermenter or one reachable through the hub knows."""
    return local().claimed(key) or hub().claimed(key)


def await_claim(key: str, what: str) -> dict[str, Any]:
    """Wait until some fermenter has recorded what computing `key` produced, and return it."""
    if (found := claimed(key)) is not None:
        return found
    with waiting(f"{what}: computed on another fermenter, and reaches this one through an attach (or a shared shelf)"):
        while (found := claimed(key)) is None:
            time.sleep(POLL_S)
    return found
