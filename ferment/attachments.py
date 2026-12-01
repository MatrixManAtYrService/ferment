"""Which fermenters this machine is attached to, and the local ports each holds.

Every attach (a consumer's `attach` command) claims a slot: a pair of local ports (the
fermenter's server, attach's browser view) at SLOT_BASE + SLOT_STRIDE * k.
A fermenter gets the slot it had last time on this machine when that's free
(bookmarks keep working), else the lowest free one. So attaching to two
fermenters at once gives them different ports; nothing on the VMs depends on
the port (Airflow, Grafana and Prometheus use only their URL's path).

One file per attach (state_dir/attached/NAME.json), written by that attach
and removed when it detaches, so attaches never overwrite each other's entry
anywhere shared. An entry whose attach died without cleaning up (its pid is
gone) doesn't count. `resolve` picks the one attached fermenter, or the one
named when there are several.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import os
from collections.abc import Callable
from pathlib import Path

from ferment import config

SLOT_BASE = 43004
SLOT_STRIDE = 10
SLOTS = 50


class AttachError(RuntimeError):
    pass


@dataclasses.dataclass(frozen=True)
class Attachment:
    name: str
    server_url: str
    since: str
    pid: int | None = None  # None: not known to be one live process's
    ui_port: int | None = None


def _dir() -> Path:
    return config.state_dir() / "attached"


def _slots_file() -> Path:
    return config.state_dir() / "attach-slots.json"


def ports(slot: int) -> tuple[int, int]:
    """(fermenter server, browser view) for `slot`."""
    base = SLOT_BASE + SLOT_STRIDE * slot
    return base, base + 1


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # someone else's process: it exists
        return True
    return True


def _read(path: Path) -> Attachment | None:
    try:
        raw = json.loads(path.read_text())
        a = Attachment(**{f.name: raw[f.name] for f in dataclasses.fields(Attachment) if f.name in raw})
    except (OSError, ValueError, TypeError, KeyError):
        return None
    return a if a.pid is None or _alive(a.pid) else None


def current() -> dict[str, Attachment]:
    """This machine's live attachments, by fermenter name."""
    out: dict[str, Attachment] = {}
    for path in sorted(_dir().glob("*.json")) if _dir().is_dir() else []:
        if (a := _read(path)) is not None:
            out[a.name] = a
    return out


def resolve(use: str | None) -> Attachment:
    """The fermenter to talk to: `use`, else the only one attached."""
    attached = current()
    if use:
        if use not in attached:
            names = ", ".join(sorted(attached)) or "none"
            raise AttachError(f"not attached to {use} (attached: {names}). Attach to it first")
        return attached[use]
    if not attached:
        raise AttachError("not attached to a fermenter: attach to one first")
    if len(attached) > 1:
        lines = "\n".join(f"  {a.name:<16} {a.server_url}" for a in attached.values())
        raise AttachError(f"attached to several fermenters; pick one (FMNT_USE=NAME):\n{lines}")
    return next(iter(attached.values()))


def claim(name: str, port_free: Callable[[int], bool]) -> tuple[int, int]:
    """Ports for attaching to `name`: its last slot here if free, else the
    lowest free one. Raises if `name` is already attached from this machine."""
    attached = current()
    if name in attached:
        a = attached[name]
        who = f"pid {a.pid}, " if a.pid is not None else ""
        raise AttachError(f"this machine is already attached to {name} ({a.server_url}, {who}since {a.since})")
    taken = {a.server_url.rsplit(":", 1)[-1] for a in attached.values()}
    try:
        remembered = json.loads(_slots_file().read_text()).get(name)
    except (OSError, ValueError):
        remembered = None
    order = ([remembered] if isinstance(remembered, int) and 0 <= remembered < SLOTS else []) + list(range(SLOTS))
    for slot in order:
        server, ui = ports(slot)
        if str(server) not in taken and port_free(server) and port_free(ui):
            return server, ui
    raise AttachError(f"no free local ports for {name} (tried {SLOTS} pairs from {SLOT_BASE})")


def record(name: str, server_port: int, ui_port: int | None) -> Attachment:
    """Write this attach's entry (and remember its slot for next time)."""
    a = Attachment(
        name=name,
        server_url=f"http://localhost:{server_port}",
        since=dt.datetime.now(dt.UTC).isoformat(),
        pid=os.getpid(),
        ui_port=ui_port,
    )
    _dir().mkdir(parents=True, exist_ok=True)
    _write(_dir() / f"{name}.json", dataclasses.asdict(a))
    try:
        slots = json.loads(_slots_file().read_text())
    except (OSError, ValueError):
        slots = {}
    slots[name] = (server_port - SLOT_BASE) // SLOT_STRIDE
    _write(_slots_file(), slots)
    return a


def release(a: Attachment) -> None:
    """Remove `a`'s entry, if it's still ours (never a later attach's)."""
    path = _dir() / f"{a.name}.json"
    try:
        if json.loads(path.read_text()).get("pid") == a.pid:
            path.unlink()
    except (OSError, ValueError):
        pass


def forget(name: str) -> None:
    """The fermenter is gone (rm): drop its entry and remembered slot."""
    (_dir() / f"{name}.json").unlink(missing_ok=True)
    try:
        slots = json.loads(_slots_file().read_text())
    except (OSError, ValueError):
        return
    if slots.pop(name, None) is not None:
        _write(_slots_file(), slots)


def _write(path: Path, data: dict) -> None:
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2))
    tmp.replace(path)
