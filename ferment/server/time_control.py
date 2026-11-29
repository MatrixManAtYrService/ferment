"""Server-side time control: the workload runs at the VM's clock, and changing
the date means stopping the workload, setting the guest's clock, and starting
the workload again.

It also owns checkpoints: one external checkpoint is a snapshot of every
versioned store (each its own internal commit), recorded in the Store. A
clock change checkpoints automatically, while the workload is stopped, so
every store is cut at the same instant. Restoring one puts the data back, and
the clock back to the checkpoint's date *if this fermenter's clock is being
driven* — a fermenter nobody has set a date on stays on real time through a
restore (`TimeController.restores_clock`).
"""

from __future__ import annotations

import datetime as dt
import re
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Protocol

from ferment.procompose import Process
from ferment.server import clock as clock_mod
from ferment.server.clock import GuestClock
from ferment.server.store import Store
from ferment.shelf import Shelf

CHECKPOINT_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")


class CheckpointError(ValueError):
    pass


class Versioned(Protocol):
    """A store that can be one part of a checkpoint (e.g. ferment.volume.VolumeSnapshots)."""

    def snapshot(self, message: str, tags: list[str], *, running: bool) -> dict[str, str]: ...

    def restore(self, parts: dict[str, str]) -> None: ...

    # Optional: `drop(parts)` frees a checkpoint's part for good; for the shelf,
    # `archive_name` (its object's name), `send(parts, base_parts)` (its data as
    # a stream, relative to an earlier checkpoint's) and `receive(parts, chunks)`
    # (made again from one).


# Told each step of a clock change, restore, or relaunch as it finishes:
# stop, checkpoint, restore, clock, start, ready (only those that apply).
Step = Callable[[str], None]


def _nothing(_step: str) -> None:
    pass


class Stack(Protocol):
    """What a concrete fermenter provides: the processes of its workload."""

    def processes(self) -> list[Process]: ...


class Supervisor(Protocol):
    """Runs the workload: ferment.procompose.WorkloadSupervisor in-process, or
    ferment.agent.client.AgentClient for one run by the workload agent."""

    running: bool

    def launch(self, processes: list[Process]) -> None: ...

    def stop(self) -> None: ...

    def processes(self) -> list[dict]: ...

    def is_ready(self, p: dict) -> bool: ...

    def all_ready(self, procs: list[dict]) -> bool: ...

    def wait_ready(self, timeout: float = 300.0) -> bool: ...

    def log(self, name: str, offset: int = 0) -> tuple[str, int]: ...


class TimeController:
    def __init__(
        self,
        stack: Stack,
        supervisor: Supervisor,
        state_dir: Path,
        *,
        versioned: list[Versioned] | None = None,
        store: Store | None = None,
        clock: GuestClock | None = None,
        shelf: Shelf | None = None,
        shelf_prefix: str = "snapshots",
        provenance: str = "unknown",
        auto_keep: int = 3,
        restore_clock: bool | None = None,
    ):
        """`shelf`: where checkpoints' data goes before it's dropped (under
        `shelf_prefix`, labelled `provenance`), so it can be made again.
        `auto_keep`: how many automatic checkpoints of each kind (taken before a
        restore or a clock change, when the caller asks) stay restorable: each
        pins the data as it was, and they'd otherwise fill the volume.
        `restore_clock`: whether restoring a checkpoint puts the clock back too
        (see `restores_clock`). False for a fermenter whose workload has no use
        for a fake date: say so here rather than rely on nobody calling
        `/time`, since correcting a drifted clock goes through the same door as
        travelling in time."""
        self.stack = stack
        self.restore_clock = restore_clock
        self.auto_keep = auto_keep
        self.shelf, self.shelf_prefix, self.provenance = shelf, shelf_prefix, provenance
        self.versioned = versioned or []
        self.clock = clock or GuestClock(state_dir / "time.json")
        clock_mod.use(self.clock)
        self.store = store or Store(state_dir / "fermenter.db")
        # The offset's history (fake <-> real at any moment): from the first time it's kept, then each change.
        if not self.store.offsets():
            since = self.clock.set_at or clock_mod.real_now().isoformat()
            self.store.add_offset(since, self.clock.offset.total_seconds(), "initial")
        self.clock.on_change = lambda real, offset, why: self.store.add_offset(real.isoformat(), offset, why)
        self.supervisor = supervisor
        self.state_dir = state_dir
        self.lock = threading.Lock()
        # When the current workload was launched (by resume or a date
        # change). Anything the workload wrote before this is from its
        # predecessor.
        self.launched_at: dt.datetime | None = None

    def _launch(self) -> None:
        self.launched_at = self.clock.now()
        self.supervisor.launch(self.stack.processes())

    def resume(self) -> None:
        """On server start: bring the workload back on the clock it had (after
        a VM reboot, the guest is on real time again: put the date back)."""
        with self.lock:
            self.clock.ensure()
            self._launch()

    def _checkpoint(
        self, *, message: str, kind: str, who: str, name: str | None, running: bool, stage: dict | None = None
    ) -> dict:
        """Snapshot every versioned store and record it. Caller holds the lock.
        `stage`: {stage, fingerprint, value}, for a checkpoint a named step made."""
        if name is not None:
            if not CHECKPOINT_NAME.match(name):
                raise CheckpointError(f"bad checkpoint name {name!r}: start with a letter; letters, digits, . _ -")
            if self.store.name_taken(name):
                raise CheckpointError(f"a checkpoint named {name!r} already exists")
        cid = self.store.next_checkpoint_id()
        tags = [f"ckpt-{cid}"] + ([name] if name else [])
        parts: dict[str, str] = {}
        for store in self.versioned:
            parts.update(store.snapshot(message, tags, running=running))
        return self.store.add_checkpoint(
            name=name,
            message=message,
            kind=kind,
            who=who,
            fake_time=self.clock.now().isoformat(),
            offset_seconds=round(self.clock.offset.total_seconds()),
            parts=parts,
            parent=self.store.head(),
            **(stage or {}),
        )

    def set_time(
        self,
        target: dt.datetime,
        wait_ready: bool = True,
        who: str = "unknown",
        step: Step = _nothing,
        checkpoint_first: bool = True,
    ) -> dict:
        """Restart the workload with the clock reading `target`; first, with
        `checkpoint_first`, checkpoint where it was (if anything is versioned):
        a person stepping through days wants that; a script whose stages
        capture what it needs doesn't (and it costs disk)."""
        if target.tzinfo is None:
            target = target.replace(tzinfo=dt.UTC)
        checkpoint = None
        with self.lock:
            self.supervisor.stop()
            step("stop")
            if self.versioned and checkpoint_first:
                try:
                    checkpoint = self._checkpoint(
                        message=f"before clock change to {target.isoformat()}",
                        kind="clock-change",
                        who=who,
                        name=None,
                        running=False,
                    )
                except Exception:
                    self._launch()  # don't leave the workload down
                    raise
                step("checkpoint")
            self.clock.set(target)
            step("clock")
            self._launch()
            step("start")
            ready = self._wait_ready(step) if wait_ready else None
        if checkpoint is not None:
            self.prune("clock-change", self.auto_keep)
        return {**self.status(), "ready": ready, "checkpoint": checkpoint}

    def checkpoint(
        self, message: str, name: str | None = None, who: str = "unknown", stage: dict | None = None
    ) -> dict:
        """Checkpoint now, without stopping the workload."""
        with self.lock:
            return self._checkpoint(
                message=message, kind="stage" if stage else "manual", who=who, name=name,
                running=self.supervisor.running, stage=stage,
            )  # fmt: skip

    def _present_ancestor(self, cp: dict) -> dict | None:
        """The nearest checkpoint `cp` descends from whose data is here: what
        it's archived relative to (the least that differs)."""
        parent = cp.get("parent")
        while parent is not None:
            p = self.store.checkpoint(str(parent))
            if p is None:
                return None
            if p["parts"]:
                return p
            parent = p.get("parent")
        return None

    def archive(self, ref: str) -> dict:
        """Put checkpoint `ref`'s data on the shelf (once): relative to the
        nearest ancestor that's here, so it's only what changed since."""
        with self.lock:
            return self._archive(self._get(ref))

    def _get(self, ref: str) -> dict:
        cp = self.store.checkpoint(ref)
        if cp is None:
            raise CheckpointError(f"no checkpoint {ref!r}")
        return cp

    def _archive(self, cp: dict) -> dict:
        """Caller holds the lock (nothing it's sent relative to may go meanwhile)."""
        if cp["archive"]:
            return cp["archive"]
        if self.shelf is None:
            raise CheckpointError("this fermenter has no shelf to archive to")
        if not cp["parts"]:
            raise CheckpointError(f"checkpoint {cp['id']}'s data was dropped before shelves: nothing to archive")
        base = self._present_ancestor(cp)
        if base is not None and not base["archive"]:
            # what it's sent relative to must be on the shelf too, or nothing else can make it
            base = {**base, "archive": self._archive(base)}
        prefix = f"{self.shelf_prefix}/{cp['id']}"
        about = {
            k: cp.get(k)
            for k in (
                "id",
                "name",
                "message",
                "kind",
                "fake_time",
                "offset_seconds",
                "parent",
                "stage",
                "fingerprint",
                "value",
            )
        }
        size = 0
        for store in self.versioned:
            send = getattr(store, "send", None)
            if send is None:
                continue
            meta = {
                "checkpoint": about,
                "parts": cp["parts"],
                "base": base and base["id"],
                "provenance": self.provenance,
            }
            key = f"{prefix}/{store.archive_name}"  # type: ignore[attr-defined]
            size += self.shelf.put(key, send(cp["parts"], base and base["parts"]), meta)["bytes"]
        return self.store.add_archive(
            cp["id"], shelf=self.shelf.url, prefix=prefix, base=base and base["id"], parts=cp["parts"], size=size
        )

    def _unarchive(self, cp: dict) -> dict:
        """Make a dropped checkpoint's data again from the shelf (its base first,
        if that was dropped too). Caller holds the lock."""
        archive = cp["archive"]
        if archive is None or self.shelf is None:
            raise CheckpointError(f"checkpoint {cp['id']} has no versioned data to restore (only a clock reading)")
        if archive["shelf"] != self.shelf.url:
            raise CheckpointError(f"checkpoint {cp['id']} is archived on {archive['shelf']}, not {self.shelf.url}")
        if archive["base"] is not None:
            base = self._get(str(archive["base"]))
            if not base["parts"]:
                self._unarchive(base)
        for store in self.versioned:
            receive = getattr(store, "receive", None)
            if receive is not None:
                stream = self.shelf.get(f"{archive['prefix']}/{store.archive_name}")  # type: ignore[attr-defined]
                receive(archive["parts"], stream, source=archive["parts"])  # archived from here: the same names
        self.store.set_parts(cp["id"], archive["parts"])
        return self._get(str(cp["id"]))

    def import_archive(self, prefix: str, who: str = "unknown") -> dict:
        """Make a checkpoint here from one on the shelf at `prefix`, whichever
        fermenter archived it (`snapshots/<fermenter>/<id>`): its base first (the
        same way), then its stream, received under a name of ours. Its stage,
        fingerprint and value come along, so a script here reuses it; the workload
        stays where it is. Importing one already here gives it back."""
        with self.lock:
            return self._import(prefix, who)

    def _import(self, prefix: str, who: str) -> dict:
        if self.shelf is None:
            raise CheckpointError("this fermenter has no shelf to import from")
        done = self.store.archived_at(self.shelf.url, prefix)
        if done is not None:
            cp = self._get(str(done))
            return cp if cp["parts"] else self._unarchive(cp)
        stores = [s for s in self.versioned if getattr(s, "archive_name", None)]
        metas = [self.shelf.meta(f"{prefix}/{s.archive_name}") for s in stores]  # type: ignore[attr-defined]
        if not stores or any(m is None for m in metas):
            raise CheckpointError(f"nothing on the shelf at {prefix}")
        meta = metas[0]
        assert meta is not None
        about = meta["checkpoint"]
        base = None
        if meta.get("base") is not None:
            base = self._import(f"{prefix.rsplit('/', 1)[0]}/{meta['base']}", who)
        cid = self.store.next_checkpoint_id()
        parts: dict[str, str] = {}
        for store in stores:
            parts.update(store.parts_for(cid))  # type: ignore[attr-defined]
        for store in stores:
            stream = self.shelf.get(f"{prefix}/{store.archive_name}")  # type: ignore[attr-defined]
            store.receive(parts, stream, source=meta["parts"])  # type: ignore[attr-defined]
        name = about.get("name")
        if name and self.store.name_taken(name):
            name = None  # ours already: the import goes by its id
        cp = self.store.add_checkpoint(
            name=name,
            message=f"imported from {prefix}: {about.get('message')}",
            kind=about.get("kind") or "imported",
            who=who,
            fake_time=about["fake_time"],
            offset_seconds=int(about.get("offset_seconds") or 0),
            parts=parts,
            parent=base["id"] if base else None,
            stage=about.get("stage"),
            fingerprint=about.get("fingerprint"),
            value=about.get("value"),
            head=False,
        )
        self.store.add_archive(cp["id"], shelf=self.shelf.url, prefix=prefix, base=base["id"] if base else None,
                               parts=parts, size=sum(int(m["bytes"]) for m in metas if m))  # fmt: skip
        return self._get(str(cp["id"]))

    def unarchive(self, ref: str) -> dict:
        """Bring a dropped checkpoint's data back from the shelf (without restoring it)."""
        with self.lock:
            cp = self._get(ref)
            return cp if cp["parts"] else self._unarchive(cp)

    def drop(self, ref: str, forever: bool = False) -> dict:
        """Free checkpoint `ref`'s data (a volume snapshot holds what's changed
        since, and they add up). Named and stage checkpoints are kept, and so is
        the one the workload is on. With a shelf, it's archived first and can
        be restored still; without one it stays in the tree, unrestorable.

        `forever`: its data goes from the volume and the shelf both, named or a
        stage's too (asked for by name: prune never does this). Not while an
        archive elsewhere was taken relative to it (that one couldn't be made
        again): forget those first. It stays in the tree, a clock reading."""
        cp = self._get(ref)
        if (cp["name"] or cp.get("stage")) and not forever:
            raise CheckpointError(f"checkpoint {cp['id']} is named or a stage's: keeping it")
        with self.lock:
            if cp["id"] == self.store.head() and not forever:
                raise CheckpointError(f"checkpoint {cp['id']} is where the workload is: keeping it")
            if forever:  # the live data isn't the snapshot's: only the way back to it goes
                needed = self.store.archives_based_on(cp["id"])
                if needed:
                    raise CheckpointError(
                        f"checkpoint {cp['id']} is the base of archived checkpoint(s) {needed}: "
                        "drop those forever first"
                    )
            elif self.shelf is not None and cp["parts"]:
                cp = {**cp, "archive": self._archive(cp)}
            for store in self.versioned:
                drop = getattr(store, "drop", None)
                if drop is not None and cp["parts"]:
                    drop(cp["parts"])
            self.store.drop_parts(cp["id"])
            if forever and cp["archive"]:
                if self.shelf is None or cp["archive"]["shelf"] != self.shelf.url:
                    raise CheckpointError(
                        f"checkpoint {cp['id']}'s archive is on {cp['archive']['shelf']}, which isn't mounted here"
                    )
                for store in self.versioned:
                    if getattr(store, "archive_name", None):
                        self.shelf.delete(f"{cp['archive']['prefix']}/{store.archive_name}")  # type: ignore[attr-defined]
                self.store.delete_archive(cp["id"])
                cp = {**cp, "archive": None}
        return {**cp, "parts": {}}

    def prune(self, kind: str = "before-restore", keep: int = 3) -> list[int]:
        """Drop every restorable checkpoint of `kind` but the newest `keep`
        (named, stage and current ones are kept anyway); the ids dropped."""
        cps = [c for c in self.store.checkpoints(limit=1_000_000) if c["kind"] == kind and c["parts"]]
        dropped = []
        for cp in cps[keep:]:  # newest first
            try:
                self.drop(str(cp["id"]))
            except CheckpointError:
                continue
            dropped.append(cp["id"])
        return dropped

    def restores_clock(self, asked: bool | None = None) -> bool:
        """Whether a restore would put the clock back as well as the data.

        `asked` (one request) decides it, then this fermenter's `restore_clock`
        (how it was built), and failing both it happens only where the date has
        been set at all — a fermenter doing time travel. Where it isn't, the
        guest is on real time and a restore leaves it there: rewinding it would
        be a cost with no purpose, and it accumulates (restore ten stages taken
        over an hour and the guest is an hour behind, so durations measured
        across a restore are nonsense and a guest far enough behind fails
        TLS)."""
        for decided in (asked, self.restore_clock):
            if decided is not None:
                return decided
        return self.clock.is_set

    def restore(
        self,
        ref: str,
        wait_ready: bool = True,
        who: str = "unknown",
        step: Step = _nothing,
        checkpoint_first: bool = True,
        restore_clock: bool | None = None,
    ) -> dict:
        """Put every versioned store back to checkpoint `ref` (id or name), and
        the clock back to the date it was taken at if this fermenter's clock is
        being driven (see `restores_clock`; `restore_clock` decides it outright).
        With `checkpoint_first`, the state being left is checkpointed first, so
        the restore can be undone (a person restoring by hand wants that; a
        script restoring its own stages doesn't, and each one costs disk)."""
        cp = self._get(ref)
        with_clock = self.restores_clock(restore_clock)
        with self.lock:
            if not cp["parts"]:
                cp = self._unarchive(cp)  # from the shelf, or it says there's nothing to restore
            self.supervisor.stop()
            step("stop")
            left = None
            if checkpoint_first:
                left = self._checkpoint(
                    message=f"before restoring checkpoint {cp['id']}", kind="before-restore", who=who, name=None,
                    running=False,
                )  # fmt: skip
                step("checkpoint")
            for store in self.versioned:
                store.restore(cp["parts"])
            self.store.set_head(cp["id"])  # what's next descends from it: a branch
            step("restore")
            if with_clock:
                self.clock.set(dt.datetime.fromisoformat(cp["fake_time"]))
                step("clock")
            self._launch()
            step("start")
            ready = self._wait_ready(step) if wait_ready else None
        if left is not None:
            self.prune("before-restore", self.auto_keep)
        return {**self.status(), "ready": ready, "restored": cp, "previous": left, "clock_restored": with_clock}

    def relaunch(self, wait_ready: bool = True, timeout: float = 600.0, step: Step = _nothing) -> dict:
        """Restart the workload on the same clock (e.g. after the set of
        deployed services changed)."""
        with self.lock:
            self.supervisor.stop()
            step("stop")
            self._launch()
            step("start")
            ready = self._wait_ready(step, timeout) if wait_ready else None
        return {**self.status(), "ready": ready}

    def _wait_ready(self, step: Step, timeout: float = 300.0) -> bool:
        ready = self.supervisor.wait_ready(timeout)
        if ready:
            step("ready")
        return ready

    def stop(self) -> None:
        with self.lock:
            self.supervisor.stop()

    def status(self) -> dict:
        return {
            "real_now": self.clock.real_now().isoformat(),
            "fake_now": self.clock.now().isoformat(),
            "offset_seconds": round(self.clock.offset.total_seconds()),
            "set_to": self.clock.set_to,
            "set_at": self.clock.set_at,
            "real_time_checked": self.clock.checked,  # the last attached client's report, if any
            "launched_at": self.launched_at.isoformat() if self.launched_at else None,
            "workload": self.supervisor.processes(),
        }
