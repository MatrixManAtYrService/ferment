"""The fermenter an experiment runs on, through its HTTP API: snapshots and
stages, the clock, the egress cache.

Errors raise (`FermenterError`) rather than exit, so a script can decide.
Restores and clock changes stop and start the whole workload: they take
minutes, and the calls wait for them.
"""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import hashlib
import json
import os
import sys
import time
from collections.abc import Iterator
from typing import Any, overload

import httpx

from ferment import attachments
from ferment.client import WHO_HEADER, whoami
from ferment.lab.stage import Stage

WORKLOAD_RESTART_TIMEOUT = 3600.0  # a restore or clock change: stop, swap, start, wait for ready
READY_TIMEOUT = 900.0  # waiting on for a workload the server gave up on (it waits 300 s)


class FermenterError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status  # the HTTP status, if the server answered


def server_url() -> str:
    """FMNT_SERVER_URL (as on the fermenter), else the one this machine is
    attached to: the only one, or FMNT_USE's."""
    url = os.environ.get("FMNT_SERVER_URL")
    if url:
        return url
    try:
        return attachments.resolve(os.environ.get("FMNT_USE")).server_url
    except attachments.AttachError as e:
        raise FermenterError(f"no fermenter: {e}") from None


@dataclasses.dataclass(frozen=True)
class Recording:
    """A named set of answers the egress cache serves runs from (precaching
    adds to it). `manifest`, once known, pins it: a run served other answers
    says so in its report and goes on."""

    name: str
    manifest: str | None = None

    def used(self, hits: list[dict]) -> dict:
        """What a run was served, as the report puts it: {name, manifest, matches_pinned}."""
        from ferment.egress import manifest

        got = manifest((h["key"], h["response_hash"]) for h in hits)
        pinned = None if self.manifest is None else got == self.manifest
        return {"name": self.name, "manifest": got, "matches_pinned": pinned}


@dataclasses.dataclass(frozen=True)
class Dataset:
    """Prod data as the fermenter stores it: named, made of content-addressed
    fragments. `manifest` (a hash over the fragments' keys and contents),
    once known, pins it: a run on other data says so in its report and goes on."""

    name: str
    manifest: str | None = None

    @property
    def used(self) -> dict:
        """The dataset as this fermenter has it: {name, manifest, matches_pinned}.
        A fermenter that got its data in imported checkpoints, never loading
        the dataset, has no record of it: manifest and matches_pinned None."""
        try:
            fragments = fermenter.http.get(f"/data/datasets/{self.name}")["fragments"]
        except FermenterError as e:
            if e.status != 404:
                raise
            return {"name": self.name, "manifest": None, "matches_pinned": None, "here": "imported checkpoints only"}
        got = dataset_manifest(fragments)
        pinned = None if self.manifest is None else got == self.manifest
        return {"name": self.name, "manifest": got, "matches_pinned": pinned}


def dataset_manifest(fragments: list[dict]) -> str:
    """Over each fragment's key and content hash, in a fixed order: the same data, the same manifest."""
    lines = sorted(f"{json.dumps(f['key'], sort_keys=True)}\t{f['sha256']}\n" for f in fragments)
    return hashlib.sha256("".join(lines).encode()).hexdigest()


class Http:
    """The fermenter's API; the escape hatch for what nothing here covers yet."""

    def __init__(self, base_url: str | None = None, client: httpx.Client | None = None):
        self._base_url = base_url
        self._client = client  # tests: a TestClient

    @property
    def base_url(self) -> str:
        if self._base_url is None:
            self._base_url = server_url()
        return self._base_url

    def request(self, method: str, path: str, *, timeout: float = 60.0, **kw: Any) -> Any:
        try:
            send = self._client.request if self._client else httpx.request
            r = send(method, self.base_url + path, timeout=timeout, headers={WHO_HEADER: whoami()}, **kw)
        except httpx.HTTPError as e:
            raise FermenterError(f"{method} {path}: {e!r}") from e
        if r.status_code >= 400:
            try:
                detail = r.json().get("detail", r.text)
            except ValueError:
                detail = r.text
            raise FermenterError(f"{method} {path}: {r.status_code} {detail}", r.status_code)
        return r.json() if r.content else None  # e.g. 204 No Content

    def get(self, path: str, **kw: Any) -> Any:
        return self.request("GET", path, **kw)

    def post(self, path: str, body: Any = None, **kw: Any) -> Any:
        return self.request("POST", path, json=body if body is not None else {}, **kw)

    def put(self, path: str, body: Any, **kw: Any) -> Any:
        return self.request("PUT", path, json=body, **kw)


class Egress:
    """The egress cache: outbound reads served only from a recording; every
    hit and miss numbered as it happens (`seq`), so one attempt's are those
    after the `seq` read before it (the fake clock repeats across attempts)."""

    def __init__(self, http: Http):
        self.http = http

    def use(self, recording: Recording | str) -> None:
        name = recording if isinstance(recording, str) else recording.name
        self.http.put("/egress/recording", {"name": name})

    def recording(self) -> str:
        return self.http.get("/egress/recording")["name"]

    def seq(self) -> int:
        return self.http.get("/egress/stats")["seq"]

    def misses(self, after: int | None = None, of: Recording | str | None = None) -> list[dict]:
        """What's still missing ({key, env, body, headers, count, ...}); with `after`, only what was missed since.
        `of`: another recording's (default: the one in use)."""
        return self.http.get("/egress/misses", params=_params(after=after, cache_name=_name(of)))

    def entries(self, of: Recording | str | None = None) -> list[dict]:
        """What a recording holds ({key, status_code, bytes, stored_at, response_hash}; not the bodies)."""
        return self.http.get("/egress/entries", params=_params(cache_name=_name(of)))

    def clear(self, recording: Recording | str, unit_of: tuple[str, str] | None = None) -> int:
        """Forget `recording`'s answers (all of them, or only one composed read's units:
        `unit_of` = (method, path)), so what's published next is all it serves; how many went."""
        body: dict = {"cache_name": _name(recording)}
        if unit_of is not None:
            body |= {"method": unit_of[0], "path": unit_of[1]}
        return self.http.post("/egress/cache/clear", body)["dropped"]

    def hits(self, after: int = 0) -> list[dict]:
        """Every entry served since `after`: {seq, key, response_hash}."""
        return self.http.get("/egress/hits", params={"after": after})

    def stats(self) -> dict:
        return self.http.get("/egress/stats")


def _name(recording: Recording | str | None) -> str | None:
    return recording.name if isinstance(recording, Recording) else recording


def _params(**params: object) -> dict:
    return {k: v for k, v in params.items() if v is not None}


class Fermenter:
    def __init__(self, base_url: str | None = None, client: httpx.Client | None = None):
        self.http = Http(base_url, client)
        self.egress = Egress(self.http)
        # Inputs a run adds to every stage's fingerprint (e.g. the stack's commits).
        self.inputs: dict[str, str] = {}

    def snapshot(self, name: str | None = None, message: str | None = None) -> dict:
        """A btrfs snapshot of the workload's data, taken running."""
        return self.http.post("/checkpoints", {"message": message or f"snapshot {name or ''}".strip(), "name": name})

    @overload
    def restore[T](self, target: Stage[T], *, keep_where_it_was: bool = False) -> T: ...
    @overload
    def restore(self, target: str | int, *, keep_where_it_was: bool = False) -> None: ...

    def restore[T](self, target: Stage[T] | str | int, *, keep_where_it_was: bool = False) -> T | None:
        """Back to a checkpoint (name or id), or to a stage: its snapshot if
        this fermenter made one from the same inputs, else `after`'s (made
        first if need be), then its steps, then a snapshot of that. A stage's
        restore returns what its steps returned. `keep_where_it_was`: checkpoint
        the state being left first (a script's stages are made again from their
        inputs, so by default it isn't: each such checkpoint pins disk)."""
        if not isinstance(target, Stage):
            self._restore(str(target), keep_where_it_was)
            return None
        fp = target.fingerprint(self.inputs)
        found = _usable(self.http.get(f"/stages/{target.name}", params={"fingerprint": fp}))
        if found:
            cp = found[0]
            _say(f"stage {target.name}: restoring checkpoint {cp['id']}")
            self._restore(str(cp["id"]), keep_where_it_was)
            return target.load(cp["value"])
        older = self.http.get(f"/stages/{target.name}")
        _say(
            f"stage {target.name}: "
            + (f"{len(older)} snapshot(s) from other inputs; making it again" if older else "making it")
        )
        if target.after is not None:
            self.restore(target.after, keep_where_it_was=keep_where_it_was)
        with self.mark(f"stage {target.name}"):
            value = target()
        cp = self.http.post(
            "/checkpoints",
            {"message": f"stage {target.name}", "stage": target.name, "fingerprint": fp, "value": target.dump(value)},
        )
        _say(f"stage {target.name}: made, checkpoint {cp['id']}")
        return value

    def prune(self, kind: str = "before-restore", keep: int = 2) -> list:
        """Free the data of all but the newest `keep` automatic checkpoints of `kind`
        (every restore takes one of where it was: a long experiment's restores
        would otherwise fill the volume). Named and stage checkpoints are kept."""
        out = self.http.request("POST", "/checkpoints/prune", params={"kind": kind, "keep": keep}, timeout=3600)
        return out["dropped"]

    def commit_of(self, label: str, repo: str, branch: str, timeout_s: float = 6 * 3600) -> str:
        """`branch`'s newest commit in `repo`, from someone attached who can fetch it
        (e.g. on the VPN; the fermenter then has it too). Waits for them."""
        req = self.http.post("/source-requests", {"name": label, "repo": repo, "ref": branch})
        _say(f"{label}: asked for {branch}'s newest commit")
        deadline = time.monotonic() + timeout_s
        while req["status"] in ("pending", "claimed"):
            if time.monotonic() > deadline:
                raise FermenterError(f"{label}: nobody delivered {repo} {branch} in {timeout_s / 3600:.0f}h")
            time.sleep(3)
            req = self.http.get(f"/source-requests/{req['id']}")
        if req["status"] == "failed":
            raise FermenterError(f"{label}: {req.get('claimed_by')} couldn't fetch {branch}: {req.get('error')}")
        _say(f"{label}: {branch} is {req['commit_sha'][:12]}")
        return req["commit_sha"]

    @contextlib.contextmanager
    def mark(self, label: str) -> Iterator[dict | None]:
        """Name the stretch of time inside the `with` (ferment.measure), so what the
        VMs used then can be read later (ferment.measure). None from a server
        that doesn't measure (the work goes on regardless)."""
        try:
            m = self.http.post("/measure/marks", {"label": label})
        except Exception:  # noqa: BLE001 - measuring never stops the work
            m = None
        try:
            yield m
        finally:
            if isinstance(m, dict):
                with contextlib.suppress(Exception):
                    self.http.post(f"/measure/marks/{m['id']}/end")

    def measured(self, mark: dict | None) -> dict | None:
        """What the VMs used over `mark` (peak, p95, mean per number), or None."""
        if not isinstance(mark, dict):
            return None
        try:
            return self.http.get("/measure/summary", params={"mark": mark["id"]})
        except Exception:  # noqa: BLE001
            return None

    def value[T](self, target: Stage[T]) -> T:
        """What stage `target`'s steps returned, from its snapshot made from the same
        inputs, without restoring it (e.g. a later stage reading an earlier one's)."""
        found = _usable(
            self.http.get(f"/stages/{target.name}", params={"fingerprint": target.fingerprint(self.inputs)})
        )
        if not found:
            raise FermenterError(f"stage {target.name} hasn't been made from these inputs here (restore it first)")
        return target.load(found[0]["value"])

    def adopt[T](self, target: Stage[T], checkpoint: str | int, value: T) -> dict:
        """Make an existing checkpoint (taken by hand) `target`'s snapshot, from
        the inputs it has now, with `value` as what its steps would have returned."""
        return self.http.post(
            f"/checkpoints/{checkpoint}/stage",
            {"stage": target.name, "fingerprint": target.fingerprint(self.inputs), "value": target.dump(value)},
        )

    def _restore(self, ref: str, keep_where_it_was: bool = False) -> dict:
        _say(f"restoring checkpoint {ref}: the workload stops, gets its data back, starts again...")
        started = time.monotonic()
        first = {"checkpoint_first": keep_where_it_was}
        out = self.http.request(
            "POST", f"/checkpoints/{ref}/restore", json={}, params=first, timeout=WORKLOAD_RESTART_TIMEOUT
        )
        restored = (out.get("restored") or {}).get("id", ref)
        previous = (out.get("previous") or {}).get("id")
        where = f"; where it was: checkpoint {previous}" if previous is not None else ""
        ready = "ready" if out.get("ready") else "NOT ready"
        # The clock only went back if this fermenter's date is being driven;
        # saying so otherwise is how a run comes to report a negative duration.
        clock = f"clock {str(out.get('fake_now', '?'))[:19]}, " if out.get("clock_restored") else ""
        _say(f"restored checkpoint {ref} ({restored}) in {time.monotonic() - started:.0f}s: "
             f"{clock}workload {ready}{where}")  # fmt: skip
        if out.get("ready") is False:  # the server stopped waiting; None: it was told not to wait
            self.await_ready()
        return out

    def await_ready(self, timeout_s: float = READY_TIMEOUT, poll_s: float = 10.0) -> None:
        """Until every workload process says it's ready: the server waits only so
        long for a restart (a service slow to start, or one restarted after a
        failed start, comes up later). Raises if it hasn't after `timeout_s`."""
        started = time.monotonic()
        while True:
            waiting = [p["name"] for p in self.http.get("/status").get("workload", []) if not p.get("ready")]
            if not waiting:
                _say(f"workload ready after another {time.monotonic() - started:.0f}s")
                return
            if time.monotonic() - started > timeout_s:
                raise FermenterError(
                    f"workload not ready after {timeout_s / 60:.0f} more minutes: {', '.join(waiting)}"
                )
            time.sleep(poll_s)

    def sql(self, statement: str, database: str | None = None, timeout: float = 330.0) -> list[dict[str, str | None]]:
        """Run SQL on the workload's MySQL (the server runs its client; it gives up
        at 300 s); the last result set's rows, values as text (NULL as None)."""
        out = self.http.post("/db/sql", {"sql": statement, "database": database}, timeout=timeout)["output"]
        return parse_table(out)

    def restart_with_new_system_datetime(self, at: dt.datetime, *, keep_where_it_was: bool = False) -> dict:
        """Stop the workload's processes, set its VM's clock to `at`, start them
        again and wait for ready (the VM stays up). `keep_where_it_was`:
        checkpoint where it was first (a stage around it captures what a script
        needs; by default it isn't)."""
        if at.tzinfo is None:
            raise FermenterError(f"give {at} a timezone")
        _say(f"moving the clock to {at.isoformat()}: the workload stops and starts again...")
        started = time.monotonic()
        out = self.http.post("/time", {"at": at.isoformat(), "checkpoint_first": keep_where_it_was},
                             timeout=WORKLOAD_RESTART_TIMEOUT)  # fmt: skip
        where = f"; where it was: checkpoint {out['checkpoint']['id']}" if out.get("checkpoint") else ""
        _say(f"clock moved in {time.monotonic() - started:.0f}s: {str(out.get('fake_now', '?'))[:19]}, "
             f"workload {'ready' if out.get('ready') else 'NOT ready'}{where}")  # fmt: skip
        if out.get("ready") is False:  # the server stopped waiting; None: it was told not to wait
            self.await_ready()
        return out


def _usable(checkpoints: list[dict]) -> list[dict]:
    """Those that can still be restored: their data is here or on the shelf (not dropped for good)."""
    return [c for c in checkpoints if c.get("parts", True) or c.get("archive")]


def parse_table(output: str) -> list[dict[str, str | None]]:
    """`mysql --table` output -> rows of the last result set it printed. Each
    set is border, header, border, rows, border; columns are cut where the
    border's `+` are, so a value holding `|` stays whole. The client pads a
    column only to about 1 KB, so a wider one's lines are shorter than the
    border: the last column runs to its line's closing `|` (put a wide one last)."""
    sets: list[list[list[str]]] = []
    borders = 0
    cuts: list[int] = []
    for line in output.splitlines():
        if line.startswith("+") and set(line) <= {"+", "-"}:
            if borders % 3 == 0:
                cuts = [i for i, ch in enumerate(line) if ch == "+"]
                sets.append([])
            borders += 1
        elif line.startswith("|") and sets:
            ends = [*cuts[1:-1], len(line.rstrip()) - 1]
            sets[-1].append([line[a + 1 : b].strip() for a, b in zip(cuts, ends, strict=False)])
    if not sets or not sets[-1]:
        return []
    header, *rows = sets[-1]
    return [{h: (None if v == "NULL" else v) for h, v in zip(header, r, strict=True)} for r in rows]


def _say(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


fermenter = Fermenter()
