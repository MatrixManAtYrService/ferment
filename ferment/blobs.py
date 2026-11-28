"""Keep data by the hash of its content, and results by the hash of what made them.

    ref = store.put(chunks)             # Ref("sha256:9f2c...")
    store.open(ref)                     # the same bytes, anywhere that has them
    store.claim(key, {"trail": ...})    # "computing `key` gave this"
    store.claimed(key)

A `Store` holds two things in a directory:

- **Blobs**, named by the sha256 of their bytes (`blobs/ab/cdef...`). A ref
  names the same bytes on every machine, so an experiment can require a ref
  without saying where it lives, and whoever has it can supply it.
- **Claims**, named by a fingerprint of some computation's inputs
  (`claims/<key>.json`). A claim records what the computation produced:
  small JSON that usually holds refs. Claims are how one fermenter learns
  what another already computed.

Every fermenter has a store on its shelf, and a machine that attaches to
fermenters has one of its own (ferment.hub), where it can pin blobs so
they outlive every fermenter. `fetch` gets a missing blob from the hub, which
finds it in its own store or on another attached fermenter.
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import json
import os
import re
import tempfile
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import httpx
from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse

CHUNK = 1 << 20
HEX = re.compile(r"^[0-9a-f]{64}$")
KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,200}$")
ALGORITHM = "sha256"

# The hub's port on the VM's loopback (attach carries it to the hub: ferment.hub), just below
# ferment.outbound's.
HUB_VM_PORT = 18438


@dataclasses.dataclass(frozen=True)
class Ref:
    """Name a blob by its content: `sha256:<64 hex digits>`."""

    sha256: str

    def __post_init__(self) -> None:
        if not HEX.fullmatch(self.sha256):
            raise ValueError(f"Ref({self.sha256!r}): give 64 lowercase hex digits")

    @classmethod
    def parse(cls, text: str) -> Ref:
        """Read `sha256:<hex>` (or the bare hex)."""
        algorithm, sep, digest = text.rpartition(":")
        if sep and algorithm != ALGORITHM:
            raise ValueError(f"{text!r}: only {ALGORITHM} refs exist")
        return cls(digest)

    def __str__(self) -> str:
        return f"{ALGORITHM}:{self.sha256}"

    @property
    def short(self) -> str:
        return f"{ALGORITHM}:{self.sha256[:12]}"


class Corrupt(RuntimeError):
    """Raised when bytes don't hash to the ref they were asked for under."""


class Store:
    """Hold blobs and claims in a directory."""

    def __init__(self, root: Path):
        self.root = root

    def path(self, ref: Ref) -> Path:
        return self.root / "blobs" / ref.sha256[:2] / ref.sha256[2:]

    def has(self, ref: Ref) -> bool:
        return self.path(ref).is_file()

    def size(self, ref: Ref) -> int:
        return self.path(ref).stat().st_size

    def put(self, chunks: Iterable[bytes], expect: Ref | None = None) -> Ref:
        """Store `chunks` and return their ref.

        Write to a temporary file and rename it once the hash is known, so a reader never sees half a
        blob. With `expect`, raise Corrupt and keep nothing when the bytes hash to anything else.
        """
        (self.root / "tmp").mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        fd, tmp = tempfile.mkstemp(dir=self.root / "tmp")
        try:
            with os.fdopen(fd, "wb") as out:
                for chunk in chunks:
                    digest.update(chunk)
                    out.write(chunk)
            ref = Ref(digest.hexdigest())
            if expect is not None and ref != expect:
                raise Corrupt(f"asked for {expect}, got bytes that hash to {ref}")
            final = self.path(ref)
            final.parent.mkdir(parents=True, exist_ok=True)
            os.replace(tmp, final)
            return ref
        finally:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp)

    def put_bytes(self, data: bytes) -> Ref:
        return self.put([data])

    def put_file(self, path: Path) -> Ref:
        """Store a file's content.

        Link the file into the store when both are on one filesystem, so a large file (a save state's
        bundle) takes its space once. Copy it otherwise.
        """
        digest = hashlib.sha256()
        for chunk in _read(path):
            digest.update(chunk)
        ref = Ref(digest.hexdigest())
        if not self.has(ref):
            final = self.path(ref)
            final.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.link(path, final)
            except OSError:
                self.put(_read(path), expect=ref)
        return ref

    def open(self, ref: Ref) -> Iterator[bytes]:
        """Yield the blob's bytes. Raise KeyError when the store lacks it."""
        if not self.has(ref):
            raise KeyError(str(ref))
        return _read(self.path(ref))

    def read(self, ref: Ref) -> bytes:
        return b"".join(self.open(ref))

    def refs(self) -> Iterator[Ref]:
        blobs = self.root / "blobs"
        for sub in sorted(blobs.iterdir()) if blobs.is_dir() else []:
            for f in sorted(sub.iterdir()):
                if HEX.fullmatch(sub.name + f.name):
                    yield Ref(sub.name + f.name)

    def drop(self, ref: Ref) -> None:
        self.path(ref).unlink(missing_ok=True)

    # Claims: what a computation produced, by the fingerprint of its inputs.

    def _claim_path(self, key: str) -> Path:
        if not KEY.fullmatch(key):
            raise ValueError(f"claim key {key!r}: letters, digits, '.', '_' and '-' only")
        return self.root / "claims" / f"{key}.json"

    def claim(self, key: str, value: dict[str, Any]) -> None:
        """Record that computing `key` produced `value`."""
        path = self._claim_path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
        tmp.replace(path)

    def claimed(self, key: str) -> dict[str, Any] | None:
        path = self._claim_path(key)
        return json.loads(path.read_text()) if path.is_file() else None


def _read(path: Path) -> Iterator[bytes]:
    with path.open("rb") as f:
        while chunk := f.read(CHUNK):
            yield chunk


def router(store: Store) -> APIRouter:
    """Serve a store's blobs and claims to whoever can reach this server (the hub, through an attach)."""
    r = APIRouter()

    @r.get("/blobs")
    def listing():
        return [{"ref": str(ref), "bytes": store.size(ref)} for ref in store.refs()]

    @r.head("/blobs/{digest}")
    @r.get("/blobs/{digest}")
    def blob(digest: str):
        ref = _ref(digest)
        if not store.has(ref):
            raise HTTPException(404, f"no blob {ref} here")
        return StreamingResponse(
            store.open(ref), media_type="application/octet-stream", headers={"content-length": str(store.size(ref))}
        )

    @r.get("/claims/{key}")
    def claim(key: str):
        try:
            found = store.claimed(key)
        except ValueError as e:
            raise HTTPException(422, str(e)) from None
        if found is None:
            raise HTTPException(404, f"no claim {key} here")
        return found

    return r


def _ref(digest: str) -> Ref:
    try:
        return Ref.parse(digest)
    except ValueError as e:
        raise HTTPException(422, str(e)) from None


class Unavailable(RuntimeError):
    """Raised when nobody reachable has a blob or claim."""


@dataclasses.dataclass(frozen=True)
class Remote:
    """Reach another store over HTTP: the hub, or a fermenter's server."""

    url: str
    timeout: float = 30.0

    def has(self, ref: Ref) -> bool:
        try:
            return httpx.head(f"{self.url}/blobs/{ref.sha256}", timeout=self.timeout).status_code == 200
        except httpx.HTTPError:
            return False

    def reachable(self) -> bool:
        try:
            return httpx.get(f"{self.url}/blobs", timeout=self.timeout).status_code == 200
        except httpx.HTTPError:
            return False

    def copy(self, ref: Ref, into: Store) -> bool:
        """Copy `ref` into `into`, checking its hash. Return False when the remote lacks it or can't be reached."""
        try:
            patient = httpx.Timeout(self.timeout, read=600)
            with httpx.stream("GET", f"{self.url}/blobs/{ref.sha256}", timeout=patient) as r:
                if r.status_code != 200:
                    return False
                into.put(r.iter_bytes(CHUNK), expect=ref)
                return True
        except httpx.HTTPError:
            return False

    def claimed(self, key: str) -> dict[str, Any] | None:
        try:
            r = httpx.get(f"{self.url}/claims/{key}", timeout=self.timeout)
        except httpx.HTTPError:
            return None
        return r.json() if r.status_code == 200 else None


def fetch(ref: Ref, into: Store, hub: Remote, poll_s: float = 30.0, wait: bool = True) -> None:
    """Make sure `into` has `ref`, getting it through the hub if it doesn't.

    The hub answers only while someone is attached, and has the blob only if its own store or another
    attached fermenter does. With `wait`, keep asking until it arrives; the caller says what the run
    is waiting on (ferment.lab.outcome.waiting). Without, raise Unavailable at once.
    """
    while not into.has(ref):
        if hub.copy(ref, into):
            return
        if not wait:
            raise Unavailable(f"{ref} isn't here, and the hub at {hub.url} can't supply it")
        time.sleep(poll_s)
