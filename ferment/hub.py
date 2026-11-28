"""Join the fermenters one machine is attached to, and keep what must outlive them.

    python -m ferment.hub [--port N] [--store DIR]   # a consumer's attach starts it if it isn't running
    Pins(store).add(ref, "the seed")                 # keep a blob on this machine (a consumer's `pin`)

The hub is one process per attaching machine, on a fixed port, so every
attach finds it the same way. Each attach carries a port on its fermenter's
VM to the hub (ferment.blobs.HUB_VM_PORT), which gives a fermenter one
place to ask for a blob or a claim it lacks:

    fermenter A ──asks──▶ hub ──▶ this machine's store (pinned blobs: a USB drive, say)
                             └──▶ every other attached fermenter's server, in turn

The hub keeps no record of who is attached: it reads the same files every
attach writes (ferment.attachments), so an attach that dies drops out by itself.
When no attach has been alive for IDLE_EXIT seconds, the hub exits. Nothing
depends on it between attaches: a fermenter that needs a blob waits until
someone attaches again.

The store lives where the consumer's config says (`store_dir(cfg)`: `[hub] store =
"/Volumes/Ferment/store"`), by default under ferment's state directory. Nothing runs on this machine but
the hub: it holds data, and never runs an experiment.
"""

from __future__ import annotations

import contextlib
import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse

from ferment import attachments, config
from ferment.blobs import Ref, Remote, Store, _ref

PORT = 43000  # Fixed: every attach on this machine looks for the hub here. Attaches' own ports start at 43004.
SERVICE = "ferment-hub"  # What /health says, to tell the hub from anything else on its port.
IDLE_EXIT = 60.0  # Exit after this long with no live attach.
CHECK_EVERY = 5.0


def store_dir(cfg: dict | None = None) -> Path:
    """Return where this machine keeps its blobs: `[hub] store`, or ferment's state directory."""
    configured = ((cfg or {}).get("hub") or {}).get("store")
    return Path(configured).expanduser() if configured else config.state_dir() / "store"


def url(port: int = PORT) -> str:
    return f"http://127.0.0.1:{port}"


class Pins:
    """Record which blobs this machine keeps, each with a note saying what it is."""

    def __init__(self, store: Store):
        self.store = store
        self.path = store.root / "pins.json"

    def all(self) -> dict[str, dict[str, Any]]:
        return json.loads(self.path.read_text()) if self.path.is_file() else {}

    def add(self, ref: Ref, note: str) -> None:
        pins = self.all()
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        pins[str(ref)] = {"note": note, "bytes": self.store.size(ref), "pinned_at": now}
        self._write(pins)

    def remove(self, ref: Ref) -> bool:
        pins = self.all()
        if pins.pop(str(ref), None) is None:
            return False
        self._write(pins)
        return True

    def _write(self, pins: dict[str, dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps(pins, indent=2, sort_keys=True) + "\n")
        tmp.replace(self.path)


Peers = Callable[[], dict[str, Remote]]


def attached_peers() -> dict[str, Remote]:
    """List the fermenters this machine is attached to now, each reached through its attach's tunnel."""
    return {name: Remote(a.server_url) for name, a in attachments.current().items()}


def create_app(store: Store, peers: Peers = attached_peers) -> FastAPI:
    """Build the hub: this machine's store first, then every attached fermenter's."""
    app = FastAPI(title=SERVICE)
    pins = Pins(store)

    def holders(ref: Ref, but: str | None = None) -> list[str]:
        return [name for name, peer in peers().items() if name != but and peer.has(ref)]

    @app.get("/health")
    def health():
        return {"service": SERVICE, "pid": os.getpid(), "store": str(store.root), "attached": sorted(peers())}

    @app.get("/blobs")
    def listing():
        return [{"ref": str(ref), "bytes": store.size(ref)} for ref in store.refs()]

    @app.get("/where/{digest}")
    def where(digest: str):
        """Say who has a blob: this machine ("hub") and each attached fermenter that does."""
        ref = _ref(digest)
        return {"ref": str(ref), "holders": (["hub"] if store.has(ref) else []) + holders(ref)}

    @app.head("/blobs/{digest}")
    @app.get("/blobs/{digest}")
    def blob(digest: str, but: str | None = None):
        """Serve a blob from this machine's store, or pass it along from an attached fermenter that has it.

        `but` names the fermenter asking, so the hub doesn't ask it for what it lacks.
        """
        ref = _ref(digest)
        if store.has(ref):
            return StreamingResponse(
                store.open(ref), media_type="application/octet-stream", headers={"content-length": str(store.size(ref))}
            )
        for name in holders(ref, but):
            peer = peers()[name]
            upstream = httpx.stream("GET", f"{peer.url}/blobs/{ref.sha256}", timeout=httpx.Timeout(30, read=600))
            r = upstream.__enter__()
            if r.status_code != 200:
                upstream.__exit__(None, None, None)
                continue

            def relay(r: httpx.Response = r, upstream: Any = upstream):
                try:
                    yield from r.iter_bytes(1 << 20)
                finally:
                    upstream.__exit__(None, None, None)

            return StreamingResponse(relay(), media_type="application/octet-stream")
        raise HTTPException(404, f"no blob {ref}: not pinned here, and no attached fermenter has it")

    @app.get("/claims/{key}")
    def claim(key: str, but: str | None = None):
        """Find what computing `key` produced: in this machine's store, else on an attached fermenter."""
        try:
            found = store.claimed(key)
        except ValueError as e:
            raise HTTPException(422, str(e)) from None
        if found is not None:
            return found
        for name, peer in peers().items():
            if name != but and (found := peer.claimed(key)) is not None:
                return found
        raise HTTPException(404, f"no claim {key}: nobody attached has computed it")

    @app.get("/pins")
    def list_pins():
        return pins.all()

    @app.post("/pins/{digest}")
    def pin(digest: str, note: str = ""):
        """Copy a blob into this machine's store, from whichever attached fermenter has it, and keep it."""
        ref = _ref(digest)
        if not store.has(ref):
            for name in holders(ref):
                if peers()[name].copy(ref, store):
                    break
            else:
                raise HTTPException(404, f"no attached fermenter has {ref}")
        pins.add(ref, note)
        return {"ref": str(ref), **pins.all()[str(ref)]}

    @app.delete("/pins/{digest}")
    def unpin(digest: str, drop: bool = False):
        """Stop keeping a blob. With `drop`, delete its bytes from this machine too."""
        ref = _ref(digest)
        if not pins.remove(ref):
            raise HTTPException(404, f"{ref} isn't pinned")
        if drop:
            store.drop(ref)
        return {"ref": str(ref), "dropped": drop}

    return app


def running(port: int = PORT) -> dict[str, Any] | None:
    """Return the hub's /health if the hub answers on `port`, else None (nothing there, or something else)."""
    try:
        r = httpx.get(f"{url(port)}/health", timeout=2)
        body = r.json() if r.status_code == 200 else {}
    except (httpx.HTTPError, ValueError):
        return None
    return body if body.get("service") == SERVICE else None


class PortTaken(RuntimeError):
    """Raised when something other than the hub holds the hub's port."""


def ensure(port: int = PORT, wait_s: float = 15.0) -> dict[str, Any]:
    """Start the hub unless it's already running, and return its /health.

    Start it detached, in a session of its own, so it outlives the attach that started it and serves
    the others. It exits by itself once no attach is alive (serve).
    """
    if (health := running(port)) is not None:
        return health
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", port))
        except OSError as e:
            raise PortTaken(f"port {port} is taken by something that isn't the hub") from e
    log = config.state_dir() / "hub.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("ab") as out:
        subprocess.Popen(
            [sys.executable, "-m", "ferment.hub", "--port", str(port)],
            stdin=subprocess.DEVNULL, stdout=out, stderr=out, start_new_session=True,
        )  # fmt: skip
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        if (health := running(port)) is not None:
            return health
        time.sleep(0.2)
    raise RuntimeError(f"the hub didn't start within {wait_s:.0f}s (see {log})")


def idle_watch(stop: Callable[[], None], alive: Callable[[], bool], idle_exit: float = IDLE_EXIT,
               every: float = CHECK_EVERY, sleep: Callable[[float], None] = time.sleep) -> None:  # fmt: skip
    """Call `stop` once `alive` has been false for `idle_exit` seconds, checking every `every`."""
    idle = 0.0
    while idle < idle_exit:
        sleep(every)
        idle = 0.0 if alive() else idle + every
    stop()


def serve(port: int = PORT, root: Path | None = None) -> None:
    """Run the hub on the store at `root` (default: store_dir()) until no attach has been alive for IDLE_EXIT s."""
    store = Store(root or store_dir())
    server = uvicorn.Server(uvicorn.Config(create_app(store), host="127.0.0.1", port=port, log_level="warning"))

    def stop() -> None:
        print(f"hub: no attach for {IDLE_EXIT:.0f}s, exiting", flush=True)
        server.should_exit = True

    threading.Thread(target=idle_watch, args=(stop, lambda: bool(attachments.current())), daemon=True).start()
    print(f"hub: serving {store.root} on {url(port)} (pid {os.getpid()})", flush=True)
    with contextlib.suppress(KeyboardInterrupt):
        server.run()


if __name__ == "__main__":
    args = sys.argv[1:]
    serve(int(args[args.index("--port") + 1]) if "--port" in args else PORT,
          Path(args[args.index("--store") + 1]).expanduser() if "--store" in args else None)  # fmt: skip
