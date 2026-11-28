"""Needs: work waiting for something only an attached client can provide.

A fermenter can't reach some things itself (a package mirror behind a VPN, a
private git host), and the clients that can come and go: a laptop attaches
for an hour, closes its lid, comes back tomorrow. So work that needs one of
them waits for it instead of failing, and says what it's waiting for.

A capability names what's needed, in the same terms attached sessions
advertise what they serve:

    relay:<host>:<port>   the VM reaches host:port through a client (ferment.relay)
    fetch:<git host>      a client fetches code from that host for the VM (ferment.fulfill)
    data:<source>         a client gets data from that source for the VM (ferment.data)

A client that's waiting registers a need with the server (`Waiting`) and
keeps it fresh while it waits, so the board can say "fmnt apply needs
someone attached who relays nexus.example.com:443 (12m)". A need nobody
refreshes lapses, like a session nobody heartbeats. Source requests are
needs too (fetch:<their repo's host>) without being registered: the board
reads them from the queue.
"""

from __future__ import annotations

import sys

import httpx

from ferment.client import WHO_HEADER, whoami


def relay(spec: str) -> str:
    """'host:port' -> its capability."""
    return f"relay:{spec}"


def fetch(host: str) -> str:
    return f"fetch:{host}"


def offered(session: dict) -> set[str]:
    """What an attached session (store.sessions()) serves."""
    return (
        {relay(r) for r in session.get("relays", [])}
        | {fetch(h) for h in session.get("fetches", [])}
        | set(session.get("provides", []))
    )


def describe(capability: str) -> str:
    kind, _, what = capability.partition(":")
    if kind == "relay":
        return f"someone attached who relays {what}"
    if kind == "fetch":
        return f"someone attached who fetches from {what}"
    if kind == "data":
        return f"someone attached who gets data from {what}"
    return f"someone attached who provides {capability}"


class Waiting:
    """`with Waiting(url, capability, purpose) as w:` while a client waits;
    call `w.beat()` every so often. Leaving the block closes the need: met
    if it ended normally, given up if by an exception (ctrl-c).

    Advisory: the board learns what's waiting, nothing depends on it, so a
    server that predates needs (404) or a blip is ignored.
    """

    def __init__(self, server_url: str, capability: str, purpose: str):
        self.url = server_url
        self.capability = capability
        self.purpose = purpose
        self.id: int | None = None
        self.headers = {WHO_HEADER: whoami()}

    def _call(self, method: str, path: str, **kw) -> httpx.Response | None:
        try:
            return httpx.request(method, f"{self.url}{path}", headers=self.headers, timeout=10, **kw)
        except httpx.HTTPError:
            return None

    def __enter__(self) -> Waiting:
        r = self._call("POST", "/needs", json={"capability": self.capability, "purpose": self.purpose})
        if r is not None and r.status_code == 200:
            self.id = r.json()["id"]
        return self

    def beat(self) -> None:
        if self.id is None:  # the server wasn't reachable at first
            self.__enter__()
            return
        r = self._call("POST", f"/needs/{self.id}/heartbeat")
        if r is not None and r.status_code == 404:  # lapsed (e.g. this machine slept): register anew
            self.id = None
            self.__enter__()

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.id is not None:
            self._call("DELETE", f"/needs/{self.id}", params={"met": exc_type is None})
        if exc_type is KeyboardInterrupt:
            print(f"gave up waiting for {describe(self.capability)}", file=sys.stderr)


class Need(str):
    """A capability an experiment needs from near its person, with what it asks of them.

        CORP_GIT = Need("fetch:git.example.com", "CORP_GIT", serves="the code under test",
                        runs="an attached client with an ssh key git.example.com accepts", for_builds=True)

    It *is* its capability string (so it compares equal to what sessions
    advertise: `offered`), and says what serving it takes. `for_builds`: only
    building code uses it, so it's met without anyone once every build is here.
    A consumer declares its own; `about` finds them by capability.
    """

    name: str
    serves: str
    runs: str
    person: str | None
    for_builds: bool

    def __new__(cls, capability: str, name: str, *, serves: str = "", runs: str = "",
                person: str | None = None, for_builds: bool = False) -> Need:  # fmt: skip
        self = super().__new__(cls, capability)
        self.name = name
        self.serves = serves or capability
        self.runs = runs or describe(capability)
        self.person = person
        self.for_builds = for_builds
        _KNOWN[capability] = self
        return self

    def __repr__(self) -> str:
        return f"Need.{self.name}"

    def __reduce__(self):  # pickle/copy: rebuild with its description
        return (Need, (str(self), self.name), {"serves": self.serves, "runs": self.runs,
                                               "person": self.person, "for_builds": self.for_builds})  # fmt: skip

    def __setstate__(self, state: dict) -> None:
        self.__dict__.update(state)


_KNOWN: dict[str, Need] = {}


def about(capability: str) -> Need:
    """The declared Need for `capability`; a generic one for a capability nobody declared."""
    if isinstance(capability, Need):
        return capability
    known = _KNOWN.get(capability)
    if known is not None:
        return known
    out = str.__new__(Need, capability)
    out.name, out.serves, out.runs = capability, capability, describe(capability)
    out.person, out.for_builds = None, False
    return out
