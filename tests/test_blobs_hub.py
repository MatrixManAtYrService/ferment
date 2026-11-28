import hashlib

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from ferment import blobs, hub
from ferment.blobs import Corrupt, Ref, Remote, Store, Unavailable


def ref_of(data: bytes) -> Ref:
    return Ref(hashlib.sha256(data).hexdigest())


def test_a_blob_is_named_by_its_content(tmp_path):
    store = Store(tmp_path)
    ref = store.put([b"hello ", b"world"])
    assert ref == ref_of(b"hello world")
    assert store.read(ref) == b"hello world"
    assert list(store.refs()) == [ref]
    assert Ref.parse(str(ref)) == ref
    assert Ref.parse(ref.sha256) == ref


def test_bytes_that_do_not_match_their_ref_are_not_kept(tmp_path):
    store = Store(tmp_path)
    with pytest.raises(Corrupt):
        store.put([b"tampered"], expect=ref_of(b"original"))
    assert list(store.refs()) == []
    assert not list((tmp_path / "tmp").iterdir())


def test_refs_are_sha256_only():
    with pytest.raises(ValueError, match="sha256"):
        Ref.parse("blake3:" + "0" * 64)
    with pytest.raises(ValueError, match="hex"):
        Ref("abc")


def test_claims_record_what_a_computation_produced(tmp_path):
    store = Store(tmp_path)
    assert store.claimed("arm-abc") is None
    store.claim("arm-abc", {"trail": "sha256:" + "1" * 64})
    assert store.claimed("arm-abc") == {"trail": "sha256:" + "1" * 64}
    with pytest.raises(ValueError):
        store.claim("../escape", {})


class Wire:
    """Route httpx calls to in-process apps by base URL, as tunnels would carry them."""

    def __init__(self, monkeypatch):
        self.clients: dict[str, TestClient] = {}
        monkeypatch.setattr(httpx, "head", lambda url, **kw: self._call("HEAD", url))
        monkeypatch.setattr(httpx, "get", lambda url, **kw: self._call("GET", url))
        monkeypatch.setattr(httpx, "stream", lambda method, url, **kw: self._stream(method, url))

    def add(self, base: str, app: FastAPI) -> Remote:
        self.clients[base] = TestClient(app)
        return Remote(base)

    def _split(self, url: str) -> tuple[TestClient, str]:
        for base, client in self.clients.items():
            if url.startswith(base):
                return client, url[len(base) :]
        raise httpx.ConnectError(f"nothing at {url}")

    def _call(self, method: str, url: str):
        client, path = self._split(url)
        return client.request(method, path)

    def _stream(self, method: str, url: str):
        client, path = self._split(url)
        return client.stream(method, path)


def fermenter_app(store: Store) -> FastAPI:
    app = FastAPI()
    app.include_router(blobs.router(store))
    return app


@pytest.fixture
def world(tmp_path, monkeypatch):
    wire = Wire(monkeypatch)
    a, b, host = Store(tmp_path / "a"), Store(tmp_path / "b"), Store(tmp_path / "host")
    peers = {"skillet": wire.add("http://a", fermenter_app(a)), "skillet-b": wire.add("http://b", fermenter_app(b))}
    the_hub = wire.add("http://hub", hub.create_app(host, lambda: peers))
    return a, b, host, the_hub, wire, peers


def test_a_fermenter_gets_a_blob_another_fermenter_has(world):
    a, b, _host, the_hub, _wire, _peers = world
    ref = a.put_bytes(b"the 11-01 save state")
    blobs.fetch(ref, into=b, hub=the_hub, wait=False)
    assert b.read(ref) == b"the 11-01 save state"


def test_a_blob_nobody_has_is_unavailable(world):
    _a, b, _host, the_hub, _wire, _peers = world
    with pytest.raises(Unavailable):
        blobs.fetch(ref_of(b"never stored"), into=b, hub=the_hub, wait=False)


def test_a_pinned_blob_outlives_the_fermenter_that_made_it(world):
    a, b, host, the_hub, wire, peers = world
    ref = a.put_bytes(b"worked hard for this")
    client = wire.clients["http://hub"]
    pinned = client.post(f"/pins/{ref.sha256}", params={"note": "11-01 save state"}).json()
    assert pinned["note"] == "11-01 save state" and host.has(ref)
    del peers["skillet"]  # The fermenter is destroyed.
    assert client.get(f"/where/{ref.sha256}").json()["holders"] == ["hub"]
    blobs.fetch(ref, into=b, hub=the_hub, wait=False)
    assert b.read(ref) == b"worked hard for this"
    assert client.delete(f"/pins/{ref.sha256}", params={"drop": True}).json()["dropped"]
    assert not host.has(ref)


def test_the_hub_finds_a_claim_on_another_fermenter(world):
    a, _b, _host, the_hub, _wire, _peers = world
    a.claim("arm-123", {"trail": "sha256:" + "2" * 64})
    assert the_hub.claimed("arm-123") == {"trail": "sha256:" + "2" * 64}
    assert the_hub.claimed("arm-nobody") is None


def test_the_hub_says_what_it_is(world):
    *_, wire, _peers = world
    health = wire.clients["http://hub"].get("/health").json()
    assert health["service"] == hub.SERVICE and health["attached"] == ["skillet", "skillet-b"]


def test_the_hub_stops_once_no_attach_has_been_alive_for_long_enough():
    alive = iter([True, True, False, False, True, False, False, False])
    slept, stopped = [], []
    hub.idle_watch(lambda: stopped.append(True), lambda: next(alive), idle_exit=15, every=5, sleep=slept.append)
    assert stopped == [True]
    assert len(slept) == 8  # It started over when an attach came back, then waited out three idle checks.


def test_something_else_on_the_hub_port_is_not_the_hub(monkeypatch):
    class NotTheHub:
        status_code = 200

        def json(self):
            return {"service": "grafana"}

    monkeypatch.setattr(httpx, "get", lambda url, **kw: NotTheHub())
    assert hub.running() is None
