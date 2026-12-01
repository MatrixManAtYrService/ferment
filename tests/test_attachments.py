import json
import subprocess

import pytest

from ferment import attachments
from ferment.attachments import AttachError


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("FERMENT_CONFIG", str(tmp_path / "config.toml"))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.delenv("FMNT_SERVER_URL", raising=False)
    monkeypatch.delenv("FMNT_USE", raising=False)


def free(port):
    return True


def test_second_fermenter_gets_the_next_slot():
    assert attachments.claim("toaster", free) == (43004, 43005)
    attachments.record("toaster", 43004, 43005)
    assert attachments.claim("skillet", free) == (43014, 43015)


def test_a_second_attach_is_told_who_holds_the_first():
    import os

    a = attachments.record("toaster", 43004, 43005)
    with pytest.raises(AttachError, match=f"already attached to toaster .*pid {os.getpid()}, since {a.since[:10]}"):
        attachments.claim("toaster", free)


def test_a_port_someone_else_holds_is_skipped():
    assert attachments.claim("skillet", lambda port: port not in (43004, 43015)) == (43024, 43025)


def test_a_fermenter_gets_its_last_slot_back():
    attachments.release(attachments.record("skillet", 43034, 43035))
    assert attachments.claim("skillet", free) == (43034, 43035)
    assert attachments.claim("other", free) == (43004, 43005)


def test_an_attach_that_died_does_not_count(tmp_path):
    dead = subprocess.Popen(["true"])
    dead.wait()
    a = attachments.record("skillet", 43004, 43005)
    path = tmp_path / "state" / "ferment" / "attached" / "skillet.json"
    path.write_text(json.dumps({**json.loads(path.read_text()), "pid": dead.pid}))
    assert attachments.current() == {}
    assert attachments.claim("skillet", free) == (43004, 43005)
    attachments.release(a)  # not ours any more: left alone
    assert path.exists()


def test_resolve_needs_use_only_when_ambiguous():
    with pytest.raises(AttachError, match="not attached to a fermenter"):
        attachments.resolve(None)
    attachments.record("toaster", 43004, 43005)
    assert attachments.resolve(None).name == "toaster"
    attachments.record("skillet", 43014, 43015)
    with pytest.raises(AttachError, match="FMNT_USE") as e:
        attachments.resolve(None)
    assert "toaster" in str(e.value) and "http://localhost:43014" in str(e.value)
    assert attachments.resolve("skillet").server_url == "http://localhost:43014"
    with pytest.raises(AttachError, match="not attached to pan"):
        attachments.resolve("pan")


def test_server_url_follows_fmnt_use(monkeypatch):
    from ferment.lab.fermenter import FermenterError, server_url

    attachments.record("toaster", 43004, 43005)
    attachments.record("skillet", 43014, 43015)
    with pytest.raises(FermenterError, match="several"):
        server_url()
    monkeypatch.setenv("FMNT_USE", "skillet")
    assert server_url() == "http://localhost:43014"
    monkeypatch.setenv("FMNT_SERVER_URL", "http://f")
    assert server_url() == "http://f"
