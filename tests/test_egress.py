import json

from fastapi.testclient import TestClient

from ferment.egress import COMPLETE, EgressCache, cache_key, create_egress_app, manifest, response_hash, unit_key


def test_keys_are_the_recording_proxys_own():
    # eda's _cache_key: method, upstream path, then the query sorted.
    assert cache_key("get", "cos/v3/merchants/M/apps", [("limit", "5"), ("expand", "x")]) == (
        "GET cos/v3/merchants/M/apps?expand=x&limit=5"
    )
    assert cache_key("GET", "cos/v1/a", []) == "GET cos/v1/a"


def test_a_run_reads_only_the_cache_misses_fail_closed_and_writes_are_faked(tmp_path):
    cache = EgressCache(tmp_path / "egress.sqlite")
    client = TestClient(create_egress_app(cache, "fermenter"))
    miss = client.get("/proxy/na/cos/v3/apps", params={"limit": "5", "expand": "x"})
    assert miss.status_code == 511 and "precache it" in miss.text
    assert [m["key"] for m in client.get("/misses").json()] == ["GET cos/v3/apps?expand=x&limit=5"]

    # What eda's record mode sends (its _tee_to_cache payload).
    client.post("/cache/put", json={"cache_name": "fermenter", "key": "GET cos/v3/apps?expand=x&limit=5",
                                    "status_code": 200, "body": '{"apps": []}', "content_type": "application/json",
                                    "meta": {"env": "na"}})  # fmt: skip
    hit = client.get("/proxy/na/cos/v3/apps", params={"expand": "x", "limit": "5"})  # any order
    assert hit.status_code == 200 and hit.json() == {"apps": []}
    assert client.get("/misses").json() == []  # precached: no longer a miss
    assert client.post("/cache/get", json={"key": "GET cos/v3/apps?expand=x&limit=5"}).json()["hit"] is True

    assert client.post("/proxy/na/cos/v3/apps", json={"name": "x"}).status_code == 200  # never forwarded
    assert client.get("/stats").json() == {"cache": "fermenter", "entries": 1, "misses": 0, "writes_faked": 1, "seq": 2}


def test_the_cache_survives_a_restart(tmp_path):
    EgressCache(tmp_path / "e.sqlite").put("c", "GET a", 200, "x", None, {})
    assert EgressCache(tmp_path / "e.sqlite").get("c", "GET a")["body"] == "x"


def test_an_entry_from_a_wrong_route_can_be_dropped_and_is_missed_again(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    client.post("/cache/put", json={"key": "GET cos/v3/developer-apps", "status_code": 405, "body": ""})
    assert [(e["key"], e["status_code"]) for e in client.get("/entries").json()] == [("GET cos/v3/developer-apps", 405)]
    assert client.post("/cache/drop", json={"keys": ["GET cos/v3/developer-apps"]}).json() == {"dropped": 1}
    assert client.get("/proxy/na/cos/v3/developer-apps").status_code == 511


def test_a_get_with_a_body_is_keyed_by_it_and_its_miss_keeps_the_body(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    body = '["APP1","APP2"]'
    r = client.request(
        "GET", "/proxy/na/cos/v3/developer-apps", content=body, headers={"content-type": "application/json"}
    )
    assert r.status_code == 511
    (m,) = client.get("/misses").json()
    assert m["key"] == cache_key("GET", "cos/v3/developer-apps", [], body.encode()) and m["body"] == body
    assert m["key"] != cache_key("GET", "cos/v3/developer-apps", [], b'["APP3"]')


def test_a_post_under_a_read_prefix_is_a_read_keyed_by_its_body_and_others_stay_faked(tmp_path):
    client = TestClient(
        create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter", read_posts=("cos/v3/internal/app_",))
    )
    path = "cos/v3/internal/app_install_uninstall_events"
    headers = {"content-type": "text/plain", "x-clover-appenv": "usprod", "x-other": "dropped"}
    r = client.post(f"/proxy/na/{path}?start=a&stop=b", content="M1,M2", headers=headers)
    assert r.status_code == 511  # a miss, not a faked 200
    (m,) = client.get("/misses").json()
    key = cache_key("POST", path, [("start", "a"), ("stop", "b")], b"M1,M2")
    assert m["key"] == key and m["body"] == "M1,M2"
    assert m["headers"] == {"content-type": "text/plain", "x-clover-appenv": "usprod"}
    client.post("/cache/put", json={"key": key, "status_code": 200, "body": "[{}]", "content_type": "application/json"})
    assert client.post(f"/proxy/na/{path}?stop=b&start=a", content="M1,M2", headers=headers).json() == [{}]
    assert client.post("/proxy/na/cos/v3/merchants/M1/notes", content="x").status_code == 200  # still a faked write
    assert client.get("/stats").json()["writes_faked"] == 1


def test_an_attempts_hits_and_misses_are_the_ones_after_the_seq_read_before_it(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    client.post("/cache/put", json={"key": "GET cos/v1/a", "status_code": 200, "body": "a"})
    client.get("/proxy/na/cos/v1/a")
    client.get("/proxy/na/cos/v1/old")  # an earlier attempt's miss
    mark = client.get("/stats").json()["seq"]
    assert mark == 2
    client.get("/proxy/na/cos/v1/a")
    client.get("/proxy/na/cos/v1/b")
    assert [m["key"] for m in client.get("/misses", params={"after": mark}).json()] == ["GET cos/v1/b"]
    assert {m["key"] for m in client.get("/misses").json()} == {"GET cos/v1/old", "GET cos/v1/b"}
    (h,) = client.get("/hits", params={"after": mark}).json()
    assert h["key"] == "GET cos/v1/a" and h["seq"] == 3
    client.post("/cache/put", json={"key": "GET cos/v1/b", "status_code": 200, "body": "b"})
    assert client.get("/misses", params={"after": mark}).json() == []  # precached since


def test_the_manifest_covers_the_answers_served_not_how_often_or_in_what_order(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    for k in ("a", "b"):
        client.post("/cache/put", json={"key": f"GET cos/v1/{k}", "status_code": 200, "body": k})
    for k in ("a", "b", "a"):
        client.get(f"/proxy/na/cos/v1/{k}")
    mark = client.get("/stats").json()["seq"]
    for k in ("b", "a"):
        client.get(f"/proxy/na/cos/v1/{k}")
    first = client.get("/manifest").json()
    assert first["entries"] == 2 and first == client.get("/manifest", params={"after": mark}).json()
    pairs = {(h["key"], h["response_hash"]) for h in client.get("/hits").json()}
    assert manifest(pairs) == first["manifest"]

    client.post("/cache/put", json={"key": "GET cos/v1/a", "status_code": 200, "body": "changed"})
    mark = client.get("/stats").json()["seq"]
    for k in ("a", "b"):
        client.get(f"/proxy/na/cos/v1/{k}")
    assert client.get("/manifest", params={"after": mark}).json()["manifest"] != first["manifest"]


def test_runs_are_served_from_the_chosen_recording_which_survives_a_restart(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    client.post("/cache/put", json={"key": "GET cos/v1/a", "status_code": 200, "body": "old"})
    assert client.get("/recording").json() == {"name": "fermenter"}
    assert client.put("/recording", json={"name": "cycle-1024"}).json() == {"name": "cycle-1024"}
    assert client.get("/proxy/na/cos/v1/a").status_code == 511
    client.post("/cache/put", json={"key": "GET cos/v1/a", "status_code": 200, "body": "new"})  # precache: into it
    assert client.get("/proxy/na/cos/v1/a").text == "new"
    assert client.get("/stats").json()["cache"] == "cycle-1024"

    again = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    assert again.get("/proxy/na/cos/v1/a").text == "new"
    assert again.get("/entries", params={"cache_name": "fermenter"}).json()[0]["bytes"] == 3  # untouched


def test_entries_from_before_response_hashes_get_one(tmp_path):
    import sqlite3

    db = sqlite3.connect(tmp_path / "e.sqlite")
    db.executescript("""
        CREATE TABLE entries (cache TEXT NOT NULL, key TEXT NOT NULL, status_code INTEGER NOT NULL,
            body TEXT NOT NULL, content_type TEXT, meta TEXT, stored_at TEXT NOT NULL, PRIMARY KEY (cache, key));
        INSERT INTO entries VALUES ('fermenter', 'GET a', 200, 'x', NULL, '{}', '2026-10-26');""")
    db.commit()
    db.close()
    cache = EgressCache(tmp_path / "e.sqlite")
    assert cache.get("fermenter", "GET a")["response_hash"] == response_hash(200, None, "x")


def test_many_entries_are_stored_at_once_and_stop_being_misses(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    client.get("/proxy/na/cos/v1/a")
    out = client.post("/cache/put_many", json={"entries": [
        {"key": "GET cos/v1/a", "status_code": 200, "body": "a", "meta": {"synthetic": "test"}},
        {"key": "GET cos/v1/b", "status_code": 200, "body": "b"},
    ]}).json()  # fmt: skip
    assert out == {"stored": 2} and client.get("/misses").json() == []
    assert client.get("/proxy/na/cos/v1/b").text == "b"


EVENTS = "cos/v3/internal/app_metered_events"
DAY = {"start": "2026-10-23T00:00:00.000Z", "stop": "2026-10-24T00:00:00.000Z"}


def _units(client, units: dict[str, list], complete: bool = False) -> None:
    client.put("/compositions", json={"method": "POST", "path": EVENTS,
                                      "spec": {"items": "csv", "by": ["start", "stop"], "page": "page",
                                               "page_size": "pageSize"}})  # fmt: skip
    entries = [{"key": unit_key("POST", EVENTS, DAY, m), "status_code": 200, "body": json.dumps(evs)}
               for m, evs in units.items()]  # fmt: skip
    if complete:
        entries.append({"key": unit_key("POST", EVENTS, DAY, COMPLETE), "status_code": 200, "body": "[]"})
    client.post("/cache/put_many", json={"entries": entries})


def test_a_read_about_many_items_is_composed_from_their_units_however_they_are_batched(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter", ("cos/v3/internal/app_",)))
    _units(client, {"M1": [{"e": 1}, {"e": 2}], "M2": [{"e": 3}], "M3": []})
    params = {**DAY, "page": "0", "pageSize": "1000"}
    got = client.post(f"/proxy/na/{EVENTS}", params=params, content=b"M2,M1")
    assert got.status_code == 200 and got.json() == [{"e": 3}, {"e": 1}, {"e": 2}]  # the request's order
    assert client.post(f"/proxy/na/{EVENTS}", params=params, content=b"M3,M1").json() == [{"e": 1}, {"e": 2}]
    paged = {**DAY, "page": "1", "pageSize": "2"}
    assert client.post(f"/proxy/na/{EVENTS}", params=paged, content=b"M1,M2").json() == [{"e": 3}]
    # Served like any hit: numbered, with its answer's hash (so manifests cover it).
    hits = client.get("/hits").json()
    assert len(hits) == 3 and all(h["response_hash"] for h in hits)
    assert client.get("/compositions").json()[0]["spec"]["by"] == ["start", "stop"]


def test_an_item_without_a_unit_misses_unless_its_window_is_complete(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter", ("cos/v3/internal/app_",)))
    _units(client, {"M1": [{"e": 1}]})
    params = {**DAY, "page": "0", "pageSize": "1000"}
    assert client.post(f"/proxy/na/{EVENTS}", params=params, content=b"M1,M9").status_code == 511
    assert [m["body"] for m in client.get("/misses").json()] == ["M1,M9"]  # the request, as any miss keeps it
    other_day = {"start": "2026-10-22T00:00:00.000Z", "stop": "2026-10-23T00:00:00.000Z", "pageSize": "1000"}
    _units(client, {}, complete=True)
    assert client.post(f"/proxy/na/{EVENTS}", params=params, content=b"M1,M9").json() == [{"e": 1}]
    assert client.post(f"/proxy/na/{EVENTS}", params=other_day, content=b"M1").status_code == 511  # not its window


def test_items_can_be_a_json_list_and_composing_can_stop(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    client.put("/compositions", json={"method": "GET", "path": "cos/v3/developer-apps", "spec": {"items": "json"}})
    client.post("/cache/put", json={"key": unit_key("GET", "cos/v3/developer-apps", {}, "A1"), "status_code": 200,
                                    "body": '[{"id": "A1"}]'})  # fmt: skip
    got = client.request("GET", "/proxy/na/cos/v3/developer-apps", content=b'["A1"]')
    assert got.json() == [{"id": "A1"}]
    client.put("/compositions", json={"method": "GET", "path": "cos/v3/developer-apps", "spec": None})
    assert client.request("GET", "/proxy/na/cos/v3/developer-apps", content=b'["A1"]').status_code == 511


def test_reads_and_writes_from_many_threads_at_once_see_their_own_rows(tmp_path):
    """The server's threads share one connection: concurrent requests mustn't read each other's rows."""
    import concurrent.futures

    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter", ("cos/v3/internal/app_",)))
    _units(client, {f"M{i}": [{"e": i}] for i in range(50)}, complete=True)
    params = {**DAY, "page": "0", "pageSize": "1000"}

    def ask(n: int) -> int:
        i, j = n % 50, (n + 1) % 50
        r = client.post(f"/proxy/na/{EVENTS}", params=params, content=f"M{i},M{j}".encode())
        assert r.status_code == 200, r.text
        assert r.json() == [{"e": i}, {"e": j}]
        client.post("/cache/put", json={"key": f"GET x/{n}", "status_code": 200, "body": str(n)})
        return client.get(f"/proxy/na/x/{n}").status_code

    with concurrent.futures.ThreadPoolExecutor(16) as pool:
        assert set(pool.map(ask, range(400))) == {200}


def test_clearing_one_composed_reads_units_leaves_the_rest_of_the_recording(tmp_path):
    client = TestClient(create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter", ("cos/v3/internal/app_",)))
    _units(client, {"M1": [{"e": 1}], "OLD": [{"e": 9}]})
    longer = EVENTS + "_v2"  # a path that starts with this one's: not its units
    other = [{"key": unit_key("POST", longer, DAY, "M1"), "status_code": 200, "body": "[]"},
             {"key": "GET some/plain/read", "status_code": 200, "body": "{}"}]  # fmt: skip
    client.post("/cache/put_many", json={"entries": other})
    assert client.post("/cache/clear", json={"method": "post", "path": EVENTS}).json() == {"dropped": 2}
    assert sorted(e["key"] for e in client.get("/entries").json()) == sorted(e["key"] for e in other)
    assert client.get("/compositions").json()  # how to compose it stays: the next publish refills it
    assert client.post("/cache/clear", json={"method": "POST"}).status_code == 422
    assert client.post("/cache/clear", json={}).json() == {"dropped": 2}
    assert client.get("/entries").json() == [] and client.get("/compositions").json() == []


def test_publishing_units_replaces_what_an_earlier_world_left(tmp_path):
    from fastapi import FastAPI

    from ferment.lab.fermenter import Fermenter, Recording
    from ferment.lab.preimage import Units, publish

    server = FastAPI()
    server.mount("/egress", create_egress_app(EgressCache(tmp_path / "e.sqlite"), "fermenter"))
    f = Fermenter("http://f", TestClient(server, base_url="http://f"))

    class Events(Units):
        name, method, path = "events", "POST", EVENTS

        def __init__(self, accounts: dict[str, list]):
            self.accounts = accounts

        def prepare(self, source, **params): ...

        def spec(self):
            return {"items": "csv", "by": ["start", "stop"]}

        def units(self):
            return [(DAY, a, evs) for a, evs in self.accounts.items()]

    rec = Recording("world")
    publish(f, rec, [Events({"M1": [{"e": 1}], "GONE": [{"e": 9}]})])
    publish(f, rec, [Events({"M1": [{"e": 2}]})])  # the next world: GONE has no events in it
    assert [e["key"].rsplit("@", 1)[1] for e in f.egress.entries(rec)] == ["M1"]
    publish(f, rec, [Events({"M2": []})], replace=False)
    assert len(f.egress.entries(rec)) == 2
