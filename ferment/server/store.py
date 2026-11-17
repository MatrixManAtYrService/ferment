"""The fermenter server's own records: one SQLite file on the VM.

What lives here is what the server knows that no workload database does:

- sessions     who is attached right now (multiparty from the start)
- events       every state-changing request: who, what, when (real and fake)
- checkpoints  named points in the workload's history, each spanning every
               versioned store (one external checkpoint = N internal commits)
- checkpoint_parts   store -> internal ref, per checkpoint
- builds       what was built from which commit, how, and how it went
- source_requests   code the VM needs that only an attached client can fetch
- deployments  which build of each service the workload runs
- needs        clients waiting for a capability only an attached client provides (ferment.needs)
- data_requests  data the VM needs that only an attached client can get (ferment.data)
- actions      things waiting on a person at one attached machine (sign in to a data source, ...)

The server runs on real time, so rows carry real time; anything that happened
"in the workload" also carries the fake time it happened at.
"""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import threading
from pathlib import Path

from ferment.server.clock import real_now

# Append-only: schema version N is MIGRATIONS[:N] applied in order.
MIGRATIONS = [
    """
    CREATE TABLE sessions (
        id          INTEGER PRIMARY KEY,
        who         TEXT NOT NULL,
        client      TEXT NOT NULL,          -- the attaching machine
        relays      TEXT NOT NULL,          -- JSON list of host:port it serves
        opened_at   TEXT NOT NULL,
        last_seen   TEXT NOT NULL,
        closed_at   TEXT
    );
    CREATE TABLE events (
        id          INTEGER PRIMARY KEY,
        real_time   TEXT NOT NULL,
        fake_time   TEXT,
        who         TEXT NOT NULL,
        action      TEXT NOT NULL,          -- e.g. "POST /time"
        status      INTEGER,
        detail      TEXT NOT NULL           -- JSON
    );
    CREATE TABLE checkpoints (
        id          INTEGER PRIMARY KEY,
        name        TEXT UNIQUE,
        message     TEXT NOT NULL,
        kind        TEXT NOT NULL,          -- "manual" | "clock-change"
        who         TEXT NOT NULL,
        real_time   TEXT NOT NULL,
        fake_time   TEXT NOT NULL,          -- the workload's clock at the checkpoint
        offset_seconds INTEGER NOT NULL
    );
    CREATE TABLE checkpoint_parts (
        checkpoint_id INTEGER NOT NULL REFERENCES checkpoints(id),
        store       TEXT NOT NULL,          -- e.g. "volume:data"
        ref         TEXT NOT NULL,          -- that store's own commit/snapshot id
        PRIMARY KEY (checkpoint_id, store)
    );
    """,
    """
    CREATE TABLE builds (
        id          INTEGER PRIMARY KEY,
        name        TEXT NOT NULL,          -- the source (service) built
        commit_sha  TEXT NOT NULL,
        command     TEXT NOT NULL,
        artifact_glob TEXT,
        status      TEXT NOT NULL,          -- queued | running | succeeded | failed
        artifact    TEXT,                   -- path of what the glob matched
        log_path    TEXT NOT NULL,
        who         TEXT NOT NULL,
        requested_at TEXT NOT NULL,
        finished_at TEXT,
        error       TEXT
    );
    CREATE INDEX builds_by_input ON builds (name, commit_sha, command);
    """,
    """
    ALTER TABLE sessions ADD COLUMN fetches TEXT NOT NULL DEFAULT '[]';  -- JSON list of git hosts it can fetch from
    CREATE TABLE source_requests (
        id          INTEGER PRIMARY KEY,
        name        TEXT NOT NULL,          -- source (service) name: where the bundle goes
        repo        TEXT NOT NULL,
        ref         TEXT NOT NULL,          -- branch, tag, or commit
        status      TEXT NOT NULL,          -- pending | claimed | done | failed
        commit_sha  TEXT,                   -- what ref resolved to (when done)
        requested_by TEXT NOT NULL,
        claimed_by  TEXT,
        requested_at TEXT NOT NULL,
        claimed_at  TEXT,
        finished_at TEXT,
        error       TEXT
    );
    """,
    """
    CREATE TABLE deployments (
        name        TEXT PRIMARY KEY,       -- service name; one running build per service
        build_id    INTEGER NOT NULL REFERENCES builds(id),
        who         TEXT NOT NULL,
        deployed_at TEXT NOT NULL
    );
    """,
    """
    -- Other sources a build checks out beside its own (canonical JSON
    -- {name: commit}, '' for none); part of what makes two builds the same.
    ALTER TABLE builds ADD COLUMN inputs TEXT NOT NULL DEFAULT '';
    """,
    """
    CREATE TABLE needs (
        id          INTEGER PRIMARY KEY,
        capability  TEXT NOT NULL,          -- relay:<host:port> | fetch:<git host> (ferment.needs)
        purpose     TEXT NOT NULL,          -- what waits on it, for the board
        who         TEXT NOT NULL,
        since       TEXT NOT NULL,
        last_seen   TEXT NOT NULL,          -- the waiting client refreshes it, like a session
        closed_at   TEXT,
        met         INTEGER                 -- 1: got it, 0: gave up (when closed)
    );
    """,
    """
    ALTER TABLE sessions ADD COLUMN provides TEXT NOT NULL DEFAULT '[]';  -- JSON list of capabilities (data:<source>)
    CREATE TABLE data_requests (
        id          INTEGER PRIMARY KEY,
        capability  TEXT NOT NULL,          -- who can serve it: data:<source>
        spec        TEXT NOT NULL,          -- canonical JSON, meaningful to the source's handler
        status      TEXT NOT NULL,          -- pending | claimed | done | failed
        result      TEXT,                   -- JSON, when done
        requested_by TEXT NOT NULL,
        claimed_by  TEXT,
        requested_at TEXT NOT NULL,
        claimed_at  TEXT,
        finished_at TEXT,
        error       TEXT
    );
    """,
    """
    CREATE TABLE actions (
        id          INTEGER PRIMARY KEY,
        key         TEXT NOT NULL,          -- what to do, in the raiser's own terms (it maps keys to commands)
        title       TEXT NOT NULL,
        detail      TEXT NOT NULL DEFAULT '',
        who         TEXT NOT NULL,          -- whose turn: the attached client that raised it
        raised_at   TEXT NOT NULL,
        updated_at  TEXT NOT NULL,
        resolved_at TEXT
    );
    """,
    """
    -- Checkpoints form a tree: a restore and more work is a branch. parent is
    -- the checkpoint the data descended from when this one was taken (the
    -- head, kept in kv); NULL for the first, and for ones taken before this.
    ALTER TABLE checkpoints ADD COLUMN parent INTEGER REFERENCES checkpoints(id);
    CREATE TABLE kv (
        key         TEXT PRIMARY KEY,
        value       TEXT NOT NULL
    );
    """,
    """
    -- A stage: a checkpoint that a named step made, from inputs summed up as
    -- its fingerprint, keeping what the step returned (JSON) so a run that
    -- restores it instead of running the step still has it.
    ALTER TABLE checkpoints ADD COLUMN stage TEXT;
    ALTER TABLE checkpoints ADD COLUMN fingerprint TEXT;
    ALTER TABLE checkpoints ADD COLUMN value TEXT;
    CREATE INDEX checkpoints_stage ON checkpoints (stage, fingerprint);
    """,
    """
    -- A checkpoint's data on the shelf (ferment.shelf): it can be dropped from
    -- the volume and made again from there. `base`: the checkpoint it was
    -- taken relative to, which must be here (or made again first) to make it.
    CREATE TABLE checkpoint_archives (
        checkpoint_id INTEGER PRIMARY KEY REFERENCES checkpoints(id),
        shelf       TEXT NOT NULL,          -- the shelf's URL
        prefix      TEXT NOT NULL,          -- its objects' keys: <prefix>/<store's archive_name>
        base        INTEGER REFERENCES checkpoints(id),
        parts       TEXT NOT NULL,          -- JSON: the parts it makes again
        bytes       INTEGER NOT NULL,
        real_time   TEXT NOT NULL
    );
    """,
    """
    -- What the VMs used (ferment.measure): one sample per VM per interval, in
    -- real time, and marks naming stretches of it (an experiment, a stage).
    CREATE TABLE samples (
        id          INTEGER PRIMARY KEY,
        real_time   TEXT NOT NULL,
        vm          TEXT NOT NULL,
        sample      TEXT NOT NULL           -- JSON
    );
    CREATE INDEX samples_time ON samples (real_time);
    CREATE TABLE marks (
        id          INTEGER PRIMARY KEY,
        label       TEXT NOT NULL,
        who         TEXT NOT NULL,
        started     TEXT NOT NULL,
        ended       TEXT
    );
    CREATE INDEX marks_label ON marks (label);
    """,
    """
    -- The guest clock's offset (fake minus real, seconds) from each real time
    -- on: a fake timestamp's real time is it minus the offset then in force.
    CREATE TABLE clock_offsets (
        id              INTEGER PRIMARY KEY,
        real_time       TEXT NOT NULL,
        offset_seconds  REAL NOT NULL,
        why             TEXT NOT NULL       -- set, drift, initial
    );
    CREATE INDEX clock_offsets_time ON clock_offsets (real_time);
    """,
]

# A claimed source request not finished in this long is up for grabs again
# (the client that claimed it is stuck). One whose claimer's session has gone
# (detached, or a laptop that slept) is up for grabs at once.
CLAIM_TIMEOUT = dt.timedelta(minutes=10)
# Who "fetched" a source request the VM could answer itself (the commit was here).
ALREADY_HERE = "the fermenter (already had it)"

# A session not heard from in this long is treated as gone (attach heartbeats
# every 15s; a laptop that sleeps or loses the network just stops).
SESSION_TIMEOUT = dt.timedelta(seconds=60)
# Same for a need nobody refreshes (its client was killed, or slept).
NEED_TIMEOUT = SESSION_TIMEOUT

# A claim the claimer has abandoned: too old, or its claimer was attached and
# no longer is. Params: the claim cutoff, the session cutoff.
_LAPSED = (
    "(status = 'claimed' AND (claimed_at < ? OR ("
    "EXISTS (SELECT 1 FROM sessions s WHERE s.who = claimed_by) AND NOT EXISTS ("
    "SELECT 1 FROM sessions s WHERE s.who = claimed_by AND s.closed_at IS NULL AND s.last_seen >= ?))))"
)


def _now() -> str:
    """Real time (the fermenter's own clock reads the workload's date)."""
    return real_now().isoformat()


def _inputs_key(inputs: dict[str, str] | None) -> str:
    return json.dumps(inputs, sort_keys=True, separators=(",", ":")) if inputs else ""


class Store:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.lock = threading.Lock()
        self._migrate()

    def _migrate(self) -> None:
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        for i, sql in enumerate(MIGRATIONS[version:], start=version + 1):
            with self.lock:
                self.db.executescript(f"BEGIN; {sql}; PRAGMA user_version = {i}; COMMIT;")

    def _rows(self, sql: str, *args) -> list[dict]:
        with self.lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    # -- events -----------------------------------------------------------------

    def add_event(
        self,
        who: str,
        action: str,
        *,
        status: int | None = None,
        fake_time: str | None = None,
        detail: dict | None = None,
    ) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO events (real_time, fake_time, who, action, status, detail) VALUES (?, ?, ?, ?, ?, ?)",
                (_now(), fake_time, who, action, status, json.dumps(detail or {})),
            )

    def events(self, limit: int = 50) -> list[dict]:
        rows = self._rows("SELECT * FROM events ORDER BY id DESC LIMIT ?", limit)
        return [{**r, "detail": json.loads(r["detail"])} for r in rows]

    # -- sessions ---------------------------------------------------------------

    def open_session(
        self,
        who: str,
        client: str,
        relays: list[str],
        fetches: list[str] = (),  # type: ignore[assignment]
        provides: list[str] = (),  # type: ignore[assignment]
    ) -> int:
        now = _now()
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO sessions (who, client, relays, fetches, provides, opened_at, last_seen) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (who, client, json.dumps(relays), json.dumps(list(fetches)), json.dumps(list(provides)), now, now),
            )
            return int(cur.lastrowid)

    def touch_session(
        self, session_id: int, fetches: list[str] | None = None, provides: list[str] | None = None
    ) -> bool:
        """A heartbeat; with `fetches`/`provides`, what the session serves now
        (a client's services come and go while it stays attached)."""
        sets, args = ["last_seen = ?"], [_now()]
        if fetches is not None:
            sets.append("fetches = ?")
            args.append(json.dumps(fetches))
        if provides is not None:
            sets.append("provides = ?")
            args.append(json.dumps(provides))
        with self.lock:
            cur = self.db.execute(
                f"UPDATE sessions SET {', '.join(sets)} WHERE id = ? AND closed_at IS NULL", (*args, session_id)
            )
            return cur.rowcount == 1

    def close_session(self, session_id: int) -> None:
        with self.lock:
            self.db.execute(
                "UPDATE sessions SET closed_at = ? WHERE id = ? AND closed_at IS NULL", (_now(), session_id)
            )

    def sessions(self, include_gone: bool = False) -> list[dict]:
        cutoff = (real_now() - SESSION_TIMEOUT).isoformat()
        out = []
        for r in self._rows("SELECT * FROM sessions ORDER BY id"):
            r["relays"] = json.loads(r["relays"])
            r["fetches"] = json.loads(r["fetches"])
            r["provides"] = json.loads(r["provides"])
            r["active"] = r["closed_at"] is None and r["last_seen"] >= cutoff
            if include_gone or r["active"]:
                out.append(r)
        return out

    # -- checkpoints ------------------------------------------------------------

    def add_checkpoint(
        self,
        *,
        name: str | None,
        message: str,
        kind: str,
        who: str,
        fake_time: str,
        offset_seconds: int,
        parts: dict[str, str],
        parent: int | None = None,
        stage: str | None = None,
        fingerprint: str | None = None,
        value: object = None,
        head: bool = True,
    ) -> dict:
        """Records it as the head too (what later ones descend from), unless `head` is
        off (one imported: the workload isn't on it)."""
        with self.lock:
            self.db.execute("BEGIN")
            try:
                cur = self.db.execute(
                    "INSERT INTO checkpoints (name, message, kind, who, real_time, fake_time, offset_seconds, parent, "
                    "stage, fingerprint, value) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        name,
                        message,
                        kind,
                        who,
                        _now(),
                        fake_time,
                        offset_seconds,
                        parent,
                        stage,
                        fingerprint,
                        None if stage is None else json.dumps(value),
                    ),  # fmt: skip
                )
                cid = int(cur.lastrowid)
                if head:
                    self.db.execute("INSERT OR REPLACE INTO kv (key, value) VALUES ('head', ?)", (str(cid),))
                self.db.executemany(
                    "INSERT INTO checkpoint_parts (checkpoint_id, store, ref) VALUES (?, ?, ?)",
                    [(cid, store, ref) for store, ref in parts.items()],
                )
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
        return self.checkpoint(str(cid))  # type: ignore[return-value]

    def head(self) -> int | None:
        """The checkpoint the live data descends from: the last one taken or restored."""
        rows = self._rows("SELECT value FROM kv WHERE key = 'head'")
        return int(rows[0]["value"]) if rows else None

    def set_head(self, checkpoint_id: int) -> None:
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO kv (key, value) VALUES ('head', ?)", (str(checkpoint_id),))

    def next_checkpoint_id(self) -> int:
        """The id the next checkpoint will get (single writer: the controller's lock)."""
        return int(self._rows("SELECT COALESCE(MAX(id), 0) + 1 AS n FROM checkpoints")[0]["n"])

    def name_taken(self, name: str) -> bool:
        return bool(self._rows("SELECT 1 FROM checkpoints WHERE name = ?", name))

    def checkpoint(self, ref: str) -> dict | None:
        """By name, or by id."""
        rows = self._rows("SELECT * FROM checkpoints WHERE name = ?", ref)
        if not rows and ref.isdigit():
            rows = self._rows("SELECT * FROM checkpoints WHERE id = ?", int(ref))
        if not rows:
            return None
        cp = rows[0]
        cp["value"] = None if cp["value"] is None else json.loads(cp["value"])
        cp["parts"] = {
            r["store"]: r["ref"] for r in self._rows("SELECT * FROM checkpoint_parts WHERE checkpoint_id = ?", cp["id"])
        }
        archived = self._rows("SELECT * FROM checkpoint_archives WHERE checkpoint_id = ?", cp["id"])
        cp["archive"] = {**archived[0], "parts": json.loads(archived[0]["parts"])} if archived else None
        return cp

    def add_archive(
        self, checkpoint_id: int, *, shelf: str, prefix: str, base: int | None, parts: dict, size: int
    ) -> dict:
        with self.lock:
            self.db.execute(
                "INSERT OR REPLACE INTO checkpoint_archives "
                "(checkpoint_id, shelf, prefix, base, parts, bytes, real_time) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (checkpoint_id, shelf, prefix, base, json.dumps(parts), size, _now()),
            )
        return self.checkpoint(str(checkpoint_id))["archive"]  # type: ignore[index]

    # -- measurements -------------------------------------------------------------

    def add_sample(self, real_time: str, vm: str, sample: dict) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO samples (real_time, vm, sample) VALUES (?, ?, ?)", (real_time, vm, json.dumps(sample))
            )

    def samples(self, start: str, end: str, vm: str | None = None) -> list[dict]:
        sql = "SELECT real_time, vm, sample FROM samples WHERE real_time >= ? AND real_time <= ?"
        rows = self._rows(sql + (" AND vm = ?" if vm else "") + " ORDER BY id", start, end, *([vm] if vm else []))
        return [{**r, "sample": json.loads(r["sample"])} for r in rows]

    def add_offset(self, real_time: str, offset_seconds: float, why: str) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO clock_offsets (real_time, offset_seconds, why) VALUES (?, ?, ?)",
                (real_time, offset_seconds, why),
            )

    def offsets(self, start: str = "0000", end: str = "9999") -> list[dict]:
        """The offsets in force from `start` to `end` (real time, ISO): the one
        already in force at `start`, then each change, oldest first."""
        before = self._rows(
            "SELECT real_time, offset_seconds, why FROM clock_offsets WHERE real_time <= ? "
            "ORDER BY real_time DESC, id DESC LIMIT 1",
            start,
        )
        during = self._rows(
            "SELECT real_time, offset_seconds, why FROM clock_offsets WHERE real_time > ? AND real_time <= ? "
            "ORDER BY real_time, id",
            start,
            end,
        )
        return before + during

    def add_mark(self, label: str, who: str, started: str) -> dict:
        with self.lock:
            cur = self.db.execute("INSERT INTO marks (label, who, started) VALUES (?, ?, ?)", (label, who, started))
        return self.mark(int(cur.lastrowid))  # type: ignore[return-value]

    def end_mark(self, mark_id: int, ended: str) -> dict | None:
        with self.lock:
            self.db.execute("UPDATE marks SET ended = ? WHERE id = ? AND ended IS NULL", (ended, mark_id))
        return self.mark(mark_id)

    def mark(self, mark_id: int) -> dict | None:
        rows = self._rows("SELECT * FROM marks WHERE id = ?", mark_id)
        return rows[0] if rows else None

    def marks(self, label: str | None = None, limit: int = 100) -> list[dict]:
        """Newest first; `label`: those starting with it."""
        if label:
            return self._rows("SELECT * FROM marks WHERE label LIKE ? ORDER BY id DESC LIMIT ?", f"{label}%", limit)
        return self._rows("SELECT * FROM marks ORDER BY id DESC LIMIT ?", limit)

    def archived_at(self, shelf: str, prefix: str) -> int | None:
        """The checkpoint whose archive is `prefix` on `shelf` (one taken here, or imported)."""
        rows = self._rows("SELECT checkpoint_id FROM checkpoint_archives WHERE shelf = ? AND prefix = ?", shelf, prefix)
        return rows[0]["checkpoint_id"] if rows else None

    def archives_based_on(self, checkpoint_id: int) -> list[int]:
        """Archived checkpoints taken relative to this one."""
        rows = self._rows("SELECT checkpoint_id FROM checkpoint_archives WHERE base = ?", checkpoint_id)
        return [r["checkpoint_id"] for r in rows]

    def delete_archive(self, checkpoint_id: int) -> None:
        with self.lock:
            self.db.execute("DELETE FROM checkpoint_archives WHERE checkpoint_id = ?", (checkpoint_id,))

    def set_parts(self, checkpoint_id: int, parts: dict[str, str]) -> None:
        """A dropped checkpoint's parts, made again (from the shelf)."""
        with self.lock:
            self.db.executemany(
                "INSERT OR REPLACE INTO checkpoint_parts (checkpoint_id, store, ref) VALUES (?, ?, ?)",
                [(checkpoint_id, store, ref) for store, ref in parts.items()],
            )

    def adopt(self, checkpoint_id: int, stage: str, fingerprint: str, value: object) -> dict:
        """Make an existing checkpoint a stage's: one taken by hand that the stage's steps would make."""
        with self.lock:
            self.db.execute(
                "UPDATE checkpoints SET stage = ?, fingerprint = ?, value = ? WHERE id = ?",
                (stage, fingerprint, json.dumps(value), checkpoint_id),
            )
        return self.checkpoint(str(checkpoint_id))  # type: ignore[return-value]

    def stage(self, stage: str, fingerprint: str | None = None) -> list[dict]:
        """A stage's checkpoints, newest first; with `fingerprint`, only those made from the same inputs."""
        sql = "SELECT id FROM checkpoints WHERE stage = ?" + (" AND fingerprint = ?" if fingerprint else "")
        ids = [r["id"] for r in self._rows(sql + " ORDER BY id DESC", stage, *([fingerprint] if fingerprint else []))]
        return [self.checkpoint(str(i)) for i in ids]  # type: ignore[misc]

    def drop_parts(self, checkpoint_id: int) -> None:
        """Forget a checkpoint's parts (their data was freed): it stays in the
        tree, a clock reading that can't be restored."""
        with self.lock:
            self.db.execute("DELETE FROM checkpoint_parts WHERE checkpoint_id = ?", (checkpoint_id,))

    def checkpoints(self, limit: int = 50) -> list[dict]:
        ids = [r["id"] for r in self._rows("SELECT id FROM checkpoints ORDER BY id DESC LIMIT ?", limit)]
        return [self.checkpoint(str(i)) for i in ids]  # type: ignore[misc]

    # -- builds -----------------------------------------------------------------

    def add_build(
        self,
        *,
        name: str,
        commit: str,
        command: str,
        artifact_glob: str | None,
        who: str,
        log_path: str,
        inputs: dict[str, str] | None = None,
    ) -> int:
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO builds (name, commit_sha, command, artifact_glob, status, log_path, who, requested_at, "
                "inputs) VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?)",
                (name, commit, command, artifact_glob, log_path, who, _now(), _inputs_key(inputs)),
            )
            return int(cur.lastrowid)

    def update_build(self, build_id: int, **fields) -> None:
        if fields.get("status") in ("succeeded", "failed"):
            fields["finished_at"] = _now()
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self.lock:
            self.db.execute(f"UPDATE builds SET {cols} WHERE id = ?", (*fields.values(), build_id))

    def build(self, build_id: int) -> dict | None:
        rows = self._rows("SELECT * FROM builds WHERE id = ?", build_id)
        return rows[0] if rows else None

    def find_build(self, name: str, commit: str, command: str, inputs: dict[str, str] | None = None) -> dict | None:
        """The latest build of exactly these inputs that succeeded or is still going."""
        rows = self._rows(
            "SELECT * FROM builds WHERE name = ? AND commit_sha = ? AND command = ? AND inputs = ? "
            "AND status IN ('queued', 'running', 'succeeded') ORDER BY id DESC LIMIT 1",
            name,
            commit,
            command,
            _inputs_key(inputs),
        )
        return rows[0] if rows else None

    def builds(self, limit: int = 50) -> list[dict]:
        return self._rows("SELECT * FROM builds ORDER BY id DESC LIMIT ?", limit)

    def running_builds(self) -> list[dict]:
        return self._rows("SELECT * FROM builds WHERE status = 'running' ORDER BY id")

    def fail_unlaunched_builds(self) -> None:
        """At server start: builds still 'queued' never got a process. Running
        ones did, and outlive the server; the Builder adopts them."""
        with self.lock:
            self.db.execute(
                "UPDATE builds SET status = 'failed', finished_at = ?, error = 'server restarted before it started' "
                "WHERE status = 'queued'",
                (_now(),),
            )

    # -- source requests ----------------------------------------------------------

    def request_source(self, name: str, repo: str, ref: str, who: str) -> dict:
        """Queue a fetch for an attached client; an identical open request is reused."""
        open_ = self._rows(
            "SELECT id FROM source_requests WHERE name = ? AND repo = ? AND ref = ? "
            "AND status IN ('pending', 'claimed') ORDER BY id DESC LIMIT 1",
            name,
            repo,
            ref,
        )
        if open_:
            return self.source_request(open_[0]["id"])  # type: ignore[return-value]
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO source_requests (name, repo, ref, status, requested_by, requested_at) "
                "VALUES (?, ?, ?, 'pending', ?, ?)",
                (name, repo, ref, who, _now()),
            )
            rid = int(cur.lastrowid)
        return self.source_request(rid)  # type: ignore[return-value]

    def source_already_here(self, name: str, repo: str, commit: str, who: str) -> dict:
        """A request answered at once: the VM holds `commit` already, so no client need fetch it."""
        now = _now()
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO source_requests (name, repo, ref, status, requested_by, requested_at, "
                "claimed_by, claimed_at, commit_sha, finished_at) VALUES (?, ?, ?, 'done', ?, ?, ?, ?, ?, ?)",
                (name, repo, commit, who, now, ALREADY_HERE, now, commit, now),
            )
            rid = int(cur.lastrowid)
        return self.source_request(rid)  # type: ignore[return-value]

    def source_request(self, request_id: int) -> dict | None:
        rows = self._rows("SELECT * FROM source_requests WHERE id = ?", request_id)
        return rows[0] if rows else None

    @staticmethod
    def _cutoffs() -> tuple[str, str]:
        now = real_now()
        return (now - CLAIM_TIMEOUT).isoformat(), (now - SESSION_TIMEOUT).isoformat()

    def claimable_source_requests(self) -> list[dict]:
        return self._rows(
            f"SELECT * FROM source_requests WHERE status = 'pending' OR {_LAPSED} ORDER BY id", *self._cutoffs()
        )

    def claim_source_request(self, request_id: int, who: str) -> bool:
        """Atomic: exactly one client wins a request."""
        with self.lock:
            cur = self.db.execute(
                "UPDATE source_requests SET status = 'claimed', claimed_by = ?, claimed_at = ? "
                f"WHERE id = ? AND (status = 'pending' OR {_LAPSED})",
                (who, _now(), request_id, *self._cutoffs()),
            )
            return cur.rowcount == 1

    def finish_source_request(self, request_id: int, *, commit: str | None = None, error: str | None = None) -> None:
        status = "done" if error is None else "failed"
        with self.lock:
            self.db.execute(
                "UPDATE source_requests SET status = ?, commit_sha = ?, error = ?, finished_at = ? WHERE id = ?",
                (status, commit, error, _now(), request_id),
            )

    # -- data requests --------------------------------------------------------------

    @staticmethod
    def _data_row(r: dict) -> dict:
        r["spec"] = json.loads(r["spec"])
        r["result"] = json.loads(r["result"]) if r["result"] else None
        return r

    def request_data(self, capability: str, spec: dict, who: str) -> dict:
        """Queue a request for an attached client; an identical open one is reused."""
        key = json.dumps(spec, sort_keys=True, separators=(",", ":"))
        open_ = self._rows(
            "SELECT id FROM data_requests WHERE capability = ? AND spec = ? AND status IN ('pending', 'claimed') "
            "ORDER BY id DESC LIMIT 1",
            capability,
            key,
        )
        if open_:
            return self.data_request(open_[0]["id"])  # type: ignore[return-value]
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO data_requests (capability, spec, status, requested_by, requested_at) "
                "VALUES (?, ?, 'pending', ?, ?)",
                (capability, key, who, _now()),
            )
            rid = int(cur.lastrowid)
        return self.data_request(rid)  # type: ignore[return-value]

    def data_request(self, request_id: int) -> dict | None:
        rows = self._rows("SELECT * FROM data_requests WHERE id = ?", request_id)
        return self._data_row(rows[0]) if rows else None

    def claimable_data_requests(self, capability: str | None = None) -> list[dict]:
        sql = f"SELECT * FROM data_requests WHERE (status = 'pending' OR {_LAPSED})"
        args: list = [*self._cutoffs()]
        if capability is not None:
            sql += " AND capability = ?"
            args.append(capability)
        return [self._data_row(r) for r in self._rows(sql + " ORDER BY id", *args)]

    def claim_data_request(self, request_id: int, who: str) -> bool:
        with self.lock:
            cur = self.db.execute(
                "UPDATE data_requests SET status = 'claimed', claimed_by = ?, claimed_at = ? "
                f"WHERE id = ? AND (status = 'pending' OR {_LAPSED})",
                (who, _now(), request_id, *self._cutoffs()),
            )
            return cur.rowcount == 1

    def finish_data_request(self, request_id: int, *, result: dict | None = None, error: str | None = None) -> None:
        status = "done" if error is None else "failed"
        with self.lock:
            self.db.execute(
                "UPDATE data_requests SET status = ?, result = ?, error = ?, finished_at = ? WHERE id = ?",
                (status, json.dumps(result) if result is not None else None, error, _now(), request_id),
            )

    # -- actions --------------------------------------------------------------------

    def raise_action(self, key: str, title: str, detail: str, who: str) -> dict:
        """One open action per (key, who): raising it again updates it."""
        now = _now()
        with self.lock:
            cur = self.db.execute(
                "UPDATE actions SET title = ?, detail = ?, updated_at = ? "
                "WHERE key = ? AND who = ? AND resolved_at IS NULL",
                (title, detail, now, key, who),
            )
            if cur.rowcount == 0:
                self.db.execute(
                    "INSERT INTO actions (key, title, detail, who, raised_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (key, title, detail, who, now, now),
                )
        return self._rows("SELECT * FROM actions WHERE key = ? AND who = ? AND resolved_at IS NULL", key, who)[0]

    def resolve_action(self, action_id: int) -> dict | None:
        with self.lock:
            self.db.execute(
                "UPDATE actions SET resolved_at = ? WHERE id = ? AND resolved_at IS NULL", (_now(), action_id)
            )
        rows = self._rows("SELECT * FROM actions WHERE id = ?", action_id)
        return rows[0] if rows else None

    def actions(self) -> list[dict]:
        return self._rows("SELECT * FROM actions WHERE resolved_at IS NULL ORDER BY id")

    def release_data_request(self, request_id: int, who: str) -> bool:
        """The claimer gives a request back (it can't serve it right now)."""
        with self.lock:
            cur = self.db.execute(
                "UPDATE data_requests SET status = 'pending', claimed_by = NULL, claimed_at = NULL "
                "WHERE id = ? AND status = 'claimed' AND claimed_by = ?",
                (request_id, who),
            )
            return cur.rowcount == 1

    # -- needs ----------------------------------------------------------------------

    def add_need(self, capability: str, purpose: str, who: str) -> dict:
        now = _now()
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO needs (capability, purpose, who, since, last_seen) VALUES (?, ?, ?, ?, ?)",
                (capability, purpose, who, now, now),
            )
            nid = int(cur.lastrowid)
        return self._rows("SELECT * FROM needs WHERE id = ?", nid)[0]

    def touch_need(self, need_id: int) -> bool:
        cutoff = (real_now() - NEED_TIMEOUT).isoformat()
        with self.lock:
            cur = self.db.execute(
                "UPDATE needs SET last_seen = ? WHERE id = ? AND closed_at IS NULL AND last_seen >= ?",
                (_now(), need_id, cutoff),
            )
            return cur.rowcount == 1

    def close_need(self, need_id: int, met: bool) -> dict | None:
        with self.lock:
            self.db.execute(
                "UPDATE needs SET closed_at = ?, met = ? WHERE id = ? AND closed_at IS NULL",
                (_now(), int(met), need_id),
            )
        rows = self._rows("SELECT * FROM needs WHERE id = ?", need_id)
        return rows[0] if rows else None

    def needs(self) -> list[dict]:
        """Open needs whose client is still waiting."""
        cutoff = (real_now() - NEED_TIMEOUT).isoformat()
        return self._rows("SELECT * FROM needs WHERE closed_at IS NULL AND last_seen >= ? ORDER BY id", cutoff)

    # -- deployments --------------------------------------------------------------

    def deploy(self, name: str, build_id: int, who: str) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO deployments (name, build_id, who, deployed_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(name) DO UPDATE SET build_id = excluded.build_id, who = excluded.who, "
                "deployed_at = excluded.deployed_at",
                (name, build_id, who, _now()),
            )

    def undeploy(self, name: str) -> bool:
        with self.lock:
            return self.db.execute("DELETE FROM deployments WHERE name = ?", (name,)).rowcount == 1

    def deployments(self) -> list[dict]:
        """Each deployed service with its build (commit, artifact)."""
        return self._rows(
            "SELECT d.name, d.build_id, d.who, d.deployed_at, b.commit_sha, b.artifact "
            "FROM deployments d JOIN builds b ON b.id = d.build_id ORDER BY d.name"
        )
