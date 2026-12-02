"""Durable store for a fixed-length virtual disk, byte-range leases and handoffs.

All state changes happen inside one ``BEGIN IMMEDIATE`` SQLite transaction.
The disk image is a plain file, so a write cannot be made atomic with a SQLite
commit by itself.  Every operation that changes disk bytes therefore follows a
three-step undo-journal protocol:

1. *intent* — inside a committed transaction, append a ``journal`` row holding
   the **original bytes** and the intended payload;
2. *apply* — write the payload to ``disk.img`` and fsync it;
3. *commit* — in one transaction, store the operation's result and delete the
   journal row.

If the process dies before step 3 commits, the journal row survives and the
next start restores the original bytes in full, drops the row, and leaves no
result: the write never happened and can be retried with the same request id.
If step 3 commits, the row and the result appear/disappear together, so the
new bytes and the original answer are both kept.  Restoring is a full-range
overwrite of the original bytes, so a crash *during recovery* simply repeats
the same restore on the next start.

Lease semantics
---------------
* A lease covers ``[lo, hi)`` of the disk for one ``client_id``.
* Current leases never overlap.  Leases *owned by the same client* may touch.
* A write must fall entirely inside one current lease held by the caller.
  Any byte that has been handed to another client makes the whole write fail;
  it is never partially applied.
* A handoff cuts the donor lease at ``split``.  The donor keeps its original
  lease number over ``[lo, split)``; the recipient gets a *new* lease number
  over ``[split, hi)``.  Both changes are one transaction ("both ranges take
  effect together").  Retrying the same handoff ``request_id`` returns the
  original result and changes nothing.
* A held write is parked after admission but before the disk is touched.
  Other writes and handoffs proceed while it waits.  On continue, the range is
  re-checked against the *current* lease map: a handoff that moved any of its
  bytes makes it return unapplied; a range still fully inside the caller's
  current lease is written.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Iterator


class StoreError(Exception):
    """Base class for errors mapped onto HTTP statuses."""

    status = 500

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message

    def to_dict(self) -> dict[str, Any]:
        return {"error": self.message}


class BadRequest(StoreError):
    status = 400


class NotFound(StoreError):
    status = 404


class LeaseError(StoreError):
    status = 409


def _hex(data: bytes) -> str:
    return data.hex()


def _ascii(data: bytes) -> str:
    return "".join(chr(b) if 32 <= b < 127 else "." for b in data)


@dataclass(frozen=True)
class LeaseView:
    lease_id: int
    client_id: str
    base_lo: int
    base_hi: int
    lo: int
    hi: int
    status: str
    seq: int
    born_seq: int
    created_at: float

    def as_dict(self) -> dict[str, Any]:
        return {
            "lease_id": self.lease_id,
            "client_id": self.client_id,
            "base_lo": self.base_lo,
            "base_hi": self.base_hi,
            "lo": self.lo,
            "hi": self.hi,
            "length": self.hi - self.lo,
            "status": self.status,
            "seq": self.seq,
            "born_seq": self.born_seq,
        }


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    client_id  TEXT NOT NULL,
    base_lo    INTEGER NOT NULL,
    base_hi    INTEGER NOT NULL,
    lo         INTEGER NOT NULL,
    hi         INTEGER NOT NULL,
    status     TEXT NOT NULL,              -- active | released (cuts keep "active")
    seq        INTEGER NOT NULL,           -- boundary of the last cut applied
    born_seq   INTEGER NOT NULL,           -- boundary at which it appeared
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS handoffs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    seq          INTEGER NOT NULL,
    request_id   TEXT NOT NULL UNIQUE,
    donor_lease  INTEGER NOT NULL,
    new_lease    INTEGER NOT NULL,
    donor_client TEXT NOT NULL,
    to_client    TEXT NOT NULL,
    split        INTEGER NOT NULL,
    lo           INTEGER NOT NULL,
    hi           INTEGER NOT NULL,
    result       TEXT NOT NULL,            -- cached JSON response
    created_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS holds (
    request_id   TEXT PRIMARY KEY,
    lease_id     INTEGER NOT NULL,
    lo           INTEGER NOT NULL,
    hi           INTEGER NOT NULL,
    payload      BLOB NOT NULL,
    result       TEXT,                     -- NULL while held
    created_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS write_ops (
    request_id   TEXT PRIMARY KEY,
    lease_id     INTEGER NOT NULL,
    lo           INTEGER NOT NULL,
    hi           INTEGER NOT NULL,
    result       TEXT NOT NULL,
    created_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS lease_requests (
    request_id   TEXT PRIMARY KEY,
    client_id    TEXT NOT NULL,
    lo           INTEGER NOT NULL,
    hi           INTEGER NOT NULL,
    lease_id     INTEGER NOT NULL,
    result       TEXT NOT NULL,            -- cached JSON response
    created_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS journal (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    op           TEXT NOT NULL,            -- write | hold
    request_id   TEXT NOT NULL,
    lease_id     INTEGER NOT NULL,
    lo           INTEGER NOT NULL,
    hi           INTEGER NOT NULL,
    original     BLOB NOT NULL,            -- bytes before the pending change
    payload      BLOB NOT NULL,            -- bytes the operation wanted to put
    result       TEXT NOT NULL,            -- result to commit once applied
    created_at   REAL NOT NULL,
    UNIQUE(op, request_id)
);
CREATE INDEX IF NOT EXISTS leases_client ON leases(client_id, status);
"""


class Store:
    def __init__(self, config: dict[str, Any]):
        self.disk_bytes = int(config["disk_bytes"])
        self.disk_path = config["disk_path"]
        self.db_path = config["db_path"]
        self._lock = threading.RLock()
        for path in (self.disk_path, self.db_path):
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._init_disk()
        self._init_db()
        self._recover()

    # ------------------------------------------------------------------ setup
    def _init_disk(self) -> None:
        if not os.path.exists(self.disk_path):
            with open(self.disk_path, "wb") as fh:
                fh.truncate(self.disk_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            return
        size = os.path.getsize(self.disk_path)
        if size < self.disk_bytes:
            # Never shrink an image that is larger than declared; a smaller
            # one is extended with zeroes so ranges stay valid.
            with open(self.disk_path, "r+b") as fh:
                fh.truncate(self.disk_bytes)
                fh.flush()
                os.fsync(fh.fileno())
        elif size != self.disk_bytes:
            raise RuntimeError(
                f"disk image {self.disk_path} is {size} bytes, "
                f"configuration declares {self.disk_bytes}"
            )

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(SCHEMA)
                row = conn.execute(
                    "SELECT value FROM meta WHERE key='disk_bytes'"
                ).fetchone()
                if row is None:
                    conn.execute(
                        "INSERT INTO meta(key, value) VALUES('disk_bytes', ?)",
                        (str(self.disk_bytes),),
                    )
                elif int(row["value"]) != self.disk_bytes:
                    raise RuntimeError(
                        f"disk size mismatch: database says {row['value']}, "
                        f"configuration says {self.disk_bytes}"
                    )
            finally:
                conn.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """Serialised write transaction holding SQLite's write lock."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    yield conn
                except BaseException:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        # SQLite may already have rolled the transaction back
                        # (e.g. after a fatal I/O error); do not mask the cause.
                        pass
                    raise
                else:
                    conn.execute("COMMIT")
            finally:
                conn.close()

    @contextmanager
    def _rd(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._connect()
            try:
                yield conn
            finally:
                conn.close()

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _next_seq(conn: sqlite3.Connection) -> int:
        row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS s FROM leases"
        ).fetchone()
        return int(row["s"]) + 1

    @staticmethod
    def _lease_row(row: sqlite3.Row) -> LeaseView:
        return LeaseView(
            lease_id=row["id"],
            client_id=row["client_id"],
            base_lo=row["base_lo"],
            base_hi=row["base_hi"],
            lo=row["lo"],
            hi=row["hi"],
            status=row["status"],
            seq=row["seq"],
            born_seq=row["born_seq"],
            created_at=row["created_at"],
        )

    def _get_lease(self, conn: sqlite3.Connection, lease_id: int) -> LeaseView:
        row = conn.execute(
            "SELECT * FROM leases WHERE id=?", (lease_id,)
        ).fetchone()
        if row is None:
            raise NotFound(f"lease {lease_id} does not exist")
        return self._lease_row(row)

    def _require_live_lease(
        self, conn: sqlite3.Connection, lease_id: int, client_id: str | None = None
    ) -> LeaseView:
        lease = self._get_lease(conn, lease_id)
        if lease.status != "active":
            raise LeaseError(f"lease {lease_id} is {lease.status}")
        if client_id is not None and lease.client_id != client_id:
            raise LeaseError(f"lease {lease_id} belongs to another client")
        return lease

    def _check_range(self, lo: Any, hi: Any) -> None:
        if (
            not isinstance(lo, int)
            or not isinstance(hi, int)
            or isinstance(lo, bool)
            or isinstance(hi, bool)
        ):
            raise BadRequest("lo and hi must be integers")
        if lo < 0 or hi > self.disk_bytes or lo >= hi:
            raise BadRequest(
                f"range [{lo}, {hi}) must satisfy 0 <= lo < hi <= {self.disk_bytes}"
            )

    @staticmethod
    def _payload(lo: int, hi: int, body: dict[str, Any]) -> bytes:
        length = hi - lo
        if body.get("data_hex") is not None:
            try:
                data = bytes.fromhex(str(body["data_hex"]))
            except ValueError as exc:
                raise BadRequest(f"data_hex is not valid hex: {exc}") from exc
        elif body.get("text") is not None:
            data = str(body["text"]).encode("utf-8")
            pad = body.get("pad_byte")
            if len(data) < length and pad is not None:
                if not isinstance(pad, int) or not 0 <= pad <= 255:
                    raise BadRequest("pad_byte must be a byte value")
                data = data + bytes([pad]) * (length - len(data))
        else:
            raise BadRequest("provide data_hex or text")
        if len(data) != length:
            raise BadRequest(
                f"payload is {len(data)} bytes but range [{lo}, {hi}) needs "
                f"{length}; use data_hex or pad_byte"
            )
        return data

    def _write_disk(self, lo: int, payload: bytes) -> None:
        with open(self.disk_path, "r+b") as fh:
            fh.seek(lo)
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())

    def _read_disk(self, lo: int, length: int) -> bytes:
        with open(self.disk_path, "rb") as fh:
            fh.seek(lo)
            return fh.read(length)

    # ------------------------------------------------------------- recovery
    def _fsync_dir(self) -> None:
        """Make a rename/create durable on the directory entry (best effort)."""
        directory = os.path.dirname(self.disk_path) or "."
        try:
            fd = os.open(directory, os.O_RDONLY)
        except OSError:  # pragma: no cover - e.g. exotic filesystems
            return
        try:
            os.fsync(fd)
        except OSError:  # pragma: no cover
            pass
        finally:
            os.close(fd)

    def _undo_row(self, conn: sqlite3.Connection, row: sqlite3.Row) -> None:
        """Restore one journaled range to its original bytes and drop the row.

        Writing the *entire* recorded original range makes the restore
        idempotent: if the process dies halfway through, the next attempt
        rewrites the same bytes.  The row is deleted in the caller's
        transaction, so restore + forget commit together.
        """
        self._write_disk(int(row["lo"]), bytes(row["original"]))
        conn.execute("DELETE FROM journal WHERE id=?", (row["id"],))

    def _recover(self) -> None:
        """Undo every journaled write that never reached its commit step.

        A journal row means "the disk may hold some or all of this payload,
        but the operation was never acknowledged".  Rewriting the recorded
        original bytes over the whole range restores the pre-write image
        exactly; deleting the row in the same transaction means a crash in the
        middle of recovery just repeats this on the next start.  Committed
        operations had their journal row removed in the same transaction that
        stored their result, so they are never touched here.
        """
        with self._lock:
            while True:
                with self._tx() as conn:
                    row = conn.execute(
                        "SELECT * FROM journal ORDER BY id LIMIT 1"
                    ).fetchone()
                    if row is None:
                        return
                    self._undo_row(conn, row)

    def _journal(
        self,
        conn: sqlite3.Connection,
        op: str,
        request_id: str,
        lease_id: int,
        lo: int,
        hi: int,
        payload: bytes,
        result: dict[str, Any],
    ) -> None:
        """Record the undo image and intent inside the caller's transaction.

        The result is stored in the row so the commit step can record exactly
        what the caller was promised.  ``synchronous=FULL`` makes the row
        durable on commit, before any byte lands on the image.  A stale row
        for the same request (an earlier attempt that failed to commit and
        never got recovered because the process stayed up) is restored and
        replaced first, so a plain retry is always allowed.
        """
        stale = conn.execute(
            "SELECT * FROM journal WHERE op=? AND request_id=?",
            (op, request_id),
        ).fetchone()
        if stale is not None:
            self._undo_row(conn, stale)
        original = self._read_disk(lo, hi - lo)
        if len(original) != hi - lo:  # pragma: no cover - image size checked
            raise RuntimeError("disk image shorter than the declared range")
        conn.execute(
            "INSERT INTO journal(op, request_id, lease_id, lo, hi, original, "
            "payload, result, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                op,
                request_id,
                lease_id,
                lo,
                hi,
                sqlite3.Binary(original),
                sqlite3.Binary(payload),
                json.dumps(result),
                time.time(),
            ),
        )

    def _apply_and_commit(
        self,
        op: str,
        request_id: str,
        record: Callable[[sqlite3.Connection, dict[str, Any]], None],
    ) -> dict[str, Any]:
        """Apply the journaled payload, then commit the result and drop the row.

        Called after the intent transaction committed.  The image write is
        fsynced before the database transaction commits.  If applying fails
        the original bytes are put back at once; if the process dies instead,
        the journal row survives and :meth:`_recover` restores them on the
        next start — either way the operation never happened.
        """
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM journal WHERE op=? AND request_id=?",
                    (op, request_id),
                ).fetchone()
                if row is None:  # pragma: no cover - callers just inserted it
                    raise RuntimeError("journal row missing for apply")
                result = json.loads(row["result"])
                lo = int(row["lo"])
                original = bytes(row["original"])
                try:
                    self._write_disk(lo, bytes(row["payload"]))
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        record(conn, result)
                        conn.execute(
                            "DELETE FROM journal WHERE op=? AND request_id=?",
                            (op, request_id),
                        )
                        conn.execute("COMMIT")
                    except BaseException:
                        try:
                            conn.execute("ROLLBACK")
                        except sqlite3.Error:
                            pass
                        raise
                except BaseException:
                    # COMMIT may have failed *after* actually landing.  Only
                    # restore when the journal row is still there; if it is
                    # gone the result was committed and the new bytes stand.
                    if self._journal_pending(op, request_id):
                        try:
                            self._write_disk(lo, original)
                        except Exception:
                            pass  # _recover repeats it on next start
                    else:
                        return result
                    raise
                return result
            finally:
                conn.close()

    def _journal_pending(self, op: str, request_id: str) -> bool:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT 1 FROM journal WHERE op=? AND request_id=?",
                (op, request_id),
            ).fetchone()
            return row is not None
        finally:
            conn.close()

    # ---------------------------------------------------------------- leases
    def acquire(
        self, client_id: Any, lo: Any, hi: Any, request_id: Any
    ) -> dict[str, Any]:
        if not isinstance(client_id, str) or not client_id.strip():
            raise BadRequest("client_id is required")
        if not isinstance(request_id, str) or not request_id:
            raise BadRequest("request_id is required")
        self._check_range(lo, hi)
        with self._tx() as conn:
            prior = conn.execute(
                "SELECT * FROM lease_requests WHERE request_id=?", (request_id,)
            ).fetchone()
            if prior is not None:
                # Idempotent retry: hand back exactly the original answer.
                result = json.loads(prior["result"])
                result["replayed"] = True
                return result
            clash = conn.execute(
                "SELECT * FROM leases WHERE status='active' AND lo < ? AND hi > ? "
                "ORDER BY id",
                (hi, lo),
            ).fetchone()
            if clash is not None:
                raise LeaseError(
                    f"range [{lo}, {hi}) overlaps lease {clash['id']} "
                    f"[{clash['lo']}, {clash['hi']}) held by {clash['client_id']}"
                )
            seq = self._next_seq(conn)
            cur = conn.execute(
                "INSERT INTO leases(client_id, base_lo, base_hi, lo, hi, status, "
                "seq, born_seq, created_at) VALUES(?,?,?,?,?,'active',?,?,?)",
                (client_id, lo, hi, lo, hi, seq, seq, time.time()),
            )
            lease_id = int(cur.lastrowid)
            result = {
                "replayed": False,
                "request_id": request_id,
                "lease": self._get_lease(conn, lease_id).as_dict(),
            }
            conn.execute(
                "INSERT INTO lease_requests(request_id, client_id, lo, hi, "
                "lease_id, result, created_at) VALUES(?,?,?,?,?,?,?)",
                (
                    request_id,
                    client_id,
                    lo,
                    hi,
                    lease_id,
                    json.dumps(result),
                    time.time(),
                ),
            )
            return result

    def release(self, lease_id: int) -> dict[str, Any]:
        with self._tx() as conn:
            lease = self._require_live_lease(conn, lease_id)
            conn.execute(
                "UPDATE leases SET status='released' WHERE id=?", (lease_id,)
            )
            return {
                "lease_id": lease_id,
                "status": "released",
                "range": [lease.lo, lease.hi],
            }

    def lease_status(self, lease_id: int) -> dict[str, Any]:
        with self._rd() as conn:
            return self._get_lease(conn, lease_id).as_dict()

    def leases(self) -> dict[str, Any]:
        with self._rd() as conn:
            rows = conn.execute("SELECT * FROM leases ORDER BY id").fetchall()
            return {
                "disk_bytes": self.disk_bytes,
                "leases": [self._lease_row(r).as_dict() for r in rows],
            }

    # --------------------------------------------------------------- handoff
    def handoff(
        self,
        lease_id: int,
        to_client: Any,
        split: Any,
        request_id: Any,
    ) -> dict[str, Any]:
        if not isinstance(to_client, str) or not to_client.strip():
            raise BadRequest("to_client is required")
        if not isinstance(request_id, str) or not request_id:
            raise BadRequest("request_id is required")
        if not isinstance(split, int) or isinstance(split, bool):
            raise BadRequest("split must be an integer")
        if split < 0 or split > self.disk_bytes:
            raise BadRequest(
                f"split must satisfy 0 <= split <= {self.disk_bytes}"
            )
        with self._tx() as conn:
            prior = conn.execute(
                "SELECT * FROM handoffs WHERE request_id=?", (request_id,)
            ).fetchone()
            if prior is not None:
                # Both the donor range and the recipient range that this
                # handoff created are answered from the original payload.
                result = json.loads(prior["result"])
                result["replayed"] = True
                return result

            donor = self._require_live_lease(conn, lease_id)
            if to_client == donor.client_id:
                raise BadRequest("cannot hand bytes to the current holder")
            if not donor.lo < split < donor.hi:
                raise BadRequest(
                    f"split must be strictly inside donor lease "
                    f"[{donor.lo}, {donor.hi})"
                )
            clash = conn.execute(
                "SELECT * FROM leases WHERE status='active' AND lo < ? AND hi > ? "
                "AND client_id=?",
                (donor.hi, split, to_client),
            ).fetchone()
            if clash is not None:
                raise LeaseError(
                    f"{to_client} already holds lease {clash['id']} overlapping "
                    f"the tail [{split}, {donor.hi})"
                )

            seq = self._next_seq(conn)
            # Donor keeps its lease number, now over the head only.  Both the
            # cut and the new tail lease commit together.
            conn.execute(
                "UPDATE leases SET hi=?, seq=? WHERE id=?",
                (split, seq, lease_id),
            )
            cur = conn.execute(
                "INSERT INTO leases(client_id, base_lo, base_hi, lo, hi, status, "
                "seq, born_seq, created_at) VALUES(?,?,?,?,?,'active',?,?,?)",
                (
                    to_client,
                    split,
                    donor.hi,
                    split,
                    donor.hi,
                    seq,
                    seq,
                    time.time(),
                ),
            )
            new_lease_id = int(cur.lastrowid)
            donor_after = self._get_lease(conn, lease_id)
            new_lease = self._get_lease(conn, new_lease_id)
            result = {
                "replayed": False,
                "request_id": request_id,
                "donor_lease": donor_after.as_dict(),
                "new_lease": new_lease.as_dict(),
                "split": split,
                "range": [split, donor.hi],
            }
            conn.execute(
                "INSERT INTO handoffs(seq, request_id, donor_lease, new_lease, "
                "donor_client, to_client, split, lo, hi, result, created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    seq,
                    request_id,
                    lease_id,
                    new_lease_id,
                    donor.client_id,
                    to_client,
                    split,
                    split,
                    donor.hi,
                    json.dumps(result),
                    time.time(),
                ),
            )
            return result

    def handoff_result(self, request_id: str) -> dict[str, Any]:
        with self._rd() as conn:
            row = conn.execute(
                "SELECT * FROM handoffs WHERE request_id=?", (request_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"no handoff with request {request_id}")
            result = json.loads(row["result"])
            result["replayed"] = True
            return result

    # ----------------------------------------------------------------- reads
    def read(self, lease_id: int, lo: Any, hi: Any) -> dict[str, Any]:
        self._check_range(lo, hi)
        with self._rd() as conn:
            lease = self._require_live_lease(conn, lease_id)
            if lo < lease.lo or hi > lease.hi:
                raise LeaseError(
                    f"range [{lo}, {hi}) is outside the current extent of lease "
                    f"{lease_id} [{lease.lo}, {lease.hi})"
                )
            data = self._read_disk(lo, hi - lo)
            return {
                "lease_id": lease_id,
                "lo": lo,
                "hi": hi,
                "length": len(data),
                "data_hex": _hex(data),
                "data_ascii": _ascii(data),
                "lease": lease.as_dict(),
            }

    # ---------------------------------------------------------------- writes
    def _within(self, lease: LeaseView, lo: int, hi: int) -> bool:
        """Is the range still fully inside this lease and touched by no other?"""
        return lease.status == "active" and lo >= lease.lo and hi <= lease.hi

    def _exclusive(
        self, conn: sqlite3.Connection, lease: LeaseView, lo: int, hi: int
    ) -> bool:
        """The range must be inside this lease and unclaimed by any other.

        Repeated handoffs can leave the donor's head and the recipient's tail
        rows adjacent, never overlapping, but this guards against a future
        edit that allows overlap: nothing is written over someone else's range.
        """
        if not self._within(lease, lo, hi):
            return False
        other = conn.execute(
            "SELECT id FROM leases WHERE status='active' AND id != ? "
            "AND lo < ? AND hi > ? LIMIT 1",
            (lease.lease_id, hi, lo),
        ).fetchone()
        return other is None

    def write(
        self,
        lease_id: int,
        lo: Any,
        hi: Any,
        body: dict[str, Any],
        request_id: Any,
    ) -> dict[str, Any]:
        if not isinstance(request_id, str) or not request_id:
            raise BadRequest("request_id is required")
        self._check_range(lo, hi)
        payload = self._payload(lo, hi, body)
        # One lock across intent + image write + result commit: between the
        # intent transaction and the apply step no other thread may land bytes
        # in (or overlapping) this range, or the undo image could clobber a
        # newer write.
        with self._lock:
            # If an earlier apply failed but the process stayed up, finish
            # undoing it before any new bytes overwrite the journaled range.
            self._recover()
            with self._tx() as conn:
                prior = conn.execute(
                    "SELECT * FROM write_ops WHERE request_id=?", (request_id,)
                ).fetchone()
                if prior is not None:
                    result = json.loads(prior["result"])
                    result["replayed"] = True
                    return result

                lease = self._require_live_lease(conn, lease_id)
                if not self._exclusive(conn, lease, lo, hi):
                    result = {
                        "replayed": False,
                        "request_id": request_id,
                        "lease_id": lease_id,
                        "range": [lo, hi],
                        "status": "rejected",
                        "reason": self._outside_reason(conn, lease, lo, hi),
                        "lease": lease.as_dict(),
                    }
                    conn.execute(
                        "INSERT INTO write_ops(request_id, lease_id, lo, hi, "
                        "result, created_at) VALUES(?,?,?,?,?,?)",
                        (
                            request_id,
                            lease_id,
                            lo,
                            hi,
                            json.dumps(result),
                            time.time(),
                        ),
                    )
                    return result

                result = {
                    "replayed": False,
                    "request_id": request_id,
                    "lease_id": lease_id,
                    "range": [lo, hi],
                    "status": "written",
                    "reason": None,
                    "lease": lease.as_dict(),
                }
                # Intent commits here; the payload lands on disk only after.
                self._journal(
                    conn, "write", request_id, lease_id, lo, hi, payload, result
                )

            def record(c: sqlite3.Connection, res: dict[str, Any]) -> None:
                c.execute(
                    "INSERT INTO write_ops(request_id, lease_id, lo, hi, result, "
                    "created_at) VALUES(?,?,?,?,?,?)",
                    (request_id, lease_id, lo, hi, json.dumps(res), time.time()),
                )

            return self._apply_and_commit("write", request_id, record)

    def _outside_reason(
        self, conn: sqlite3.Connection, lease: LeaseView, lo: int, hi: int
    ) -> str:
        clash = conn.execute(
            "SELECT * FROM handoffs WHERE lo < ? AND hi > ? ORDER BY id DESC LIMIT 1",
            (hi, lo),
        ).fetchone()
        if clash is not None:
            return (
                f"range [{lo}, {hi}) touches bytes handed off to "
                f"{clash['to_client']} as lease {clash['new_lease']} "
                f"[{clash['lo']}, {clash['hi']}); whole write rejected"
            )
        return (
            f"range [{lo}, {hi}) is not inside lease {lease.lease_id} "
            f"[{lease.lo}, {lease.hi}); whole write rejected"
        )

    # ----------------------------------------------------------------- holds
    def hold(
        self,
        lease_id: int,
        lo: Any,
        hi: Any,
        body: dict[str, Any],
        request_id: Any,
    ) -> dict[str, Any]:
        if not isinstance(request_id, str) or not request_id:
            raise BadRequest("request_id is required")
        self._check_range(lo, hi)
        payload = self._payload(lo, hi, body)
        with self._tx() as conn:
            prior = conn.execute(
                "SELECT * FROM holds WHERE request_id=?", (request_id,)
            ).fetchone()
            if prior is not None:
                if prior["result"] is None:
                    return {
                        "replayed": True,
                        "request_id": request_id,
                        "lease_id": prior["lease_id"],
                        "range": [prior["lo"], prior["hi"]],
                        "status": "held",
                    }
                result = json.loads(prior["result"])
                result["replayed"] = True
                return result
            lease = self._require_live_lease(conn, lease_id)
            if not self._exclusive(conn, lease, lo, hi):
                result = {
                    "replayed": False,
                    "request_id": request_id,
                    "lease_id": lease_id,
                    "range": [lo, hi],
                    "status": "rejected",
                    "reason": self._outside_reason(conn, lease, lo, hi),
                }
                conn.execute(
                    "INSERT INTO holds(request_id, lease_id, lo, hi, payload, "
                    "result, created_at) VALUES(?,?,?,?,?,?,?)",
                    (
                        request_id,
                        lease_id,
                        lo,
                        hi,
                        payload,
                        json.dumps(result),
                        time.time(),
                    ),
                )
                return result
            conn.execute(
                "INSERT INTO holds(request_id, lease_id, lo, hi, payload, "
                "result, created_at) VALUES(?,?,?,?,?,NULL,?)",
                (request_id, lease_id, lo, hi, payload, time.time()),
            )
            return {
                "replayed": False,
                "request_id": request_id,
                "lease_id": lease_id,
                "range": [lo, hi],
                "status": "held",
                "note": "parked before the disk write; other writes and "
                "handoffs may proceed",
            }

    def held(self) -> dict[str, Any]:
        with self._rd() as conn:
            rows = conn.execute(
                "SELECT * FROM holds WHERE result IS NULL ORDER BY rowid"
            ).fetchall()
            return {
                "held": [
                    {
                        "request_id": r["request_id"],
                        "lease_id": r["lease_id"],
                        "range": [r["lo"], r["hi"]],
                    }
                    for r in rows
                ]
            }

    def continue_hold(self, request_id: str) -> dict[str, Any]:
        # Hold the process lock across intent → image write → commit so no
        # other writer can slip bytes under the undo image while it is
        # pending, and so a retried continue cannot race its own recovery.
        with self._lock:
            self._recover()
            with self._tx() as conn:
                row = conn.execute(
                    "SELECT * FROM holds WHERE request_id=?", (request_id,)
                ).fetchone()
                if row is None:
                    raise NotFound(f"no held write {request_id}")
                if row["result"] is not None:
                    result = json.loads(row["result"])
                    result["replayed"] = True
                    return result

                lo, hi = row["lo"], row["hi"]
                lease = self._get_lease(conn, row["lease_id"])
                if not self._exclusive(conn, lease, lo, hi):
                    result = {
                        "replayed": False,
                        "request_id": request_id,
                        "lease_id": lease.lease_id,
                        "range": [lo, hi],
                        "status": "returned",
                        "reason": self._outside_reason(conn, lease, lo, hi),
                        "lease": lease.as_dict(),
                    }
                    conn.execute(
                        "UPDATE holds SET result=? WHERE request_id=?",
                        (json.dumps(result), request_id),
                    )
                    return result

                result = {
                    "replayed": False,
                    "request_id": request_id,
                    "lease_id": lease.lease_id,
                    "range": [lo, hi],
                    "status": "written",
                    "reason": None,
                    "lease": lease.as_dict(),
                }
                # The hold's payload was stored at hold time; journal the
                # bytes currently on disk so an interrupted continue can be
                # undone.
                self._journal(
                    conn,
                    "hold",
                    request_id,
                    lease.lease_id,
                    lo,
                    hi,
                    bytes(row["payload"]),
                    result,
                )

            def record(c: sqlite3.Connection, res: dict[str, Any]) -> None:
                c.execute(
                    "UPDATE holds SET result=? WHERE request_id=?",
                    (json.dumps(res), request_id),
                )

            return self._apply_and_commit("hold", request_id, record)

    # ------------------------------------------------------------- snapshots
    def history(self, seq: int | None = None) -> dict[str, Any]:
        """Reconstruct the lease map as of handoff boundary ``seq``.

        Leases that did not exist yet are omitted; leases that existed but
        have since been cut are shown at the extent they had at that boundary.
        The disk bytes are *not* rewound: this is a ledger view of who held
        what, which is what the operator needs when unwinding a bad handoff.
        """
        with self._rd() as conn:
            if seq is None:
                row = conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) AS s FROM leases"
                ).fetchone()
                seq = int(row["s"])
            if seq < 0:
                raise BadRequest("seq must be >= 0")
            rows = conn.execute(
                "SELECT * FROM leases WHERE born_seq <= ? ORDER BY id", (seq,)
            ).fetchall()
            # Replay every cut at or before the boundary: each donor keeps its
            # number but loses the tail it handed away at that point.  Extents
            # only ever shrink, so the latest split per donor is exact.
            made = conn.execute(
                "SELECT seq, donor_lease, split FROM handoffs WHERE seq <= ? "
                "ORDER BY seq",
                (seq,),
            ).fetchall()
            capped: dict[int, int] = {}
            for cut in made:
                capped[int(cut["donor_lease"])] = int(cut["split"])
            leases = []
            for row in rows:
                view = self._lease_row(row).as_dict()
                # Start from the range the lease was born with; the stored
                # lo/hi already reflect every later cut.
                view["lo"] = view["base_lo"]
                view["hi"] = view["base_hi"]
                view["length"] = view["hi"] - view["lo"]
                if view["lease_id"] in capped:
                    view["hi"] = min(view["hi"], capped[view["lease_id"]])
                    view["length"] = view["hi"] - view["lo"]
                leases.append(view)
            handoffs = [
                self._handoff_dict(r)
                for r in conn.execute(
                    "SELECT * FROM handoffs WHERE seq <= ? ORDER BY seq", (seq,)
                ).fetchall()
            ]
            return {"seq": seq, "leases": leases, "handoffs": handoffs}

    @staticmethod
    def _handoff_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "seq": row["seq"],
            "request_id": row["request_id"],
            "donor_client": row["donor_client"],
            "to_client": row["to_client"],
            "split": row["split"],
            "range": [row["lo"], row["hi"]],
            "donor_lease": row["donor_lease"],
            "new_lease": row["new_lease"],
        }

    # ---------------------------------------------------------------- status
    def dump(self, lo: Any, hi: Any) -> dict[str, Any]:
        self._check_range(lo, hi)
        # Take the process lock so a read never observes bytes midway through
        # an apply or a rollback.
        with self._lock:
            data = self._read_disk(lo, hi - lo)
        return {
            "lo": lo,
            "hi": hi,
            "hex": _hex(data),
            "ascii": _ascii(data),
        }

    def status(self) -> dict[str, Any]:
        with self._rd() as conn:
            leases = [
                self._lease_row(r).as_dict()
                for r in conn.execute("SELECT * FROM leases ORDER BY id").fetchall()
            ]
            active = [l for l in leases if l["status"] == "active"]
            span = None
            if active:
                span = (
                    min(l["lo"] for l in active),
                    max(l["hi"] for l in active),
                )
            handoffs = [
                self._handoff_dict(r)
                for r in conn.execute("SELECT * FROM handoffs ORDER BY id").fetchall()
            ]
            held = [
                {
                    "request_id": r["request_id"],
                    "lease_id": r["lease_id"],
                    "range": [r["lo"], r["hi"]],
                }
                for r in conn.execute(
                    "SELECT * FROM holds WHERE result IS NULL ORDER BY rowid"
                ).fetchall()
            ]
            body = {
                "disk_bytes": self.disk_bytes,
                "leases": leases,
                "active_span": list(span) if span else None,
                "handoffs": handoffs,
                "held": held,
                # Journal rows are only visible to a live process while an
                # operation is between its durable intent and its commit; a
                # nonzero value after startup would mean recovery was skipped.
                "pending_recovery": int(
                    conn.execute("SELECT COUNT(*) AS n FROM journal").fetchone()["n"]
                ),
            }
            if span:
                tail = self._read_disk(span[0], span[1] - span[0])
                body["tail"] = {
                    "range": [span[0], span[1]],
                    "hex": _hex(tail),
                    "ascii": _ascii(tail),
                }
            else:
                body["tail"] = {"range": None, "hex": "", "ascii": ""}
            return body


def build_store(config: dict[str, Any]) -> Store:
    """Kept for tests and callers that prefer a function over the class."""
    return Store(config)
