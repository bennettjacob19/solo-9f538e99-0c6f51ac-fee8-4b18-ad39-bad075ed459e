"""Crash-recovery tests for the undo journal.

Each test forks a real process that drives one store operation and is killed
with ``os._exit`` at a chosen point, then reopens the store in this process
and asserts what the operator sees: uncommitted writes are fully rolled back
byte-for-byte, committed ones keep both their bytes and their cached result,
and retries replay the original answer without touching later writes.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap

import pytest

from app.store import Store

DISK = 1024


@pytest.fixture()
def cfg(tmp_path):
    return {
        "disk_bytes": DISK,
        "disk_path": str(tmp_path / "disk.img"),
        "db_path": str(tmp_path / "state.db"),
    }


CHILD = textwrap.dedent(
    """
    import os, sys
    sys.path.insert(0, {root!r})
    from app.store import Store

    cfg = {cfg!r}
    crash = {crash!r}
    store = Store(cfg)

    if crash in ("write_crc", "hold_crc"):
        real = store._write_disk
        def crashing(lo, payload):
            # Put *part* of the payload down, then die: this is the torn write
            # a power cut in the middle of a write looks like.
            real(lo, payload[: max(1, len(payload) // 2)])
            os._exit(17)
        store._write_disk = crashing
    elif crash == "before_commit":
        real_write = store._write_disk
        # die after the image write, before the result transaction
        def boom(lo, payload):
            real_write(lo, payload)
            os._exit(18)
        store._write_disk = boom

    {body}
    """
)


def run_child(cfg, body, crash):
    script = CHILD.format(
        root=os.getcwd(), cfg=cfg, crash=crash, body=textwrap.indent(body, "")
    )
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
    )
    return proc


def seed(cfg, store=None):
    store = store or Store(cfg)
    store.acquire("A", 0, DISK, "lease")
    return store


def test_torn_write_before_result_commit_is_fully_rolled_back(cfg):
    seed(cfg)
    proc = run_child(
        cfg,
        """
store.write(1, 100, 200, {"data_hex": "ab" * 100}, "w-crash")
""",
        "write_crc",
    )
    assert proc.returncode == 17, proc.stderr

    reopened = Store(cfg)
    # Whole range is back to its pre-write bytes, not half new + half old.
    assert reopened.dump(100, 200)["hex"] == "00" * 100
    # No cached success: the write was never acknowledged.
    retry = reopened.write(1, 100, 200, {"data_hex": "cd" * 100}, "w-crash")
    assert retry["status"] == "written" and retry["replayed"] is False
    assert reopened.dump(100, 200)["hex"] == "cd" * 100


def test_write_applied_but_not_committed_is_rolled_back(cfg):
    seed(cfg)
    proc = run_child(
        cfg,
        """
store.write(1, 300, 400, {"data_hex": "ef" * 100}, "w-crash")
""",
        "before_commit",
    )
    assert proc.returncode == 18, proc.stderr

    reopened = Store(cfg)
    assert reopened.dump(300, 400)["hex"] == "00" * 100
    # Same request id may retry normally (there is no stale success cached).
    ok = reopened.write(1, 300, 400, {"data_hex": "11" * 100}, "w-crash")
    assert ok["status"] == "written" and ok["replayed"] is False


def test_committed_write_keeps_bytes_and_result_across_restart(cfg):
    store = seed(cfg)
    store.write(1, 0, 16, {"data_hex": "22" * 16}, "w1")
    reopened = Store(cfg)
    assert reopened.dump(0, 16)["hex"] == "22" * 16
    replay = reopened.write(1, 0, 16, {"data_hex": "99" * 16}, "w1")
    assert replay["replayed"] is True and replay["status"] == "written"


def test_crash_during_recovery_repeats_restore(cfg):
    seed(cfg)
    # Plant a pending journal row and a torn image *after* the store opened,
    # then run a recovery pass that dies halfway through restoring the bytes.
    proc = run_child(
        cfg,
        """
store = Store(cfg)
import json, os
with store._tx() as conn:
    store._journal(
        conn, "write", "j1", 1, 500, 600, b"\\xaa" * 100,
        {"replayed": False, "request_id": "j1", "lease_id": 1,
         "range": [500, 600], "status": "written", "reason": None,
         "lease": store.lease_status(1)},
    )
with open(cfg["disk_path"], "r+b") as fh:
    fh.seek(500); fh.write(b"\\xaa" * 100); fh.flush(); os.fsync(fh.fileno())

real = store._write_disk
def half_then_die(lo, payload):
    real(lo, payload[: len(payload) // 2])
    os._exit(19)
store._write_disk = half_then_die
store._recover()
""",
        "",
    )
    assert proc.returncode == 19, proc.stderr

    reopened = Store(cfg)
    assert reopened.dump(500, 600)["hex"] == "00" * 100


def test_interrupted_continue_of_hold_restores_original_bytes(cfg):
    seed(cfg)
    store = Store(cfg)
    store.handoff(1, "B", 900, "ho")  # A keeps [0,900), B gets [900,1024)
    store.write(1, 700, 800, {"data_hex": "33" * 100}, "existing")
    store.hold(1, 700, 800, {"data_hex": "44" * 100}, "hw")

    proc = run_child(
        cfg,
        """
store.continue_hold("hw")
""",
        "hold_crc",
    )
    assert proc.returncode == 17, proc.stderr

    reopened = Store(cfg)
    # Bytes that were there before continue are intact; the new payload is not.
    assert reopened.dump(700, 800)["hex"] == "33" * 100
    # The hold is still pending and can be continued again.
    assert reopened.held()["held"][0]["request_id"] == "hw"
    out = reopened.continue_hold("hw")
    assert out["status"] == "written" and out["replayed"] is False
    assert reopened.dump(700, 800)["hex"] == "44" * 100
    again = reopened.continue_hold("hw")
    assert again["replayed"] is True and again["status"] == "written"


def test_retry_after_recovery_does_not_clobber_later_write(cfg):
    seed(cfg)
    proc = run_child(
        cfg,
        """
store.write(1, 0, 10, {"data_hex": "55" * 10}, "w-crash")
""",
        "before_commit",
    )
    assert proc.returncode == 18, proc.stderr

    reopened = Store(cfg)
    # A different request lands in a neighbouring range after recovery.
    reopened.write(1, 10, 20, {"data_hex": "66" * 10}, "later")
    # Retrying the crashed request id rewrites only its own range.
    out = reopened.write(1, 0, 10, {"data_hex": "77" * 10}, "w-crash")
    assert out["status"] == "written"
    assert reopened.dump(0, 10)["hex"] == "77" * 10
    assert reopened.dump(10, 20)["hex"] == "66" * 10
    # Replaying it once more returns the original answer and keeps bytes.
    again = reopened.write(1, 0, 10, {"data_hex": "00" * 10}, "w-crash")
    assert again["replayed"] is True
    assert reopened.dump(0, 10)["hex"] == "77" * 10


def test_two_pending_journals_both_restored(cfg, monkeypatch):
    seed(cfg)
    # Simulate two operations that each got their intent committed but were
    # killed before the result landed, by writing journal rows directly.
    store = Store(cfg)
    import json
    import time

    with store._tx() as conn:
        for rid, lo in (("j1", 0), ("j2", 100)):
            store._journal(
                conn,
                "write",
                rid,
                1,
                lo,
                lo + 10,
                b"\xde" * 10,
                {
                    "replayed": False,
                    "request_id": rid,
                    "lease_id": 1,
                    "range": [lo, lo + 10],
                    "status": "written",
                    "reason": None,
                    "lease": store.lease_status(1),
                },
            )
    # Tear the image as if each write had started.
    with open(cfg["disk_path"], "r+b") as fh:
        fh.seek(0)
        fh.write(b"\xde" * 10)
        fh.seek(100)
        fh.write(b"\xde" * 10)
        fh.flush()
        os.fsync(fh.fileno())

    reopened = Store(cfg)
    assert reopened.dump(0, 10)["hex"] == "00" * 10
    assert reopened.dump(100, 110)["hex"] == "00" * 10
    assert reopened.write(1, 0, 10, {"data_hex": "88" * 10}, "j1")["replayed"] is False
    assert reopened.dump(0, 10)["hex"] == "88" * 10


def test_http_reads_work_after_recovery(cfg):
    """The HTTP surface serves the recovered image and replays only committed ops."""
    from app import create_app

    seed(cfg)
    proc = run_child(
        cfg,
        """
store.write(1, 40, 56, {"data_hex": "ab" * 16}, "w-crash")
""",
        "write_crc",
    )
    assert proc.returncode == 17, proc.stderr

    app = create_app(Store(cfg))
    app.config.update(TESTING=True)
    client = app.test_client()

    status = client.get("/api/status").get_json()
    assert status["pending_recovery"] == 0
    # Recovered range is the original zeroes, readable through the lease API.
    rd = client.get("/api/leases/1/read?lo=40&hi=56").get_json()
    assert rd["data_hex"] == "00" * 16
    # Retrying the crashed request id writes normally now.
    retry = client.post(
        "/api/writes",
        json={"lo": 40, "hi": 56, "data_hex": "cd" * 16, "request_id": "w-crash"},
        headers={"X-Lease-Id": "1"},
    ).get_json()
    assert retry["status"] == "written" and retry["replayed"] is False
    assert client.get("/api/disk?lo=40&hi=56").get_json()["hex"] == "cd" * 16
