import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

import functiondeck.store as model
from functiondeck import __main__ as cli
from functiondeck import dispatcher
from functiondeck.dispatcher import Dispatcher, ownership
from functiondeck.store import Rejected, Store


def request(key, name="summary", payload=None, deadline=2000):
    return json.dumps(
        {
            "request_id": key,
            "function": name,
            "version": 1,
            "payload": payload or {"cents": [100, -50]},
            "deadline_ms": deadline,
        }
    )


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / "lab", create=True)


def test_concurrent_replays_create_one_queue_entry(store):
    barrier = Barrier(4, timeout=5)

    def enqueue(_):
        barrier.wait()
        return store.submit(request("one"))["replayed"]

    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(enqueue, range(4))) == 3
    assert store.queue() == ["one"]
    with pytest.raises(Rejected, match="conflict"):
        store.submit(request("one", deadline=3000))


def test_capacity_duplicate_and_cancellation(store):
    for i in range(8):
        store.submit(request("key" + str(i)))
    with pytest.raises(Rejected, match="queue full"):
        store.submit(request("overflow"))
    assert store.submit(request("key0"))["replayed"]
    assert store.cancel("key0") == store.cancel("key0") == "cancelled"
    assert not store.claim("key0")
    assert store.history("key0")["receipts"] == []
    store.submit(request("overflow"))
    assert len(store.queue()) == 8


def test_closed_history_capacity_preserves_replay(store, monkeypatch):
    monkeypatch.setattr(model, "MAX_HISTORY", 1)
    store.submit(request("a"))
    store.cancel("a")
    with pytest.raises(Rejected, match="history full"):
        store.submit(request("b"))
    assert store.submit(request("a"))["state"] == "cancelled"


def test_attempt_number_guards_and_cancel_wins_commit_race(store):
    store.submit(request("one"))
    _, n = store.claim("one")
    store.started("one", n, 101)
    with pytest.raises(Rejected, match="stale worker"):
        store.started("one", n, 102)
    with pytest.raises(Rejected, match="stale"):
        store.finish("one", n + 1, "failed")
    assert store.cancel("one") == "requested"
    assert store.finish("one", n, "succeeded", result={"hidden": True}) == "cancelled"
    assert store.history("one")["receipts"][0]["result"] is None
    with pytest.raises(Rejected, match="retry"):
        store.retry("one")


def test_restart_recovery_is_explicit_and_preserves_attempts(store):
    store.submit(request("lost"))
    store.claim("lost")
    reopened = Store(store.root)
    result = Dispatcher(reopened).run()
    assert result["interrupted"] == 1 and result["receipts"] == []
    assert reopened.history("lost")["state"] == "interrupted"
    assert reopened.retry("lost") == "queued"
    Dispatcher(reopened).run()
    history = store.history("lost")
    assert [row["state"] for row in history["receipts"]] == ["interrupted", "succeeded"]
    assert store.metrics()["measured_attempts"] == 1


def test_successful_dispatch_dedup_and_restart(store):
    for key in ("one", "two", "three"):
        store.submit(request(key))
    finished = Dispatcher(store).run()
    assert finished["peak_workers"] == 2 and finished["active_after"] == 0
    for row in finished["receipts"]:
        assert row["pid"] != os.getpid() and row["exit_code"] == 0
        result = store.history(row["request_id"])["receipts"][0]["result"]
        assert result == {"total_cents": 50, "count": 2}
    cold = Store(store.root)
    assert cold.submit(request("one"))["replayed"]
    assert not Dispatcher(cold).run()["receipts"]
    assert cold.metrics()["attempts"] == 3
    with pytest.raises(Rejected, match="finished"):
        cold.cancel("one")


def test_failed_worker_requires_manual_retry(store):
    store.submit(request("test", "transient"))
    first = Dispatcher(store).run()["receipts"][0]
    assert first["state"] == "failed" and first["exit_code"] == 23
    assert not Dispatcher(store).run()["receipts"]
    assert store.retry("test") == "queued"
    assert Dispatcher(store).run()["receipts"][0]["state"] == "succeeded"
    assert store.metrics()["attempt_states"] == {"failed": 1, "succeeded": 1}


def test_real_deadline_and_retry_ceiling(store):
    store.submit(request("slow", "delay", {"milliseconds": 1100}, 50))
    for number in (1, 2):
        event = Dispatcher(store).run()["receipts"][0]
        assert event["attempt"] == number and event["state"] == "timed_out"
        assert event["exit_code"] < 0
        if number == 1:
            store.retry("slow")
    with pytest.raises(Rejected, match="retry unavailable"):
        store.retry("slow")
    assert all(r["result"] is None for r in store.history("slow")["receipts"])


def test_live_cancellation_terminates_only_owned_process(store):
    store.submit(request("wait", "delay", {"milliseconds": 3000}, 4000))
    store.submit(request("healthy"))
    with ThreadPoolExecutor(1) as pool:
        task = pool.submit(Dispatcher(store).run)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            rows = store.history("wait")["receipts"]
            if rows and rows[0]["pid"]:
                break
            time.sleep(0.01)
        else:
            pytest.fail("worker did not start")
        assert store.cancel("wait") == "requested"
        batch = task.result(timeout=10)
    assert batch["active_after"] == 0
    assert store.history("healthy")["state"] == "succeeded"
    assert store.history("wait")["state"] == "cancelled"
    assert store.history("wait")["receipts"][0]["exit_code"] < 0


def test_dispatcher_exclusion_and_stale_snapshot(store):
    with ownership(store.root) as owner:
        with pytest.raises(Rejected, match="busy"):
            Dispatcher(store).run()
        store.submit(request("test"))
        store.cancel("test")
        assert Dispatcher(store).run_one("test", owner)["skipped"]


def test_code_and_fingerprint_changes_cannot_be_dispatched(store):
    store.submit(request("one"))
    with store.connect(True) as db:
        db.execute("UPDATE jobs SET fingerprint='wrong'")
    with pytest.raises(Rejected, match="persisted request"):
        store.claim("one")
    assert not store.history("one")["receipts"]


def test_missing_and_unsafe_ledgers(tmp_path, store):
    with pytest.raises(Rejected, match="no such"):
        store.history("not-here")
    with pytest.raises(Rejected, match="private"):
        Store(tmp_path / "unknown")
    other = tmp_path / "other"
    other.symlink_to(store.root)
    with pytest.raises(Rejected, match="redirected"):
        Store(other, create=True)
    store.db.rename(store.root / "saved")
    with pytest.raises(Rejected, match="missing"):
        Store(store.root)
    store.db.symlink_to(store.root / "saved")
    with pytest.raises(Rejected, match="unsafe"):
        Store(store.root)


def test_worker_launch_failure_becomes_failed_receipt(store, monkeypatch):
    store.submit(request("one"))

    def fail(*args, **kwargs):
        raise OSError

    monkeypatch.setattr(dispatcher.subprocess, "Popen", fail)
    event = Dispatcher(store).run()["receipts"][0]
    assert event["state"] == "failed" and event["pid"] is None
    assert store.history("one")["receipts"][0]["reason"] == "launch or protocol failure"


def test_cli_catalog_requests_history_and_controls(tmp_path, monkeypatch, capsys):
    def call(*args):
        monkeypatch.setattr(sys, "argv", ["functiondeck", "--root", str(tmp_path / "cli"), *args])
        cli.main()
        return json.loads(capsys.readouterr().out)

    assert len(call("catalog")) == 6
    assert call("submit", request("one"))["state"] == "queued"
    assert call("cancel", "one")["cancellation"] == "cancelled"
    assert not call("run")["receipts"]
    assert call("history", "one")["state"] == "cancelled"
    assert call("metrics")["attempts"] == 0
    with pytest.raises(SystemExit) as error:
        call("retry", "one")
    assert error.value.code == 2


def test_child_holds_dispatch_lock_until_it_terminates(store):
    """Release the supervisor's descriptor with the bounded worker still waiting."""
    import subprocess

    with ownership(store.root) as owner:
        child = subprocess.Popen(
            [sys.executable, "-I", str(dispatcher.ENTRY), "1"],
            pass_fds=(owner,),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )
    try:
        with pytest.raises(Rejected, match="busy"), ownership(store.root):
            pytest.fail("second supervisor acquired lock before child exit")
    finally:
        dispatcher.reap(child)
        child.stdin.close()
        child.stdout.close()
    assert Dispatcher(store).run()["active_after"] == 0


def test_malformed_result_cannot_be_credited_as_success():
    from io import BytesIO
    from types import SimpleNamespace

    call = model.parse(request("one"))
    wrong = {
        "pid": 42,
        "attempt": 1,
        "request_id": "other",
        "fingerprint": call.fingerprint(),
        "result": {"count": 1},
    }
    for data in [json.dumps(wrong).encode(), b"x" * 1025, b"[]"]:
        child = SimpleNamespace(pid=42, stdout=BytesIO(data))
        with pytest.raises(ValueError):
            dispatcher.check_output(child, call, 1)


def test_aborted_before_start_never_releases_execution_gate(store):
    store.submit(request("wait", "delay", {"milliseconds": 500}))
    job, number = store.claim("wait")
    assert store.cancel("wait") == "requested"
    with ownership(store.root) as owner:
        import subprocess

        child = subprocess.Popen(
            [sys.executable, "-I", str(dispatcher.ENTRY), "1"],
            pass_fds=(owner,),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )
        try:
            state, output, _ = dispatcher.exchange(store, child, job, number)
            assert state == "cancelled" and output is None and not child.stdin.closed
        finally:
            dispatcher.reap(child)
            child.stdin.close()
            child.stdout.close()
