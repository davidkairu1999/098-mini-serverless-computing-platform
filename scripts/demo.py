"""Observe actual worker lifecycles across independent installed dispatcher runs."""

import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from functiondeck.store import Store


def request(key, function, payload, version=1, deadline=2000):
    return json.dumps(
        {
            "request_id": key,
            "function": function,
            "version": version,
            "payload": payload,
            "deadline_ms": deadline,
        }
    )


def exercise(root, receipt):
    def cli(*args, valid=True):
        result = subprocess.run(
            [sys.executable, "-I", "-m", "functiondeck", "--root", str(root), *args],
            capture_output=True,
            timeout=40,
        )
        if not valid:
            return result.returncode == 2 and b"invalid function request" in result.stderr
        result.check_returncode()
        return json.loads(result.stdout)

    checks = receipt["checks"]
    cleanup = receipt["cleanup"]
    summary = request("totals", "summary", {"cents": [125, -25, 7]})
    checks["queued_before_restart"] = cli("submit", summary)["state"] == "queued"
    store = Store(root)
    checks["invalid_rejected"] = cli("submit", request("bad", "unknown", {}), valid=False)
    calls = [
        request("stop", "delay", {"milliseconds": 3000}, deadline=4000),
        request("slow", "delay", {"milliseconds": 1500}, deadline=75),
        request("retry", "transient", {"cents": [50, 25]}),
        request("first", "text", {"text": "café"}),
        request("second", "text", {"text": "café"}, version=2),
        request("bytes", "checksum", {"length": 32, "byte": 7}),
    ]
    for call in calls:
        store.submit(call)
    runner = subprocess.Popen(
        [sys.executable, "-I", "-m", "functiondeck", "--root", str(root), "run"],
        stdout=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and runner.poll() is None:
            info = store.history("stop")
            if info["receipts"] and info["receipts"][0]["pid"]:
                break
            time.sleep(0.01)
        else:
            raise RuntimeError("worker never became ready")
        checks["running_cancel_requested"] = cli("cancel", "stop")["cancellation"] == "requested"
        raw, _ = runner.communicate(timeout=40)
        if runner.returncode:
            raise RuntimeError("dispatcher failed")
        first = json.loads(raw)
    finally:
        if runner.poll() is None:
            runner.terminate()
            try:
                runner.wait(timeout=8)
            except subprocess.TimeoutExpired:
                runner.kill()
                runner.wait(timeout=3)
        runner.stdout.close()
    receipt["first_dispatch"] = first
    checks["concurrent_workers_bounded"] = first["peak_workers"] == 2
    checks["separate_worker_processes"] = all(
        r["pid"] and r["pid"] != first["dispatcher_pid"] for r in first["receipts"]
    )
    initial = store.metrics()
    checks["expected_first_outcomes"] = initial["invocation_states"] == {
        "succeeded": 4,
        "cancelled": 1,
        "timed_out": 1,
        "failed": 1,
    }
    checks["explicit_retry_requested"] = cli("retry", "retry")["state"] == "queued"
    second = cli("run")
    receipt["retry_dispatch"] = second
    checks["stable_replay"] = cli("submit", summary) == {
        "request_id": "totals",
        "replayed": True,
        "state": "succeeded",
    }
    checks["nothing_redelivered"] = not cli("run")["receipts"]
    history = {
        key: store.history(key)
        for key in ("totals", "stop", "slow", "retry", "first", "second", "bytes")
    }
    receipt["history"] = history

    def last(key):
        return history[key]["receipts"][-1]

    checks["integer_summary"] = last("totals")["result"] == {"count": 3, "total_cents": 107}
    checks["version_specific_results"] = last("first")["result"] == {
        "characters": 4,
        "words": 1,
    } and last("second")["result"] == {"characters": 4, "words": 1, "utf8_bytes": 5}
    checks["generated_checksum"] = (
        last("bytes")["result"]["sha256"] == hashlib.sha256(bytes([7]) * 32).hexdigest()
    )
    checks["failed_then_retried"] = (
        [r["state"] for r in history["retry"]["receipts"]] == ["failed", "succeeded"]
        and history["retry"]["receipts"][0]["exit_code"] == 23
        and last("retry")["result"] == {"count": 2, "total_cents": 75}
    )
    checks["timeout_and_cancellation_reaped"] = (
        last("slow")["state"] == "timed_out"
        and last("stop")["state"] == "cancelled"
        and all(
            last(key)["exit_code"] < 0 and last(key)["result"] is None for key in ("stop", "slow")
        )
    )
    checks["restart_history"] = cli("history", "retry") == history["retry"]
    receipt["metrics"] = cli("metrics")
    checks["separate_attempt_counts"] = (
        receipt["metrics"]["attempts"] == 8 and receipt["metrics"]["invocations"] == 7
    )
    cleanup["all_workers_waited"] = all(
        batch["active_after"] == 0 and all(r["exit_code"] is not None for r in batch["receipts"])
        for batch in (first, second)
    )
    cleanup["dispatcher_reaped"] = runner.returncode == 0
    cleanup["queue_drained"] = not store.queue()


def main():
    start = time.monotonic()
    default = Path(__file__).resolve().parents[1] / "evidence"
    out = Path(os.environ.get("PROJECT100_EVIDENCE_DIR", str(default))).absolute()
    if out.resolve() != out or (out / "runtime.json").is_symlink():
        raise ValueError("redirected evidence")
    out.mkdir(exist_ok=True)
    receipt = {
        "status": "FAIL",
        "python": platform.python_version(),
        "platform": platform.platform(),
        "runtime_kind": "installed dispatcher processes and trusted function workers",
        "checks": {},
        "cleanup": {},
    }
    try:
        with tempfile.TemporaryDirectory(dir=out, prefix="functiondeck-") as tmp:
            exercise(Path(tmp) / "jobs", receipt)
        receipt["cleanup"]["scratch_removed"] = not Path(tmp).exists()
        if not all(receipt["checks"].values()) or not all(receipt["cleanup"].values()):
            raise RuntimeError("worker checks failed")
        receipt["status"] = "PASS"
    finally:
        receipt["observed_seconds"] = time.monotonic() - start
        data = json.dumps(receipt, indent=2)
        with tempfile.NamedTemporaryFile(mode="w", dir=out, delete=False) as stream:
            stream.write(data + "\n")
        os.replace(stream.name, out / "runtime.json")
        print(data)


if __name__ == "__main__":
    main()
