"""One dispatch owner, two concurrent trusted workers and one durable snapshot per run."""

import fcntl
import json
import os
import select
import signal
import stat
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Lock

from .store import Rejected

PARALLELISM = 2
STARTUP_SECONDS = 5
ENTRY = Path(__file__).with_name("catalog.py")


@contextmanager
def ownership(root):
    # Workers inherit this open description. If the dispatcher dies, the next
    # dispatcher cannot recover running rows while a previous child still owns it.
    fd = os.open(
        root / "dispatcher.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
    )
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Rejected("unsafe lock file")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise Rejected("dispatcher busy") from exc
        yield fd
    finally:
        os.close(fd)


def reap(child):
    if child.poll() is None:
        child.terminate()
    try:
        child.wait(timeout=1)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait(timeout=2)


def check_output(child, job, number):
    data = child.stdout.read(1025)
    if len(data) > 1024:
        raise ValueError("oversized reply")
    result = json.loads(data)
    if (
        not isinstance(result, dict)
        or set(result) != {"pid", "attempt", "request_id", "fingerprint", "result"}
        or result["pid"] != child.pid
        or result["request_id"] != job.request_id
        or result["fingerprint"] != job.fingerprint()
        or result["attempt"] != number
        or not isinstance(result["result"], dict)
    ):
        raise ValueError("mismatched receipt")
    return result["result"]


def exchange(store, child, job, number):
    key = job.request_id
    child.stdin.write(job.canonical().encode() + b"\n")
    child.stdin.flush()
    if not select.select([child.stdout], [], [], STARTUP_SECONDS)[0]:
        return "failed", None, "startup deadline"
    if child.stdout.readline(16) != b"READY\n":
        return "failed", None, "invalid handshake"
    store.started(key, number, child.pid)
    if store.cancelling(key):
        return "cancelled", None, "operator request"
    deadline = time.monotonic() + job.deadline_ms / 1000
    child.stdin.write(b"!")
    child.stdin.close()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return "timed_out", None, "execution deadline"
        try:
            code = child.wait(timeout=min(0.025, remaining))
        except subprocess.TimeoutExpired:
            if store.cancelling(key):
                return "cancelled", None, "operator request"
            continue
        if code == -signal.SIGALRM or time.monotonic() > deadline:
            return "timed_out", None, "execution deadline"
        if code != 0:
            return "failed", None, "worker exit"
        return "succeeded", check_output(child, job, number), None


class Dispatcher:
    def __init__(self, store):
        self.store = store
        self.mutex = Lock()
        self.active = 0
        self.peak = 0

    def run_one(self, key, owner):
        claim = self.store.claim(key)
        if claim is None:
            return {"request_id": key, "skipped": True}
        job, number = claim
        start = time.monotonic()
        child = None
        try:
            child = subprocess.Popen(
                [sys.executable, "-I", str(ENTRY), str(number)],
                pass_fds=(owner,),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env={"LANG": "C"},
            )
            with self.mutex:
                self.active += 1
                self.peak = max(self.peak, self.active)
            state, result, reason = exchange(self.store, child, job, number)
        except (OSError, ValueError):
            state, result, reason = "failed", None, "launch or protocol failure"
        finally:
            if child is not None:
                reap(child)
                child.stdin.close()
                child.stdout.close()
                with self.mutex:
                    self.active -= 1
        code = child.returncode if child is not None else None
        elapsed = (time.monotonic() - start) * 1000
        final = self.store.finish(
            key, number, state, code=code, elapsed=elapsed, result=result, reason=reason
        )
        return {
            "request_id": key,
            "attempt": number,
            "state": final,
            "pid": child.pid if child is not None else None,
            "exit_code": code,
        }

    def run(self):
        with ownership(self.store.root) as owner:
            interrupted = self.store.recover()
            keys = self.store.queue()
            self.peak = 0
            with ThreadPoolExecutor(max_workers=PARALLELISM) as pool:
                tasks = [pool.submit(self.run_one, key, owner) for key in keys]
                receipts = [task.result() for task in tasks]
            return {
                "dispatcher_pid": os.getpid(),
                "interrupted": interrupted,
                "peak_workers": self.peak,
                "active_after": self.active,
                "receipts": receipts,
            }
