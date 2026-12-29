"""Fixed exact-version catalog and the only child entry point."""

import hashlib
import json
import os
import signal
import sys
import time
from types import MappingProxyType
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator


class Strict(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class Amounts(Strict):
    cents: list[Annotated[int, Field(ge=-1_000_000, le=1_000_000)]] = Field(
        min_length=1, max_length=64
    )


class Text(Strict):
    text: str = Field(min_length=1, max_length=512)


class Generated(Strict):
    length: int = Field(ge=0, le=65_536)
    byte: int = Field(ge=0, le=255)


class Delay(Strict):
    milliseconds: int = Field(ge=1, le=3000)


def summarize(data, attempt):
    return {"total_cents": sum(data.cents), "count": len(data.cents)}


def text_v1(data, attempt):
    return {"characters": len(data.text), "words": len(data.text.split())}


def text_v2(data, attempt):
    return {**text_v1(data, attempt), "utf8_bytes": len(data.text.encode())}


def checksum(data, attempt):
    return {"sha256": hashlib.sha256(bytes([data.byte]) * data.length).hexdigest()}


def delay(data, attempt):
    time.sleep(data.milliseconds / 1000)
    return {"requested_ms": data.milliseconds}


def transient(data, attempt):
    if attempt == 1:
        raise SystemExit(23)
    return summarize(data, attempt)


CATALOG = MappingProxyType(
    {
        ("summary", 1): (Amounts, summarize),
        ("text", 1): (Text, text_v1),
        ("text", 2): (Text, text_v2),
        ("checksum", 1): (Generated, checksum),
        ("delay", 1): (Delay, delay),
        ("transient", 1): (Amounts, transient),
    }
)


class Request(Strict):
    request_id: str = Field(pattern=r"^[a-z][a-z0-9-]{0,31}$")
    function: str = Field(max_length=16)
    version: int
    payload: dict
    deadline_ms: int = Field(ge=50, le=4000, default=2000)

    @model_validator(mode="after")
    def check_catalog(self):
        entry = CATALOG.get((self.function, self.version))
        if entry is None:
            raise ValueError("unknown function version")
        entry[0].model_validate(self.payload)
        return self

    def canonical(self):
        return json.dumps(
            self.model_dump(), sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )

    def fingerprint(self):
        return hashlib.sha256(self.canonical().encode()).hexdigest()

    def invoke(self, attempt):
        model, handler = CATALOG[self.function, self.version]
        return handler(model.model_validate(self.payload), attempt)


def unique_fields(pairs):
    if len(dict(pairs)) != len(pairs):
        raise ValueError("duplicate field")
    return dict(pairs)


def parse(raw):
    if len(raw.encode()) > 4096:
        raise ValueError("request too large")
    try:
        req = Request.model_validate(json.loads(raw, object_pairs_hook=unique_fields))
        if len(req.canonical().encode()) > 4095:
            raise ValueError("normalized request too large")
        return req
    except (RecursionError, ValueError) as exc:
        raise ValueError("invalid function request") from exc


def worker():
    signal.alarm(8)
    attempt = int(sys.argv[1])
    if attempt not in (1, 2):
        raise SystemExit(2)
    job = parse(sys.stdin.buffer.readline(4098).decode().rstrip("\n"))
    print("READY", flush=True)
    # A one-byte start signal separates bounded interpreter startup from execution.
    if sys.stdin.buffer.read(1) != b"!":
        raise SystemExit(2)
    signal.setitimer(signal.ITIMER_REAL, job.deadline_ms / 1000)
    result = job.invoke(attempt)
    print(
        json.dumps(
            {
                "pid": os.getpid(),
                "attempt": attempt,
                "request_id": job.request_id,
                "fingerprint": job.fingerprint(),
                "result": result,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    worker()
