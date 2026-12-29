import hashlib
import json

import pytest

from functiondeck.catalog import CATALOG, parse


def job(name="summary", payload=None, **changes):
    default = {
        "request_id": "lab",
        "function": name,
        "version": 1,
        "payload": {"cents": [10, -2]} if payload is None else payload,
    }
    return json.dumps({**default, **changes})


@pytest.mark.parametrize(
    "raw",
    [
        "{",
        "[]",
        "x" * 4097,
        '{"request_id":"a","request_id":"b"}',
        job("unknown"),
        job("summary", command="anything"),
        job("summary", version="1"),
        job("summary", version=True),
        job("summary", version=3),
        job("summary", request_id="../x"),
        job("summary", deadline_ms=49),
        job("summary", deadline_ms=4001),
        job("summary", {"cents": [1.1]}),
        job("summary", {"cents": [True]}),
        job("summary", {"cents": []}),
        job("summary", {"cents": [0] * 65}),
        job("summary", {"cents": [10], "script": "unknown"}),
        job("text", {"text": "z" * 513}),
        job("delay", {"milliseconds": 3001}),
        job("checksum", {"length": 65537, "byte": 1}),
        job("checksum", {"length": 1, "byte": 256}),
    ],
)
def test_only_bounded_exact_requests_are_accepted(raw):
    with pytest.raises(ValueError):
        parse(raw)


def test_exact_integer_arithmetic_and_frozen_catalog():
    assert parse(job()).invoke(1) == {"count": 2, "total_cents": 8}
    with pytest.raises(TypeError):
        CATALOG["example", 1] = None


def test_text_version_contracts_and_stable_fingerprints():
    old = parse(job("text", {"text": "a é"}))
    new = parse(job("text", {"text": "a é"}, version=2))
    assert old.invoke(1) == {"characters": 3, "words": 2}
    assert new.invoke(1) == {"characters": 3, "words": 2, "utf8_bytes": 4}
    assert old.fingerprint() != new.fingerprint()
    assert parse(new.canonical()).fingerprint() == new.fingerprint()


def test_generated_bytes_and_empty_checksum():
    for n in (0, 65536):
        data = parse(job("checksum", {"length": n, "byte": 255})).invoke(1)
        assert data == {"sha256": hashlib.sha256(b"\xff" * n).hexdigest()}


def test_transient_is_a_fixed_first_attempt_failure():
    call = parse(job("transient"))
    with pytest.raises(SystemExit) as error:
        call.invoke(1)
    assert error.value.code == 23
    assert call.invoke(2)["total_cents"] == 8


def test_worker_handshake_and_receipt_are_bound_to_input(monkeypatch, capsys):
    from io import BytesIO
    from types import SimpleNamespace

    from functiondeck import catalog

    raw = job("delay", {"milliseconds": 1})
    timers = []
    simulated = SimpleNamespace(
        alarm=lambda seconds: timers.append(seconds),
        ITIMER_REAL=1,
        setitimer=lambda _, duration: timers.append(duration),
    )
    monkeypatch.setattr(catalog, "signal", simulated)
    monkeypatch.setattr(
        catalog,
        "sys",
        SimpleNamespace(
            argv=["entry", "1"], stdin=SimpleNamespace(buffer=BytesIO(raw.encode() + b"\n!"))
        ),
    )
    catalog.worker()
    ready, data = capsys.readouterr().out.splitlines()
    assert ready == "READY" and timers == [8, 2]
    result = json.loads(data)
    assert result["fingerprint"] == parse(raw).fingerprint()
    assert result["result"] == {"requested_ms": 1}
