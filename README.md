# FunctionDeck

Project 098 is a bounded local function dispatcher. Submit a synthetic JSON request, close the client, and run a separate dispatcher against the same SQLite ledger. A successful invocation returns a version-specific result. A failed worker leaves an attempt receipt for inspection and an explicit retry decision.

Only the six packaged entries below are available. The CLI accepts no code, commands, file paths as function inputs or external execution targets. Process separation limits the lifetime of a call. Workers still run with the local account's privileges, so this is unsuitable for untrusted code.

## Install

Use Python 3.12 on macOS or Linux. The worker supervisor uses POSIX advisory locks, signals and inherited file descriptors.

```sh
git clone https://github.com/davidkairu1999/098-mini-serverless-computing-platform.git
cd 098-mini-serverless-computing-platform
mkdir -p .scratch/build-temp .cache/pip evidence
export TMPDIR="$PWD/.scratch/build-temp" PIP_CACHE_DIR="$PWD/.cache/pip"
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
.venv/bin/python -m pip check
.venv/bin/functiondeck catalog
```

## Submit and run

```sh
.venv/bin/functiondeck --root .scratch/jobs submit '{"request_id":"cart","function":"summary","version":1,"payload":{"cents":[125,-25,7]}}'
.venv/bin/functiondeck --root .scratch/jobs submit '{"request_id":"sample","function":"transient","version":1,"payload":{"cents":[75]}}'
.venv/bin/functiondeck --root .scratch/jobs run
.venv/bin/functiondeck --root .scratch/jobs history cart
.venv/bin/functiondeck --root .scratch/jobs history sample
.venv/bin/functiondeck --root .scratch/jobs retry sample
.venv/bin/functiondeck --root .scratch/jobs run
.venv/bin/functiondeck --root .scratch/jobs metrics
```

The cart totals 107 cents. The synthetic transient function exits with code 23 on attempt one. Its second attempt should return 75 cents. The ledger then has two requests and three attempts. A dispatcher command can exit successfully while reporting failed jobs. Check each receipt.

## Exact catalog and request contract

| Function | Version | Payload | Output or behavior |
| --- | --- | --- | --- |
| `summary` | 1 | `cents`, 1–64 integers from −1,000,000 through 1,000,000 | Count and exact integer sum |
| `text` | 1 | `text`, 1–512 characters | Unicode code-point count and whitespace-delimited word count |
| `text` | 2 | Same input | Adds UTF-8 byte count |
| `checksum` | 1 | `byte` from 0–255 and `length` from 0–65,536 | SHA-256 of generated repeated bytes |
| `delay` | 1 | `milliseconds` from 1–3,000 | Sleep for a controlled deadline or cancellation exercise |
| `transient` | 1 | Same as summary | Fail on the first attempt and summarize on retry |

Use an explicit integer version, an exact payload, and a `request_id` starting with a lowercase ASCII letter followed by up to 31 lowercase letters, digits or hyphens. Optional `deadline_ms` defaults to 2,000 and accepts 50–4,000. Numbers are strict integers. Extra and duplicate fields are rejected. JSON is limited to 4,096 UTF-8 bytes, and its normalized form to 4,095 before the line delimiter. The client returns exit code 2 for invalid requests.

## Cancellation and shutdown

```sh
.venv/bin/functiondeck --root .scratch/jobs submit '{"request_id":"pause","function":"delay","version":1,"payload":{"milliseconds":3000},"deadline_ms":4000}'
.venv/bin/functiondeck --root .scratch/jobs cancel pause
.venv/bin/functiondeck --root .scratch/jobs history pause
```

For running cancellation, submit a new ID and issue `run` in another terminal before canceling it. The dispatcher polls durable cancellation requests and waits for the exact worker to exit. The [demo](docs/verification.md) synchronizes on a recorded worker PID to demonstrate this reliably.

Each run exits after one bounded snapshot. Allow it to finish and inspect `metrics` before cleanup. Keep the ledger for restart experiments. When finished with this particular disposable example, review the directory, remove only its known files interactively and leave any unexpected files untouched.

```sh
ls -la .scratch/jobs
rm -i .scratch/jobs/dispatcher.lock .scratch/jobs/invocations.sqlite3
rmdir .scratch/jobs
```

[Architecture](docs/architecture.md) · [Verification](docs/verification.md) · [Learning guide](docs/learning-guide.md) · [Project report](docs/project-report.md)
