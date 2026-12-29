# Mini Serverless Computing Platform

FunctionDeck separates submission, bounded scheduling and trusted function execution. A stable ID binds an invocation to one exact version and normalized request. A separate process handles each attempt. SQLite preserves both the current job state and the history of attempts.

The main design tradeoff is replay after an ambiguous failure. A caller may safely inspect or resubmit a recorded request under the same ID. Repeating the actual computation requires an explicit retry decision, and the prior receipt stays visible. A timed-out or interrupted function might have performed work before losing its result.

The [verification guide](verification.md) covers the isolated runtime exercise and deliberately injected faults. The [architecture notes](architecture.md) describe the worker timer, cancellation race, retry ceiling and inherited dispatcher lock.

## Scope and résumé draft

The lab runs six fixed entries on one trusted POSIX host. It cannot safely host untrusted code or guarantee exactly-once side effects. Its short synthetic runs do not measure production throughput.

Built an AI-assisted local function dispatcher with strict versioned requests, bounded subprocess concurrency and durable SQLite attempt receipts. Verified replay, timeout, cancellation and explicit retry after a controlled worker failure.

Personal learning and independent extension remain pending.
