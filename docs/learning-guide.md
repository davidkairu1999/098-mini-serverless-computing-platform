# Learning guide

Personal documentation review, code walkthrough and independent work remain pending.

## Read a receipt

An invocation is a request to compute something. An attempt is one effort to execute it. A failed attempt and a successful retry share the request ID. They keep different attempt numbers and exit receipts. A function version specifies exactly which behavior the request selects.

1. Read `functiondeck/catalog.py`. Compare the two text handlers and identify the exact input checks.
2. Follow `Store.submit` and `Store.claim` in `functiondeck/store.py`. Explain why replay compares the stored body and why claim creates the attempt in one transaction.
3. Trace `ownership`, `exchange` and `reap` in `functiondeck/dispatcher.py`. Identify what the child inherits and when the deadline starts.
4. Run the README example and read `functiondeck/__main__.py`. Compare the metrics with both attempt histories.
5. Inspect `tests/test_dispatch.py` and `scripts/demo.py` to separate injected faults from real process outcomes.

## Prediction exercises

- Predict what changes when a caller resubmits the exact same request after a successful result. Then change only the deadline while retaining the ID.
- Compare the results for versions one and two of `text` with `café` as input.
- Predict how a queued cancellation differs from an interrupted or timed-out attempt in the metrics.

## Debugging exercises

Run `.venv/bin/pytest -q tests/test_dispatch.py -k restart_recovery`. Trace the simulated abandoned claim. Explain why the first receipt has no measured duration. Then run the standalone demo and find the two receipts for `retry`. Identify which process failed and why the second attempt was permitted.

## Interview questions

- What race could let a cancellation disappear between child exit and result persistence?
- Why does inheriting a supervisor lock affect restart behavior?
- Which guarantees would a function with external side effects require before retrying?
- Which security properties remain absent even with isolated Python and hard deadlines?

## Reserved independent challenge

Pending and unimplemented. Each request currently requires an exact numeric version.

**Reserved independent challenge:** Add version aliases with atomic promotion/rollback and preserved historical version records.
