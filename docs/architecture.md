# Dispatch, receipts and recovery

## Identity and admission

The read-only catalog maps each exact function name and version to a strict Pydantic input model and a trusted packaged handler. FunctionDeck never constructs an import or command from a request. The caller provides a stable request ID. Validation applies before admission and again in the child. A sorted JSON representation fills the default deadline. SQLite stores this body alongside its SHA-256 fingerprint. Payloads remain local and should contain only synthetic data.

An immediate transaction compares the canonical body with any row for that ID. An equal replay returns the existing state without enqueueing another attempt. A changed payload, deadline, name or version conflicts. The invocation history holds 128 IDs. The queue holds eight waiting jobs. Completed requests keep their history. There is no silent eviction.

## Process boundaries

1. A dispatcher takes an exclusive nonblocking file lock for one private ledger. It recovers any abandoned running rows, then reads at most eight queued IDs in original submission order. Later submissions wait for another run.
2. Two supervisor threads can each claim one queued job and insert its numbered attempt in the same transaction. Cancellation before claim skips launch. SQLite transactions are short and are released before waiting for child processes.
3. The child runs isolated Python with the fixed packaged `catalog.py` entry point. Its only command argument is the attempt number. It reads bounded JSON on stdin, validates it and emits `READY`. The parent records the PID, checks cancellation and sends a one-byte execution signal.
4. The startup handshake has a five-second limit. Both the supervisor's monotonic deadline and a POSIX worker timer bound execution. A worker also sets an eight-second alarm before reading the request. The observed attempt duration includes interpreter startup, execution and reaping. The execution deadline begins at the start signal.
5. A successful exit must produce a JSON object of at most 1,024 bytes with matching PID, attempt, request ID and fingerprint. The supervisor records the result only for the currently running attempt. Failures retain a bounded reason and available exit information.

Only the supervisor holding the live child handle can terminate it. Timeout or cancellation triggers termination, a bounded wait, and a kill if required. Historical PIDs are evidence and never become signal destinations.

## State transitions

| Current state | Action | Result |
| --- | --- | --- |
| Queued | Claim | Running with a new attempt |
| Queued | Cancel | Cancelled without a worker |
| Running | Cancel | Durable request to stop the owned child |
| Running | Finalize | Succeeded, failed, timed out or cancelled |
| Running after loss of supervisor | New dispatch ownership | Interrupted, or cancelled if cancellation was already requested |
| Failed, timed out or interrupted | Explicit retry with remaining budget | Queued with unchanged body and ID |

A cancellation committed before finalization suppresses the result even if the worker completed in the meantime. A completed success or cancellation cannot be retried. Each ID has at most two attempts. A failure never initiates another execution automatically. Invocations and attempts have separate metrics. The mean duration includes only attempts that recorded elapsed time.

The lock descriptor passes to each child. If the supervisor exits abruptly, surviving children retain the lock until their descriptors close. A new supervisor reports busy until ownership is available. Recovery records an interrupted attempt instead of inferring whether the function completed. A crash between execution and commit can lose the result. Retry can repeat work, so this model assumes synthetic functions without external side effects.

## Boundaries

This is a single-host lab on a trusted private filesystem. Locks are cooperative. Do not substitute executables, database files, lock files or package contents during a run. Process isolation provides lifecycle control, with no operating-system sandbox, container, hostile-code protection or network isolation. There is no distributed scheduling, remote upload, billing, automatic scaling or production reliability guarantee.
