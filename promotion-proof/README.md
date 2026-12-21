# PostgreSQL batch promotion experiment

The question is how much work one call to `SubagentBatchRepository.claim_items` does when opening a live window. One worker can lease one item while making hundreds more eligible. The baseline writes and refreshes each promoted row. The patch selects only their ordered IDs in a locking CTE and updates them together. The lease loop is separate and still scales with actual leases.

- [Base](https://github.com/bytedance/deer-flow/commit/1d51adf177baaa120674692837bf8addd292c46c) and [tested head](https://github.com/teavamc/deer-flow/commit/1a20e31898116158b0cae0ebb722872980d676d8)
- [Benchmark](measure.py), [row-level checks and rollback](boundaries.py), [raw pairs](samples.csv), [summary code](summarize.py)
- PostgreSQL 17.12 via Docker on loopback, Python 3.12.14, SQLAlchemy 2.0.49, asyncpg 0.31.0. Linux cloud worker reporting AMD EPYC 9V74, four CPU quota, 16 GiB memory limit. One caller with a warm pool. Do not infer production throughput or end-to-end agent latency.

## Results

Each cell gives base/head. Statement counts include the entire claim call. P95 is the nearest rank (29th of 30).

case | SQL base/head | median ms | P95 ms | head faster
---|---|---|---|---
single | 13/11 | 26.98/29.63 | 46.34/51.78 | 14/30
default | 211/11 | 338.64/29.14 | 689.16/81.00 | 30/30
three | 215/15 | 408.85/39.36 | 666.67/54.53 | 30/30
delayed | 7/7 | 16.12/17.22 | 25.48/39.45 | 9/30
partial | 17/11 | 27.68/21.64 | 37.72/24.87 | 30/30
wide | 2011/11 | 3508.15/47.83 | 4357.97/82.44 | 30/30

The single-slot and all-delayed controls matter. A new CTE can cost more than a simple lookup when there is little to promote. The benefit depends on eligible items and round-trip cost. No claims about statistical significance or other databases.

## Method

- Each timed call starts from a freshly loaded and analyzed 1,000-item fixture in an isolated schema. Each case uses the same fixed application timestamp. Pre-existing rows and reset time are outside the timer.
- Single uses a window of 1. Default, three, delayed and partial use 100. Wide uses 1,000. The running cap is 3 except for single (1). The caller requests one lease except for three (3). Delayed sets every deadline one second in the future. Partial starts with 97 queued rows. All other timed inputs start pending.
- Load the base repository class from the pinned Git object into the head interpreter. The repository module is the only production file changed. Both versions share model classes, dependencies, database and connection pool.
- For each case, collect SQLAlchemy cursor statement counts separately (pair -5), warm up with four pairs, then run 30 alternating AB/BA pairs. Measure wall time with perf_counter_ns through return after commit. Keep every timed sample. Driver protocol messages and transaction control are outside the statement counts.
- After each sample, verify leased positions, every status, attempts and the SHA-256 of the returned records plus all persisted parent and item columns against the first sample of the case. These checks run outside the timer. The stress case is a separate head-only capacity and statement check with 32,768 eligible items, beyond the asyncpg bind limit for a flat ID list. No timing comparison for that case.
- The deterministic mixed fixture checks exact deadlines, a cancellation request, a lease exclusion, zero limit, a full running cap, and rollback after an injected exception between promotion and leasing. It compares both versions. The checked-in tests also hold an item lock on another PostgreSQL connection and block a low-position dependency.

## Reproduce

Use a fresh clone of the fork and a **disposable** local PostgreSQL database. The scripts create, reset and drop their own UUID-named schemas. Set TEST_POSTGRES_URI to the connection URI of that test database. Keep assertions enabled. Run only the reviewed revisions, since the benchmark loads Python from the pinned Git object.

~~~sh
git clone https://github.com/teavamc/deer-flow.git deer-promotion-check
cd deer-promotion-check
git switch --detach 1a20e31898116158b0cae0ebb722872980d676d8
proof=$(mktemp -d)
git archive origin/evidence/batch-promotion:promotion-proof | tar -x -C "$proof"
cd backend
uv sync --locked --extra postgres
export PYTHONPATH=.:tests
: "${TEST_POSTGRES_URI:?Set a disposable PostgreSQL test URI}"
export TEST_POSTGRES_URI
.venv/bin/python -m pytest -q tests/test_batch_dependencies.py -k promotion
.venv/bin/python "$proof/boundaries.py"
.venv/bin/python "$proof/measure.py" "$proof/replay.csv"
.venv/bin/python "$proof/summarize.py" "$proof/replay.csv"
~~~

To verify the recorded numbers without a database, run `python3 summarize.py samples.csv` in this directory. To reproduce the failing assertion, apply only the test diff to the base checkout and run the same focused command. The baseline returned 211 statements for window 100 and 13 for window 1. The locked-item control passed on the base.

## Regression scope

Run from backend with the test URI set. The following command yielded 349 passed, one SQLite parameter skipped because it needs PostgreSQL row locks.

~~~sh
.venv/bin/python -m pytest -q tests/test_batch_dependencies.py tests/test_subagent_batch_repository.py tests/test_paused_batch_lease_recovery.py tests/test_batch_lease_lifecycle.py tests/test_cancelled_batch_retry.py tests/test_batch_continuation.py tests/test_subagent_batch_service.py tests/test_subagent_batch_shutdown_timeout.py tests/test_batch_acceptance.py tests/test_batch_result_reader.py -ra --tb=short
~~~

Separately, a local merge of the head with #9470 at d7e15fee4 (tree 63e9d1faf824a9923d8da45a03839fb49559ac83) passed the first four suites above, 138 cases. That combined tree was not benchmarked. The full backend suite was not run.

The batch subset of the blocking I/O suite passed 15 tests (`python -m pytest -q tests/blocking_io -k batch`). The mixed fixture in `boundaries.py` passed on both versions. Earlier development experiments are excluded from the timing table. In particular, a plain limited IN subquery exceeded the requested window in the dependency and locked-row tests. The locking CTE passed both. SQLite retains its existing per-row reads, guarded writes and refreshes.
