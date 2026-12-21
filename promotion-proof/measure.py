"""Run from the patched backend directory against a disposable PostgreSQL DB."""

import asyncio
import csv
import hashlib
import inspect
import json
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter_ns

import asyncpg
import sqlalchemy
from sqlalchemy import event, select, text
from sqlalchemy.schema import DropSchema

from deerflow.config.database_config import DatabaseConfig
from deerflow.persistence.engine import close_engine, get_engine, get_session_factory, init_engine_from_config
from deerflow.persistence.subagent_batches import SubagentBatchItemRow as Item
from deerflow.persistence.subagent_batches import SubagentBatchRepository as Patched
from deerflow.persistence.subagent_batches import SubagentBatchRow as Batch

BASE = "1d51adf177baaa120674692837bf8addd292c46c"
HEAD = "1a20e31898116158b0cae0ebb722872980d676d8"
MODULE = "backend/packages/harness/deerflow/persistence/subagent_batches/sql.py"
NOW = datetime(2026, 1, 1, tzinfo=UTC)
PAIRS = 30
CASES = [("single", 1, 1), ("default", 100, 1), ("three", 100, 3), ("delayed", 100, 1), ("partial", 100, 1), ("wide", 1000, 1)]


def reference():
    def source(rev):
        return subprocess.check_output(["git", "show", f"{rev}:{MODULE}"])

    path = Path(inspect.getfile(Patched)).resolve()
    assert path == (Path.cwd().parent / MODULE).resolve() and path.read_bytes() == source(HEAD)
    assert subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() == HEAD
    # Only the repository module changes in production. Load its pinned baseline
    # with the same dependencies, engine and model classes as the patched code.
    namespace = {"__name__": "baseline"}
    exec(compile(source(BASE), MODULE, "exec"), namespace)
    return namespace["SubagentBatchRepository"]


async def seed(sf, schema, case, window, n):
    async with sf.begin() as s:
        assert await s.scalar(text("SELECT current_schema()")) == schema
        await s.execute(text(f'TRUNCATE "{schema}".subagent_batches CASCADE'))
        s.add(
            Batch(
                id="b",
                user_id="u",
                thread_id="t",
                submission_key="key",
                title="Synthetic",
                subagent_type="general-purpose",
                status="queued",
                total_items=n,
                max_live_items=window,
                max_running_items=min(3, window),
                max_attempts=2,
                execution_spec={},
                created_at=NOW,
                updated_at=NOW,
            )
        )
        await s.flush()
        for start in range(0, n, 1000):
            await s.execute(
                Item.__table__.insert(),
                [
                    dict(
                        id=f"i{i}",
                        batch_id="b",
                        item_key=f"item-{i}",
                        position=i,
                        prompt="Read",
                        created_at=NOW,
                        updated_at=NOW,
                        status="queued" if case == "partial" and i < 97 else "pending",
                        not_before=NOW + timedelta(seconds=1) if case == "delayed" else None,
                    )
                    for i in range(start, min(start + 1000, n))
                ],
            )
        await s.execute(text("ANALYZE subagent_batch_items"))
        await s.execute(text("ANALYZE subagent_batches"))


async def main(writer, stream):
    old = reference()
    schema = "promotion_" + uuid.uuid4().hex
    await init_engine_from_config(DatabaseConfig(backend="postgres", postgres_url=os.environ["TEST_POSTGRES_URI"], postgres_schema=schema))
    engine = get_engine()
    sf = get_session_factory()
    repos = [old(sf), Patched(sf)]
    try:
        async with sf() as s:
            print(sys.version.split()[0], sqlalchemy.__version__, asyncpg.__version__, await s.scalar(text("SHOW server_version")))
        for case, window, limit in CASES + [("stress", 32768, 1)]:
            expected = None
            n = max(1000, window)
            for pair in [-5] if case == "stress" else range(-5, PAIRS):
                for j in [1] if case == "stress" else [pair % 2, 1 - pair % 2]:
                    await seed(sf, schema, case, window, n)
                    calls = []

                    def count(conn, cursor, statement, params, ctx, many):
                        calls.append(statement.split()[0])

                    if pair == -5:
                        event.listen(engine.sync_engine, "before_cursor_execute", count)
                    try:
                        start = perf_counter_ns()
                        result = await repos[j].claim_items(now=NOW, lease_owner="worker", lease_seconds=120, limit=limit)
                        elapsed = (perf_counter_ns() - start) / 1e6
                    finally:
                        if pair == -5:
                            event.remove(engine.sync_engine, "before_cursor_execute", count)
                    async with sf() as s:
                        parents = (await s.execute(select(Batch.__table__))).all()
                        rows = (await s.execute(select(Item.__table__).order_by(Item.position))).all()
                    leased = 0 if case == "delayed" else limit
                    live = 0 if case == "delayed" else window
                    assert [x["position"] for x in result] == list(range(leased))
                    assert [r.status for r in rows] == ["leased"] * leased + ["queued"] * (live - leased) + ["pending"] * (n - live)
                    assert all(r.attempt == int(r.position < leased) for r in rows)
                    payload = [result, [dict(r._mapping) for r in parents], [dict(r._mapping) for r in rows]]
                    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()
                    if expected is None:
                        expected = digest
                    assert digest == expected, (case, pair, j)
                    if pair == -5 or pair >= 0:
                        writer.writerow([case, window, limit, pair, ["base", "head"][j], len(calls) if pair == -5 else "", elapsed if pair >= 0 else "", digest])
                        stream.flush()
            print(case, "verified", flush=True)
    finally:
        async with engine.begin() as c:
            await c.execute(DropSchema(schema, cascade=True))
        await close_engine()


if __name__ == "__main__":
    with open(sys.argv[1], "x", newline="") as f:
        output = csv.writer(f)
        output.writerow(["case", "window", "limit", "pair", "version", "statements", "ms", "digest"])
        asyncio.run(main(output, f))
