"""Replay the same promotion boundary conditions on both repository versions."""

import asyncio
import os
import uuid
from datetime import timedelta

from measure import NOW, Batch, Item, Patched, reference, seed
from sqlalchemy import select, update
from sqlalchemy.schema import DropSchema

from deerflow.config.database_config import DatabaseConfig
from deerflow.persistence.engine import close_engine, get_engine, get_session_factory, init_engine_from_config


class AbortAfterPromotion(Exception):
    pass


async def snapshot(sf):
    async with sf() as session:
        return [(await session.execute(select(table.__table__).order_by(table.id))).all() for table in (Batch, Item)]


async def exercise(sf, schema, repository):
    await seed(sf, schema, "mixed", 5, 10)
    async with sf.begin() as s:
        await s.execute(update(Item).where(Item.position == 0).values(not_before=NOW + timedelta(seconds=1)))
        await s.execute(update(Item).where(Item.position == 1).values(cancel_requested_at=NOW))
        await s.execute(update(Item).where(Item.position == 2).values(not_before=NOW))
    initial = await snapshot(sf)
    kwargs = dict(now=NOW, limit=3, lease_owner="worker", lease_seconds=60, exclude_item_ids=("i2",))
    repo = repository(sf)
    assert await repo.claim_items(**(kwargs | {"limit": 0})) == []
    assert await snapshot(sf) == initial

    class Interrupted(repository):
        calls = 0

        async def _counts(self, session, batch_id):
            counts = await super()._counts(session, batch_id)
            self.calls += 1
            if self.calls == 2:
                assert counts["queued"] == 4
                raise AbortAfterPromotion
            return counts

    try:
        await Interrupted(sf).claim_items(**kwargs)
    except AbortAfterPromotion:
        pass
    else:
        raise AssertionError("did not reach the post-promotion count")
    assert await snapshot(sf) == initial

    claimed = await repo.claim_items(**kwargs)
    assert [r["position"] for r in claimed] == [3, 4, 5]
    parents, items = await snapshot(sf)
    assert [r.status for r in items] == ["pending", "pending", "queued", "leased", "leased", "leased"] + ["pending"] * 4
    assert items[0].not_before == NOW + timedelta(seconds=1)
    assert items[1].cancel_requested_at == NOW and items[2].not_before is None
    assert await repo.claim_items(**kwargs) == []
    return claimed, parents, items, await snapshot(sf)


async def run():
    original = reference()
    schema = "promotion_" + uuid.uuid4().hex
    await init_engine_from_config(DatabaseConfig(backend="postgres", postgres_url=os.environ["TEST_POSTGRES_URI"], postgres_schema=schema))
    try:
        sf = get_session_factory()
        baseline = await exercise(sf, schema, original)
        assert await exercise(sf, schema, Patched) == baseline
        print("Passed zero limit, rollback, cancellation, due boundary, exclusion, running cap, state equality")
    finally:
        async with get_engine().begin() as c:
            await c.execute(DropSchema(schema, cascade=True))
        await close_engine()


if __name__ == "__main__":
    asyncio.run(run())
