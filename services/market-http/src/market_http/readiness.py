import asyncio

import questdb
import sqlalchemy as sa
from redis.asyncio import Redis


class DependencyReadiness:
    def __init__(self, valkey: Redis, postgres: sa.Engine, questdb_conf: str, timeout: float):
        self.valkey = valkey
        self.postgres = postgres
        self.questdb_conf = questdb_conf
        self.timeout = timeout
        self._pending: asyncio.Task[bool] | None = None

    def _datastores(self) -> None:
        with self.postgres.connect() as connection:
            connection.execute(sa.text("SELECT 1"))
        with questdb.connect(self.questdb_conf) as db, db.query("SELECT 1") as result:
            result.to_pandas()

    async def _check(self) -> bool:
        try:
            if not await self.valkey.ping():
                return False
            await asyncio.to_thread(self._datastores)
            return True
        except Exception:
            return False

    async def __call__(self) -> bool:
        if self._pending is not None and not self._pending.done():
            return False
        self._pending = asyncio.create_task(self._check())
        try:
            return await asyncio.wait_for(asyncio.shield(self._pending), timeout=self.timeout)
        except TimeoutError:
            return False
