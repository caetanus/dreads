"""``redis.asyncio``, with a way straight to the shard of a key. See ``dreads_client``."""

import redis as _redis
import redis.asyncio as _real

from ._route import Router


class Redis(_real.Redis):
    __doc__ = _real.Redis.__doc__

    _router = None

    async def execute_command(self, *args, **options):
        router = self._router
        if router is None:
            router = self._router = Router(self, _real.Redis)
        shard = router.of(self, args)
        if shard is None:
            return await super().execute_command(*args, **options)
        try:
            return await shard.execute_command(*args, **options)
        except _redis.ConnectionError:
            router.topology.lost()
            raise

    async def aclose(self, close_connection_pool=None):
        router = self._router
        if router is not None:
            self._router = None
            for c in router.clients:
                await c.connection_pool.disconnect()
        await super().aclose(close_connection_pool)


StrictRedis = Redis
from_url = Redis.from_url


def __getattr__(name):
    return getattr(_real, name)


def __dir__():
    return sorted(set(globals()) | set(dir(_real)))


__all__ = sorted(set(_real.__all__) | {"Redis", "StrictRedis", "from_url"})
