"""redis.Redis, with a way straight to the shard of a key."""

import redis

from ._route import Router


class Redis(redis.Redis):
    __doc__ = redis.Redis.__doc__

    _router = None

    def execute_command(self, *args, **options):
        router = self._router
        if router is None:
            router = self._router = Router(self, redis.Redis)
        shard = router.of(self, args)
        if shard is None:
            return super().execute_command(*args, **options)
        try:
            return shard.execute_command(*args, **options)
        except redis.ConnectionError:
            router.topology.lost()
            raise

    def close(self):
        router = self._router
        if router is not None:
            self._router = None
            for c in router.clients:
                c.connection_pool.disconnect()
        super().close()
