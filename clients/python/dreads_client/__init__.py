"""The ``redis`` package, for dreads and for Redis alike.

    import dreads_client as redis

is all there is to change. Everything of ``redis`` is here under its own name, submodules too
(``dreads_client.exceptions``, ``from dreads_client.asyncio import Redis``). ``Redis`` sends a command
about one key straight to the shard that owns it, where the server is a dreads that says where its
shards listen (``--shards N --shard-port-base PORT``). Anywhere else it is redis-py as it is.
"""

import importlib
import importlib.abc
import importlib.util
import sys

import redis as _redis

from ._smart import Redis

StrictRedis = Redis
from_url = Redis.from_url

_OWN = {"asyncio", "testing", "pytest_plugin", "_smart", "_topology"}


class _Alias(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """``dreads_client.x`` is the very module ``redis.x``, not a second copy with other classes."""

    def find_spec(self, name, path=None, target=None):
        package, _, rest = name.partition(".")
        if package != __name__ or rest.partition(".")[0] in _OWN or not rest:
            return None
        if importlib.util.find_spec("redis." + rest) is None:
            return None
        return importlib.util.spec_from_loader(name, self)

    def create_module(self, spec):
        real = importlib.import_module("redis" + spec.name[len(__name__):])
        self._kept = (real, real.__spec__, real.__loader__)
        return real

    def exec_module(self, module):
        # (the import system has just written our spec over the one of the module)
        real, spec, loader = self._kept
        real.__spec__, real.__loader__ = spec, loader


sys.meta_path.insert(0, _Alias())


def __getattr__(name):
    if name.startswith("__") and name != "__version__":
        raise AttributeError(name)
    if name in ("asyncio", "testing"):
        return importlib.import_module("." + name, __name__)
    return getattr(_redis, name)


def __dir__():
    return sorted(set(globals()) | set(dir(_redis)))


__all__ = sorted(set(_redis.__all__) | {"Redis", "StrictRedis", "from_url"})
