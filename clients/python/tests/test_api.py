"""Only the import changes."""

import importlib
import inspect
import pkgutil

import pytest
import redis

import dreads_client


def test_every_name_is_there():
    for name in dir(redis):
        if name.startswith("__"):
            continue
        ours = getattr(dreads_client, name)
        if name not in ("Redis", "StrictRedis", "from_url", "asyncio"):
            assert ours is getattr(redis, name), name


def test_star_import():
    a, b = {}, {}
    exec("from redis import *", a)
    exec("from dreads_client import *", b)
    assert set(a) <= set(b)


def test_submodules_are_the_same():
    from dreads_client.exceptions import ConnectionError
    from dreads_client.commands.core import Script

    assert ConnectionError is redis.ConnectionError
    assert Script is importlib.import_module("redis.commands.core").Script
    for m in pkgutil.iter_modules(redis.__path__):
        if m.name == "asyncio":
            continue
        try:
            real = importlib.import_module("redis." + m.name)
        except ImportError:  # (needs a package that is not here)
            continue
        assert importlib.import_module("dreads_client." + m.name) is real
        assert real.__spec__.name == real.__name__ == "redis." + m.name
    with pytest.raises(ImportError):
        importlib.import_module("dreads_client.nothing_like_it")
    with pytest.raises(AttributeError):
        dreads_client.nothing_like_it


def test_asyncio_module():
    import redis.asyncio as real

    import dreads_client.asyncio as ours

    for name in dir(real):
        if not name.startswith("__") and name not in ("Redis", "StrictRedis", "from_url"):
            assert getattr(ours, name) is getattr(real, name), name
    assert issubclass(ours.Redis, real.Redis)


def test_the_class():
    assert issubclass(dreads_client.Redis, redis.Redis)
    assert inspect.signature(dreads_client.Redis) == inspect.signature(redis.Redis)
    assert type(dreads_client.from_url("redis://localhost")) is dreads_client.Redis
    assert type(dreads_client.Redis.from_url("redis://localhost/3")) is dreads_client.Redis
