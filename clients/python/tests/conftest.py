import os

import pytest
from common import sharded

from dreads_client import _topology


@pytest.fixture(autouse=True)
def _nothing_known():
    """(a port may have been that of another server a moment ago)"""
    _topology._known.clear()


@pytest.fixture(scope="module")
def port():
    with sharded() as p:
        yield p


@pytest.fixture(params=["dreads", "redis"])
def any_url(request):
    """The same on a dreads with one shard and, where REDIS_URL says one, on a Redis."""
    if request.param == "redis":
        if "REDIS_URL" not in os.environ:
            pytest.skip("no REDIS_URL")
        yield os.environ["REDIS_URL"]
    else:
        yield request.getfixturevalue("dreads_server").url
