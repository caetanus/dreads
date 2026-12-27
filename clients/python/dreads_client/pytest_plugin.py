"""Fixtures of pytest: one server for the whole run, empty at the start of each test that asks for it."""

import pytest


@pytest.fixture(scope="session")
def _dreads_session():
    from .testing import Server

    with Server() as s:
        yield s


@pytest.fixture
def dreads_server(_dreads_session):
    """A dreads_client.testing.Server, empty."""
    _dreads_session.flush()
    return _dreads_session


@pytest.fixture
def dreads(dreads_server):
    """A client of it."""
    with dreads_server.client() as c:
        yield c
