from __future__ import annotations

import os

import pytest

from chaos import harness


def pytest_collection_modifyitems(items):
    """CHAOS_SHARD=1/4 runs every fourth test. Give each shard its own CHAOS_SLOT."""
    index, _, total = os.environ.get("CHAOS_SHARD", "0/1").partition("/")
    items[:] = items[int(index) :: int(total)]


@pytest.fixture(scope="session")
def database():
    harness.postgres("start")
    yield
    harness.postgres("stop")


@pytest.fixture
def cluster(database, tmp_path):
    made = []

    def make(**kwargs):
        made.append(harness.Cluster(tmp_path, **kwargs))
        return made[-1]

    yield make
    for c in made:
        c.close()


@pytest.fixture(scope="module")
def shared(database, tmp_path_factory):
    """One cluster for a whole module, to avoid paying start-up for every case."""
    c = harness.Cluster(tmp_path_factory.mktemp("cluster"))
    yield c
    c.close()
