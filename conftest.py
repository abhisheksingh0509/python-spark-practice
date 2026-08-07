"""Pytest fixtures shared by the whole repo.

The SparkSession is session-scoped on purpose: it costs 3-10 s to start, and a per-test
session turns a 2-second suite into a 4-minute one. This is exactly how you should structure
tests for a real Spark codebase.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark():
    from src.spark_utils import get_spark

    session = get_spark("pytest", shuffle_partitions=2)
    yield session
    session.stop()
