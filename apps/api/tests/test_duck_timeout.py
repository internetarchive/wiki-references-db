"""Database.duck's watchdog: DuckDB has no statement_timeout, so a block that runs past
the API's ``statement_timeout`` has its running query interrupted (plan §50). No Postgres:
the engine is created but never connects."""
from __future__ import annotations

import time

import duckdb
import pytest

from wcd_api.db import Database
from wcd_api.settings import Settings

LONG = "SELECT count(*) FROM range(100000000000)"


def _db(tmp_path, timeout):
    return Database(Settings(database_url="postgresql+psycopg2:///unused", parquet_dir=str(tmp_path),
                             statement_timeout=timeout))


def test_a_long_query_is_interrupted(tmp_path):
    start = time.monotonic()
    with pytest.raises(duckdb.InterruptException):
        with _db(tmp_path, 1).duck() as duck:
            duck.execute(LONG).fetchall()
    assert time.monotonic() - start < 5


def test_the_budget_covers_the_whole_block(tmp_path):
    # an interrupt sent while no query runs is dropped; the watchdog keeps sending it
    with pytest.raises(duckdb.InterruptException):
        with _db(tmp_path, 1).duck() as duck:
            assert duck.execute("SELECT 1").fetchone() == (1,)
            time.sleep(1.3)
            duck.execute(LONG).fetchall()


def test_quick_blocks_are_untouched_and_closed(tmp_path):
    db = _db(tmp_path, 1)
    for _ in range(3):
        with db.duck() as duck:
            assert duck.execute("SELECT 42").fetchone() == (42,)
        with pytest.raises(duckdb.ConnectionException):
            duck.execute("SELECT 1")


def test_zero_means_no_limit(tmp_path):
    with _db(tmp_path, 0).duck() as duck:
        time.sleep(0.1)
        assert duck.execute("SELECT count(*) FROM range(1000)").fetchone() == (1000,)
