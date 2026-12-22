"""Database access: a SQLAlchemy engine for Postgres and DuckDB over the
Parquet tier, one bucket partition at a time.

Every Parquet read is pruned to ``domain=…/page_bucket=…`` (``page_bucket =
page_id % 512``) by binding the dataset's view to that partition
(``wcd_schema.duckdb.bind_bucket_views``), so no request globs a whole
dataset. DuckDB connections are cheap in-process objects; one is created per
request that needs Parquet.
"""
from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from typing import Iterator

import duckdb
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine

from wcd_schema import parquet as layout
from wcd_schema.duckdb import bind_bucket_views, not_in
from wcd_schema.ids import page_bucket

from .settings import Settings


class Database:
    def __init__(self, settings: Settings):
        self.settings = settings
        # JIT off: every API query is a short index probe, but the visibility predicates'
        # subplans (queries.visibility) raise plan costs past jit_above_cost, and compiling
        # then took ~0.4 s of a 40 ms query (plan §42). statement_timeout: one request must not
        # hold a worker for minutes (plan §43); main.py answers 503 for a cancelled query.
        self.engine: Engine = create_engine(settings.database_url, pool_size=settings.pool_size,
                                            pool_pre_ping=True, hide_parameters=True,
                                            connect_args={"options": f"-c jit=off -c statement_timeout={int(settings.statement_timeout) * 1000}"})
        self.parquet_dir = settings.parquet_dir

    @contextmanager
    def connect(self) -> Iterator[Connection]:
        with self.engine.connect() as con:
            yield con

    def domain_id(self, con: Connection, domain: str) -> int | None:
        """The id of a wiki's domain, ``None`` when unknown. ``domains`` also holds the host
        of every cited URL (text any wiki editor chooses), so a value that is not a plain
        host name is unknown whether or not it has a row: it never reaches a Parquet path
        or DuckDB SQL (``wcd_schema.parquet.is_partition_domain``)."""
        if not layout.is_partition_domain(domain):
            return None
        return con.execute(text("SELECT id FROM domains WHERE value = :d"), {"d": domain}).scalar()

    def has_pages(self, con: Connection, domain_id: int) -> bool:
        """Whether the database tracks pages of this domain, i.e. it is a wiki that was
        collected and not just the host of a cited URL (``domains`` holds both)."""
        return bool(con.execute(text("SELECT EXISTS (SELECT 1 FROM revisions WHERE domain_id = :d)"),
                                {"d": domain_id}).scalar())

    def domain_value(self, con: Connection, domain_id: int) -> str | None:
        return con.execute(text("SELECT value FROM domains WHERE id = :i"), {"i": domain_id}).scalar()

    # -- Parquet ----------------------------------------------------------

    @contextmanager
    def duck(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """A per-request connection, limited: DuckDB's defaults (80 % of RAM and every
        core, per connection) let a few concurrent requests run the host out of
        memory beside Postgres. A request reads one bucket partition (tens of MB).

        It is also confined: it can read files under the Parquet directory and nothing
        else (no other local file, no network, no extension loading), and the
        configuration is locked, so a query cannot lift any of this.

        And it is timed: DuckDB has no statement_timeout, so a watchdog thread interrupts
        the connection once the block has run ``statement_timeout`` seconds (the budget
        covers every query in the block) and the running query raises
        ``duckdb.InterruptException``, which main.py answers with a 503 like a cancelled
        Postgres query. An interrupt reaches only a running query, so the watchdog repeats
        it until the block ends."""
        con = duckdb.connect()
        done = threading.Event()
        watchdog = None
        try:
            con.execute(f"SET memory_limit = '{self.settings.duckdb_memory_limit}'")
            con.execute(f"SET threads = {int(self.settings.duckdb_threads)}")
            con.execute("SET autoinstall_known_extensions = false")
            con.execute("SET autoload_known_extensions = false")
            con.execute("SET allowed_directories = [?]", [os.path.realpath(self.parquet_dir)])
            con.execute("SET enable_external_access = false")
            con.execute("SET lock_configuration = true")
            timeout = int(self.settings.statement_timeout)
            if timeout > 0:
                def interrupt_when_late() -> None:
                    if done.wait(timeout):
                        return
                    while not done.is_set():
                        con.interrupt()
                        done.wait(0.05)
                watchdog = threading.Thread(target=interrupt_when_late, name="duckdb-timeout", daemon=True)
                watchdog.start()
            yield con
        finally:
            done.set()
            if watchdog is not None:
                watchdog.join()
            con.close()

    #: the column naming a revision, per dataset that has one row per revision or more
    REVISION_COLUMNS = {"revisions": "revision_id", "citation_history": "revision_id", "named_ref_uses": "revision_id",
                        "page_revision_stats": "rev_id"}

    def bind(self, con: duckdb.DuckDBPyConnection, domain: str, page_id: int, names) -> None:
        """Bind ``names`` (Parquet datasets) to the partition holding ``page_id``, without
        what the wiki has hidden on that page since: the rows of its hidden revisions, and
        the citation instances present only in them (``queries.visibility``)."""
        from .queries import visibility

        with self.connect() as pg:
            domain_id = self.domain_id(pg, domain)
            hidden_revs = visibility.hidden_revisions(pg, domain_id, [page_id]) if domain_id is not None else []
            hidden_inst = visibility.hidden_instances(pg, domain_id, page_id) if domain_id is not None else []
        filters = {name: not_in(self.REVISION_COLUMNS[name], hidden_revs) for name in names if name in self.REVISION_COLUMNS}
        if "citation_instances_denorm" in names:
            filters["citation_instances_denorm"] = not_in("citation_instance_id", hidden_inst)
        bind_bucket_views(con, self.parquet_dir, domain, page_bucket(page_id), names, filters)

    def has_dataset(self, name: str, domain: str) -> bool:
        return layout.partition_dir(self.parquet_dir, name, domain).is_dir()

    def dispose(self) -> None:
        self.engine.dispose()
