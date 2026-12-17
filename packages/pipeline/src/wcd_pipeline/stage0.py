"""Stage 0 (RevisionChest) on the Python side.

RevisionChest writes the bundles and, with ``--postgres``, the entity tables
itself. When it ran with ``--parquet`` instead, ``wcd stage0-load`` loads that
metadata file into Postgres — ``domains``, ``revision_bundles``, ``revisions``,
``page_metadata`` and the article ``web_resources`` rows, the same contract as
RevisionChest's own Postgres sink — and, either way, ``wcd stage0-load``
writes the re-partitioned ``revisions`` Parquet dataset
(``revisions/domain=…/page_bucket=…``) that Stages 7d and 8 read so they never
scan ``pg.revisions`` from DuckDB.

The metadata file has no domain column (RevisionChest's ``.mwrev`` header has
none either), so ``--domain`` is required.

Revisions are loaded by ``--jobs`` connections in parallel, each committing
one ``rev_id`` range at a time, so an interrupted load can simply be re-run
(``ON CONFLICT DO NOTHING``). Postgres' ``wal_buffers`` matters at this rate:
the 16 MB default left the connections waiting on WAL (runbook).

Usage:
    wcd stage0-load --domain en.wikipedia.org --metadata bundles/metadata.parquet --parquet-dir data/parquet
    wcd stage0-load --domain en.wikipedia.org --metadata bundles/metadata.parquet --no-postgres   # Parquet only
    wcd stage0-load --domain en.wikipedia.org --metadata bundles/sync/ …                           # a directory of files
    wcd stage0-load --domain en.wikipedia.org --metadata bundles/sync/new.parquet --append …       # a refresh's new file
"""
from __future__ import annotations

import argparse
import glob
import io
import json
import os
import re
import shutil
import time
from pathlib import Path

import duckdb
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import NullPool

from wcd_schema import parquet as layout
from wcd_schema.postgres import STAGE_TABLES, Domain, LogEvent, RevisionBundle

from .config import database_url, load_dotenv  # noqa: F401

BATCH = 100_000
NULL = "\\N"   # COPY text-format NULL

# DuckDB memory limit for every connection this module opens (--memory-limit /
# STAGE0_MEMORY_LIMIT). None leaves DuckDB's default: 80 % of the RAM it can
# see, which next to Postgres' shared_buffers on the same host is too much.
MEMORY_LIMIT: str | None = os.environ.get("STAGE0_MEMORY_LIMIT") or None
_SIZE = re.compile(r"^\s*\d+(\.\d+)?\s*(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)\s*$", re.IGNORECASE)


def check_memory_limit(value: str | None) -> str | None:
    """``value`` if it is a size DuckDB accepts (``24GB``, ``512MiB``), else ValueError."""
    if value is not None and not _SIZE.match(value):
        raise ValueError(f"not a memory size: {value!r} (e.g. 24GB)")
    return value


def _duckdb(temp_dir: str | None = None) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with ``MEMORY_LIMIT`` applied and, if given, its
    spill directory set."""
    con = duckdb.connect()
    if check_memory_limit(MEMORY_LIMIT):
        con.execute(f"SET memory_limit = '{MEMORY_LIMIT.strip()}'")
    if temp_dir:
        con.execute(f"SET temp_directory = '{temp_dir}'")
    return con


def log(msg: str) -> None:
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} [stage0] {msg}", flush=True)


def metadata_glob(path: str) -> str:
    """A file, or every ``*.parquet`` in a directory."""
    return os.path.join(path, "*.parquet") if os.path.isdir(path) else path


def metadata_source(path: str) -> str:
    """``read_parquet`` over the metadata, matching columns by name: files
    written before RevisionChest recorded log events lack the ``rcid`` and
    ``log_*`` columns, which read as NULL."""
    return f"read_parquet('{metadata_glob(path)}', union_by_name=true)"


def metadata_counts(path: str) -> dict:
    con = _duckdb()
    rows = con.execute(f"SELECT type, count(*) FROM {metadata_source(path)} GROUP BY type").fetchall()
    return {t: n for t, n in rows}


# ---------------------------------------------------------------------------
# Postgres
# ---------------------------------------------------------------------------

def ensure_domain(session: Session, domain: str) -> int:
    Domain.upsert(session, value=domain)
    session.commit()
    return session.execute(select(Domain.id).where(Domain.value == domain)).scalar_one()


def load_bundles(session: Session, path: str) -> dict[str, int]:
    con = _duckdb()
    paths = [r[0] for r in con.execute(
        f"SELECT DISTINCT file_path FROM {metadata_source(path)} WHERE type = 'revision' AND file_path IS NOT NULL ORDER BY 1"
    ).fetchall()]
    RevisionBundle.bulk_upsert(session, [{"file_path": p} for p in paths])
    session.commit()
    rows = session.execute(select(RevisionBundle.file_path, RevisionBundle.id).where(RevisionBundle.file_path.in_(paths))).all()
    return {p: i for p, i in rows}


def _copy_text(v) -> str:
    """A value in COPY text format: NULL as ``\\N``; backslash, tab, newline
    and carriage return escaped (page titles may contain backslashes)."""
    if v is None:
        return NULL
    return (str(v).replace("\\", "\\\\").replace("\t", "\\t")
            .replace("\n", "\\n").replace("\r", "\\r"))


def load_pages(session: Session, path: str, domain: str, domain_id: int) -> int:
    """``page_metadata`` and the article ``web_resources`` rows: each batch is
    ``COPY``'d into a temp table and upserted with two set-based
    ``INSERT … SELECT … ON CONFLICT`` statements (``url_hash`` is ``md5(url)``,
    as ``WebResource.compute_url_hash``). A page reported more than once in a
    batch (overlapping ``sync`` files) is written once.

    In a refresh most pages are already there, unchanged: an update that would
    change nothing is skipped (it would still write a new row version, and
    usually new entries in every index). ``web_resources`` rows go in
    ``url_hash`` order, so its 14 GB unique index (enwiki) is walked forwards
    rather than at random."""
    con = _duckdb()
    cur = con.execute(
        f"SELECT page_id, ns, title FROM {metadata_source(path)} WHERE type = 'page' ORDER BY page_id"
    )
    url_prefix = f"https://{domain}/w/index.php?curid="
    n = 0
    while True:
        chunk = cur.fetchmany(BATCH)
        if not chunk:
            break
        buf = io.StringIO()
        for pid, ns, title in chunk:
            buf.write(f"{_copy_text(pid)}\t{_copy_text(ns)}\t{_copy_text(title)}\n")
        buf.seek(0)
        raw = session.connection().connection  # the DBAPI (psycopg2) connection
        with raw.cursor() as c:
            c.execute("""CREATE TEMP TABLE IF NOT EXISTS temp_pages (
                             page_id INTEGER, page_namespace INTEGER, page_title TEXT) ON COMMIT DROP""")
            c.copy_expert("COPY temp_pages (page_id, page_namespace, page_title) FROM STDIN", buf)
            c.execute(
                """INSERT INTO page_metadata (domain_id, page_id, page_title, page_namespace)
                   SELECT DISTINCT ON (page_id) %s, page_id, page_title, page_namespace
                   FROM temp_pages WHERE page_id IS NOT NULL ORDER BY page_id
                   ON CONFLICT (domain_id, page_id)
                   DO UPDATE SET page_title = EXCLUDED.page_title, page_namespace = EXCLUDED.page_namespace
                   WHERE (page_metadata.page_title, page_metadata.page_namespace)
                         IS DISTINCT FROM (EXCLUDED.page_title, EXCLUDED.page_namespace)""",
                (domain_id,),
            )
            # Columns left out (instance_of_document, …) keep their values, as
            # coalesce(NULL, existing) does in WebResource.bulk_upsert.
            c.execute(
                """INSERT INTO web_resources (url, url_hash, domain_id, numeric_page_id, numeric_namespace_id)
                   SELECT url, md5(url), %s, page_id, page_namespace
                   FROM (SELECT DISTINCT ON (page_id) %s || page_id AS url, page_id, page_namespace
                         FROM temp_pages WHERE page_id IS NOT NULL ORDER BY page_id) p
                   ORDER BY md5(url)
                   ON CONFLICT (url_hash) DO UPDATE SET
                       url = EXCLUDED.url,
                       domain_id = coalesce(EXCLUDED.domain_id, web_resources.domain_id),
                       numeric_page_id = coalesce(EXCLUDED.numeric_page_id, web_resources.numeric_page_id),
                       numeric_namespace_id = coalesce(EXCLUDED.numeric_namespace_id, web_resources.numeric_namespace_id)
                   WHERE (web_resources.url, web_resources.domain_id, web_resources.numeric_page_id,
                          web_resources.numeric_namespace_id)
                         IS DISTINCT FROM (EXCLUDED.url,
                                           coalesce(EXCLUDED.domain_id, web_resources.domain_id),
                                           coalesce(EXCLUDED.numeric_page_id, web_resources.numeric_page_id),
                                           coalesce(EXCLUDED.numeric_namespace_id, web_resources.numeric_namespace_id))""",
                (domain_id, url_prefix),
            )
        session.commit()
        n += len(chunk)
    return n


REVISION_GROUP = 1_000_000   # rows per work unit (a row group of the sorted intermediate file)


def _sorted_revisions(path: str, bundle_ids: dict[str, int], work_dir: str) -> str:
    """One DuckDB pass: the revision rows with their bundle id resolved, sorted
    by ``rev_id``, written to a Parquet file in ``work_dir`` whose row groups
    are the load's work units (their ``rev_id`` ranges are disjoint)."""
    out = os.path.join(work_dir, "revisions-by-rev_id.parquet")
    con = _duckdb(temp_dir=os.path.join(work_dir, 'duckdb-tmp'))
    con.execute("CREATE TEMP TABLE bundle_ids (file_path VARCHAR, id INTEGER)")
    con.executemany("INSERT INTO bundle_ids VALUES (?, ?)", list(bundle_ids.items()))
    con.execute(
        # BIGINT throughout: files whose IDs are int64 and uint64, read together by name,
        # would widen to a 128-bit integer, which has no row-group statistics to range on.
        f"""COPY (SELECT m.rev_id::BIGINT AS rev_id, m.page_id::BIGINT AS page_id,
                         m.parent_rev_id::BIGINT AS parent_rev_id, m.timestamp, b.id AS bundle_id,
                         m.offset_begin::BIGINT AS offset_begin, m.length::BIGINT AS length
                  FROM {metadata_source(path)} m LEFT JOIN bundle_ids b USING (file_path)
                  WHERE m.type = 'revision' ORDER BY m.rev_id)
            TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {REVISION_GROUP})"""
    )
    return out


def _revision_ranges(sorted_file: str) -> list[tuple[int, int | None]]:
    """Half-open ``rev_id`` ranges, one per row group of the sorted file."""
    con = _duckdb()
    mins = [r[0] for r in con.execute(
        f"""SELECT stats_min_value::BIGINT FROM parquet_metadata('{sorted_file}')
            WHERE path_in_schema = 'rev_id' ORDER BY row_group_id"""
    ).fetchall()]
    return [(lo, mins[i + 1] if i + 1 < len(mins) else None) for i, lo in enumerate(mins)]


def _load_revision_range(engine, sorted_file: str, domain_id: int, lo: int, hi: int | None) -> int:
    """``COPY`` one ``rev_id`` range into a temp table, ``INSERT … ON CONFLICT DO
    NOTHING`` into ``revisions``, commit. Safe to repeat.

    Rows go in page order: two of the table's three indexes lead with
    ``(domain_id, page_id)`` (26 GB each on enwiki), and a refresh's revisions,
    in ``rev_id`` order, would land on them at random. The ``rev_id`` key of a
    unit is a narrow range, so its index pages stay cached in either order."""
    import pyarrow.csv as pacsv

    where = f"rev_id >= {lo}" + (f" AND rev_id < {hi}" if hi is not None else "")
    result = _duckdb().execute(
        f"""SELECT rev_id, page_id, parent_rev_id, timestamp, bundle_id, offset_begin, length
            FROM read_parquet('{sorted_file}') WHERE {where}"""
    )
    # to_arrow_table() replaces fetch_arrow_table() in newer DuckDB; the dependency allows >= 1.0.
    table = (getattr(result, "to_arrow_table", None) or result.fetch_arrow_table)()
    if table.num_rows == 0:
        return 0
    buf = io.BytesIO()
    pacsv.write_csv(table, buf, pacsv.WriteOptions(include_header=False))
    buf.seek(0)
    raw = engine.raw_connection()
    try:
        with raw.cursor() as c:
            c.execute(
                """CREATE TEMP TABLE temp_revisions (
                       revision_id BIGINT, page_id INTEGER, parent_revision_id BIGINT, revision_timestamp TEXT,
                       found_in_bundle INTEGER, offset_begin BIGINT, length BIGINT) ON COMMIT DROP"""
            )
            c.copy_expert(
                "COPY temp_revisions (revision_id, page_id, parent_revision_id, revision_timestamp, "
                "found_in_bundle, offset_begin, length) FROM STDIN (FORMAT csv)",
                buf,
            )
            c.execute(
                """INSERT INTO revisions (revision_id, domain_id, page_id, parent_revision_id, revision_timestamp,
                                          found_in_bundle, offset_begin, length)
                   SELECT revision_id, %s, page_id, parent_revision_id, revision_timestamp::timestamp,
                          found_in_bundle, offset_begin, length
                   FROM temp_revisions
                   ORDER BY page_id, revision_id
                   ON CONFLICT (revision_id) DO NOTHING""",
                (domain_id,),
            )
        raw.commit()
    finally:
        raw.close()
    return table.num_rows


def _work_base(work_dir: str | None) -> str:
    """``--work-dir``, else ``STAGING_DIR``, else the current directory (created)."""
    base = work_dir or os.environ.get("STAGING_DIR") or os.getcwd()
    os.makedirs(base, exist_ok=True)
    return base


def _rebuild_primary_key(session: Session) -> None:
    """``REINDEX`` the ``revisions`` primary key after a load into an empty table.

    Parallel units insert into many key ranges at once, so B-tree pages split
    in the middle and stay half full: on enwiki the index came out at 31 GB
    against 19 GB rebuilt (6 minutes, a parallel sorted build). Only after a
    load into an empty table; an incremental load (``sync`` batches) leaves the
    index alone. ``REINDEX`` blocks writes to ``revisions`` while it runs."""
    from sqlalchemy import text

    t = time.time()
    index = session.execute(text(
        "SELECT indexrelid::regclass::text FROM pg_index WHERE indrelid = 'revisions'::regclass AND indisprimary"
    )).scalar_one()
    session.execute(text(f"REINDEX INDEX {index}"))
    session.commit()
    log(f"rebuilt {index} in {time.time() - t:.0f} s")


def load_revisions(session: Session, path: str, domain_id: int, bundle_ids: dict[str, int],
                   jobs: int = 8, work_dir: str | None = None) -> int:
    """All revision rows, ``jobs`` connections at a time.

    The metadata is sorted by ``rev_id`` once (``_sorted_revisions``), and each
    row group of that file is one unit: ``COPY`` into a temp table, ``INSERT …
    ON CONFLICT DO NOTHING``, commit. Units have disjoint ``rev_id`` ranges, so
    the primary-key B-tree stays append-like, and a unit that is repeated
    (a re-run after a failure) changes nothing. A single backend was the
    bottleneck: one insert at a time, each with its primary-key entry and two
    foreign-key checks.
    """
    from concurrent.futures import ThreadPoolExecutor
    import tempfile

    from sqlalchemy import text

    session.commit()  # domains / bundles are visible to the other connections
    engine = session.get_bind()
    was_empty = not session.execute(text("SELECT EXISTS (SELECT 1 FROM revisions)")).scalar_one()
    tmp = tempfile.mkdtemp(prefix="stage0-revisions-", dir=_work_base(work_dir))
    try:
        t = time.time()
        sorted_file = _sorted_revisions(path, bundle_ids, tmp)
        ranges = _revision_ranges(sorted_file)
        log(f"revisions sorted by rev_id in {time.time() - t:.0f} s: {len(ranges)} unit(s), {jobs} job(s)")
        n = 0
        with ThreadPoolExecutor(max_workers=jobs) as pool:
            for i, k in enumerate(pool.map(lambda r: _load_revision_range(engine, sorted_file, domain_id, *r), ranges), 1):
                n += k
                if i % 50 == 0 or i == len(ranges):
                    log(f"revisions: {i}/{len(ranges)} units, {n} rows")
        if was_empty and n:
            _rebuild_primary_key(session)
        return n
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def load_log_events(session: Session, path: str, domain_id: int) -> int:
    """``log_events`` from the metadata's ``log`` rows, which ``sync`` writes;
    an event already loaded (same ``rcid``) is left as it is."""
    if not metadata_counts(path).get("log"):
        return 0
    con = _duckdb()
    rows = con.execute(
        f"""SELECT rcid, log_id, log_type, log_action, page_id, ns, title, timestamp, log_params
            FROM {metadata_source(path)} WHERE type = 'log' ORDER BY rcid"""
    ).fetchall()
    keys = ("rcid", "log_id", "log_type", "log_action", "page_id", "page_namespace",
            "page_title", "log_timestamp", "log_params")
    values = []
    for r in rows:
        v = dict(zip(keys, r))
        v["domain_id"] = domain_id
        v["log_params"] = json.loads(v["log_params"]) if v["log_params"] else None
        values.append(v)
    for i in range(0, len(values), BATCH):
        stmt = pg_insert(LogEvent).values(values[i:i + BATCH]).on_conflict_do_nothing(
            index_elements=["domain_id", "rcid"])
        session.execute(stmt)
    session.commit()
    return len(values)


def missing_tables(session: Session) -> list[str]:
    """The Stage-0 tables the database lacks: one created by an older ``init-db`` misses
    tables added since (``log_events``), which would otherwise fail the load at its end."""
    have = set(inspect(session.get_bind()).get_table_names())
    return sorted(set(STAGE_TABLES[0]) - have)


def load_to_postgres(session: Session, path: str, domain: str, jobs: int = 8, work_dir: str | None = None) -> dict:
    missing = missing_tables(session)
    if missing:
        raise RuntimeError(f"table(s) {', '.join(missing)} missing: run `wcd init-db --table {' '.join(missing)}` "
                           "first (it creates only what is missing)")
    domain_id = ensure_domain(session, domain)
    bundles = load_bundles(session, path)
    log(f"{len(bundles)} bundle(s)")
    n_pages = load_pages(session, path, domain, domain_id)
    log(f"{n_pages} page_metadata rows")
    n_revs = load_revisions(session, path, domain_id, bundles, jobs=jobs, work_dir=work_dir)
    log(f"{n_revs} revisions")
    n_logs = load_log_events(session, path, domain_id)
    log(f"{n_logs} log events")
    return {"domain_id": domain_id, "bundles": len(bundles), "pages": n_pages, "revisions": n_revs,
            "log_events": n_logs}


# ---------------------------------------------------------------------------
# Parquet
# ---------------------------------------------------------------------------

def write_revisions_parquet(path: str, domain: str, parquet_base: str, work_dir: str | None = None) -> int:
    """``revisions/domain=<domain>/page_bucket=<n>/`` from the metadata under
    ``path`` (a file or a directory of files — point it at *all* the domain's
    metadata: the domain's partitions are replaced, and a revision reported
    by several files, as overlapping ``sync`` batches do, is written once).
    DuckDB spills into a temporary directory under ``work_dir`` (as for the
    revision load), removed afterwards."""
    import tempfile

    spill = tempfile.mkdtemp(prefix="stage0-parquet-", dir=_work_base(work_dir))
    try:
        return _write_revisions_parquet(path, domain, parquet_base, _duckdb(temp_dir=spill))
    finally:
        shutil.rmtree(spill, ignore_errors=True)


def _write_revisions_parquet(path: str, domain: str, parquet_base: str, con: duckdb.DuckDBPyConnection) -> int:
    # Rows arrive in page_id order, so every chunk touches every bucket. With
    # DuckDB's default of 100 open partition files it kept closing and
    # reopening them: 685,899 files (~19 KB each) for enwiki's 512 buckets,
    # which every per-bucket reader then pays for. Keep one file per bucket.
    try:
        con.execute(f"SET partitioned_write_max_open_files = {layout.PAGE_BUCKETS + 64}")
    except duckdb.Error:
        pass  # DuckDB without the setting (< 1.1)
    target = layout.dataset_dir(parquet_base, "revisions")
    target.mkdir(parents=True, exist_ok=True)
    domain_dir = layout.partition_dir(parquet_base, "revisions", domain)
    if domain_dir.exists():
        shutil.rmtree(domain_dir)
    dom = domain.replace("'", "''")
    src = metadata_source(path)
    # The window that keeps one row per rev_id is the expensive part (enwiki:
    # 17 min of 1-2 cores and ~78 GB of spill, against 5 min without it), and
    # only overlapping files (``sync`` batches) produce duplicates: count them
    # exactly first (13 s on enwiki) and drop the window when there are none.
    duplicates = con.execute(
        f"SELECT count(*) - count(DISTINCT rev_id) FROM {src} WHERE type = 'revision'"
    ).fetchone()[0]
    dedup = ("QUALIFY row_number() OVER (PARTITION BY rev_id ORDER BY timestamp, file_path) = 1"
             if duplicates else "")
    log(f"revisions Parquet: {duplicates} duplicate revision row(s)" + (", deduplicating" if duplicates else ""))
    con.execute(
        f"""COPY (
                SELECT '{dom}' AS domain,
                       CAST(page_id % {layout.PAGE_BUCKETS} AS INTEGER) AS page_bucket,
                       CAST(rev_id AS BIGINT) AS revision_id,
                       CAST(page_id AS INTEGER) AS page_id,
                       CAST(parent_rev_id AS BIGINT) AS parent_revision_id,
                       CAST(strptime(timestamp, '%Y-%m-%dT%H:%M:%SZ') AS TIMESTAMP) AS revision_timestamp
                FROM {src}
                WHERE type = 'revision'
                {dedup}
                ORDER BY page_id, rev_id
            ) TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (domain, page_bucket), OVERWRITE_OR_IGNORE)"""
    )
    return con.execute(
        f"SELECT count(*) FROM read_parquet('{layout.partition_glob(parquet_base, 'revisions', domain)}', hive_partitioning=true)"
    ).fetchone()[0]


# ---------------------------------------------------------------------------
# Gate (docs/design/proposed_data_integrity.md §4, "after Stage 0")
# ---------------------------------------------------------------------------

def gate(session: Session | None, domain: str, parquet_base: str | None) -> list[str]:
    """The Stage-0 gate (``wcd_pipeline.gates.stage0``); returns failures."""
    from .gates import stage0
    return stage0(session, domain, parquet_base)


def append_revisions_parquet(path: str, domain: str, parquet_base: str, work_dir: str | None = None,
                             jobs: int = 8) -> int:
    """Add the revisions of new metadata (a refresh's ``sync`` batch: a file, or a directory
    of files) to the domain's ``revisions`` dataset instead of rebuilding it from all
    metadata. Returns the rows added: revisions the dataset already has are left out, so the
    result is what a rebuild from old and new metadata gives.

    The batch is read once and split by bucket. Each bucket it touches is rewritten as one
    ``data_0.parquet`` holding the bucket's revisions and the new ones, each revision once;
    so is any bucket of more than one file (the ``meta-<file>.parquet`` files that earlier
    versions added per metadata file, one bucket file each, compact on the next run). A
    bucket is written beside the old one and moved over it, then its other files go, so a
    crash at any point leaves at worst duplicate rows that a re-run removes.

    (Each metadata file used to be added on its own, after reading the whole dataset to
    leave out revisions it had: with a week of five-minute ``sync`` files, that read grew
    with every file added, and took the enwiki refresh of 2026-12-12 100 hours.)"""
    import tempfile
    from concurrent.futures import ThreadPoolExecutor

    spill = tempfile.mkdtemp(prefix="stage0-append-", dir=_work_base(work_dir))
    try:
        con = _duckdb(temp_dir=os.path.join(spill, "duckdb-tmp"))
        try:
            con.execute(f"SET partitioned_write_max_open_files = {layout.PAGE_BUCKETS + 64}")
        except duckdb.Error:
            pass  # DuckDB without the setting (< 1.1)
        new = os.path.join(spill, "new")
        con.execute(
            f"""COPY (
                    SELECT CAST(m.page_id % {layout.PAGE_BUCKETS} AS INTEGER) AS page_bucket,
                           CAST(m.rev_id AS BIGINT) AS revision_id,
                           CAST(m.page_id AS INTEGER) AS page_id,
                           CAST(m.parent_rev_id AS BIGINT) AS parent_revision_id,
                           CAST(strptime(m.timestamp, '%Y-%m-%dT%H:%M:%SZ') AS TIMESTAMP) AS revision_timestamp
                    FROM {metadata_source(path)} m
                    WHERE m.type = 'revision'
                    QUALIFY row_number() OVER (PARTITION BY m.rev_id ORDER BY m.timestamp) = 1
                ) TO '{new}' (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (page_bucket))"""
        )
        new_files = {int(d.name.split("=", 1)[1]): sorted(str(f) for f in d.glob("*.parquet"))
                     for d in Path(new).glob("page_bucket=*")}
        domain_dir = layout.partition_dir(parquet_base, "revisions", domain)
        buckets = set(new_files)
        if domain_dir.exists():
            buckets |= {int(d.name.split("=", 1)[1]) for d in domain_dir.glob("page_bucket=*")
                        if len(list(d.glob(layout.FILE_GLOB))) > 1}

        def one(bucket: int) -> int:
            return _merge_bucket(con.cursor(), layout.partition_dir(parquet_base, "revisions", domain, bucket),
                                 new_files.get(bucket, []))

        with ThreadPoolExecutor(max(1, jobs)) as pool:
            added = list(pool.map(one, sorted(buckets)))
        log(f"revisions Parquet: {sum(added)} row(s) added from {len(glob.glob(metadata_glob(path)))} metadata "
            f"file(s); {len(buckets)} bucket(s) rewritten ({len(new_files)} with new revisions)")
        return sum(added)
    finally:
        shutil.rmtree(spill, ignore_errors=True)


def _merge_bucket(con: duckdb.DuckDBPyConnection, bucket_dir: Path, new_files: list[str]) -> int:
    """Rewrite one bucket as ``data_0.parquet``: its files and ``new_files``, each revision
    once (the bucket's own row first). Returns the new revisions it gained."""
    old = sorted(str(f) for f in bucket_dir.glob(layout.FILE_GLOB))
    cols = "revision_id, page_id, parent_revision_id, revision_timestamp"
    def src(files: list[str]) -> str:
        return "read_parquet([" + ", ".join(f"'{f}'" for f in files) + "], hive_partitioning = false)"
    parts = [f"SELECT 0 AS side, {cols} FROM {src(old)}"] if old else []
    if new_files:
        parts.append(f"SELECT 1 AS side, {cols} FROM {src(new_files)}")
    added = 0
    if new_files:
        added = con.execute(
            f"SELECT count(*) FROM {src(new_files)} n"
            + (f" ANTI JOIN {src(old)} o ON o.revision_id = n.revision_id" if old else "")
        ).fetchone()[0]
    bucket_dir.mkdir(parents=True, exist_ok=True)
    tmp = bucket_dir / ".data_0.tmp"      # outside FILE_GLOB, so no reader sees it
    con.execute(
        f"""COPY (
                SELECT {cols} FROM ({" UNION ALL ".join(parts)})
                QUALIFY row_number() OVER (PARTITION BY revision_id ORDER BY side, revision_timestamp) = 1
                ORDER BY page_id, revision_id
            ) TO '{tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)"""
    )
    final = bucket_dir / "data_0.parquet"
    os.replace(tmp, final)
    for f in old:
        if Path(f) != final:
            os.unlink(f)
    return added


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def make_session() -> Session:
    engine = create_engine(database_url(), poolclass=NullPool, hide_parameters=True)
    return sessionmaker(bind=engine)()


def main(argv=None) -> int:
    global MEMORY_LIMIT
    ap = argparse.ArgumentParser(description="Load RevisionChest --parquet metadata into Postgres and write the revisions Parquet dataset")
    ap.add_argument("--domain", required=True, help="site domain the metadata belongs to (e.g. en.wikipedia.org)")
    ap.add_argument("--metadata", required=True, help="RevisionChest metadata .parquet file, or a directory of them")
    ap.add_argument("--parquet-dir", default=os.environ.get("PARQUET_DIR"), help="Parquet base directory for the revisions dataset (default: PARQUET_DIR)")
    ap.add_argument("--no-postgres", action="store_true", help="only write the revisions Parquet dataset")
    ap.add_argument("--append", action="store_true",
                    help="--metadata is new metadata only (a refresh's sync batch): add its revisions to the "
                         "revisions dataset (each bucket it touches is rewritten as one file), instead of rebuilding "
                         "the domain's dataset from all metadata (the Postgres load is an upsert either way)")
    ap.add_argument("--no-gate", action="store_true", help="skip the Stage-0 checks afterwards")
    ap.add_argument("--jobs", type=int, default=8,
                    help="Postgres connections loading revisions in parallel, and with --append the "
                         "revisions Parquet buckets rewritten in parallel (default 8)")
    ap.add_argument("--work-dir", default=None,
                    help="directory for the rev_id-sorted intermediate file and DuckDB spill "
                         "(default: STAGING_DIR, else the current directory; ~19 bytes per revision for the "
                         "file plus DuckDB's sort spill, ~60 GB for enwiki)")
    ap.add_argument("--memory-limit", default=MEMORY_LIMIT,
                    help="DuckDB memory limit for each of the loader's DuckDB connections, e.g. 24GB "
                         "(default: STAGE0_MEMORY_LIMIT, else DuckDB's 80%% of RAM). Leave room for Postgres.")
    args = ap.parse_args(argv)
    try:
        check_memory_limit(args.memory_limit)
    except ValueError as e:
        ap.error(str(e))
    MEMORY_LIMIT = args.memory_limit

    counts = metadata_counts(args.metadata)
    log(f"metadata: {counts.get('page', 0)} page rows, {counts.get('revision', 0)} revision rows, "
        f"{counts.get('log', 0)} log rows")
    session = None
    if not args.no_postgres:
        session = make_session()
        try:
            load_to_postgres(session, args.metadata, args.domain, jobs=args.jobs, work_dir=args.work_dir)
        except Exception:
            session.rollback()
            raise
    if args.parquet_dir:
        if args.append:
            n = append_revisions_parquet(args.metadata, args.domain, args.parquet_dir, work_dir=args.work_dir,
                                         jobs=args.jobs)
        else:
            n = write_revisions_parquet(args.metadata, args.domain, args.parquet_dir, work_dir=args.work_dir)
        log(f"revisions Parquet: {n} rows {'added ' if args.append else ''}under {layout.partition_dir(args.parquet_dir, 'revisions', args.domain)}")
    elif args.no_postgres:
        ap.error("--no-postgres without --parquet-dir does nothing")

    if not args.no_gate:
        failures = gate(session, args.domain, args.parquet_dir)
        if failures:
            for f in failures:
                log(f"GATE FAIL: {f}")
            return 1
        log("Stage 0 gate: pass")
    if session is not None:
        session.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
