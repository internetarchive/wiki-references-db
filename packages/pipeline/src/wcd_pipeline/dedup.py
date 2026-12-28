"""Stage 3 (first half): consolidate and deduplicate the staged Parquet tables.

The large tables are deduplicated in key partitions (``_partitioned_copy``):
staged rows are already nearly unique after Stage 1's per-page dedup, so one
GROUP BY over a whole table holds a group per row (~330M for enwiki's
citation_instances), and DuckDB keeps MIN(varchar) state outside its memory
limit; it was OOM-killed at 28 GB with a 20 GB limit. Each key falls in exactly
one partition, so the output is the same as one GROUP BY over everything. Only the staging tables of ``wcd_schema.staging`` pass through here;
the per-revision datasets (citation_history, named_ref_uses,
revision_signals) are written by Stage 1 in their final layout.

**On top of a previous build** (``--previous DIR``, a refresh): the previous
``deduped/`` files join the staged rows as one more input. Every table is a
GROUP BY with MIN, or a DISTINCT, and its deduped file has the staged columns, so
this gives the rows a dedup of every shard ever staged would, without re-reading
the old shards. ``deduped/changes/<table>.parquet`` then holds the rows that are
new or changed against the previous set: what ``wcd load --changes`` loads. For
the large tables it is an EXCEPT per key partition of both sets (equal rows share
a partition), and a table whose deduped file is complete (``.deduped-<table>``)
is not deduplicated again when only its change set failed.
``deduped/changes/retyped_pages.parquet`` lists the pages citing a citation whose
merged ``citation_type`` changed, which the page-set steps re-run too.

The **instance-id collision gate** runs with ``citation_instances``: the
deterministic ``citation_instance_id`` must be unique per distinct
``(domain, page_id, raw_sha1)`` over the whole staging set; a collision
aborts the stage (the data model would then have to move to a wider id).

Usage:
    wcd dedup -d ./staging
    wcd dedup -d ./staging --memory-limit 8GB
    wcd dedup -d ./staging --tables citation_instances normalized_citations
    wcd dedup -d ./staging-refresh --previous ./staging/deduped
"""

import argparse
import math
import os
import shutil
import sys
import time

import duckdb
from .config import load_dotenv, set_spill_directory  # noqa: F401  (load_dotenv: loads .env on import)



# Staged rows per key partition for the large tables (DEDUP_ROWS_PER_PARTITION);
# ~20M groups peaked at ~7 GB with a 4 GB DuckDB limit on enwiki.
ROWS_PER_PARTITION = int(os.environ.get('DEDUP_ROWS_PER_PARTITION', '20000000'))
# The key partition of a row of each large table: every row of a group (and so equal
# rows) falls in the same one. Used by the dedup and by --previous's change set.
PART_EXPR = {
    'citation_instances': 'page_id',
    'normalized_citations': 'hash(normalized_sha1)',
    'ncwr': 'hash(normalized_sha1)',
    'template_data': 'hash(normalized_sha1)',
}
# Where partition files go (main sets it to --temp-dir, else the deduped dir).
PARTITION_BASE = None


def log(msg):
    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    print(f"{ts} [dedup] {msg}", flush=True)


def _glob(staging_dir, table_name):
    """Return a DuckDB glob pattern matching all Parquet files for a table."""
    return os.path.join(staging_dir, f'**/*-{table_name}-*.parquet')


def _out(deduped_dir, table_name):
    """Return the output path for a deduped table."""
    return os.path.join(deduped_dir, f'{table_name}.parquet')


def _done_marker(deduped_dir, table_name):
    return os.path.join(deduped_dir, f'.done-{table_name}')


def _running_marker(deduped_dir, table_name):
    return os.path.join(deduped_dir, f'.running-{table_name}')


def _is_done(deduped_dir, table_name):
    return os.path.exists(_done_marker(deduped_dir, table_name))


def _mark_done(deduped_dir, table_name):
    with open(_done_marker(deduped_dir, table_name), 'w') as f:
        f.write(time.strftime('%Y-%m-%d %H:%M:%S'))


def _deduped_marker(deduped_dir, table_name):
    """Written once a table's deduped file is complete, before ``--previous``'s change set:
    a run that failed in the change set resumes from it (the dedup itself of enwiki's
    template_data takes over an hour)."""
    return os.path.join(deduped_dir, f'.deduped-{table_name}')


def _is_running(deduped_dir, table_name):
    return os.path.exists(_running_marker(deduped_dir, table_name))


def _mark_running(deduped_dir, table_name):
    with open(_running_marker(deduped_dir, table_name), 'w') as f:
        f.write(time.strftime('%Y-%m-%d %H:%M:%S'))


def _clear_running(deduped_dir, table_name):
    marker = _running_marker(deduped_dir, table_name)
    if os.path.exists(marker):
        os.remove(marker)


def _parse_bool(value):
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {'1', 'true', 'yes', 'y', 'on'}:
        return True
    if text in {'0', 'false', 'no', 'n', 'off'}:
        return False
    raise argparse.ArgumentTypeError(
        f"Invalid boolean value '{value}'. Use true/false."
    )


def _split(con, src, part_expr, parts, dest):
    """Write the rows of ``src`` (a DuckDB table expression) into ``parts`` Parquet
    partitions of ``dest`` (``__part=<i>/``) by ``part_expr``, in one pass."""
    try:
        con.execute(f"SET partitioned_write_max_open_files = {parts + 64}")
    except duckdb.Error:
        pass
    con.execute(f"""COPY (SELECT *, CAST(coalesce({part_expr}, 0) % {parts} AS INTEGER) AS __part FROM {src})
                    TO '{dest}' (FORMAT PARQUET, PARTITION_BY (__part), COMPRESSION ZSTD)""")


def _part_src(split, i):
    """Partition ``i`` of a ``_split`` as a table expression, or None if it is empty."""
    d = os.path.join(split, f'__part={i}')
    return f"read_parquet('{d}/*.parquet', hive_partitioning=false)" if os.path.isdir(d) else None


def _stream(con, queries, empty_query, out, row_group_size):
    """Stream the results of ``queries`` into one Parquet file ``out``; if none gives a
    row, ``out`` is ``empty_query``'s (no rows, the right columns)."""
    import pyarrow.parquet as pq
    writer = None
    try:
        for sql in queries:
            result = con.execute(sql)
            # to_arrow_reader() replaces fetch_record_batch() in newer DuckDB; the dependency allows >= 1.0
            reader = (getattr(result, 'to_arrow_reader', None) or result.fetch_record_batch)(row_group_size)
            for batch in reader:
                if batch.num_rows == 0:
                    continue
                if writer is None:
                    writer = pq.ParquetWriter(out, batch.schema, compression='zstd')
                writer.write_batch(batch, row_group_size=row_group_size)
    finally:
        if writer is not None:
            writer.close()
    if writer is None:
        con.execute(f"COPY ({empty_query}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)")


def _partitioned_copy(con, glob, part_expr, query, out, row_group_size, table_name):
    """Write ``query`` (SQL with a ``{src}`` placeholder for the staged rows) to
    ``out``, one key partition at a time when the table is large.

    ``part_expr`` maps a row to an integer by the columns every row of a group
    shares (e.g. ``page_id`` or ``hash(normalized_sha1)``). With more than one
    partition the staged rows are first split into Parquet partitions in one
    pass; ``query`` then runs per partition and the results are streamed into a
    single file, written under a temporary name and renamed when complete.
    """
    n_rows = con.execute(f"SELECT coalesce(sum(num_rows), 0) FROM parquet_file_metadata('{glob}')").fetchone()[0]
    parts = max(1, math.ceil(n_rows / ROWS_PER_PARTITION))
    if parts == 1:
        con.execute(f"""COPY ({query.format(src=f"'{glob}'")}) TO '{out}'
                        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {row_group_size})""")
        return
    base = PARTITION_BASE or os.path.dirname(out)
    split = os.path.join(base, f'.partitions-{table_name}')
    shutil.rmtree(split, ignore_errors=True)
    os.makedirs(split)
    tmp_out = out + '.partial'
    try:
        t = time.time()
        _split(con, f"'{glob}'", part_expr, parts, split)
        log(f"{table_name}: {n_rows} staged rows split into {parts} key partitions in {time.time() - t:.0f}s")
        whole = query.format(src=f"'{glob}'")
        _stream(con, (query.format(src=_part_src(split, i)) for i in range(parts) if _part_src(split, i)),
                f"SELECT * FROM ({whole}) LIMIT 0", tmp_out, row_group_size)
        os.replace(tmp_out, out)
    finally:
        shutil.rmtree(split, ignore_errors=True)
        if os.path.exists(tmp_out):
            os.remove(tmp_out)


def _has_files(con, glob_pattern):
    """Check if any files match the glob pattern."""
    try:
        result = con.execute(f"SELECT COUNT(*) FROM glob('{glob_pattern}')").fetchone()
        return result[0] > 0
    except Exception:
        return False


def dedup_containers(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'containers')
    if not _has_files(con, glob):
        return
    con.execute(f"""
        COPY (
            SELECT DISTINCT label
            FROM '{glob}'
            WHERE label IS NOT NULL
        ) TO '{_out(deduped_dir, "containers")}'
        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
    """)


def dedup_domains(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'domains')
    if not _has_files(con, glob):
        return
    con.execute(f"""
        COPY (
            SELECT value, MIN(for_container_label) AS for_container_label
            FROM '{glob}'
            WHERE value IS NOT NULL
            GROUP BY value
        ) TO '{_out(deduped_dir, "domains")}'
        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
    """)


def dedup_web_resources(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'web_resources')
    if not _has_files(con, glob):
        return
    con.execute(f"""
        COPY (
            SELECT url, MIN(domain_label) AS domain_label
            FROM '{glob}'
            WHERE url IS NOT NULL
            GROUP BY url
        ) TO '{_out(deduped_dir, "web_resources")}'
        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 500000)
    """)


class InstanceIdCollision(RuntimeError):
    """Two distinct (domain, page_id, raw_sha1) keys produced the same instance id."""


def dedup_citation_instances(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'citation_instances')
    if not _has_files(con, glob):
        return
    out = _out(deduped_dir, "citation_instances")
    _partitioned_copy(con, glob, PART_EXPR['citation_instances'], """
            SELECT citation_instance_id, domain, page_id, raw_sha1,
                   MIN(normalized_sha1) AS normalized_sha1,
                   MIN(reference_type) AS reference_type,
                   MIN(reference_name) AS reference_name
            FROM {src}
            WHERE domain IS NOT NULL AND page_id IS NOT NULL AND raw_sha1 IS NOT NULL
            GROUP BY citation_instance_id, domain, page_id, raw_sha1""", out, 500000, "citation_instances")
    n_ids, n_keys = con.execute(f"""
        SELECT count(DISTINCT citation_instance_id), count(*) FROM '{out}'
    """).fetchone()
    if n_ids != n_keys:
        collided = con.execute(f"""
            SELECT citation_instance_id, list((domain, page_id, raw_sha1))
            FROM '{out}' GROUP BY citation_instance_id HAVING count(*) > 1 LIMIT 5
        """).fetchall()
        raise InstanceIdCollision(
            f"citation_instance_id collision gate failed: {n_keys} distinct (domain, page_id, raw_sha1) "
            f"keys but {n_ids} distinct ids; e.g. {collided}")
    log(f"citation_instances: {n_keys} instances, instance-id collision gate passed")


def dedup_normalized_citations(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'normalized_citations')
    if not _has_files(con, glob):
        return
    _partitioned_copy(con, glob, PART_EXPR['normalized_citations'], """
            SELECT normalized_sha1,
                   MIN(reference_normalized) AS reference_normalized,
                   MIN(appears_on_page_id) AS appears_on_page_id,
                   MIN(appears_on_domain) AS appears_on_domain,
                   MIN(citation_type) AS citation_type
            FROM {src}
            WHERE normalized_sha1 IS NOT NULL
            GROUP BY normalized_sha1""", _out(deduped_dir, "normalized_citations"), 500000, "normalized_citations")


def dedup_ncwr(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'ncwr')
    if not _has_files(con, glob):
        return
    _partitioned_copy(con, glob, PART_EXPR['ncwr'], """
            SELECT DISTINCT normalized_sha1, url
            FROM {src}
            WHERE normalized_sha1 IS NOT NULL AND url IS NOT NULL""", _out(deduped_dir, "ncwr"), 500000, "ncwr")


def dedup_wiki_templates(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'wiki_templates')
    if not _has_files(con, glob):
        return
    con.execute(f"""
        COPY (
            SELECT DISTINCT domain_label, name
            FROM '{glob}'
            WHERE domain_label IS NOT NULL AND name IS NOT NULL
        ) TO '{_out(deduped_dir, "wiki_templates")}'
        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
    """)


def dedup_template_data(con, staging_dir, deduped_dir):
    glob = _glob(staging_dir, 'template_data')
    if not _has_files(con, glob):
        return
    _partitioned_copy(con, glob, PART_EXPR['template_data'], """
            SELECT domain_label, template_name, normalized_sha1, offset_start,
                   parameter_key, MIN(parameter_value) AS parameter_value
            FROM {src}
            WHERE domain_label IS NOT NULL AND template_name IS NOT NULL
            GROUP BY domain_label, template_name, normalized_sha1, offset_start, parameter_key""",
                      _out(deduped_dir, "template_data"), 500000, "template_data")


ALL_TABLES = [
    ('containers',          dedup_containers),
    ('domains',             dedup_domains),
    ('web_resources',       dedup_web_resources),
    ('citation_instances',  dedup_citation_instances),
    ('normalized_citations', dedup_normalized_citations),
    ('ncwr',                dedup_ncwr),
    ('wiki_templates',      dedup_wiki_templates),
    ('template_data',       dedup_template_data),
]


PREVIOUS_SUBDIR = 'previous-deduped'


def link_previous(staging_dir, previous_dir, tables):
    """Link each table's previous deduped file into the staging set under a name the
    staging glob matches (``previous-deduped/previous-<table>-0000.parquet``)."""
    import pyarrow.parquet as pq
    from wcd_schema.staging import SCHEMAS
    d = os.path.join(staging_dir, PREVIOUS_SUBDIR)
    os.makedirs(d, exist_ok=True)
    for table in tables:
        src = os.path.abspath(_out(previous_dir, table))
        link = os.path.join(d, f'previous-{table}-0000.parquet')
        if os.path.lexists(link):
            os.remove(link)
        if not os.path.exists(src):
            continue
        names = pq.read_schema(src).names
        if names != SCHEMAS[table].names:   # read by position with the staged files
            raise RuntimeError(f"{src}: columns {names}, staged {table} has {SCHEMAS[table].names}")
        os.symlink(src, link)


def write_changes(con, deduped_dir, previous_dir, table):
    """``deduped/changes/<table>.parquet``: the deduped rows not in the previous set
    (new keys, or keys whose merged values changed)."""
    out = _out(deduped_dir, table)
    if not os.path.exists(out):
        return
    changes = os.path.join(deduped_dir, 'changes')
    os.makedirs(changes, exist_ok=True)
    prev = _out(previous_dir, table)
    target = _out(changes, table)
    tmp = target + '.partial'
    if not os.path.exists(prev):
        con.execute(f"COPY (SELECT * FROM '{out}') TO '{tmp}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 500000)")
    else:
        n_rows = max(con.execute(f"SELECT coalesce(sum(num_rows), 0) FROM parquet_file_metadata('{f}')").fetchone()[0] for f in (out, prev))
        parts = max(1, math.ceil(n_rows / ROWS_PER_PARTITION)) if table in PART_EXPR else 1
        if parts == 1:
            con.execute(f"""COPY (SELECT * FROM '{out}' EXCEPT SELECT * FROM '{prev}') TO '{tmp}'
                            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 500000)""")
        else:
            # one EXCEPT over enwiki's template_data (83 GB a side) ran out of memory at 32 GB;
            # equal rows share a key partition, so the EXCEPT of each partition pair is exact
            split = os.path.join(PARTITION_BASE or deduped_dir, f'.changes-{table}')
            shutil.rmtree(split, ignore_errors=True)
            os.makedirs(split)
            try:
                t = time.time()
                _split(con, f"'{out}'", PART_EXPR[table], parts, os.path.join(split, 'new'))
                _split(con, f"'{prev}'", PART_EXPR[table], parts, os.path.join(split, 'prev'))
                log(f"{table}: deduped and previous rows split into {parts} key partitions in {time.time() - t:.0f}s")
                queries = []
                for i in range(parts):
                    a, b = _part_src(os.path.join(split, 'new'), i), _part_src(os.path.join(split, 'prev'), i)
                    if a:
                        queries.append(f"SELECT * FROM {a}" + (f" EXCEPT SELECT * FROM {b}" if b else ""))
                _stream(con, queries, f"SELECT * FROM '{out}' LIMIT 0", tmp, 500000)
            finally:
                shutil.rmtree(split, ignore_errors=True)
    os.replace(tmp, target)
    n = con.execute(f"SELECT count(*) FROM '{target}'").fetchone()[0]
    log(f"{table}: {n} rows new or changed against {previous_dir}")


RETYPED_PAGES = 'retyped_pages'


def write_retyped_pages(con, deduped_dir, previous_dir):
    """``deduped/changes/retyped_pages.parquet``: the pages citing a citation whose merged
    ``citation_type`` the refresh changed. Their denorm rows (type and parts) change
    though no new revision touched them, so the page-set steps re-run them along with
    the touched pages. Needs both tables deduped; returns the page count, or None."""
    changed = _out(os.path.join(deduped_dir, 'changes'), 'normalized_citations')
    prev = _out(previous_dir, 'normalized_citations')
    instances = _out(deduped_dir, 'citation_instances')
    if not all(os.path.exists(f) for f in (changed, prev, instances)):
        return None
    target = _out(os.path.join(deduped_dir, 'changes'), RETYPED_PAGES)
    con.execute(f"""COPY (
        SELECT DISTINCT page_id FROM '{instances}'
        WHERE normalized_sha1 IN (
            SELECT c.normalized_sha1 FROM '{changed}' c JOIN '{prev}' p USING (normalized_sha1)
            WHERE c.citation_type IS DISTINCT FROM p.citation_type)
        ORDER BY page_id
    ) TO '{target}.partial' (FORMAT PARQUET, COMPRESSION ZSTD)""")
    os.replace(target + '.partial', target)
    n = con.execute(f"SELECT count(*) FROM '{target}'").fetchone()[0]
    log(f"{n} page(s) cite a citation whose citation_type changed: {target}")
    return n


def main(argv=None):
    global ROWS_PER_PARTITION, PARTITION_BASE
    parser = argparse.ArgumentParser(
        description='Deduplicate staged Parquet files using DuckDB')
    parser.add_argument('-d', '--staging-dir',
                        default=os.environ.get('STAGING_DIR', './staging'),
                        help='Staging directory containing raw Parquet files')
    parser.add_argument('--memory-limit',
                        default=os.environ.get('DEDUP_MEMORY_LIMIT', '8GB'),
                        help='DuckDB memory limit (default: DEDUP_MEMORY_LIMIT or 8GB)')
    parser.add_argument('--temp-dir',
                        default=os.environ.get('DEDUP_TEMP_DIR'),
                        help='DuckDB temp/spill directory (default: DEDUP_TEMP_DIR, else one under DUCKDB_TEMP_DIRECTORY, else DuckDB\'s .tmp)')
    parser.add_argument('--threads', type=int,
                        default=int(os.environ['DEDUP_THREADS']) if os.environ.get('DEDUP_THREADS') else None,
                        help='DuckDB execution threads (default: DEDUP_THREADS or DuckDB default)')
    parser.add_argument('--preserve-insertion-order', type=_parse_bool,
                        default=_parse_bool(os.environ.get('DEDUP_PRESERVE_INSERTION_ORDER', 'false')),
                        help='DuckDB preserve_insertion_order setting (default: DEDUP_PRESERVE_INSERTION_ORDER or false)')
    parser.add_argument('--max-temp-dir-size',
                        default=os.environ.get('DEDUP_MAX_TEMP_DIRECTORY_SIZE'),
                        help='DuckDB max_temp_directory_size (default: DEDUP_MAX_TEMP_DIRECTORY_SIZE)')
    parser.add_argument('--rows-per-partition', type=int, default=ROWS_PER_PARTITION,
                        help='Staged rows per key partition for the large tables '
                             '(default: DEDUP_ROWS_PER_PARTITION or 20000000); lower it if a partition runs out of memory')
    parser.add_argument('--previous', metavar='DIR',
                        help="the previous build's deduped directory: its rows are merged with the staged ones, "
                             "and deduped/changes/ gets the rows new or changed against it (a refresh)")
    parser.add_argument('--tables', nargs='+', metavar='TABLE',
                        choices=[t for t, _ in ALL_TABLES],
                        help='Dedup only the specified table(s)')
    args = parser.parse_args(argv)

    staging_dir = args.staging_dir
    if not os.path.isdir(staging_dir):
        print(f"Error: staging directory does not exist: {staging_dir}", file=sys.stderr)
        sys.exit(1)

    deduped_dir = os.path.join(staging_dir, 'deduped')
    os.makedirs(deduped_dir, exist_ok=True)
    ROWS_PER_PARTITION = args.rows_per_partition
    PARTITION_BASE = args.temp_dir or deduped_dir

    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{args.memory_limit}'")
    set_spill_directory(con, args.temp_dir)
    if args.threads is not None:
        con.execute(f"SET threads = {args.threads}")
    con.execute(f"SET preserve_insertion_order = {'true' if args.preserve_insertion_order else 'false'}")
    if args.max_temp_dir_size:
        con.execute(f"SET max_temp_directory_size = '{args.max_temp_dir_size}'")

    log(
        'DuckDB settings: '
        f"memory_limit={args.memory_limit}, "
        f"temp_directory={args.temp_dir or os.environ.get('DUCKDB_TEMP_DIRECTORY') or 'auto'}, "
        f"threads={args.threads if args.threads is not None else 'duckdb-default'}, "
        f"preserve_insertion_order={'true' if args.preserve_insertion_order else 'false'}, "
        f"max_temp_directory_size={args.max_temp_dir_size or 'duckdb-default'}"
    )

    tables_to_run = ALL_TABLES
    if args.tables:
        table_set = set(args.tables)
        tables_to_run = [(n, f) for n, f in ALL_TABLES if n in table_set]

    if args.previous:
        if os.path.abspath(args.previous) == os.path.abspath(deduped_dir):
            parser.error("--previous must be another staging set's deduped directory")
        link_previous(staging_dir, args.previous, [n for n, _ in tables_to_run])

    t0 = time.time()
    for table_name, dedup_fn in tables_to_run:
        if _is_done(deduped_dir, table_name):
            log(f"{table_name}: already done, skipping")
            continue
        if _is_running(deduped_dir, table_name):
            log(f"{table_name}: found stale running marker; resuming")
        log(f"{table_name}: deduplicating...")
        _mark_running(deduped_dir, table_name)
        t1 = time.time()
        try:
            if os.path.exists(_deduped_marker(deduped_dir, table_name)):
                log(f"{table_name}: deduped earlier; writing its changes")
            else:
                dedup_fn(con, staging_dir, deduped_dir)
                if args.previous:
                    with open(_deduped_marker(deduped_dir, table_name), 'w') as f:
                        f.write(time.strftime('%Y-%m-%d %H:%M:%S'))
            if args.previous:
                write_changes(con, deduped_dir, args.previous, table_name)
            elapsed = time.time() - t1
            _mark_done(deduped_dir, table_name)
            log(f"{table_name}: done in {elapsed:.1f}s")
        finally:
            _clear_running(deduped_dir, table_name)

    if args.previous:
        write_retyped_pages(con, deduped_dir, args.previous)

    total = time.time() - t0
    log(f"All done. Total elapsed: {total:.1f}s")
    con.close()


if __name__ == '__main__':
    main()
