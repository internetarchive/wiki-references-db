"""Stage 1: extract references from one ``.mwrev.zst`` bundle.

Two kinds of output:

* **staging tables** (``wcd_schema.staging``) under ``--staging-dir``: the
  per-page / per-text rows that Stage 3 deduplicates and loads into Postgres
  (citation_instances with their deterministic ids, normalized_citations with
  ``citation_type``, cited web_resources, templates);
* **Parquet-tier datasets** (``wcd_schema.parquet``) under ``--parquet-dir``,
  written in their final partitioned layout and never loaded anywhere:
  ``citation_history`` (instance × revision), ``named_ref_uses`` (one row per
  self-closing ``<ref name="X" />``) and ``revision_signals`` (seven flags per
  revision).

``--domain`` is required: the bundle format carries no domain, and the
instance id, the partition path and every staged row depend on it. A re-run
of a bundle replaces the files it wrote before.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import signal
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, List
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd
from citation_normalizer import get_sha1, normalize_wikitext
from refs_extractor.article import extract_all
from wcd_schema.ids import instance_id
from wcd_schema.staging import MAX_ROWS_PER_FILE, ROW_GROUP_SIZE, SCHEMAS
from wcd_semantic.signals import extract_flags

from . import tier
from .config import load_dotenv, set_spill_directory  # noqa: F401  (load_dotenv: loads .env on import)


def log(msg: str) -> None:
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} [extract] {msg}", flush=True)


class RevisionTimeout(Exception):
    """A revision's wikitext took longer to parse than ``--revision-timeout``."""


@contextmanager
def _time_limit(seconds: float):
    """Raise RevisionTimeout in the block after ``seconds`` (0: no limit). A SIGALRM timer:
    it interrupts Python code, which is where the extractor spends its time, but not a C
    call in progress (a regex mid-match), and works on the main thread only; elsewhere the
    block runs unlimited."""
    if not seconds or threading.current_thread() is not threading.main_thread() or not hasattr(signal, "setitimer"):
        yield
        return

    def _expired(signum, frame):
        raise RevisionTimeout(f"parsing took over {seconds:g} s")

    previous = signal.signal(signal.SIGALRM, _expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


# ---------------------------------------------------------------------------
# Staging writer
# ---------------------------------------------------------------------------

class ParquetStagingWriter:
    """Writes staging rows as Parquet files (ZSTD) into a staging directory;
    one file series per (source_stem, table)."""

    def __init__(self, staging_dir: str, worker_id: str = '00'):
        self._staging_dir = staging_dir
        self._worker_id = worker_id
        os.makedirs(staging_dir, exist_ok=True)
        self._writers: Dict[Any, _TableWriter] = {}

    def write_rows(self, table_name: str, rows: list, source_stem: str = 'unknown'):
        if not rows:
            return
        key = (source_stem, table_name)
        if key not in self._writers:
            self._writers[key] = _TableWriter(self._staging_dir, source_stem, table_name, SCHEMAS[table_name])
        self._writers[key].write_rows(rows)

    def close(self):
        for w in self._writers.values():
            w.close()
        self._writers.clear()


class _TableWriter:
    def __init__(self, staging_dir: str, source_stem: str, table_name: str, schema: pa.Schema):
        self._staging_dir = staging_dir
        self._source_stem = source_stem
        self._table_name = table_name
        self._schema = schema
        self._names = [f.name for f in schema]
        self._buffer: List[dict] = []
        self._file_index = 0
        self._row_count = 0
        self._writer = None
        self._open_writer()

    def _file_path(self):
        return os.path.join(self._staging_dir, f"{self._source_stem}-{self._table_name}-{self._file_index:04d}.parquet")

    def _open_writer(self):
        self._writer = pq.ParquetWriter(self._file_path(), self._schema, compression='zstd')

    def _flush_buffer(self):
        if not self._buffer:
            return
        table = pa.Table.from_pylist([{n: row.get(n) for n in self._names} for row in self._buffer], schema=self._schema)
        self._writer.write_table(table)
        self._row_count += len(self._buffer)
        self._buffer.clear()
        if self._row_count >= MAX_ROWS_PER_FILE:
            self._writer.close()
            self._file_index += 1
            self._row_count = 0
            self._open_writer()

    def write_rows(self, rows: list):
        for row in rows:
            self._buffer.append(row)
            if len(self._buffer) >= ROW_GROUP_SIZE:
                self._flush_buffer()

    def close(self):
        if self._buffer:
            self._flush_buffer()
        if self._writer:
            self._writer.close()
            self._writer = None


# ---------------------------------------------------------------------------
# Bundle reader
# ---------------------------------------------------------------------------

def get_revisions_from_mwrev_zst(filename):
    """Stream and parse revisions from a .mwrev.zst file.

    Format:
      - Lines starting with '#' contain metadata for a new revision.
      - Lines starting with a single space ' ' belong to the revision text.
    Required metadata keys:
      page_id, rev_id, parent_rev_id (optional/empty), timestamp

    The zstd stream may hold several frames (RevisionChest `sync` appends a
    frame per batch), and RevisionChest writes frames with a 128 MiB window
    and long-distance matching: zstd's default decoder limit, so no window
    setting is needed here, at the cost of up to 128 MiB per open bundle.
    """
    dctx = zstd.ZstdDecompressor()
    with open(filename, 'rb') as fh:
        with dctx.stream_reader(fh, read_across_frames=True) as reader:
            text_stream = io.TextIOWrapper(reader, encoding='utf-8')
            current = None
            text_lines = []
            for raw_line in text_stream:
                if not raw_line:
                    continue
                if raw_line.startswith('#'):
                    if current is not None:
                        current['revision_text'] = "\n".join(text_lines)
                        yield current
                    meta_line = raw_line[1:].strip()
                    meta = {}
                    for p in meta_line.split():
                        if '=' in p:
                            k, v = p.split('=', 1)
                            meta[k.strip()] = v.strip()
                    parent_rev_id = meta.get('parent_rev_id')
                    current = {
                        'page_id': int(meta['page_id']) if meta.get('page_id') else None,
                        'namespace_id': int(meta['ns']) if meta.get('ns') else None,
                        'revision_id': int(meta['rev_id']) if meta.get('rev_id') else None,
                        'parent_revision_id': int(parent_rev_id) if parent_rev_id else None,
                        'revision_timestamp': (meta.get('timestamp') or '').replace('T', ' ').replace('Z', ''),
                        'revision_text': '',
                    }
                    text_lines = []
                elif raw_line.startswith(' '):
                    text_lines.append(raw_line[1:].rstrip('\n'))
            if current is not None:
                current['revision_text'] = "\n".join(text_lines)
                yield current


def _normalize_template_name(raw: str) -> str:
    """Normalize a wiki template name: underscores to spaces, capitalize first letter."""
    if not raw:
        return raw
    norm = raw.replace('_', ' ').strip()
    if len(norm) == 0:
        return norm
    return norm[0].upper() + norm[1:]


def _find_nth(haystack: str, needle: str, n: int) -> int:
    start = -1
    for _ in range(n):
        start = haystack.find(needle, start + 1)
        if start == -1:
            break
    return start


# ---------------------------------------------------------------------------
# Per-batch processing
# ---------------------------------------------------------------------------

class TierOutputs:
    """The three per-revision datasets of one shard."""

    def __init__(self, staging_dir: str, parquet_base: str, domain: str, stem: str):
        self.parquet_base, self.domain, self.stem = parquet_base, domain, stem
        self.history = tier.FlatWriter(staging_dir, "citation_history", stem)
        self.reuses = tier.FlatWriter(staging_dir, "named_ref_uses", stem)
        for ds in ("citation_history", "named_ref_uses", "revision_signals"):
            tier.remove_shard_files(parquet_base, ds, domain, stem)
        self.signals = tier.DomainFileWriter(parquet_base, "revision_signals", domain, stem)

    def finish(self) -> dict:
        """Close the flat files and re-partition them into the tier."""
        for w in (self.history, self.reuses, self.signals):
            w.close()
        con = duckdb.connect()
        set_spill_directory(con)
        counts = {
            "citation_history": tier.repartition(con, self.history.glob, self.parquet_base, "citation_history",
                                                 self.domain, self.stem),
            "named_ref_uses": tier.repartition(con, self.reuses.glob, self.parquet_base, "named_ref_uses",
                                               self.domain, self.stem, order_by="page_id, revision_id, offset_start"),
            "revision_signals": self.signals.rows,
        }
        con.close()
        self.history.remove()
        self.reuses.remove()
        return counts


class PageRefCache:
    """Per-page memo of reference-level work, keyed on the raw reference text.

    Consecutive revisions of a page repeat nearly all of their references
    (99.6% of reference rows in the rehearsal shard were repeats within their
    page), and normalization plus template extraction were ~85% of Stage 1's
    time. Both are pure functions of the reference text, so a repeat reuses the
    first result and the output is unchanged. The cache is cleared whenever the
    page changes, so it holds one page's distinct references and no state
    crosses pages or shards; ``max_entries`` bounds a pathological page.
    """

    def __init__(self, max_entries: int = 200_000, max_staged: int = 2_000_000):
        self.max_entries = max_entries
        self.max_staged = max_staged
        self.page_id = None
        self.normalized: Dict[str, tuple] = {}   # raw -> (normalized, normalized_sha1, raw_sha1)
        self.templates: Dict[str, list] = {}     # raw -> extract_templates_from_text result
        self.staged: set = set()                 # (table, *row values) already staged for this page
        self.skipped = 0                         # staging rows not written because the page already had them

    def start_page(self, page_id) -> None:
        if page_id != self.page_id:
            self.page_id = page_id
            self.normalized.clear()
            self.templates.clear()
            self.staged.clear()
        elif len(self.normalized) + len(self.templates) > self.max_entries:
            self.normalized.clear()
            self.templates.clear()

    def first(self, key: tuple) -> bool:
        """True the first time this page produces the staging row ``key``
        (``(table, *values)``), False for a repeat.

        Staging rows are entity rows that ``wcd dedup`` reduces with DISTINCT /
        GROUP BY … MIN, which ignore how often a row occurs, so writing an
        exact repeat once instead of once per revision cannot change the deduped
        output. Nearly all repeats are within a page (consecutive revisions keep
        their references: 324x on an enwiki sample), so per-page state removes
        almost all of them while holding only one page's distinct rows; the
        strings in a key are the ones the cache already holds. Past
        ``max_staged`` keys the set is cleared and repeats go through to dedup,
        as before."""
        if key in self.staged:
            self.skipped += 1
            return False
        if len(self.staged) >= self.max_staged:
            self.staged.clear()
        self.staged.add(key)
        return True

    def normalize(self, reference_raw: str) -> tuple:
        hit = self.normalized.get(reference_raw)
        if hit is None:
            reference_normalized = normalize_wikitext(reference_raw)
            hit = (reference_normalized, get_sha1(reference_normalized), get_sha1(reference_raw))
            self.normalized[reference_raw] = hit
        return hit


def process_revisions(revisions, staging, outputs: TierOutputs, domain: str, source_stem: str = 'unknown',
                      cache: PageRefCache | None = None, revision_timeout: float = 0, skipped: list | None = None):
    """Derive rows from a batch of revisions: staging rows go to ``staging``,
    per-revision rows to ``outputs``. A staging row that its page already
    produced is not written again (``PageRefCache.first``); everything else is
    left to ``wcd dedup``.
    ``cache`` carries per-page memoized work across batches (a batch can end
    mid-page); without one, each call starts fresh.
    Parsing a revision's wikitext (``extract_flags``, ``extract_all``, and normalizing its
    references) runs under ``revision_timeout``. When it times out or raises and ``skipped`` is a list, the
    revision is appended to it and gets no rows; without a list the error propagates."""
    if cache is None:
        cache = PageRefCache()
    citation_instances, normalized_citations = [], []
    history_rows, reuse_rows, signal_rows = [], [], []
    domains_rows, containers_rows, web_resources_rows = [], [], []
    ncwr_rows, wiki_template_rows, template_data_rows = [], [], []

    containers_rows.append({'label': domain})
    domains_rows.append({'value': domain, 'for_container_label': domain})

    for data in revisions:
        page_id = data["page_id"]
        revision_id = data["revision_id"]
        text = data["revision_text"]
        cache.start_page(page_id)

        try:
            with _time_limit(revision_timeout):
                flags = extract_flags(text)
                extracted = extract_all(text, domain=domain, template_cache=cache.templates)
                # Normalizing a reference is the other step whose time wikitext decides (nested
                # tags are super-linear in the normalizer: 1,000 deep took 32 s). Done here,
                # under the limit, into the memo, so the loop below only writes rows for a
                # revision that finished and finds every reference already normalized.
                for ref in extracted["references"]:
                    raw = ref.get('raw_reference')
                    if raw and raw.strip():
                        cache.normalize(raw)
        except Exception as exc:  # RevisionTimeout included
            if skipped is None:
                raise
            error = f"{type(exc).__name__}: {exc}"[:500]
            skipped.append({"page_id": page_id, "revision_id": revision_id, "bytes": len(text), "error": error})
            log(f"{source_stem}: skipped revision {revision_id} of page {page_id} ({len(text):,} bytes): {error}")
            continue
        signal_rows.append({"revision_id": revision_id, "page_id": page_id, **flags})

        for reuse in extracted["reuses"]:
            reuse_rows.append({
                "page_id": page_id,
                "revision_id": revision_id,
                "ref_name": reuse["ref_name"],
                "offset_start": reuse["offset_start"],
            })

        for ref in extracted["references"]:
            reference_raw = ref.get('raw_reference')
            if not reference_raw or not reference_raw.strip():
                continue
            offset_start = ref.get('offset_start')
            reference_normalized, normalized_sha1, raw_sha1 = cache.normalize(reference_raw)
            inst_id = instance_id(domain, page_id, raw_sha1)

            reference_type = ref.get('reference_type', 0)
            reference_name = ref.get('reference_name')
            citation_type = ref.get("citation_type")
            if cache.first(("ci", inst_id, raw_sha1, normalized_sha1, reference_type, reference_name)):
                citation_instances.append({
                    "citation_instance_id": inst_id,
                    "domain": domain,
                    "page_id": page_id,
                    "raw_sha1": raw_sha1,
                    "normalized_sha1": normalized_sha1,
                    "reference_type": reference_type,
                    "reference_name": reference_name,
                })
            if cache.first(("nc", normalized_sha1, citation_type)):
                normalized_citations.append({
                    "normalized_sha1": normalized_sha1,
                    "reference_normalized": reference_normalized,
                    "appears_on_page_id": page_id,
                    "appears_on_domain": domain,
                    "citation_type": citation_type,
                })
            history_rows.append({
                "citation_instance_id": inst_id,
                "revision_id": revision_id,
                "page_id": page_id,
            })

            for url in ref.get('urls') or []:
                if not url:
                    continue
                try:
                    netloc = urlparse(url).netloc
                except Exception:
                    netloc = None
                if netloc and cache.first(("dom", netloc)):
                    domains_rows.append({'value': netloc, 'for_container_label': None})
                if cache.first(("wr", url, netloc)):
                    web_resources_rows.append({'url': url, 'domain_label': netloc})
                if cache.first(("ncwr", normalized_sha1, url)):
                    ncwr_rows.append({'normalized_sha1': normalized_sha1, 'url': url})

            for idx, tpl in enumerate(ref.get('templates') or [], start=1):
                tpl_name_raw = (tpl or {}).get('template_name') or ''
                if not tpl_name_raw:
                    continue
                tpl_full_text = (tpl or {}).get('full_text') or ''
                normalized_tpl_name = _normalize_template_name(tpl_name_raw)
                if cache.first(("wt", normalized_tpl_name)):
                    wiki_template_rows.append({'domain_label': domain, 'name': normalized_tpl_name})

                tpl_offset = _find_nth(reference_normalized, "{{" + normalized_tpl_name, idx)
                if tpl_offset < 0:
                    tpl_offset = reference_normalized.find(tpl_full_text)
                    if tpl_offset < 0:
                        tpl_offset = offset_start if isinstance(offset_start, int) else 0
                for p in (tpl or {}).get('parameters') or []:
                    key = (p or {}).get('key')
                    if not key:
                        continue
                    if not cache.first(("td", normalized_tpl_name, normalized_sha1, tpl_offset, key, (p or {}).get('value'))):
                        continue
                    template_data_rows.append({
                        'domain_label': domain,
                        'template_name': normalized_tpl_name,
                        'normalized_sha1': normalized_sha1,
                        'offset_start': tpl_offset,
                        'parameter_key': key,
                        'parameter_value': (p or {}).get('value'),
                    })

    staging.write_rows('containers', containers_rows, source_stem=source_stem)
    staging.write_rows('domains', domains_rows, source_stem=source_stem)
    staging.write_rows('web_resources', web_resources_rows, source_stem=source_stem)
    staging.write_rows('citation_instances', citation_instances, source_stem=source_stem)
    staging.write_rows('normalized_citations', normalized_citations, source_stem=source_stem)
    staging.write_rows('ncwr', ncwr_rows, source_stem=source_stem)
    staging.write_rows('wiki_templates', wiki_template_rows, source_stem=source_stem)
    staging.write_rows('template_data', template_data_rows, source_stem=source_stem)
    outputs.history.write(history_rows)
    outputs.reuses.write(reuse_rows)
    outputs.signals.write(signal_rows)

    return {
        'revisions': len(revisions),
        'per_table_rows': {
            'citation_instances': len(citation_instances),
            'normalized_citations': len(normalized_citations),
            'citation_history': len(history_rows),
            'named_ref_uses': len(reuse_rows),
            'web_resources': len(web_resources_rows),
            'ncwr': len(ncwr_rows),
            'wiki_templates': len(wiki_template_rows),
            'template_data': len(template_data_rows),
            'domains': len(domains_rows),
        },
    }


def _release_memory() -> None:
    """Hand freed heap back to the OS after a batch (glibc keeps it otherwise;
    on long-history pages the retained fragments add up to gigabytes)."""
    import gc

    gc.collect()
    try:
        import ctypes

        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (OSError, AttributeError):
        pass


def source_stem_of(path: str) -> str:
    stem = os.path.basename(path)
    return stem[:-len('.mwrev.zst')] if stem.endswith('.mwrev.zst') else stem


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description='Stage 1: extract one .mwrev.zst bundle into staging Parquet and the Parquet tier')
    ap.add_argument('file', help='Single .mwrev.zst file to process')
    ap.add_argument('-o', '--staging-dir', required=True, help='Directory to write staged Parquet files')
    ap.add_argument('--domain', required=True, help='Site domain of the bundle (e.g. en.wikipedia.org)')
    ap.add_argument('--parquet-dir', default=os.environ.get('PARQUET_DIR'),
                    help='Parquet tier base directory for citation_history / named_ref_uses / revision_signals (default: PARQUET_DIR)')
    ap.add_argument('--batch-size', type=int, default=1000, help='Revisions per processing batch (default: 1000)')
    ap.add_argument('--batch-bytes', type=int, default=int(os.environ.get('BATCH_BYTES', 32 * 2**20)),
                    help='Also flush a batch once its revision texts exceed this many bytes (default: BATCH_BYTES or 32 MiB); '
                         'keeps memory flat on pages with very long revisions')
    ap.add_argument('--worker-id', default='00', help='Worker ID for parallel runs (default: 00)')
    ap.add_argument('--revision-timeout', type=float, default=float(os.environ.get('EXTRACT_REVISION_TIMEOUT', 60)),
                    help='Seconds one revision\'s wikitext may take to parse before it is skipped '
                         '(default: EXTRACT_REVISION_TIMEOUT or 60; 0 = no limit)')
    ap.add_argument('--max-skipped', type=int, default=int(os.environ.get('EXTRACT_MAX_SKIPPED', 10)),
                    help='Fail the bundle when more revisions than this are skipped (timed out or raised while '
                         'parsing); the skipped ones are listed in <staging-dir>/<stem>.skipped.jsonl '
                         '(default: EXTRACT_MAX_SKIPPED or 10)')
    args = ap.parse_args(argv)
    if not args.parquet_dir:
        ap.error('--parquet-dir (or PARQUET_DIR) is required')
    return args


def main(argv=None):
    args = parse_args(argv)
    stem = source_stem_of(args.file)
    staging = ParquetStagingWriter(args.staging_dir, worker_id=args.worker_id)
    outputs = TierOutputs(args.staging_dir, args.parquet_dir, args.domain, stem)
    cache = PageRefCache()
    skipped: list[dict] = []
    limits = dict(revision_timeout=args.revision_timeout, skipped=skipped)

    n_rev = 0
    batch, batch_bytes = [], 0
    for revision in get_revisions_from_mwrev_zst(args.file):
        batch.append(revision)
        batch_bytes += len(revision['revision_text'])
        if len(batch) >= args.batch_size or batch_bytes >= args.batch_bytes:
            process_revisions(batch, staging, outputs, domain=args.domain, source_stem=stem, cache=cache, **limits)
            n_rev += len(batch)
            batch, batch_bytes = [], 0
            _release_memory()
    if batch:
        process_revisions(batch, staging, outputs, domain=args.domain, source_stem=stem, cache=cache, **limits)
        n_rev += len(batch)

    staging.close()
    counts = outputs.finish()
    # the bundle's skipped revisions, replaced on every run (a re-run that skips none removes it)
    skipped_path = os.path.join(args.staging_dir, f"{stem}.skipped.jsonl")
    if skipped:
        with open(skipped_path + ".tmp", "w", encoding="utf-8") as fh:
            for row in skipped:
                fh.write(json.dumps(row) + "\n")
        os.replace(skipped_path + ".tmp", skipped_path)
    elif os.path.exists(skipped_path):
        os.remove(skipped_path)
    log(f"{stem}: {n_rev} revisions, {len(skipped)} skipped; tier rows {counts}")
    if len(skipped) > args.max_skipped:
        log(f"{stem}: FAILED: {len(skipped)} revisions skipped, more than --max-skipped {args.max_skipped} "
            f"(listed in {skipped_path}); a systematic parse failure, not one bad revision")
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
