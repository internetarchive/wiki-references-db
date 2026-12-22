"""Tombstones: what a wiki has deleted or hidden since it was collected.

RevisionChest never rewrites a bundle. ``sync`` records the wiki's log events
(``log_events``, loaded by ``stage0-load``), and this step derives from them the
tombstone tables (``wcd_schema.postgres``):

* ``page_tombstones``: a page deleted and not restored since;
* ``revision_tombstones``: a revision whose text is hidden;
* ``citation_instance_tombstones``: a citation instance that, on a page that is
  not deleted, is present only in hidden revisions;
* ``contributor_tombstones``: a revision whose contributor is hidden. Bundles keep
  the contributor's user id; nothing may serve or share it for these revisions.
  Nothing serves user ids today, so no query filters on it yet.

``wcd tombstones --domain D`` replays every log event of the domain and replaces
the domain's rows in every tombstone table, in one transaction: it owns them, and a
re-run gives the same rows. It runs at the end of a refresh, after ``stage0-load``
(the new log events) and ``extract`` (``citation_history`` of the new revisions).

What the events mean (``replay``):

* ``delete/delete`` and ``suppress/delete`` delete a page. Recent changes give a
  deleted page no id (it is gone by then), so the event's namespace and title are
  matched to ``page_metadata``, among the pages with a revision at or before the event.
* ``delete/restore`` lifts a page's tombstone. A restoration can bring back only
  some revisions and the event does not say which: the page is treated as restored.
* ``delete/revision`` and ``suppress/revision`` name revision ids and their new
  visibility: text hidden sets the tombstone, text shown lifts it. Hidden revisions
  stay hidden through a deletion and restoration of their page, as on the wiki.
  The same events set or lift a revision's contributor tombstone from the user's
  visibility, independently of the text's (``replay_contributors``).
* Everything else (moves, merges, protections, log-entry visibility, redirects
  deleted to make way for a move) changes no tombstone.

A suppression the wiki does not publish in recent changes is not in ``log_events``
and is not applied; neither is a deletion that happened in a gap ``sync`` recorded.
"""
from __future__ import annotations

import argparse
import os
import time
from collections import defaultdict

from sqlalchemy import create_engine, text

from wcd_schema import parquet as layout
from wcd_schema.duckdb import bind_bucket_views
from wcd_schema.ids import page_bucket
from wcd_schema.postgres import TOMBSTONE_TABLES

from .config import database_url, duckdb_connect, load_dotenv  # noqa: F401

#: log types whose events change what is visible
LOG_TYPES = ("delete", "suppress")
BATCH = 10_000


def log(msg: str) -> None:
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} [tombstones] {msg}", flush=True)


def _hides_text(params) -> bool | None:
    """Whether a revision-visibility event leaves the text hidden; ``None`` when the
    event is not about revisions (``type: logging`` hides log entries)."""
    if not isinstance(params, dict) or params.get("type", "revision") != "revision":
        return None
    new = params.get("new")
    if isinstance(new, dict):
        if "content" in new:
            return bool(new["content"])
        if "bitmask" in new:
            try:
                return bool(int(new["bitmask"]) & 1)
            except (TypeError, ValueError):
                return True
    return True   # no readable visibility: hidden, the safe reading


def _hides_user(params) -> bool | None:
    """Whether a revision-visibility event leaves the contributor hidden; ``None`` when
    the event is not about revisions. ``new.user``, else bit 4 of ``new.bitmask``
    (MediaWiki's DELETED_USER), else hidden, the safe reading."""
    if not isinstance(params, dict) or params.get("type", "revision") != "revision":
        return None
    new = params.get("new")
    if isinstance(new, dict):
        if "user" in new:
            return bool(new["user"])
        if "bitmask" in new:
            try:
                return bool(int(new["bitmask"]) & 4)
            except (TypeError, ValueError):
                return True
    return True


def _revision_ids(params) -> list[int]:
    out = []
    for v in (params.get("ids") or []) if isinstance(params, dict) else []:
        try:
            out.append(int(v))
        except (TypeError, ValueError):
            continue
    return out


def replay(events, pages_titled) -> tuple[dict[int, tuple], dict[int, tuple]]:
    """Replay one domain's log events, oldest first.

    ``events``: mappings with ``rcid``, ``log_type``, ``log_action``, ``page_id``,
    ``page_namespace``, ``page_title``, ``log_timestamp``, ``log_params``.
    ``pages_titled(namespace, title, when)``: the ids of the tracked pages with that
    title and a revision at or before ``when``.

    Returns ``({page_id: (since, rcid)}, {revision_id: (since, rcid, page_id)})``."""
    pages: dict[int, tuple] = {}
    revisions: dict[int, tuple] = {}
    for e in sorted(events, key=lambda e: (e["log_timestamp"], e["rcid"])):
        if e["log_type"] not in LOG_TYPES:
            continue
        action, when, rcid = e["log_action"], e["log_timestamp"], e["rcid"]
        if action == "delete":
            ids = [e["page_id"]] if e["page_id"] else pages_titled(e["page_namespace"], e["page_title"], when)
            for pid in ids:
                pages.setdefault(int(pid), (when, rcid))
        elif action == "restore":
            if e["page_id"]:
                ids = [e["page_id"]]
            else:   # by title, among the pages this replay holds deleted
                ids = [p for p in pages_titled(e["page_namespace"], e["page_title"], when) if p in pages]
            for pid in ids:
                pages.pop(int(pid), None)
        elif action == "revision":
            hides = _hides_text(e["log_params"])
            if hides is None:
                continue
            for rid in _revision_ids(e["log_params"]):
                if hides:
                    revisions.setdefault(rid, (when, rcid, e["page_id"]))
                else:
                    revisions.pop(rid, None)
    return pages, revisions


def replay_contributors(events) -> dict[int, tuple]:
    """The revisions whose contributor is hidden after one domain's log events, oldest
    first: ``{revision_id: (since, rcid, page_id)}``. A page's deletion does not change
    them; nor does its restoration (the wiki keeps a revision's visibility through both)."""
    hidden: dict[int, tuple] = {}
    for e in sorted(events, key=lambda e: (e["log_timestamp"], e["rcid"])):
        if e["log_type"] not in LOG_TYPES or e["log_action"] != "revision":
            continue
        hides = _hides_user(e["log_params"])
        if hides is None:
            continue
        for rid in _revision_ids(e["log_params"]):
            if hides:
                hidden.setdefault(rid, (e["log_timestamp"], e["rcid"], e["page_id"]))
            else:
                hidden.pop(rid, None)
    return hidden


def _pages_titled(con, domain_id: int):
    """``pages_titled`` over ``page_metadata`` and ``revisions``, remembering answers."""
    cache: dict[tuple, list[tuple]] = {}

    def lookup(namespace, title, when) -> list[int]:
        if title is None:
            return []
        key = (namespace, title)
        if key not in cache:
            cache[key] = con.execute(text(
                "SELECT m.page_id, (SELECT min(r.revision_timestamp) FROM revisions r "
                "                   WHERE r.domain_id = m.domain_id AND r.page_id = m.page_id) "
                "FROM page_metadata m WHERE m.domain_id = :d AND m.page_title = :t "
                "AND m.page_namespace IS NOT DISTINCT FROM :n"), {"d": domain_id, "t": title, "n": namespace}).all()
        return [pid for pid, first in cache[key] if first is not None and first <= when]

    return lookup


def hidden_instances(parquet_dir: str | None, domain: str, hidden_by_page: dict[int, set[int]]) -> dict[int, int]:
    """``{citation_instance_id: page_id}`` for the instances that, on the given pages,
    are in ``citation_history`` only at hidden revisions. A page has its whole history
    in one bucket partition, read once per bucket."""
    out: dict[int, int] = {}
    if not parquet_dir or not hidden_by_page or not layout.partition_dir(parquet_dir, "citation_history", domain).is_dir():
        return out
    by_bucket: dict[int, list[int]] = defaultdict(list)
    for pid in hidden_by_page:
        by_bucket[page_bucket(pid)].append(pid)
    con = duckdb_connect()
    try:
        for bucket, pids in sorted(by_bucket.items()):
            if not layout.partition_dir(parquet_dir, "citation_history", domain, bucket).is_dir():
                continue
            bind_bucket_views(con, parquet_dir, domain, bucket, ("citation_history",))
            hidden = sorted({r for p in pids for r in hidden_by_page[p]})
            for cid, pid in con.execute(
                    "SELECT citation_instance_id, any_value(page_id) FROM citation_history "
                    "WHERE page_id IN (SELECT unnest(?::BIGINT[])) GROUP BY 1 "
                    "HAVING bool_and(revision_id IN (SELECT unnest(?::BIGINT[])))", [pids, hidden]).fetchall():
                out[int(cid)] = int(pid)
    finally:
        con.close()
    return out


def derive(engine, domain: str, parquet_dir: str | None) -> dict:
    """Recompute the domain's tombstones from its log events and replace them."""
    with engine.begin() as con:
        domain_id = con.execute(text("SELECT id FROM domains WHERE value = :v"), {"v": domain}).scalar()
        if domain_id is None:
            raise SystemExit(f"unknown domain {domain!r}")
        events = con.execute(text(
            "SELECT rcid, log_type, log_action, page_id, page_namespace, page_title, log_timestamp, log_params "
            "FROM log_events WHERE domain_id = :d AND log_type = ANY(:t)"),
            {"d": domain_id, "t": list(LOG_TYPES)}).mappings().all()
        pages, revisions = replay(events, _pages_titled(con, domain_id))
        contributors = replay_contributors(events)

        # the page of each hidden revision, from the revisions the database tracks (the
        # event's page id is the fallback: a merge or import can move a revision)
        tracked = {}
        ids = sorted(set(revisions) | set(contributors))
        for i in range(0, len(ids), BATCH):
            tracked.update(con.execute(text(
                "SELECT revision_id, page_id FROM revisions WHERE domain_id = :d AND revision_id = ANY(:ids)"),
                {"d": domain_id, "ids": ids[i:i + BATCH]}).all())
        revision_rows = [{"d": domain_id, "r": rid, "p": tracked.get(rid, pid), "s": since, "c": rcid}
                         for rid, (since, rcid, pid) in sorted(revisions.items())]

        hidden_by_page: dict[int, set[int]] = defaultdict(set)
        for row in revision_rows:
            if row["p"] is not None and row["r"] in tracked and row["p"] not in pages:
                hidden_by_page[row["p"]].add(row["r"])
        instances = hidden_instances(parquet_dir, domain, hidden_by_page)

        for table in TOMBSTONE_TABLES:
            con.execute(text(f"DELETE FROM {table} WHERE domain_id = :d"), {"d": domain_id})
        page_rows = [{"d": domain_id, "p": pid, "s": since, "c": rcid} for pid, (since, rcid) in sorted(pages.items())]
        instance_rows = [{"i": cid, "d": domain_id, "p": pid} for cid, pid in sorted(instances.items())]
        contributor_rows = [{"d": domain_id, "r": rid, "p": tracked.get(rid, pid), "s": since, "c": rcid}
                            for rid, (since, rcid, pid) in sorted(contributors.items())]
        for sql, rows in (
                ("INSERT INTO page_tombstones (domain_id, page_id, since, rcid) VALUES (:d, :p, :s, :c)", page_rows),
                ("INSERT INTO revision_tombstones (domain_id, revision_id, page_id, since, rcid) VALUES (:d, :r, :p, :s, :c)",
                 revision_rows),
                ("INSERT INTO citation_instance_tombstones (citation_instance_id, domain_id, page_id) VALUES (:i, :d, :p)",
                 instance_rows),
                ("INSERT INTO contributor_tombstones (domain_id, revision_id, page_id, since, rcid) VALUES (:d, :r, :p, :s, :c)",
                 contributor_rows)):
            for i in range(0, len(rows), BATCH):
                con.execute(text(sql), rows[i:i + BATCH])
    return {"events": len(events), "pages": len(page_rows), "revisions": len(revision_rows),
                        "revisions_tracked": sum(1 for r in revision_rows if r["r"] in tracked), "citation_instances": len(instance_rows),
            "contributors": len(contributor_rows)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Derive a domain's tombstones (deleted pages, hidden revisions, citation "
                                             "instances only in hidden revisions, hidden contributors) from log_events")
    ap.add_argument("--domain", required=True)
    ap.add_argument("--parquet-dir", default=os.environ.get("PARQUET_DIR"),
                    help="Parquet tier base directory (default: PARQUET_DIR); citation_history is read from it")
    args = ap.parse_args(argv)
    if not args.parquet_dir:
        ap.error("--parquet-dir (or PARQUET_DIR) is required")
    t0 = time.time()
    engine = create_engine(database_url(), pool_pre_ping=True, hide_parameters=True)
    try:
        n = derive(engine, args.domain, args.parquet_dir)
    finally:
        engine.dispose()
    log(f"{args.domain}: {n['events']} delete/suppress events -> {n['pages']} deleted page(s), {n['revisions']} hidden "
        f"revision(s) ({n['revisions_tracked']} tracked), {n['citation_instances']} citation instance(s) only in hidden "
        f"revisions, {n['contributors']} revision(s) with a hidden contributor, in {time.time() - t0:.1f}s")
    return 0
