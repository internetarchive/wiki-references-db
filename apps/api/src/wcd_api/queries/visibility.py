"""What the wiki has deleted or hidden since it was collected is not served.

``wcd tombstones`` derives three small tables from the wiki's log events
(``wcd_schema.postgres``): deleted pages, revisions whose text is hidden, and
citation instances present only in hidden revisions. Nothing else is rewritten,
so every query that returns a page, a revision, a citation's text or a source
filters on them here:

* a deleted page is a 404, and is left out of every list of pages;
* a hidden revision is left out of a page's revisions, timeline and histories;
* a citation instance is served when its page is not deleted and it is in at least
  one revision that is not hidden;
* a citation's text is served when at least one of its instances is;
* a source is served on a page when a citation resolving to it there is, and at all
  when it is served on at least one page;
* a contributor's user id is never served today. A route that ever serves one must
  leave out the revisions in ``contributor_tombstones`` (the wiki hid who made them).

The SQL fragments take the alias (or expression) of the row they test. The tombstone
tables are small and keyed for these probes; with none recorded they cost an index miss.
"""
from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.engine import Connection

from . import NotFound


def page_visible(alias: str) -> str:
    """``alias`` has ``domain_id`` and ``page_id``: the page is not deleted."""
    return (f"NOT EXISTS (SELECT 1 FROM page_tombstones v_pt WHERE v_pt.domain_id = {alias}.domain_id "
            f"AND v_pt.page_id = {alias}.page_id)")


def revision_visible(alias: str) -> str:
    """``alias`` has ``domain_id`` and ``revision_id``: the revision's text is not hidden."""
    return (f"NOT EXISTS (SELECT 1 FROM revision_tombstones v_rt WHERE v_rt.domain_id = {alias}.domain_id "
            f"AND v_rt.revision_id = {alias}.revision_id)")


def instance_visible(alias: str) -> str:
    """``alias`` is a ``citation_instances`` row."""
    return (f"({page_visible(alias)} AND NOT EXISTS (SELECT 1 FROM citation_instance_tombstones v_it "
            f"WHERE v_it.citation_instance_id = {alias}.id))")


def citation_visible(normalized_id: str) -> str:
    """``normalized_id`` is an expression for ``normalized_citations.id``: one of its
    instances is served (or it has none, which hides nothing)."""
    return (f"(EXISTS (SELECT 1 FROM citation_instances v_ci WHERE v_ci.normalized_id = {normalized_id} "
            f"AND {instance_visible('v_ci')}) "
            f"OR NOT EXISTS (SELECT 1 FROM citation_instances v_ci0 WHERE v_ci0.normalized_id = {normalized_id}))")


def page_source_visible(alias: str) -> str:
    """``alias`` is a ``page_source_summary`` row: the page is not deleted and, when the
    page has citation instances that are not served, one that is resolves to the source."""
    return (f"({page_visible(alias)} AND ("
            f"NOT EXISTS (SELECT 1 FROM citation_instance_tombstones v_any WHERE v_any.domain_id = {alias}.domain_id "
            f"AND v_any.page_id = {alias}.page_id) "
            f"OR EXISTS (SELECT 1 FROM citation_source_resolution v_r JOIN citation_instances v_rci "
            f"ON v_rci.normalized_id = v_r.normalized_id AND v_rci.domain_id = v_r.domain_id AND v_rci.page_id = v_r.page_id "
            f"WHERE v_r.domain_id = {alias}.domain_id AND v_r.page_id = {alias}.page_id "
            f"AND v_r.global_source_id = {alias}.global_source_id "
            f"AND NOT EXISTS (SELECT 1 FROM citation_instance_tombstones v_rit WHERE v_rit.citation_instance_id = v_rci.id))))")


def source_visible(global_source_id: str) -> str:
    """``global_source_id`` is an expression for a global source id: it is served on at
    least one page (or is on none, which hides nothing)."""
    return (f"(EXISTS (SELECT 1 FROM page_source_summary v_p WHERE v_p.global_source_id = {global_source_id} "
            f"AND {page_source_visible('v_p')}) "
            f"OR NOT EXISTS (SELECT 1 FROM page_source_summary v_p0 WHERE v_p0.global_source_id = {global_source_id}))")


def page_deleted(con: Connection, domain_id: int, page_id: int) -> bool:
    return bool(con.execute(text("SELECT EXISTS (SELECT 1 FROM page_tombstones WHERE domain_id = :d AND page_id = :p)"),
                            {"d": domain_id, "p": page_id}).scalar())


def require_page(con: Connection, domain: str, domain_id: int, page_id: int) -> None:
    """404 for a page the wiki has deleted, worded as for a page the database never had."""
    if page_deleted(con, domain_id, page_id):
        raise NotFound(f"Page {page_id} on {domain} not found")


def hidden_revisions(con: Connection, domain_id: int, page_ids) -> list[int]:
    """Ids of the hidden revisions of the given pages."""
    page_ids = sorted({int(p) for p in page_ids})
    if not page_ids:
        return []
    return [int(r[0]) for r in con.execute(text(
        "SELECT revision_id FROM revision_tombstones WHERE domain_id = :d AND page_id = ANY(:p) ORDER BY revision_id"),
        {"d": domain_id, "p": page_ids}).all()]


def hidden_instances(con: Connection, domain_id: int, page_id: int) -> list[int]:
    """Ids of the page's citation instances that are only in hidden revisions."""
    return [int(r[0]) for r in con.execute(text(
        "SELECT citation_instance_id FROM citation_instance_tombstones WHERE domain_id = :d AND page_id = :p "
        "ORDER BY citation_instance_id"), {"d": domain_id, "p": page_id}).all()]
