"""``/pages/{domain}/{page_id}/freshness``: has the article been edited on the wiki since the
newest revision the database holds?

The wiki is asked through its MediaWiki API (``revision_lookup``, pluggable so tests never
touch the network). Answers are kept in a per-process cache until the next data refresh:

* "edited since" stays true until a refresh brings in the edit. The cache is keyed by the
  newest tracked revision, so a refresh that adds revisions to the page invalidates it.
* "up to date" can become false with the next edit, so it is kept for ``ttl`` seconds only
  (``API_FRESHNESS_TTL_SECONDS``, an hour by default).
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone

import httpx
from sqlalchemy import text

from ..db import Database
from ..models import PageFreshnessResponse
from . import NotFound, Unavailable
from .visibility import require_page, revision_visible

#: edits since the tracked revision are counted up to this many ("50 or more")
MAX_COUNTED = 50


def wiki_revisions_since(domain: str, page_id: int, since: datetime, user_agent: str, contact_email: str | None,
                         timeout: float = 10.0) -> list[tuple[int, datetime]] | None:
    """The page's revisions on the wiki, newest first, back to ``since`` (inclusive), at most
    ``MAX_COUNTED + 1``: ``[(revision_id, timestamp), …]``. ``None`` when the wiki has no
    such page (deleted)."""
    ua = f"{user_agent} ({contact_email})" if contact_email else user_agent
    r = httpx.get(f"https://{domain}/w/api.php", headers={"User-Agent": ua}, timeout=timeout, follow_redirects=False, params={
        "action": "query", "prop": "revisions", "pageids": page_id, "rvprop": "ids|timestamp",
        "rvlimit": MAX_COUNTED + 1, "rvend": _iso(since), "format": "json", "formatversion": 2,
    })
    r.raise_for_status()
    pages = (r.json().get("query") or {}).get("pages") or []
    if not pages or pages[0].get("missing") or pages[0].get("invalid"):
        return None
    return [(int(v["revid"]), _parse(v["timestamp"])) for v in pages[0].get("revisions") or []]


def _iso(ts: datetime) -> str:
    ts = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")


class FreshnessCache:
    """Answers per (domain, page_id), valid while the page's newest tracked revision is the
    same; "up to date" answers also expire after ``ttl`` seconds. Bounded (least recently
    used out), thread-safe."""

    def __init__(self, ttl: float = 3600, max_entries: int = 100_000, clock=time.monotonic):
        self.ttl, self.max_entries, self.clock = ttl, max_entries, clock
        self._entries: OrderedDict = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key, tracked_revision_id: int) -> PageFreshnessResponse | None:
        with self._lock:
            hit = self._entries.get(key)
            if hit is None:
                return None
            tracked, answer, stored = hit
            if tracked != tracked_revision_id or (not answer.edited_since and self.clock() - stored > self.ttl):
                del self._entries[key]
                return None
            self._entries.move_to_end(key)
            return answer

    def put(self, key, tracked_revision_id: int, answer: PageFreshnessResponse) -> None:
        with self._lock:
            self._entries[key] = (tracked_revision_id, answer, self.clock())
            self._entries.move_to_end(key)
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)


def get_freshness(db: Database, domain: str, page_id: int, lookup=wiki_revisions_since,
                  cache: FreshnessCache | None = None) -> PageFreshnessResponse:
    # the page must be in the database: the wiki is only ever asked about a known domain
    with db.connect() as con:
        domain_id = db.domain_id(con, domain)
        if domain_id is None:
            raise NotFound(f"Unknown domain {domain!r}")
        require_page(con, domain, domain_id, page_id)
        row = con.execute(text("SELECT revision_id, revision_timestamp FROM revisions WHERE domain_id = :d AND page_id = :p "
                               f"AND {revision_visible('revisions')} "
                               "ORDER BY revision_timestamp DESC, revision_id DESC LIMIT 1"),
                          {"d": domain_id, "p": page_id}).first()
    if row is None:
        raise NotFound(f"Page {page_id} on {domain} has no tracked revisions")
    tracked_id, tracked_ts = int(row[0]), row[1]
    key = (domain, page_id)
    if cache is not None:
        hit = cache.get(key, tracked_id)
        if hit is not None:
            return hit.model_copy(update={"cached": True})

    try:
        revisions = lookup(domain, page_id, tracked_ts, db.settings.user_agent, db.settings.contact_email)
    except (httpx.HTTPError, ValueError, KeyError) as e:
        raise Unavailable(f"Could not ask {domain} for the page's latest revision: {e}") from e

    checked = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    if revisions is None:
        answer = PageFreshnessResponse(domain=domain, page_id=page_id, tracked_revision_id=tracked_id,
                                       tracked_timestamp=tracked_ts, page_missing=True, edited_since=False,
                                       checked_at=checked)
    else:
        newer = [(rid, ts) for rid, ts in revisions if rid != tracked_id and ts >= tracked_ts]
        latest_id, latest_ts = revisions[0] if revisions else (tracked_id, tracked_ts)
        answer = PageFreshnessResponse(
            domain=domain, page_id=page_id, tracked_revision_id=tracked_id, tracked_timestamp=tracked_ts,
            wiki_revision_id=latest_id, wiki_timestamp=latest_ts, edited_since=bool(newer),
            edits_since=min(len(newer), MAX_COUNTED), edits_since_more=len(newer) > MAX_COUNTED,
            checked_at=checked)
    if cache is not None:
        cache.put(key, tracked_id, answer)
    return answer
