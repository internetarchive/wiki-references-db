"""The freshness cache and the MediaWiki lookup, without a database or the network."""
from __future__ import annotations

from datetime import datetime

import httpx

from wcd_api.models import PageFreshnessResponse
from wcd_api.queries import freshness
from wcd_api.queries.freshness import FreshnessCache


def answer(edited: bool) -> PageFreshnessResponse:
    return PageFreshnessResponse(domain="en.wikipedia.org", page_id=1, tracked_revision_id=10,
                                 tracked_timestamp=datetime(2026, 1, 1), edited_since=edited, checked_at=datetime(2026, 1, 2))


def test_up_to_date_expires_edited_since_does_not():
    now = [0.0]
    cache = FreshnessCache(ttl=60, clock=lambda: now[0])
    cache.put("up", 10, answer(False))
    cache.put("edited", 10, answer(True))
    now[0] = 59
    assert cache.get("up", 10) is not None and cache.get("edited", 10) is not None
    now[0] = 61
    assert cache.get("up", 10) is None              # could have been edited since: ask again
    assert cache.get("edited", 10) is not None      # stays true until a refresh brings the edit in


def test_a_refresh_invalidates():
    cache = FreshnessCache(ttl=60)
    cache.put("k", 10, answer(True))
    assert cache.get("k", 11) is None               # the newest tracked revision changed
    assert cache.get("k", 10) is None               # and the stale entry is gone


def test_bounded():
    cache = FreshnessCache(ttl=60, max_entries=2)
    for k in "abc":
        cache.put(k, 1, answer(True))
    assert cache.get("a", 1) is None and cache.get("c", 1) is not None


def test_wiki_lookup(monkeypatch):
    seen = {}

    def fake_get(url, params, headers, timeout, follow_redirects):
        assert follow_redirects is False
        seen.update(url=url, params=params, ua=headers["User-Agent"])
        body = {"query": {"pages": [{"pageid": 5, "revisions": [
            {"revid": 30, "timestamp": "2026-12-09T10:00:00Z"}, {"revid": 20, "timestamp": "2026-11-16T04:14:09Z"}]}]}}
        return httpx.Response(200, json=body, request=httpx.Request("GET", url))

    monkeypatch.setattr(freshness.httpx, "get", fake_get)
    revs = freshness.wiki_revisions_since("en.wikipedia.org", 5, datetime(2026, 11, 16, 4, 14, 9), "UA/1", "ops@example.org")
    assert revs == [(30, datetime(2026, 12, 9, 10)), (20, datetime(2026, 11, 16, 4, 14, 9))]
    assert seen["url"] == "https://en.wikipedia.org/w/api.php" and seen["params"]["rvend"] == "2026-11-16T04:14:09Z"
    assert seen["params"]["pageids"] == 5 and seen["ua"] == "UA/1 (ops@example.org)"

    monkeypatch.setattr(freshness.httpx, "get", lambda url, params, headers, timeout, follow_redirects: httpx.Response(
        200, json={"query": {"pages": [{"pageid": 5, "missing": True}]}}, request=httpx.Request("GET", url)))
    assert freshness.wiki_revisions_since("en.wikipedia.org", 5, datetime(2026, 1, 1), "UA/1", None) is None
