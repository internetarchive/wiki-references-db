"""What the wiki deletes or hides after collection is not served: log events are
loaded (here inserted as ``stage0-load`` would), ``wcd tombstones`` derives the
tombstones, and every route leaves out what they name. Lifting the event (a
restoration, text shown again) brings everything back."""
from __future__ import annotations

from datetime import datetime

import pytest
from sqlalchemy import text

from wcd_pipeline import tombstones

D = "en.wikipedia.org"
PAGE_A, PAGE_B = 101, 202
V2 = "/api/v2"
HIDE = {"type": "revision", "ids": [1002], "old": {"bitmask": 0, "content": False},
        "new": {"bitmask": 1, "content": True, "comment": False, "user": False, "restricted": False}}
SHOW = {"type": "revision", "ids": [1002], "old": HIDE["new"], "new": {"bitmask": 0, "content": False}}


@pytest.fixture()
def wiki_log(client, synthetic):
    """``log(rcid, action, page_id=…, title=…, params=…)`` records an event and derives the
    tombstones again; afterwards the events are removed and the tombstones with them."""
    import json

    db = client.app.state.db

    def derive():
        return tombstones.derive(db.engine, D, synthetic["parquet_dir"])

    def log(rcid, action, *, page_id=None, title=None, params=None, log_type="delete", ts=None):
        with db.engine.begin() as con:
            con.execute(text(
                "INSERT INTO log_events (domain_id, rcid, log_id, log_type, log_action, page_id, page_namespace, page_title, "
                "log_timestamp, log_params) SELECT id, :rcid, :rcid, :t, :a, :p, 0, :title, :ts, CAST(:params AS jsonb) "
                "FROM domains WHERE value = :d"),
                {"d": D, "rcid": rcid, "t": log_type, "a": action, "p": page_id, "title": title,
                 "ts": ts or datetime(2026, 12, 1, 0, 0, rcid), "params": json.dumps(params) if params else None})
        return derive()

    try:
        yield log
    finally:
        with db.engine.begin() as con:
            con.execute(text("DELETE FROM log_events"))
        assert derive() == {"events": 0, "pages": 0, "revisions": 0, "revisions_tracked": 0, "citation_instances": 0,
                            "contributors": 0}


def get(client, path, **params):
    r = client.get(V2 + path, params=params)
    return r.status_code, r.json()


PAGE_ROUTES = ("summary", "timeline", "top-sources", "sources", "revisions", "citations")


def snapshot(client) -> dict:
    """Every answer these tests look at, to compare before and after an event is lifted."""
    out = {}
    for pid in (PAGE_A, PAGE_B):
        for route in PAGE_ROUTES:
            out[(pid, route)] = get(client, f"/pages/{D}/{pid}/{route}", limit=50)
        for _, j in [get(client, f"/pages/{D}/{pid}/citations")]:
            for c in j["citations"]:
                sha = c["normalized_sha1"]
                out[("citation", sha)] = get(client, f"/citations/{sha}")
                out[("citation-pages", sha)] = get(client, f"/citations/{sha}/pages")
        for s in out[(pid, "sources")][1]["sources"]:
            g = s["global_source_id"]
            out[("source", g)] = get(client, f"/sources/{g}")
            out[("source-pages", g)] = get(client, f"/sources/{g}/pages")
    return out


def test_hidden_revision_and_what_was_only_in_it(client, wiki_log):
    before = snapshot(client)
    _, at_1002 = get(client, f"/pages/{D}/{PAGE_A}/citations", revision_id=1002)
    only_there = [c for c in at_1002["citations"] if c["first_seen"]["revision_id"] == c["last_seen"]["revision_id"] == 1002]
    assert len(only_there) == 1 and only_there[0]["citation_type"] == "bare_url"
    sha = only_there[0]["normalized_sha1"]
    url = only_there[0]["extracted_links"][0]["url"]
    kept = next(c["normalized_sha1"] for c in at_1002["citations"] if c["appearance_count"] == 3)
    source = next(s["global_source_id"] for s in before[(PAGE_A, "sources")][1]["sources"]
                  if [f.get("normalized_sha1") for f in s["forms"]] == [sha])
    assert get(client, f"/sources/{source}")[0] == get(client, "/web-resources", url=url)[0] == 200

    n = wiki_log(1, "revision", page_id=PAGE_A, title="Example Island", params=HIDE)
    assert (n["pages"], n["revisions"], n["revisions_tracked"], n["citation_instances"]) == (0, 1, 1, 1)

    # the revision is gone from the page's revisions, timeline and citations
    s, j = get(client, f"/pages/{D}/{PAGE_A}/revisions")
    assert s == 200 and j["total"] == 2 and [r["revision_id"] for r in j["revisions"]] == [1001, 1003]
    assert get(client, f"/pages/{D}/{PAGE_A}/citations", revision_id=1002)[0] == 404
    assert [p["rev_id"] for p in get(client, f"/pages/{D}/{PAGE_A}/timeline")[1]["points"]] == [1001, 1003]
    assert get(client, f"/pages/{D}/{PAGE_A}/summary")[1]["revision_count"] == 2
    assert get(client, "/article", url=f"https://{D}/?curid={PAGE_A}")[1]["revision_count"] == 2
    # no interval, form or history names it
    s, j = get(client, f"/pages/{D}/{PAGE_A}/sources", limit=50)
    named = {i[k] for src in j["sources"] for i in src["intervals"] for k in ("start_revision_id", "end_revision_id", "removed_revision_id")}
    named |= {f[k] for src in j["sources"] for f in src["forms"] for k in ("first_revision_id", "last_revision_id")}
    assert 1002 not in named
    assert 1002 not in [h["revision_id"] for h in get(client, f"/citations/{kept}/history")[1]["revisions"]]
    assert 1002 not in [h["revision_id"] for h in get(client, f"/citations/{kept}")[1]["history"]]
    s, j = get(client, f"/pages/{D}/{PAGE_A}/citations", revision_id=1001)
    assert s == 200 and all(c["first_seen"]["revision_id"] != 1002 and c["last_seen"]["revision_id"] != 1002 for c in j["citations"])

    # the citation that was only in it, its source and its URL are unknown
    for path in (f"/citations/{sha}", f"/citations/{sha}/history", f"/citations/{sha}/pages", f"/sources/{source}",
                 f"/sources/{source}/pages"):
        assert get(client, path)[0] == 404, path
    assert get(client, "/web-resources", url=url)[0] == 404
    assert get(client, "/sources", url=url)[1]["total"] == 0
    assert source not in [x["global_source_id"] for x in j_sources(client, PAGE_A)]
    s, j = get(client, f"/pages/{D}/{PAGE_A}/top-sources", limit=50)
    assert source not in [x["global_source_id"] for x in j["sources"]]
    assert j["total_sources"] == before[(PAGE_A, "top-sources")][1]["total_sources"] - 1
    # the other page is untouched
    assert all(get(client, f"/pages/{D}/{PAGE_B}/{r}", limit=50) == before[(PAGE_B, r)] for r in PAGE_ROUTES)

    # text shown again: everything is back
    n = wiki_log(2, "revision", page_id=PAGE_A, title="Example Island", params=SHOW)
    assert (n["revisions"], n["citation_instances"]) == (0, 0)
    assert snapshot(client) == before


def j_sources(client, page_id):
    return get(client, f"/pages/{D}/{page_id}/sources", limit=50)[1]["sources"]


def test_deleted_page_and_what_was_only_on_it(client, wiki_log):
    before = snapshot(client)
    b_sources = {s["global_source_id"]: s for s in before[(PAGE_B, "sources")][1]["sources"]}
    shared = next(g for g, s in b_sources.items() if s["other_pages"] == 1)
    only_b = next(g for g, s in b_sources.items() if s["other_pages"] == 0)
    b_shas = [c["normalized_sha1"] for c in before[(PAGE_B, "citations")][1]["citations"]]
    assert PAGE_B in [p["page_id"] for p in before[("source-pages", shared)][1]["pages"]]

    # recent changes give a deleted page no id: the event names it by title
    n = wiki_log(1, "delete", title="Second Page")
    assert (n["pages"], n["revisions"]) == (1, 0)

    for route in PAGE_ROUTES + ("freshness",):
        assert get(client, f"/pages/{D}/{PAGE_B}/{route}")[0] == 404, route
    assert get(client, "/article", url=f"https://{D}/?curid={PAGE_B}")[0] == 404
    assert get(client, "/article", url=f"https://{D}/wiki/Second_Page")[0] == 404
    for _ in range(5):
        assert get(client, "/pages/random/summary")[1]["page_id"] == PAGE_A
    # its citations and the source only it cited are unknown; the shared source no longer lists it
    for sha in b_shas:
        assert get(client, f"/citations/{sha}")[0] == get(client, f"/citations/{sha}/pages")[0] == 404, sha
    assert get(client, f"/sources/{only_b}")[0] == get(client, f"/sources/{only_b}/pages")[0] == 404
    s, j = get(client, f"/sources/{shared}/pages")
    assert s == 200 and [p["page_id"] for p in j["pages"]] == [PAGE_A]
    s, j = get(client, f"/sources/{shared}")
    assert s == 200 and (j["canonical"] is None or j["canonical"]["page_id"] == PAGE_A)
    # nothing served anywhere names the page or its title
    after = snapshot_page(client, PAGE_A)
    assert "Second Page" not in str(after) and f"'page_id': {PAGE_B}" not in str(after)
    assert all(get(client, f"/pages/{D}/{PAGE_A}/{r}", limit=50)[0] == 200 for r in PAGE_ROUTES)

    # restored: everything is back
    assert wiki_log(2, "restore", page_id=PAGE_B, title="Second Page")["pages"] == 0
    assert snapshot(client) == before


def snapshot_page(client, page_id):
    out = [get(client, f"/pages/{D}/{page_id}/{r}", limit=50) for r in PAGE_ROUTES]
    for c in get(client, f"/pages/{D}/{page_id}/citations")[1]["citations"]:
        out.append(get(client, f"/citations/{c['normalized_sha1']}"))
        out.append(get(client, f"/citations/{c['normalized_sha1']}/pages"))
    for s in j_sources(client, page_id):
        out.append(get(client, f"/sources/{s['global_source_id']}/pages"))
    return out


def test_a_page_recreated_under_a_deleted_title_is_not_hidden(client, wiki_log):
    """A deletion named by title applies to the pages that existed by then, not to one
    whose first revision is later (the title used again)."""
    n = wiki_log(1, "delete", title="Second Page", ts=datetime(2005, 1, 1))   # before page B's first revision (2006)
    assert n["pages"] == 0
    assert get(client, f"/pages/{D}/{PAGE_B}/summary")[0] == 200
