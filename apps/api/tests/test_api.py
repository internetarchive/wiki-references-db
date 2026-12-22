"""Every /api/v2 endpoint (and the v1 aliases) on the synthetic database."""
from __future__ import annotations

import os

import pytest
from sqlalchemy import text
from fastapi.testclient import TestClient

from wcd_api.main import create_app
from wcd_api.settings import Settings

DSN = os.environ.get("WCD_TEST_DATABASE_URL")

D = "en.wikipedia.org"
PAGE_A, PAGE_B = 101, 202
ISBN = "9780143036555"


def get(client, path, **params):
    r = client.get(path, params=params)
    return r.status_code, r.json()


# Group 1 -------------------------------------------------------------------

def test_article_resolution(client):
    s, j = get(client, "/api/v2/article", url=f"https://{D}/w/index.php?curid={PAGE_A}")
    assert s == 200 and j["domain"] == D and j["page_id"] == PAGE_A and j["page_title"] == "Example Island"
    assert j["revision_count"] == 3 and j["latest_revision_id"] == 1003 and "document_id" not in j
    s, j = get(client, "/api/v2/article", url=f"https://{D}/wiki/Second_Page")
    assert s == 200 and j["page_id"] == PAGE_B
    s, j = get(client, "/api/v2/article", url=f"{D}/w/index.php?title=Second%20Page")
    assert s == 200 and j["page_id"] == PAGE_B
    assert get(client, "/api/v2/article", url=f"https://{D}/wiki/No_Such_Page")[0] == 404
    assert get(client, "/api/v2/article", url=f"https://{D}/w/index.php?curid=999999")[0] == 404
    assert get(client, "/api/v2/article", url="https://xx.wikipedia.org/wiki/X")[0] == 404
    s, j = get(client, "/api/v2/article", url="not a url at all")
    assert s == 400 and j["code"] == 400


# Group 2 -------------------------------------------------------------------

def test_page_summary(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_B}/summary")
    assert s == 200
    assert {k: j[k] for k in ("domain", "page_id", "page_title", "page_namespace", "revision_count")} == \
        {"domain": D, "page_id": PAGE_B, "page_title": "Second Page", "page_namespace": 0, "revision_count": 2}
    assert j["url"] == f"https://{D}/w/index.php?curid={PAGE_B}"
    assert j["first_revision_timestamp"].startswith("2006-02-02") and j["latest_revision_timestamp"].startswith("2007-02-02")
    lr = j["latest_revision"]
    assert lr["rev_id"] == 2202 and lr["reference_count"] == 2
    assert lr["citation_type_breakdown"] == [{"citation_type": "template", "count": 2}]
    assert [t["template_name"] for t in lr["top_templates"]] == ["cite book", "cite web"]
    sp = j["source_profile"]
    assert sp["total_citation_uses"] == 2 and len(sp["format_breakdown"]) == 3 and len(sp["source_kind_breakdown"]) == 5
    assert sp["summary"].startswith("This page mostly uses")
    assert get(client, f"/api/v2/pages/{D}/424242/summary")[0] == 404
    assert get(client, "/api/v2/pages/xx.wikipedia.org/101/summary")[0] == 404


def test_random_summary(client):
    s, j = get(client, "/api/v2/pages/random/summary")
    assert s == 200 and j["page_id"] in (PAGE_A, PAGE_B) and j["domain"] == D
    s, j = get(client, "/api/v2/pages/random/summary", domain=D)
    assert s == 200
    assert get(client, "/api/v2/pages/random/summary", domain="xx.wikipedia.org")[0] == 404


def test_timeline(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/timeline")
    assert s == 200 and j["page_id"] == PAGE_A and j["revision_count"] == 3
    pts = j["points"]
    assert [p["rev_id"] for p in pts] == [1001, 1002, 1003]
    assert [p["reference_count"] for p in pts] == [6, 8, 6]
    assert [p["named_ref_count"] for p in pts] == [1, 2, 2]          # self-closing reuses
    assert [p["template_count"] for p in pts] == [1, 2, 2]
    assert [p["high_confidence_count"] for p in pts] == [1, 1, 1]   # the ISBN source resolves at page level
    assert {b["citation_type"]: b["count"] for b in pts[0]["citation_type_breakdown"]} == \
        {"template": 1, "ref_tag": 1, "shorthand": 1, "endnote": 3}
    assert pts[0]["timestamp"].startswith("2004-01-01")


def test_top_sources_and_source_endpoints(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/top-sources", limit=3)
    assert s == 200 and j["total_sources"] == 8 and len(j["sources"]) == 3
    top = j["sources"][0]
    assert top["page_citation_count"] == 2 and top["cross_page_count"] == 2 and top["extracted_isbn"] == ISBN
    assert top["source_label"] == "Collapse" and top["verdict"] == "high_confidence" and top["reliability_score"] == 85
    assert top["match_type"] == "isbn" and top["confidence"] == 0.95 and top["n_self_closing_uses"] == 5
    assert top["is_current"] is True and top["first_seen"].startswith("2004-01-01")
    gid = top["global_source_id"]
    # the durable key is the standardized identifier (here the ISBN); the synthetic build has no run id
    assert top["source_key"] == f"isbn:{ISBN}" and "." not in gid

    s, j = get(client, f"/api/v2/sources/{gid}")
    assert s == 200 and j["n_pages"] == 2 and j["n_total_citations"] == 3 and j["source_type"] == "template"
    assert j["canonical"]["page_id"] in (PAGE_A, PAGE_B) and len(j["canonical"]["normalized_sha1"]) == 40
    assert j["source_label"] == "Collapse" and j["source_key"] == f"isbn:{ISBN}" and j["run_id"] is None

    s, j = get(client, f"/api/v2/sources/{gid}/pages")
    assert s == 200 and j["total_pages"] == 2 and [p["page_id"] for p in j["pages"]] == [PAGE_A, PAGE_B]
    assert j["pages"][0]["citation_count"] == 2 and j["pages"][1]["is_current"] is True
    assert j["pages"][0]["url"] == f"https://{D}/w/index.php?curid={PAGE_A}" and j["pages"][0]["page_title"] == "Example Island"
    s, j = get(client, f"/api/v2/sources/{gid}/pages", exclude_domain=D, exclude_page_id=PAGE_A)
    assert [p["page_id"] for p in j["pages"]] == [PAGE_B] and j["total_pages"] == 2
    assert get(client, "/api/v2/sources/nope")[0] == 404
    assert get(client, "/api/v2/sources/nope/pages")[0] == 404


def test_source_lookup_by_identifier(client):
    s, top = get(client, f"/api/v2/pages/{D}/{PAGE_A}/top-sources", limit=3)
    gid = top["sources"][0]["global_source_id"]
    # by ISBN, in either form (ISBN-13 stored; the ISBN-10 of 9780143036555 is 0143036556), and by key
    for params in ({"isbn": ISBN}, {"isbn": "0-14-303655-6"}, {"key": f"isbn:{ISBN}"}):
        s, j = get(client, "/api/v2/sources", **params)
        assert s == 200 and j["identifier"] == "isbn" and j["value"] in (ISBN, "0143036556"), params
        assert gid in [x["global_source_id"] for x in j["sources"]] and j["total"] >= 1, params
    # the hash fallback key resolves too
    s, j = get(client, f"/api/v2/sources/{gid}")
    s, k = get(client, "/api/v2/sources", key=f"part:{j['canonical_part_sha1']}")
    assert s == 200 and gid in [x["global_source_id"] for x in k["sources"]]
    # Wikidata and LibraryBase ids are both Q-ids: the scheme says which, and nothing matches across them
    assert get(client, "/api/v2/sources", wikidata="q42")[1]["value"] == "Q42"
    assert get(client, "/api/v2/sources", librarybase="Q42")[1]["identifier"] == "librarybase"
    assert get(client, "/api/v2/sources", librarybase="42")[0] == 400
    assert get(client, "/api/v2/sources", doi="https://doi.org/10.1000/NOPE")[1] == \
        {"identifier": "doi", "value": "10.1000/nope", "total": 0, "sources": []}
    assert get(client, "/api/v2/sources")[0] == 400                       # none given
    assert get(client, "/api/v2/sources", doi="x", isbn="y")[0] == 400    # two given
    assert get(client, "/api/v2/sources", key="qid:Q1")[0] == 400         # unknown scheme


def test_page_sources(client):
    """The article page's sources: counts, intervals over the page's revisions, events, forms."""
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", limit=50)
    assert s == 200 and j["status"] == "all" and j["sort"] == "longest"
    c = j["counts"]
    assert c["all"] == c["current"] + c["removed"] == j["total"] == len(j["sources"]) == 8   # as top-sources' total
    assert j["latest_revision_id"] == 1003 and j["first_revision_timestamp"].startswith("2004-01-01")
    for src in j["sources"]:
        assert src["intervals"] and src["events"][0]["kind"] == "added" and src["forms"]
        last = src["intervals"][-1]
        if src["is_current"]:
            assert last["removed_revision_id"] is None and last["end_revision_id"] == 1003 and src["uses_latest"] >= 1
        else:
            assert last["removed_revision_id"] in (1002, 1003) and src["uses_latest"] == 0
            assert all(not f["current"] for f in src["forms"]) and src["events"][-1]["kind"] == "removed"
        assert src["days_on_page"] >= 0
    # the ISBN book cited on both pages: identified, current, one other page
    book = next(s for s in j["sources"] if s["extracted_isbn"] == ISBN)
    assert book["source_key"] == f"isbn:{ISBN}" and book["is_current"] and book["other_pages"] == 1 and book["kind"] == "Book"
    assert any(f["normalized_sha1"] and f["wikitext"].startswith("<ref") for f in book["forms"])
    assert any(f["templates"] and f["templates"][0]["template_name"] == "Cite book" for f in book["forms"])

    s, cur = get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", status="current", sort="uses")
    s2, rem = get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", status="removed", sort="recent")
    assert s == s2 == 200 and cur["total"] == c["current"] and rem["total"] == c["removed"] and rem["total"] >= 1
    assert all(x["is_current"] for x in cur["sources"]) and not any(x["is_current"] for x in rem["sources"])
    s, page = get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", status="current", sort="uses", limit=1, offset=1)
    assert s == 200 and len(page["sources"]) == 1 and page["sources"][0]["global_source_id"] == cur["sources"][1]["global_source_id"]
    # lasted: sources present in more than one revision first, longest time on the page first;
    # single-revision ones (probably reverted at once) last
    s, las = get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", status="removed", sort="lasted", limit=50)
    assert s == 200 and las["total"] == c["removed"] and len(las["sources"]) == c["removed"]
    keys = [(x["revisions_on_page"] > 1, x["days_on_page"]) for x in las["sources"]]
    assert keys == sorted(keys, reverse=True)
    assert all(x["revisions_on_page"] >= 1 for x in j["sources"])
    s, one = get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", status="removed", sort="lasted", limit=1, offset=1)
    assert [x["global_source_id"] for x in one["sources"]] == [las["sources"][1]["global_source_id"]]
    assert get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", status="gone")[0] == 400
    assert get(client, f"/api/v2/pages/{D}/{PAGE_A}/sources", sort="alphabetical")[0] == 400
    assert get(client, "/api/v2/pages/xx.wikipedia.org/101/sources")[0] == 404


def test_display_wikitext_repairs_the_normalizer_artifact():
    from wcd_api.queries.page_sources import display_wikitext

    assert display_wikitext('ef name="x">{{cite web|url=u}}</ref>\n<') == '<ref name="x">{{cite web|url=u}}</ref>'
    assert display_wikitext("ef>Smith (2001).</ref>  == See also") == "<ref>Smith (2001).</ref>"
    assert display_wikitext("{{sfn|Smith|2001}}") == "{{sfn|Smith|2001}}"
    assert display_wikitext(None) == ""


# Group 3 -------------------------------------------------------------------

def test_revisions(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/revisions")
    assert s == 200 and j["total"] == 3
    assert [(r["revision_id"], r["parent_revision_id"], r["citation_count"]) for r in j["revisions"]] == \
        [(1001, None, 6), (1002, 1001, 8), (1003, 1002, 6)]
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/revisions", limit=1, offset=1)
    assert [r["revision_id"] for r in j["revisions"]] == [1002] and j["total"] == 3
    assert get(client, f"/api/v2/pages/{D}/424242/revisions")[0] == 404


def test_citations_at_revision(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/citations", revision_id=1002)
    assert s == 200 and j["citation_count"] == 8 and len(j["citations"]) == 8 and j["revision_timestamp"].startswith("2005-06-15")
    by_norm = {c["reference_normalized"]: c for c in j["citations"]}
    fischer = next(c for k, c in by_norm.items() if k.startswith("<ref>Fischer"))
    assert fischer["removed_at"]["revision_id"] == 1003 and fischer["currently_visible"] is False
    assert fischer["first_seen"]["revision_id"] == 1001 and fischer["appearance_count"] == 2
    assert fischer["citation_type"] == "ref_tag" and fischer["reference_type"] == "inline"
    assert fischer["parts"][0]["norm_subtype"] == "prose_citation" and fischer["parts"][0]["global_source_id"]
    assert fischer["parts"][0]["verdict"] == "medium_confidence"
    diamond = next(c for c in j["citations"] if c["reference_name"] == "diamond")
    assert diamond["removed_at"]["revision_id"] == 1003   # redefined in 1003 → this raw text disappears
    assert diamond["parts"][0]["extracted_isbn"] == ISBN and diamond["parts"][0]["match_type"] == "isbn"
    assert diamond["templates"][0]["template_name"] == "Cite book" and diamond["templates"][0]["parameters"]["isbn"]
    assert diamond["other_articles"] == []   # page B cites the book without a ref name: a different normalized text
    visits = next(c for c in j["citations"] if c["citation_type"] == "bare_url")
    assert visits["extracted_links"][0]["url"] == "https://example.org/visits"
    block = next(c for c in j["citations"] if len(c["parts"]) == 2)
    assert [p["part_index"] for p in block["parts"]] == [0, 1]
    # no row ids in v2: an instance is (domain, page_id, raw_sha1), a template is its name, a link its URL
    assert all("citation_instance_id" not in c and len(c["raw_sha1"]) == 40 for c in j["citations"])
    assert all("wiki_template_id" not in t for c in j["citations"] for t in c["templates"])
    assert visits["extracted_links"] == [{"url": "https://example.org/visits"}]

    # latest revision by default; raw mode is per-instance without the normalized detail
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/citations")
    assert j["revision_id"] == 1003 and j["citation_count"] == 6 and all(c["currently_visible"] for c in j["citations"])
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/citations", raw="true", limit=2, offset=1)
    assert s == 200 and j["citation_count"] == 6 and len(j["citations"]) == 2
    assert j["citations"][0]["raw_sha1"] and j["citations"][0]["reference_normalized"] is None and j["citations"][0]["parts"] == []
    assert get(client, f"/api/v2/pages/{D}/{PAGE_A}/citations", revision_id=5)[0] == 404


def test_citation_detail_and_history(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_B}/citations")
    sha = next(c["normalized_sha1"] for c in j["citations"] if c["parts"][0]["extracted_isbn"] == ISBN)
    s, j = get(client, f"/api/v2/citations/{sha}")
    assert s == 200 and j["citation_type"] == "template"
    assert j["appears_on_articles"] == [{"domain": D, "page_id": PAGE_B, "page_title": "Second Page"}]
    assert "citation_instance_id" not in j["instances"][0] and len(j["instances"][0]["raw_sha1"]) == 40
    assert len(j["instances"]) == 1 and j["instances"][0]["page_id"] == PAGE_B and j["instances"][0]["reference_type"] == "inline"
    assert j["parts"][0]["extracted_isbn"] == ISBN and j["parts"][0]["global_source_id"] is None
    res = j["parts"][0]["resolutions"]
    assert [(r["domain"], r["page_id"], r["match_type"]) for r in res] == [(D, PAGE_B, "singleton")]
    assert res[0]["verdict"] == "high_confidence" and res[0]["global_source_id"]
    assert [(h["page_id"], h["revision_id"]) for h in j["history"]] == [(PAGE_B, 2201), (PAGE_B, 2202)]
    assert j["templates"][0]["parameters"]["last"].strip() == "Diamond" and j["extracted_links"] == []
    # the named definition on page A: two normalized texts (two editions), each its own citation
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_A}/citations", revision_id=1001)
    sha_a = next(c["normalized_sha1"] for c in j["citations"] if c["reference_name"] == "diamond")
    s, j = get(client, f"/api/v2/citations/{sha_a}")
    assert [(h["page_id"], h["revision_id"]) for h in j["history"]] == [(PAGE_A, 1001), (PAGE_A, 1002)]
    assert j["parts"][0]["resolutions"][0]["match_type"] == "isbn"

    s, j = get(client, f"/api/v2/citations/{sha}/history", domain=D, page_id=PAGE_B)
    assert s == 200 and [h["revision_id"] for h in j["revisions"]] == [2201, 2202] and j["total"] == 2
    assert j["revisions"][0]["revision_timestamp"].startswith("2006-02-02")
    assert j["revisions"][0]["page_title"] == "Second Page"
    s, j = get(client, f"/api/v2/citations/{sha}/history", limit=1, offset=1)
    assert s == 200 and j["total"] == 2 and [h["revision_id"] for h in j["revisions"]] == [2202]


def test_unscoped_history_is_limited_by_page_count(client, monkeypatch):
    from wcd_api.queries import citations as q

    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_B}/citations")
    sha = j["citations"][0]["normalized_sha1"]
    monkeypatch.setattr(q, "HISTORY_MAX_PAGES", 0)
    s, j = get(client, f"/api/v2/citations/{sha}/history")
    assert s == 400 and "page_id" in j["error"]
    # one page's history is always served
    assert get(client, f"/api/v2/citations/{sha}/history", domain=D, page_id=PAGE_B)[0] == 200
    assert get(client, f"/api/v1/citation/{sha}/history", page_id=PAGE_B)[0] == 200
    assert get(client, "/api/v2/citations/" + "0" * 40)[0] == 404
    assert get(client, "/api/v2/citations/short")[0] == 422


def test_citation_detail_is_capped(client, monkeypatch):
    """The most cited citation is on 150k pages: the detail lists the first instances only,
    and leaves out the history of a citation on many pages (plan §43)."""
    from wcd_api.queries import citations as q

    sha = get(client, f"/api/v2/pages/{D}/{PAGE_B}/citations")[1]["citations"][0]["normalized_sha1"]
    s, full = get(client, f"/api/v2/citations/{sha}")
    assert s == 200 and full["truncated"] is False and full["history_omitted"] is False and full["history"]

    monkeypatch.setattr(q, "HISTORY_MAX_PAGES", 0)
    s, j = get(client, f"/api/v2/citations/{sha}")
    assert j["history_omitted"] is True and j["history"] == [] and j["truncated"] is False
    assert j["instances"] == full["instances"] and j["parts"] == full["parts"]

    monkeypatch.setattr(q, "DETAIL_MAX_INSTANCES", 0)
    s, j = get(client, f"/api/v2/citations/{sha}")
    assert s == 200 and j["truncated"] is True and j["history_omitted"] is True
    assert j["instances"] == [] and j["appears_on_articles"] == []
    assert all(p["resolutions"] == [] for p in j["parts"])
    assert get(client, f"/api/v1/citation/{sha}")[1]["truncated"] is True


def test_offsets_are_capped(client):
    from wcd_api.queries import MAX_OFFSET

    path = f"/api/v2/pages/{D}/{PAGE_B}/citations"
    assert get(client, path, offset=MAX_OFFSET)[0] == 200
    assert get(client, path, offset=MAX_OFFSET + 1)[0] == 422
    assert get(client, f"/api/v1/article/{PAGE_B}/citations", offset=MAX_OFFSET + 1)[0] == 422


def test_a_query_past_the_statement_timeout_is_a_503(synthetic, monkeypatch):
    from sqlalchemy import text as sql
    from wcd_api.queries import pages as q

    settings = Settings(database_url=("postgresql+psycopg2://" + DSN.split("://", 1)[1]), parquet_dir=synthetic["parquet_dir"],
                        statement_timeout=1)

    def slow(db, domain):
        with db.connect() as con:
            con.execute(sql("SELECT pg_sleep(3)"))

    monkeypatch.setattr(q, "get_random_summary", slow)
    with TestClient(create_app(settings, frontend_dir=None)) as c:
        with c.app.state.db.connect() as con:
            assert con.execute(sql("SHOW statement_timeout")).scalar() == "1s"
        r = c.get("/api/v2/pages/random/summary")
        assert r.status_code == 503 and r.json()["code"] == 503



def test_a_parquet_query_past_the_timeout_is_a_503(synthetic, monkeypatch):
    from wcd_api.queries import pages as q

    settings = Settings(database_url=("postgresql+psycopg2://" + DSN.split("://", 1)[1]), parquet_dir=synthetic["parquet_dir"],
                        statement_timeout=1)

    def slow(db, domain):
        with db.duck() as duck:
            duck.execute("SELECT count(*) FROM range(100000000000)").fetchall()

    monkeypatch.setattr(q, "get_random_summary", slow)
    with TestClient(create_app(settings, frontend_dir=None)) as c:
        r = c.get("/api/v2/pages/random/summary")
        assert r.status_code == 503 and r.json()["code"] == 503

def test_citation_pages(client):
    # prefer a citation shared between the two pages; any citation of page A checks the single-page case
    cites = [c for rev in (1001, 1002, 1003)
             for c in get(client, f"/api/v2/pages/{D}/{PAGE_A}/citations", revision_id=rev)[1]["citations"]]
    shared = next((c for c in cites if c["other_articles"]), cites[0])
    s, p = get(client, f"/api/v2/citations/{shared['normalized_sha1']}/pages")
    assert s == 200 and p["reference_normalized"] == shared["reference_normalized"]
    pages = {(x["domain"], x["page_id"]) for x in p["pages"]}
    assert p["total"] == len(p["pages"]) == 1 + len(shared["other_articles"])
    assert (D, PAGE_A) in pages and {(o["domain"], o["page_id"]) for o in shared["other_articles"]} <= pages
    a = next(x for x in p["pages"] if x["page_id"] == PAGE_A)
    assert a["page_title"] == "Example Island" and a["n_instances"] >= 1 and a["url"].endswith(f"curid={PAGE_A}")
    if shared["reference_name"]:
        assert shared["reference_name"] in a["reference_names"]
    # limit=0: the header only (the report pages use it for the citation text and the page count)
    s, h = get(client, f"/api/v2/citations/{shared['normalized_sha1']}/pages", limit=0)
    assert s == 200 and h["pages"] == [] and h["total"] == p["total"]
    assert get(client, "/api/v2/citations/" + "0" * 40 + "/pages")[0] == 404


# Group 4 -------------------------------------------------------------------

def test_template_report_and_web_resources(client):
    s, j = get(client, f"/api/v2/pages/{D}/{PAGE_B}/citations")
    assert any(t["template_name"] == "Cite book" for c in j["citations"] for t in c["templates"])
    # templates are addressed by (domain, name); parameter values are stored trimmed, like keys
    # (the wikitext has "Diamond " before the next pipe)
    s, j = get(client, "/api/v2/templates/report", domain=D, template="Cite book", parameter_key="last", parameter_value="Diamond")
    assert s == 200 and j["template_name"] == "Cite book" and j["domain"] == D and j["total"] == 3 and "wiki_template_id" not in j
    assert all(c["appears_on_domain"] == D and c["appears_on_article"] == c["appears_on_page_id"] for c in j["citations"])
    assert {c["appears_on_page_title"] for c in j["citations"]} <= {"Example Island", "Second Page"}
    # the name is normalized like the extractor's, the value compared trimmed (as the v1 explorer did)
    s, k = get(client, "/api/v2/templates/report", domain=D, template="cite_book", parameter_key=" last", parameter_value=" Diamond ")
    assert s == 200 and k["total"] == 3 and k["parameter_value"] == "Diamond" and k["template_name"] == "Cite book"
    assert get(client, "/api/v2/templates/report", domain=D, template="No such template", parameter_key="x", parameter_value="y")[0] == 404
    assert get(client, "/api/v2/templates/report", domain="xx.wikipedia.org", template="Cite book", parameter_key="x", parameter_value="y")[0] == 404

    s, j = get(client, "/api/v2/web-resources", url="https://example.org/page")
    assert s == 200 and j["domain"] == "example.org" and len(j["referenced_by"]) == 1 and "web_resource_id" not in j
    ref = j["referenced_by"][0]
    assert ref["appears_on_page_id"] == PAGE_B and ref["global_source_id"] and ref["verdict"] == "high_confidence"
    assert get(client, "/api/v2/web-resources", url="https://nowhere.example/")[0] == 404


# v1 aliases and meta ---------------------------------------------------------

def test_template_report_uses_precomputed_total(client):
    """A heavy (template, key, value) takes its total from template_value_counts."""
    from sqlalchemy import create_engine, text
    engine = create_engine("postgresql+psycopg2://" + DSN.split("://", 1)[1])
    try:
        with engine.begin() as con:
            # the row id stays internal: template_value_counts is keyed on it, the API resolves it by name
            con.execute(text("INSERT INTO template_value_counts SELECT w.id, 'last', md5('Diamond'), 'Diamond', 987654 "
                             "FROM wiki_templates w JOIN domains d ON d.id = w.domain WHERE d.value = :d AND w.name = 'Cite book'"),
                        {"d": D})
        s, j = get(client, "/api/v2/templates/report", domain=D, template="Cite book", parameter_key="last", parameter_value="Diamond")
        assert s == 200 and j["total"] == 987654 and len(j["citations"]) == 3   # the listing still comes from Parquet
    finally:
        with engine.begin() as con:
            con.execute(text("DELETE FROM template_value_counts"))
        engine.dispose()


def test_v1_aliases(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    s, j = get(client, "/api/v1/article", url=f"https://{D}/w/index.php?curid={PAGE_A}")
    assert s == 200 and j["page_id"] == PAGE_A
    s, j = get(client, f"/api/v1/article/{PAGE_A}/revisions")
    assert s == 200 and j["total"] == 3 and j["domain"] == D
    s, j = get(client, f"/api/v1/article/{PAGE_A}/citations", revision_id=1001)
    assert s == 200 and j["citation_count"] == 6
    # v1 keeps citation_instance_id (a string: 64-bit ids exceed JavaScript's safe integers)
    assert all(isinstance(c["citation_instance_id"], str) and c["citation_instance_id"].lstrip("-").isdigit()
               for c in j["citations"])
    # without the v1 id table, v1 template ids are unknown (null), never this database's row ids
    assert all(t["wiki_template_id"] is None for c in j["citations"] for t in c["templates"])
    sha = j["citations"][0]["normalized_sha1"]
    s, d = get(client, f"/api/v1/citation/{sha}")
    assert s == 200 and isinstance(d["instances"][0]["citation_instance_id"], str)
    assert get(client, f"/api/v1/citation/{sha}/history", page_id=PAGE_A)[0] == 200
    assert get(client, "/api/v1/web_resource", url="https://example.org/page")[0] == 200
    assert get(client, "/api/v1/template/1374/report", parameter_key="last", parameter_value="Diamond")[0] == 404
    spec = client.get("/openapi.json").json()
    assert "/api/v2/pages/{domain}/{page_id}/summary" in spec["paths"] and "/api/v1/article" in spec["paths"]


@pytest.mark.parametrize("path", ["/api/v2/pages/en.wikipedia.org/0/summary", "/api/v2/pages/en.wikipedia.org/101/top-sources?limit=0"])
def test_validation(client, path):
    assert client.get(path).status_code == 422


def test_article_title_resolution_failure_is_503(synthetic):
    import httpx

    def failing(domain, title, user_agent, contact_email):
        raise httpx.ConnectError("blocked")

    settings = Settings(database_url="postgresql+psycopg2://" + DSN.split("://", 1)[1], parquet_dir=synthetic["parquet_dir"])
    with TestClient(create_app(settings, title_resolver=failing, frontend_dir=None)) as c:
        r = c.get("/api/v2/article", params={"url": f"https://{D}/wiki/Example_Island"})
        assert r.status_code == 503 and "Could not resolve" in r.json()["error"]
        # curid URLs never touch the site API
        assert c.get("/api/v2/article", params={"url": f"https://{D}/?curid={PAGE_A}"}).status_code == 200


def test_legacy_redirects(synthetic, tmp_path):
    sha = "e9377a9bf457a0586445507d958c19d15e1bc60e"
    settings = Settings(database_url="postgresql+psycopg2://" + DSN.split("://", 1)[1], parquet_dir=synthetic["parquet_dir"])
    with TestClient(create_app(settings, title_resolver=lambda *a: None, frontend_dir=None), follow_redirects=False) as c:
        def loc(path, **params):
            r = c.get(path, params=params)
            assert r.status_code == 302, path
            return r.headers["location"]

        assert loc("/explorer/") == "/" and loc("/explorer") == "/"
        assert loc("/explorer/article", url=f"https://{D}/wiki/Example_Island") == "/?url=https%3A%2F%2Fen.wikipedia.org%2Fwiki%2FExample_Island"
        assert loc(f"/explorer/citation/{sha}/report", page_id=736) == f"/citations/{sha}?domain={D}&page_id=736"
        assert loc(f"/explorer/citation/{sha}/report") == f"/citations/{sha}"
        assert loc(f"/explorer/citation/{sha}/other-articles", page_id=736) == f"/citations/{sha}/pages?domain={D}&page_id=736"
        assert loc("/api/v1/docs") == "/docs" and loc("/api/v1/openapi.json") == "/openapi.json"
        # no id table configured: the landing page explains the link cannot be followed
        assert loc("/explorer/template/1374/report", parameter_key="journal", parameter_value=" MNRAS ") == \
            "/templates/report?legacy_id=1374&parameter_key=journal&parameter_value=MNRAS"

    # with the v1 id → name table, an old id becomes the template's name
    table = tmp_path / "legacy_template_ids.tsv"
    table.write_text("1374\tCite book\n77\tNo Such Template\n", encoding="utf-8")
    settings.legacy_template_ids = str(table)
    with TestClient(create_app(settings, title_resolver=lambda *a: None, frontend_dir=None), follow_redirects=False) as c:
        r = c.get("/explorer/template/1374/report", params={"parameter_key": "last", "parameter_value": "Diamond "})
        assert r.headers["location"] == \
            f"/templates/report?domain={D}&template=Cite+book&parameter_key=last&parameter_value=Diamond"
        r = c.get("/explorer/template/5/report", params={"parameter_key": "a", "parameter_value": "b"})
        assert r.headers["location"] == "/templates/report?legacy_id=5&parameter_key=a&parameter_value=b"
        # and the v1 API speaks v1 template ids both ways
        s, j = get(c, f"/api/v1/article/{PAGE_B}/citations")
        assert {t["wiki_template_id"] for x in j["citations"] for t in x["templates"] if t["template_name"] == "Cite book"} == {1374}
        s, j = get(c, "/api/v1/template/1374/report", parameter_key="last", parameter_value="Diamond")
        assert s == 200 and j["wiki_template_id"] == 1374 and j["template_name"] == "Cite book" and j["total"] == 3
        s, j = get(c, "/api/v1/template/77/report", parameter_key="a", parameter_value="b")
        assert s == 404   # known v1 id, but no such template here


def test_frontend_is_served(synthetic):
    from wcd_api.main import FRONTEND_DIR

    assert (FRONTEND_DIR / "index.html").exists()
    settings = Settings(database_url="postgresql+psycopg2://" + DSN.split("://", 1)[1], parquet_dir=synthetic["parquet_dir"])
    with TestClient(create_app(settings, title_resolver=lambda *a: None)) as c:
        index = c.get("/")
        assert index.status_code == 200 and "Wikipedia Citations Database" in index.text and "UVA" not in index.text
        assert c.get("/static/app.js").status_code == 200 and c.get("/static/article.css").status_code == 200
        assert 'API_BASE = "/api/v2"' in c.get("/static/app.js").text
        assert c.get("/static/article.css").status_code == 200 and "/static/article.css" in index.text
        for path in ("/citations/" + "a" * 40, "/citations/" + "a" * 40 + "/pages", "/templates/report", "/sources/abc/pages"):
            r = c.get(path)
            assert r.status_code == 200 and "/static/reports.js" in r.text, path
        assert c.get("/static/reports.js").status_code == 200


def test_postgres_connections_do_not_jit(client):
    """The visibility predicates push short queries past jit_above_cost; compiling them
    cost more than running them (plan §42)."""
    with client.app.state.db.connect() as con:
        assert con.execute(text("SHOW jit")).scalar() == "off"


def test_request_duckdb_connections_are_limited(client):
    """Per-request DuckDB connections carry the API's limits, not DuckDB's 80 % of RAM."""
    with client.app.state.db.duck() as con:
        assert con.execute("SELECT current_setting('threads')").fetchone()[0] == 2
        limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        assert limit.endswith("MiB") and float(limit.split()[0]) < 1024, limit   # 1GB = 953.6 MiB


def test_freshness(synthetic):
    """Edited since / up to date / deleted, from a fake wiki; and the cache: an "edited since"
    answer is reused until the tracked revision changes, an "up to date" one for the TTL."""
    from datetime import datetime

    calls = []
    wiki = {}

    def lookup(domain, page_id, since, user_agent, contact_email):
        calls.append((domain, page_id, since))
        return wiki.get(page_id)

    settings = Settings(database_url="postgresql+psycopg2://" + DSN.split("://", 1)[1], parquet_dir=synthetic["parquet_dir"],
                        freshness_ttl=0)
    with TestClient(create_app(settings, revision_lookup=lookup, frontend_dir=None)) as c:
        tracked = c.get(f"/api/v2/pages/{D}/{PAGE_A}/freshness")   # the fake wiki has no such page
        assert tracked.status_code == 200
        t = tracked.json()
        assert t["page_missing"] and not t["edited_since"] and calls[-1][:2] == (D, PAGE_A)
        rid, ts = t["tracked_revision_id"], datetime.fromisoformat(t["tracked_timestamp"])

        # edited twice since: newest first, back to the tracked revision
        wiki[PAGE_A] = [(rid + 20, datetime(2030, 1, 2)), (rid + 10, datetime(2030, 1, 1)), (rid, ts)]
        r = c.get(f"/api/v2/pages/{D}/{PAGE_A}/freshness").json()
        assert r["edited_since"] and r["edits_since"] == 2 and r["wiki_revision_id"] == rid + 20 and not r["cached"]
        n = len(calls)
        # kept although the TTL is 0: it stays true until a refresh brings the edits in
        r = c.get(f"/api/v2/pages/{D}/{PAGE_A}/freshness").json()
        assert r["edited_since"] and r["cached"] and len(calls) == n

        # up to date: the wiki's latest is the tracked revision; with TTL 0 it is asked again
        wiki[PAGE_B] = [(9999999, datetime(1990, 1, 1))]
        b = c.get(f"/api/v2/pages/{D}/{PAGE_B}/freshness").json()
        wiki[PAGE_B] = [(b["tracked_revision_id"], datetime.fromisoformat(b["tracked_timestamp"]))]
        n = len(calls)
        b = c.get(f"/api/v2/pages/{D}/{PAGE_B}/freshness").json()
        assert not b["edited_since"] and b["edits_since"] == 0 and len(calls) == n + 1

        assert c.get(f"/api/v2/pages/{D}/999999/freshness").status_code == 404

    def failing(*args, **kwargs):
        import httpx
        raise httpx.ConnectError("blocked")

    with TestClient(create_app(settings, revision_lookup=failing, frontend_dir=None)) as c:
        r = c.get(f"/api/v2/pages/{D}/{PAGE_A}/freshness")
        assert r.status_code == 503 and "latest revision" in r.json()["error"]


# -- a domain that is not a host name never reaches DuckDB --------------------------

def test_non_host_domain_is_unknown_even_with_a_row(client, synthetic):
    """``domains`` holds the host of every cited URL, so a row can carry any text an
    editor put in a link. Such a value is a 404 on every route, before any Parquet path
    or DuckDB statement is built from it."""
    from sqlalchemy import text

    db = client.app.state.db
    planted = "x'y.example"
    with db.engine.begin() as con:
        con.execute(text("INSERT INTO domains (value) VALUES (:v)"), {"v": planted})
    try:
        with db.connect() as con:
            assert db.domain_id(con, planted) is None
            assert db.domain_id(con, "en.wikipedia.org") is not None
        for path in ("sources", "summary", "timeline", "top-sources", "revisions", "citations", "freshness"):
            assert client.get(f"/api/v2/pages/{planted}/101/{path}").status_code == 404, path
        assert client.get("/api/v2/templates/report", params={
            "domain": planted, "template": "Cite book", "parameter_key": "title", "parameter_value": "x"}).status_code == 404
        with pytest.raises(ValueError), db.duck() as duck:
            db.bind(duck, planted, 101, ("revisions",))
    finally:
        with db.engine.begin() as con:
            con.execute(text("DELETE FROM domains WHERE value = :v"), {"v": planted})


def test_duckdb_connection_is_confined_to_the_parquet_directory(client):
    import duckdb

    db = client.app.state.db
    with db.duck() as duck:
        db.bind(duck, "en.wikipedia.org", 101, ("revisions",))
        assert duck.execute("SELECT count(*) FROM revisions WHERE page_id = 101").fetchone()[0] > 0
        for statement in ("SELECT * FROM read_text('/etc/hostname')", "SELECT count(*) FROM glob('/etc/*')",
                          "SET enable_external_access = true", "INSTALL httpfs", "LOAD httpfs"):
            with pytest.raises(duckdb.Error):
                duck.execute(statement).fetchall()


# -- /article asks a wiki for a title only when the database tracks that wiki ---------

def test_article_never_fetches_from_a_host_that_is_not_a_tracked_wiki(synthetic):
    """The host of ``/article?url=`` is the caller's. A host with no row, a host that only
    has a row because a citation links to it, and a host with a port or credentials are
    all a 404 before the resolver (the outbound request) is reached."""
    from sqlalchemy import text

    asked = []

    def recording_resolver(domain, title, user_agent, contact_email):
        asked.append(domain)
        return 202 if title == "Second Page" else None

    settings = Settings(database_url=("postgresql+psycopg2://" + DSN.split("://", 1)[1]), parquet_dir=synthetic["parquet_dir"])
    app = create_app(settings, title_resolver=recording_resolver, frontend_dir=None)
    cited = "cited-only.example"
    with TestClient(app) as c:
        db = c.app.state.db
        with db.engine.begin() as con:
            con.execute(text("INSERT INTO domains (value) VALUES (:v)"), {"v": cited})
        try:
            for host in ("no-row.example", cited, "127.0.0.1:8000", f"user@{D}", f"{D}:8443", "localhost"):
                r = c.get("/api/v2/article", params={"url": f"https://{host}/wiki/Second_Page"})
                assert r.status_code == 404, host
            assert asked == []
            assert c.get("/api/v2/article", params={"url": f"https://{D}/wiki/Second_Page"}).status_code == 200
            assert asked == [D]
        finally:
            with db.engine.begin() as con:
                con.execute(text("DELETE FROM domains WHERE value = :v"), {"v": cited})
