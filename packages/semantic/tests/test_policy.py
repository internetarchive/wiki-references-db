"""wcd's matching rules over upstream (wcd_semantic.policy; NOTICE deviations 4 and 5),
on cases from the 2026-11-30 audit of enwiki: each rule stops the join it is for,
keeps the joins it should, and ``policy.upstream()`` gives back upstream's result."""
from __future__ import annotations

import pandas as pd

from wcd_semantic import match_global, match_reftag, match_template, merge_types, policy


def _rt(sid, text, **kw):
    return {**{k: None for k in merge_types.RT_COLUMNS}, "source_id": sid, "canonical_sha1": sid.ljust(40, "0"),
            "n_citations": 1, "match_type": "singleton", "norm_content": text, **kw}


def _tm(sid, title, **kw):
    return {**{k: None for k in merge_types.TM_COLUMNS}, "source_id": sid, "canonical_sha1": sid.ljust(40, "1"),
            "n_citations": 1, "match_type": "singleton", "title": title, **kw}


def _partners(rt_rows, tm_rows):
    """ref-tag source id -> the template source it merged with (None: none)."""
    rt, tm = merge_types.prepare_sources(pd.DataFrame(rt_rows), pd.DataFrame(tm_rows))
    out = {}
    for m in merge_types.merge_page(rt, tm, 1).to_dict("records"):
        for r in m["rt_source_ids"]:
            out[r] = m["tm_source_ids"][0] if m["tm_source_ids"] else None
    return out


# --- 6c, Pass 3 (NOTICE 4) ------------------------------------------------------------

EASTER = [_tm("gvp", "Easter Island"),
          _tm("hunt", "Rethinking the Fall of Easter Island", author_key="hunt", year="2006")]
REFS = [
    _rt("photos", "[http://www.flickr.com/photos/x Some more Easter Island photos]"),
    _rt("note", "Heyerdahl claimed that the two islands would be about the same size; in reality Easter Island is more than four times bigger"),
    _rt("hunt-prose", "″Rethinking the Fall of Easter Island″, American Scientist website, September 2006"),
]


def test_a_short_title_no_longer_absorbs_every_ref_that_mentions_it():
    got = _partners(REFS, EASTER)
    assert got["photos"] is None and got["note"] is None
    assert got["hunt-prose"] == "hunt"             # a specific title, verbatim in the ref
    with policy.upstream():
        up = _partners(REFS, EASTER)
    assert up["photos"] == "gvp" and up["note"] == "gvp"


def test_a_short_title_still_matches_with_the_author():
    tm = [_tm("ware", "The Orthodox Church", author_key="ware", year="1993")]
    rt = [_rt("w", "Ware, Timothy. The Orthodox Church. Penguin, 1993, p. 52", author_key="ware", year="1993"),
          _rt("x", "On the Orthodox Church in Russia, see the 1993 census")]
    assert _partners(rt, tm) == {"w": "ware", "x": None}


def test_shared_words_are_not_a_title_match():
    # title to title: upstream's token_set_ratio scored the subset 100
    tm = [_tm("steil", "The Marshall Plan", author_key="steil", year="2019")]
    rt = [_rt("gimbel", "Gimbel, John, The origins of the Marshall plan (Stanford, 1976)",
              ref_title="The origins of the Marshall plan")]
    assert _partners(rt, tm) == {"gimbel": None}
    with policy.upstream():
        assert _partners(rt, tm) == {"gimbel": "steil"}


def test_different_authors_or_years_are_different_works():
    tm = [_tm("ross24", "The First Song of Christmas", author_key="ross", year="2024"),
          _tm("steil", "The Origins of the Cold War in Europe", author_key="steil", year="2019")]
    rt = [_rt("ross20", "Ross, Sean (2020). What I Learned from Scheduling Christmas Music", author_key="ross",
              year="2020", year_reliable=True),
          _rt("other", "Leffler. The Origins of the Cold War in Europe. 2019", author_key="leffler", year="2019",
              year_reliable=True)]
    assert _partners(rt, tm) == {"ross20": None, "other": None}
    with policy.upstream():
        assert _partners(rt, tm)["ross20"] == "ross24"


def test_an_unreliable_year_does_not_veto():
    # the year in a prose ref can be the subject's ("…'The Time to Act Is Now', NYT, 1941")
    tm = [_tm("k", "Fateful Choices", author_key="kershaw", year="2007")]
    rt = [_rt("r", "Kershaw, Ian. Fateful Choices, pp.66–69. See also The New York Times, Jun 24, 1941.",
              author_key="kershaw", year="1941", year_reliable=False)]
    assert _partners(rt, tm) == {"r": "k"}


# --- reference works: an ISBN shared by entries with their own DOIs (NOTICE 5) ------------

ODNB = "9780198614128"


def _reftag_df(rows):
    base = {k: None for k in match_reftag.INPUT_COLUMNS}
    return pd.DataFrame([{**base, "n_revisions": 1, **r} for r in rows])


def _groups(sources_map, key="source_id"):
    g = {}
    for r in sources_map.to_dict("records"):
        g.setdefault(r[key], set()).add(r["content_sha1"][:1])
    return sorted("".join(sorted(v)) for v in g.values())


def test_isbn_does_not_join_entries_with_their_own_dois_per_page():
    rows = [
        {"content_sha1": "a" * 40, "content": "Bennett", "norm_content": "Bennett", "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/30807"},
        {"content_sha1": "b" * 40, "content": "Bennett 2", "norm_content": "Bennett 2", "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/30807"},
        {"content_sha1": "c" * 40, "content": "Norman", "norm_content": "Norman", "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/90000380321"},
        {"content_sha1": "d" * 40, "content": "ODNB", "norm_content": "ODNB", "extracted_isbn": ODNB},
        {"content_sha1": "e" * 40, "content": "ODNB again", "norm_content": "ODNB again", "extracted_isbn": ODNB},
    ]
    _, cmap, _ = match_reftag.match_page(_reftag_df(rows), 1, fuzzy_threshold=101)
    assert _groups(cmap) == ["ab", "c", "de"]          # one source per entry; the bare citations together
    with policy.upstream():
        _, cmap, _ = match_reftag.match_page(_reftag_df(rows), 1, fuzzy_threshold=101)
    assert _groups(cmap) == ["abcde"]

    base = {k: None for k in match_template.INPUT_COLUMNS}
    tm = pd.DataFrame([{**base, "n_revisions": 1, "raw_content": r["content"], "template_name": "cite odnb", **r}
                       for r in rows])
    _, tmap, _ = match_template.match_page(tm, 1)
    assert _groups(tmap) == ["ab", "c", "de"]


def test_isbn_with_one_doi_still_joins():
    rows = [
        {"content_sha1": "a" * 40, "content": "x", "norm_content": "x", "extracted_isbn": "9780000000001", "extracted_doi": "10.1/x"},
        {"content_sha1": "b" * 40, "content": "y", "norm_content": "y", "extracted_isbn": "9780000000001"},
    ]
    _, cmap, _ = match_reftag.match_page(_reftag_df(rows), 1, fuzzy_threshold=101)
    assert _groups(cmap) == ["ab"]


def test_cross_type_isbn_rule():
    rt = [_rt("r1", "Norman entry", extracted_isbn=ODNB, extracted_doi="10.1093/ref:odnb/1"),
          _rt("r2", "the ODNB", extracted_isbn=ODNB)]
    tm = [_tm("t1", "Bennett, Jack Arthur Walter", extracted_isbn=ODNB, extracted_doi="10.1093/ref:odnb/2"),
          _tm("t2", "Oxford Dictionary of National Biography", extracted_isbn=ODNB)]
    assert _partners(rt, tm) == {"r1": None, "r2": "t2"}


def _gm(rows):
    base = {k: None for k in match_global.INPUT_COLUMNS}
    return pd.DataFrame([{**base, "n_total_citations": 1, "match_type": "unmerged", "source_type": "template",
                          "id_tier": 1, "year_reliable": True, **r} for r in rows])


def _components(gm):
    return sorted(sorted(g["merged_source_id"]) for _, g in gm.groupby("global_source_id"))


def test_cross_page_isbn_rule():
    df = _gm([{"merged_source_id": "m1", "page_id": 1, "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/1"},
              {"merged_source_id": "m2", "page_id": 2, "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/1"},
              {"merged_source_id": "m3", "page_id": 3, "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/2"},
              {"merged_source_id": "m4", "page_id": 4, "extracted_isbn": ODNB},
              {"merged_source_id": "m5", "page_id": 5, "extracted_isbn": ODNB}])
    _, gm, _ = match_global.match_global(df)
    assert _components(gm) == [["m1", "m2"], ["m3"], ["m4", "m5"]]


# --- 6d author+year: database entries (NOTICE 5) --------------------------------------

def test_distinct_entries():
    assert policy.distinct_entries("Ablabera advena at Catalogue of Life", "Ablabera amoena at Catalogue of Life")
    assert policy.distinct_entries("Khoy County", "Maku County")
    assert policy.distinct_entries("Annual Report Volume 2", "Annual Report Volume 3")
    assert not policy.distinct_entries("Merry Christmas II You", "Merry Christmas II You Mariah Carey Island")
    assert not policy.distinct_entries("Glass Animals' 'Heat Waves' Completes Record Run",
                                       "Glass Animals’ ‘Heat Waves’ Completes Record Run")
    assert not policy.distinct_entries("History of Colombia", "History of Columbia")     # a typo


def test_cross_page_author_year_keeps_database_entries_apart():
    rows = [{"merged_source_id": f"m{i}", "page_id": i, "author_key": "schoolmeesters", "year": "2025", "title": t,
             "id_tier": 0}
            for i, t in enumerate(["Ablabera advena at Catalogue of Life", "Ablabera amoena at Catalogue of Life",
                                   "Ablabera advena at Catalogue of Life"])]
    _, gm, _ = match_global.match_global(_gm(rows))
    assert _components(gm) == [["m0", "m2"], ["m1"]]
    with policy.upstream():
        _, gm, _ = match_global.match_global(_gm(rows))
    assert _components(gm) == [["m0", "m1", "m2"]]


# --- 6d label (NOTICE 5) -----------------------------------------------------------------

def test_a_reference_work_is_named_by_the_title_its_members_share():
    larkin = "9780857125958"
    rows = [{"merged_source_id": "m0", "page_id": 1, "extracted_isbn": larkin, "title": "blink-182", "n_total_citations": 9}]
    rows += [{"merged_source_id": f"m{i}", "page_id": i + 1, "extracted_isbn": larkin,
              "title": "The Encyclopedia of Popular Music"} for i in range(1, 4)]
    gs, _, _ = match_global.match_global(_gm(rows))
    assert len(gs) == 1 and gs.iloc[0]["title"] == "The Encyclopedia of Popular Music"
    with policy.upstream():
        gs, _, _ = match_global.match_global(_gm(rows))
    assert gs.iloc[0]["title"] == "blink-182"          # upstream: the most-cited member


def test_a_long_title_has_to_occur_whole():
    # shares "Chilean miracle" with the title, not the title
    tm = [_tm("r", "The Political Economy of the Chilean Miracle", author_key="richards", year="1997")]
    rt = [_rt("x", "Edwards, S. Economic policy and the record of the Chilean miracle under the Chicago boys")]
    assert _partners(rt, tm) == {"x": None}
    with policy.upstream():
        assert _partners(rt, tm) == {"x": "r"}


def test_a_reliable_year_far_apart_vetoes_even_a_verbatim_title():
    tm = [_tm("f68", "The Role of Monetary Policy", author_key="friedman", year="1968")]
    rt = [_rt("f86", "Friedman, M. (1986). The Role of Monetary Policy, a reconsideration", author_key="friedman",
              year="1986", year_reliable=True),
          _rt("f70", "Friedman, M. (1970). The Role of Monetary Policy. AER", author_key="friedman",
              year="1970", year_reliable=True)]
    assert _partners(rt, tm) == {"f86": None, "f70": "f68"}      # ±2 years: an edition, a late report


def test_missing_dois_as_nan_count_as_missing():
    nan = float("nan")
    df = _gm([{"merged_source_id": "m1", "page_id": 1, "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/1"},
              {"merged_source_id": "m3", "page_id": 3, "extracted_isbn": ODNB, "extracted_doi": "10.1093/ref:odnb/2"},
              {"merged_source_id": "m4", "page_id": 4, "extracted_isbn": ODNB, "extracted_doi": nan},
              {"merged_source_id": "m5", "page_id": 5, "extracted_isbn": ODNB, "extracted_doi": nan}])
    _, gm, _ = match_global.match_global(df)
    assert _components(gm) == [["m1"], ["m3"], ["m4", "m5"]]


def test_a_link_to_another_website_is_another_source():
    tm = [_tm("amz", "All I Want for Christmas Is You", extracted_url="https://www.amazon.com/Want-Christmas/dp/B000")]
    rt = [_rt("cover", "[http://www.chartsinfrance.net/x Sonia Lacen covered All I Want For Christmas Is You]",
              extracted_url="https://www.chartsinfrance.net/x"),
          _rt("arch", "[https://web.archive.org/web/2010/http://www.amazon.com/dp/B000 All I Want for Christmas Is You]",
              extracted_url="https://web.archive.org/web/2010/http://www.amazon.com/dp/B000")]
    assert _partners(rt, tm) == {"cover": None, "arch": "amz"}     # an archived copy is the same site
    assert policy.site("http://news.bbc.co.uk/a") == "bbc.co.uk" and policy.site("https://books.google.com/x") == "google.com"


def test_every_distinctive_title_word_has_to_be_there():
    tm = [_tm("odcc", "Oxford Dictionary of the Christian Church", year="2005")]
    rt = [_rt("chadwick", "East and West: The Making of a Rift in the Church by Henry Chadwick "
                          "(Oxford History of the Christian Church, 2005)"),
          _rt("odcc-prose", "Cross, F. L., ed. Oxford dictionnary of the Christian Church, 2005")]   # a typo is fine
    assert _partners(rt, tm) == {"chadwick": None, "odcc-prose": "odcc"}


def test_three_words_and_agreeing_years_are_enough():
    tm = [_tm("n", "Truman and the Hiroshima Cult", author_key="newman", year="1995")]
    rt = [_rt("cite", "{{cite book | last = Newman | year = 1995 | title = Truman and the Hiroshima Cult }}",
              year="1995", year_reliable=True),
          _rt("noyear", "On Truman and the Hiroshima Cult, see the debate below")]
    assert _partners(rt, tm) == {"cite": "n", "noyear": None}
