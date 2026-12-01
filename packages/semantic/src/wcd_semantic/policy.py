"""ADDED (wcd): the matching rules wcd applies on top of the vendored matchers, and
the switch that turns them off.

The audit of 2026-11-30 (implementation plan, "Matching: generic titles and
reference works") found two ways the upstream matchers join unrelated citations:

* Stage 6c, Pass 3 compares a template's title with a ref's whole text using
  ``token_set_ratio``, which scores 100 whenever every word of the title occurs
  anywhere in the text. A template titled "Easter Island" or "AC/DC" therefore
  absorbs every ref on the page that mentions those words (NOTICE, deviation 4).
* Reference works: entries of one work (ODNB, Dictionary of Minor Planet Names)
  share the work's ISBN while each has its own DOI, so the ISBN joins them; and
  database entries cited with one author and year ("X at Catalogue of Life",
  OpenStreetMap maps) pass the cross-page title threshold on their shared
  boilerplate and chain into one source (NOTICE, deviation 5).

``UPSTREAM = True`` restores the upstream behaviour exactly; the golden tests run
that way, since their expected output was recorded from the upstream code.
"""
from __future__ import annotations

import re
import unicodedata
from contextlib import contextmanager

from rapidfuzz import fuzz

UPSTREAM = False


@contextmanager
def upstream():
    """Run the vendored matchers with the upstream rules (the golden tests)."""
    global UPSTREAM
    saved, UPSTREAM = UPSTREAM, True
    try:
        yield
    finally:
        UPSTREAM = saved


# --- Stage 6c, Pass 3: does a ref's text cite the template's title? ----------------

# (sub-pass A title alone, B with author >= 60, C with author >= 90) thresholds: the
# template title against the ref's extracted title (token_sort_ratio, symmetric), and
# against the ref's whole text (phrase_score: the title as a phrase, nearly verbatim)
TITLE_TO_TITLE = (85, 80, 70)
TITLE_IN_TEXT = (90, 80, 70)
# a title-only match (no author agreement) needs this many distinctive words in the title,
# or TITLE_WITH_YEAR_MIN_WORDS when both sides have years and they agree
TITLE_ONLY_MIN_WORDS = 4
TITLE_WITH_YEAR_MIN_WORDS = 3
# two years further apart than this mean two different works (an edition, an online
# date, a report published the year after next: ±2)
YEAR_TOLERANCE = 2
# below this similarity two known author keys are different people
AUTHOR_CONFLICT_BELOW = 50
# a title word counts as present in a text with this close a spelling (a typo)
WORD_TYPO_SIMILARITY = 85

_STOPWORDS = frozenset("""
a an the and or of in on at to for from by with as is are was were be its it this that these those
de la le les des du el los las y e et der die das und von zu im al il di da do dos del
""".split())
_WORD_RE = re.compile(r"\w+", re.UNICODE)


def fold(s) -> str:
    """Lower-case, strip accents, keep word characters separated by single spaces."""
    s = unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode().lower()
    return " ".join(_WORD_RE.findall(s))


def distinctive_words(s) -> list[str]:
    """The words of a title that can tell it apart: not stopwords, at least three
    characters ("II", "AC", "DC" are not enough to identify a work)."""
    return [w for w in fold(s).split() if len(w) >= 3 and w not in _STOPWORDS]


def phrase_score(title, text) -> float:
    """How well ``title`` occurs as a phrase in ``text`` (0–100): the best alignment
    of the whole title against a window of the text, so every title word has to be
    there, in order. (Upstream's token_set_ratio scored only the shared words.)"""
    return phrase_score_folded(fold(title), fold(text))


def phrase_score_folded(t: str, x: str) -> float:
    """``phrase_score`` of two strings already passed through ``fold``. A distinctive
    title word missing from the text makes it 0: "Oxford Dictionary of the Christian
    Church" aligns at 90 with "Oxford History of the Christian Church"."""
    if not t or not x:
        return 0.0
    score = fuzz.partial_ratio(t, x) if len(t) <= len(x) else fuzz.ratio(t, x)
    if score >= min(TITLE_IN_TEXT):
        words = set(x.split())
        for w in distinctive_words(t):
            if w not in words and all(fuzz.ratio(w, v) < WORD_TYPO_SIMILARITY for v in words):
                return 0.0
    return score


def year_of(v):
    m = re.search(r"\b(1[5-9]\d\d|20\d\d)\b", str(v or ""))
    return int(m.group(1)) if m else None


def agreeing_years(a, b) -> bool:
    ya, yb = year_of(a), year_of(b)
    return ya is not None and yb is not None and abs(ya - yb) <= YEAR_TOLERANCE


def conflicting_years(a, b) -> bool:
    ya, yb = year_of(a), year_of(b)
    return ya is not None and yb is not None and abs(ya - yb) > YEAR_TOLERANCE


def conflicting_authors(a, b) -> bool:
    a, b = fold(a), fold(b)
    return bool(a and b) and fuzz.ratio(a, b) < AUTHOR_CONFLICT_BELOW


_ARCHIVE_RE = re.compile(r"^https?://(?:web\.)?archive\.(?:org|today|is|ph)/(?:web/)?[^/]*/(?=https?://)", re.I)
_HOST_RE = re.compile(r"^(?:[a-z][a-z0-9+.-]*:)?//([^/?#:]+)", re.I)
_SECOND_LEVEL = frozenset("co com net org gov edu ac or ne go gob mil nic".split())


def site(url):
    """The registrable domain of a URL ("books.google.com" -> "google.com",
    "news.bbc.co.uk" -> "bbc.co.uk"), looking through a web-archive wrapper."""
    if not isinstance(url, str) or not url:
        return None
    m = _HOST_RE.match(_ARCHIVE_RE.sub("", url.strip()))
    if not m:
        return None
    labels = m.group(1).lower().rstrip(".").split(".")
    if len(labels) >= 3 and len(labels[-1]) == 2 and labels[-2] in _SECOND_LEVEL:
        return ".".join(labels[-3:])
    return ".".join(labels[-2:])


def conflicting_urls(a, b) -> bool:
    """Two links to different websites cite different things (a cover version on
    YouTube is not the song's Amazon page)."""
    sa, sb = site(a), site(b)
    return bool(sa and sb) and sa != sb


# --- reference works: an ISBN shared by entries with their own DOIs ------------------

def ident(v):
    """An identifier value, or None for a missing one (None, NaN, "")."""
    return v if isinstance(v, str) and v else None


def isbn_union_members(members: list, doi_of) -> list:
    """The members of one ISBN group that the ISBN may join. When the group carries
    two or more different DOIs, the ISBN names a container (a dictionary, an edited
    volume) whose entries are told apart by their DOIs: the DOI pass joins each
    entry's citations, and the ISBN joins only the members without a DOI."""
    if UPSTREAM:
        return members
    dois = {d for d in (doi_of(m) for m in members) if d}
    if len(dois) < 2:
        return members
    return [m for m in members if not doi_of(m)]


# --- Stage 6d, author+year: database entries that differ in one word -----------------

DISTINCT_WORD_SIMILARITY = 80


def distinct_entries(ta: str, tb: str) -> bool:
    """True when each title has a word the other lacks and that word has no close
    spelling on the other side: "Ablabera advena at Catalogue of Life" and "Ablabera
    amoena at Catalogue of Life", "Khoy County" and "Maku County", "Volume 2" and
    "Volume 3" are different entries however similar the rest. A title that only
    adds words to the other ("Merry Christmas II You" / "… Mariah Carey Island") or
    differs by a typo is not."""
    if ta == tb:                                   # most pairs over the threshold (147M on enwiki)
        return False
    wa, wb = set(fold(ta).split()), set(fold(tb).split())
    only_a, only_b = wa - wb, wb - wa
    if not only_a or not only_b:
        return False
    def unmatched(xs, ys):
        return any(all(fuzz.ratio(x, y) < DISTINCT_WORD_SIMILARITY for y in ys) for x in xs)
    return unmatched(only_a, only_b) or unmatched(only_b, only_a)


# --- Stage 6d: which member names a global source ------------------------------------

def title_key(title):
    """Titles that count as the same title when members vote for the label."""
    return fold(title) or None


def title_votes(titles) -> dict:
    votes: dict = {}
    for t in titles:
        k = title_key(t)
        if k:
            votes[k] = votes.get(k, 0) + 1
    return votes


def canonical_key(id_priority: tuple, title, votes: dict) -> tuple:
    """Upstream ranks members by (identifier tier, citations); this puts the number of
    members sharing the member's title between the two."""
    tier, citations = id_priority
    return (tier, votes.get(title_key(title), 0), citations)
