# Proposed Frontend Adaptation

*Revised 2026-09-10 per `claude/decisions_2026-09-10.md`.*

## Overview

The UVA analytics frontend (`src/analytics_service/frontend/`: `index.html` 229 lines, `app.js` 1,070 lines, `styles.css`) is a single-page dashboard making four API calls. Frontend changes are mechanical; the substantive work is the backend query layer (`page_summary.py`, 990 lines), rewritten against the unified model (`proposed_api.md`, `proposed_cache.md`). UVA's `main.py` response models (`PageSummaryResponse`, `TimelinePointResponse`, `TopSourceResponse`, …) are kept and extended, so the JSON shape the frontend sees is UVA's plus new fields.

---

## 1. API base and domain-qualified paths

`app.js` calls bare paths. V2 paths carry `/api/v2` and the domain:

```javascript
const API_BASE = "/api/v2";
let currentDomain = "en.wikipedia.org";

const pagePath = (domain, pageId, tail) =>
  `${API_BASE}/pages/${encodeURIComponent(domain)}/${encodeURIComponent(pageId)}/${tail}`;
```

Call sites (six): `loadPage` internals (~1030 summary, ~1032 timeline, ~1033 top-sources), `formatRelatedPageFacts`' source-usage fetch (~402), and the three `loadPage` callers (~1056, ~1060, ~1068). `/pages/random/summary` becomes `${API_BASE}/pages/random/summary` (optionally `?domain=`).

The page-id input gains a domain field (default `en.wikipedia.org`); the URL hash carries `domain/page_id` so links are shareable.

---

## 2. Site URLs from `domain`

`page_id` is the site-local id, so the existing helpers only need the domain substituted:

```javascript
function formatWikipediaUrlFromPageId(pageId) {
  return `https://${currentDomain}/?curid=${encodeURIComponent(pageId)}`;
}
function formatRevisionUrl(revId) {
  return `https://${currentDomain}/w/index.php?oldid=${encodeURIComponent(revId)}`;
}
function formatRevisionDiffUrl(fromRevId, toRevId) {
  if (!fromRevId) return formatRevisionUrl(toRevId);
  return `https://${currentDomain}/w/index.php?title=Special:Diff&diff=${encodeURIComponent(toRevId)}&oldid=${encodeURIComponent(fromRevId)}`;
}
```

Set `currentDomain = summary.domain` in `renderPage()`. Related-page links in the source-usage list use each page's own `domain` (the endpoint is cross-domain).

---

## 3. Response Shape Adaptation

**3a. `n_revisions_cited`** on source-usage pages: returned by v2; no change.

**3b. `domain` on all responses**: consumed by §1–2.

**3c. `source_label`** on source-usage response: available, unused.

**3d. Timeline — `named_ref_count` semantics change.** UVA's `named_ref_count` was "citations with a ref name". V2 serves `n_self_closing` (reuse events) under the same key. Change the three UI strings that say "named refs" (inspector summary ~176, peak stat label, hover tooltip ~823) to "reuses", and rename the stat element (`timelinePeakNamedRefs` → `timelinePeakReuses`). If the old metric is wanted, it can be added to `page_revision_stats` later as `n_named`.

**3e. Timeline — `high_confidence_count` (new).** Render as an additional series or a tooltip line ("N high-confidence sources").

**3f. Type breakdown** now has six kinds; `formatCitationTypeBreakdownSummary` already iterates whatever it receives. Add display labels for `endnote`, `shorthand`, `external_link`.

---

## 4. Branding

| File | Line | Current | Updated |
|---|---|---|---|
| `index.html` | 6 | `<title>Wikipedia Citation Analytics</title>` | `<title>Wikipedia Citations Database</title>` |
| `index.html` | 15 | eyebrow `UVA Wikipedia Citations Database` | `Wikipedia Citations Database` |
| `index.html` | 16–19 | h1 / hero copy | keep h1; remove "UVA" from copy |

Backend error strings that name UVA tables (`citations_extracted`, `ref_tag_normalized`, `template_normalized`, `wikipedia_pages`) are replaced by unified names (`citation_instances_denorm`, `normalized_citation_parts`, `page_metadata`).

---

## 5. Identifier Badges and Links

Replace the `if / else if` chain (lines 473–488) and the link list (496–523) with data-driven loops over the canonical set:

```javascript
const IDENTIFIERS = [
  { field: "extracted_doi",          label: "DOI",        href: v => `https://doi.org/${encodeURIComponent(v)}` },
  { field: "extracted_isbn",         label: "ISBN",       href: v => `https://openlibrary.org/search?isbn=${encodeURIComponent(v)}` },
  { field: "extracted_pmid",         label: "PMID",       href: v => `https://pubmed.ncbi.nlm.nih.gov/${encodeURIComponent(v)}/` },
  { field: "extracted_pmc",          label: "PMC",        href: v => `https://www.ncbi.nlm.nih.gov/pmc/articles/PMC${encodeURIComponent(v)}/` },
  { field: "extracted_arxiv",        label: "arXiv",      href: v => `https://arxiv.org/abs/${encodeURIComponent(v)}` },
  { field: "extracted_wikidata_qid", label: "Wikidata",   href: v => `https://www.wikidata.org/wiki/${encodeURIComponent(v)}` },
  { field: "extracted_librarybase_id", label: "LibraryBase", href: null },
  { field: "extracted_url",          label: "Link",       href: v => v },
];
```

Badges: one per present identifier (plus the existing verdict badge). Links: `createIdentifierLink(label, value, href ? href(value) : null)` — it already renders a `<span>` when `href` is null. `extracted_pmc` is digits-only (UVA normalizer), hence the `PMC` prefix in the URL.

---

## 6. Backend Query Layer Rewrite

### Table mapping

| UVA query target | Unified | Notes |
|---|---|---|
| `citations_extracted` (summary/timeline aggregates) | `page_summary_cache` (serving) / `page_revision_stats` (timeline) | live aggregation replaced by materialized data |
| `ref_tag_normalized`, `template_normalized` | `normalized_citation_parts` | |
| `wikipedia_pages` | `page_metadata` | keyed `(domain_id, page_id)` |
| `page_source_summary` | `page_source_summary` | + `domain_id`; reliability/verdict via `global_sources` |
| `global_sources` | `global_sources` | |
| `global_source_map` ⋈ `merged_sources` (source_type, page_citation_count) | `page_source_summary.source_type`, `.n_citations` | the 3-hop chain is gone |

### Endpoint → query

- **summary**: one Postgres lookup on `page_summary_cache` ⋈ `page_metadata`. Rebuild path is Stage 7h.
- **timeline**: one DuckDB read of `page_revision_stats` for `domain=…/page_bucket=…` filtered by `page_id`; each row is a point.
- **top-sources**: `page_source_summary` ⋈ `global_sources` ⋈ `page_metadata`, ordered `n_citations DESC, n_pages DESC`.
- **source pages**: `page_source_summary` ⋈ `page_metadata` ⋈ `domains` filtered by `global_source_id`, excluding `(exclude_domain, exclude_page_id)`.

### Engine

Postgres (psycopg / SQLAlchemy) for the three Postgres-only endpoints; the DuckDB pool (`proposed_cache.md` §3) for the timeline and Group 3.

---

## 7. Implementation Sequence

1. Backend: port UVA `main.py` response models; rewrite `page_summary.py` handlers per §6; keep UVA's frontend as the test harness.
2. `API_BASE` + domain-qualified paths; domain input; hash routing.
3. URL helpers on `currentDomain`.
4. Branding.
5. Identifier badges/links.
6. Timeline: "reuses" relabel; `high_confidence_count` series; six-kind breakdown labels.
7. Smoke test against the v2 backend.

---

## Summary of Changes by File

| File | Change | Effort |
|---|---|---|
| `app.js` | `API_BASE`, `pagePath`, domain input/hash, six call sites | Low |
| `app.js` | URL helpers on `currentDomain` | Low |
| `app.js` | data-driven identifier badges/links | Low |
| `app.js` | timeline relabel + `high_confidence_count` + six-kind labels | Low |
| `index.html` | branding, domain field | Low |
| `main.py` | models extended (`domain`, `url`, new identifier fields, `high_confidence_count`, `parts`); error strings | Low |
| `page_summary.py` | full rewrite of the query layer | **High** |
---

## 8. The article page and reports as built (revised 2026-12-10)

The sections above planned the port of UVA's dashboard. The page has since been rebuilt around one article's sources (`index.html`, `app.js`, `article.css`, PR #28). This section records how it behaves now. `apps/frontend/README.md` has the full list of elements.

**Design rule.** Content and interface must read apart:
- **Content:** source titles, wikitext, parameter values. It sits on white, in serif headings, or in code blocks with an accent edge.
- **Interface:** small sans-serif text with an icon. That covers actions (outlined chips), disclosures (toggles with a chevron that turns), dates and counts.
- **Look:** Wikipedia's blues and serif headings, with a site bar and panels on a grey canvas.

**Freshness.**
- After an article loads, the page asks `/freshness` whether the wiki has edits newer than the data.
- If it does, an amber banner under the title says so: "Edited 4 times on Wikipedia since this report was updated. Latest edit 7 Dec 2026; this report covers revisions up to 1 Nov 2026." It links to the diff from the tracked revision to the current one.
- A deleted page gets its own line.
- Up to date, or the wiki unreachable: nothing is shown.

**Lookup.** In the empty URL box, → fills in `https://en.wikipedia.org/wiki/`. Spaces typed or pasted become underscores.

**Two views of the list** (a toggle; `?view=wikitext` in links):
- **By source**: one numbered card per source.
  - The head is tinted: title, byline, key, badges.
  - The body is white: the time-on-page bar, then the source's most recent wikitext, open, with its template parameters expanded. For a current source that is the most recent current form other than a bare `<ref name=… />` reuse; for a removed one, its last wikitext. Every other form is folded under one toggle.
  - When other articles cite the source, a green box names the first three (`/sources/{id}/pages?exclude_…&limit=3`) and links to the full list. Nothing is shown when no other article cites it.
- **By wikitext**: one compact entry per wikitext string in the latest revision (`/pages/{d}/{id}/citations`, most recently seen first).
  - Each entry shows the wikitext, its type, ref name, since when and in how many revisions.
  - Below it: Revisions and Pages links, its template parameters (folded), and the source it was matched to.
  - The sort menu and bar legend do not apply and are hidden. The filter counts stay counts of sources.

**Removed sources** are folded in both views under "Removed from the article (N)". They load on first open. The Removed filter shows them open.

**"Show more"** is a full-width bar with a chevron and the number left.

**Reports** (`reports.html`, `reports.js`):
- They share `article.css`, with a "Back to the article" link when opened from one, and dates as "10 Mar 2006, 11:01" (UTC).
- On "Pages citing this source", the page you came from stays in the list, highlighted, so the count matches the source's. The page-exclusion parameters of `/sources/{id}/pages` are now used only by the article page's three-name preview.
