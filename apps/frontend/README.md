# apps/frontend — the article page and the report pages

Plain HTML, CSS and JavaScript, no build step and no third-party scripts.
`wcd-api` serves this directory at `/` (`/static/…` for the assets) whenever it
exists next to `apps/api`; any static file server works too, as long as
`/api/v2` is reachable on the same origin.

## The article page (`index.html`, `app.js`, `article.css`)

"Look up a Wikipedia article": paste an article URL (any tracked wiki), pick a
random article, or look up by domain and page ID. In the empty URL box, → fills in
`https://en.wikipedia.org/wiki/` so only the title needs typing; spaces typed or
pasted into the box become underscores. Whenever an article loads, the box shows its URL;
it is selected on focus, so typing, pasting or → replaces it. The page then shows, top to
bottom:

* **Freshness**: when the wiki has edits newer than the data
  (`/api/v2/pages/{d}/{id}/freshness`), an amber banner under the title gives
  how many, when the latest was, and a link to the diff since the tracked
  revision. Nothing is shown when the article is up to date or the wiki can't be
  asked.
* **The article**: title, wiki, links to the article and to this report, the
  number of sources cited now and removed, and a strip of edits per year over
  the article's tracked history (from `/timeline`).
* **Sources on this article** (`/api/v2/pages/{d}/{id}/sources`), filtered by
  All / Current / Removed and sorted by time on page, uses, or recently added.
  Each source is a numbered card with a tinted head (what the source is) and a
  white body (where and how it is cited); interface links are chips with icons,
  so they read apart from the wikitext, and "Show more" is a full-width bar at
  the end of each list. A card has:
  * its title (linked to its URL or identifier), its durable `source_key`
    (`doi:…`, `isbn:…`, …; a `part:` content hash when it has no standard
    identifier), author, year and publication, and badges for its kind and
    identifiers ("Not yet identified" when it has neither title nor
    identifier: the wikitext leads the card instead);
  * a bar of its time on the page, on the same timeline as the strip above:
    one segment per stretch on the page (absences under a week are merged),
    a mark where it was converted to short-form citations, a red mark where it
    was removed. Every segment and mark links to that revision's diff;
  * "Added … · removed … · restored … · still cited · N years on the page · N uses
    in the latest revision", each date a diff link (long churn is summarised);
  * the most recent wikitext that cites it, open, with its template parameters
    expanded (**Find matches** on each) and links to the revisions and pages
    with that wikitext. For a current source that is the most recent current
    form other than a bare `<ref name="…" />` reuse; for a removed one, its last
    wikitext. Every other form (full citation, bibliography entry, short form
    (`{{sfn}}`), named reuse, earlier forms) is folded under one toggle, each with
    its dates and uses;
  * when other articles cite the source, a highlighted "Also cited by N other
    articles" box naming the first three and linking to the full list (nothing
    is shown when no other article cites it).

  Removed sources follow in their own folded section, greyed, with their last
  wikitext.
* **By source / By wikitext**: a toggle above the list (`?view=wikitext` in
  links). "By wikitext" drops the source cards for one compact entry per
  wikitext string in the latest revision (`/api/v2/pages/{d}/{id}/citations`,
  most recently seen first): its type, ref name, since when and in how many
  revisions, the wikitext itself, Revisions / Pages links, its template
  parameters (folded) and the source it was matched to. Removed sources list each
  string they were cited with. The source counts in the filters are unchanged.
* **Removed sources are folded** in both views under a "Removed from the article
  (N)" toggle, and load when it is first opened. The Removed filter shows them
  open.
* **Article metrics**: references over time (an inline SVG from `/timeline`),
  the largest changes (diff links), citation types and templates in the latest
  revision, and source kinds (from `/summary`).

Links carry `?domain=…&page_id=…` (plus `status`/`sort` when not the defaults);
`#domain/page_id` and `?url=<article URL>` (where old `/explorer/article?url=`
links redirect) are accepted too.

## Report pages (`reports.html`, `reports.js`, `article.css`)

Served by `wcd-api` at these paths; the script routes on the path:

* `/citations/{sha1}?domain=&page_id=`: every revision containing the citation,
  on one page or (for citations on ≤ 25 pages) every page. Was
  `/explorer/citation/{sha1}/report`.
* `/citations/{sha1}/pages?domain=&page_id=`: the pages citing it, by title,
  the current page highlighted. Was `/explorer/citation/{sha1}/other-articles`.
* `/sources/{global_source_id}/pages?domain=&page_id=`: the pages citing a
  source, most citations first; the page you came from stays in the list,
  highlighted, so the count matches the source's.
* `/templates/report?domain=&template=&parameter_key=&parameter_value=`:
  citations whose template (by name) has that parameter value. Was
  `/explorer/template/{id}/report`.
* `/templates/report?legacy_id=…`: landing page for an old template link whose
  ID could not be translated.

The report pages share the article page's stylesheet (`article.css`): the same
site bar, panels, action chips and "Show more" bar, a "Back to the article" link
when opened from one, and dates as "10 Mar 2006, 11:01" (UTC). The current
page's row is highlighted in both page lists.
