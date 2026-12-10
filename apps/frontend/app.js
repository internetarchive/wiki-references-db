// The article page: look up an article, then every source it has cited (with its time on the
// page and the wikitext that cites it), and the article's citation metrics. Data:
//   /api/v2/article?url=            URL → (domain, page_id)
//   /api/v2/pages/{d}/{id}/summary   title, latest revision's composition
//   /api/v2/pages/{d}/{id}/timeline  one point per revision (edits per year, references over time)
//   /api/v2/pages/{d}/{id}/sources   sources with intervals, events and wikitext forms
// The page builds its DOM with createElement/textContent only (no HTML strings).
const API_BASE = "/api/v2";
const DEFAULT_DOMAIN = "en.wikipedia.org";
const PAGE_SIZE = { current: 10, removed: 5, wikitext: 25 };
const WIKI_PREFIX = "https://en.wikipedia.org/wiki/";
const CITED_BY_PREVIEW = 3;

const pagePath = (domain, pageId, tail) =>
  `${API_BASE}/pages/${encodeURIComponent(domain)}/${encodeURIComponent(pageId)}/${tail}`;

// the canonical identifier set, in display order (proposed_frontend.md §5)
const IDENTIFIERS = [
  { field: "extracted_doi", label: "DOI", href: (v) => `https://doi.org/${encodeURIComponent(v)}` },
  { field: "extracted_isbn", label: "ISBN", href: (v) => `https://openlibrary.org/search?isbn=${encodeURIComponent(v)}` },
  { field: "extracted_pmid", label: "PMID", href: (v) => `https://pubmed.ncbi.nlm.nih.gov/${encodeURIComponent(v)}/` },
  { field: "extracted_pmc", label: "PMC", href: (v) => `https://www.ncbi.nlm.nih.gov/pmc/articles/PMC${encodeURIComponent(v)}/` },
  { field: "extracted_arxiv", label: "arXiv", href: (v) => `https://arxiv.org/abs/${encodeURIComponent(v)}` },
  { field: "extracted_wikidata_qid", label: "Wikidata", href: (v) => `https://www.wikidata.org/wiki/${encodeURIComponent(v)}` },
  { field: "extracted_librarybase_id", label: "LibraryBase", href: null },
  { field: "extracted_url", label: "URL", href: (v) => v },
];

const CITATION_TYPE_LABELS = {
  template: "Template",
  shorthand: "Short form",
  ref_tag: "Plain text",
  bare_url: "Bare URL",
  endnote: "Endnote",
  external_link: "External link",
};

const $ = (id) => document.getElementById(id);

const state = {
  domain: null,
  pageId: null,
  status: "all",
  sort: "longest",
  prefilled: null,      // the URL the box was filled with for the article on view
  view: "sources",      // "sources": one card per source; "wikitext": one entry per wikitext string
  removedOpen: false,   // the removed section is folded until opened
  span: null, // [first, latest] Date of the page's revisions: the bars' shared timeline
  lists: { current: { offset: 0, total: 0, shown: 0, token: 0 }, removed: { offset: 0, total: 0, shown: 0, token: 0, loaded: false } },
};

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") node.className = v;
    else if (k === "text") node.textContent = v;
    else if (k === "style") node.setAttribute("style", v);
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat()) {
    if (c === null || c === undefined || c === false) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return node;
}

function link(text, href, { external = false, cls = null, title = null } = {}) {
  return el("a", { href, class: cls, title, target: external ? "_blank" : null, rel: external ? "noreferrer" : null, text });
}

// stroke icons (24×24, currentColor), drawn inline so the page needs no icon font or image
const ICONS = {
  chevron: "M6 9l6 6 6-6",
  external: "M14 4h6v6M20 4l-9 9M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5",
  history: "M3 12a9 9 0 1 0 2.6-6.4M3 4v5h5M12 7v5l3 2",
  pages: "M8 3h7l5 5v11a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2zM15 3v5h5M9 13h7M9 17h5",
  search: "M11 4a7 7 0 1 0 0 14 7 7 0 1 0 0-14zM20 20l-4-4",
  articles: "M4 5h7v14H4zM13 5h7v6h-7zM13 13h7v6h-7z",
  arrow: "M5 12h14M13 6l6 6-6 6",
  pencil: "M4 20h4L19 9l-4-4L4 16v4zM14 6l4 4",
};

function icon(name, cls = "icon") {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("class", cls);
  svg.setAttribute("aria-hidden", "true");
  const path = document.createElementNS(ns, "path");
  path.setAttribute("d", ICONS[name]);
  svg.append(path);
  return svg;
}

// a link that is part of the interface (not the content): an icon and a label
function action(text, href, iconName, { title = null, external = false } = {}) {
  const a = link("", href, { cls: "action", title, external });
  a.append(icon(iconName), el("span", { text }));
  return a;
}

const fmtInt = (n) => new Intl.NumberFormat("en").format(Number(n || 0));
const toDate = (v) => (v ? new Date(/[zZ]|[+-]\d\d:?\d\d$/.test(v) ? v : `${v}Z`) : null);
const fmtMonth = (v) => (v ? toDate(v).toLocaleDateString("en-GB", { month: "short", year: "numeric", timeZone: "UTC" }) : "–");
const fmtDay = (v) =>
  v ? toDate(v).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" }) : "–";

function fmtDuration(days) {
  if (days >= 365 * 1.5) return `${Math.round(days / 365.25)} years`;
  if (days >= 330) return "1 year";
  if (days >= 45) return `${Math.round(days / 30.4)} months`;
  if (days >= 1.5) return `${Math.round(days)} days`;
  return "less than a day";
}

const plural = (n, word, words = `${word}s`) => `${fmtInt(n)} ${Number(n) === 1 ? word : words}`;

function diffUrl(revisionId) {
  return `https://${state.domain}/w/index.php?diff=prev&oldid=${encodeURIComponent(revisionId)}`;
}

function setStatus(message, isError = false) {
  $("status").textContent = message || "";
  $("status").classList.toggle("is-error", Boolean(isError));
}

async function fetchJson(url) {
  const response = await fetch(url, { headers: { Accept: "application/json" } });
  if (!response.ok) {
    let detail = `Request failed (${response.status}).`;
    try {
      const body = await response.json();
      if (typeof body.error === "string") detail = body.error;
      else if (typeof body.detail === "string") detail = body.detail;
      else if (Array.isArray(body.detail) && body.detail[0]?.msg) detail = body.detail[0].msg;
    } catch (_) {
      // keep the generic message
    }
    throw new Error(detail);
  }
  return response.json();
}

function reportUrl(params) {
  const url = new URL(window.location.href);
  url.search = new URLSearchParams(params).toString();
  url.hash = "";
  return `${url.pathname}${url.search}`;
}

// position of a timestamp on the page's timeline, in percent
function pct(value) {
  if (!state.span || !value) return 0;
  const [a, b] = state.span;
  const t = toDate(value).getTime();
  if (b <= a) return 0;
  return Math.max(0, Math.min(100, ((t - a) / (b - a)) * 100));
}

// ---------------------------------------------------------------------------
// loading an article
// ---------------------------------------------------------------------------

async function lookUpUrl(articleUrl) {
  setStatus(`Looking up ${articleUrl}…`);
  try {
    const article = await fetchJson(`${API_BASE}/article?url=${encodeURIComponent(articleUrl)}`);
    await loadArticle(article.domain, article.page_id);
  } catch (error) {
    setStatus(error.message || "That article could not be found.", true);
  }
}

async function loadRandom() {
  setStatus("Picking a random article…");
  try {
    const summary = await fetchJson(`${API_BASE}/pages/random/summary`);
    await loadArticle(summary.domain, summary.page_id);
  } catch (error) {
    setStatus(error.message || "No random article is available.", true);
  }
}

async function loadArticle(domain, pageId) {
  state.domain = domain;
  state.pageId = String(pageId);
  setStatus(`Loading page ${pageId} on ${domain}…`);
  let summary;
  let timeline;
  try {
    [summary, timeline] = await Promise.all([
      fetchJson(pagePath(domain, pageId, "summary")),
      fetchJson(pagePath(domain, pageId, "timeline")),
    ]);
  } catch (error) {
    setStatus(error.message || "Unable to load that article.", true);
    return;
  }
  const first = toDate(summary.first_revision_timestamp);
  const latest = toDate(summary.latest_revision_timestamp);
  state.span = first && latest ? [first.getTime(), latest.getTime()] : null;

  renderHeader(summary);
  checkFreshness(domain, state.pageId);
  renderStrip(summary, timeline);
  renderMetrics(summary, timeline);
  $("article").classList.remove("hidden");
  document.title = `${summary.page_title || `Page ${pageId}`} · Wikipedia Citations Database`;
  window.history.replaceState({}, "", reportUrl({ domain, page_id: state.pageId, ...extraParams() }));
  setStatus("");
  state.lists.removed.loaded = false;
  applyFilter();   // loads the removed list too, if its section is open
  await Promise.all([loadSources("current", false), state.view === "wikitext" ? loadCounts() : null]);
}

// the counts of sources (the header and the filters): the source list carries them; the
// wikitext view asks for them on their own
async function loadCounts() {
  try {
    const result = await fetchJson(`${pagePath(state.domain, state.pageId, "sources")}?status=removed&limit=1`);
    renderCounts(result.counts);
  } catch (_) {
    // the counts stay "–"
  }
}

function extraParams() {
  const out = {};
  if (state.status !== "all") out.status = state.status;
  if (state.sort !== "longest") out.sort = state.sort;
  if (state.view !== "sources") out.view = state.view;
  return out;
}

// ---------------------------------------------------------------------------
// freshness: has the article been edited on the wiki since the data was refreshed?
// ---------------------------------------------------------------------------

async function checkFreshness(domain, pageId) {
  const box = $("freshness");
  box.classList.add("hidden");
  box.replaceChildren();
  let f;
  try {
    f = await fetchJson(pagePath(domain, pageId, "freshness"));
  } catch (_) {
    return;   // the wiki could not be asked: say nothing rather than guess
  }
  if (state.domain !== domain || state.pageId !== String(pageId)) return;   // another article since
  if (f.page_missing) {
    box.append(icon("pencil"), el("span", {},
      el("strong", { text: "This page no longer exists on the wiki. " }),
      `The report covers its history up to ${fmtDay(f.tracked_timestamp)}.`));
  } else if (f.edited_since) {
    const n = f.edits_since_more ? `more than ${fmtInt(f.edits_since)} times` : plural(f.edits_since, "time");
    box.append(icon("pencil"), el("span", {},
      el("strong", { text: `Edited ${n} on Wikipedia since this report was updated. ` }),
      `Latest edit ${fmtDay(f.wiki_timestamp)}; this report covers revisions up to ${fmtDay(f.tracked_timestamp)}.`),
      action("See the changes", `https://${domain}/w/index.php?${new URLSearchParams({ diff: "cur", oldid: String(f.tracked_revision_id) })}`,
        "external", { external: true }));
  } else {
    return;
  }
  box.classList.remove("hidden");
}

// ---------------------------------------------------------------------------
// header and history strip
// ---------------------------------------------------------------------------

function renderHeader(summary) {
  $("article-title").textContent = summary.page_title ? summary.page_title.replaceAll("_", " ") : `Page ${summary.page_id}`;
  $("article-domain").textContent = summary.domain;
  $("wiki-link").href = summary.url || `https://${summary.domain}/?curid=${summary.page_id}`;
  $("count-current").textContent = "–";
  $("count-removed").textContent = "–";
  prefillUrl(summary);
}

// the URL box always shows the article being viewed (a typed URL is replaced by its clean form)
function articleUrl(summary) {
  if (!summary.page_title) return summary.url || `https://${summary.domain}/?curid=${summary.page_id}`;
  // readable like the wiki's own links: underscores, and only "%" and "?" escaped
  const title = summary.page_title.replaceAll(" ", "_").replace(/[%?]/g, (c) => encodeURIComponent(c));
  return `https://${summary.domain}/wiki/${title}`;
}

function prefillUrl(summary) {
  const input = $("article-url");
  input.value = articleUrl(summary);
  state.prefilled = input.value;
}

function renderStrip(summary, timeline) {
  $("revision-count").textContent = plural(summary.revision_count, "revision");
  $("first-seen").textContent = fmtDay(summary.first_revision_timestamp);
  $("latest-seen").textContent = fmtDay(summary.latest_revision_timestamp);
  const points = timeline.points || [];
  const bars = $("year-bars");
  const axis = $("year-axis");
  bars.replaceChildren();
  axis.replaceChildren();
  if (!points.length) return;
  const years = points.map((p) => toDate(p.timestamp).getUTCFullYear());
  const y0 = Math.min(...years);
  const y1 = Math.max(...years);
  const counts = new Array(y1 - y0 + 1).fill(0);
  years.forEach((y) => (counts[y - y0] += 1));
  const peak = Math.max(...counts);
  counts.forEach((n, i) => {
    bars.append(el("span", { style: `height: ${Math.max(1, (n / peak) * 40)}px`, title: `${y0 + i}: ${plural(n, "edit")}` }));
  });
  // year labels at the bars' centres, about six of them, and "now" at the end
  const nYears = counts.length;
  const step = Math.max(1, Math.ceil(nYears / 6));
  for (let i = 0; i < nYears; i += step) {
    axis.append(el("span", { style: `left: ${((i + 0.5) / nYears) * 100}%`, text: String(y0 + i) }));
  }
  axis.append(el("span", { class: "is-end", style: "left: 100%", text: "now" }));
}

// ---------------------------------------------------------------------------
// sources
// ---------------------------------------------------------------------------

function applyFilter() {
  const wikitext = state.view === "wikitext";
  document.querySelectorAll(".filter").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.status === state.status)));
  document.querySelectorAll(".view").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.view === state.view)));
  $("sources-title").textContent = wikitext ? "Wikitext on this article" : "Sources on this article";
  if (wikitext) {
    $("sources-desc").textContent = "Each wikitext string that cites something, as it is written on the page, most recently seen first.";
  } else {
    $("sources-desc").textContent = "Each source with the wikitext that cites it and its time on the page. Bars share the timeline above.";
  }
  $("legend").classList.toggle("hidden", wikitext);
  $("current-block").classList.toggle("hidden", state.status === "removed");
  $("removed-block").classList.toggle("hidden", state.status === "current");
  // the sort menu orders current sources; removed ones are always by how long they lasted, and
  // the wikitext view lists strings most recently seen first
  $("sort").value = state.sort;
  const noSort = state.status === "removed" || wikitext;
  $("sort").classList.toggle("hidden", noSort);
  $("sort-label").classList.toggle("hidden", noSort);
  // removed sources are folded unless opened, or unless they are all that is shown
  const open = state.removedOpen || state.status === "removed";
  $("removed-body").classList.toggle("hidden", !open);
  $("removed-summary").classList.toggle("hidden", !open);
  $("removed-toggle").setAttribute("aria-expanded", String(open));
  $("removed-toggle").classList.toggle("hidden", state.status === "removed");
  if (open && state.domain && !state.lists.removed.loaded) {
    state.lists.removed.loaded = true;
    loadSources("removed", false);
  }
}

async function loadSources(status, append) {
  const list = state.lists[status];
  const token = ++list.token;
  const container = $(`${status}-list`);
  const statusLine = $(`${status}-status`);
  const more = $(`${status}-more`);
  const wikitext = state.view === "wikitext";
  if (!append) {
    list.offset = 0;
    list.shown = 0;
    container.replaceChildren();
    statusLine.textContent = wikitext ? "Loading wikitext…" : "Loading sources…";
    more.classList.add("hidden");
  }
  more.disabled = true;
  if (wikitext && status === "current") {
    await loadCurrentWikitext(list, token, container, statusLine, more);
    return;
  }
  // removed sources: longest-lasting first, single-revision ones (probably reverted at once) last;
  // the sort menu orders the current sources
  const sort = status === "removed" ? "lasted" : state.sort;
  const query = new URLSearchParams({ status, sort, limit: String(PAGE_SIZE[status]), offset: String(list.offset) });
  try {
    const result = await fetchJson(`${pagePath(state.domain, state.pageId, "sources")}?${query}`);
    if (token !== list.token) return;
    renderCounts(result.counts);
    if (wikitext) {
      // removed sources in the wikitext view: every string each one was cited with, latest first
      result.sources.forEach((source) => sourceWikitextEntries(source).forEach((entry) => container.append(entry(++list.shown))));
    } else {
      result.sources.forEach((source, i) => container.append(renderSource(source, list.offset + i + 1)));
    }
    list.offset += result.sources.length;
    list.total = result.total;
    statusLine.textContent = result.total
      ? ""
      : status === "current"
        ? "No sources are cited in the latest revision."
        : "No sources have been removed from this article.";
    const left = result.total - list.offset;
    more.replaceChildren(icon("chevron"), el("span", {
      text: `Show ${fmtInt(Math.min(left, PAGE_SIZE[status]))} more ${status} sources`,
    }), el("span", { class: "more-left", text: `${fmtInt(left)} left` }));
    more.classList.toggle("hidden", left <= 0);
  } catch (error) {
    if (token === list.token) statusLine.textContent = error.message || "Unable to load sources.";
  } finally {
    if (token === list.token) more.disabled = false;
  }
}

// the wikitext view's current list: the strings in the latest revision (/citations), paged
async function loadCurrentWikitext(list, token, container, statusLine, more) {
  const query = new URLSearchParams({ limit: String(PAGE_SIZE.wikitext), offset: String(list.offset) });
  try {
    const result = await fetchJson(`${pagePath(state.domain, state.pageId, "citations")}?${query}`);
    if (token !== list.token) return;
    result.citations.forEach((c) => container.append(citationEntry(c, ++list.shown)));
    list.offset += result.citations.length;
    list.total = result.citation_count;
    statusLine.textContent = result.citation_count ? "" : "No wikitext cites anything in the latest revision.";
    const left = result.citation_count - list.offset;
    more.replaceChildren(icon("chevron"), el("span", {
      text: `Show ${fmtInt(Math.min(left, PAGE_SIZE.wikitext))} more wikitext strings`,
    }), el("span", { class: "more-left", text: `${fmtInt(left)} left` }));
    more.classList.toggle("hidden", left <= 0 || !result.citations.length);
  } catch (error) {
    if (token === list.token) statusLine.textContent = error.message || "Unable to load the wikitext.";
  } finally {
    if (token === list.token) more.disabled = false;
  }
}

function renderCounts(counts) {
  $("removed-count").textContent = fmtInt(counts.removed);
  $("count-current").textContent = fmtInt(counts.current);
  $("count-removed").textContent = fmtInt(counts.removed);
  document.querySelectorAll("[data-count]").forEach((s) => (s.textContent = fmtInt(counts[s.dataset.count])));
  $("removed-summary").textContent = `${plural(counts.removed, "source")} that ${counts.removed === 1 ? "was" : "were"} cited at some point and ${counts.removed === 1 ? "is" : "are"} not in the latest revision. Longest-lasting first; those that lasted a single revision (most likely reverted at once) come last.`;
}

function sourceHref(source) {
  if (source.extracted_url) return source.extracted_url;
  for (const { field, href } of IDENTIFIERS) {
    if (source[field] && href) return href(source[field]);
  }
  return null;
}

function displayKey(key) {
  if (!key) return "";
  // part:<sha1> is a content hash (the fallback key): shorten it for display
  return key.startsWith("part:") ? `${key.slice(0, 21)}…` : key;
}

// the wikitext a card shows open: the most recent form (for a current source, the most recent
// current form that is more than a bare `<ref name=… />` reuse)
function leadFormOf(source, forms) {
  const recent = (a, b) => (b.last_seen || "").localeCompare(a.last_seen || "") || (b.first_seen || "").localeCompare(a.first_seen || "");
  if (source.is_current) {
    const current = forms.filter((f) => f.current).sort(recent);
    return current.find((f) => f.label !== "Named reuse") || current[0] || [...forms].sort(recent)[0];
  }
  return [...forms].sort(recent)[0];
}

// a readable stand-in title for a source with no title: its wikitext without the markup
function wikitextGist(wikitext) {
  const text = String(wikitext || "")
    .replace(/<ref[^>]*\/>/gi, "").replace(/<\/?[^>]+>/g, " ")
    .replace(/\{\{\s*[^|}]*\|?/g, " ").replace(/\}\}/g, " ")
    .replace(/\[\[(?:[^|\]]*\|)?([^\]]*)\]\]/g, "$1").replace(/\[\S+\s([^\]]*)\]/g, "$1")
    .replace(/'{2,}/g, "").replace(/\s*\|\s*/g, " · ").replace(/\s+/g, " ").trim();
  return text.length > 140 ? `${text.slice(0, 139)}…` : text;
}

function renderSource(source, index) {
  const removed = !source.is_current;
  const card = el("article", { class: `card${removed ? " is-removed" : ""}` });
  const forms = source.forms || [];
  const lead = leadFormOf(source, forms);
  const identified = Boolean(source.title);

  // head: number, title (or the gist of its wikitext), key and byline; badges
  const ident = el("div", { class: "card-ident" });
  if (identified) {
    const href = sourceHref(source);
    if (href) {
      const a = link("", href, { external: true, cls: "card-title" });
      a.append(source.title, icon("external", "icon icon-inline"));
      ident.append(a);
    } else {
      ident.append(el("span", { class: "card-title", text: source.title }));
    }
  } else {
    ident.append(el("span", { class: "card-title is-gist", text: wikitextGist(lead?.wikitext) || "Untitled source" }));
  }
  const meta = el("div", { class: "card-meta" });
  const by = [source.author && `${source.author}${source.year ? ` (${source.year})` : ""}`, source.publication].filter(Boolean);
  if (by.length) meta.append(el("span", { class: "card-byline", text: by.join(" · ") }));
  if (source.source_key) meta.append(el("span", { class: "card-key", text: displayKey(source.source_key), title: source.source_key }));
  if (meta.childNodes.length) ident.append(meta);

  const badges = el("div", { class: "badges" });
  if (removed && source.last_seen) {
    const removal = (source.intervals || []).at(-1);
    badges.append(el("span", { class: "badge is-removed", text: `Removed ${fmtMonth(removal?.removed_at || source.last_seen)}` }));
  }
  if (source.other_pages > 0) {
    badges.append(el("span", { class: "badge is-shared", text: `On ${plural(source.other_pages, "other article")}` }));
  }
  if (!identified && (source.source_key || "").startsWith("part:")) {
    badges.append(el("span", { class: "badge is-warn", text: "Not yet identified" }));
  }
  if (source.kind) badges.append(el("span", { class: "badge", text: source.kind }));
  if (forms.some((f) => f.label === "Short form")) badges.append(el("span", { class: "badge", text: "Short-form citations" }));
  IDENTIFIERS.forEach(({ field, label }) => {
    if (source[field] && field !== "extracted_url") badges.append(el("span", { class: "badge", text: label }));
  });
  card.append(el("header", { class: "card-head" },
    el("span", { class: "card-num", text: String(index), "aria-hidden": "true" }), ident, badges));

  card.append(el("div", { class: "card-body" }, renderBar(source), renderForms(source, forms, lead)));
  if (source.other_pages > 0) card.append(renderCitedBy(source));
  return card;
}

// "Also cited by N other articles": the first few by name, and the full list
function renderCitedBy(source) {
  const n = source.other_pages;
  const listUrl = `/sources/${encodeURIComponent(source.global_source_id)}/pages?${new URLSearchParams({ domain: state.domain, page_id: state.pageId })}`;
  const names = el("ul", { class: "cited-by-list" });
  const box = el("aside", { class: "cited-by" },
    el("div", { class: "cited-by-head" }, icon("articles"),
      el("strong", { text: `Also cited by ${plural(n, "other article")}` })),
    names,
    action(n > CITED_BY_PREVIEW ? `See all ${fmtInt(n)} articles` : "See them side by side", listUrl, "arrow"));
  const query = new URLSearchParams({ limit: String(CITED_BY_PREVIEW), exclude_domain: state.domain, exclude_page_id: state.pageId });
  fetchJson(`${API_BASE}/sources/${encodeURIComponent(source.global_source_id)}/pages?${query}`)
    .then((result) => {
      result.pages.forEach((p) => names.append(el("li", {},
        link((p.page_title || `Page ${p.page_id}`).replaceAll("_", " "), `/?${new URLSearchParams({ domain: p.domain, page_id: String(p.page_id) })}`),
        el("span", { class: "muted", text: ` · ${plural(p.citation_count, "citation")}${p.is_current ? "" : ", since removed"}` }))));
    })
    .catch(() => names.remove());
  return box;
}

function renderBar(source) {
  const removed = !source.is_current;
  const bar = el("div", { class: "bar" }, el("div", { class: "bar-track" }));
  for (const iv of source.intervals || []) {
    const left = pct(iv.start);
    const right = pct(iv.removed_at || iv.end);
    const label = `On the page ${fmtDay(iv.start)} – ${iv.removed_at ? fmtDay(iv.removed_at) : "now"}; open the diff that added it`;
    bar.append(el("a", {
      class: `bar-span${removed ? " is-removed" : ""}`, href: diffUrl(iv.start_revision_id), target: "_blank", rel: "noreferrer",
      style: `left: ${left}%; width: ${Math.max(0.4, right - left)}%`, title: label, "aria-label": label,
    }));
  }
  for (const e of source.events || []) {
    const finalRemoval = removed && e.kind === "removed" && e === (source.events || []).filter((x) => x.kind === "removed").at(-1);
    if (e.kind !== "form_changed" && !finalRemoval) continue;
    const label = `${e.kind === "removed" ? "Removed" : e.label || "Wikitext changed"}, ${fmtDay(e.timestamp)}; open that diff`;
    bar.append(el("a", {
      class: `bar-mark${e.kind === "removed" ? " is-removed" : ""}`, href: diffUrl(e.revision_id), target: "_blank", rel: "noreferrer",
      style: `left: calc(${pct(e.timestamp)}% - 1px)`, title: label, "aria-label": label,
    }));
  }
  return el("div", { class: "bar-block" }, bar, el("p", { class: "card-when" }, ...whenLine(source)));
}

// "Added Mar 2004 · removed Mar 2014 · restored May 2016 · still cited · 22 years on the page · 5 uses …"
function whenLine(source) {
  const parts = [];
  const events = source.events || [];
  const add = (node) => {
    if (parts.length) parts.push(" · ");
    parts.push(node);
  };
  const eventLink = (word, e) => {
    const span = el("span");
    span.append(`${word} `, link(fmtMonth(e.timestamp), diffUrl(e.revision_id), { external: true }));
    return span;
  };
  const added = events.find((e) => e.kind === "added");
  if (added) add(eventLink("Added", added));
  const later = events.filter((e) => e !== added);
  const churn = later.filter((e) => e.kind === "removed" || e.kind === "restored");
  if (churn.length > 4) {
    const restored = churn.filter((e) => e.kind === "restored").length;
    add(`removed and restored ${plural(restored, "time")}`);
    const conversions = later.filter((e) => e.kind === "form_changed");
    conversions.forEach((e) => add(eventLink(e.label || "changed", e)));
    if (!source.is_current) {
      const last = churn.filter((e) => e.kind === "removed").at(-1);
      if (last) add(eventLink("last removed", last));
    }
  } else {
    later.forEach((e) => add(eventLink(e.kind === "form_changed" ? e.label || "changed" : e.kind, e)));
  }
  if (source.is_current) {
    add("still cited");
    add(`${fmtDuration(source.days_on_page)} on the page`);
    add(plural(source.uses_latest, "use") + " in the latest revision");
  } else if (source.revisions_on_page === 1) {
    add("lasted a single revision");
  } else {
    add(`on the page for ${fmtDuration(source.days_on_page)} (${plural(source.revisions_on_page, "revision")})`);
  }
  return parts;
}

function templateReportUrl(name, key, value) {
  return `/templates/report?${new URLSearchParams({
    domain: state.domain, template: name, parameter_key: String(key), parameter_value: String(value ?? "").trim(),
  })}`;
}

function renderTemplates(templates, open) {
  const n = templates.reduce((k, t) => k + Object.keys(t.parameters || {}).length, 0);
  const box = el("details", { class: "tpl", open },
    el("summary", {}, icon("chevron"), el("span", { text: `Template parameters (${n})` })));
  templates.forEach((t) => {
    const body = el("tbody");
    Object.entries(t.parameters || {}).forEach(([k, v]) => {
      const value = String(v ?? "");
      body.append(el("tr", {},
        el("th", { scope: "row" }, el("code", { text: k })),
        el("td", { class: "tpl-value", text: value }),
        el("td", { class: "tpl-find" }, value.trim()
          ? action("Find matches", templateReportUrl(t.template_name, k, value), "search", {
            title: `Other citations whose ${t.template_name} has ${k} = this value`,
          })
          : "")));
    });
    box.append(el("table", {}, el("caption", { text: `{{${t.template_name}}}` }), body));
  });
  return box;
}

function renderFormRow(form, { lead = false, removedCard = false } = {}) {
  const earlier = !form.current;
  const label = removedCard && lead ? "Last wikitext" : form.label;
  const when = earlier
    ? `${fmtMonth(form.first_seen)} – ${fmtMonth(form.last_seen)}`
    : `since ${fmtMonth(form.first_seen)} · ${plural(form.uses_latest, "use")}`;
  const row = el("div", { class: `form${lead ? " is-lead" : ""}${earlier && !removedCard ? " is-earlier" : ""}` },
    el("div", { class: "form-head" }, el("span", { class: "form-tag", text: label }), el("span", { class: "form-when", text: when })),
    el("pre", { class: "wt", text: form.wikitext || "(text unavailable)" }));
  if (form.templates?.length) row.append(renderTemplates(form.templates, lead));
  if (form.normalized_sha1) {
    const q = new URLSearchParams({ domain: state.domain, page_id: state.pageId });
    row.append(el("div", { class: "form-actions" },
      action("Revisions with this wikitext", `/citations/${form.normalized_sha1}?${q}`, "history"),
      action("Pages with this wikitext", `/citations/${form.normalized_sha1}/pages?${q}`, "pages")));
  }
  return row;
}

// the lead form open; every other form (current or earlier) folded under one toggle
function renderForms(source, forms, lead) {
  const removedCard = !source.is_current;
  const box = el("div", { class: "forms" });
  if (lead) box.append(renderFormRow(lead, { lead: true, removedCard }));
  const rest = forms.filter((f) => f !== lead);
  if (rest.length) {
    const nCurrent = rest.filter((f) => f.current).length;
    const parts = [nCurrent && `${fmtInt(nCurrent)} current`, rest.length - nCurrent && `${fmtInt(rest.length - nCurrent)} earlier`].filter(Boolean);
    const more = el("details", { class: "form-more" },
      el("summary", {}, icon("chevron"),
        el("span", { text: rest.length === 1 ? "1 more wikitext form" : `${fmtInt(rest.length)} more wikitext forms` }),
        el("span", { class: "summary-note", text: ` (${parts.join(", ")})` })));
    // a wrapper: a <details> element's contents cannot be laid out as flex items in every browser
    more.append(el("div", { class: "form-more-body" }, rest.map((f) => renderFormRow(f, { removedCard }))));
    box.append(more);
  }
  return box;
}

// ---------------------------------------------------------------------------
// the wikitext view: one compact entry per string, the wikitext first
// ---------------------------------------------------------------------------

function wikitextEntry(index, { label, name, when, wikitext, templates, sha1, others, source, removed = false }) {
  const head = el("div", { class: "entry-head" },
    el("span", { class: "card-num", text: String(index), "aria-hidden": "true" }),
    el("span", { class: "form-tag", text: label }));
  if (name) head.append(el("code", { class: "entry-name", text: `name="${name}"` }));
  head.append(el("span", { class: "form-when", text: when }));
  if (others > 0 && sha1) {
    const a = link(`On ${plural(others, "other article")}`, `/citations/${sha1}/pages?${new URLSearchParams({ domain: state.domain, page_id: state.pageId })}`,
      { cls: "badge is-shared" });
    head.append(a);
  }
  const entry = el("article", { class: `entry${removed ? " is-removed" : ""}` }, head,
    el("pre", { class: "wt", text: wikitext || "(text unavailable)" }));
  const foot = el("div", { class: "form-actions" });
  if (sha1) {
    const q = new URLSearchParams({ domain: state.domain, page_id: state.pageId });
    foot.append(action("Revisions", `/citations/${sha1}?${q}`, "history"), action("Pages", `/citations/${sha1}/pages?${q}`, "pages"));
  }
  if (templates?.length) foot.append(renderTemplates(templates, false));
  if (source?.title) {
    const s = el("span", { class: "entry-source" }, "Source: ");
    s.append(source.href ? link(source.title, source.href) : source.title);
    foot.append(s);
  }
  entry.append(foot);
  return entry;
}

const sourcePagesUrl = (gid) => `/sources/${encodeURIComponent(gid)}/pages?${new URLSearchParams({ domain: state.domain, page_id: state.pageId })}`;

// a string in the latest revision (an item of /citations)
function citationEntry(c, index) {
  const part = (c.parts || []).find((p) => p.global_source_id) || {};
  return wikitextEntry(index, {
    label: CITATION_TYPE_LABELS[c.citation_type] || c.citation_type,
    name: c.reference_name,
    when: `since ${fmtMonth(c.first_seen?.revision_timestamp)} · in ${plural(c.appearance_count, "revision")}`,
    wikitext: c.reference_normalized,
    templates: c.templates,
    sha1: c.normalized_sha1,
    others: (c.other_articles || []).length,
    source: part.global_source_id ? {
      title: part.title || [part.author_key, part.year].filter(Boolean).join(" ") || "untitled source",
      href: sourcePagesUrl(part.global_source_id),
    } : null,
  });
}

// a removed source's strings, latest first: functions of the running entry number
function sourceWikitextEntries(source) {
  const forms = [...(source.forms || [])].sort((a, b) => (b.last_seen || "").localeCompare(a.last_seen || ""));
  return forms.map((f) => (index) => wikitextEntry(index, {
    label: f.label === "Earlier form" ? "Removed" : `${f.label}, removed`,
    name: f.reference_name,
    when: `${fmtMonth(f.first_seen)} – ${fmtMonth(f.last_seen)}`,
    wikitext: f.wikitext,
    templates: f.templates,
    sha1: f.normalized_sha1,
    others: 0,
    removed: true,
    source: source.title ? { title: source.title, href: sourcePagesUrl(source.global_source_id) } : null,
  }));
}

// ---------------------------------------------------------------------------
// metrics
// ---------------------------------------------------------------------------

function renderMetrics(summary, timeline) {
  const points = timeline.points || [];
  renderRefsChart(points);
  renderChanges(points);

  const types = (summary.latest_revision?.citation_type_breakdown || []).filter((t) => t.count > 0);
  renderHBars($("types"), types.map((t) => [CITATION_TYPE_LABELS[t.citation_type] || t.citation_type, t.count]));
  const kinds = (summary.source_profile?.source_kind_breakdown || []).filter((k) => k.count > 0);
  renderHBars($("kinds"), kinds.map((k) => [k.label, k.count]));

  const list = $("templates");
  list.replaceChildren();
  const templates = summary.latest_revision?.top_templates || [];
  if (!templates.length) list.append(el("li", { class: "muted", text: "No templates in the latest revision." }));
  templates.forEach((t) => list.append(el("li", {}, el("span", { class: "mono", text: t.template_name }), el("span", { text: fmtInt(t.count) }))));
}

function renderHBars(container, rows) {
  container.replaceChildren();
  if (!rows.length) {
    container.append(el("p", { class: "muted", text: "Nothing to show." }));
    return;
  }
  const max = Math.max(...rows.map((r) => r[1]));
  rows.sort((a, b) => b[1] - a[1]).forEach(([label, n]) => {
    container.append(el("div", { class: "hbar" },
      el("span", { text: label }),
      el("div", { class: "hbar-fill", style: `width: ${(n / max) * 100}%`, role: "img", "aria-label": `${label}: ${fmtInt(n)}` }),
      el("span", { text: fmtInt(n) })));
  });
}

function renderRefsChart(points) {
  const svg = $("refs-chart");
  const ns = "http://www.w3.org/2000/svg";
  svg.replaceChildren();
  $("refs-axis").replaceChildren();
  if (!points.length) {
    $("refs-summary").textContent = "No revisions are tracked for this article.";
    return;
  }
  const W = 600;
  const H = 160;
  const top = 8;
  const bottom = 150;
  const t0 = toDate(points[0].timestamp).getTime();
  const t1 = toDate(points.at(-1).timestamp).getTime();
  const peak = Math.max(1, ...points.map((p) => p.reference_count));
  const x = (t) => (t1 > t0 ? ((t - t0) / (t1 - t0)) * (W - 12) + 6 : W / 2);
  const y = (v) => bottom - (v / peak) * (bottom - top);
  // one vertex per horizontal pixel column: last value in it (the chart reads as a step series)
  const cols = new Map();
  points.forEach((p) => cols.set(Math.round(x(toDate(p.timestamp).getTime())), p.reference_count));
  const pts = [...cols.entries()].sort((a, b) => a[0] - b[0]).map(([cx, v]) => `${cx},${y(v).toFixed(1)}`).join(" ");
  const grid = (value) => {
    const g = document.createElementNS(ns, "line");
    g.setAttribute("x1", "0");
    g.setAttribute("x2", String(W));
    g.setAttribute("y1", String(y(value)));
    g.setAttribute("y2", String(y(value)));
    g.setAttribute("stroke", value === 0 ? "#c8ccd1" : "#eaecf0");
    g.setAttribute("vector-effect", "non-scaling-stroke");
    svg.append(g);
  };
  [0, peak / 2, peak].forEach(grid);
  const line = document.createElementNS(ns, "polyline");
  line.setAttribute("fill", "none");
  line.setAttribute("stroke", "#3366cc");
  line.setAttribute("stroke-width", "2");
  line.setAttribute("vector-effect", "non-scaling-stroke");
  line.setAttribute("points", pts);
  svg.append(line);

  const latest = points.at(-1).reference_count;
  const changes = deltas(points);
  const drop = changes.filter((c) => c.delta < 0).sort((a, b) => a.delta - b.delta)[0];
  svg.setAttribute("aria-label", `References over time: ${fmtInt(points[0].reference_count)} at first, peak ${fmtInt(peak)}, ${fmtInt(latest)} in the latest revision`);
  const summaryLine = $("refs-summary");
  summaryLine.replaceChildren(`${plural(latest, "reference")} in the latest revision · peak ${fmtInt(peak)}`);
  if (drop) summaryLine.append(` · largest drop ${fmtInt(drop.delta)} in `, link(fmtMonth(drop.timestamp), diffUrl(drop.rev_id), { external: true }));

  const y0 = new Date(t0).getUTCFullYear();
  const y1 = new Date(t1).getUTCFullYear();
  const ticks = [...new Set([y0, Math.round(y0 + (y1 - y0) / 3), Math.round(y0 + (2 * (y1 - y0)) / 3), y1])];
  ticks.forEach((yr) => $("refs-axis").append(el("span", { text: String(yr) })));
}

function deltas(points) {
  const out = [];
  for (let i = 1; i < points.length; i += 1) {
    const d = points[i].reference_count - points[i - 1].reference_count;
    if (d) out.push({ delta: d, rev_id: points[i].rev_id, timestamp: points[i].timestamp });
  }
  return out;
}

function renderChanges(points) {
  const list = $("changes");
  list.replaceChildren();
  const top = deltas(points).sort((a, b) => Math.abs(b.delta) - Math.abs(a.delta)).slice(0, 6);
  if (!top.length) {
    list.append(el("li", { class: "muted", text: "No changes in the reference count." }));
    return;
  }
  top.forEach((c) => {
    list.append(el("li", {},
      link(fmtDay(c.timestamp), diffUrl(c.rev_id), { external: true, title: "Open this revision's diff" }),
      el("span", { class: `delta ${c.delta > 0 ? "is-up" : "is-down"}`, text: c.delta > 0 ? `+${fmtInt(c.delta)}` : `−${fmtInt(-c.delta)}` })));
  });
}

// ---------------------------------------------------------------------------
// wiring
// ---------------------------------------------------------------------------

$("url-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const input = $("article-url");
  // an empty field looks up the example shown in it, which is what "Look up" suggests
  if (!input.value.trim()) input.value = input.placeholder;
  lookUpUrl(input.value.trim());
});

// a filled-in URL is selected on focus, so typing or pasting replaces it
$("article-url").addEventListener("focus", (event) => {
  const input = event.currentTarget;
  if (input.value && input.value === state.prefilled) input.select();
});

$("article-url").addEventListener("keydown", (event) => {
  const input = event.currentTarget;
  // → starts a link in an empty box, or in place of the filled-in URL while it is all selected
  const replaceable = !input.value || (input.value === state.prefilled && input.selectionStart === 0 && input.selectionEnd === input.value.length);
  if (event.key === "ArrowRight" && replaceable && !event.shiftKey && !event.altKey && !event.ctrlKey && !event.metaKey) {
    event.preventDefault();
    input.value = WIKI_PREFIX;
    input.setSelectionRange(input.value.length, input.value.length);
  }
});

$("article-url").addEventListener("input", (event) => {
  const input = event.currentTarget;
  if (!input.value.includes(" ")) return;
  const [start, end] = [input.selectionStart, input.selectionEnd];
  input.value = input.value.replaceAll(" ", "_");   // same length: the caret stays put
  input.setSelectionRange(start, end);
});

$("random-button").addEventListener("click", loadRandom);

$("pageid-toggle").addEventListener("click", () => {
  const form = $("pageid-form");
  const open = form.classList.toggle("hidden") === false;
  $("pageid-toggle").setAttribute("aria-expanded", String(open));
  if (open) $("page-id-input").focus();
});

$("pageid-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const domain = $("domain-input").value.trim().toLowerCase() || DEFAULT_DOMAIN;
  const pageId = $("page-id-input").value.trim();
  if (/^\d+$/.test(pageId)) loadArticle(domain, pageId);
  else setStatus("A page ID is a number.", true);
});

$("copy-link").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText(window.location.href);
    $("copy-link").textContent = "Link copied";
  } catch (_) {
    $("copy-link").textContent = "Copy the address bar instead";
  }
  setTimeout(() => ($("copy-link").textContent = "Copy link to this report"), 2500);
});

document.querySelectorAll(".filter").forEach((button) => {
  button.addEventListener("click", () => {
    state.status = button.dataset.status;
    applyFilter();
    window.history.replaceState({}, "", reportUrl({ domain: state.domain, page_id: state.pageId, ...extraParams() }));
  });
});

document.querySelectorAll(".view").forEach((button) => {
  button.addEventListener("click", () => {
    if (state.view === button.dataset.view) return;
    state.view = button.dataset.view;
    window.history.replaceState({}, "", reportUrl({ domain: state.domain, page_id: state.pageId, ...extraParams() }));
    state.lists.removed.loaded = false;
    $("removed-list").replaceChildren();
    applyFilter();
    if (state.domain) loadSources("current", false);
  });
});

$("removed-toggle").addEventListener("click", () => {
  state.removedOpen = !state.removedOpen;
  applyFilter();
});

$("sort").addEventListener("change", () => {
  state.sort = $("sort").value;
  window.history.replaceState({}, "", reportUrl({ domain: state.domain, page_id: state.pageId, ...extraParams() }));
  loadSources("current", false);
});

$("current-more").addEventListener("click", () => loadSources("current", true));
$("removed-more").addEventListener("click", () => loadSources("removed", true));

window.addEventListener("DOMContentLoaded", () => {
  const params = new URLSearchParams(window.location.search);
  if (["all", "current", "removed"].includes(params.get("status"))) state.status = params.get("status");
  if (["longest", "uses", "recent"].includes(params.get("sort"))) state.sort = params.get("sort");
  if (params.get("view") === "wikitext") state.view = "wikitext";
  applyFilter();
  let domain = params.get("domain");
  let pageId = params.get("page_id");
  const hash = window.location.hash.match(/^#\/?([^/]+)\/(\d+)$/);   // #domain/page_id links
  if (!pageId && hash) [, domain, pageId] = hash;
  const articleUrl = params.get("url");                                // /explorer/article?url= redirects here
  if (pageId) {
    loadArticle(domain || DEFAULT_DOMAIN, pageId);
  } else if (articleUrl) {
    $("article-url").value = articleUrl;
    lookUpUrl(articleUrl);
  }
});
