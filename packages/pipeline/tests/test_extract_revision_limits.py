"""A revision whose wikitext fails to parse, or takes longer than --revision-timeout, is
skipped and recorded, not fatal to the bundle; more than --max-skipped fails it."""
from __future__ import annotations

import json

import duckdb
import zstandard as zstd

from wcd_pipeline import extract

from synthetic_bundle import render  # noqa: E402
from test_stage1_golden import DOMAIN  # noqa: E402


def _bundle(tmp):
    bundle = tmp / "synthetic.mwrev.zst"
    bundle.write_bytes(zstd.ZstdCompressor(level=3).compress(render()))
    return bundle


def _run(tmp, bundle, *extra):
    return extract.main([str(bundle), "-o", str(tmp / "staging"), "--domain", DOMAIN, "--parquet-dir", str(tmp / "pq"), *extra])


def _signal_revisions(tmp):
    return {r[0] for r in duckdb.connect().execute(
        f"SELECT revision_id FROM read_parquet('{tmp}/pq/revision_signals/**/*.parquet')").fetchall()}


def test_a_failing_and_a_hanging_revision_are_skipped_and_recorded(tmp_path, monkeypatch):
    bundle = _bundle(tmp_path)
    assert _run(tmp_path / "clean", bundle) == 0
    every = _signal_revisions(tmp_path / "clean")

    real, calls = extract.extract_all, []

    def flaky(text, **kw):
        calls.append(text)
        if len(calls) == 2:
            raise ValueError("unparseable")
        if len(calls) == 3:
            while True:   # pure Python: the SIGALRM timer interrupts it
                pass
        return real(text, **kw)

    monkeypatch.setattr(extract, "extract_all", flaky)
    assert _run(tmp_path, bundle, "--revision-timeout", "0.5") == 0
    skipped = [json.loads(line) for line in (tmp_path / "staging" / "synthetic.skipped.jsonl").read_text().splitlines()]
    assert [s["error"].split(":")[0] for s in skipped] == ["ValueError", "RevisionTimeout"]
    assert _signal_revisions(tmp_path) == every - {s["revision_id"] for s in skipped}

    calls.clear()
    assert _run(tmp_path, bundle, "--revision-timeout", "0.5", "--max-skipped", "1") == 1

    # a clean re-run of the bundle removes its record
    monkeypatch.setattr(extract, "extract_all", real)
    assert _run(tmp_path, bundle) == 0
    assert not (tmp_path / "staging" / "synthetic.skipped.jsonl").exists()
    assert _signal_revisions(tmp_path) == every


def test_without_a_list_the_error_propagates(tmp_path, monkeypatch):
    import pytest

    def broken(text, **kw):
        raise ValueError("unparseable")

    monkeypatch.setattr(extract, "extract_all", broken)
    revisions = [{"page_id": 1, "revision_id": 2, "revision_text": "x"}]
    with pytest.raises(ValueError):
        extract.process_revisions(revisions, None, None, domain=DOMAIN)


def test_a_reference_that_normalizes_forever_skips_its_revision_whole(tmp_path, monkeypatch):
    """Normalizing runs under the limit too, before any row of the revision is written."""
    bundle = _bundle(tmp_path)
    assert _run(tmp_path / "clean", bundle) == 0
    every = _signal_revisions(tmp_path / "clean")

    real, calls = extract.normalize_wikitext, []

    def stuck_once(raw):
        calls.append(raw)
        if len(calls) == 3:   # the third distinct reference of the bundle
            while True:
                pass
        return real(raw)

    monkeypatch.setattr(extract, "normalize_wikitext", stuck_once)
    assert _run(tmp_path, bundle, "--revision-timeout", "0.5") == 0
    skipped = [json.loads(line) for line in (tmp_path / "staging" / "synthetic.skipped.jsonl").read_text().splitlines()]
    assert len(skipped) == 1 and skipped[0]["error"].startswith("RevisionTimeout")
    gone = skipped[0]["revision_id"]
    assert _signal_revisions(tmp_path) == every - {gone}
    # nothing of the skipped revision was written: no history row names it
    hist = duckdb.connect().execute(
        f"SELECT count(*) FROM read_parquet('{tmp_path}/pq/citation_history/**/*.parquet') WHERE revision_id = {gone}").fetchone()[0]
    assert hist == 0
