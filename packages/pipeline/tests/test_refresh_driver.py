"""``wcd refresh``: the cut takes exactly what ``sync`` committed since the previous
one, and the driver runs the refresh steps in order, resumes after a failure,
calls its hooks once and hands its position and deduped set to the next refresh."""
from __future__ import annotations

import json
import os

import pytest

from wcd_pipeline import refresh

D = "en.wikipedia.org"
T0, T1 = "2026-11-22T22:12:21Z", "2026-11-29T21:22:45Z"
COMMIT = 9


def _sync(tmp_path):
    rc, meta = tmp_path / "sync" / "recentchanges", tmp_path / "sync" / "meta"
    rc.mkdir(parents=True), meta.mkdir()
    # 11-22 grew since the previous cut, 11-21 did not, 11-23 is new; each file runs past
    # its committed length (a cycle still appending)
    (rc / "2026-11-21.mwrev.zst").write_bytes(b"a" * 50)
    (rc / "2026-11-22.mwrev.zst").write_bytes(b"b" * 120 + b"PARTIAL")
    (rc / "2026-11-23.mwrev.zst").write_bytes(b"c" * 30 + b"PARTIAL")
    pos = {"version": 1, "time": T1, "pending_parquet": None,
           "bundles": {"2026-11-21.mwrev.zst": [50, 500], "2026-11-22.mwrev.zst": [120, 1200],
                       "2026-11-23.mwrev.zst": [30, 300]}}
    (rc / "position.json").write_text(json.dumps(pos))
    prev = {"version": 1, "time": T0, "bundles": {"2026-11-21.mwrev.zst": [50, 500], "2026-11-22.mwrev.zst": [80, 800]}}
    t0, t1 = refresh._ts(T0), refresh._ts(T1)
    # position.json is written COMMIT s after its time (the newest Recent Changes timestamp,
    # wiki time); the last cycle's metadata file is finished in between
    os.utime(rc / "position.json", (t1 + COMMIT, t1 + COMMIT))
    for name, m in [("at-previous-cut", t0), ("same-second", t0 + 0.5), ("first", t0 + 300), ("last", t1),
                    ("last-cycle", t1 + COMMIT - 2), ("after-cut", t1 + 300)]:
        f = meta / f"{name}.parquet"
        f.write_bytes(b"x")
        os.utime(f, (m, m))
    return rc, meta, prev


def test_cut_takes_what_was_committed_since_the_previous_cut(tmp_path):
    rc, meta, prev = _sync(tmp_path)
    out = tmp_path / "snap"
    s = refresh.cut(rc, meta, prev, out, D)
    assert s["bundles"] == ["2026-11-22.mwrev.zst", "2026-11-23.mwrev.zst"]
    assert (out / "bundles" / D / "2026-11-22.mwrev.zst").read_bytes() == b"b" * 120
    assert (out / "bundles" / D / "2026-11-23.mwrev.zst").read_bytes() == b"c" * 30
    assert not (out / "bundles" / D / "2026-11-21.mwrev.zst").exists()
    # last-cycle was finished after the position's time but before position.json was
    # written: its bundle bytes are in this cut, so its metadata is too (the 2026-12-26
    # refresh left it out and failed gate 7d)
    assert s["meta"] == ["first.parquet", "last-cycle.parquet", "last.parquet"]
    assert sorted(p.name for p in (out / "meta").iterdir()) == ["first.parquet", "last-cycle.parquet", "last.parquet"]
    snap = json.loads((out / "position.json").read_text())
    assert snap["time"] == T1 and snap["cut_committed_at"] == refresh._ts(T1) + COMMIT


def test_the_next_cut_starts_where_this_one_was_committed(tmp_path):
    rc, meta, prev = _sync(tmp_path)
    refresh.cut(rc, meta, prev, tmp_path / "snap1", D)
    prev2 = json.loads((tmp_path / "snap1" / "position.json").read_text())
    t1 = refresh._ts(T1)
    for name, m in [("next", t1 + 600)]:
        f = meta / f"{name}.parquet"
        f.write_bytes(b"x")
        os.utime(f, (m, m))
    pos = json.loads((rc / "position.json").read_text())
    pos["time"] = "2026-12-06T21:00:00Z"
    (rc / "position.json").write_text(json.dumps(pos))
    s = refresh.cut(rc, meta, prev2, tmp_path / "snap2", D)
    # last-cycle went with the first cut; after-cut and next were finished since
    assert s["meta"] == ["after-cut.parquet", "next.parquet"]


def test_cut_refuses_a_shrunk_bundle(tmp_path):
    rc, meta, prev = _sync(tmp_path)
    prev["bundles"]["2026-11-22.mwrev.zst"] = [200, 2000]
    with pytest.raises(ValueError, match="shorter"):
        refresh.cut(rc, meta, prev, tmp_path / "snap", D)


@pytest.fixture
def driver(tmp_path, monkeypatch):
    rc, meta, prev = _sync(tmp_path)
    (tmp_path / "prev-position.json").write_text(json.dumps(prev))
    calls, fail = [], {}

    def call(cmd, **kw):
        if isinstance(cmd, str):                       # a hook
            calls.append(("hook", cmd.split()[0], kw["env"]["REFRESH_ID"]))
            return fail.pop(cmd.split()[0], 0)
        name = cmd[3]
        jobs = cmd[cmd.index("--jobs") + 1] if "--jobs" in cmd else None
        calls.append((name if name != "gate" else "gate-3", kw["env"].get("STEP_SETTING"), kw["env"]["WCD_RUN_ID"], jobs, "--jobs" in kw["env"]))
        return fail.pop(name, 0)
    monkeypatch.setattr(refresh.subprocess, "call", call)
    (tmp_path / "settings.json").write_text(json.dumps({"match": {"STEP_SETTING": "3GB", "--jobs": 9}}))
    base = ["--domain", D, "--sync-dir", str(rc), "--sync-meta", str(meta), "--work-dir", str(tmp_path / "w"),
            "--parquet-dir", str(tmp_path / "pq"), "--run-id", "enwiki-20261101",
            "--settings", str(tmp_path / "settings.json"), "--before", "pause", "--publish", "publish", "--prune"]
    first = base + ["--previous-position", str(tmp_path / "prev-position.json"), "--previous-deduped", "/base/deduped"]
    return tmp_path, calls, fail, base, first


def test_runs_resumes_and_hands_over(driver):
    tmp_path, calls, fail, base, first = driver
    assert refresh.main(base) == 2                    # no last.json and no previous given

    fail["load"] = 1
    assert refresh.main(first) == 1
    names = [c[0] for c in calls]
    assert names == ["hook", "init-db", "stage0-load", "extract-all", "dedup", "load"]
    run_dir = next((tmp_path / "w" / "refreshes").iterdir())
    calls.clear()
    assert refresh.main(first) == 0                   # resumes at load; the before hook ran already
    names = [c[0] for c in calls]
    assert names == ["load", "gate-3", "parts", "denorm-export", "ref-name-links", "match", "match", "match",
                     "materialize", "revision-stats", "tombstones", "hook"]
    match = [c for c in calls if c[0] == "match"]
    assert match[0][1] == "3GB" and match[0][3] == "9" and match[1][1] is None and match[1][3] == "1"
    assert {c[3] for c in calls if c[0] in ("extract-all", "load", "parts")} == {"16"}
    assert all(c[2] in ("enwiki-20261101", run_dir.name) for c in calls)
    assert not any(c[4] for c in calls if c[0] != "hook")        # --jobs is an argument, not an environment variable
    last = json.loads((tmp_path / "w" / "last.json").read_text())
    assert last["id"] == run_dir.name and last["deduped"] == str(run_dir / "staging" / "deduped")
    assert (run_dir / "PUBLISHED").exists()

    # the next refresh starts from last.json; with nothing new it does nothing
    calls.clear()
    assert refresh.main(base) == 0 and calls == []
    assert len(list((tmp_path / "w" / "refreshes").iterdir())) == 1


def test_match_failure_continues_to_match_big(driver):
    tmp_path, calls, fail, base, first = driver
    fail["match"] = 1                                 # the first match call: 6a-6c for the page set
    assert refresh.main(first) == 0
    assert [c[0] for c in calls].count("match") == 3


def test_failed_publish_is_retried_without_the_steps(driver):
    tmp_path, calls, fail, base, first = driver
    fail["publish"] = 1
    assert refresh.main(first) == 1
    assert not (tmp_path / "w" / "last.json").exists()
    calls.clear()
    assert refresh.main(first) == 0
    assert calls == [("hook", "publish", calls[0][2])]
    assert (tmp_path / "w" / "last.json").exists()


def test_prune_deletes_the_previous_refresh_staging(driver, monkeypatch):
    tmp_path, calls, fail, base, first = driver
    assert refresh.main(first) == 0
    r1 = next((tmp_path / "w" / "refreshes").iterdir())
    (r1 / "staging" / "deduped").mkdir(parents=True)
    # more committed by sync, and a later refresh id
    rc = tmp_path / "sync" / "recentchanges"
    pos = json.loads((rc / "position.json").read_text())
    pos["time"], pos["bundles"]["2026-11-23.mwrev.zst"] = "2026-12-06T21:00:00Z", [37, 370]
    (rc / "position.json").write_text(json.dumps(pos))
    monkeypatch.setattr(refresh.time, "gmtime", lambda *a: refresh.time.struct_time((2026, 12, 6, 21, 5, 0, 6, 340, 0)))
    assert refresh.main(base) == 0
    r2 = tmp_path / "w" / "refreshes" / "20261206T2105Z"
    assert (r2 / "PUBLISHED").exists() and not (r1 / "staging").exists()
    assert (r2 / "snapshot" / "bundles" / D / "2026-11-23.mwrev.zst").read_bytes() == b"c" * 30 + b"PARTIAL"[:7]
    assert json.loads((tmp_path / "w" / "last.json").read_text())["id"] == "20261206T2105Z"


def test_prune_happens_once_gate_3_has_passed(driver, monkeypatch):
    """The previous staging set goes as soon as this refresh's gate 3 has passed, before
    the disk-hungry match and materialize; a refresh that fails before then keeps it."""
    tmp_path, calls, fail, base, first = driver
    assert refresh.main(first) == 0
    r1 = next((tmp_path / "w" / "refreshes").iterdir())
    (r1 / "staging" / "deduped").mkdir(parents=True)
    rc = tmp_path / "sync" / "recentchanges"
    pos = json.loads((rc / "position.json").read_text())
    pos["time"], pos["bundles"]["2026-11-23.mwrev.zst"] = "2026-12-06T21:00:00Z", [37, 370]
    (rc / "position.json").write_text(json.dumps(pos))
    monkeypatch.setattr(refresh.time, "gmtime", lambda *a: refresh.time.struct_time((2026, 12, 6, 21, 5, 0, 6, 340, 0)))
    fail["gate"] = 1
    assert refresh.main(base) == 1
    assert (r1 / "staging" / "deduped").exists()       # gate 3 failed: dedup may have to run again
    fail["materialize"] = 1
    assert refresh.main(base) == 1                      # resumed at gate 3, failed in materialize
    assert not (r1 / "staging").exists()
    assert refresh.main(base) == 0


def test_rematch_all_reruns_every_page_and_survives_a_resume(driver, monkeypatch):
    tmp_path, calls, fail, base, first = driver
    argvs = {}
    inner = refresh.subprocess.call

    def call(cmd, **kw):
        if not isinstance(cmd, str):
            argvs.setdefault(cmd[3], []).append(cmd[4:])
        return inner(cmd, **kw)
    monkeypatch.setattr(refresh.subprocess, "call", call)
    fail["load"] = 1
    assert refresh.main(first + ["--rematch-all"]) == 1
    assert refresh.main(first) == 0                    # resumed without the flag: the refresh keeps it
    match = argvs["match"][0]
    assert "--force" in match and "--pages-from" not in match
    assert "--pages-from" not in argvs["materialize"][0]
    assert "--pages-from" in argvs["denorm-export"][0]  # the page-set steps before matching are unchanged


def test_without_rematch_all_matching_follows_the_page_set(driver, monkeypatch):
    tmp_path, calls, fail, base, first = driver
    argvs = {}
    inner = refresh.subprocess.call
    monkeypatch.setattr(refresh.subprocess, "call",
                        lambda cmd, **kw: (argvs.setdefault(cmd[3], []).append(cmd[4:]) if not isinstance(cmd, str)
                                           else None) or inner(cmd, **kw))
    assert refresh.main(first) == 0
    assert "--pages-from" in argvs["match"][0] and "--force" not in argvs["match"][0]
    assert "--pages-from" in argvs["materialize"][0]


def test_page_set_includes_pages_whose_instances_changed(tmp_path):
    """A revision just before the cut can be in the bundles while its metadata lands in the
    next sync file: its page is not in the new metadata, but its instances changed."""
    steps = {name: argv for name, argv, _ in refresh.steps(D, tmp_path / "snap", tmp_path / "st", "/prev",
                                                         str(tmp_path / "pq"), 4)}
    for name in ("denorm-export", "ref-name-links", "match", "materialize"):
        sets = [steps[name][i + 1] for i, a in enumerate(steps[name]) if a == "--pages-from"]
        assert sets == [str(tmp_path / "snap" / "meta"), f"{tmp_path / 'st'}/deduped/changes/retyped_pages.parquet",
                        f"{tmp_path / 'st'}/deduped/changes/citation_instances.parquet"], name
