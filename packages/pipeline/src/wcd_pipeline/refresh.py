"""``wcd refresh``: one incremental refresh of a built domain from a RevisionChest
``sync`` directory, from snapshot to publication.

::

    wcd refresh --domain D --sync-dir SYNC/recentchanges --sync-meta SYNC/meta --work-dir W \\
                [--settings FILE] [--before CMD] [--publish CMD] [--prune]

1. **Cut.** A snapshot of what ``sync`` has committed: every bundle that grew since
   the previous refresh, copied up to the compressed length its ``position.json``
   records (a cycle still appending is left out), and the metadata files finished
   since the previous cut. A cycle's metadata file is finished before its position
   is committed, so the files with ``mtime`` in (previous cut, this cut] are
   exactly this snapshot's, where a cut's time is when ``position.json`` was last
   written (``cut_committed_at`` in the snapshot's copy). It isn't the position's
   ``time``: that is the newest Recent Changes timestamp, wiki time, and the last
   cycle's file is finished seconds after it (plan §54). Bundles are whole files: the revisions of the first
   day that were in the previous snapshot are extracted again, and ``dedup
   --previous`` drops them.
2. **Steps.** The runbook's "Incremental updates" sequence (``init-db`` through
   ``revision-stats``), each ending with its gate, in a staging set of its own. A
   step that fails stops the refresh; re-running the same command resumes at it
   (``state/steps/<step>.done``). ``--settings`` gives per-step environment and
   ``--jobs`` (host-specific; ``scripts/refresh/`` has the enwiki ones).
3. **Publish.** ``--before`` runs once before the first step that writes the
   database (e.g. pause a serving replica); ``--publish`` runs after every gate has
   passed (e.g. copy the Parquet tier for serving and resume the replica). Both get
   ``REFRESH_ID``, ``REFRESH_DIR`` and ``PARQUET_DIR`` in their environment.
4. **Hand-over.** ``<work-dir>/last.json`` then names this refresh's position and
   deduped set, the next refresh's previous. ``--prune`` deletes the staging set of
   the refresh before (only under ``<work-dir>/refreshes``) as soon as this one's
   gate 3 has passed: only dedup reads it, and this refresh's deduped set, loaded and
   checked by then, holds all of it. On enwiki that is ~180 GB freed before match and
   materialize, the steps that need the disk (plan §39).

The first refresh after a build names its previous with ``--previous-position``
(the sync position the build or catch-up was cut at) and ``--previous-deduped``.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

LAST = "last.json"


def log(msg: str) -> None:
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} [refresh] {msg}", flush=True)


def _ts(s: str) -> float:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()


def cut(sync_dir: Path, sync_meta: Path, prev_position: dict, out: Path, domain: str) -> dict:
    """Write the snapshot of ``sync_dir`` (the directory holding ``position.json``
    and the bundles) newer than ``prev_position`` to ``out``; return a summary.
    ``bundles`` is empty when nothing was committed since."""
    # the file and its mtime from one open: sync rewrites it atomically, by rename
    with open(sync_dir / "position.json", "rb") as fp:
        committed_at = os.fstat(fp.fileno()).st_mtime
        pos = json.loads(fp.read())
    t_new, t_old = _ts(pos["time"]), _ts(prev_position["time"])
    if t_new < t_old:
        raise ValueError(f"sync position {pos['time']} is older than the previous cut {prev_position['time']}")
    bdir, mdir = out / "bundles" / domain, out / "meta"
    bdir.mkdir(parents=True, exist_ok=True)
    mdir.mkdir(parents=True, exist_ok=True)
    old = prev_position.get("bundles", {})
    bundles = []
    for name, (clen, _dlen) in sorted(pos["bundles"].items()):
        before = old.get(name, [0])[0]
        if clen == before:
            continue
        if clen < before:
            raise ValueError(f"{name}: committed length {clen} is shorter than at the previous cut ({before})")
        src = sync_dir / name
        if src.stat().st_size < clen:
            raise ValueError(f"{name}: {src.stat().st_size} bytes on disk, position says {clen}")
        with open(src, "rb") as fi, open(bdir / name, "wb") as fo:
            left = clen
            while left:
                chunk = fi.read(min(left, 1 << 24))
                if not chunk:
                    raise ValueError(f"{name}: ended before {clen} bytes")
                fo.write(chunk)
                left -= len(chunk)
        bundles.append(name)
    pending = pos.get("pending_parquet")
    # A metadata file belongs to the cut whose position.json was written after it was
    # finished. A previous position from before cut_committed_at was recorded takes the
    # old bound, its wiki time + 1 s, which is earlier than its write: files between the
    # two are taken again, and stage0-load --append skips what it already has.
    lo = prev_position.get("cut_committed_at", t_old + 1)
    meta = []
    for f in sorted(sync_meta.glob("*.parquet")):
        m = f.stat().st_mtime
        if lo < m <= committed_at and str(f) != pending and f.name != Path(pending or "").name:
            shutil.copy2(f, mdir / f.name)
            meta.append(f.name)
    pos["cut_committed_at"] = committed_at
    (out / "position.json").write_text(json.dumps(pos))
    summary = {"from": prev_position["time"], "to": pos["time"], "committed_at": committed_at,
               "bundles": bundles, "meta": meta}
    (out / "cut.json").write_text(json.dumps(summary, indent=1))
    return summary


def steps(domain: str, snap: Path, staging: Path, prev_deduped: str, parquet_dir: str, jobs: int,
          rematch_all: bool = False):
    """``(name, wcd argv, keep going on failure)`` in the runbook's refresh order. With
    ``rematch_all`` (a matcher change), 6a-6c re-run every bucket and materialize every
    page instead of the refresh's page set."""
    j, meta, s = str(jobs), str(snap / "meta"), str(staging)
    # the touched pages (new metadata), the pages citing a retyped citation, and the pages
    # whose citation instances changed: a revision just before the cut can be in the
    # bundles while its metadata lands in the next sync file (plan §39)
    pages = ["--pages-from", meta, "--pages-from", f"{s}/deduped/changes/retyped_pages.parquet",
             "--pages-from", f"{s}/deduped/changes/citation_instances.parquet"]
    matched = ["--force"] if rematch_all else pages
    return [
        ("init-db", ["init-db"], False),          # tables added since the build (creates only missing ones)
        ("stage0-load", ["stage0-load", "--domain", domain, "--metadata", meta, "--append",
                         "--parquet-dir", parquet_dir, "--jobs", j], False),
        ("extract", ["extract-all", "-d", str(snap / "bundles" / domain), "-o", s, "--domain", domain,
                     "--parquet-dir", parquet_dir, "--jobs", j], False),
        ("dedup", ["dedup", "-d", s, "--previous", prev_deduped], False),
        ("load", ["load", "-d", s, "--changes", "--jobs", j], False),
        ("gate-3", ["gate", "3", "--domain", domain, "--changes", s], False),
        ("parts", ["parts", "--domain", domain, "--jobs", j, "--resume", "--redo-from",
                   f"{s}/deduped/changes/normalized_citations.parquet"], False),
        ("denorm-export", ["denorm-export", "--domain", domain, *pages], False),
        ("ref-name-links", ["ref-name-links", "--domain", domain, *pages], False),
        # 6a-6c for the page set; a bucket that fails (out of memory) keeps no _SUCCESS
        # and match-big runs it alone, with that step's (larger) settings
        ("match", ["match", "--domain", domain, "--jobs", j, "--skip-global", *matched], True),
        ("match-big", ["match", "--domain", domain, "--jobs", "1", "--skip-global"], False),
        ("match-global", ["match", "--domain", domain, "--jobs", "1"], False),
        ("materialize", ["materialize", "--domain", domain, "--force", *([] if rematch_all else pages)], False),
        ("revision-stats", ["revision-stats", "--domain", domain, "--jobs", j], False),
        # what the wiki deleted or hid since: needs the new log events (stage0-load) and the
        # new revisions' citation_history (extract); before publish, so nothing hidden is served
        ("tombstones", ["tombstones", "--domain", domain, "--parquet-dir", parquet_dir], False),
    ]


def _marker(state: Path, name: str) -> Path:
    return state / f"{name}.done"


def _done(state: Path, name: str, seconds: float, rc: int = 0) -> None:
    _marker(state, name).write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {seconds:.0f}s rc={rc}\n")


def _hook(cmd: str, env: dict, logfile: Path) -> int:
    with open(logfile, "a") as out:
        return subprocess.call(cmd, shell=True, stdout=out, stderr=subprocess.STDOUT, env=env)


def run(args) -> int:
    work = Path(args.work_dir)
    last_file = work / LAST
    if last_file.exists():
        last = json.loads(last_file.read_text())
    elif args.previous_position and args.previous_deduped:
        last = {"id": None, "position": args.previous_position, "deduped": args.previous_deduped}
    else:
        log(f"no {last_file}: give --previous-position and --previous-deduped for the first refresh")
        return 2
    open_runs = sorted(p for p in (work / "refreshes").glob("*") if not (p / "PUBLISHED").exists()) \
        if (work / "refreshes").exists() else []
    if open_runs:
        rdir = open_runs[-1]
        log(f"resuming {rdir.name}")
    else:
        rdir = work / "refreshes" / time.strftime("%Y%m%dT%H%MZ", time.gmtime())
    snap, staging, state, logs = rdir / "snapshot", rdir / "staging", rdir / "state" / "steps", rdir / "logs"
    for d in (state, logs):
        d.mkdir(parents=True, exist_ok=True)
    settings = json.loads(Path(args.settings).read_text()) if args.settings else {}
    # --rematch-all belongs to the refresh it started: a resumed run keeps it
    opts_file = rdir / "options.json"
    opts = json.loads(opts_file.read_text()) if opts_file.exists() else {"rematch_all": bool(args.rematch_all)}
    if not opts_file.exists():
        opts_file.write_text(json.dumps(opts))
    if opts["rematch_all"]:
        log("re-matching every page (6a-6c and materialize over the whole domain)")
    env = {**os.environ, "PARQUET_DIR": args.parquet_dir, "STAGING_DIR": str(staging), "WCD_RUN_ID": args.run_id,
           "REFRESH_ID": rdir.name, "REFRESH_DIR": str(rdir)}

    if not _marker(state, "cut").exists():
        t = time.time()
        prev_pos = json.loads(Path(last["position"]).read_text())
        summary = cut(Path(args.sync_dir), Path(args.sync_meta), prev_pos, snap, args.domain)
        log(f"cut {summary['from']} → {summary['to']}: {len(summary['bundles'])} bundle(s), "
            f"{len(summary['meta'])} metadata file(s)")
        if not summary["bundles"]:
            log("nothing committed since the previous refresh")
            shutil.rmtree(rdir)
            return 0
        _done(state, "cut", time.time() - t)

    for name, argv, keep in steps(args.domain, snap, staging, last["deduped"], args.parquet_dir, args.jobs,
                                  opts["rematch_all"]):
        if name == "init-db" and args.before and not _marker(state, "before").exists():
            log(f"before: {args.before}")
            if _hook(args.before, env, logs / "before.log"):
                log(f"before FAILED; see {logs / 'before.log'}")
                return 1
            _done(state, "before", 0)
        if args.prune and name == "parts" and last.get("id"):
            _prune(work, last["id"])           # gate 3 has passed: the previous deduped set is spent
        if _marker(state, name).exists():
            log(f"step {name}: done earlier")
            continue
        step_env = dict(settings.get(name, {}))
        if "--jobs" in step_env and "--jobs" in argv:     # a per-step --jobs from the settings file
            argv = list(argv)
            argv[argv.index("--jobs") + 1] = str(step_env.pop("--jobs"))
        step_env.pop("--jobs", None)
        logfile = logs / f"step-{name}.log"
        log(f"step {name}: wcd {' '.join(argv)}  (log: {logfile})")
        t = time.time()
        with open(logfile, "a") as out:
            rc = subprocess.call([sys.executable, "-m", "wcd_pipeline.cli", *argv], stdout=out,
                                 stderr=subprocess.STDOUT, env={**env, **step_env})
        if rc and not keep:
            log(f"step {name} FAILED (exit {rc}, {time.time() - t:.0f}s); see {logfile}. Fix, then re-run: "
                "finished steps are skipped")
            return 1
        _done(state, name, time.time() - t, rc)
        log(f"step {name}: {'ok' if rc == 0 else f'exit {rc}, continuing'} ({time.time() - t:.0f}s)")

    if args.publish and not _marker(state, "publish").exists():
        log(f"publish: {args.publish}")
        t = time.time()
        if _hook(args.publish, env, logs / "publish.log"):
            log(f"publish FAILED; see {logs / 'publish.log'}. Re-run to try again (the steps are done)")
            return 1
        _done(state, "publish", time.time() - t)

    prev_id = last.get("id")
    new_last = {"id": rdir.name, "position": str(snap / "position.json"), "deduped": str(staging / "deduped"),
                "published": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    tmp = last_file.with_suffix(".tmp")
    tmp.write_text(json.dumps(new_last, indent=1))
    os.replace(tmp, last_file)
    (rdir / "PUBLISHED").write_text(new_last["published"] + "\n")
    log(f"refresh {rdir.name} done; {last_file} names it as the next one's previous")
    if args.prune and prev_id:
        _prune(work, prev_id)
    return 0


def _prune(work: Path, prev_id: str) -> None:
    old = work / "refreshes" / prev_id / "staging"
    if old.exists():
        shutil.rmtree(old)
        log(f"pruned {old}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="wcd refresh", description=__doc__.split("\n\n")[0])
    ap.add_argument("--domain", required=True)
    ap.add_argument("--sync-dir", required=True, help="the sync's bundle directory (holds position.json)")
    ap.add_argument("--sync-meta", required=True, help="the sync's --parquet metadata directory")
    ap.add_argument("--work-dir", required=True, help="refreshes/<id>/ and last.json live here")
    ap.add_argument("--parquet-dir", default=os.getenv("PARQUET_DIR"), help="Parquet tier (default PARQUET_DIR)")
    ap.add_argument("--run-id", default=os.getenv("WCD_RUN_ID"),
                    help="the build's run id, so 6d keeps its global source ids (default WCD_RUN_ID)")
    ap.add_argument("--jobs", type=int, default=16)
    ap.add_argument("--settings", help="JSON {step: {VAR: value}}: per-step environment")
    ap.add_argument("--before", help="shell command run before the first database write")
    ap.add_argument("--publish", help="shell command run after every gate has passed")
    ap.add_argument("--prune", action="store_true", help="delete the previous refresh's staging set once this refresh's gate 3 has passed")
    ap.add_argument("--rematch-all", action="store_true",
                    help="after a matcher change: re-run 6a-6c and materialize for every page, not just the "
                         "refresh's page set (kept when the refresh is resumed)")
    ap.add_argument("--previous-position", help="first refresh only: the position.json the build was cut at")
    ap.add_argument("--previous-deduped", help="first refresh only: the build's deduped staging set")
    args = ap.parse_args(argv)
    if not args.parquet_dir or not args.run_id:
        ap.error("--parquet-dir/PARQUET_DIR and --run-id/WCD_RUN_ID are required")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
