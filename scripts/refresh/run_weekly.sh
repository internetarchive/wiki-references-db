#!/bin/bash
# One scheduled refresh (docs/runbook.md, "Weekly refresh"): `wcd refresh` with its
# settings from .env. A run that failed is resumed by the next one; flock keeps a
# manual run and the timer from overlapping. Exit status is the refresh's.
set -euo pipefail
cd "$(dirname "$0")/../.."
# settings from the repository's .env when there is one; a production host has none in the
# checkout and gives them through the unit's EnvironmentFile= (docs/deployment.md)
if [ -f ./.env ]; then set -a; . ./.env; set +a; fi
: "${REFRESH_DOMAIN:?}" "${REFRESH_SYNC_DIR:?}" "${REFRESH_SYNC_META:?}" "${REFRESH_WORK_DIR:?}"
mkdir -p "$REFRESH_WORK_DIR"
exec 9>"$REFRESH_WORK_DIR/.lock"
flock -n 9 || { echo "another refresh is running" >&2; exit 75; }
args=(--domain "$REFRESH_DOMAIN" --sync-dir "$REFRESH_SYNC_DIR" --sync-meta "$REFRESH_SYNC_META"
      --work-dir "$REFRESH_WORK_DIR" --jobs "${REFRESH_JOBS:-16}" --prune)
[ -n "${REFRESH_SETTINGS:-}" ] && args+=(--settings "$REFRESH_SETTINGS")
[ -n "${REFRESH_BEFORE:-}" ] && args+=(--before "$REFRESH_BEFORE")
[ -n "${REFRESH_PUBLISH:-}" ] && args+=(--publish "$REFRESH_PUBLISH")
uv run --frozen wcd refresh "${args[@]}" "$@" 2>&1 | tee -a "$REFRESH_WORK_DIR/refresh.log"
exit "${PIPESTATUS[0]}"
