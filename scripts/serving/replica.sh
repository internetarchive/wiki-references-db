#!/bin/bash
# Serve the WCD from a streaming replica that stands still while a refresh runs, and
# switch it to the refreshed data in one step after every gate has passed
# (docs/runbook.md, "Serving during a refresh"). Used as `wcd refresh` hooks:
#
#   wcd refresh ... --before 'scripts/serving/replica.sh pause' --publish 'scripts/serving/replica.sh publish'
#
#   pause    pause WAL replay on the replica and start the disk guard
#   publish  1. copy the Parquet tier into a new serving snapshot (hard links to the
#               previous snapshot for unchanged files, never to the live tier)
#            2. serve from the primary, which is consistent once the refresh is done,
#               with the new snapshot
#            3. resume replay and wait until the replica has replayed the refresh
#            4. serve from the replica again; delete older snapshots
#   resume   resume replay (what the guard does when the disk runs low)
#   guard    while replay is paused, resume it if free space falls below
#            SERVING_MIN_FREE_GB: a full disk would stop the primary too
#   status   replay state, lag and the serving settings
#
# The API reads $SERVING_DIR/api.env after the repository's .env (systemd
# EnvironmentFile=-), so DATABASE_URL and PARQUET_DIR there decide what it serves.
set -euo pipefail
SERVING_DIR=${SERVING_DIR:-/app/wcd/data/serving}
LIVE_PARQUET=${LIVE_PARQUET:-${PARQUET_DIR:?set PARQUET_DIR to the live Parquet tier}}
PRIMARY_URL=${PRIMARY_URL:-postgresql:///wcd?port=5432}
REPLICA_URL=${REPLICA_URL:-postgresql:///wcd?port=5433}
API_SERVICE=${API_SERVICE:-wcd-api}
MIN_FREE_GB=${SERVING_MIN_FREE_GB:-150}
mkdir -p "$SERVING_DIR"
log() { echo "[$(date -u +%FT%TZ)] replica: $*" | tee -a "$SERVING_DIR/serving.log" >&2; }
rq() { psql "$REPLICA_URL" -XAtqc "$1"; }
pq() { psql "$PRIMARY_URL" -XAtqc "$1"; }
free_gb() { df -BG --output=avail "$SERVING_DIR" | tail -1 | tr -dc 0-9; }

serve() {  # serve DATABASE_URL PARQUET_DIR: point the API at them and restart it
  printf 'DATABASE_URL=%s\nPARQUET_DIR=%s\n' "$1" "$2" > "$SERVING_DIR/api.env.tmp"
  mv "$SERVING_DIR/api.env.tmp" "$SERVING_DIR/api.env"
  sudo systemctl restart "$API_SERVICE"
  for _ in $(seq 60); do
    curl -sf -o /dev/null "http://${API_HOST:-127.0.0.1}:${API_PORT:-8000}/healthz" && { log "serving $1 with $2"; return 0; }
    sleep 1
  done
  log "the API did not come back after the restart"; return 1
}

case "${1:-}" in
  pause)
    [ "$(rq 'select pg_is_in_recovery()')" = t ] || { log "$REPLICA_URL is not a standby"; exit 1; }
    rq 'select pg_wal_replay_pause()' >/dev/null
    log "replay paused at $(rq 'select pg_last_wal_replay_lsn()') (refresh ${REFRESH_ID:-?})"
    setsid nohup "$0" guard >> "$SERVING_DIR/serving.log" 2>&1 < /dev/null &
    ;;
  resume)
    rq 'select pg_wal_replay_resume()' >/dev/null
    log "replay resumed"
    ;;
  guard)
    while [ "$(rq 'select pg_get_wal_replay_pause_state()')" != "not paused" ]; do
      if [ "$(free_gb)" -lt "$MIN_FREE_GB" ]; then
        log "only $(free_gb) GB free (< $MIN_FREE_GB): resuming replay; the public data is no longer frozen"
        rq 'select pg_wal_replay_resume()' >/dev/null
        break
      fi
      sleep 60
    done
    ;;
  publish)
    id=${REFRESH_ID:-$(date -u +%Y%m%dT%H%MZ)}
    new="$SERVING_DIR/parquet-$id"
    prev=$([ -d "$SERVING_DIR/parquet" ] && readlink -f "$SERVING_DIR/parquet" || true)
    log "copying $LIVE_PARQUET to $new${prev:+ (unchanged files linked to $prev)}"
    rsync -a --delete ${prev:+--link-dest="$prev"} "$LIVE_PARQUET/" "$new.partial/"
    mv "$new.partial" "$new"
    ln -sfn "$new" "$SERVING_DIR/parquet.next" && mv -T "$SERVING_DIR/parquet.next" "$SERVING_DIR/parquet"
    serve "$PRIMARY_URL" "$SERVING_DIR/parquet"
    target=$(pq 'select pg_current_wal_lsn()')
    rq 'select pg_wal_replay_resume()' >/dev/null
    log "replay resumed; waiting for the replica to reach $target"
    until [ "$(rq "select pg_last_wal_replay_lsn() >= '$target'::pg_lsn")" = t ]; do sleep 30; done
    serve "$REPLICA_URL" "$SERVING_DIR/parquet"
    for d in "$SERVING_DIR"/parquet-*; do
      [ "$d" = "$new" ] || { rm -rf "$d"; log "deleted $d"; }
    done
    ;;
  status)
    echo "replay: $(rq 'select pg_get_wal_replay_pause_state()'), replayed $(rq 'select pg_last_wal_replay_lsn()'), primary at $(pq 'select pg_current_wal_lsn()')"
    echo "behind: $(rq 'select now() - pg_last_xact_replay_timestamp()')"
    echo "serving: $(tr '\n' ' ' < "$SERVING_DIR/api.env" 2>/dev/null || echo 'repository .env')"
    echo "free: $(free_gb) GB"
    ;;
  *) sed -n '2,25p' "$0"; exit 2 ;;
esac
