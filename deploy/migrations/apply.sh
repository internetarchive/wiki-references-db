#!/bin/bash
# Apply the deployment migrations (docs/deployment.md §7.4): the Postgres roles, databases and
# grants a WCD deployment needs. Run on the primary, as an operator who can sudo to postgres;
# a streaming replica gets the result through replication.
#
# Every migration is idempotent, so all of them run, in order, on every deploy. A new one is
# the next number: NNNN_what.sql, read by psql (variables with -v, \gexec for conditional DDL).
#
#   deploy/migrations/apply.sh                                  # a new host
#   deploy/migrations/apply.sh -v legacy_owner=jh -v operator=jh   # a host built under one user
#   deploy/migrations/apply.sh -p 5433 ...                      # another cluster (psql options pass through)
#
# Variables: db (wcd), test_db (wcd_test); legacy_owner, a role whose objects move to the
# service roles; operator, a login role that becomes a member of wcd_pipeline and wcd_test.
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
for f in "$dir"/[0-9][0-9][0-9][0-9]_*.sql; do
  echo "== $(basename "$f")"
  # stdin, not -f: the postgres user may not be able to read the checkout
  sudo -u postgres psql -X -q -v ON_ERROR_STOP=1 -d postgres "$@" < "$f"
done
