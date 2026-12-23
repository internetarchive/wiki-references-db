-- 0004: the refresh pauses WAL replay on the replica before its first write and resumes it
-- after publishing (scripts/serving/replica.sh pause / publish / resume, and its disk guard),
-- so the API serves one consistent snapshot throughout. Those functions are superuser-only by
-- default, and wcd_pipeline is not a superuser.
--
-- Function privileges live in pg_proc, which is per database, and replica.sh connects to the
-- WCD database. 0001 granted these while connected to `postgres` (apply.sh's -d), where they
-- have no effect on `wcd`; this grants them in the database itself. Run on the primary: the
-- grant replicates to the standby, where the functions are called. Idempotent.
\if :{?db}
\else
\set db wcd
\endif
\connect :db
GRANT EXECUTE ON FUNCTION pg_catalog.pg_wal_replay_pause() TO wcd_pipeline;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_wal_replay_resume() TO wcd_pipeline;
