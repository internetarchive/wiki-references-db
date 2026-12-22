-- 0001: the service roles (docs/deployment.md §5). Idempotent.
--   wcd_pipeline    owns the database and every table; pauses and resumes the replica's replay
--   wcd_api         the API: SELECT only (grants in 0002), read-only transactions, timeouts
--   wcd_test        owns the test database only; cannot reach the real one
--   wcd_replicator  streaming replication, nothing else
-- No role gets a password here. A role that logs in from another host gets one with
-- ALTER ROLE ... PASSWORD (scram-sha-256 over hostssl), put in that host's /etc/wcd file.

SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE', r)
  FROM unnest(ARRAY['wcd_pipeline', 'wcd_test']) AS r
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) \gexec
SELECT 'CREATE ROLE wcd_api LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE'
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'wcd_api') \gexec
SELECT 'CREATE ROLE wcd_replicator LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE'
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'wcd_replicator') \gexec

-- the API's backstops; its connections also set statement_timeout (API_STATEMENT_TIMEOUT_SECONDS)
ALTER ROLE wcd_api SET statement_timeout = '60s';
ALTER ROLE wcd_api SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE wcd_api SET default_transaction_read_only = on;

-- scripts/serving/replica.sh pauses replay around a refresh and reads replication progress
GRANT EXECUTE ON FUNCTION pg_wal_replay_pause(), pg_wal_replay_resume() TO wcd_pipeline;
GRANT pg_monitor TO wcd_pipeline;
