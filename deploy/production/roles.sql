-- Postgres roles and databases for a production host (docs/deployment.md), as the postgres
-- superuser on the primary; a streaming replica gets them from it:
--
--   sudo -u postgres psql -v ON_ERROR_STOP=1 -f deploy/production/roles.sql
--   sudo -u postgres psql -d wcd -v db=wcd -v owner=wcd_pipeline -f deploy/create_api_role.sql
--
-- Roles log in by peer authentication through the ident map in pg_hba-wcd.conf; none has a
-- password unless a connection crosses hosts (then scram-sha-256 over hostssl).

-- the pipeline: owns the database and every table in it (init-db creates them)
CREATE ROLE wcd_pipeline LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE wcd OWNER wcd_pipeline;
-- only named roles connect; PUBLIC loses CONNECT and TEMPORARY
REVOKE CONNECT, TEMPORARY ON DATABASE wcd FROM PUBLIC;
GRANT CONNECT, TEMPORARY ON DATABASE wcd TO wcd_pipeline;
-- replica.sh pauses and resumes the standby's replay around a refresh, and reads
-- replication progress (pg_stat_replication's replay columns need pg_monitor)
GRANT EXECUTE ON FUNCTION pg_wal_replay_pause(), pg_wal_replay_resume() TO wcd_pipeline;
GRANT pg_monitor TO wcd_pipeline;

-- the test database: the Postgres test tier drops its public schema. A role of its own,
-- with no way into wcd, so WCD_TEST_DATABASE_URL cannot be pointed at the real data.
CREATE ROLE wcd_test LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE wcd_test OWNER wcd_test;
REVOKE CONNECT, TEMPORARY ON DATABASE wcd_test FROM PUBLIC;
GRANT CONNECT, TEMPORARY ON DATABASE wcd_test TO wcd_test;

-- streaming replication: a role that can replicate and do nothing else (not postgres)
CREATE ROLE wcd_replicator LOGIN REPLICATION NOSUPERUSER;

-- the API's read-only role comes from deploy/create_api_role.sql (second command above)
