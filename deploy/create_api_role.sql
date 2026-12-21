-- A read-only role for the API service (wcd-api).
--
-- Run as the postgres superuser on the primary (a streaming replica gets the role and the
-- grants from it), naming the database and the role that owns its tables:
--
--   sudo -u postgres psql -d wcd -v db=wcd -v owner=jh -f deploy/create_api_role.sql
--
-- Authentication. On the serving host the API runs as the OS user that owns the data (jh)
-- and connects over the local socket, so the role logs in by peer authentication with an
-- ident map, in pg_hba.conf and pg_ident.conf of every cluster it reads (primary and
-- replica), above the catch-all `local all all peer` line, then `SELECT pg_reload_conf()`:
--
--   pg_hba.conf:    local   wcd   wcd_api   peer map=wcd_api
--   pg_ident.conf:  wcd_api   jh   wcd_api
--
-- and the service sets PGUSER=wcd_api (deploy/wcd-api.service), since DATABASE_URL, which
-- scripts/serving/replica.sh rewrites on every publish, names no user.
--
-- A host whose API connects over TCP gives the role a password instead: add -v pw="$PW"
-- (from `openssl rand -hex 24`, into the service's env file with umask 077, never onto the
-- screen) and put wcd_api:$PW in DATABASE_URL.
--
-- SELECT only, on every table the owner has now and creates later (init-db recreates
-- tables on some re-runs). The role's own timeouts are a backstop: the API also sets
-- statement_timeout per connection (API_STATEMENT_TIMEOUT_SECONDS, 30 s), which takes
-- precedence. Temporary tables are revoked from PUBLIC; the owner keeps them.

\if :{?pw}
CREATE ROLE wcd_api LOGIN NOINHERIT PASSWORD :'pw';
\else
CREATE ROLE wcd_api LOGIN NOINHERIT;
\endif
GRANT CONNECT ON DATABASE :"db" TO wcd_api;
REVOKE TEMPORARY ON DATABASE :"db" FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO wcd_api;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO wcd_api;
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner" IN SCHEMA public GRANT SELECT ON TABLES TO wcd_api;
ALTER ROLE wcd_api SET statement_timeout = '60s';
ALTER ROLE wcd_api SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE wcd_api SET default_transaction_read_only = on;
