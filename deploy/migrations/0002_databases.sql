-- 0002: the databases, their owners and who may connect (docs/deployment.md §5). Idempotent.
-- With -v legacy_owner=<role>, a database built before the service roles (every object owned
-- by one login role) is handed over: its objects to wcd_pipeline, the test database's to wcd_test.
\if :{?db}
\else
\set db wcd
\endif
\if :{?test_db}
\else
\set test_db wcd_test
\endif

SELECT format('CREATE DATABASE %I OWNER wcd_pipeline', :'db')
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db') \gexec
SELECT format('CREATE DATABASE %I OWNER wcd_test', :'test_db')
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'test_db') \gexec

\connect :db
SET lock_timeout = '60s';
\if :{?legacy_owner}
REASSIGN OWNED BY :"legacy_owner" TO wcd_pipeline;
\endif
ALTER DATABASE :"db" OWNER TO wcd_pipeline;
-- only named roles connect: PUBLIC loses CONNECT and TEMPORARY
REVOKE CONNECT, TEMPORARY ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO wcd_api;
GRANT USAGE ON SCHEMA public TO wcd_api;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO wcd_api;
-- tables init-db creates later
ALTER DEFAULT PRIVILEGES FOR ROLE wcd_pipeline IN SCHEMA public GRANT SELECT ON TABLES TO wcd_api;

\connect :test_db
\if :{?legacy_owner}
REASSIGN OWNED BY :"legacy_owner" TO wcd_test;
\endif
ALTER DATABASE :"test_db" OWNER TO wcd_test;
REVOKE CONNECT, TEMPORARY ON DATABASE :"test_db" FROM PUBLIC;
