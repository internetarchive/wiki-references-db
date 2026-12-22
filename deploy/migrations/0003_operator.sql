-- 0003: with -v operator=<role>, an operator's login role becomes a member of wcd_pipeline and
-- wcd_test, so it can query and maintain the data (and run the test tier) without being the
-- owner. Objects it creates directly are its own: run pipeline steps as the wcd-pipeline OS
-- user (docs/deployment.md §9). Idempotent; nothing without the variable.
\if :{?operator}
GRANT wcd_pipeline TO :"operator";
GRANT wcd_test TO :"operator";
\endif
