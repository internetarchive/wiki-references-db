"""Environment-driven settings (``.env`` is loaded like the pipeline's)."""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field

from dotenv import load_dotenv


def _load_dotenv_if_readable() -> None:
    """As ``wcd_pipeline.config``: a ``.env`` the process may not read is skipped with a
    warning, not a failure at import (the service's settings come from its environment)."""
    try:
        load_dotenv()
    except OSError as e:
        print(f"warning: .env not loaded: {e}", file=sys.stderr)


_load_dotenv_if_readable()

_DB_PARTS = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASS")


def database_url() -> str:
    url = os.getenv("DATABASE_URL")
    if not url:
        missing = [v for v in _DB_PARTS if not os.getenv(v)]
        if missing:
            raise RuntimeError(f"Set DATABASE_URL, or all of {', '.join(_DB_PARTS)} (missing: {', '.join(missing)})")
        url = (f"postgresql://{os.getenv('DB_USER')}:{os.getenv('DB_PASS')}@"
               f"{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}")
    for prefix in ("postgresql://", "postgres://"):
        if url.startswith(prefix):
            return "postgresql+psycopg2://" + url[len(prefix):]
    return url


@dataclass
class Settings:
    database_url: str
    parquet_dir: str
    default_domain: str = "en.wikipedia.org"
    cors_origins: list[str] = field(default_factory=lambda: ["*"])
    #: MediaWiki API User-Agent for title → page id resolution (``/article?url=`` title form)
    user_agent: str = "WikipediaCitationsDatabase/2.0"
    contact_email: str | None = None
    pool_size: int = 5
    #: optional TSV ``old_id<TAB>name`` exported from the v1 database's wiki_templates, so old
    #: ``/explorer/template/{id}/report`` links can be redirected (template ids were renumbered)
    legacy_template_ids: str | None = None
    #: the run that bare (unprefixed) global source ids belong to, reported as ``run_id``
    #: (builds made with WCD_RUN_ID prefix their ids ``<run id>.``)
    base_run_id: str | None = None
    #: per-request DuckDB limits (API_DUCKDB_*; not the pipeline's DUCKDB_*, which are sized
    #: for batch jobs): memory per connection, and threads
    duckdb_memory_limit: str = "1GB"
    duckdb_threads: int = 2
    #: Time limit of the API's queries, in seconds (API_STATEMENT_TIMEOUT_SECONDS; 0 = none): the
    #: Postgres statement_timeout of each query, and the budget of each DuckDB block
    #: (Database.duck). A query that runs longer is cancelled and the request answers 503.
    statement_timeout: int = 30
    #: seconds an "up to date" freshness answer is reused (an "edited since" one is kept until
    #: the next data refresh); API_FRESHNESS_TTL_SECONDS
    freshness_ttl: int = 3600

    @classmethod
    def from_env(cls) -> "Settings":
        parquet_dir = os.getenv("PARQUET_DIR")
        if not parquet_dir:
            raise RuntimeError("Set PARQUET_DIR (the Parquet tier base directory)")
        origins = os.getenv("API_CORS_ORIGINS", "*")
        return cls(
            database_url=database_url(),
            parquet_dir=parquet_dir,
            default_domain=os.getenv("API_DEFAULT_DOMAIN", "en.wikipedia.org"),
            cors_origins=[o.strip() for o in origins.split(",") if o.strip()],
            user_agent=os.getenv("WIKIPEDIA_API_USER_AGENT", "WikipediaCitationsDatabase/2.0"),
            contact_email=os.getenv("WIKIPEDIA_API_CONTACT_EMAIL") or os.getenv("CONTACT_EMAIL"),
            pool_size=int(os.getenv("API_POOL_SIZE", "5")),
            legacy_template_ids=os.getenv("API_LEGACY_TEMPLATE_IDS") or None,
            base_run_id=os.getenv("API_BASE_RUN_ID") or None,
            duckdb_memory_limit=os.getenv("API_DUCKDB_MEMORY_LIMIT", "1GB"),
            duckdb_threads=int(os.getenv("API_DUCKDB_THREADS", "2")),
            statement_timeout=int(os.getenv("API_STATEMENT_TIMEOUT_SECONDS", "30")),
            freshness_ttl=int(os.getenv("API_FRESHNESS_TTL_SECONDS", "3600")),
        )
