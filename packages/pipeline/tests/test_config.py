"""DuckDB connections opened by the stages take their limits from the environment."""
from wcd_pipeline.config import duckdb_connect


def test_duckdb_connect_applies_limits(monkeypatch, tmp_path):
    monkeypatch.setenv("DUCKDB_MEMORY_LIMIT", "1GB")
    monkeypatch.setenv("DUCKDB_TEMP_DIRECTORY", str(tmp_path))
    monkeypatch.setenv("DUCKDB_THREADS", "2")
    con = duckdb_connect()
    mem, tmp, threads = con.execute("SELECT current_setting('memory_limit'), current_setting('temp_directory'), "
                                    "current_setting('threads')").fetchone()
    assert mem in ("1.0 GiB", "953.6 MiB", "1.0 GB") and int(threads) == 2
    # each connection spills into its own directory under DUCKDB_TEMP_DIRECTORY (DuckDB's
    # spill file names are the same in every process)
    other = duckdb_connect().execute("SELECT current_setting('temp_directory')").fetchone()[0]
    assert tmp.startswith(str(tmp_path) + "/") and other.startswith(str(tmp_path) + "/") and tmp != other


def test_duckdb_connect_defaults_when_unset(monkeypatch):
    monkeypatch.delenv("DUCKDB_MEMORY_LIMIT", raising=False)
    monkeypatch.delenv("DUCKDB_TEMP_DIRECTORY", raising=False)
    assert duckdb_connect().execute("SELECT 1").fetchone() == (1,)


def _spill_heavy(con):
    """A sort that cannot fit in 64 MB, so DuckDB must spill."""
    con.execute("SET memory_limit = '64MB'; SET threads = 1; SET preserve_insertion_order = false")
    return con.execute("SELECT count(*) FROM (SELECT md5(i::VARCHAR) || repeat('x', 40) AS s "
                       "FROM range(2500000) t(i) ORDER BY s)").fetchone()[0]


def test_spill_goes_to_duckdb_temp_directory_from_a_read_only_working_directory(monkeypatch, tmp_path):
    # wcd-refresh runs from the read-only app tree; DuckDB's default spill is .tmp there
    import duckdb
    import pytest

    from wcd_pipeline.config import set_spill_directory

    cwd = tmp_path / "app"
    cwd.mkdir()
    cwd.chmod(0o555)
    monkeypatch.chdir(cwd)
    monkeypatch.delenv("DUCKDB_TEMP_DIRECTORY", raising=False)
    try:
        with pytest.raises(duckdb.IOException, match="Read-only|Permission denied"):
            _spill_heavy(duckdb.connect())
        monkeypatch.setenv("DUCKDB_TEMP_DIRECTORY", str(tmp_path / "spill"))
        con = duckdb.connect()
        set_spill_directory(con)
        assert _spill_heavy(con) == 2500000
        assert con.execute("SELECT current_setting('temp_directory')").fetchone()[0].startswith(str(tmp_path / "spill") + "/")
    finally:
        cwd.chmod(0o755)


def test_an_explicit_spill_directory_wins(monkeypatch, tmp_path):
    import duckdb

    from wcd_pipeline.config import set_spill_directory

    monkeypatch.setenv("DUCKDB_TEMP_DIRECTORY", str(tmp_path / "env"))
    con = duckdb.connect()
    set_spill_directory(con, str(tmp_path / "given"))
    assert con.execute("SELECT current_setting('temp_directory')").fetchone()[0] == str(tmp_path / "given")


def test_every_stage_connection_sets_its_spill_directory():
    """A bare duckdb.connect() in a stage must be followed by set_spill_directory (or go
    through duckdb_connect): otherwise it spills into the working directory."""
    import re
    from pathlib import Path

    import wcd_pipeline

    bare = []
    for path in Path(wcd_pipeline.__file__).parent.glob("*.py"):
        if path.name == "config.py":
            continue
        lines = path.read_text().splitlines()
        for i, line in enumerate(lines):
            if re.search(r"\bduckdb\.connect\(", line):
                following = "\n".join(lines[i + 1:i + 6])
                if "set_spill_directory(" not in following:
                    bare.append(f"{path.name}:{i + 1}")
    assert not bare, bare
