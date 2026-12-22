"""A .env the process may not read is skipped with a warning, not an import failure
(a service user run from a development checkout whose .env belongs to someone else)."""
from __future__ import annotations

import os
import subprocess
import sys

import pytest


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file")
@pytest.mark.parametrize("module", ["wcd_pipeline.config", "wcd_api.settings"])
def test_an_unreadable_dotenv_is_skipped(tmp_path, module):
    env_file = tmp_path / ".env"
    env_file.write_text("WCD_DOTENV_PROBE=from-file\n")
    env_file.chmod(0)
    try:
        r = subprocess.run([sys.executable, "-c", f"import os, {module}; print(os.environ.get('WCD_DOTENV_PROBE'))"],
                           cwd=tmp_path, capture_output=True, text=True)
    finally:
        env_file.chmod(0o600)
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "None" and "warning: .env not loaded" in r.stderr


@pytest.mark.parametrize("module", ["wcd_pipeline.config", "wcd_api.settings"])
def test_a_readable_dotenv_is_still_loaded(tmp_path, module):
    (tmp_path / ".env").write_text("WCD_DOTENV_PROBE=from-file\n")
    r = subprocess.run([sys.executable, "-c", f"import os, {module}; print(os.environ.get('WCD_DOTENV_PROBE'))"],
                       cwd=tmp_path, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "from-file" and "warning" not in r.stderr
