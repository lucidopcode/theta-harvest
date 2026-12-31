from importlib.metadata import version
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


BASH = shutil.which("bash")
if os.name == "nt":
    git = shutil.which("git")
    BASH = shutil.which("bash", path=str(Path(git).parents[1] / "bin")) if git else None

pytestmark = pytest.mark.skipif(not BASH, reason="需要 Bash 或 Git Bash")


@pytest.mark.parametrize(("options", "exit_code", "upgrade"), [
    ([], 0, False),
    (["--dataset", "all", "--interval", "1m"], 0, True),
    (["--storage", "clickhouse", "--interval=1h", "--dataset=QUOTE"], 0, False),
    (["--dataset", "quote", "--interval", "1h", "--config", "custom config.toml"], 0, False),
    (["--dataset", "bar", "greeks,iv", "--dataset", "oi", "--interval=1m", "--config=custom config.toml"], 0, False),
    (["--storage", "clickhouse"], 0, False),
    (["--storage", "csv", "--force"], 0, False),
    (["--dataset", "quote", "--interval", "1m", "--force"], 2, False),
])
def test_service_start(tmp_path, options, exit_code, upgrade):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copy(Path(__file__).parents[1] / "scripts/theta-harvest.sh", scripts)
    custom = any(arg.startswith("--config") for arg in options)
    (tmp_path / ("custom config.toml" if custom else "config.toml")).touch()
    pin = "0.0.0" if upgrade else version("thetadata")
    (tmp_path / "requirements.txt").write_text(f"thetadata=={pin}\n", encoding="utf-8", newline="\n")

    # Only run the interpreter checks. Neither pip nor the collector may run.
    bin_dir = tmp_path / ".venv/bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text(
        r"""#!/usr/bin/env bash
case "$1" in
  -c) exec "$TEST_PYTHON" "$@" ;;
  -m) printf '%s\n' "$@" > pip-args ;;
  */main.py)
    shift
    printf '%s\n' "$@" > cli-args
    echo "collector output"
    exit "$TEST_RESULT" ;;
  *) exit 99 ;;
esac
""",
        encoding="utf-8", newline="\n",
    )
    python.chmod(0o755)
    result = subprocess.run(
        [BASH, "-c", 'export PATH="$PWD/.venv/bin:/usr/bin:$PATH"; exec bash scripts/theta-harvest.sh "$@"',
         "test", "start", "2026-09-15", "2026-09-16", *options],
        cwd=tmp_path,
        env={**os.environ, "TEST_PYTHON": Path(sys.executable).as_posix(), "TEST_RESULT": str(exit_code)},
        capture_output=True, text=True, encoding="utf-8", timeout=20,
    )
    assert result.returncode == exit_code, result.stdout + result.stderr
    assert (tmp_path / "cli-args").read_text(encoding="utf-8").splitlines() == [
        "--start-date", "2026-09-15", "--end-date", "2026-09-16", *options,
    ]
    assert not (tmp_path / "run/theta-harvest.pid").exists()
    assert (tmp_path / "pip-args").exists() == upgrade
    if upgrade:
        args = (tmp_path / "pip-args").read_text(encoding="utf-8").splitlines()
        assert args[:4] == ["-m", "pip", "install", "-r"]
        assert args[4].endswith("/requirements.txt")
    if exit_code:
        assert "collector output" in result.stderr
    else:
        assert "completed successfully" in result.stdout


@pytest.mark.parametrize("options", [
    ["--dataset", "activity", "oi"],
    ["--dataset=all"],
    ["--dataset", "bar", "--interval"],
    ["--dataset", "iv", "--interval=5m"],
    ["--interval", "1h"],
])
def test_service_rejects_invalid_interval_before_runtime(tmp_path, options):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copy(Path(__file__).parents[1] / "scripts/theta-harvest.sh", scripts)
    result = subprocess.run(
        [BASH, "-c", 'export PATH="/usr/bin:$PATH"; exec bash scripts/theta-harvest.sh "$@"',
         "test", "start", "2026-09-15", "2026-09-16", *options],
        cwd=tmp_path, capture_output=True, text=True, encoding="utf-8", timeout=20,
    )
    assert result.returncode == 2, result.stdout + result.stderr
    assert "--interval" in result.stderr
    assert not (tmp_path / ".venv").exists()
    assert not (tmp_path / "run/theta-harvest.pid").exists()
