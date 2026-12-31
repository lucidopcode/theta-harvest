from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from theta_harvest.cli import (
    _all_requested_dates_complete,
    _remove_requested_markers,
    main,
)
from theta_harvest.completion import marker_path, write_completion_marker


def test_complete_range_skips_and_force_invalidates_before_client(
    tmp_path: Path,
) -> None:
    symbols = ("AAPL", "NVDA")
    start_date = date(2026, 9, 12)
    end_date = date(2026, 9, 13)
    for symbol in symbols:
        for data_date in (start_date, end_date):
            write_completion_marker(
                tmp_path,
                symbol,
                data_date,
                status="no_data",
                row_count=0,
                checked_expirations=set(),
                written_expirations=set(),
            )

    assert _all_requested_dates_complete(
        tmp_path, symbols, start_date, end_date
    )

    _remove_requested_markers(tmp_path, symbols, start_date, end_date)

    assert not _all_requested_dates_complete(
        tmp_path, symbols, start_date, end_date
    )
    for symbol in symbols:
        for data_date in (start_date, end_date):
            assert not marker_path(tmp_path, symbol, data_date).exists()


def test_clickhouse_mode_rejects_force_before_loading_config() -> None:
    exit_code = main(
        [
            "--start-date", "2026-09-15",
            "--end-date", "2026-09-15",
            "--storage", "clickhouse",
            "--force",
            "--config", "does-not-exist.toml",
        ]
    )
    assert exit_code == 2


@pytest.mark.parametrize("options", [
    ["--dataset", "all"],
    ["--dataset", "quote", "iv", "bar", "greeks"],
    ["--dataset", "activity", "oi"],
    ["--dataset", "event"],
    ["--storage", "clickhouse", "--interval", "1h"],
    ["--interval", "1m"],
])
def test_dataset_and_interval_are_required_together(tmp_path, capsys, options):
    assert main([
        "--start-date", "2026-09-15", "--end-date", "2026-09-15",
        "--config", str(tmp_path / "missing.toml"), *options,
    ]) == 2
    assert "--interval" in capsys.readouterr().err


def test_invalid_interval_rejected_by_argument_parser(capsys):
    with pytest.raises(SystemExit) as exc:
        main([
            "--start-date", "2026-09-15", "--end-date", "2026-09-15",
            "--dataset", "quote", "--interval", "5m",
        ])
    assert exc.value.code == 2
    assert "--interval" in capsys.readouterr().err
