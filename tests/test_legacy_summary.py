from datetime import date, datetime
from pathlib import Path
from unittest.mock import Mock, call

import polars as pl
import pytest

from theta_harvest.clickhouse_pipeline import ClickHouseThetaOptionHarvester
from theta_harvest.streaming_pipeline import ThetaOptionHarvester


FIRST, SECOND, THIRD, EXPIRY = (date(2026, 9, day) for day in (14, 15, 16, 18))


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Mock:
    monkeypatch.setattr("theta_harvest.pipeline.time.sleep", lambda _: None)
    api = Mock()
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": [EXPIRY]})
    api.option_list_dates.return_value = pl.DataFrame({"date": [FIRST, SECOND]})
    api.option_history_ohlc.side_effect = lambda **kw: pl.DataFrame({
        "symbol": [kw["symbol"]], "expiration": [kw["expiration"]],
        "strike": [100.0], "right": ["CALL"],
        "timestamp": [datetime.combine(kw["date"], datetime.min.time())],
    })
    api.option_history_quote.return_value = pl.DataFrame()
    api.option_history_greeks_all.return_value = pl.DataFrame()
    return api


def test_csv_counts_only_completed_days_and_skips_markers(client: Mock, tmp_path: Path) -> None:
    notifier = Mock()
    harvester = ThetaOptionHarvester(client, tmp_path, notifier)
    harvester.run(("NVDA",), FIRST, FIRST)
    notifier.reset_mock()

    result = harvester.run(("NVDA",), FIRST, THIRD)

    assert result.exit_code == 0
    assert notifier.summary.record.call_args_list == [
        call("NVDA", FIRST, "CHAIN", "SKIPPED"),
        call("NVDA", SECOND, "CHAIN", "COMPLETE", rows=1),
        call("NVDA", THIRD, "CHAIN", "NO_DATA"),
    ]


def test_partial_csv_reports_failed_expiration_and_cause(client: Mock, tmp_path: Path) -> None:
    client.option_list_expirations.return_value = pl.DataFrame({"expiration": [FIRST, SECOND, EXPIRY]})

    def quote(**kwargs: object) -> pl.DataFrame:
        if kwargs["expiration"] != FIRST:
            raise TimeoutError("quote timeout")
        return pl.DataFrame()

    client.option_history_quote.side_effect = quote
    notifier = Mock()
    result = ThetaOptionHarvester(client, tmp_path, notifier).run(("NVDA",), FIRST, FIRST)

    assert result.exit_code == 1 and result.written_files["NVDA"]
    notifier.summary.record.assert_called_once()
    outcome = notifier.summary.record.call_args
    assert outcome.args == ("NVDA", FIRST, "CHAIN", "FAILED")
    reasons = outcome.kwargs["reasons"]
    assert len(reasons) == 2
    for reason, expiration in zip(reasons, (SECOND, EXPIRY), strict=True):
        assert "option_history_quote" in reason and f"expiration={expiration}" in reason
        assert "TimeoutError: quote timeout" in reason


@pytest.mark.parametrize("day", [FIRST, THIRD])
def test_csv_marker_failure_does_not_count_as_success(
    client: Mock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, day: date
) -> None:
    monkeypatch.setattr(
        "theta_harvest.streaming_pipeline.write_completion_marker",
        Mock(side_effect=OSError("disk full")),
    )
    notifier = Mock()
    result = ThetaOptionHarvester(client, tmp_path, notifier).run(("NVDA",), day, day)

    assert result.exit_code == 1
    notifier.summary.record.assert_called_once()
    outcome = notifier.summary.record.call_args
    assert outcome.args == ("NVDA", day, "CHAIN", "FAILED")
    reason, = outcome.kwargs["reasons"]
    assert "completion_marker" in reason and "OSError: disk full" in reason


@pytest.mark.parametrize("operation", ["option_list_dates", "option_list_expirations"])
def test_discovery_failure_counts_only_affected_pending_days(client: Mock, operation: str) -> None:
    client.option_list_expirations.return_value = pl.DataFrame({"expiration": [SECOND]})
    getattr(client, operation).side_effect = ValueError("bad data")
    notifier = Mock()
    harvester = ClickHouseThetaOptionHarvester(client, Mock(), {("NVDA", SECOND)}, notifier)

    result = harvester.run(("NVDA",), FIRST, THIRD)

    assert result.exit_code == 1
    calls = notifier.summary.record.call_args_list
    assert len(calls) == 3
    expected_last = "NO_DATA" if operation == "option_list_dates" else "FAILED"
    assert {item.args[1]: item.args[3] for item in calls} == {
        FIRST: "FAILED", SECOND: "SKIPPED", THIRD: expected_last,
    }
    for item in calls:
        if item.args[3] == "FAILED":
            reason, = item.kwargs["reasons"]
            assert operation in reason and "ValueError: bad data" in reason


@pytest.mark.parametrize("empty", [False, True])
def test_clickhouse_error_preserves_finished_day_and_stops(client: Mock, empty: bool) -> None:
    storage, notifier = Mock(), Mock()
    if empty:
        client.option_list_dates.return_value = pl.DataFrame({"date": [FIRST]})
        storage.write_no_data.side_effect = OSError("progress failed")
    else:
        storage.insert_day.side_effect = [None, OSError("insert failed")]
    harvester = ClickHouseThetaOptionHarvester(client, storage, set(), notifier)

    with pytest.raises(OSError, match="failed"):
        harvester.run(("NVDA",), FIRST, THIRD)

    success, failure = notifier.summary.record.call_args_list
    assert success == call("NVDA", FIRST, "CHAIN", "COMPLETE", rows=1)
    assert failure.args == ("NVDA", SECOND, "CHAIN", "FAILED")
    reason, = failure.kwargs["reasons"]
    assert "clickhouse_" in reason and "OSError:" in reason
