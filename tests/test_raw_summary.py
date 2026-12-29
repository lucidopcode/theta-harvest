"""Dataset reporting uses only the in-memory storage and fake ThetaData feed."""

from datetime import timedelta
from unittest.mock import Mock

import polars as pl
import pytest

from test_raw_pipeline import DAY, EXP, SYNTHETIC_CLOCK, MemoryStore, client
from theta_harvest.raw_pipeline import ALL_DATASETS, RawHarvester
from theta_harvest.raw_sdk import AccessDenied, RawSDK, ResponseTooLarge
from theta_harvest.raw_writer import WriteExhausted


def harvester(store, api, *datasets):
    notifier = Mock(secrets=("test-secret",), webhook_url="https://example.invalid")
    return RawHarvester(store, lambda: RawSDK(api), notifier=notifier, workers=2,
                        datasets=frozenset(datasets) or ALL_DATASETS)


def results(job, day=DAY):
    records = {}
    for call in job.summary.record.call_args_list:
        symbol, when, dataset, status = call.args
        assert (symbol, when) == ("XYZ", day)
        assert dataset not in records
        records[dataset] = (status, call.kwargs.get("rows", 0), call.kwargs.get("reasons", ()))
    return records


def test_selected_days_and_aggregate_skips_report_once(monkeypatch):
    monkeypatch.setattr(RawSDK, "QUOTE_CLOCK", SYNTHETIC_CLOCK)
    store = MemoryStore()
    first = harvester(store, client(), "BAR")
    assert first.run(("XYZ",), DAY, DAY) == 0
    assert results(first)["BAR"][:2] == ("COMPLETE", 1)

    rest = harvester(store, client())
    assert rest.run(("XYZ",), DAY, DAY) == 0
    entries = results(rest)
    assert set(entries) == ALL_DATASETS
    assert entries["BAR"][:2] == ("SKIPPED", 0)
    assert entries["EVENT"][:2] == ("COMPLETE", 8)

    for selected in (("QUOTE", "BAR"), ()):
        again = harvester(store, client(), *selected)
        again.factory = Mock(side_effect=AssertionError("unexpected API access"))
        assert again.run(("XYZ",), DAY, DAY) == 0
        assert results(again) == dict.fromkeys(selected or ALL_DATASETS, ("SKIPPED", 0, ()))


def test_closed_session_has_no_data():
    saturday = DAY + timedelta(days=1)
    job = harvester(MemoryStore(), client(), "BAR")
    assert job.run(("XYZ",), saturday, saturday) == 0
    assert results(job, saturday)["BAR"][:2] == ("NO_DATA", 0)


def test_pending_report_and_clock_gap_retain_expiration_on_rerun():
    store = MemoryStore()
    for _ in range(2):
        api = client()
        api.option_history_open_interest.return_value = pl.DataFrame()
        job = harvester(store, api, "EVENT", "OI")
        assert job.run(("XYZ",), DAY, DAY) == 1
        entries = results(job)
        for dataset, status, code in (("EVENT", "PARTIAL", "CLOCK_UNKNOWN"),
                                      ("OI", "PENDING_OI", "PENDING_OI")):
            outcome, rows, reasons = entries[dataset]
            assert (outcome, rows) == (status, 0)
            assert any(str(EXP) in reason and code in reason for reason in reasons)


def test_split_retry_reports_failed_side_method_and_redacted_root_cause(monkeypatch):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda _: None)
    api = client()

    def fetch(right, **kwargs):
        if right == "both":
            raise ResponseTooLarge()
        if right == "put":
            raise TimeoutError("test-secret upstream timeout")
        return api.option_history_ohlc.return_value

    api.option_history_ohlc.side_effect = fetch
    job = harvester(MemoryStore(), api, "BAR", "IV")
    assert job.run(("XYZ",), DAY, DAY) == 1
    entries = results(job)
    assert entries["IV"][:2] == ("COMPLETE", 1)
    status, _, reasons = entries["BAR"]
    assert status == "FAILED"
    assert job.storage.state("BAR", "DAY")["status"] == "PARTIAL"
    reason, = reasons
    assert f"{EXP}/put" in reason and "option_history_ohlc" in reason
    assert "TimeoutError" in reason and "upstream timeout" in reason and "test-secret" not in reason


def test_failed_day_marker_retains_only_confirmed_datasets(monkeypatch):
    monkeypatch.setattr("theta_harvest.raw_writer.time.sleep", lambda _: None)
    store = MemoryStore()
    save = store.save_progress

    def save_progress(row):
        if (row["dataset"], row["shard_key"], row["status"]) == ("BAR", "DAY", "COMPLETE"):
            raise TimeoutError("no acknowledgement")
        save(row)

    store.save_progress = save_progress
    job = harvester(store, client(), "QUOTE", "BAR", "IV")
    with pytest.raises(WriteExhausted, match="no acknowledgement"):
        job.run(("XYZ",), DAY, DAY)
    assert list(results(job)) == ["QUOTE"]
    assert f"XYZ {DAY} BAR" in job.summary.context and "整日进度" in job.summary.context


def test_access_failure_preserves_context_without_marking_unattempted_work():
    api = client()
    api.option_history_ohlc.side_effect = PermissionError("subscription")
    job = harvester(MemoryStore(), api, "BAR", "IV")
    with pytest.raises(AccessDenied):
        job.run(("XYZ",), DAY, DAY)
    assert not results(job)
    assert all(part in job.summary.context for part in ("XYZ", str(DAY), "BAR", str(EXP), "option_history_ohlc"))
