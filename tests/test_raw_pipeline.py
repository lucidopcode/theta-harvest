"""End-to-end raw-mode tests. No network calls and no database clients."""

from collections import defaultdict
from datetime import date, datetime, time, timedelta
from functools import partial
from pathlib import Path
from threading import Barrier, BrokenBarrierError, Event
from unittest.mock import Mock

import grpc
import polars as pl
import pytest

from theta_harvest import cli, raw_storage
from theta_harvest.raw_frames import EASTERN
from theta_harvest.raw_pipeline import RawHarvester
from theta_harvest.raw_progress import RawSettings, identity
from theta_harvest.raw_sdk import AccessDenied, HISTORY_METHODS, RawSDK, ResponseTooLarge
from theta_harvest.raw_storage import TABLES
from theta_harvest.raw_writer import BatchWriter

DAY = date(2020, 1, 3)
REPORT = date(2020, 1, 6)
EXP = date(2020, 1, 17)
SYNTHETIC_CLOCK = ("SIP", "synthetic test feed")


@pytest.fixture
def lark_messages(monkeypatch):
    messages = []
    monkeypatch.setattr(cli.LarkNotifier, "_send", lambda self, text: messages.append(text))
    return messages


@pytest.fixture
def known_clock(monkeypatch):
    monkeypatch.setattr(RawSDK, "QUOTE_CLOCK", SYNTHETIC_CLOCK)


class MemoryStore:
    def __init__(self):
        self.rows = {}
        self.batches = defaultdict(list)
        self.log = []
        self.fail = None

    def validate(self, datasets):
        self.validated = datasets
        self.log.append("validate")

    def close(self):
        self.log.append("close")

    def progress(self, ticker, start, end, *, days_only=False):
        return [r for r in self.rows.values()
                if r["ticker"] == ticker and start <= r["data_date"] <= end
                and (not days_only or r["shard_key"] == "DAY")]

    def save_progress(self, row):
        assert "updated_at" not in row
        self.log.append((row["dataset"], row["status"]))
        self.rows[identity(row)] = row.copy()

    def contracts(self, ticker, day, dataset, request_type=""):
        data = pl.concat(self.batches[dataset])
        if request_type:
            data = data.filter(pl.col("request_type") == request_type)
        return data.filter(pl.col("data_date") == day).select(
            "symbol", "expiration", "strike", "right"
        ).unique()

    def write_batch(self, dataset, frame):
        assert "updated_at" not in frame.columns
        self.log.append((dataset, "write"))
        if self.fail == dataset:
            raise TimeoutError("fake batch failure")
        self.batches[dataset].append(frame)

    def state(self, kind, key=None):
        if kind == "ALL":
            key = "DAY"
        return next(r for r in self.rows.values() if r["dataset"] == kind
                    and (r["shard_key"] == key if key else r["shard_key"] != "DAY"))


def client():
    api = Mock()
    api.calendar_on_date.side_effect = lambda date: pl.DataFrame([dict(
        type="weekend" if date.weekday() > 4 else "open", open="09:30", close="16:00"
    )])
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": [EXP]})
    api.option_list_dates.return_value = pl.DataFrame({"date": [DAY]})
    contract = dict(symbol="XYZ", expiration=str(EXP), strike=10.0, right="CALL")
    api.option_list_contracts.return_value = pl.DataFrame([contract])
    tick = datetime.combine(DAY, time(9, 31), EASTERN)
    at = dict(**contract, timestamp=tick)
    quote = pl.DataFrame([{**at, **{f"{side}{attr}": 1 for side in ("bid", "ask")
                                     for attr in ("", "_exchange", "_condition", "_size")}}])
    api.option_history_quote.return_value = quote
    api.option_at_time_quote.return_value = quote
    api.option_history_ohlc.return_value = pl.DataFrame([
        dict(**at, open=1, high=1, low=1, close=1, volume=1, count=1, vwap=1)
    ])
    model = dict(**at, bid=1, ask=2, implied_vol=0.3, iv_error=0.01,
                 underlying_timestamp=tick, underlying_price=9.8)
    api.option_history_greeks_implied_volatility.return_value = pl.DataFrame([
        dict(**model, bid_implied_vol=0.2, midpoint=1.5, ask_implied_vol=0.4)
    ])
    metrics = ("delta theta vega rho epsilon lambda gamma vanna charm vomma veta vera speed "
               "zomma color ultima d1 d2 dual_delta dual_gamma").split()
    api.option_history_greeks_all.return_value = pl.DataFrame([
        {**model, **dict.fromkeys(metrics, 0.0)}
    ])
    api.option_history_open_interest.return_value = pl.DataFrame([
        dict(**contract, timestamp=datetime.combine(REPORT, time(6, 30), EASTERN), open_interest=100)
    ])
    return api


def run(store, api, options=RawSettings(), workers=2):
    return RawHarvester(store, lambda: RawSDK(api), options=options, workers=workers).run(
        ("XYZ",), DAY, DAY
    )


def test_complete_day_skips_authentication_and_all_api_calls(tmp_path, monkeypatch, known_clock):
    store, api = MemoryStore(), client()
    monkeypatch.chdir(tmp_path)
    assert run(store, api) == 0
    assert set(store.batches) == set(TABLES)
    assert store.log[1] == ("ALL", "RUNNING") and store.log[-1] == ("ALL", "COMPLETE")
    assert store.state("OI")["data_date"] == REPORT
    assert store.batches["OI"][0]["position_date"][0] == DAY
    assert store.state("EVENT")["row_count"] == 8
    assert store.state("ACTIVITY", "trade")["status"] == "COMPLETE"
    assert store.state("ACTIVITY", "quote")["status"] == "COMPLETE"
    for dataset in TABLES:
        assert store.log.index((dataset, "write")) < store.log.index((dataset, "COMPLETE"))
    old = list(store.rows.values())
    factory = Mock(side_effect=AssertionError("unnecessary authentication"))
    assert RawHarvester(store, factory).run(("XYZ",), DAY, DAY) == 0
    factory.assert_not_called()
    assert list(store.rows.values()) == old and not list(tmp_path.iterdir())


def test_activity_lists_share_the_limit_and_count_worker_retries_once(monkeypatch):
    store, api = MemoryStore(), client()
    sdk = RawSDK(api)
    together = Barrier(2, timeout=3)
    calls = defaultdict(int)
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda _: None)

    def contracts(request_type, **kwargs):
        calls[request_type] += 1
        if calls[request_type] == 1:
            together.wait()
            if request_type == "trade":
                raise TimeoutError()
        return api.option_list_contracts.return_value

    api.option_list_contracts.side_effect = contracts
    harvest = RawHarvester(store, lambda: sdk, datasets=frozenset({"ACTIVITY"}), workers=2)
    assert harvest.run(("XYZ",), DAY, DAY) == 0
    assert sdk.timings()["option_list_contracts"]["peak"] == 2
    assert calls == {"quote": 1, "trade": 2}
    assert store.state("ACTIVITY", "trade")["retry_count"] == 1
    assert store.state("ACTIVITY", "DAY")["retry_count"] == 1


@pytest.mark.parametrize("datasets", [
    frozenset(("QUOTE", "BAR", "GREEKS", "IV")),
    frozenset(("QUOTE", "EVENT")),
])
def test_history_datasets_overlap_within_one_request_limit(caplog, known_clock, datasets):
    store, api = MemoryStore(), client()
    sdk = RawSDK(api)
    together = Barrier(2, timeout=3)

    def respond(frame, **kwargs):
        if "time_of_day" in kwargs and kwargs["time_of_day"] != time(10, 29, 59, 999000):
            return frame
        try:
            together.wait()
        except BrokenBarrierError as exc:
            raise ValueError("history requests ran serially") from exc
        return frame

    for dataset in datasets:
        method = getattr(api, HISTORY_METHODS[dataset])
        method.side_effect = partial(respond, method.return_value)
    caplog.set_level("INFO", logger="theta_harvest.raw_pipeline")
    harvest = RawHarvester(store, lambda: sdk, datasets=datasets, workers=2)
    assert harvest.run(("XYZ",), DAY, DAY) == 0
    assert sdk.timings()["total"]["peak"] == 2
    assert set(store.batches) == datasets
    for dataset in datasets:
        assert store.state(dataset)["status"] == "COMPLETE"
        assert store.log.index((dataset, "write")) < store.log.index((dataset, "COMPLETE"))
    assert "max_workers=2 api_peak=2 api_avg=" in caplog.text
    assert "transform_ms" in caplog.text and "write_ms" in caplog.text
    assert "capacity_wait_ms=" in caplog.text
    assert harvest.run(("XYZ",), DAY, DAY) == 0
    for dataset in datasets:
        assert getattr(api, HISTORY_METHODS[dataset]).call_count == (8 if dataset == "EVENT" else 1)


def test_next_request_can_start_during_transforms_without_exceeding_limit(monkeypatch):
    from theta_harvest import raw_pipeline

    store, api = MemoryStore(), client()
    sdk = RawSDK(api)
    datasets = frozenset(("QUOTE", "BAR", "IV"))
    normalize = raw_pipeline.normalize
    transforming = Barrier(3, timeout=3)

    def transform(dataset, *args, **kwargs):
        if dataset in datasets:
            transforming.wait()
        return normalize(dataset, *args, **kwargs)

    monkeypatch.setattr(raw_pipeline, "normalize", transform)
    harvest = RawHarvester(store, lambda: sdk, datasets=datasets, workers=2)
    assert harvest.run(("XYZ",), DAY, DAY) == 0
    assert sdk.timings()["total"]["peak"] <= 2
    assert set(store.batches) == datasets


@pytest.mark.parametrize("workers", [1, 2])
def test_event_access_denied_preserves_confirmed_minute_shards(workers, known_clock):
    store, api = MemoryStore(), client()
    api.option_at_time_quote.side_effect = PermissionError("subscription")
    datasets = frozenset({"QUOTE", "EVENT"})
    harvest = RawHarvester(store, lambda: RawSDK(api), datasets=datasets, workers=workers)
    with pytest.raises(AccessDenied):
        harvest.run(("XYZ",), DAY, DAY)
    assert store.state("QUOTE")["status"] == "COMPLETE"
    assert store.state("EVENT", "DAY")["status"] == "RUNNING"
    recovered = client()
    assert selected(store, recovered, "QUOTE", "EVENT") == 0
    recovered.option_history_quote.assert_not_called()
    assert recovered.option_at_time_quote.call_count == 8


def test_request_metrics_reset_for_next_day_on_the_same_client(caplog):
    store, sdk = MemoryStore(), RawSDK(client())
    harvest = RawHarvester(store, lambda: sdk, datasets=frozenset({"QUOTE"}), workers=8)
    caplog.set_level("INFO", logger="theta_harvest.raw_pipeline")
    saturday = DAY + timedelta(days=1)
    assert harvest.run(("XYZ",), DAY, saturday) == 0
    summaries = [m for m in caplog.messages if "peak_buffer_bytes=" in m]
    assert len(summaries) == 2
    sdk.client.option_list_dates.assert_not_called()
    assert "requests=4 " in summaries[0]
    assert "requests=1 " in summaries[1] and "peak_buffer_bytes=0 " in summaries[1]
    assert set(sdk.timings()) == {"total", "calendar_on_date"}


def test_unknown_clock_preserves_events_and_only_rechecks_when_evidence_changes(monkeypatch):
    store = MemoryStore()
    assert run(store, client(), RawSettings()) == 1
    assert store.state("EVENT")["status"] == store.state("ALL")["status"] == "PARTIAL"
    assert store.batches["EVENT"][0]["clock_source"][0] == "UNKNOWN"
    api = client()
    assert run(store, api, RawSettings()) == 1
    api.option_history_quote.assert_not_called()
    api.option_at_time_quote.assert_not_called()
    monkeypatch.setattr(RawSDK, "QUOTE_CLOCK", SYNTHETIC_CLOCK)
    assert run(store, api) == 0
    assert api.option_at_time_quote.call_count == 8
    api.option_history_quote.assert_not_called()
    api.option_history_ohlc.assert_not_called()
    api.option_history_open_interest.assert_not_called()


def test_failed_write_is_retried_in_memory_then_only_failed_leaf_refetched(monkeypatch, known_clock):
    monkeypatch.setattr("theta_harvest.raw_writer.time.sleep", lambda seconds: None)
    store, api = MemoryStore(), client()
    store.fail = "IV"
    assert run(store, api) == 1
    assert store.log.count(("IV", "write")) == 5
    assert store.state("IV")["retry_count"] == store.state("ALL")["retry_count"] == 4
    assert store.state("IV")["status"] == "FAILED"
    assert store.state("ALL")["status"] == "PARTIAL"
    assert api.option_history_greeks_implied_volatility.call_count == 1
    store.fail = None
    again = client()
    assert run(store, again) == 0
    again.option_history_greeks_implied_volatility.assert_called_once()
    again.option_list_contracts.assert_not_called()
    again.option_history_quote.assert_not_called()
    again.option_at_time_quote.assert_not_called()
    again.option_history_open_interest.assert_not_called()
    again.option_history_ohlc.assert_not_called()


def test_pending_oi_stays_open_until_report_arrives(known_clock):
    store, api = MemoryStore(), client()
    api.option_history_open_interest.return_value = pl.DataFrame()
    assert run(store, api) == 1
    assert store.state("OI")["status"] == store.state("ALL")["status"] == "PENDING_OI"
    assert "OI" not in store.batches
    assert run(store, client()) == 0
    assert store.state("OI")["status"] == "COMPLETE"


def test_hourly_six_datasets_only_refresh_pending_oi():
    store, api = MemoryStore(), client()
    names = ("ACTIVITY", "QUOTE", "BAR", "GREEKS", "IV", "OI")
    api.option_history_open_interest.return_value = pl.DataFrame()
    assert selected(store, api, *names, interval="1h") == 1
    assert store.state("OI", "DAY")["status"] == "PENDING_OI"
    again = client()
    assert selected(store, again, *names, interval="1h") == 0
    again.option_history_open_interest.assert_called_once()
    for name in names[:-1]:
        getattr(again, HISTORY_METHODS[name]).assert_not_called()
    assert store.state("OI", "DAY")["status"] == "COMPLETE"


@pytest.fixture
def multi_expiry_api():
    api = client()
    expirations = [EXP + timedelta(weeks=i) for i in range(3)]
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": expirations})
    for kind in ("ACTIVITY", "QUOTE", "BAR", "GREEKS", "IV"):
        method = getattr(api, HISTORY_METHODS[kind])
        method.return_value = pl.concat([
            method.return_value.with_columns(expiration=pl.lit(str(exp))) for exp in expirations
        ])
    return api, expirations


def test_hourly_history_groups_requests_but_keeps_expiry_progress(multi_expiry_api):
    store = MemoryStore()
    api, expirations = multi_expiry_api
    datasets = ("QUOTE", "BAR", "GREEKS", "IV")
    assert selected(store, api, *datasets, interval="1h") == 0
    for kind in datasets:
        history = getattr(api, HISTORY_METHODS[kind])
        history.assert_called_once()
        assert history.call_args.kwargs["expiration"] == "*"
        assert history.call_args.kwargs["interval"] == "1h"
        assert sorted(pl.concat(store.batches[kind])["expiration"]) == expirations
        leaves = [r for r in store.rows.values()
                  if r["dataset"] == kind + "_1H" and r["shard_key"] != "DAY"]
        assert sorted(r["expiration"] for r in leaves) == expirations
        assert {(r["shard_key"], r["status"], r["row_count"]) for r in leaves} == {("both", "COMPLETE", 1)}
        assert store.state(kind + "_1H", "DAY")["row_count"] == len(expirations)
    api.reset_mock()
    assert selected(store, api, *datasets, interval="1h") == 0
    assert not api.method_calls


def test_hourly_retry_only_expiry_without_write_ack(multi_expiry_api, monkeypatch):
    monkeypatch.setattr("theta_harvest.raw_writer.time.sleep", lambda seconds: None)
    monkeypatch.setattr("theta_harvest.raw_pipeline.BatchWriter", partial(BatchWriter, batch_rows=1))
    store = MemoryStore()
    api, expirations = multi_expiry_api
    write = store.write_batch

    def fail_one(dataset, frame):
        if frame["expiration"][0] == expirations[1]:
            raise TimeoutError("missing acknowledgement")
        write(dataset, frame)

    store.write_batch = fail_one
    assert selected(store, api, "QUOTE", interval="1h") == 1
    leaves = {r["expiration"]: r["status"] for r in store.rows.values() if r["shard_key"] == "both"}
    assert [leaves[exp] for exp in expirations] == ["COMPLETE", "FAILED", "COMPLETE"]
    store.write_batch = write
    history = api.option_history_quote
    history.reset_mock()
    history.return_value = history.return_value.slice(1, 1)
    assert selected(store, api, "QUOTE", interval="1h") == 0
    history.assert_called_once()
    assert history.call_args.kwargs["expiration"] == expirations[1]
    assert store.state("QUOTE_1H", "DAY")["row_count"] == 3


def test_hourly_missing_contract_and_expiry_retry_only_incomplete_shards(multi_expiry_api):
    store = MemoryStore()
    api, expirations = multi_expiry_api
    history = api.option_history_quote
    for method in (api.option_list_contracts, history):
        data = method.return_value
        method.return_value = pl.concat([data, data.slice(1, 1).with_columns(strike=pl.lit(20.0))])
    # The wildcard omits one strike of the second expiry and the entire third expiry.
    quotes = history.return_value
    history.side_effect = lambda expiration, **kw: quotes.head(2) if expiration == "*" else pl.DataFrame()
    assert selected(store, api, "QUOTE", interval="1h") == 1
    calls = [c.kwargs["expiration"] for c in history.call_args_list]
    assert calls[0] == "*" and sorted(calls[1:]) == expirations[1:]
    assert store.state("QUOTE_1H", "DAY")["status"] == "PARTIAL"
    assert pl.concat(store.batches["QUOTE"])["expiration"].to_list() == [EXP]

    history.reset_mock()
    history.side_effect = lambda expiration, **kw: quotes.filter(pl.col("expiration") == str(expiration))
    assert selected(store, api, "QUOTE", interval="1h") == 0
    assert sorted(c.kwargs["expiration"] for c in history.call_args_list) == expirations[1:]
    assert store.state("QUOTE_1H", "DAY")["row_count"] == pl.concat(store.batches["QUOTE"]).height == 4


@pytest.mark.parametrize("column,value", [
    ("symbol", "OTHER"), ("expiration", "2020-02-21"),
    ("timestamp", datetime.combine(REPORT, time(9, 31), EASTERN)),
])
def test_hourly_out_of_scope_response_rejected_before_any_write(multi_expiry_api, column, value):
    store = MemoryStore()
    api, expirations = multi_expiry_api
    history = api.option_history_quote
    quotes = history.return_value
    history.return_value = pl.concat([quotes.head(2), quotes.tail(1).with_columns(pl.lit(value).alias(column))])
    assert selected(store, api, "QUOTE", interval="1h") == 1
    history.assert_called_once()
    assert "QUOTE" not in store.batches
    assert store.state("QUOTE_1H", "DAY")["status"] == "PARTIAL"
    assert sorted(r["expiration"] for r in store.rows.values() if r["status"] == "FAILED") == expirations


@pytest.mark.parametrize("interval", ["1m", "1h"])
def test_oversized_history_falls_back_to_expiries_then_resumes_split_leaf(multi_expiry_api, interval):
    store = MemoryStore()
    api, expirations = multi_expiry_api
    history = api.option_history_ohlc

    def split(expiration, right, **kw):
        if expiration == "*" or (expiration == EXP and right == "both"):
            raise ResponseTooLarge()
        if right == "put":
            raise ValueError("broken response")
        return history.return_value.filter(pl.col("expiration") == str(expiration))

    history.side_effect = split
    assert selected(store, api, "BAR", interval=interval) == 1
    calls = [(c.kwargs["expiration"], c.kwargs["right"]) for c in history.call_args_list]
    if interval == "1h":
        assert calls.pop(0) == ("*", "both")
    assert sorted(calls) == sorted([(exp, "both") for exp in expirations] + [(EXP, "call"), (EXP, "put")])
    history.reset_mock()
    history.side_effect = None
    history.return_value = pl.DataFrame()
    assert selected(store, api, "BAR", interval=interval) == 0
    history.assert_called_once()
    assert history.call_args.kwargs["expiration"] == EXP and history.call_args.kwargs["right"] == "put"


@pytest.mark.parametrize("code,message,previous_failure", [
    (grpc.StatusCode.INTERNAL,
     "Corrupt FIT data: record has more fields than the established tick width (1) near position 3368", False),
    (grpc.StatusCode.INVALID_ARGUMENT, "Wrong number of data fields, expecting 11, got 6", True),
], ids=["corrupt-fit", "wrong-field-count-resume"])
def test_hourly_corrupt_history_isolates_and_resumes_only_bad_strike(
    multi_expiry_api, monkeypatch, code, message, previous_failure,
):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda seconds: None)
    store = MemoryStore()
    api, expirations = multi_expiry_api
    history = api.option_history_greeks_all
    api.option_list_strikes.return_value = pl.DataFrame({"strike": [10.0, 20.0]})
    for method in (api.option_list_contracts, history):
        data = method.return_value
        method.return_value = pl.concat([
            data, data.head(1).with_columns(strike=pl.lit(20.0)),
            data.head(1).with_columns(right=pl.lit("PUT")),
        ])
    if previous_failure:
        # A failed wildcard from an older run left one failed "both" row per expiry.
        history.side_effect = ValueError("previous wildcard failure")
        assert selected(store, api, "GREEKS", interval="1h") == 1
        assert sum(r["shard_key"] == "both" and r["status"] == "FAILED" for r in store.rows.values()) == 3
        history.reset_mock()

    def fetch(expiration, right, strike, **kw):
        if expiration in ("*", EXP) and right in ("both", "call") and strike in ("*", "20.0"):
            error = grpc.RpcError(message)
            error.code = lambda: code
            error.details = lambda: message
            raise error
        data = history.return_value.filter(pl.col("expiration") == str(expiration))
        if right != "both":
            data = data.filter(pl.col("right") == right.upper())
        return data if strike == "*" else data.filter(pl.col("strike") == float(strike))

    history.side_effect = fetch
    assert selected(store, api, "GREEKS", interval="1h") == 1
    calls = [(c.kwargs["expiration"], c.kwargs["right"], c.kwargs["strike"]) for c in history.call_args_list]
    if not previous_failure:
        assert calls.pop(0) == ("*", "both", "*")
    assert sorted(calls) == sorted([(exp, "both", "*") for exp in expirations] + [
        (EXP, "put", "*"), (EXP, "call", "*"), (EXP, "call", "10.0"), (EXP, "call", "20.0"),
    ])
    assert store.state("GREEKS_1H", "DAY")["status"] == "PARTIAL"
    failed = store.state("GREEKS_1H", "call/20.0")
    assert failed["status"] == "FAILED" and message in failed["last_error"]
    assert pl.concat(store.batches["GREEKS"]).height == 4

    history.reset_mock()
    history.side_effect = None
    history.return_value = history.return_value.filter(pl.col("strike") == 20)
    assert selected(store, api, "GREEKS", interval="1h") == 0
    history.assert_called_once()
    args = history.call_args.kwargs
    assert (args["expiration"], args["right"], args["strike"]) == (EXP, "call", "20.0")
    rows = pl.concat(store.batches["GREEKS"])
    assert rows.height == rows.unique(["expiration", "right", "strike"]).height == 5
    assert store.state("GREEKS_1H", "DAY")["row_count"] == 5
    api.reset_mock()
    assert selected(store, api, "GREEKS", interval="1h") == 0
    assert not api.method_calls


def test_mismatched_storage_interval_stops_before_api_or_write():
    store = raw_storage.RawStorage(Mock(), client=Mock(), interval="1m")
    with pytest.raises(ValueError, match="行情粒度"):
        RawHarvester(store, Mock(), interval="1h")
    store.client.execute.assert_not_called()


@pytest.mark.parametrize("interval,other,name", [("1m", "1h", "BAR"), ("1h", "1m", "BAR_1H")])
def test_split_on_size_limit_reuses_successful_direction_only_for_same_interval(known_clock, interval, other, name):
    store, api = MemoryStore(), client()
    good = api.option_history_ohlc.return_value

    def split(right, **kw):
        if right == "both":
            raise ResponseTooLarge()
        if right == "put":
            raise ValueError("broken response")
        return good

    api.option_history_ohlc.side_effect = split
    assert selected(store, api, *TABLES, interval=interval) == 1
    assert store.state(name, "call")["status"] == "COMPLETE"
    assert store.state(name, "put")["status"] == "FAILED"
    assert store.state(name, "DAY")["status"] == "PARTIAL"
    independent = client()
    assert selected(store, independent, "BAR", interval=other) == 0
    independent.option_history_ohlc.assert_called_once()
    assert independent.option_history_ohlc.call_args.kwargs["right"] == "both"
    api = client()
    api.option_history_ohlc.return_value = pl.DataFrame()
    assert selected(store, api, *TABLES, interval=interval) == 0
    api.option_history_ohlc.assert_called_once()
    assert api.option_history_ohlc.call_args.kwargs["right"] == "put"
    assert api.option_history_ohlc.call_args.kwargs["interval"] == interval
    assert store.state(name, "DAY")["status"] == "COMPLETE"


def test_empty_quote_with_known_activity_does_not_reopen_event(known_clock):
    store, api = MemoryStore(), client()
    api.option_history_quote.return_value = pl.DataFrame()
    assert run(store, api) == 1
    assert store.state("QUOTE")["status"] == "PARTIAL"
    assert store.state("EVENT")["status"] == "COMPLETE"


def test_cli_uses_existing_tables_only_and_rejects_force(monkeypatch, tmp_path, known_clock, lark_messages):
    store = MemoryStore()
    assert run(store, client()) == 0
    config = tmp_path / "config.toml"
    config.write_text(
        Path("config.example.toml").read_text(encoding="utf-8").replace(
            '["NVDA", "AAPL", "CBRS", "NBIS"]', '["XYZ"]'
        ),
        encoding="utf-8",
    )
    args = ["--storage", "clickhouse", "--dataset", "all", "--start-date", str(DAY), "--end-date", str(DAY),
            "--config", str(config), "--interval", "1m"]
    monkeypatch.setattr(raw_storage, "RawStorage", lambda cfg, interval: store)
    never = Mock(side_effect=AssertionError("unexpected external call"))
    monkeypatch.setattr(cli, "ThetaClient", never)
    monkeypatch.setattr(cli, "ClickHouseStorage", never)
    monkeypatch.setattr(cli.LarkNotifier, "notify_error", never)
    assert cli.main(args) == 0
    assert store.log[-1] == "close"
    assert cli.main([*args, "--force"]) == 2
    assert len(lark_messages) == 1 and "已跳过 7 项" in lark_messages[0]
    never.assert_not_called()


def test_manual_clock_values_are_ignored_and_cannot_override_the_feed():
    options = RawSettings.parse({"clock_source": "SIP", "clock_evidence": "manual"})
    assert options == RawSettings()
    store = MemoryStore()
    assert run(store, client(), options) == 1
    assert store.state("EVENT", "DAY")["status"] == "PARTIAL"
    assert store.batches["EVENT"][0]["clock_source"][0] == "UNKNOWN"
    assert "manual" not in store.batches["EVENT"][0]["clock_evidence"][0]


def test_historical_symbols():
    config = RawSettings.parse({"symbol_history": [
        {"ticker": "XYZ", "start": DAY, "end": DAY, "symbol": "OLD"}
    ]})
    assert config.symbol("XYZ", DAY) == "OLD"
    assert config.symbol("XYZ", REPORT) == "XYZ"


def test_reauth_lark_alert_does_not_block_cli_or_change_day_result(monkeypatch, tmp_path):
    config = tmp_path / "config.toml"
    config.write_text(
        'api_key = "fake-key"\nsymbols = ["XYZ"]\n'
        '[clickhouse]\nhost = "example.invalid"\nport = 9000\nuser = "u"\npassword = "fake-pass"\n'
        '[lark]\nwebhook_url = "https://example.invalid/"\n',
        encoding="utf-8",
    )
    store, old = MemoryStore(), client()
    old.calendar_on_date.side_effect = RuntimeError("Invalid session ID")
    login = Mock(side_effect=[old] + [TimeoutError("fake-key fake-pass")] * 8 + [client()])
    monkeypatch.setattr(raw_storage, "RawStorage", lambda *args, **kwargs: store)
    monkeypatch.setattr(cli, "ThetaClient", login)
    waits, alerts, summaries = [], [], []
    monkeypatch.setattr("theta_harvest.client_session.monotonic", lambda: sum(waits))
    monkeypatch.setattr("theta_harvest.client_session.sleep", waits.append)
    started, release, blocked = Event(), Event(), Event()

    def send(self, text):
        if "采集汇总" in text:
            summaries.append(text)
        else:
            alerts.append(text)
            started.set()
            if not release.wait(timeout=3):
                blocked.set()

    monkeypatch.setattr(cli.LarkNotifier, "_send", send)
    try:
        assert cli.main(["--config", str(config), "--start-date", str(DAY), "--end-date", str(DAY),
                         "--dataset", "iv", "--interval", "1h"]) == 0
        assert started.wait(timeout=2) and not blocked.is_set()
    finally:
        release.set()
    assert waits == [10] * 8
    assert len(alerts) == 1 and len(summaries) == 1
    assert all(s in alerts[0] for s in ("连续认证失败", "XYZ", "calendar_on_date", "TimeoutError", "仍在运行"))
    assert "fake-key" not in alerts[0] and "fake-pass" not in alerts[0]
    assert "成功 1 项" in summaries[0]
    assert store.state("IV_1H", "DAY")["status"] == "COMPLETE"


@pytest.mark.parametrize("interval", ["1m", "1h"])
def test_raw_cli_first_run_and_skip_with_only_connection_settings(
    monkeypatch, tmp_path, known_clock, lark_messages, interval
):
    config = tmp_path / "config.toml"
    config.write_text(
        'api_key = "fake-key"\nsymbols = ["XYZ"]\n'
        '[clickhouse]\nhost = "example.invalid"\nport = 9000\nuser = "u"\npassword = "fake-pass"\n'
        '[lark]\nwebhook_url = "https://example.invalid/"\n',
        encoding="utf-8",
    )
    store, api = MemoryStore(), client()
    auth = Mock(return_value=api)
    error = Mock(side_effect=AssertionError("unexpected error notification"))
    monkeypatch.setattr(cli.LarkNotifier, "notify_error", error)
    storage = Mock(return_value=store)
    monkeypatch.setattr(raw_storage, "RawStorage", storage)
    monkeypatch.setattr(cli, "ThetaClient", auth)
    args = ["--config", str(config), "--storage", "clickhouse", "--dataset", "all",
            "--start-date", str(DAY), "--end-date", str(DAY), "--interval", interval]
    assert cli.main(args) == 0
    assert cli.main(args) == 0
    auth.assert_called_once()
    assert storage.call_args.kwargs["interval"] == interval
    assert api.option_history_quote.call_args.kwargs["interval"] == interval
    api.close.assert_called_once()
    assert len(lark_messages) == 2
    assert "成功 7 项" in lark_messages[0] and "总耗时" in lark_messages[0]
    assert "已跳过 7 项" in lark_messages[1] and "成功 0 项" in lark_messages[1]
    assert all(f"行情粒度 {interval}" in message for message in lark_messages)
    if interval == "1h":
        assert all("QUOTE_1H" in message and "ACTIVITY_1H" not in message for message in lark_messages)
    assert store.log.count("close") == 2
    assert set(store.batches) == set(TABLES)
    assert list(tmp_path.iterdir()) == [config]


@pytest.mark.parametrize("interval,bar", [("1m", "BAR"), ("1h", "BAR_1H")])
def test_cli_reports_mixed_results_and_root_cause(monkeypatch, tmp_path, lark_messages, interval, bar):
    config = tmp_path / "config.toml"
    config.write_text(
        'api_key = "fake-key"\nsymbols = ["XYZ"]\n'
        '[clickhouse]\nhost = "example.invalid"\nport = 9000\nuser = "u"\npassword = "fake-pass"\n'
        '[lark]\nwebhook_url = "https://example.invalid/"\n',
        encoding="utf-8",
    )
    store, api = MemoryStore(), client()
    api.option_history_ohlc.side_effect = TimeoutError("upstream timeout fake-key fake-pass")
    api.option_history_open_interest.return_value = pl.DataFrame()
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda _: None)
    monkeypatch.setattr(raw_storage, "RawStorage", lambda cfg, interval: store)
    monkeypatch.setattr(cli, "ThetaClient", Mock(return_value=api))
    args = ["--config", str(config), "--dataset", "all", "--start-date", str(DAY), "--end-date", str(DAY),
            "--interval", interval]
    assert cli.main(args) == 1
    assert len(lark_messages) == 2
    alert, summary = lark_messages
    assert "harvest error" in alert and "采集汇总" in summary
    assert "成功 4 项" in summary and "失败 1、部分完成 1、等待 OI 1" in summary
    assert f"失败 | XYZ {bar} | {DAY}" in summary and f"{EXP}/both" in summary
    assert "option_history_ohlc" in summary and "TimeoutError: upstream timeout" in summary
    assert "CLOCK_UNKNOWN" in summary and "PENDING_OI" in summary
    assert "fake-key" not in summary and "fake-pass" not in summary


def test_report_day_symbol_change_queries_both_roots(known_clock):
    store, api = MemoryStore(), client()
    options = RawSettings(symbol_history=(
        {"ticker": "XYZ", "symbol": "NEW", "start": REPORT, "end": REPORT},
    ))
    assert run(store, api, options) == 0
    assert {c.kwargs["symbol"] for c in api.option_history_open_interest.call_args_list} == {"XYZ", "NEW"}
    assert store.state("OI")["row_count"] == 1


def test_incomplete_discovery_cannot_commit_day_even_if_all_known_shards_succeeded(known_clock):
    store, api = MemoryStore(), client()
    other = EXP + timedelta(days=7)
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": [EXP, other]})
    api.option_list_dates.side_effect = ValueError("unavailable")
    assert run(store, api) == 1
    assert {(c.kwargs["expiration"], c.kwargs["request_type"])
            for c in api.option_list_dates.call_args_list} == {(other, "quote"), (other, "trade")}
    assert store.state("ALL")["status"] == "PARTIAL"
    assert set(store.batches) == set(TABLES)
    recovered = client()
    recovered.option_list_expirations.return_value = api.option_list_expirations.return_value
    recovered.option_list_dates.return_value = pl.DataFrame()
    assert run(store, recovered) == 0
    assert recovered.option_list_dates.call_count == 2
    recovered.option_history_quote.assert_not_called()


def test_previously_empty_trade_list_reopens_when_activity_becomes_available(monkeypatch):
    store, api = MemoryStore(), client()
    quote = api.option_list_contracts.return_value
    api.option_list_contracts.side_effect = lambda request_type, **kw: (
        quote if request_type == "quote" else pl.DataFrame()
    )
    api.option_list_dates.side_effect = lambda request_type, **kw: (
        pl.DataFrame({"date": [DAY]}) if request_type == "quote" else pl.DataFrame()
    )
    api.option_history_ohlc.return_value = pl.DataFrame()
    assert run(store, api, RawSettings()) == 1
    api.option_list_dates.assert_called_once_with(
        symbol="XYZ", expiration=EXP, request_type="trade", strike="*", right="both"
    )
    assert store.state("ACTIVITY", "trade")["status"] == store.state("BAR")["status"] == "NO_DATA"
    monkeypatch.setattr(RawSDK, "QUOTE_CLOCK", SYNTHETIC_CLOCK)
    recovered = client()
    assert run(store, recovered) == 0
    recovered.option_history_ohlc.assert_called_once()
    assert store.state("ACTIVITY", "trade")["status"] == store.state("BAR")["status"] == "COMPLETE"


def test_failed_second_batch_does_not_confirm_whole_shard(monkeypatch, known_clock):
    monkeypatch.setattr("theta_harvest.raw_writer.time.sleep", lambda seconds: None)
    monkeypatch.setattr("theta_harvest.raw_pipeline.BatchWriter",
                        lambda storage: BatchWriter(storage, batch_rows=1))
    store, api = MemoryStore(), client()
    iv = api.option_history_greeks_implied_volatility.return_value
    both = pl.concat([iv, iv.with_columns(pl.col("timestamp") + pl.duration(minutes=1))])
    api.option_history_greeks_implied_volatility.return_value = both
    write = store.write_batch

    def fail_second(dataset, frame):
        if dataset == "IV" and store.batches["IV"]:
            raise TimeoutError("second batch")
        write(dataset, frame)

    store.write_batch = fail_second
    assert run(store, api) == 1
    assert len(store.batches["IV"]) == 1
    assert store.state("IV")["status"] == "FAILED"
    assert ("IV", "COMPLETE") not in store.log
    store.write_batch = write
    recovered = client()
    recovered.option_history_greeks_implied_volatility.return_value = both
    assert run(store, recovered) == 0
    assert store.state("IV")["row_count"] == 2
    recovered.option_history_quote.assert_not_called()


def test_large_oi_report_falls_back_to_side_expiration_and_strike(known_clock):
    store, api = MemoryStore(), client()
    valid = api.option_history_open_interest.return_value
    api.option_list_strikes.return_value = pl.DataFrame({"strike": [10.0]})

    def report(right, expiration, strike, **kwargs):
        if right == "put":
            return pl.DataFrame()
        if strike == "*":
            raise ResponseTooLarge()
        assert (expiration, right, strike) == (EXP, "call", "10.0")
        return valid

    api.option_history_open_interest.side_effect = report
    assert run(store, api) == 0
    assert store.state("OI")["row_count"] == 1
    assert api.option_history_open_interest.call_count == 5


def test_progress_retry_does_not_reinsert_or_refetch_data(monkeypatch, known_clock):
    monkeypatch.setattr("theta_harvest.raw_writer.time.sleep", lambda seconds: None)
    store, api = MemoryStore(), client()
    save = store.save_progress
    attempts = []

    def flaky_progress(row):
        if row["dataset"] == "IV" and row["shard_key"] != "DAY":
            attempts.append(row["status"])
            if len(attempts) == 1:
                raise TimeoutError("progress lost")
        save(row)

    store.save_progress = flaky_progress
    assert run(store, api) == 0
    assert attempts == ["COMPLETE", "COMPLETE"]
    assert len(store.batches["IV"]) == 1
    api.option_history_greeks_implied_volatility.assert_called_once()


def test_event_uses_one_point_per_cut_and_saves_only_its_quote():
    store, api = MemoryStore(), client()
    quote = api.option_at_time_quote.return_value

    def point(time_of_day, **kw):
        at = datetime.combine(DAY, time_of_day, EASTERN)
        return quote.with_columns(pl.lit(at).alias("timestamp"), pl.lit(486).alias("bid_size"))

    api.option_at_time_quote.side_effect = point
    assert selected(store, api, "EVENT") == 1
    api.option_history_quote.assert_not_called()
    calls = api.option_at_time_quote.call_args_list
    assert [c.kwargs["time_of_day"] for c in calls] == [
        *(time(hour, 29, 59, 999000) for hour in range(10, 16)),
        time(15, 44, 59, 999000), time(15, 59, 59, 999000),
    ]
    saved = pl.concat(store.batches["EVENT"])
    assert saved["bid_size"].to_list() == [486] * 8
    assert saved["tie_candidates"].list.len().to_list() == [0] * 8
    assert (saved["cut_at_utc"] - saved["timestamp"]).dt.total_milliseconds().to_list() == [1] * 8
    row = store.state("EVENT")
    assert row["api_method"] == "option_at_time_quote"
    assert row["status"] == "PARTIAL" and row["last_error"] == "CLOCK_UNKNOWN"


def test_event_expirations_overlap_but_each_requests_its_cuts_in_order(known_clock):
    store, api = MemoryStore(), client()
    sdk = RawSDK(api)
    expirations = [EXP, EXP + timedelta(days=7)]
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": expirations})
    api.option_list_contracts.return_value = pl.concat([
        api.option_list_contracts.return_value.with_columns(expiration=pl.lit(str(exp)))
        for exp in expirations
    ])
    together = Barrier(2, timeout=3)

    def point(expiration, **kw):
        together.wait()
        return api.option_at_time_quote.return_value.with_columns(expiration=pl.lit(str(expiration)))

    api.option_at_time_quote.side_effect = point
    harvest = RawHarvester(store, lambda: sdk, datasets=frozenset({"EVENT"}), workers=2)
    assert harvest.run(("XYZ",), DAY, DAY) == 0
    assert sdk.timings()["option_at_time_quote"]["peak"] == sdk.timings()["total"]["peak"] == 2
    api.option_list_dates.assert_not_called()
    assert store.state("EVENT", "DAY")["row_count"] == 16
    for exp in expirations:
        assert [c.kwargs["time_of_day"] for c in api.option_at_time_quote.call_args_list
                if c.kwargs["expiration"] == exp] == [
            *(time(hour, 29, 59, 999000) for hour in range(10, 16)),
            time(15, 44, 59, 999000), time(15, 59, 59, 999000),
        ]


def test_event_only_requests_applicable_cuts_on_early_close(known_clock):
    store, api = MemoryStore(), client()
    api.calendar_on_date.side_effect = None
    api.calendar_on_date.return_value = pl.DataFrame([dict(type="early_close", open="09:30", close="13:00")])
    assert selected(store, api, "EVENT") == 0
    assert store.state("EVENT")["row_count"] == api.option_at_time_quote.call_count == 3
    assert api.option_at_time_quote.call_args.kwargs["time_of_day"] == time(12, 29, 59, 999000)
    api.option_history_quote.assert_not_called()


def test_event_oversized_points_split_by_right_without_tick_history(known_clock):
    store, api = MemoryStore(), client()

    def point(right, **kw):
        if right == "both":
            raise ResponseTooLarge()
        return api.option_at_time_quote.return_value if right == "call" else pl.DataFrame()

    api.option_at_time_quote.side_effect = point
    assert selected(store, api, "EVENT") == 0
    assert store.state("EVENT", "session/call")["row_count"] == 8
    assert store.state("EVENT", "session/put")["status"] == "NO_DATA"
    assert api.option_at_time_quote.call_count == 17
    api.option_history_quote.assert_not_called()


def test_event_does_not_reuse_legacy_tick_split_plan(known_clock):
    store, api = MemoryStore(), client()
    assert selected(store, api, "EVENT") == 0
    old = store.state("EVENT")
    del store.rows[identity(old)]
    old.update(api_method="option_history_quote", shard_key="session/call", request_signature="old")
    store.save_progress(old)
    store.state("EVENT", "DAY")["request_signature"] = "old"
    again = client()
    assert selected(store, again, "EVENT") == 0
    assert [c.kwargs["right"] for c in again.option_at_time_quote.call_args_list] == ["both"] * 8
    assert store.state("EVENT", "session/both")["api_method"] == "option_at_time_quote"
    again.option_history_quote.assert_not_called()


@pytest.mark.parametrize("timestamp", [
    datetime.combine(DAY, time(10, 30), EASTERN),
    datetime.combine(DAY, time(10, 31), EASTERN),
    datetime.combine(REPORT, time(9, 31), EASTERN),
    datetime.combine(date(2020, 1, 2), time(15, 59), EASTERN),
    datetime.combine(DAY, time(9, 29), EASTERN),
])
def test_event_rejects_point_outside_session_or_at_or_after_cut(timestamp, known_clock):
    store, api = MemoryStore(), client()
    api.option_at_time_quote.return_value = api.option_at_time_quote.return_value.with_columns(
        pl.lit(timestamp).alias("timestamp")
    )
    assert selected(store, api, "EVENT") == 1
    assert store.state("EVENT")["status"] == "FAILED"
    assert "EVENT" not in store.batches
    api.option_history_quote.assert_not_called()


def test_missing_point_contract_does_not_use_previous_or_later_cut(known_clock):
    store, api = MemoryStore(), client()
    activity = api.option_list_contracts.return_value
    api.option_list_contracts.return_value = pl.concat([activity, activity.with_columns(pl.lit(20.0).alias("strike"))])
    quote = api.option_at_time_quote.return_value
    both = pl.concat([quote, quote.with_columns(pl.lit(20.0).alias("strike"))])
    api.option_at_time_quote.side_effect = [both, quote, pl.DataFrame()] + [both] * 5
    assert selected(store, api, "EVENT") == 1
    assert api.option_at_time_quote.call_count == 8
    assert store.state("EVENT")["row_count"] == 13
    assert store.state("EVENT")["last_error"] == "NO_PRIOR_QUOTE=3"
    saved = pl.concat(store.batches["EVENT"])
    local_cut = pl.col("cut_at_utc").dt.convert_time_zone(EASTERN.key).dt.time()
    assert saved.filter(local_cut == time(11, 30))["strike"].to_list() == [10.0]
    assert saved.filter(local_cut == time(12, 30)).is_empty()
    api.option_history_quote.assert_not_called()


def test_event_retries_only_the_failed_point(monkeypatch, known_clock):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda seconds: None)
    store, api = MemoryStore(), client()
    quote = api.option_at_time_quote.return_value
    api.option_at_time_quote.side_effect = [quote, TimeoutError("point timed out")] + [quote] * 7
    assert selected(store, api, "EVENT") == 0
    calls = api.option_at_time_quote.call_args_list
    assert len(calls) == 9 and calls[1] == calls[2]
    assert store.state("EVENT")["retry_count"] == 1
    assert store.state("EVENT")["row_count"] == 8
    api.option_history_quote.assert_not_called()


def test_interrupted_event_restarts_at_first_point_and_preserves_earlier_datasets(monkeypatch, known_clock):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda seconds: None)
    store, api = MemoryStore(), client()
    api.option_at_time_quote.side_effect = [api.option_at_time_quote.return_value] + [
        TimeoutError("point timed out") for _ in range(5)
    ]
    assert run(store, api) == 1
    assert store.state("EVENT")["status"] == "FAILED"
    assert store.state("EVENT")["retry_count"] == 4
    assert api.option_at_time_quote.call_count == 6
    assert {c.kwargs["interval"] for c in api.option_history_quote.call_args_list} == {"1m"}
    recovered = client()
    assert run(store, recovered) == 0
    calls = recovered.option_at_time_quote.call_args_list
    assert len(calls) == 8 and calls[0].kwargs["time_of_day"] == time(10, 29, 59, 999000)
    assert store.state("EVENT")["row_count"] == 8
    recovered.option_history_quote.assert_not_called()
    recovered.option_history_ohlc.assert_not_called()


def test_newly_discovered_contract_invalidates_only_matching_history():
    store, api = MemoryStore(), client()
    activity = api.option_list_contracts.return_value
    api.option_list_contracts.side_effect = lambda request_type, **kw: (
        activity if request_type == "trade" else pl.DataFrame()
    )
    assert run(store, api) == 1
    assert store.state("ACTIVITY", "quote")["status"] == "PARTIAL"
    assert store.state("QUOTE")["status"] == "COMPLETE"

    recovered = client()
    recovered.option_list_contracts.return_value = pl.concat([
        activity, activity.with_columns(pl.lit(20.0).alias("strike"))
    ])
    assert run(store, recovered) == 1
    assert store.state("QUOTE")["status"] == "PARTIAL"
    assert "MISSING_QUOTE_CONTRACTS=1" in store.state("QUOTE")["last_error"]
    assert store.state("ALL")["status"] == "PARTIAL"
    recovered.option_history_ohlc.assert_not_called()


@pytest.fixture
def report_morning(monkeypatch):
    class Morning(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.combine(REPORT, time(6), EASTERN).astimezone(tz)

    monkeypatch.setattr("theta_harvest.raw_pipeline.datetime", Morning)


def test_no_known_contracts_on_report_morning_does_not_skip_late_oi(report_morning, known_clock):
    store, api = MemoryStore(), client()
    api.option_list_contracts.return_value = pl.DataFrame()
    api.option_list_dates.return_value = pl.DataFrame()
    api.option_history_open_interest.return_value = pl.DataFrame()
    assert run(store, api) == 1
    assert store.state("ALL")["status"] == "PENDING_OI"
    recovered = client()
    assert run(store, recovered) == 0
    recovered.option_history_open_interest.assert_called_once()


def test_incomplete_morning_report_keeps_wildcard_discovery_open(report_morning):
    store, api = MemoryStore(), client()
    extra_exp = date(2020, 1, 24)
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": [EXP, extra_exp]})
    report = api.option_history_open_interest.return_value
    api.option_history_open_interest.side_effect = lambda expiration, **kw: (
        report if expiration == "*" else pl.DataFrame()
    )
    for method in (api.option_history_quote, api.option_at_time_quote, api.option_history_greeks_all,
                   api.option_history_greeks_implied_volatility, api.option_history_ohlc):
        original = method.side_effect or (lambda frame=method.return_value, **kw: frame)
        method.side_effect = lambda expiration, source=original, **kw: (
            source(**kw) if expiration == EXP else pl.DataFrame()
        )
    assert run(store, api) == 1
    assert oi_leaves(store)[EXP]["status"] == "COMPLETE"
    assert oi_leaves(store)[extra_exp]["status"] == "PENDING_OI"
    assert store.state("OI", "DAY")["status"] == "PENDING_OI"
    # Old progress is a discovery hint, even when the rule change invalidates its status.
    oi_leaves(store)[extra_exp]["request_signature"] = "old"
    api.option_history_open_interest.reset_mock()
    assert selected(store, api, "OI") == 1
    assert [c.kwargs["expiration"] for c in api.option_history_open_interest.call_args_list] == ["*", extra_exp]

    late = client()
    new_exp = date(2020, 2, 7)
    late.option_history_open_interest.return_value = pl.concat([
        report, report.with_columns(pl.lit(str(extra_exp)).alias("expiration")),
        report.with_columns(pl.lit(str(new_exp)).alias("expiration")),
    ])
    assert selected(store, late, "OI") == 0
    late.option_history_open_interest.assert_called_once()
    assert set(oi_leaves(store)) == {EXP, extra_exp, new_exp}
    assert store.state("OI", "DAY")["row_count"] == 3
    assert all(row["status"] == "COMPLETE" for row in oi_leaves(store).values())


def oi_leaves(store):
    return {r["expiration"]: r for r in store.rows.values()
            if r["dataset"] == "OI" and r["shard_key"] != "DAY"}


@pytest.mark.parametrize("expiry, returned, expected", [
    (DAY, False, "NO_DATA"), (DAY, True, "COMPLETE"), (REPORT, False, "PENDING_OI"),
])
def test_oi_only_uses_prior_activity_and_checks_missing_expiry(report_morning, expiry, returned, expected):
    store, activity = MemoryStore(), client()
    seed = activity.option_list_contracts.return_value
    activity.option_list_contracts.return_value = pl.concat([
        seed, seed.with_columns(pl.lit(str(expiry)).alias("expiration"))
    ])
    assert selected(store, activity, "ACTIVITY") == 0
    api = client()
    report = api.option_history_open_interest.return_value
    fallback = report.with_columns(pl.lit(str(expiry)).alias("expiration")) if returned else pl.DataFrame()
    api.option_history_open_interest.side_effect = [report, fallback]
    assert selected(store, api, "OI") == int(expected == "PENDING_OI")
    api.option_list_contracts.assert_not_called()
    assert [c.kwargs["expiration"] for c in api.option_history_open_interest.call_args_list] == ["*", expiry]
    leaves = oi_leaves(store)
    assert leaves[EXP]["status"] == "COMPLETE"
    assert leaves[expiry]["status"] == expected
    assert leaves[expiry]["row_count"] == int(returned)
    assert store.state("OI", "DAY")["row_count"] == 1 + int(returned)
    if expected == "NO_DATA":
        assert leaves[expiry]["last_error"] == "NO_MESSAGE_AFTER_EXPIRY"
        assert store.state("OI", "DAY")["status"] == "COMPLETE"


@pytest.mark.parametrize("dataset,missing_side", [("BAR", "quote"), ("QUOTE", "trade")])
def test_oi_partial_rerun_uses_other_activity_side(report_morning, dataset, missing_side):
    store, activity = MemoryStore(), client()
    seed = activity.option_list_contracts.return_value
    extra = date(2020, 1, 24)
    both = pl.concat([seed, seed.with_columns(pl.lit(str(extra)).alias("expiration"))])
    activity.option_list_contracts.side_effect = lambda request_type, **kw: (
        both if request_type == missing_side else seed
    )
    assert selected(store, activity, "ACTIVITY") == 0
    api = client()
    api.option_history_open_interest.side_effect = [
        api.option_history_open_interest.return_value, pl.DataFrame()
    ]
    api.option_history_ohlc.side_effect = lambda expiration, **kw: (
        api.option_history_ohlc.return_value if expiration == EXP else pl.DataFrame()
    )
    api.option_history_quote.side_effect = lambda expiration, **kw: (
        api.option_history_quote.return_value if expiration == EXP else pl.DataFrame()
    )
    assert selected(store, api, dataset, "OI") == 1
    assert oi_leaves(store)[extra]["status"] == "PENDING_OI"
    assert store.state("OI", "DAY")["status"] == "PENDING_OI"


def test_report_day_wildcard_cannot_confirm_its_own_coverage(report_morning):
    store = MemoryStore()
    for _ in range(2):
        api = client()
        assert selected(store, api, "OI") == 1
        api.option_history_open_interest.assert_called_once()
        assert oi_leaves(store)[EXP]["status"] == "COMPLETE"
        assert store.state("OI", "DAY")["status"] == "PENDING_OI"
    bad = client()
    bad.option_history_open_interest.side_effect = ValueError("report unavailable")
    assert selected(store, bad, "OI") == 1
    assert oi_leaves(store)[EXP]["status"] == "COMPLETE"
    assert store.state("OI", "DAY")["status"] == "PARTIAL"
    assert "report unavailable" in store.state("OI", "DAY")["last_error"]
    assert selected(store, client(), "ACTIVITY") == 0
    assert selected(store, client(), "OI") == 0


def test_report_day_expired_series_alone_does_not_prove_publication(report_morning):
    store, api = MemoryStore(), client()
    api.option_list_contracts.return_value = api.option_list_contracts.return_value.with_columns(
        pl.lit(str(DAY)).alias("expiration")
    )
    api.option_history_open_interest.return_value = pl.DataFrame()
    assert selected(store, api, "ACTIVITY", "OI") == 1
    assert oi_leaves(store)[DAY]["status"] == "PENDING_OI"
    assert "OI" not in store.batches


def test_expired_series_request_failure_is_not_no_data(report_morning):
    store, api = MemoryStore(), client()
    seed = api.option_list_contracts.return_value
    api.option_list_contracts.return_value = pl.concat([
        seed, seed.with_columns(pl.lit(str(DAY)).alias("expiration"))
    ])
    api.option_history_open_interest.side_effect = [
        api.option_history_open_interest.return_value, ValueError("missing response")
    ]
    assert selected(store, api, "ACTIVITY", "OI") == 1
    assert oi_leaves(store)[EXP]["status"] == "COMPLETE"
    assert oi_leaves(store)[DAY]["status"] == "FAILED"
    assert store.state("OI", "DAY")["status"] == "PARTIAL"
    assert "missing response" in store.state("OI", "DAY")["last_error"]


def test_empty_wildcard_keeps_discovery_open_even_with_valid_fallback(report_morning):
    store, api = MemoryStore(), client()
    api.option_history_open_interest.side_effect = [
        pl.DataFrame(), api.option_history_open_interest.return_value
    ]
    assert selected(store, api, "ACTIVITY", "OI") == 1
    assert oi_leaves(store)[EXP]["status"] == "COMPLETE"
    assert store.state("OI", "DAY")["status"] == "PENDING_OI"
    assert selected(store, client(), "OI") == 0


def test_future_oi_report_stays_pending_without_query(monkeypatch):
    class AfterClose(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.combine(DAY, time(20), EASTERN).astimezone(tz)

    monkeypatch.setattr("theta_harvest.raw_pipeline.datetime", AfterClose)
    store, api = MemoryStore(), client()
    assert selected(store, api, "ACTIVITY", "OI") == 1
    api.option_history_open_interest.assert_not_called()
    assert oi_leaves(store)[EXP]["status"] == "PENDING_OI"
    assert store.state("OI", "DAY")["status"] == "PENDING_OI"


def test_expired_on_position_day_does_not_fabricate_oi_or_wait_forever(known_clock):
    store, api = MemoryStore(), client()
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": [DAY]})
    api.option_history_open_interest.return_value = pl.DataFrame()
    for method in (api.option_list_contracts, api.option_history_quote, api.option_at_time_quote,
                   api.option_history_greeks_all,
                   api.option_history_greeks_implied_volatility, api.option_history_ohlc):
        method.return_value = method.return_value.with_columns(pl.lit(str(DAY)).alias("expiration"))
    assert run(store, api) == 0
    assert "OI" not in store.batches
    assert store.state("OI")["status"] == "NO_DATA"
    assert store.state("OI")["last_error"] == "NO_MESSAGE_AFTER_EXPIRY"
    assert api.option_history_open_interest.call_count == 2


def selected(store, api, *names, interval="1m"):
    return RawHarvester(
        store, lambda: RawSDK(api), datasets=frozenset(names), workers=2, interval=interval
    ).run(("XYZ",), DAY, DAY)


@pytest.mark.parametrize("first,second", [("1m", "1h"), ("1h", "1m")])
@pytest.mark.parametrize("include_event", [False, True])
def test_intervals_share_daily_data_but_keep_independent_progress(first, second, include_event, known_clock):
    store = MemoryStore()
    market = {"QUOTE", "BAR", "GREEKS", "IV"}
    datasets = market | {"ACTIVITY", "OI"}
    if include_event:
        datasets.add("EVENT")
    for interval in (first, second):
        api = client()
        old = store.rows.copy()
        assert selected(store, api, *datasets, interval=interval) == 0
        assert all(store.rows[key] == row for key, row in old.items())
        for kind in market:
            history = getattr(api, HISTORY_METHODS[kind])
            history.assert_called_once()
            assert history.call_args.kwargs["interval"] == interval
            name = kind if interval == "1m" else kind + "_1H"
            assert store.state(name, "DAY")["status"] == store.state(name, "both")["status"] == "COMPLETE"
        if interval == first:
            assert api.option_list_contracts.call_count == 2
            api.option_history_open_interest.assert_called_once()
            assert "interval" not in api.option_history_open_interest.call_args.kwargs
            assert api.option_at_time_quote.call_count == (8 if include_event else 0)
        else:
            api.option_list_contracts.assert_not_called()
            api.option_history_open_interest.assert_not_called()
            api.option_at_time_quote.assert_not_called()

    expected = datasets | {kind + "_1H" for kind in market}
    if include_event:
        expected.update({"ALL", "ALL_1H"})
    assert {row["dataset"] for row in store.rows.values()} == expected
    for kind in expected:
        assert store.state(kind, "DAY")["status"] == "COMPLETE"
    never = Mock(side_effect=AssertionError("unnecessary authentication"))
    for interval in (first, second):
        assert RawHarvester(store, never, datasets=frozenset(datasets), interval=interval).run(
            ("XYZ",), DAY, DAY
        ) == 0
    never.assert_not_called()


@pytest.mark.parametrize("dataset", TABLES)
def test_single_dataset_only_writes_its_own_table_and_progress(dataset, known_clock):
    store, api = MemoryStore(), client()
    assert selected(store, api, dataset) == 0
    assert store.validated == {dataset}
    assert set(store.batches) == {dataset}
    assert {row["dataset"] for row in store.rows.values()} == {dataset}
    marker = store.state(dataset, "DAY")
    assert marker["data_date"] == DAY and marker["status"] == "COMPLETE"
    assert marker["row_count"] == sum(part.height for part in store.batches[dataset])
    history = {name for name, _, _ in api.method_calls if name.startswith("option_history_")}
    assert history == (set() if dataset in ("ACTIVITY", "EVENT") else {HISTORY_METHODS[dataset]})
    assert api.option_at_time_quote.call_count == (8 if dataset == "EVENT" else 0)
    if dataset == "QUOTE":
        intervals = {call.kwargs["interval"] for call in api.option_history_quote.call_args_list}
        assert intervals == {"1m"}
    if dataset == "OI":
        api.option_list_contracts.assert_not_called()
        assert store.state("OI")["data_date"] == REPORT
    else:
        api.calendar_on_date.assert_called_once_with(date=DAY)
        kinds = {call.kwargs["request_type"] for call in api.option_list_contracts.call_args_list}
        assert kinds == ({"trade", "quote"} if dataset == "ACTIVITY"
                         else {"trade"} if dataset == "BAR" else {"quote"})
    never = Mock(side_effect=AssertionError("unnecessary authentication"))
    assert RawHarvester(store, never, datasets=frozenset({dataset})).run(
        ("XYZ",), DAY, DAY
    ) == 0
    never.assert_not_called()


def test_expanding_and_reordering_selection_reuses_independent_days(known_clock):
    store = MemoryStore()
    assert selected(store, client(), "QUOTE") == 0
    first = store.state("QUOTE", "DAY").copy()
    api = client()
    assert selected(store, api, "IV", "QUOTE") == 0
    api.option_history_quote.assert_not_called()
    api.option_history_greeks_implied_volatility.assert_called_once()
    assert set(store.batches) == {"QUOTE", "IV"}
    assert store.state("QUOTE", "DAY") == first
    again = client()
    assert selected(store, again, "QUOTE", "IV") == 0
    assert again.method_calls == []
    assert "ALL" not in {r["dataset"] for r in store.rows.values()}
    rest = client()
    assert run(store, rest) == 0
    rest.option_history_greeks_implied_volatility.assert_not_called()
    rest.option_history_quote.assert_not_called()
    assert rest.option_at_time_quote.call_count == 8
    assert set(store.batches) == set(TABLES)
    assert store.state("ALL")["row_count"] == sum(store.state(k, "DAY")["row_count"] for k in TABLES)


def test_unconfirmed_oi_or_event_does_not_reopen_quote():
    store, api = MemoryStore(), client()
    api.option_history_open_interest.return_value = pl.DataFrame()
    assert selected(store, api, "QUOTE", "OI", "EVENT") == 1
    assert store.state("OI", "DAY")["status"] == "PENDING_OI"
    assert store.state("EVENT", "DAY")["status"] == "PARTIAL"
    assert store.state("QUOTE", "DAY")["status"] == "COMPLETE"
    again = client()
    assert selected(store, again, "QUOTE") == 0
    assert again.method_calls == []
    assert selected(store, again, "OI", "QUOTE") == 0
    again.option_history_quote.assert_not_called()
    again.option_list_contracts.assert_not_called()


def test_dataset_discovery_failure_does_not_block_other_side():
    store, api = MemoryStore(), client()
    other = EXP + timedelta(days=7)
    api.option_list_expirations.return_value = pl.DataFrame({"expiration": [EXP, other]})

    def dates(request_type, expiration, **kw):
        assert expiration == other
        if request_type == "trade":
            raise ValueError("trade list not ready")
        return pl.DataFrame()

    api.option_list_dates.side_effect = dates
    assert selected(store, api, "QUOTE", "BAR") == 1
    assert store.state("QUOTE", "DAY")["status"] == "COMPLETE"
    assert store.state("BAR", "DAY")["status"] == "PARTIAL"
    assert set(store.batches) == {"QUOTE", "BAR"}
    recovered = client()
    recovered.option_list_expirations.return_value = api.option_list_expirations.return_value
    recovered.option_history_ohlc.return_value = api.option_history_ohlc.return_value.with_columns(
        expiration=pl.lit(str(other))
    )
    assert selected(store, recovered, "QUOTE", "BAR") == 0
    recovered.option_list_dates.assert_called_once_with(
        symbol="XYZ", expiration=other, request_type="trade", strike="*", right="both"
    )
    recovered.option_history_quote.assert_not_called()
    recovered.option_history_ohlc.assert_called_once()
    assert recovered.option_history_ohlc.call_args.kwargs["expiration"] == other
    assert store.state("BAR", "DAY")["row_count"] == 2


def test_cli_accepts_mixed_case_repeated_names_and_infers_clickhouse(monkeypatch, tmp_path, lark_messages):
    store, api = MemoryStore(), client()
    config = tmp_path / "example.toml"
    config.write_text(
        Path("config.example.toml").read_text(encoding="utf-8").replace(
            '["NVDA", "AAPL", "CBRS", "NBIS"]', '["XYZ"]'
        ), encoding="utf-8",
    )
    monkeypatch.setattr(raw_storage, "RawStorage", lambda cfg, interval: store)
    monkeypatch.setattr(cli, "ThetaClient", Mock(return_value=api))
    never = Mock(side_effect=AssertionError("unexpected legacy route or network operation"))
    monkeypatch.setattr(cli, "ClickHouseStorage", never)
    monkeypatch.setattr(cli.LarkNotifier, "notify_error", never)
    args = ["--config", str(config), "--start-date", str(DAY), "--end-date", str(DAY),
            "--dataset", "IV,qUoTe", "ohlc", "--dataset", "bar", "--interval", "1m"]
    assert cli.main(args) == 0
    assert len(lark_messages) == 1 and "成功 3 项" in lark_messages[0]
    assert "BAR, IV, QUOTE" in lark_messages[0] and "EVENT" not in lark_messages[0]
    assert set(store.batches) == {"BAR", "IV", "QUOTE"}
    api.option_history_ohlc.assert_called_once()
    never.assert_not_called()


@pytest.mark.parametrize("options", [
    ["--dataset", "quote", "--storage", "csv"], ["--dataset", "quote", "--force"],
    ["--dataset", "all", "bar"], ["--dataset", "unknown"], ["--dataset", "iv,,bar"],
])
def test_invalid_dataset_options_rejected_before_config_or_network(monkeypatch, options):
    never = Mock(side_effect=AssertionError("unexpected configuration access"))
    monkeypatch.setattr(cli, "load_config", never)
    assert cli.main(["--start-date", str(DAY), "--end-date", str(DAY), "--interval", "1m", *options]) == 2
    never.assert_not_called()


def test_report_calendar_failure_only_blocks_oi():
    store, api = MemoryStore(), client()
    calendar = api.calendar_on_date.side_effect

    def get_session(date):
        if date != DAY:
            raise ValueError("no report calendar")
        return calendar(date)

    api.calendar_on_date.side_effect = get_session
    assert selected(store, api, "OI", "QUOTE") == 1
    assert store.state("OI", "DAY")["status"] == "PARTIAL"
    assert store.state("QUOTE", "DAY")["status"] == "COMPLETE"
    assert set(store.batches) == {"QUOTE"}
    api.option_history_open_interest.assert_not_called()


def test_separately_completed_datasets_can_build_aggregate_without_authentication(known_clock):
    store = MemoryStore()
    assert selected(store, client(), "QUOTE", "BAR", "IV", "GREEKS") == 0
    assert selected(store, client(), "ACTIVITY", "OI", "EVENT") == 0
    assert all(r["dataset"] != "ALL" for r in store.rows.values())
    never = Mock(side_effect=AssertionError("unexpected authentication"))
    assert RawHarvester(store, never).run(("XYZ",), DAY, DAY) == 0
    never.assert_not_called()
    assert store.state("ALL")["status"] == "COMPLETE"


def test_event_clock_change_invalidates_both_aggregates_without_refetching_history(known_clock, monkeypatch):
    store = MemoryStore()
    assert run(store, client()) == 0
    assert selected(store, client(), *TABLES, interval="1h") == 0
    assert store.state("ALL_1H", "DAY")["status"] == "COMPLETE"
    with monkeypatch.context() as patch:
        patch.setattr(RawSDK, "QUOTE_CLOCK", ("UNKNOWN", ""))
        assert selected(store, client(), "EVENT") == 1
    assert store.state("ALL")["status"] == "PARTIAL"
    assert store.state("ALL_1H", "DAY")["status"] == "PARTIAL"
    again = client()
    assert run(store, again) == 0
    again.option_history_quote.assert_not_called()
    assert again.option_at_time_quote.call_count == 8
    again.option_history_ohlc.assert_not_called()
    again.option_history_open_interest.assert_not_called()
    restored = client()
    assert selected(store, restored, *TABLES, interval="1h") == 0
    assert restored.method_calls == []
    assert store.state("ALL_1H", "DAY")["status"] == "COMPLETE"
