from datetime import date, datetime, time, timedelta, timezone
import math
from zoneinfo import ZoneInfo

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from theta_harvest.raw_frames import event_snapshot, normalize, quality_counts
from theta_harvest.raw_storage import COLUMNS


DAY = date(2026, 6, 12)
NY = ZoneInfo("America/New_York")
CUT = datetime(2026, 6, 12, 10, 30, tzinfo=NY).astimezone(timezone.utc)
TICK = (CUT - timedelta(milliseconds=280)).astimezone(NY)
CONTRACT = dict(symbol="NVDA1", expiration="2026-06-12", strike=195.0, right="CALL")
QUOTE = dict(
    **CONTRACT, timestamp=TICK, bid_size=0, bid_exchange=3, bid=1.81, bid_condition=0,
    ask_size=None, ask_exchange=2, ask=1.82, ask_condition=1,
)
OPTIONS = dict(ticker="NVDA", data_date=DAY)


@pytest.mark.parametrize("request_type", ["quote", "trade"])
def test_activity_preserves_source_contract_and_request_type(request_type):
    frame = pl.DataFrame([CONTRACT, dict(CONTRACT, right="P")])
    result = normalize("ACTIVITY", frame, **OPTIONS, request_type=request_type)
    assert result.columns == list(COLUMNS["ACTIVITY"])
    assert result["symbol"].to_list() == ["NVDA1", "NVDA1"]
    assert result["ticker"].to_list() == ["NVDA", "NVDA"]
    assert result["expiration"].to_list() == [DAY, DAY]
    assert result["data_date"].to_list() == [DAY, DAY]
    assert result["right"].to_list() == ["CALL", "PUT"]
    assert result["request_type"].to_list() == [request_type] * 2


def test_bar_special_values_and_nullable_counts_are_distinct():
    row = dict(
        **CONTRACT, timestamp=TICK, open=0.0, high=math.inf, low=-math.inf, close=math.nan,
        volume=0, count=None, vwap=-4.0,
    )
    result = normalize("BAR", pl.DataFrame([row]), **OPTIONS)
    assert result.columns == list(COLUMNS["BAR"])
    assert result["open"].item() == result["volume"].item() == 0
    assert result["high"].item() == math.inf and result["low"].item() == -math.inf
    assert math.isnan(result["close"].item())
    assert result["vwap"].item() == -4
    assert result["count"].dtype == pl.Int64 and result["count"].item() is None
    assert quality_counts(result) == {"null_values": 1, "nan_values": 1, "zero_values": 2}


def test_quality_counts_excludes_identifiers_time_and_pit_without_modifying_frame():
    frame = pl.DataFrame({
        "strike": [0.0, 0.0], "available_at": [0, 0], "availability_type": [0, 0],
        "underlying_timestamp": [None, None], "timestamp": [0, 0],
        "ask": [math.nan, -0.0], "bid": [None, math.inf], "bid_size": [0, 9],
        "ask_exchange": [None, None],
    })
    original = frame.clone()
    assert quality_counts(frame) == {"null_values": 3, "nan_values": 1, "zero_values": 2}
    assert_frame_equal(frame, original)
    assert quality_counts(frame.select("bid_size")) == {
        "null_values": 0, "nan_values": 0, "zero_values": 1,
    }
    for empty in (frame.clear(), pl.DataFrame(), pl.DataFrame([CONTRACT])):
        assert quality_counts(empty) == {"null_values": 0, "nan_values": 0, "zero_values": 0}


@pytest.mark.parametrize(("dataset", "fields"), [
    ("GREEKS", "bid ask delta theta vega rho epsilon lambda gamma vanna charm vomma veta vera "
               "speed zomma color ultima d1 d2 dual_delta dual_gamma implied_vol iv_error"),
    ("IV", "bid bid_implied_vol midpoint implied_vol ask ask_implied_vol iv_error"),
])
def test_all_native_greeks_and_iv_fields_preserved(dataset, fields):
    values = {name: -float(index) for index, name in enumerate(fields.split())}
    underlying = TICK - timedelta(seconds=3)
    frame = pl.DataFrame([dict(
        **CONTRACT, **values, timestamp=TICK, underlying_timestamp=underlying, underlying_price=135,
    )])
    result = normalize(dataset, frame, **OPTIONS)
    assert result.columns == list(COLUMNS[dataset])
    assert result.select(*values).row(0, named=True) == values
    assert result["timestamp"].dtype == pl.Datetime("ms", "UTC")
    assert result["underlying_timestamp"].dtype == pl.Datetime("ms", "UTC")
    assert result["underlying_timestamp"].item() == underlying.astimezone(timezone.utc)
    assert result["underlying_price"].item() == 135
    assert result["available_at"].item() == 0


def test_oi_is_recorded_on_report_day_including_expired_contracts_and_multiple_messages():
    report = datetime(2026, 6, 15, 6, 30, 6, tzinfo=NY)
    frame = pl.DataFrame([
        dict(**CONTRACT, timestamp=report, open_interest=146),
        dict(**CONTRACT, timestamp=report + timedelta(milliseconds=1), open_interest=None),
    ])
    result = normalize("OI", frame, ticker="NVDA", data_date=report.date(), position_date=DAY)
    assert result.columns == list(COLUMNS["OI"])
    assert result["data_date"].to_list() == [report.date()] * 2
    assert result["position_date"].to_list() == [DAY] * 2
    assert result["open_interest"].to_list() == [146, None]
    with pytest.raises(ValueError, match="position_date"):
        normalize("OI", frame, **OPTIONS)


def test_quote_mixed_pit_and_replay():
    data = pl.DataFrame([
        dict(QUOTE, strike=190, available_at=None),
        dict(QUOTE, strike=195, available_at=0),
        dict(QUOTE, strike=200, available_at=1234567890123),
    ])
    result = normalize("QUOTE", data, **OPTIONS)
    assert result.columns == list(COLUMNS["QUOTE"])
    assert "updated_at" not in result.columns
    assert result["available_at"].dtype == pl.UInt64
    assert result["available_at"].to_list() == [0, 0, 1234567890123]
    assert result["availability_type"].to_list() == ["UNKNOWN", "UNKNOWN", "SOURCE"]
    assert_frame_equal(result, normalize("QUOTE", data, **OPTIONS))


@pytest.mark.parametrize("values", [
    {"right": "both"}, {"symbol": ""}, {"strike": None}, {"strike": math.nan},
    {"expiration": "2026-02-30"}, {"timestamp": None}, {"timestamp": TICK.replace(tzinfo=None)},
    {"available_at": -1}, {"available_at": 2.5}, {"bid_size": 0.5},
])
def test_rejects_invalid_identifiers_and_silent_numeric_coercion(values):
    with pytest.raises(ValueError):
        normalize("QUOTE", pl.DataFrame([dict(QUOTE, **values)]), **OPTIONS)


def test_schema_changes_and_conflicts_fail_without_dropping_data():
    frame = pl.DataFrame([QUOTE])
    with pytest.raises(ValueError, match="ask_condition.*new_field"):
        normalize("QUOTE", frame.rename({"ask_condition": "new_field"}), **OPTIONS)
    result = normalize("QUOTE", pl.concat([frame, frame]), **OPTIONS)
    assert result.height == 1
    assert result["timestamp"].item() == TICK.astimezone(timezone.utc)
    with pytest.raises(ValueError, match="同键异值"):
        normalize("QUOTE", pl.DataFrame([QUOTE, dict(QUOTE, bid=1.80)]), **OPTIONS)


def test_event_point_keeps_reported_timestamp_quote_and_pit():
    point = dict(QUOTE, available_at=1234)
    result = event_snapshot(pl.DataFrame([point, point]), **OPTIONS, cut=time(10, 30))
    assert result.columns == list(COLUMNS["EVENT"])
    assert result.height == 1
    row = result.row(0, named=True)
    assert row["cut_at_utc"] == CUT
    assert row["timestamp"] == TICK.astimezone(timezone.utc)
    assert row["clock_source"] == "UNKNOWN"
    assert "option_at_time_quote" in row["clock_evidence"]
    assert (row["available_at"], row["availability_type"]) == (1234, "SOURCE")
    assert row["tie_candidates"] == []
    for field in ("bid", "bid_size", "bid_exchange", "bid_condition",
                  "ask", "ask_size", "ask_exchange", "ask_condition"):
        assert row[field] == QUOTE[field]
    empty = event_snapshot(pl.DataFrame(), **OPTIONS, cut=time(11, 30))
    assert empty.is_empty() and empty.schema == result.schema


@pytest.mark.parametrize("change", [{"bid_size": 9}, {"timestamp": TICK - timedelta(minutes=1)}])
def test_event_rejects_two_distinct_point_results_for_one_contract(change):
    with pytest.raises(ValueError, match="EVENT 同键异值"):
        event_snapshot(pl.DataFrame([QUOTE, dict(QUOTE, **change)]), **OPTIONS, cut=time(10, 30))


@pytest.mark.parametrize("timestamp", [
    CUT, CUT + timedelta(milliseconds=1), TICK - timedelta(days=1),
    datetime.combine(DAY, time(9, 29, 59, 999000), NY),
])
def test_event_rejects_points_outside_same_session_before_cut(timestamp):
    with pytest.raises(ValueError, match="超出请求窗口"):
        event_snapshot(pl.DataFrame([dict(QUOTE, timestamp=timestamp)]), **OPTIONS, cut=time(10, 30))


@pytest.mark.parametrize("day,utc_hour", [(DAY, 14), (date(2026, 1, 15), 15)])
def test_event_preserves_open_and_last_millisecond_across_dst(day, utc_hour):
    cut = datetime.combine(day, time(utc_hour, 30), timezone.utc)
    opening = datetime.combine(day, time(9, 30), NY)
    latest = (cut - timedelta(milliseconds=1)).astimezone(NY)
    frame = pl.DataFrame([dict(QUOTE, timestamp=opening), dict(QUOTE, timestamp=latest, right="PUT")])
    result = event_snapshot(frame, ticker="NVDA", data_date=day, cut=time(10, 30),
                            clock_source="SIP", clock_evidence="test fixture")
    assert result["timestamp"].to_list() == [opening, latest]
    assert result["cut_at_utc"].to_list() == [cut, cut]
    assert result["clock_source"].to_list() == ["SIP", "SIP"]
    assert result["clock_evidence"].to_list() == ["test fixture", "test fixture"]
    assert result["tie_candidates"].to_list() == [[], []]


def test_event_clock_evidence_required():
    with pytest.raises(ValueError, match="clock_evidence"):
        event_snapshot(pl.DataFrame([QUOTE]), **OPTIONS, cut=time(10, 30), clock_source="PARTICIPANT")
    with pytest.raises(ValueError, match="clock_source"):
        event_snapshot(pl.DataFrame([QUOTE]), **OPTIONS, cut=time(10, 30), clock_source="EXCHANGE")
