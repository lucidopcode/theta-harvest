from datetime import date, datetime, timedelta, timezone
import math
from zoneinfo import ZoneInfo

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from theta_harvest.raw_frames import EventAccumulator, normalize, quality_counts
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


def test_event_cut_is_strict_carries_last_quote_and_keeps_pit():
    events = EventAccumulator(**OPTIONS)
    events.feed(pl.DataFrame([dict(QUOTE, timestamp=TICK - timedelta(minutes=30))]))
    events.feed(pl.DataFrame([
        dict(QUOTE, timestamp=CUT.astimezone(NY), ask=1.83, available_at=1234),
        dict(QUOTE, available_at=None),
        dict(QUOTE, available_at=None),
    ]))
    first = events.cut(CUT)
    assert first.columns == list(COLUMNS["EVENT"])
    assert first["timestamp"].item() == TICK.astimezone(timezone.utc)
    assert first["cut_at_utc"].item() == CUT
    assert first["clock_source"].item() == "UNKNOWN"
    assert first["availability_type"].item() == "UNKNOWN"
    assert first["available_at"].item() == 0
    assert first["ask"].item() == 1.82
    for hour in (1, 2):
        later = events.cut(CUT + timedelta(hours=hour))
        assert later["timestamp"].item() == CUT
        assert later["ask"].item() == 1.83
        assert later["available_at"].item() == 1234
        assert later["availability_type"].item() == "SOURCE"
    assert not events.issues


def test_event_tie_does_not_choose_by_return_order_or_hide_other_contracts():
    events = EventAccumulator(**OPTIONS, clock_source="SIP", clock_evidence="test fixture")
    events.feed(pl.DataFrame([QUOTE, dict(QUOTE, right="PUT")]))
    events.feed(pl.DataFrame([dict(QUOTE, bid=1.80)]))
    first = events.cut(CUT)
    assert set(first["right"]) == {"CALL", "PUT"}
    assert first["clock_source"].to_list() == ["SIP", "SIP"]
    assert first["clock_evidence"].to_list() == ["test fixture", "test fixture"]
    put = first.filter(pl.col("right") == "PUT").row(0, named=True)
    call = first.filter(pl.col("right") == "CALL").row(0, named=True)
    assert put["tie_candidates"] == [] and put["bid"] == QUOTE["bid"]
    assert call["bid"] is call["ask"] is None
    assert call["timestamp"] == TICK and call["cut_at_utc"] == CUT
    assert [q["bid"] for q in call["tie_candidates"]] == [1.80, 1.81]
    assert quality_counts(first) == {"null_values": 3, "nan_values": 0, "zero_values": 6}
    assert "TIE_UNRESOLVED" in events.issues[0]
    events.feed(pl.DataFrame([dict(QUOTE, timestamp=TICK + timedelta(minutes=1))]))
    later = events.cut(CUT + timedelta(hours=1))
    assert later.height == 2 and later["tie_candidates"].list.len().sum() == 0
    assert len(events.issues) == 1


def test_event_keeps_all_distinct_tied_payloads_and_pit_in_stable_order():
    a = dict(QUOTE, bid_size=486, available_at=42)
    b = dict(QUOTE, bid_size=474, available_at=None)
    c = dict(QUOTE, ask_condition=7, available_at=None)
    snapshots = []
    for rows in ([a, b, c, a], [c, b, a]):
        acc = EventAccumulator(**OPTIONS)
        acc.feed(pl.DataFrame(rows))
        acc.feed(pl.DataFrame([dict(QUOTE, timestamp=CUT)]))
        first = acc.cut(CUT)
        assert first.height == 1
        item = first.row(0, named=True)
        assert item["available_at"] == 0 and item["availability_type"] == "UNKNOWN"
        candidates = item["tie_candidates"]
        assert len(candidates) == 3
        assert {r["bid_size"] for r in candidates} == {0, 474, 486}
        assert all(r["ask_size"] is None for r in candidates)
        assert {(r["available_at"], r["availability_type"]) for r in candidates} == {
            (0, "UNKNOWN"), (42, "SOURCE")
        }
        snapshots.append(first)
        assert acc.cut(CUT + timedelta(hours=1))["tie_candidates"].to_list() == [[]]
    assert_frame_equal(*snapshots)


def test_event_no_prior_quote_day_boundary_and_clock_evidence(caplog):
    events = EventAccumulator(**OPTIONS)
    events.feed(pl.DataFrame([dict(QUOTE, timestamp=CUT)]))
    with caplog.at_level("INFO"):
        assert events.cut(CUT).is_empty()
    assert "NO_PRIOR_QUOTE" in caplog.text
    with pytest.raises(ValueError, match="美东交易日"):
        events.feed(pl.DataFrame([dict(QUOTE, timestamp=TICK - timedelta(days=1))]))
    with pytest.raises(ValueError, match="clock_evidence"):
        EventAccumulator(**OPTIONS, clock_source="PARTICIPANT")
    with pytest.raises(ValueError, match="clock_source"):
        EventAccumulator(**OPTIONS, clock_source="EXCHANGE", clock_evidence="test")


def test_event_winter_clock_keeps_only_distinct_latest_candidates():
    winter = datetime(2026, 1, 15, 10, 29, tzinfo=NY)
    events = EventAccumulator("NVDA", winter.date())
    ticks = pl.DataFrame([
        dict(QUOTE, timestamp=winter + timedelta(milliseconds=n), strike=price)
        for n in range(100) for price in (195.0, 200.0)
    ])
    events.feed(ticks.reverse())
    assert events._latest.height == 2
    cut = datetime(2026, 1, 15, 15, 30, tzinfo=timezone.utc)
    result = events.cut(cut)
    assert result.height == 2
    assert result["timestamp"].unique().item() == cut - timedelta(minutes=1, milliseconds=-99)
