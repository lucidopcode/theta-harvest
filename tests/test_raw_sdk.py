from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta, timezone
from unittest.mock import MagicMock, Mock

import grpc
import polars as pl
import pytest
from thetadata import ThetaClient
from thetadata.errors import NoDataFoundError

from theta_harvest.client_session import RefreshingThetaClient
from theta_harvest.pipeline import RetryExhaustedError
from theta_harvest.raw_sdk import AccessDenied, RawSDK, ResponseTooLarge, Session


DAY = date(2026, 6, 12)
EXP = date(2026, 6, 24)


def test_history_uses_real_sdk_serialization_with_offline_stub():
    # Skip the authenticating initializer and intercept all RPCs at the stub.
    client = ThetaClient.__new__(ThetaClient)
    client.auth_token, client.email, client.dataframe_type = None, "", "polars"
    client.timeout, client.stub = 300, MagicMock()
    sdk = RawSDK(client)
    for dataset in ("QUOTE", "BAR", "GREEKS", "IV"):
        sdk.history(dataset, "SPY", DAY, EXP, end=time(16, 15))
    sdk.history("EVENT", "SPY", DAY, EXP, right="put", strike="325", end=time(10, 30))
    sdk.history("OI", "SPY", date(2026, 6, 15), "*")
    calls = client.stub.method_calls
    assert [name for name, _, _ in calls] == [
        "GetOptionHistoryQuote", "GetOptionHistoryOhlc", "GetOptionHistoryGreeksAll",
        "GetOptionHistoryGreeksImpliedVolatility", "GetOptionHistoryQuote",
        "GetOptionHistoryOpenInterest",
    ]
    for _, args, kwargs in calls[:4]:
        p = args[0].params
        assert (p.date, p.interval, p.start_time, p.end_time) == (
            "2026-06-12", "1m", "09:30:00.000", "16:15:00.000"
        )
        assert (p.contract_spec.strike, p.contract_spec.right) == ("*", "both")
        assert kwargs == {"timeout": 300}
    for _, args, _ in calls[2:4]:
        assert (args[0].params.rate_type, args[0].params.version) == ("sofr", "latest")
    tick = calls[4].args[0].params
    assert (tick.interval, tick.end_time) == ("tick", "10:29:59.999")
    assert (tick.contract_spec.right, tick.contract_spec.strike) == ("put", "325")
    oi = calls[5].args[0].params
    assert (oi.date, oi.contract_spec.expiration) == ("2026-06-15", "*")
    assert {field.name for field, _ in oi.ListFields()} == {"date", "contract_spec"}
    with pytest.raises(ValueError, match="BAR"):
        sdk.history("BAR", "SPY", DAY, EXP, start=time(9, 31))
    with pytest.raises(ValueError, match="EVENT"):
        sdk.history("EVENT", "SPY", DAY, EXP, end=time(9, 30))
    assert sdk.requests == 6 and sdk.retries == 0
    sdk.quote_at_time("SPY", DAY, EXP, time(10, 30), right="put", strike="325")
    request = client.stub.GetOptionAtTimeQuote.call_args
    point = request.args[0].params
    assert (point.start_date, point.end_date, point.time_of_day) == (
        "2026-06-12", "2026-06-12", "10:29:59.999"
    )
    assert (point.contract_spec.expiration, point.contract_spec.right, point.contract_spec.strike) == (
        "2026-06-24", "put", "325"
    )
    assert request.kwargs == {"timeout": 30}


@pytest.mark.parametrize("day,utc_hour", [(DAY, 14), (date(2026, 1, 2), 15)])
def test_event_half_open_windows_across_dst(day, utc_hour):
    client = Mock()
    sdk = RawSDK(client)
    boundary = datetime.combine(day, time(utc_hour, 30), timezone.utc)
    left = pl.DataFrame({"timestamp": [boundary - timedelta(milliseconds=1)]})
    right = pl.DataFrame({"timestamp": [boundary, boundary]})
    client.option_history_quote.side_effect = [left, right, right, left]
    prior = dict(start=time(10, 15), end=time(10, 30))
    after = dict(start=time(10, 30), end=time(10, 45))
    assert sdk.history("EVENT", "SPY", day, EXP, **prior).equals(left)
    assert sdk.history("EVENT", "SPY", day, EXP, **after).equals(right)
    for window in (prior, after):
        with pytest.raises(ValueError, match="超出请求窗口"):
            sdk.history("EVENT", "SPY", day, EXP, **window)


def test_discovery_reuses_dates_but_keeps_quote_and_trade_independent():
    client = Mock()
    client.option_list_expirations.return_value = pl.DataFrame({
        "expiration": ["2026-06-24", "2026-06-11", "2026-06-12", "2026-06-24"]
    })
    client.option_list_dates.side_effect = [NoDataFoundError(), pl.DataFrame({"date": [DAY]})]
    client.option_list_contracts.return_value = pl.DataFrame({"symbol": ["NVDA"]})
    client.option_list_strikes.return_value = pl.DataFrame({"strike": [200, 195, 200]})
    sdk = RawSDK(client)
    assert sdk.expirations("NVDA", DAY) == [DAY, EXP]
    assert sdk.expirations("NVDA", DAY + timedelta(days=1)) == [EXP]
    assert sdk.dates("NVDA", EXP) == {DAY}
    assert sdk.available_dates("NVDA", EXP, "quote") == set()
    assert sdk.available_dates("NVDA", EXP, "trade") == {DAY}
    assert sdk.strikes("NVDA", EXP) == [195, 200]
    assert sdk.contracts("NVDA", DAY, "quote").height == 1
    client.option_list_contracts.assert_called_once_with(symbol="NVDA", date=DAY, request_type="quote")
    assert sdk.requests == 5 and sdk.retries == 0


def test_session_holidays_early_close_and_smh_rule_change():
    def calendar(*, date):
        if date.weekday() >= 5:
            return pl.DataFrame({"type": ["weekend"]})
        if date == new_year:
            return pl.DataFrame({"type": ["full_close"]})
        kind, close = ("early_close", "13:00:00") if date == early else ("open", "16:00:00")
        return pl.DataFrame({"type": [kind], "open": ["09:30:00"], "close": [close]})

    new_year, early = date(2026, 1, 1), date(2025, 11, 28)
    sdk = RawSDK(Mock(calendar_on_date=calendar))
    assert sdk.session(new_year, "SPY") is None
    assert sdk.session(date(2025, 12, 31), "NVDA") == Session(time(16), date(2026, 1, 2))
    assert sdk.session(early, "NVDA") == Session(time(13), date(2025, 12, 1))
    before = sdk.requests
    for ticker in ("SPY", "QQQ", "SMH"):
        assert sdk.session(early, ticker).close == time(13, 15)
    assert sdk.requests == before
    assert sdk.session(date(2025, 8, 22), "SMH").close == time(16)
    assert sdk.session(date(2025, 8, 25), "SMH").close == time(16, 15)


def test_missing_calendar_or_invalid_discovery_cannot_signal_a_closed_day():
    client = Mock()
    client.calendar_on_date.side_effect = [NoDataFoundError(), pl.DataFrame({"type": ["other"]})]
    client.option_list_dates.return_value = pl.DataFrame({"date": [None]})
    sdk = RawSDK(client)
    for _ in range(2):
        with pytest.raises(ValueError, match="交易日历"):
            sdk.session(DAY, "NVDA")
    with pytest.raises(ValueError, match="date"):
        sdk.dates("NVDA", EXP)
    with pytest.raises(ValueError, match="日历范围"):
        sdk.session(date(2011, 12, 30), "NVDA")


class RPCError(grpc.RpcError):
    def __init__(self, status, message="", retry_after="0"):
        super().__init__(message)
        self.status, self.retry_after = status, retry_after

    def code(self):
        return self.status

    def trailing_metadata(self):
        return (("retry-after", self.retry_after),)


def test_retry_exhaustion_notifies_once_and_counters_are_thread_local(monkeypatch):
    delays = []
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", delays.append)
    client, notifier = Mock(), Mock()
    client.option_history_quote.side_effect = RPCError(grpc.StatusCode.DEADLINE_EXCEEDED)
    sdk = RawSDK(client, notifier)

    def request():
        with pytest.raises(RetryExhaustedError):
            sdk.history("QUOTE", "NVDA", DAY, EXP)
        return sdk.requests, sdk.retries

    with ThreadPoolExecutor(1) as pool:
        assert pool.submit(request).result() == (5, 4)
    assert delays == [1, 2, 4, 8]
    assert (sdk.requests, sdk.retries) == (0, 0)
    notifier.notify_error.assert_called_once()


@pytest.mark.parametrize("hint,expected", [("0", 60), ("91", 91)])
def test_throttling_respects_server_delay_and_minimum(monkeypatch, hint, expected):
    delays = []
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", delays.append)
    client = Mock()
    client.option_history_quote.side_effect = [
        RPCError(grpc.StatusCode.RESOURCE_EXHAUSTED, retry_after=hint), pl.DataFrame()
    ]
    assert RawSDK(client).history("QUOTE", "NVDA", DAY, EXP).is_empty()
    assert delays == [expected]


def test_auth_errors_and_oversized_response_never_become_empty_results(monkeypatch):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda seconds: None)
    client = Mock()
    client.option_history_quote.side_effect = [
        RPCError(grpc.StatusCode.PERMISSION_DENIED),
        RPCError(grpc.StatusCode.RESOURCE_EXHAUSTED, "Received message larger than max"),
        RPCError(grpc.StatusCode.UNAUTHENTICATED),
        RPCError(grpc.StatusCode.UNAUTHENTICATED),
    ]
    sdk = RawSDK(RefreshingThetaClient(client, lambda: client))
    for error in (AccessDenied, ResponseTooLarge, AccessDenied):
        with pytest.raises(error):
            sdk.history("QUOTE", "NVDA", DAY, EXP)
    assert (sdk.requests, sdk.retries) == (4, 1)
