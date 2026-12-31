from concurrent.futures import ThreadPoolExecutor
from datetime import date, time, timedelta
from threading import Barrier
from unittest.mock import MagicMock, Mock

import grpc
import polars as pl
import pytest
from thetadata import ThetaClient
from thetadata.errors import AuthenticationError, NoDataFoundError

from theta_harvest.client_session import RefreshingThetaClient
from theta_harvest.pipeline import RetryExhaustedError
from theta_harvest.raw_sdk import AccessDenied, CorruptHistoryData, RawSDK, ResponseTooLarge, Session


DAY = date(2026, 6, 12)
EXP = date(2026, 6, 24)


@pytest.mark.parametrize("interval", ["1m", "1h"])
def test_history_uses_real_sdk_serialization_with_offline_stub(interval):
    # Skip the authenticating initializer and intercept all RPCs at the stub.
    client = ThetaClient.__new__(ThetaClient)
    client.auth_token, client.email, client.dataframe_type = None, "", "polars"
    client.timeout, client.stub = 300, MagicMock()
    sdk = RawSDK(client)
    for dataset in ("QUOTE", "BAR", "GREEKS", "IV"):
        sdk.history(dataset, "SPY", DAY, EXP, end=time(16, 15), interval=interval)
    sdk.history("OI", "SPY", date(2026, 6, 15), "*")
    calls = client.stub.method_calls
    assert [name for name, _, _ in calls] == [
        "GetOptionHistoryQuote", "GetOptionHistoryOhlc", "GetOptionHistoryGreeksAll",
        "GetOptionHistoryGreeksImpliedVolatility",
        "GetOptionHistoryOpenInterest",
    ]
    for _, args, kwargs in calls[:4]:
        p = args[0].params
        assert (p.date, p.interval, p.start_time, p.end_time) == (
            "2026-06-12", interval, "09:30:00.000", "16:15:00.000"
        )
        assert (p.contract_spec.strike, p.contract_spec.right) == ("*", "both")
        assert kwargs == {"timeout": 300}
    for _, args, _ in calls[2:4]:
        assert (args[0].params.rate_type, args[0].params.version) == ("sofr", "latest")
    oi = calls[4].args[0].params
    assert (oi.date, oi.contract_spec.expiration) == ("2026-06-15", "*")
    assert {field.name for field, _ in oi.ListFields()} == {"date", "contract_spec"}
    with pytest.raises(ValueError, match="BAR"):
        sdk.history("BAR", "SPY", DAY, EXP, start=time(9, 31))
    with pytest.raises(ValueError, match="EVENT"):
        sdk.history("EVENT", "SPY", DAY, EXP, end=time(9, 30))
    sdk.quote_at_time("SPY", DAY, EXP, time(10, 30), right="put", strike="325")
    request = client.stub.GetOptionAtTimeQuote.call_args
    point = request.args[0].params
    assert (point.start_date, point.end_date, point.time_of_day) == (
        "2026-06-12", "2026-06-12", "10:29:59.999"
    )
    assert (point.contract_spec.expiration, point.contract_spec.right, point.contract_spec.strike) == (
        "2026-06-24", "put", "325"
    )
    assert request.kwargs == {"timeout": 300}
    assert sdk.requests == 6 and sdk.retries == 0
    client.stub.GetOptionHistoryQuote.assert_called_once()


def test_event_point_retries_only_the_same_point_and_notifies_on_exhaustion(monkeypatch):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda seconds: None)
    client, notifier = Mock(), Mock()
    client.option_at_time_quote.side_effect = TimeoutError("point timeout")
    sdk = RawSDK(client, notifier)
    with pytest.raises(RetryExhaustedError, match="option_at_time_quote"):
        sdk.quote_at_time("SPY", DAY, EXP, time(15, 45), right="both", strike="*")
    assert (sdk.requests, sdk.retries) == (5, 4)
    assert client.option_at_time_quote.call_count == 5
    for call in client.option_at_time_quote.call_args_list:
        assert call.kwargs["time_of_day"] == time(15, 44, 59, 999000)
    notifier.notify_error.assert_called_once()
    client.option_history_quote.assert_not_called()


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


def test_only_intraday_record_errors_split_before_retries_or_notification(monkeypatch):
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", lambda seconds: None)
    api, notifier = Mock(), Mock()
    sdk = RawSDK(api, notifier)
    corrupt = RPCError(grpc.StatusCode.INTERNAL)
    corrupt.details = lambda: "Corrupt FIT data: invalid tick width"
    api.option_history_quote.side_effect = [
        corrupt, RPCError(grpc.StatusCode.INTERNAL, "temporary upstream failure"), pl.DataFrame(),
        RPCError(grpc.StatusCode.INVALID_ARGUMENT, "invalid interval"),
    ]
    with pytest.raises(CorruptHistoryData, match="Corrupt FIT data"):
        sdk.history("QUOTE", "NVDA", DAY, EXP)
    assert sdk.requests == 1
    assert sdk.history("QUOTE", "NVDA", DAY, EXP).is_empty()
    with pytest.raises(grpc.RpcError, match="invalid interval"):
        sdk.history("QUOTE", "NVDA", DAY, EXP)
    api.option_history_open_interest.side_effect = [corrupt, pl.DataFrame()]
    assert sdk.history("OI", "NVDA", DAY, EXP).is_empty()
    assert (sdk.requests, sdk.retries) == (6, 2)
    notifier.notify_error.assert_not_called()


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


def test_timings_count_failed_attempts_but_exclude_backoff_and_rate_limit(monkeypatch):
    now = 0.0

    def advance(seconds):
        nonlocal now
        now += seconds

    def quote(**params):
        advance(0.5)
        if sdk.requests == 1:
            raise TimeoutError()
        if sdk.requests == 2:
            raise RPCError(grpc.StatusCode.RESOURCE_EXHAUSTED)
        return pl.DataFrame()

    monkeypatch.setattr("theta_harvest.raw_sdk.monotonic", lambda: now)
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", advance)
    sdk = RawSDK(Mock(option_history_quote=quote))
    sdk.history("QUOTE", "NVDA", DAY, EXP)
    assert now == 62.5
    expected = {"calls": 3, "seconds": 1.5, "peak": 1}
    assert sdk.timings() == {"total": expected, "option_history_quote": expected}
    sdk.reset_timings()
    assert sdk.timings() == {"total": {"calls": 0, "seconds": 0.0, "peak": 0}}
    assert (sdk.requests, sdk.retries) == (3, 2)


def test_timings_measure_overlapping_methods_across_threads():
    barrier = Barrier(3, timeout=5)

    def request(**params):
        barrier.wait()
        return pl.DataFrame()

    sdk = RawSDK(Mock(option_history_quote=request, option_history_ohlc=request))
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(lambda dataset: sdk.history(dataset, "NVDA", DAY, EXP), ("QUOTE", "BAR", "QUOTE")))
    timings = sdk.timings()
    quote, bar, total = timings["option_history_quote"], timings["option_history_ohlc"], timings["total"]
    assert (quote["calls"], quote["peak"]) == (2, 2)
    assert (bar["calls"], bar["peak"]) == (1, 1)
    assert (total["calls"], total["peak"]) == (3, 3)
    assert total["seconds"] == pytest.approx(quote["seconds"] + bar["seconds"])
    assert (sdk.requests, sdk.retries) == (0, 0)


def test_retry_backoff_releases_the_only_slot_for_discovery(monkeypatch):
    api = Mock()
    api.option_history_quote.side_effect = [TimeoutError(), pl.DataFrame()]
    api.option_list_strikes.return_value = pl.DataFrame({"strike": [100.0]})
    sdk = RawSDK(api)
    sdk.set_request_limit(1)
    with ThreadPoolExecutor(1) as pool:
        def backoff(seconds):
            assert seconds == 1
            assert pool.submit(sdk.strikes, "NVDA", EXP).result(timeout=3) == [100.0]

        monkeypatch.setattr("theta_harvest.raw_sdk.sleep", backoff)
        assert sdk.history("QUOTE", "NVDA", DAY, EXP).is_empty()
    assert sdk.timings()["total"]["peak"] == 1
    assert sdk.timings()["total"]["calls"] == 3
    assert (sdk.requests, sdk.retries) == (2, 1)


@pytest.mark.parametrize("hint,extension,expected", [
    ("0", 0, [60]), ("91", 0, [91]), ("0", 10, [60, 10]),
])
def test_throttling_respects_server_delay_and_extensions(monkeypatch, hint, extension, expected):
    delays = []

    def advance(seconds):
        delays.append(seconds)
        assert len(delays) <= len(expected)
        if len(delays) == 1:
            # A second in-flight call can receive a later Retry-After during this wait.
            sdk._pause_until += extension

    monkeypatch.setattr("theta_harvest.raw_sdk.monotonic", lambda: sum(delays))
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", advance)
    client = Mock()
    client.option_history_quote.side_effect = [
        RPCError(grpc.StatusCode.RESOURCE_EXHAUSTED, retry_after=hint), pl.DataFrame()
    ]
    sdk = RawSDK(client)
    assert sdk.history("QUOTE", "NVDA", DAY, EXP).is_empty()
    assert delays == expected


def test_auth_errors_and_oversized_response_never_become_empty_results():
    client, factory = Mock(), Mock()
    client.option_history_quote.side_effect = [
        RPCError(grpc.StatusCode.PERMISSION_DENIED),
        RPCError(grpc.StatusCode.RESOURCE_EXHAUSTED, "Received message larger than max"),
    ]
    sdk = RawSDK(RefreshingThetaClient(client, factory))
    for error in (AccessDenied, ResponseTooLarge):
        with pytest.raises(error):
            sdk.history("QUOTE", "NVDA", DAY, EXP)
    assert (sdk.requests, sdk.retries) == (2, 0)
    factory.assert_not_called()


def test_repeated_invalid_sessions_replay_iv_without_spending_network_retries(monkeypatch):
    auth_waits, backoffs = [], []
    monkeypatch.setattr("theta_harvest.client_session.monotonic", lambda: sum(auth_waits))
    monkeypatch.setattr("theta_harvest.client_session.sleep", auth_waits.append)
    monkeypatch.setattr("theta_harvest.raw_sdk.sleep", backoffs.append)
    client, notifier = Mock(), Mock()
    iv = client.option_history_greeks_implied_volatility
    iv.side_effect = [
        *(RPCError(grpc.StatusCode.UNAUTHENTICATED) for _ in range(7)),
        *(TimeoutError() for _ in range(4)),
        pl.DataFrame({"iv": [0.5]}),
    ]
    factory = Mock(return_value=client)
    sdk = RawSDK(RefreshingThetaClient(client, factory), notifier)
    result = sdk.history("IV", "NVDA", DAY, EXP, interval="1h")
    assert result["iv"].to_list() == [0.5]
    assert factory.call_count == 7 and auth_waits == [10] * 6
    assert backoffs == [1, 2, 4, 8]
    assert iv.call_args_list == [iv.call_args] * 12
    assert (sdk.requests, sdk.retries) == (12, 11)
    assert sdk.timings()["total"]["calls"] == 12
    notifier.notify_error.assert_not_called()


def test_refresh_factory_failures_wait_for_recovery_and_allow_interruption(monkeypatch):
    delays = []
    monkeypatch.setattr("theta_harvest.client_session.sleep", delays.append)
    old, new = Mock(), Mock()
    old.option_history_quote.side_effect = RPCError(grpc.StatusCode.UNAUTHENTICATED)
    new.option_history_quote.return_value = pl.DataFrame({"bid": [1.5]})
    factory = Mock(side_effect=[AuthenticationError("expired"), TimeoutError(), new])
    sdk = RawSDK(RefreshingThetaClient(old, factory))
    assert sdk.history("QUOTE", "NVDA", DAY, EXP)["bid"].to_list() == [1.5]
    assert delays == [10, 10]
    assert old.option_history_quote.call_args == new.option_history_quote.call_args
    assert (sdk.requests, sdk.retries) == (2, 1)

    interrupted = RefreshingThetaClient(old, Mock(side_effect=KeyboardInterrupt))
    with pytest.raises(KeyboardInterrupt):
        interrupted.option_history_quote()


@pytest.mark.parametrize("empty", [False, True])
def test_reauth_alerts_count_rejected_sessions_and_reset_after_valid_response(monkeypatch, empty):
    waits, alerts = [], []
    monkeypatch.setattr("theta_harvest.client_session.monotonic", lambda: sum(waits))
    monkeypatch.setattr("theta_harvest.client_session.sleep", waits.append)
    client = Mock()
    denied = RPCError(grpc.StatusCode.UNAUTHENTICATED)
    valid = NoDataFoundError() if empty else pl.DataFrame({"bid": [1.0]})
    client.option_history_quote.side_effect = [denied] * 16 + [valid, denied, valid]

    def notify(operation, reason, elapsed):
        alerts.append((sum(waits), operation, reason, elapsed))

    sdk = RawSDK(RefreshingThetaClient(client, lambda: client, on_auth_alert=notify))
    assert sdk.history("QUOTE", "NVDA", DAY, EXP).is_empty() == empty
    assert alerts == [(t, "option_history_quote", "UNAUTHENTICATED", 70) for t in (70, 140)]
    waits.append(300)
    assert sdk.history("QUOTE", "NVDA", DAY, EXP).is_empty() == empty
    assert len(alerts) == 2


def test_reauth_alert_failure_does_not_stop_retries_or_flood_notifications(monkeypatch):
    waits = []
    monkeypatch.setattr("theta_harvest.client_session.monotonic", lambda: sum(waits))
    monkeypatch.setattr("theta_harvest.client_session.sleep", waits.append)
    old, new = Mock(), Mock()
    old.request.side_effect = RPCError(grpc.StatusCode.UNAUTHENTICATED)
    new.request.return_value = "ok"
    factory = Mock(side_effect=[AuthenticationError("expired")] * 15 + [new])
    notify = Mock(side_effect=RuntimeError("alert unavailable"))
    client = RefreshingThetaClient(old, factory, on_auth_alert=notify)
    assert client.request() == "ok"
    assert waits == [10] * 15
    assert [c.args for c in notify.call_args_list] == [("request", "AuthenticationError", 70)] * 2
