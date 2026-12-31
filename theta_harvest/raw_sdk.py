from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from email.utils import parsedate_to_datetime
import logging
import math
from threading import BoundedSemaphore, Lock, local
from time import monotonic, sleep
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl
from thetadata.errors import AuthenticationError, NoDataFoundError

from .client_session import is_unauthenticated_session_error
from .pipeline import RetryExhaustedError, _to_polars


LOGGER = logging.getLogger(__name__)
EASTERN = ZoneInfo("America/New_York")
HISTORY_METHODS = {
    "ACTIVITY": "option_list_contracts",
    "QUOTE": "option_history_quote",
    "BAR": "option_history_ohlc",
    "GREEKS": "option_history_greeks_all",
    "IV": "option_history_greeks_implied_volatility",
    "OI": "option_history_open_interest",
    "EVENT": "option_at_time_quote",
}
MODEL_PARAMS = {
    "annual_dividend": None,
    "annual_dividend_amount": None,
    "rate_type": "sofr",
    "rate_value": None,
    "version": "latest",
}


class ResponseTooLarge(RuntimeError):
    """The caller must split this request before retrying."""


class CorruptHistoryData(RuntimeError):
    """ThetaData could not decode a record in an intraday history request."""


class AccessDenied(RuntimeError):
    """The credentials cannot currently access this endpoint."""


@dataclass(frozen=True)
class Session:
    close: time
    report_date: date | None


@dataclass
class _Timing:
    calls: int = 0
    seconds: float = 0.0
    active: int = 0
    peak: int = 0


def _dates(frame: pl.DataFrame, column: str) -> set[date]:
    if frame.is_empty():
        return set()
    values = frame.get_column(column)
    if values.null_count() or values.dtype not in (pl.Date, pl.String, pl.Datetime):
        raise ValueError(f"ThetaData 返回无效的 {column} 数据")
    parsed = values.str.to_date("%Y-%m-%d") if values.dtype == pl.String else values.cast(pl.Date)
    return set(parsed.to_list())


def _retry_after(error: Exception) -> float:
    headers = getattr(getattr(error, "response", None), "headers", {})
    metadata = getattr(error, "trailing_metadata", None)
    if callable(metadata):
        headers = dict(metadata() or ())
    value = headers.get("retry-after", "")
    try:
        return max(60, float(value))
    except (ValueError, TypeError):
        try:
            until = parsedate_to_datetime(value)
            return max(60, (until - datetime.now(until.tzinfo)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return 60


class RawSDK:
    """One collection run. Share discovery results, never cache history frames."""

    # The feed identifies OPRA NBBO, but does not specify the timestamp clock.
    QUOTE_CLOCK = ("UNKNOWN", "")

    def __init__(self, client: Any, notifier: Any = None) -> None:
        self.client = client
        self.notifier = notifier
        self._counts = local()
        self._calendar: dict[date, time | None] = {}
        self._expirations: dict[str, list[date]] = {}
        self._available: dict[tuple[str, date, str], set[date]] = {}
        self._strikes: dict[tuple[str, date], list[float]] = {}
        self._pause_lock = Lock()
        self._pause_until = 0.0
        self._slots = BoundedSemaphore(8)
        self._timing_lock = Lock()
        self.reset_timings()

    def set_request_limit(self, limit: int) -> None:
        """Configure once before dispatch, including coordinator and retry calls."""
        self._slots = BoundedSemaphore(limit)

    def reset_timings(self) -> None:
        with self._timing_lock:
            self._timings = {"total": _Timing()}

    def timings(self) -> dict[str, dict[str, int | float]]:
        """Snapshot actual SDK attempts. Overlapping calls contribute their full durations."""
        with self._timing_lock:
            return {
                name: {"calls": t.calls, "seconds": t.seconds, "peak": t.peak}
                for name, t in self._timings.items()
            }

    def _timed_request(self, name: str, method: Callable[..., Any], params: dict[str, Any]) -> Any:
        with self._timing_lock:
            counters = self._timings["total"], self._timings.setdefault(name, _Timing())
            for t in counters:
                t.calls += 1
                t.active += 1
                t.peak = max(t.peak, t.active)
        started = monotonic()
        try:
            return method(**params)
        finally:
            elapsed = monotonic() - started
            with self._timing_lock:
                for t in counters:
                    t.active -= 1
                    t.seconds += elapsed

    @property
    def requests(self) -> int:
        return getattr(self._counts, "requests", 0)

    @property
    def retries(self) -> int:
        return getattr(self._counts, "retries", 0)

    def _call(self, name: str, **params: Any) -> pl.DataFrame:
        context = " ".join(f"{k}={v}" for k, v in params.items())
        method = getattr(self.client, name)
        refreshed = False
        for attempt in range(1, 6):
            self._slots.acquire()
            try:
                while True:
                    with self._pause_lock:
                        delay = self._pause_until - monotonic()
                    if delay <= 0:
                        break
                    sleep(math.ceil(delay))
                self._counts.requests = self.requests + 1
                self._counts.retries = self.retries + int(attempt > 1)
                response = self._timed_request(name, method, params)
            except NoDataFoundError:
                return pl.DataFrame()
            except (ResponseTooLarge, AccessDenied, ValueError, TypeError, pl.exceptions.PolarsError):
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                status = str(code()).rsplit(".", 1)[-1] if callable(code) else ""
                http = getattr(getattr(exc, "response", None), "status_code", None)
                if isinstance(exc, (AuthenticationError, PermissionError)) or (
                    status == "PERMISSION_DENIED" or http in (401, 403)
                ):
                    raise AccessDenied(f"{name} 鉴权失败或权限不足") from exc
                if is_unauthenticated_session_error(exc):
                    # RefreshingThetaClient has already replaced the failed client.
                    if refreshed:
                        raise AccessDenied(f"{name} 会话刷新后仍未通过认证") from exc
                    refreshed = True
                message = str(exc).lower()
                if http == 413 or isinstance(exc, MemoryError) or any(
                    text in message for text in (
                        "message larger than max", "response too large", "request too large",
                        "message size exceeds", "received message exceeds",
                    )
                ):
                    raise ResponseTooLarge(f"{name} 响应超限 ({context})") from exc
                # Only intraday history requests have an interval. Split these two
                # record errors before generic retry or INVALID_ARGUMENT handling.
                if "interval" in params and status in ("INTERNAL", "INVALID_ARGUMENT"):
                    details = getattr(exc, "details", None)
                    reason = (details() if callable(details) else None) or str(exc)
                    if any(hint in reason.lower() for hint in ("corrupt fit data", "wrong number of data fields")):
                        raise CorruptHistoryData(reason) from exc
                if status in ("INVALID_ARGUMENT", "UNIMPLEMENTED") or http in (400, 404, 422):
                    raise
                limited = status == "RESOURCE_EXHAUSTED" or http == 429
                if limited:
                    with self._pause_lock:
                        self._pause_until = max(self._pause_until, monotonic() + _retry_after(exc))
                if attempt == 5:
                    failure = RetryExhaustedError(f"{name} 重试耗尽 ({context})")
                    if self.notifier is not None:
                        self.notifier.notify_error(name, context, exc)
                        failure._lark_notified = True
                    raise failure from exc
                LOGGER.warning("%s 失败 %d/5 (%s) %s", name, attempt, context, type(exc).__name__)
            else:
                break
            finally:
                # Publish a rate-limit pause before handing the slot to a waiting task.
                self._slots.release()
            if not limited:
                sleep(2 ** (attempt - 1))
        return _to_polars(response)

    def _equity_close(self, day: date) -> time | None:
        if day in self._calendar:
            return self._calendar[day]
        if day.year < 2012 or day.year > datetime.now(EASTERN).year + 1:
            raise ValueError(f"日期超出 ThetaData 交易日历范围: {day}")
        frame = self._call("calendar_on_date", date=day)
        if frame.height != 1:
            raise ValueError(f"无法确认交易日历: {day}")
        row = frame.row(0, named=True)
        kind = str(row["type"]).lower()
        if kind in ("full_close", "weekend"):
            if kind == "weekend" and day.weekday() < 5:
                raise ValueError(f"交易日历与星期不符: {day}")
            close = None
        elif kind in ("open", "early_close"):
            close = time.fromisoformat(str(row["close"]))
            if (
                day.weekday() >= 5
                or time.fromisoformat(str(row["open"])) != time(9, 30)
                or not time(9, 30) < close <= time(16)
                or (kind == "early_close") != (close < time(16))
            ):
                raise ValueError(f"交易时段异常: {day}")
        else:
            raise ValueError(f"未知交易日历类型: {day} {kind}")
        self._calendar[day] = close
        return close

    def session(self, day: date, ticker: str, *, include_oi: bool = True) -> Session | None:
        close = self._equity_close(day)
        if close is None:
            return None
        # Nasdaq Options Trader Alert 2025-36. Also applies on early close days.
        if ticker in ("SPY", "QQQ") or (ticker == "SMH" and day >= date(2025, 8, 25)):
            close = (datetime.combine(day, close) + timedelta(minutes=15)).time()
        return Session(close=close, report_date=self.report_date(day) if include_oi else None)

    def report_date(self, day: date) -> date:
        report = day + timedelta(days=1)
        while self._equity_close(report) is None:
            report += timedelta(days=1)
        return report

    def contracts(self, symbol: str, day: date, request_type: str) -> pl.DataFrame:
        return self._call(
            HISTORY_METHODS["ACTIVITY"], symbol=symbol, date=day, request_type=request_type
        )

    def expirations(self, symbol: str, day: date) -> list[date]:
        if symbol not in self._expirations:
            frame = self._call("option_list_expirations", symbol=symbol)
            self._expirations[symbol] = sorted(_dates(frame, "expiration"))
        return [exp for exp in self._expirations[symbol] if exp >= day]

    def available_dates(self, symbol: str, expiration: date, request_type: str) -> set[date]:
        key = symbol, expiration, request_type
        if key not in self._available:
            frame = self._call(
                "option_list_dates", symbol=symbol, expiration=expiration,
                request_type=request_type, strike="*", right="both",
            )
            self._available[key] = _dates(frame, "date")
        return self._available[key].copy()

    def dates(self, symbol: str, expiration: date) -> set[date]:
        return self.available_dates(symbol, expiration, "quote") | self.available_dates(
            symbol, expiration, "trade"
        )

    def strikes(self, symbol: str, expiration: date) -> list[float]:
        key = symbol, expiration
        if key not in self._strikes:
            frame = self._call("option_list_strikes", symbol=symbol, expiration=expiration)
            values = set(frame.get_column("strike").cast(pl.Float64)) if frame.height else set()
            if any(v is None or not math.isfinite(v) for v in values):
                raise ValueError(f"无效行权价: {symbol} {expiration}")
            self._strikes[key] = sorted(values)
        return self._strikes[key].copy()

    def quote_at_time(
        self, symbol: str, day: date, expiration: date, cut: time, *, right: str, strike: str,
    ) -> pl.DataFrame:
        as_of = (datetime.combine(day, cut) - timedelta(milliseconds=1)).time()
        return self._call(
            HISTORY_METHODS["EVENT"], symbol=symbol, expiration=expiration,
            start_date=day, end_date=day, time_of_day=as_of, right=right, strike=strike,
        )

    def history(
        self, dataset: str, symbol: str, day: date, expiration: date | str, *,
        right: str = "both", strike: str = "*", start: time = time(9, 30), end: time = time(16),
        interval: str = "1m",
    ) -> pl.DataFrame:
        if dataset == "EVENT":
            raise ValueError("EVENT 必须通过 quote_at_time 指定截点")
        params = dict(symbol=symbol, date=day, expiration=expiration, right=right, strike=strike)
        if dataset == "BAR" and start != time(9, 30):
            raise ValueError("BAR 必须从 09:30 开始请求，以保持 VWAP 口径")
        if dataset != "OI":
            params.update(interval=interval, start_time=start, end_time=end)
        if dataset in ("GREEKS", "IV"):
            params.update(MODEL_PARAMS)
        return self._call(HISTORY_METHODS[dataset], **params)
