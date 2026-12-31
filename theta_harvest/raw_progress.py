"""Local request identity and the two levels of td_option_sync_progress."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, time
from hashlib import sha256
from importlib.metadata import version
import json

from .raw_frames import EVENT_CUTS, OPEN
from .raw_sdk import HISTORY_METHODS, MODEL_PARAMS, RawSDK
from .raw_storage import COLUMNS, INTRADAY, progress_dataset

SDK_VERSION = version("thetadata")
PLACEHOLDER = date(1970, 1, 1)
DATASETS = ("ACTIVITY", *INTRADAY, "OI", "EVENT")
# Bump the relevant version for a semantic change that doesn't change field names.
MAPPING = "raw-v1"
CALENDAR = "option-hours-v1"
OI_RULE = "next-session-v2"


@dataclass(frozen=True)
class RawSettings:
    symbol_history: tuple[dict, ...] = ()

    @classmethod
    def parse(cls, section: dict) -> RawSettings:
        history = tuple(section.get("symbol_history", ()))
        for item in history:
            if (not isinstance(item, dict) or not item.get("ticker") or not item.get("symbol")
                    or type(item.get("start")) is not date or type(item.get("end")) is not date
                    or item["start"] > item["end"]):
                raise ValueError("symbol_history 需要 ticker、symbol 和 TOML 日期 start、end")
        return cls(history)

    def symbol(self, ticker: str, day: date) -> str:
        matches = {item["symbol"].strip().upper() for item in self.symbol_history
                   if item["ticker"].strip().upper() == ticker and item["start"] <= day <= item["end"]}
        if len(matches) > 1 or "" in matches:
            raise ValueError(f"{ticker} {day} 的历史标的映射不明确")
        return next(iter(matches), ticker)


@dataclass(frozen=True)
class Shard:
    dataset: str
    symbol: str
    expiration: date = PLACEHOLDER
    right: str = "both"
    strike: str = "*"

    @property
    def key(self) -> str:
        if self.dataset == "ALL" or self.right == "DAY":
            return "DAY"
        prefix = "session/" if self.dataset == "EVENT" else ""
        return prefix + self.right + ("" if self.strike == "*" else "/" + self.strike)


def identity(row: dict) -> tuple:
    return tuple(row[k] for k in (
        "ticker", "data_date", "dataset", "source_symbol", "expiration", "shard_key"
    ))


def _signature(*values: object) -> str:
    return sha256(json.dumps(values, sort_keys=True, default=str, separators=(",", ":")).encode()).hexdigest()


def progress_row(ticker: str, day: date, shard: Shard, options: RawSettings, *,
                 interval: str = "1m",
                 close: time | None = None, report: date | None = None,
                 expected: set[tuple[float, str]] | None = None) -> dict:
    kind = shard.dataset
    daily = shard.key == "DAY"
    when = report if kind == "OI" and not daily else day
    if when is None:
        raise ValueError("OI 需要报告日")
    row = dict(
        ticker=ticker, data_date=when, dataset=progress_dataset(kind, interval), source_symbol=shard.symbol,
        expiration=shard.expiration, shard_key=shard.key,
        api_method="DAY" if daily else HISTORY_METHODS[kind], sdk_version=SDK_VERSION,
    )
    rules = [MAPPING, CALENDAR, OPEN, close]
    if daily and kind != "ALL":
        rules.extend((HISTORY_METHODS[kind], options.symbol(ticker, day)))
    if expected is not None:
        # A recovered activity list can add contracts to an already seen expiry.
        rules.append(sorted(expected))
    if kind in INTRADAY or kind == "ALL":
        rules.append(interval)
    if kind in ("GREEKS", "IV", "ALL"):
        rules.append(MODEL_PARAMS)
    if kind in ("EVENT", "ALL"):
        rules.extend(("point-cut-minus-1ms", EVENT_CUTS, *RawSDK.QUOTE_CLOCK))
    if kind in ("OI", "ALL"):
        # The next trading day's root may differ from the position-day root.
        rules.extend((OI_RULE, options.symbol(ticker, day),
                      sorted((item["start"], item["end"], item["symbol"])
                             for item in options.symbol_history if item["ticker"].strip().upper() == ticker)))
    if kind == "ALL":
        rules.extend((HISTORY_METHODS, COLUMNS, options.symbol(ticker, day)))
    else:
        rules.append(COLUMNS[kind])
    row["request_signature"] = _signature(row, day, rules)
    return row


def matches(previous: dict | None, row: dict) -> bool:
    return (previous is not None and identity(previous) == identity(row)
            and previous["request_signature"] == row["request_signature"])
