"""ClickHouse access for the pre-provisioned us_market option tables."""

from __future__ import annotations

from datetime import date
from operator import itemgetter
import re
from threading import Lock
from typing import Any

from clickhouse_driver import Client
import polars as pl

from .config import ClickHouseConfig


INTRADAY = ("QUOTE", "BAR", "GREEKS", "IV")
TABLES = {
    "ACTIVITY": "td_option_activity_1d",
    "QUOTE": "td_option_quote_1m",
    "BAR": "td_option_ohlc_1m",
    "GREEKS": "td_option_greeks_1m",
    "IV": "td_option_iv_1m",
    "OI": "td_option_oi_1d",
    "EVENT": "td_option_quote_event",
}
_PROGRESS = "td_option_sync_progress"
_CONTRACT = ("ticker", "data_date", "symbol", "expiration", "strike", "right")
_QUOTE = (
    "bid_size", "bid_exchange", "bid", "bid_condition",
    "ask_size", "ask_exchange", "ask", "ask_condition",
)
_PIT = ("available_at", "availability_type")
EVENT_CANDIDATE_FIELDS = (*_QUOTE, *_PIT)
_FIELDS = {
    "ACTIVITY": ("request_type",),
    "QUOTE": ("timestamp", *_QUOTE),
    "BAR": ("timestamp", "open", "high", "low", "close", "volume", "count", "vwap"),
    "GREEKS": (
        "timestamp", "bid", "ask", "delta", "theta", "vega", "rho", "epsilon",
        "lambda", "gamma", "vanna", "charm", "vomma", "veta", "vera", "speed",
        "zomma", "color", "ultima", "d1", "d2", "dual_delta", "dual_gamma",
        "implied_vol", "iv_error", "underlying_timestamp", "underlying_price",
    ),
    "IV": (
        "timestamp", "bid", "bid_implied_vol", "midpoint", "implied_vol", "ask",
        "ask_implied_vol", "iv_error", "underlying_timestamp", "underlying_price",
    ),
    "OI": ("position_date", "timestamp", "open_interest"),
    "EVENT": ("cut_at_utc", "timestamp", *_QUOTE, "clock_source", "clock_evidence"),
}
COLUMNS = {name: (*_CONTRACT, *fields, *_PIT) for name, fields in _FIELDS.items()}
COLUMNS["EVENT"] += ("tie_candidates",)
_KEY = ("ticker", "data_date", "expiration", "right", "strike", "symbol")
KEYS = {
    name: (*_KEY, {"ACTIVITY": "request_type", "EVENT": "cut_at_utc"}.get(name, "timestamp"))
    for name in TABLES
}
_PROGRESS_KEY = ("ticker", "data_date", "dataset", "source_symbol", "expiration", "shard_key")
_PROGRESS_COLUMNS = (
    *_PROGRESS_KEY, "api_method", "sdk_version", "request_signature", "status",
    "row_count", "retry_count", "elapsed_ms", "last_error",
)
_PROGRESS_DEFAULTS = {
    "expiration": date(1970, 1, 1), "row_count": 0, "retry_count": 0, "elapsed_ms": 0,
    "last_error": "",
}
_TYPES = {
    **dict.fromkeys(
        ("ticker", "symbol", "right", "clock_source", "dataset", "source_symbol",
         "api_method", "sdk_version", "status"), "LowCardinality(String)"
    ),
    **dict.fromkeys(("shard_key", "request_signature", "last_error", "clock_evidence"), "String"),
    **dict.fromkeys(("data_date", "expiration", "position_date"), "Date"),
    **dict.fromkeys(("timestamp", "cut_at_utc"), "DateTime64(3, 'UTC')"),
    **dict.fromkeys(("row_count", "elapsed_ms", "available_at"), "UInt64"),
    **dict.fromkeys(
        ("bid_size", "bid_exchange", "bid_condition", "ask_size", "ask_exchange",
         "ask_condition", "volume", "count", "open_interest"), "Nullable(Int64)"
    ),
    "strike": "Float64",
    "underlying_timestamp": "Nullable(DateTime64(3, 'UTC'))",
    "request_type": "Enum8('quote' = 1, 'trade' = 2)",
    "availability_type": "Enum8('UNKNOWN' = 0, 'SOURCE' = 1)",
    "retry_count": "UInt16",
    "updated_at": "DateTime64(6, 'UTC')",
}
_TYPES["tie_candidates"] = "Array(Tuple(" + ", ".join(
    f"{name} {_TYPES.get(name, 'Nullable(Float64)')}" for name in EVENT_CANDIDATE_FIELDS
) + "))"
_DEFAULTS = {
    "updated_at": "now64(6, 'UTC')",
    "available_at": "0",
    "availability_type": "'UNKNOWN'",
    "clock_source": "'UNKNOWN'",
    "clock_evidence": "''",
}


def progress_dataset(dataset: str, interval: str) -> str:
    if interval == "1h" and (dataset in INTRADAY or dataset == "ALL"):
        return f"{dataset}_1H"
    return dataset


def _names(columns: tuple[str, ...]) -> str:
    return ", ".join(f"`{name}`" for name in columns)


def _normalize(expression: str) -> str:
    # Formatting can change in system tables, but whitespace inside literals is data.
    return "".join(re.findall(r"'[^']*'|[^\s`']+", expression))


class RawStorage:
    def __init__(
        self, config: ClickHouseConfig, client: Any = None, *, interval: str = "1m"
    ) -> None:
        if interval not in ("1m", "1h"):
            raise ValueError(f"不支持的行情粒度: {interval}")
        self.interval = interval
        self._tables = TABLES.copy()
        if interval == "1h":
            for name in INTRADAY:
                self._tables[name] = TABLES[name].removesuffix("_1m") + "_1h"
        if client is None:
            options = dict(
                host=config.host, port=config.port, user=config.user, password=config.password,
                database="us_market", compression=True, connect_timeout=10, send_receive_timeout=900,
            )
            self.client = Client(**options)
            self._writer = Client(**options)
        else:
            self.client = self._writer = client
        # Native connections can only run one query at a time. Keep progress independent of batches.
        self._lock = Lock()
        self._writer_lock = self._lock if self._writer is self.client else Lock()

    def close(self) -> None:
        try:
            with self._lock:
                self.client.disconnect()
        finally:
            if self._writer is not self.client:
                with self._writer_lock:
                    self._writer.disconnect()

    def validate(self, datasets: frozenset[str] | None = None) -> None:
        """Check the installed schema without creating or changing anything."""
        selected = TABLES if datasets is None else datasets
        tables = {name: self._tables[name] for name in selected}
        tables["PROGRESS"] = _PROGRESS
        params = {"tables": tuple(tables.values())}
        with self._lock:
            metadata = self.client.execute(
                "SELECT name, engine_full, partition_key, primary_key, sorting_key "
                "FROM system.tables WHERE database = 'us_market' AND name IN %(tables)s",
                params,
            )
            columns = self.client.execute(
                "SELECT table, name, type, default_kind, default_expression "
                "FROM system.columns WHERE database = 'us_market' AND table IN %(tables)s",
                params,
            )
        engines = {name: (engine, partition, primary, order)
                   for name, engine, partition, primary, order in metadata}
        for dataset, table in tables.items():
            if table not in engines:
                raise RuntimeError(f"未找到 ClickHouse 表 us_market.{table}")
            engine, partition, primary, order = engines[table]
            keys = KEYS.get(dataset, _PROGRESS_KEY)
            if (
                not _normalize(engine).startswith("ReplacingMergeTree(updated_at)")
                or _normalize(partition) != "toYYYYMM(data_date)"
                or _normalize(primary) != ",".join(keys[:3])
                or _normalize(order) != ",".join(keys)
            ):
                raise RuntimeError(f"ClickHouse 表引擎或键不兼容: us_market.{table} {engines[table]}")
            defaults = _DEFAULTS
            if table == _PROGRESS:
                defaults = {
                    "updated_at": _DEFAULTS["updated_at"],
                    "expiration": "toDate('1970-01-01')", "row_count": "0", "retry_count": "0",
                    "elapsed_ms": "0", "last_error": "''",
                }
            actual = {
                name: (_normalize(kind), mode, _normalize(expr))
                for target, name, kind, mode, expr in columns if target == table
            }
            expected = {
                name: (
                    _normalize(_TYPES.get(name, "Nullable(Float64)")),
                    "DEFAULT" if name in defaults else "",
                    _normalize(defaults.get(name, "")),
                )
                for name in (*COLUMNS.get(dataset, _PROGRESS_COLUMNS), "updated_at")
            }
            if actual != expected:
                diff = {
                    name: (expected.get(name), actual.get(name))
                    for name in expected.keys() | actual.keys()
                    if expected.get(name) != actual.get(name)
                }
                raise RuntimeError(f"ClickHouse 列或默认值不兼容: us_market.{table} (预期, 实际)={diff}")

    def progress(
        self, ticker: str, start: date, end: date, *, days_only: bool = False
    ) -> list[dict]:
        columns = (*_PROGRESS_COLUMNS, "updated_at")
        query = (
            f"SELECT {_names(columns)} FROM us_market.{_PROGRESS} FINAL "
            "WHERE ticker = %(ticker)s AND data_date BETWEEN %(start)s AND %(end)s"
        )
        params = {"ticker": ticker, "start": start, "end": end}
        if days_only:
            query += (
                " AND dataset IN %(datasets)s AND source_symbol = %(ticker)s "
                "AND expiration = toDate('1970-01-01') AND shard_key = 'DAY'"
            )
            params["datasets"] = (
                "ALL", *TABLES, *(progress_dataset(name, "1h") for name in ("ALL", *INTRADAY)),
            )
        with self._lock:
            rows = self.client.execute(query, params)
        return [dict(zip(columns, row, strict=True)) for row in rows]

    def contracts(
        self, ticker: str, day: date, dataset: str, request_type: str = ""
    ) -> pl.DataFrame:
        if dataset not in ("ACTIVITY", "OI"):
            raise ValueError(f"无法从 {dataset} 恢复合约清单")
        query = (
            f"SELECT DISTINCT symbol, expiration, strike, `right` FROM us_market.{TABLES[dataset]} "
            "FINAL WHERE ticker = %(ticker)s AND data_date = %(day)s"
        )
        params = {"ticker": ticker, "day": day}
        if dataset == "ACTIVITY":
            if request_type not in ("quote", "trade"):
                raise ValueError("ACTIVITY 需要指定 quote 或 trade")
            query += " AND request_type = %(request_type)s"
            params["request_type"] = request_type
        with self._lock:
            rows = self.client.execute(query, params)
        return pl.DataFrame(
            rows, orient="row",
            schema={"symbol": pl.String, "expiration": pl.Date, "strike": pl.Float64, "right": pl.String},
        )

    @staticmethod
    def _insert(client: Client, table: str, names: tuple[str, ...], columns: list[list]) -> None:
        if table == TABLES["EVENT"]:
            # Polars exports structs as dicts. The native Tuple codec expects positional values.
            candidate = itemgetter(*EVENT_CANDIDATE_FIELDS)
            index = names.index("tie_candidates")
            columns[index] = [[candidate(item) for item in group] for group in columns[index]]
        inserted = client.execute(
            f"INSERT INTO us_market.{table} ({_names(names)}) VALUES",
            columns, columnar=True, types_check=False, settings={"async_insert": 0},
        )
        if inserted != len(columns[0]):
            raise RuntimeError(f"ClickHouse 写入未确认: {table} 预期 {len(columns[0])} 行，返回 {inserted}")

    def save_progress(self, row: dict) -> None:
        record = {**_PROGRESS_DEFAULTS, **row}
        values = tuple(record[name] for name in _PROGRESS_COLUMNS)
        with self._lock:
            self._insert(self.client, _PROGRESS, _PROGRESS_COLUMNS, [[value] for value in values])

    def write_batch(self, dataset: str, frame: pl.DataFrame) -> None:
        if frame.is_empty():
            return
        names = COLUMNS[dataset]
        keys = KEYS[dataset]
        if set(frame.columns) - {"updated_at"} != set(names):
            raise ValueError(f"{dataset} 写入列不匹配: {set(frame.columns) ^ set(names)}")
        batch = frame.select(names)
        if batch.select(keys).is_duplicated().any():
            raise ValueError(f"{dataset} 批次存在重复业务键")
        with self._writer_lock:
            self._insert(
                self._writer, self._tables[dataset], names, [batch[name].to_list() for name in names]
            )
