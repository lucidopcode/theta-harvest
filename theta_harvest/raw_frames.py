"""Column-preserving ThetaData responses and in-memory EVENT snapshots."""

from __future__ import annotations

from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

import polars as pl

from .raw_storage import COLUMNS, EVENT_CANDIDATE_FIELDS, KEYS


EASTERN = ZoneInfo("America/New_York")
OPEN = time(9, 30)
EVENT_CUTS = tuple(time(hour, 30) for hour in range(10, 16)) + (time(15, 45), time(16))
_UTC_MS = pl.Datetime("ms", "UTC")
_DERIVED = {
    "ticker", "data_date", "request_type", "position_date", "available_at", "availability_type",
}
_INTEGERS = {
    "bid_size", "bid_exchange", "bid_condition", "ask_size", "ask_exchange", "ask_condition",
    "volume", "count", "open_interest",
}
_CONTRACT = KEYS["EVENT"][:-1]


def _dtype(name: str) -> type[pl.DataType] | pl.DataType:
    if name in {
        "ticker", "symbol", "right", "request_type", "availability_type",
        "clock_source", "clock_evidence",
    }:
        return pl.String
    if name in {"data_date", "expiration", "position_date"}:
        return pl.Date
    if name in {"timestamp", "underlying_timestamp", "cut_at_utc"}:
        return _UTC_MS
    if name == "tie_candidates":
        return pl.List(pl.Struct({field: _dtype(field) for field in EVENT_CANDIDATE_FIELDS}))
    if name == "available_at":
        return pl.UInt64
    return pl.Int64 if name in _INTEGERS else pl.Float64


def _empty(dataset: str) -> pl.DataFrame:
    return pl.DataFrame(schema={name: _dtype(name) for name in COLUMNS[dataset]})


_MEASURES = {
    name for columns in COLUMNS.values() for name in columns
    if name != "strike" and _dtype(name) in (pl.Int64, pl.Float64)
}


def quality_counts(frame: pl.DataFrame) -> dict[str, int]:
    """Count cells, including all-null SDK columns, without treating keys or PIT as measures."""
    measures = [name for name in frame.columns if name in _MEASURES]
    if frame.is_empty() or not measures:
        return {"null_values": 0, "nan_values": 0, "zero_values": 0}
    floats = [name for name, kind in frame.schema.items() if name in _MEASURES and kind.is_float()]
    return frame.select(
        null_values=pl.sum_horizontal(pl.col(measures).null_count()),
        nan_values=pl.sum_horizontal(pl.col(floats).is_nan().sum()) if floats else pl.lit(0),
        zero_values=pl.sum_horizontal((pl.col(measures) == 0).sum()),
    ).row(0, named=True)


def _source_column(name: str, dtype: pl.DataType) -> pl.Expr:
    column = pl.col(name)
    target = _dtype(name)
    if dtype == pl.Null:
        return column.cast(target)
    if target == _UTC_MS:
        if not isinstance(dtype, pl.Datetime) or not dtype.time_zone:
            raise ValueError(f"{name} 缺少时区，无法确定原始时间")
        return column.dt.convert_time_zone("UTC").dt.cast_time_unit("ms")
    if name == "expiration" and dtype == pl.String:
        return column.str.to_date("%Y-%m-%d")
    if name == "right" and dtype == pl.String:
        return column.str.to_uppercase().replace({"C": "CALL", "P": "PUT"})
    if dtype == target or (target == pl.Float64 and dtype.is_numeric()) or (
        target == pl.Int64 and dtype.is_integer()
    ):
        return column.cast(target)
    raise ValueError(f"{name} 字段类型异常，收到 {dtype}，预期 {target}")


def _available_at(frame: pl.DataFrame) -> pl.Expr:
    # Only an explicit source availability value qualifies. Never use a market timestamp.
    dtype = frame.schema.get("available_at", pl.Null)
    if dtype == pl.Null:
        return pl.lit(0, dtype=pl.UInt64)
    value = pl.col("available_at")
    if isinstance(dtype, pl.Datetime) and dtype.time_zone:
        value = value.dt.epoch("ms")
    elif not dtype.is_integer():
        raise ValueError(f"available_at 类型异常，收到 {dtype}")
    return value.cast(pl.UInt64).fill_null(0)


def normalize(
    dataset: str,
    frame: pl.DataFrame,
    *,
    ticker: str,
    data_date: date,
    request_type: str = "",
    position_date: date | None = None,
) -> pl.DataFrame:
    """Normalize one complete response. EVENT expects one quote per contract at a cut."""
    table = "QUOTE" if dataset == "EVENT" else dataset
    if frame.is_empty() and not frame.columns:
        return _empty(table)
    source = set(COLUMNS[table]) - _DERIVED
    missing = source.difference(frame.columns)
    unknown = set(frame.columns) - source - {"available_at"}
    if missing or unknown:
        raise ValueError(f"{dataset} 缺少字段 {sorted(missing)}，未知字段 {sorted(unknown)}")
    if not ticker.strip():
        raise ValueError("ticker 不能为空")
    values = {"ticker": ticker, "data_date": data_date}
    if dataset == "ACTIVITY":
        if request_type not in {"quote", "trade"}:
            raise ValueError("ACTIVITY 必须指定 request_type 为 quote 或 trade")
        values["request_type"] = request_type
    if dataset == "OI":
        if position_date is None or position_date >= data_date:
            raise ValueError("OI 的 position_date 必须早于报告日 data_date")
        values["position_date"] = position_date

    try:
        result = frame.select(
            *(_source_column(name, dtype) for name, dtype in frame.schema.items() if name in source),
            *(pl.lit(value).alias(name) for name, value in values.items()),
            _available_at(frame).alias("available_at"),
        ).with_columns(
            pl.when(pl.col("available_at") > 0)
            .then(pl.lit("SOURCE")).otherwise(pl.lit("UNKNOWN")).alias("availability_type")
        ).select(COLUMNS[table])
    except pl.exceptions.PolarsError as exc:
        raise ValueError(f"{dataset} 字段转换失败，{exc}") from exc

    invalid = (
        pl.any_horizontal(pl.col(KEYS[table]).is_null())
        | (pl.col("symbol").str.strip_chars() == "")
        | ~pl.col("strike").is_finite()
        | ~pl.col("right").is_in(["CALL", "PUT"])
    )
    if result.select(invalid.any()).item():
        bad = result.filter(invalid).select(KEYS[table]).row(0, named=True)
        raise ValueError(f"{dataset} 非法业务键 {bad}")
    keys = _CONTRACT if dataset == "EVENT" else KEYS[table]
    if result.select(keys).is_duplicated().any():
        result = result.unique(maintain_order=True)
        duplicates = result.select(keys).is_duplicated()
        if duplicates.any():
            key = result.filter(duplicates).select(keys).row(0, named=True)
            raise ValueError(f"{dataset} 同键异值 {key}")
    return result


def event_snapshot(
    frame: pl.DataFrame, *, ticker: str, data_date: date, cut: time,
    clock_source: str = "UNKNOWN", clock_evidence: str = "",
) -> pl.DataFrame:
    """Use only the point response for this cut, preserving the reported quote time."""
    if clock_source not in {"SIP", "PARTICIPANT", "UNKNOWN"}:
        raise ValueError(f"无效的 clock_source {clock_source!r}")
    if clock_source != "UNKNOWN" and not clock_evidence.strip():
        raise ValueError("已知 clock_source 必须提供 clock_evidence")
    quotes = normalize("EVENT", frame, ticker=ticker, data_date=data_date)
    if quotes.is_empty():
        return _empty("EVENT")
    start = datetime.combine(data_date, OPEN, EASTERN)
    stop = datetime.combine(data_date, cut, EASTERN)
    if quotes["timestamp"].min() < start or quotes["timestamp"].max() >= stop:
        raise ValueError(f"EVENT 单点报价超出请求窗口: {data_date} [{OPEN}, {cut}) ET")
    evidence = clock_evidence.strip() or "ThetaData option_at_time_quote: timestamp clock unspecified"
    return quotes.with_columns(
        pl.lit(stop.astimezone(timezone.utc), dtype=_UTC_MS).alias("cut_at_utc"),
        pl.lit(clock_source).alias("clock_source"),
        pl.lit(evidence).alias("clock_evidence"),
        pl.lit([], dtype=_dtype("tie_candidates")).alias("tie_candidates"),
    ).select(COLUMNS["EVENT"])
