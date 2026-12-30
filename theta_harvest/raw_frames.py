"""Column-preserving ThetaData responses and in-memory EVENT snapshots."""

from __future__ import annotations

from datetime import date, datetime, time, timezone
import logging
from zoneinfo import ZoneInfo

import polars as pl

from .raw_storage import COLUMNS, EVENT_CANDIDATE_FIELDS, KEYS


LOGGER = logging.getLogger(__name__)
EASTERN = ZoneInfo("America/New_York")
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
    if "tie_candidates" in frame.columns and frame["tie_candidates"].list.len().sum():
        # Count the actual source values, not the unresolved row's empty quote fields.
        tied = pl.col("tie_candidates").list.len() > 0
        frame = pl.concat([
            frame.filter(~tied).select(EVENT_CANDIDATE_FIELDS),
            pl.concat(frame.filter(tied)["tie_candidates"]).struct.unnest(),
        ])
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
    """Normalize one complete response. EVENT retains all tick candidates until a cut."""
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
    if dataset == "EVENT":
        return result
    if result.select(KEYS[table]).is_duplicated().any():
        result = result.unique(maintain_order=True)
        duplicates = result.select(KEYS[table]).is_duplicated()
        if duplicates.any():
            key = result.filter(duplicates).select(KEYS[table]).row(0, named=True)
            raise ValueError(f"{dataset} 同键异值 {key}")
    return result


class EventAccumulator:
    """Retain only the most recent distinct candidates per contract and unconsumed cut."""

    def __init__(
        self, ticker: str, data_date: date, *, clock_source: str = "UNKNOWN", clock_evidence: str = ""
    ) -> None:
        if clock_source not in {"SIP", "PARTICIPANT", "UNKNOWN"}:
            raise ValueError(f"无效的 clock_source {clock_source!r}")
        if clock_source != "UNKNOWN" and not clock_evidence.strip():
            raise ValueError("已知 clock_source 必须提供 clock_evidence")
        self.ticker = ticker
        self.data_date = data_date
        self.clock_source = clock_source
        self.clock_evidence = clock_evidence.strip() or (
            "ThetaData option_history_quote(interval=tick): OPRA NBBO, timestamp clock unspecified"
        )
        self.issues: list[str] = []
        self._cuts = pl.Series(
            [datetime.combine(data_date, at, EASTERN).astimezone(timezone.utc) for at in EVENT_CUTS],
            dtype=_UTC_MS,
        )
        self._latest = _empty("QUOTE")

    def feed(self, frame: pl.DataFrame) -> None:
        ticks = normalize("EVENT", frame, ticker=self.ticker, data_date=self.data_date)
        if ticks.is_empty():
            return
        local_day = pl.col("timestamp").dt.convert_time_zone(EASTERN.key).dt.date()
        if ticks.select((local_day != self.data_date).any()).item():
            raise ValueError(f"EVENT 存在非 {self.data_date} 美东交易日的 tick")
        # side=right defers a tick exactly at a cut until the next one.
        bucket = pl.lit(self._cuts).search_sorted(pl.col("timestamp"), side="right")
        combined = pl.concat([self._latest, ticks])
        self._latest = combined.filter(
            pl.col("timestamp") == pl.col("timestamp").max().over(*_CONTRACT, bucket)
        ).unique()

    def contracts_since(self, start: datetime) -> set[tuple[float, str]]:
        recent = self._latest.filter(pl.col("timestamp") >= start.astimezone(timezone.utc))
        return set(recent.select("strike", "right").iter_rows())

    def cut(self, cut_utc: datetime) -> pl.DataFrame:
        if cut_utc.tzinfo is None or cut_utc.astimezone(EASTERN).date() != self.data_date:
            raise ValueError("EVENT 截点必须有时区且属于当前美东交易日")
        cut_utc = cut_utc.astimezone(timezone.utc)
        before = pl.col("timestamp") < cut_utc
        prior = self._latest.filter(before)
        if prior.is_empty():
            LOGGER.info("NO_PRIOR_QUOTE ticker=%s cut=%s", self.ticker, cut_utc)
            return _empty("EVENT")
        last = prior.filter(pl.col("timestamp") == pl.col("timestamp").max().over(_CONTRACT))
        self._latest = pl.concat([last, self._latest.filter(~before)])
        tied = last.select(_CONTRACT).is_duplicated()
        resolved = last.filter(~tied).with_columns(
            pl.lit([], dtype=_dtype("tie_candidates")).alias("tie_candidates")
        )
        if tied.any():
            # Keep a whole tie under one replacement key. Array order is not market order.
            conflict = last.filter(tied).sort(EVENT_CANDIDATE_FIELDS)
            groups = conflict.group_by(*_CONTRACT, "timestamp").agg(
                pl.struct(EVENT_CANDIDATE_FIELDS).alias("tie_candidates")
            ).with_columns(
                pl.lit(0, dtype=pl.UInt64).alias("available_at"),
                pl.lit("UNKNOWN").alias("availability_type"),
            )
            self.issues.append(
                f"TIE_UNRESOLVED cut={cut_utc.astimezone(EASTERN):%H:%M} "
                f"contracts={groups.height} candidates={conflict.height}"
            )
            # No individual quote is authoritative when the last millisecond is tied.
            resolved = pl.concat([resolved, groups], how="diagonal")
        return resolved.with_columns(
            pl.lit(cut_utc, dtype=_UTC_MS).alias("cut_at_utc"),
            pl.lit(self.clock_source).alias("clock_source"),
            pl.lit(self.clock_evidence).alias("clock_evidence"),
        ).select(COLUMNS["EVENT"])
