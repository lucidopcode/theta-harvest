from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from io import BytesIO
from threading import Event
from unittest.mock import Mock

from clickhouse_driver import errors
from clickhouse_driver.columns.service import read_column, write_column
from clickhouse_driver.context import Context
import polars as pl
import pytest

from theta_harvest import raw_storage as raw
from theta_harvest.config import ClickHouseConfig


DAY = date(2026, 6, 12)
EXP = date(2026, 6, 19)
STAMP = datetime(2026, 6, 12, 14, 30, 0, 123000, timezone.utc)
CONFIG = ClickHouseConfig("legacy", "localhost", 9000, "user", "password", "old", "old_progress")
HOURLY = {
    "QUOTE": "td_option_quote_1h", "BAR": "td_option_ohlc_1h",
    "GREEKS": "td_option_greeks_1h", "IV": "td_option_iv_1h",
}
PROGRESS = {
    "ticker": "NVDA", "data_date": DAY, "dataset": "ALL", "source_symbol": "NVDA",
    "shard_key": "DAY", "api_method": "DAY", "sdk_version": "1.0.19",
    "request_signature": "signature", "status": "COMPLETE",
}
PROGRESS_VALUES = (
    "NVDA", DAY, "ALL", "NVDA", date(1970, 1, 1), "DAY", "DAY", "1.0.19",
    "signature", "COMPLETE", 0, 0, 0, "",
)


def _frame(dataset: str) -> pl.DataFrame:
    values = {
        "ticker": "NVDA", "data_date": DAY, "symbol": "NVDA1", "expiration": EXP,
        "strike": 170.0, "right": "CALL", "timestamp": STAMP, "request_type": "quote",
        "underlying_timestamp": None, "position_date": date(2026, 6, 11),
        "cut_at_utc": STAMP.replace(hour=15), "clock_source": "UNKNOWN",
        "clock_evidence": "", "available_at": 0, "availability_type": "UNKNOWN",
        "bid": float("nan"), "ask": float("inf"), "iv_error": float("-inf"),
        "tie_candidates": [],
    }
    columns = raw.COLUMNS[dataset]
    data = {name: [values.get(name, 0)] * 2 for name in columns}
    data.update(strike=[170.0, 172.5], available_at=[0, 12345], availability_type=["UNKNOWN", "SOURCE"])
    return pl.DataFrame(data, schema={name: _dtype(name) for name in columns})


def _dtype(name: str) -> pl.DataType:
    if name == "tie_candidates":
        return pl.List(pl.Struct({field: _dtype(field) for field in raw.EVENT_CANDIDATE_FIELDS}))
    kind = raw._TYPES.get(name, "Nullable(Float64)")
    if "DateTime64" in kind:
        return pl.Datetime("ms", "UTC")
    if kind.startswith("Enum8"):
        return pl.String
    return {
        "Date": pl.Date, "Float64": pl.Float64, "UInt64": pl.UInt64,
        "Nullable(Int64)": pl.Int64, "Nullable(Float64)": pl.Float64,
    }.get(kind, pl.String)


@pytest.mark.parametrize("interval", ["1m", "1h"])
@pytest.mark.parametrize("dataset", raw.TABLES)
def test_single_synchronous_insert_of_all_business_fields(dataset: str, interval: str) -> None:
    frame = _frame(dataset)
    client = Mock()
    client.execute.return_value = frame.height
    table = raw.TABLES[dataset]
    storage = raw.RawStorage(CONFIG, client, interval=interval)
    storage.write_batch(dataset, frame.with_columns(pl.lit(STAMP).alias("updated_at")))
    client.execute.assert_called_once()
    insert = client.execute.call_args
    assert raw.TABLES[dataset] == table
    expected = HOURLY.get(dataset, table) if interval == "1h" else table
    assert insert.args[0].startswith(f"INSERT INTO us_market.{expected} (")
    assert insert.kwargs == {"columnar": True, "types_check": False, "settings": {"async_insert": 0}}
    assert "updated_at" not in insert.args[0]
    assert pl.DataFrame(insert.args[1], schema=frame.schema, orient="col").equals(frame)


def _event_with_tie() -> pl.DataFrame:
    frame = _frame("EVENT")
    candidates = [
        (4, 3, None, 0, None, 2, float("nan"), 1, 0, "UNKNOWN"),
        (8, 4, 1.82, 2, 7, 6, 1.84, 3, 2**63 + 1, "SOURCE"),
    ]
    return frame.with_columns(
        pl.Series("tie_candidates", [[], candidates], dtype=frame.schema["tie_candidates"])
    )


@pytest.mark.parametrize("as_dict", [False, True])
@pytest.mark.parametrize("with_tie", [False, True])
def test_event_native_candidate_codec_round_trip(as_dict: bool, with_tie: bool) -> None:
    frame = _event_with_tie() if with_tie else _frame("EVENT")
    index = frame.columns.index("tie_candidates")
    context = Context()
    context.settings = {"allow_experimental_object_type": as_dict}
    context.client_settings = {"use_numpy": False, "namedtuple_as_json": as_dict}
    spec = raw._TYPES["tie_candidates"]
    buf = BytesIO()

    client = Mock()
    client.execute.return_value = frame.height
    raw.RawStorage(CONFIG, client).write_batch("EVENT", frame)
    client.execute.assert_called_once()
    write_column(context, "tie_candidates", spec, client.execute.call_args.args[1][index], buf)
    buf.seek(0)
    result = read_column(context, spec, frame.height, buf)
    if with_tie:
        assert isinstance(result[1][0], dict if as_dict else tuple)
    assert pl.Series("tie_candidates", result, dtype=frame.schema["tie_candidates"]).equals(
        frame["tie_candidates"]
    )


@pytest.mark.parametrize("failure", [
    TimeoutError(), EOFError(), errors.SocketTimeoutError("read timeout"),
    errors.NetworkError("disconnected"),
    errors.ServerException("timeout", code=errors.ErrorCodes.TIMEOUT_EXCEEDED),
    errors.ServerException("rejected"),
])
@pytest.mark.parametrize("target", ["batch", "DAY", "leaf"])
def test_insert_error_propagates_without_readback(target: str, failure: Exception) -> None:
    client = Mock()
    client.execute.side_effect = failure
    storage = raw.RawStorage(CONFIG, client)
    with pytest.raises(type(failure)) as caught:
        if target == "batch":
            storage.write_batch("BAR", _frame("BAR"))
        else:
            storage.save_progress({**PROGRESS, "shard_key": target})
    assert caught.value is failure
    client.execute.assert_called_once()
    assert client.execute.call_args.args[0].startswith("INSERT INTO ")


@pytest.mark.parametrize("result", [None, 0, 1])
def test_missing_or_short_driver_ack_is_not_success(result: int | None) -> None:
    client = Mock()
    client.execute.return_value = result
    with pytest.raises(RuntimeError, match="写入未确认"):
        raw.RawStorage(CONFIG, client).write_batch("BAR", _frame("BAR"))
    client.execute.assert_called_once()


def test_duplicate_key_or_extra_fields_never_reach_clickhouse() -> None:
    frame = _frame("EVENT")
    client = Mock()
    storage = raw.RawStorage(CONFIG, client)
    with pytest.raises(ValueError, match="重复业务键"):
        storage.write_batch("EVENT", frame.with_columns(pl.lit(170.0).alias("strike")))
    with pytest.raises(ValueError, match="写入列不匹配"):
        storage.write_batch("EVENT", frame.with_columns(pl.lit(1).alias("unexpected")))
    client.execute.assert_not_called()


@pytest.mark.parametrize("interval", ["1m", "1h"])
def test_progress_uses_defaults_and_only_reads_on_explicit_request(interval: str) -> None:
    client = Mock()
    client.execute.side_effect = [1, [(*PROGRESS_VALUES, STAMP)]]
    storage = raw.RawStorage(CONFIG, client, interval=interval)
    storage.save_progress({**PROGRESS, "updated_at": STAMP})
    client.execute.assert_called_once()
    result = storage.progress("NVDA", DAY, DAY, days_only=True)
    assert result[0]["request_signature"] == "signature"
    assert result[0]["updated_at"] == STAMP
    insert, read = client.execute.call_args_list
    assert "updated_at" not in insert.args[0]
    assert insert.args[1] == [[value] for value in PROGRESS_VALUES]
    assert " FINAL " in read.args[0] and "dataset IN %(datasets)s" in read.args[0]
    assert set(read.args[1]["datasets"]) == {
        "ALL", *raw.TABLES, "ALL_1H", "QUOTE_1H", "BAR_1H", "GREEKS_1H", "IV_1H",
    }
    assert "source_symbol = %(ticker)s" in read.args[0]
    assert "expiration = toDate('1970-01-01') AND shard_key = 'DAY'" in read.args[0]
    assert "status =" not in read.args[0] and "request_signature =" not in read.args[0]


@pytest.mark.parametrize("dataset", ["ALL", *raw.TABLES])
def test_daily_marker_only_issues_synchronous_insert(dataset: str) -> None:
    client = Mock()
    client.execute.return_value = 1
    raw.RawStorage(CONFIG, client).save_progress({**PROGRESS, "dataset": dataset, "status": "RUNNING"})
    client.execute.assert_called_once()
    insert = client.execute.call_args
    assert insert.args[0].startswith(f"INSERT INTO us_market.{raw._PROGRESS} (")
    assert insert.kwargs["settings"] == {"async_insert": 0}


@pytest.mark.parametrize("dataset", ["ALL", *raw.TABLES])
def test_hourly_progress_only_namespaces_intraday_and_all(dataset: str) -> None:
    assert raw.progress_dataset(dataset, "1m") == dataset
    expected = f"{dataset}_1H" if dataset in HOURLY or dataset == "ALL" else dataset
    assert raw.progress_dataset(dataset, "1h") == expected


def test_progress_proceeds_while_background_insert_is_blocked(monkeypatch) -> None:
    main, writer = Mock(), Mock()
    started, release = Event(), Event()
    main.execute.return_value = 1

    def block_insert(*args, **kwargs):
        started.set()
        assert release.wait(10)
        return 2

    writer.execute.side_effect = block_insert
    monkeypatch.setattr(raw, "Client", Mock(side_effect=[main, writer]))
    storage = raw.RawStorage(CONFIG)
    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = pool.submit(storage.write_batch, "BAR", _frame("BAR"))
        try:
            assert started.wait(5)
            pool.submit(storage.save_progress, PROGRESS).result(timeout=5)
        finally:
            release.set()
        pending.result(timeout=5)
    storage.close()
    assert raw._PROGRESS in main.execute.call_args.args[0]
    assert raw.TABLES["BAR"] in writer.execute.call_args.args[0]
    main.disconnect.assert_called_once_with()
    writer.disconnect.assert_called_once_with()


def test_writer_closed_if_main_disconnect_fails(monkeypatch) -> None:
    main, writer = Mock(), Mock()
    main.disconnect.side_effect = OSError("disconnect")
    monkeypatch.setattr(raw, "Client", Mock(side_effect=[main, writer]))
    with pytest.raises(OSError, match="disconnect"):
        raw.RawStorage(CONFIG).close()
    writer.disconnect.assert_called_once_with()


@pytest.mark.parametrize("days_only", [True, False])
def test_one_query_preserves_progress_names_for_both_intervals(days_only: bool) -> None:
    client = Mock()
    client.execute.return_value = [
        (*PROGRESS_VALUES, STAMP),
        (*PROGRESS_VALUES[:2], "ALL_1H", *PROGRESS_VALUES[3:], STAMP),
        (*PROGRESS_VALUES[:2], "QUOTE_1H", *PROGRESS_VALUES[3:], STAMP),
        (*PROGRESS_VALUES[:2], "QUOTE", *PROGRESS_VALUES[3:9], "FAILED", *PROGRESS_VALUES[10:], STAMP),
    ]
    storage = raw.RawStorage(CONFIG, client, interval="1h")
    rows = storage.progress("NVDA", DAY, DAY, days_only=days_only)
    assert [(r["dataset"], r["status"]) for r in rows] == [
        ("ALL", "COMPLETE"), ("ALL_1H", "COMPLETE"), ("QUOTE_1H", "COMPLETE"), ("QUOTE", "FAILED"),
    ]
    client.execute.assert_called_once()


def test_restore_contracts_filters_activity_and_uses_oi_report_day() -> None:
    client = Mock()
    client.execute.side_effect = [[("NVDA1", EXP, 170.0, "PUT")], []]
    storage = raw.RawStorage(CONFIG, client)
    activity = storage.contracts("NVDA", DAY, "ACTIVITY", "trade")
    report_day = date(2026, 6, 15)
    oi = storage.contracts("NVDA", report_day, "OI")
    assert activity.rows() == [("NVDA1", EXP, 170.0, "PUT")]
    assert oi.is_empty() and oi.schema == activity.schema
    first, second = client.execute.call_args_list
    assert " FINAL " in first.args[0] and " FINAL " in second.args[0]
    assert first.args[1]["request_type"] == "trade"
    assert "request_type" not in second.args[0] and second.args[1]["day"] == report_day


def _metadata() -> tuple[list, list]:
    tables, columns = [], []
    for dataset, table in {**raw.TABLES, "PROGRESS": raw._PROGRESS}.items():
        keys = raw.KEYS.get(dataset, raw._PROGRESS_KEY)
        tables.append([
            table, "ReplacingMergeTree(`updated_at`) PARTITION BY toYYYYMM(data_date)",
            "toYYYYMM(data_date)", ", ".join(keys[:3]), ", ".join(keys),
        ])
        defaults = {
            "updated_at": "now64(6, 'UTC')", "available_at": "0",
            "availability_type": "'UNKNOWN'", "clock_source": "'UNKNOWN'", "clock_evidence": "''",
        }
        if dataset == "PROGRESS":
            defaults.update(
                expiration="toDate('1970-01-01')", row_count="0", retry_count="0",
                elapsed_ms="0", last_error="''",
            )
        for col in (*raw.COLUMNS.get(dataset, raw._PROGRESS_COLUMNS), "updated_at"):
            columns.append([
                table, col, raw._TYPES.get(col, "Nullable(Float64)"),
                "DEFAULT" if col in defaults else "", defaults.get(col, ""),
            ])
    return tables, columns


def test_preinstalled_tables_are_only_read_and_legacy_database_is_ignored(monkeypatch) -> None:
    client = Mock()
    factory = Mock(return_value=client)
    monkeypatch.setattr(raw, "Client", factory)
    client.execute.side_effect = _metadata()
    storage = raw.RawStorage(CONFIG)
    storage.validate()
    storage.close()
    assert factory.call_args.kwargs["database"] == "us_market"
    assert len(client.execute.call_args_list) == 2
    for call in client.execute.call_args_list:
        assert call.args[0].startswith("SELECT ") and "database = 'us_market'" in call.args[0]
        assert len(call.args[1]["tables"]) == 8
    client.disconnect.assert_called_once_with()


def test_subset_validation_needs_only_requested_tables_and_progress() -> None:
    tables, columns = _metadata()
    selected = frozenset({"BAR", "QUOTE"})
    required = {raw.TABLES["BAR"], raw.TABLES["QUOTE"], raw._PROGRESS}
    client = Mock()
    client.execute.side_effect = [
        [row for row in tables if row[0] in required],
        [row for row in columns if row[0] in required],
    ]
    raw.RawStorage(CONFIG, client).validate(selected)
    for call in client.execute.call_args_list:
        assert set(call.args[1]["tables"]) == required


def test_hourly_validation_uses_hourly_tables_and_shared_daily_and_event_tables() -> None:
    tables, columns = _metadata()
    renamed = {raw.TABLES[dataset]: name for dataset, name in HOURLY.items()}
    for row in tables + columns:
        row[0] = renamed.get(row[0], row[0])
    client = Mock()
    client.execute.side_effect = [tables, columns]
    raw.RawStorage(CONFIG, client, interval="1h").validate()
    for call in client.execute.call_args_list:
        assert set(call.args[1]["tables"]) == {row[0] for row in tables}


@pytest.mark.parametrize("missing", [False, True])
def test_event_requires_named_candidate_array_with_pit(missing: bool) -> None:
    tables, columns = _metadata()
    candidates = next(field for field in columns if field[1] == "tie_candidates")
    assert candidates[0] == raw.TABLES["EVENT"]
    assert candidates[3:] == ["", ""]
    if missing:
        columns.remove(candidates)
    else:
        candidates[2] = candidates[2].replace("available_at UInt64", "available_at Int64")
    client = Mock()
    client.execute.side_effect = [tables, columns]
    with pytest.raises(RuntimeError, match="tie_candidates"):
        raw.RawStorage(CONFIG, client).validate(frozenset({"EVENT"}))


@pytest.mark.parametrize("missing", [raw.TABLES["IV"], raw._PROGRESS])
def test_subset_validation_still_blocks_missing_required_table(missing: str) -> None:
    tables, columns = _metadata()
    client = Mock()
    client.execute.side_effect = [[row for row in tables if row[0] != missing], columns]
    with pytest.raises(RuntimeError, match=missing):
        raw.RawStorage(CONFIG, client).validate(frozenset({"IV"}))


@pytest.mark.parametrize("bad_index", range(1, 5))
def test_wrong_version_partition_primary_or_sort_key_blocks_collection(bad_index: int) -> None:
    tables, columns = _metadata()
    tables[0][bad_index] = "ReplacingMergeTree()"
    client = Mock()
    client.execute.side_effect = [tables, columns]
    with pytest.raises(RuntimeError, match="引擎或键"):
        raw.RawStorage(CONFIG, client).validate()


@pytest.mark.parametrize("col,index,value", [
    ("available_at", 2, "Int64"), ("availability_type", 4, "'SOURCE'"),
    ("updated_at", 4, "now64(3, 'UTC')"), ("updated_at", 3, "MATERIALIZED"),
    ("last_error", 4, "' '"),
])
def test_wrong_column_type_or_default_blocks_collection(col: str, index: int, value: str) -> None:
    tables, columns = _metadata()
    next(field for field in columns if field[1] == col)[index] = value
    client = Mock()
    client.execute.side_effect = [tables, columns]
    with pytest.raises(RuntimeError, match=col):
        raw.RawStorage(CONFIG, client).validate()
