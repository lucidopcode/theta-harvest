from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import polars as pl
import pytest

from theta_harvest import raw_writer
from theta_harvest.raw_writer import BatchWriter


def _rows(count, start=0, day=date(2026, 6, 12)):
    return pl.DataFrame({"data_date": [day] * count, "seq": range(start, start + count)})


ROW_BYTES = _rows(1).estimated_size()


@pytest.fixture
def storage():
    return Mock(spec=["write_batch"])


@pytest.fixture
def delays(monkeypatch):
    waits = []
    start = raw_writer.time.monotonic()
    monkeypatch.setattr(raw_writer, "time", SimpleNamespace(
        monotonic=lambda: start + sum(waits), sleep=waits.append,
    ))
    return waits


def test_defaults_empty_response_and_oversized_row(storage):
    with BatchWriter(storage) as writer:
        assert (writer.budget, writer.batch_bytes) == (1024**3, 128 * 1024**2)
        assert (writer.batch_rows, writer.interval) == (250_000, 5)
        assert writer.submit("IV", pl.DataFrame()) == []
        assert writer.peak_bytes == 0
    with BatchWriter(storage, budget=ROW_BYTES - 1) as writer:
        with pytest.raises(ValueError, match="单行"):
            writer.submit("BAR", _rows(1))
        assert writer.peak_bytes == 0
    storage.write_batch.assert_not_called()


def test_shards_share_receipt_only_within_one_table_and_month(storage):
    with BatchWriter(storage, interval=60) as writer:
        first, = writer.submit("QUOTE", _rows(2))
        second, = writer.submit("QUOTE", _rows(1, 2, day=date(2026, 6, 15)))
        other, = writer.submit("IV", _rows(1, 3))
        july, = writer.submit("QUOTE", _rows(1, 4, day=date(2026, 7, 1)))
        assert first is second
        assert len({first, other, july}) == 3
        assert not first.done()
        writer.flush()
        assert [r.result(timeout=3) for r in (first, other, july)] == [0, 0, 0]
    assert [(c.args[0], c.args[1]["seq"].to_list()) for c in storage.write_batch.call_args_list] == [
        ("QUOTE", [0, 1, 2]), ("IV", [3]), ("QUOTE", [4]),
    ]
    assert writer.batch_counts == {"QUOTE": 2, "IV": 1}
    assert writer.capacity_wait_seconds == 0


@pytest.mark.parametrize(("row_limit", "byte_limit_rows", "budget_rows", "expected"), [
    (3, 30, 30, [3, 3, 3, 1]),  # Row threshold.
    (100, 4, 8, [4, 4, 2]),    # Byte threshold.
    (100, 8, 3, [3, 3, 3, 1]), # Budget smaller than a normal batch.
])
def test_large_frame_splits_without_loss_and_exit_drains_tail(
    storage, row_limit, byte_limit_rows, budget_rows, expected,
):
    with BatchWriter(
        storage, budget=budget_rows * ROW_BYTES, batch_bytes=byte_limit_rows * ROW_BYTES,
        batch_rows=row_limit, interval=60,
    ) as writer:
        receipts = writer.submit("BAR", _rows(10))
    assert [r.result(timeout=3) for r in receipts] == [0] * len(expected)
    writes = [c.args[1] for c in storage.write_batch.call_args_list]
    assert [f.height for f in writes] == expected
    assert pl.concat(writes)["seq"].to_list() == list(range(10))
    assert all(f.estimated_size() <= writer.batch_bytes for f in writes)
    assert writer.peak_bytes <= writer.budget and writer._used == 0


def test_pressure_seals_partial_batch_before_accepting_another_table(storage):
    with BatchWriter(storage, budget=3 * ROW_BYTES, interval=60) as writer:
        partial, = writer.submit("IV", _rows(2))
        next_batch, = writer.submit("OI", _rows(2))
        assert partial.result(timeout=3) == 0
        assert not next_batch.done()
    assert next_batch.result(timeout=3) == 0
    assert writer.peak_bytes == 2 * ROW_BYTES


def test_capacity_wait_includes_before_fetch_and_during_submit(storage, delays):
    storage.write_batch.side_effect = lambda *_: raw_writer.time.sleep(1)
    with BatchWriter(storage, budget=ROW_BYTES) as writer:
        # Keep the writer from draining a full buffer until each caller waits.
        with writer._lock:
            writer.submit("IV", _rows(1))
            writer.wait_for_capacity()
            writer.submit("BAR", _rows(2))
    assert writer.capacity_wait_seconds == pytest.approx(2)
    assert writer.write_seconds == pytest.approx({"IV": 1, "BAR": 2})


def test_unfilled_batch_is_written_on_timer_without_explicit_flush(storage):
    with BatchWriter(storage, interval=0.02) as writer:
        receipt, = writer.submit("ACTIVITY", _rows(1))
        assert receipt.result(timeout=3) == 0
        storage.write_batch.assert_called_once()


def test_slow_write_does_not_let_new_rows_join_expired_batch(storage, monkeypatch):
    entered, release = Event(), Event()
    clock = raw_writer.time.monotonic
    offset = 0
    monkeypatch.setattr(raw_writer, "time", SimpleNamespace(monotonic=lambda: clock() + offset))

    def verify(dataset, frame):
        if dataset == "IV":
            entered.set()
            assert release.wait(5)

    storage.write_batch.side_effect = verify
    with BatchWriter(storage, batch_rows=4) as writer:
        old, = writer.submit("QUOTE", _rows(1))
        writer.submit("IV", _rows(4))
        try:
            assert entered.wait(3)
            offset = 6
            writer.submit("BAR", _rows(4))
            new, = writer.submit("QUOTE", _rows(1, 1))
            assert old is not new
            writer.flush()
        finally:
            release.set()
    assert [(c.args[0], c.args[1].height) for c in storage.write_batch.call_args_list] == [
        ("IV", 4), ("QUOTE", 1), ("BAR", 4), ("QUOTE", 1),
    ]


def test_inflight_batch_keeps_budget_until_insert_acknowledged(storage):
    entered, release = Event(), Event()

    def verify(dataset, frame):
        entered.set()
        assert release.wait(5)

    storage.write_batch.side_effect = verify
    with BatchWriter(storage, budget=2 * ROW_BYTES) as writer, ThreadPoolExecutor(2) as pool:
        first, = writer.submit("QUOTE", _rows(2))
        try:
            assert entered.wait(3)
            waiting = pool.submit(writer.wait_for_capacity)
            blocked = pool.submit(writer.submit, "BAR", _rows(1))
            with pytest.raises(TimeoutError):
                blocked.result(timeout=0.05)
            assert not waiting.done() and not first.done()
            assert writer._used == writer.budget
        finally:
            release.set()
        assert first.result(timeout=3) == 0
        waiting.result(timeout=3)
        second, = blocked.result(timeout=3)
    assert second.result(timeout=3) == 0
    assert writer.peak_bytes == writer.budget and writer._used == 0


def test_middle_batch_retries_same_frame_without_replaying_neighbors(storage, delays):
    storage.write_batch.side_effect = [None, TimeoutError(), OSError(), None, None]
    with BatchWriter(storage, batch_rows=2) as writer:
        receipts = writer.submit("EVENT", _rows(6))
    assert [r.result(timeout=3) for r in receipts] == [0, 2, 0]
    writes = [c.args[1] for c in storage.write_batch.call_args_list]
    assert writes[1] is writes[2] is writes[3]
    assert [f["seq"].to_list() for f in writes] == [[0, 1], [2, 3], [2, 3], [2, 3], [4, 5]]
    assert delays == [1, 2]
    assert writer.batch_counts == {"EVENT": 3}
    assert writer.write_seconds["EVENT"] == pytest.approx(3)
    assert writer._used == 0


def test_exhausted_retries_fail_all_shared_receipts_and_release_budget(storage, delays):
    storage.write_batch.side_effect = [TimeoutError("unverified") for _ in range(5)] + [None]
    with BatchWriter(storage, budget=2 * ROW_BYTES) as writer:
        first, = writer.submit("GREEKS", _rows(1))
        second, = writer.submit("GREEKS", _rows(1, 1))
        for receipt in (first, second):
            with pytest.raises(RuntimeError, match="TimeoutError.*unverified"):
                receipt.result(timeout=3)
        following, = writer.submit("BAR", _rows(2, 2))
        assert following.result(timeout=3) == 0
    assert storage.write_batch.call_count == 6
    assert delays == [1, 2, 4, 8]
    assert writer.batch_counts == {"GREEKS": 1, "BAR": 1}
    assert writer.write_seconds == pytest.approx({"GREEKS": 15, "BAR": 0})
    assert writer.peak_bytes == writer.budget and writer._used == 0
