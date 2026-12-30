"""Bounded, in-memory ClickHouse batching for the seven raw datasets."""

from __future__ import annotations

from collections import Counter, deque
from concurrent.futures import Future
from dataclasses import dataclass, field
import logging
from threading import Condition, Thread
import time
from typing import Callable

import polars as pl

from .raw_storage import RawStorage

LOGGER = logging.getLogger(__name__)
MAX_BUFFER_BYTES = 1024**3
MAX_BATCH_BYTES = 128 * 1024**2
MAX_BATCH_ROWS = 250_000
FLUSH_SECONDS = 5.0
MAX_ATTEMPTS = 5


class WriteExhausted(RuntimeError):
    """No acknowledgement after all permitted write attempts."""


def retry_write(operation: Callable[[], None], label: str) -> int:
    for attempt in range(MAX_ATTEMPTS):
        try:
            operation()
            return attempt
        except Exception as exc:
            if attempt == MAX_ATTEMPTS - 1:
                raise WriteExhausted(f"{type(exc).__name__}: {exc}") from exc
            LOGGER.warning("%s 写入未确认，第 %d/5 次，%s", label, attempt + 1, type(exc).__name__)
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


@dataclass
class _Batch:
    dataset: str
    created: float = field(default_factory=time.monotonic)
    parts: list[pl.DataFrame] = field(default_factory=list)
    rows: int = 0
    size: int = 0
    receipt: Future[int] = field(default_factory=Future)


class BatchWriter:
    """One writer per day. A successful receipt means ClickHouse acknowledged the INSERT."""

    def __init__(self, storage: RawStorage, *, budget: int = MAX_BUFFER_BYTES,
                 batch_bytes: int = MAX_BATCH_BYTES, batch_rows: int = MAX_BATCH_ROWS,
                 interval: float = FLUSH_SECONDS) -> None:
        self.storage = storage
        self.budget = budget
        self.batch_bytes = min(batch_bytes, budget)
        self.batch_rows = batch_rows
        self.interval = interval
        self._lock = Condition()
        self._open: dict[tuple[str, int], _Batch] = {}
        self._ready: deque[_Batch] = deque()
        self._used = 0
        self.peak_bytes = 0
        self.retries = 0
        self.batch_counts: Counter[str] = Counter()
        self.write_seconds: Counter[str] = Counter()
        self.capacity_wait_seconds = 0.0
        self._closing = False
        self._thread = Thread(target=self._run, name="raw-clickhouse-writer")

    def __enter__(self) -> BatchWriter:
        self._thread.start()
        return self

    def __exit__(self, *args: object) -> None:
        with self._lock:
            self._closing = True
            self._seal()
        self._thread.join()

    def _seal(self) -> None:
        self._ready.extend(self._open.values())
        self._open.clear()
        self._lock.notify_all()

    def _seal_expired(self) -> float | None:
        # Insertion order follows the first row of each batch, including during slow writes.
        while self._open:
            key = next(iter(self._open))
            remaining = self._open[key].created + self.interval - time.monotonic()
            if remaining > 0:
                return remaining
            self._ready.append(self._open.pop(key))
        return None

    def flush(self) -> None:
        with self._lock:
            self._seal()

    def wait_for_capacity(self) -> None:
        with self._lock:
            self._wait_for_space(1)

    def _wait_for_space(self, size: int) -> None:
        while self._used + size > self.budget:
            if self._open:
                self._seal()
            started = time.monotonic()
            self._lock.wait()
            self.capacity_wait_seconds += time.monotonic() - started

    def submit(self, dataset: str, frame: pl.DataFrame) -> list[Future[int]]:
        if frame.is_empty():
            return []
        # All rows in a raw shard share the same business date.
        day = frame["data_date"][0]
        key = (dataset, day.year * 100 + day.month)
        receipts = []
        offset = 0
        while offset < frame.height:
            rows = min(self.batch_rows, frame.height - offset)
            part = frame.slice(offset, rows)
            while part.estimated_size() > self.batch_bytes:
                if rows == 1:
                    raise ValueError("单行超过写入缓冲上限")
                rows = max(1, int(rows * self.batch_bytes / part.estimated_size()))
                part = frame.slice(offset, rows)
            size = part.estimated_size()
            with self._lock:
                self._wait_for_space(size)
                self._seal_expired()
                batch = self._open.get(key)
                if batch and (batch.rows + rows > self.batch_rows or
                              batch.size + size > self.batch_bytes):
                    self._ready.append(self._open.pop(key))
                    batch = None
                if batch is None:
                    batch = self._open[key] = _Batch(dataset)
                # Materialize split slices to avoid retaining the entire source buffer.
                if rows != frame.height:
                    part = part[pl.int_range(0, rows, eager=True)]
                batch.parts.append(part)
                batch.size += size
                batch.rows += rows
                self._used += size
                self.peak_bytes = max(self.peak_bytes, self._used)
                receipts.append(batch.receipt)
                if batch.rows >= self.batch_rows or batch.size >= self.batch_bytes:
                    self._ready.append(self._open.pop(key))
                self._lock.notify_all()
            offset += rows
        return receipts

    def _next(self) -> _Batch | None:
        with self._lock:
            while True:
                remaining = self._seal_expired()
                if self._ready:
                    return self._ready.popleft()
                if self._closing:
                    return None
                self._lock.wait(remaining)

    def _run(self) -> None:
        while (batch := self._next()) is not None:
            started = time.monotonic()
            try:
                frame = pl.concat(batch.parts, how="vertical", rechunk=False)
                retries = retry_write(
                    lambda: self.storage.write_batch(batch.dataset, frame), batch.dataset
                )
                self.retries += retries
                batch.receipt.set_result(retries)
            except WriteExhausted as exc:
                self.retries += MAX_ATTEMPTS - 1
                batch.receipt.set_exception(WriteExhausted(str(exc)))
            except Exception as exc:
                # Do not retain exception tracebacks referencing large dataframes.
                batch.receipt.set_exception(RuntimeError(f"{type(exc).__name__}: {exc}"))
            finally:
                self.batch_counts[batch.dataset] += 1
                self.write_seconds[batch.dataset] += time.monotonic() - started
                batch.parts.clear()
                frame = None
                with self._lock:
                    self._used -= batch.size
                    self._lock.notify_all()
