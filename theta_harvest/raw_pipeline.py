"""Raw option collection. Only the coordinator commits shard and day progress."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Generator, Iterable, Iterator
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
import logging
from time import monotonic

import polars as pl

from .notifier import LarkNotifier
from .pipeline import bounded_parallel_map
from .raw_frames import EASTERN, EVENT_CUTS, OPEN, event_snapshot, normalize, quality_counts
from .raw_progress import DATASETS, PLACEHOLDER, RawSettings, Shard, identity, matches, progress_row
from .raw_sdk import AccessDenied, CorruptHistoryData, HISTORY_METHODS, MODEL_PARAMS, RawSDK, ResponseTooLarge, Session
from .raw_storage import INTRADAY, RawStorage, progress_dataset
from .raw_writer import MAX_ATTEMPTS, BatchWriter, WriteExhausted, retry_write
from .run_summary import exception_reason

LOGGER = logging.getLogger(__name__)
CONFIRMED = ("COMPLETE", "NO_DATA")
CLOCK_GAP = "CLOCK_UNKNOWN"
ALL_DATASETS = frozenset(DATASETS)
DEPENDS_ON = {
    "quote": frozenset(("ACTIVITY", "QUOTE", "GREEKS", "IV", "EVENT")),
    "trade": frozenset(("ACTIVITY", "BAR")),
}
CONTRACT = ("symbol", "expiration", "strike", "right")


@contextmanager
def _transform_time(stats: Counter) -> Iterator[None]:
    started = monotonic()
    try:
        yield
    finally:
        stats["transform_ms"] += (monotonic() - started) * 1000


@dataclass
class Delivery:
    shard: Shard
    started: float = field(default_factory=monotonic)
    receipts: set[Future[int]] = field(default_factory=set)
    count: int = 0
    retries: int = 0
    status: str = "COMPLETE"
    note: str = ""
    stats: Counter[str] = field(default_factory=Counter)

    def add(self, writer: BatchWriter, frame: pl.DataFrame) -> None:
        with _transform_time(self.stats):
            self.stats.update(quality_counts(frame))
        self.stats["valid_keys"] += frame.height
        self.stats["payload_bytes"] += frame.estimated_size()
        self.receipts.update(writer.submit(self.shard.dataset, frame))
        self.count += frame.height


class RawHarvester:
    def __init__(
        self, storage: RawStorage, sdk_factory: Callable[[], RawSDK], *,
        options: RawSettings = RawSettings(), notifier: LarkNotifier | None = None,
        workers: int = 1, datasets: frozenset[str] = ALL_DATASETS, interval: str = "1m",
    ) -> None:
        if not datasets or not datasets <= ALL_DATASETS:
            raise ValueError(f"无效的数据集 {datasets}")
        if not 1 <= workers <= 8:
            raise ValueError("max_concurrent_requests 必须是 1 到 8 之间的整数")
        if interval not in ("1m", "1h") or getattr(storage, "interval", interval) != interval:
            raise ValueError(f"行情粒度无效或与存储表不匹配: {interval}")
        self.interval = interval
        self.datasets = datasets
        self.storage = storage
        self.factory = sdk_factory
        self.options = options
        self.notifier = notifier
        self.summary = getattr(notifier, "summary", None)
        self.workers = workers

    def _context(self, *parts: object) -> None:
        if self.summary is not None:
            self.summary.context = " ".join(map(str, parts))

    def _skipped(self, ticker: str, day: date, datasets: Iterable[str]) -> None:
        if self.summary is not None:
            for kind in datasets:
                self.summary.record(ticker, day, progress_dataset(kind, self.interval), "SKIPPED")

    def _day_row(self, ticker: str, day: date, kind: str) -> dict:
        return progress_row(ticker, day, Shard(kind, ticker, right="DAY"), self.options,
                            interval=self.interval)

    def _save_day(self, row: dict, status: str) -> None:
        self._context(row["ticker"], row["data_date"], row["dataset"], "写入整日进度", status)
        retry_write(lambda: self.storage.save_progress({**row, "status": status}), "整日进度")

    def run(self, symbols: tuple[str, ...], start: date, end: date) -> int:
        self._context("校验 ClickHouse 数据集表", sorted(self.datasets))
        self.storage.validate(self.datasets)
        sdk = None
        result = 0
        for ticker in symbols:
            self._context(ticker, start, end, "查询整日进度")
            days = {identity(r): r for r in self.storage.progress(ticker, start, end, days_only=True)}
            for offset in range((end - start).days + 1):
                day = start + timedelta(days=offset)
                self._context(ticker, day, "检查已有进度")
                full = self._day_row(ticker, day, "ALL")
                previous = days.get(identity(full))
                if matches(previous, full) and previous["status"] == "COMPLETE":
                    self._skipped(ticker, day, sorted(self.datasets))
                    LOGGER.info("%s %s 七项整日已完成，跳过", ticker, day)
                    continue

                pending = {}
                finished = {}
                for kind in DATASETS:
                    if kind not in self.datasets:
                        continue
                    row = self._day_row(ticker, day, kind)
                    old = days.get(identity(row))
                    if matches(old, row) and old["status"] == "COMPLETE":
                        finished[kind] = old
                    else:
                        pending[kind] = row

                # On a partial rerun a previously empty activity list may have filled overnight.
                # Re-open only that side and let the leaf signatures decide what to fetch.
                if pending and "ACTIVITY" in finished:
                    for old in self.storage.progress(ticker, day, day):
                        if (old["dataset"] == "ACTIVITY" and old["status"] == "NO_DATA"
                                and old["shard_key"] in DEPENDS_ON):
                            for kind in DEPENDS_ON[old["shard_key"]].intersection(finished):
                                finished.pop(kind)
                                pending[kind] = self._day_row(ticker, day, kind)

                self._skipped(ticker, day, finished)
                if not pending:
                    if self.datasets == ALL_DATASETS:
                        full["row_count"] = sum(r["row_count"] for r in finished.values())
                        self._save_day(full, "COMPLETE")
                    LOGGER.info("%s %s 所选数据集已完成，跳过 %s", ticker, day, sorted(finished))
                    continue

                # Invalidate a stale aggregate before a subset can change its business rows.
                if self.datasets == ALL_DATASETS:
                    self._save_day(full, "RUNNING")
                elif previous and previous["status"] == "COMPLETE":
                    self._save_day({**full, "last_error": "DATASET_CHANGED"}, "PARTIAL")
                # Both aggregate markers include the same ACTIVITY, OI and EVENT data.
                if pending.keys() & {"ACTIVITY", "OI", "EVENT"}:
                    other = progress_row(ticker, day, Shard("ALL", ticker), self.options,
                                         interval="1m" if self.interval == "1h" else "1h")
                    shared = days.get(identity(other))
                    if shared and shared["status"] == "COMPLETE":
                        self._save_day({**other, "last_error": "DATASET_CHANGED"}, "PARTIAL")
                for row in pending.values():
                    self._save_day(row, "RUNNING")
                self._context(ticker, day, sorted(pending), "初始化采集")
                if sdk is None:
                    sdk = self.factory()
                    sdk.set_request_limit(self.workers)
                collector = _Day(self, sdk, ticker, day, frozenset(pending))
                if not collector.collect(pending):
                    result = 1
                if self.datasets == ALL_DATASETS:
                    full["row_count"] = sum(r["row_count"] for r in (*finished.values(), *pending.values()))
                    full.update(collector.summary)
                    self._save_day(full, full["status"])
        if sdk is None:
            LOGGER.info("全部整日标记命中，不创建 ThetaData client")
        self._context()
        return result


class _Day:
    def __init__(self, run: RawHarvester, sdk: RawSDK, ticker: str, day: date,
                 datasets: frozenset[str]) -> None:
        self.datasets = datasets
        self.run = run
        self.requested = run.datasets
        self.summary: dict = {}
        self.storage, self.sdk = run.storage, sdk
        self.notifier, self.options, self.workers = run.notifier, run.options, run.workers
        self.ticker, self.day = ticker, day
        self.symbol = self.options.symbol(ticker, day)
        self.session: Session
        self.writer = BatchWriter(self.storage)
        self.previous: dict[tuple, dict] = {}
        self.pending: list[Delivery] = []
        self.gaps: dict[str, list[str]] = defaultdict(list)
        self.failed_datasets: set[str] = set()
        self.totals: Counter[str] = Counter()
        self.counts: Counter[str] = Counter()
        self.retries = 0
        self.progress_seconds = 0.0
        self.metrics: dict[str, Counter] = defaultdict(Counter)
        self.failed_lists: set[str] = set()
        self.series: set[tuple[str, date]] = set()
        self.expected: dict[tuple[str, date, str], set[tuple[float, str]]] = defaultdict(set)
        self.available: set[tuple[str, date, str]] = set()

    def _context(self, *parts: object) -> None:
        self.run._context(self.ticker, self.day, *parts)

    def _label(self, shard: Shard) -> str:
        expiry = "" if shard.expiration == PLACEHOLDER else f"/{shard.expiration}"
        name = progress_dataset(shard.dataset, self.run.interval)
        return f"{name}/{shard.symbol}{expiry}/{shard.key}"

    def _gap(self, note: str, affected: Iterable[str] | None = None, *, failed: bool = False) -> None:
        for kind in self.datasets if affected is None else self.datasets.intersection(affected):
            self.gaps[kind].append(note)
            if failed:
                self.failed_datasets.add(kind)

    def _note(self, exc: Exception, operation: str, shard: Shard | None = None) -> str:
        context = f"{self._label(shard)} {operation}" if shard else operation
        message = exception_reason(exc)
        if self.notifier:
            for secret in (*self.notifier.secrets, self.notifier.webhook_url):
                if secret:
                    message = message.replace(secret, "***")
            self.notifier.notify_error("dataset", f"{self.ticker} {self.day} {context}", exc)
        LOGGER.error("%s %s %s %s", self.ticker, self.day, context, message[:600])
        return f"{operation} {message}"

    def _row(self, shard: Shard) -> dict:
        return progress_row(
            self.ticker, self.day, shard, self.options, interval=self.run.interval,
            close=self.session.close, report=self.session.report_date,
            expected=self._expected(shard) if shard.dataset in (*INTRADAY, "EVENT") else None,
        )

    def _old(self, shard: Shard) -> dict | None:
        row = self._row(shard)
        old = self.previous.get(identity(row))
        return old if matches(old, row) else None

    def _skip(self, shard: Shard) -> bool:
        old = self._old(shard)
        if not old:
            return False
        if old["status"] == "NO_DATA" and shard.dataset in (*INTRADAY, "EVENT"):
            kind = "trade" if shard.dataset == "BAR" else "quote"
            listed = (shard.symbol, shard.expiration, kind) in self.available
            if self._expected(shard) or (listed and shard.right == "both"):
                return False
        if old["status"] not in CONFIRMED:
            # Repeating a point request cannot supply missing timestamp provenance.
            if not (shard.dataset == "EVENT" and old["status"] == "PARTIAL"
                    and old["last_error"] == CLOCK_GAP):
                return False
            self._gap(f"{self._label(shard)} {CLOCK_GAP}", ("EVENT",))
        self.totals[shard.dataset] += old["row_count"]
        self.counts["skipped"] += 1
        return True

    def _save_progress(self, row: dict, label: str) -> int:
        started = monotonic()
        try:
            return retry_write(lambda: self.storage.save_progress(row), label)
        finally:
            self.progress_seconds += monotonic() - started

    def _commit(self, delivery: Delivery) -> None:
        shard = delivery.shard
        if shard.dataset not in self.datasets:
            # Discovery for a history dataset can use ACTIVITY in memory only.
            if delivery.status not in CONFIRMED:
                self._gap(f"{self._label(shard)} {delivery.note}", DEPENDS_ON[shard.right],
                          failed=delivery.status == "FAILED")
            return
        row = self._row(shard)
        for receipt in delivery.receipts:
            try:
                delivery.retries += receipt.result()
            except Exception as exc:
                if isinstance(exc, WriteExhausted):
                    delivery.retries += MAX_ATTEMPTS - 1
                delivery.status = "FAILED"
                delivery.note = self._note(exc, "ClickHouse 写入", shard)
        row.update(
            status=delivery.status, row_count=delivery.count, last_error=delivery.note[:900],
            retry_count=min(delivery.retries, 65535),
            elapsed_ms=int((monotonic() - delivery.started) * 1000),
        )
        # If progress is unavailable, stop dispatching. Never infer completion from row counts.
        try:
            self.retries += self._save_progress(row, "分片进度")
        except WriteExhausted:
            self._context(self._label(shard), "写入分片进度")
            raise
        self.previous[identity(row)] = row
        self.counts[delivery.status] += 1
        self.metrics[shard.dataset].update(delivery.stats)
        self.metrics[shard.dataset]["no_response"] += int(not delivery.count and delivery.status != "FAILED")
        if "同键异值" in delivery.note:
            self.metrics[shard.dataset]["conflicting_shards"] += 1
        if delivery.status not in CONFIRMED:
            affected = DEPENDS_ON[shard.right] if shard.dataset == "ACTIVITY" else (shard.dataset,)
            self._gap(f"{self._label(shard)} {delivery.note}", affected,
                      failed=delivery.status == "FAILED")
        if delivery.status != "FAILED":
            self.totals[shard.dataset] += delivery.count
        LOGGER.info("%s %s %s status=%s rows=%d retries=%d ms=%d %s", self.ticker,
                    self.day, shard, delivery.status, delivery.count, row["retry_count"],
                    row["elapsed_ms"], row["last_error"])

    def _settle(self, *, flush: bool = False) -> None:
        if flush:
            self.writer.flush()
        waiting = []
        for delivery in self.pending:
            if flush or all(f.done() for f in delivery.receipts):
                self._commit(delivery)
            else:
                waiting.append(delivery)
        self.pending = waiting

    def _failed(self, shard: Shard, exc: Exception, retries: int = 0) -> None:
        if isinstance(exc, AccessDenied):
            self._context(self._label(shard), HISTORY_METHODS[shard.dataset])
            raise exc
        note = self._note(exc, HISTORY_METHODS[shard.dataset], shard)
        self._commit(Delivery(shard, status="FAILED", note=note, retries=retries))

    @staticmethod
    def _status(gaps: list[str]) -> str:
        if not gaps:
            return "COMPLETE"
        return "PENDING_OI" if all("PENDING_OI" in g for g in gaps) else "PARTIAL"

    def collect(self, markers: dict[str, dict]) -> bool:
        started = monotonic()
        self.sdk.reset_timings()
        retries = self.sdk.retries
        LOGGER.info("采集 ticker=%s symbol=%s day=%s interval=%s datasets=%s model=%s sdk=%s",
                    self.ticker, self.symbol, self.day, self.run.interval, sorted(self.datasets), MODEL_PARAMS,
                    next(iter(markers.values()))["sdk_version"])
        self._context(sorted(self.datasets), "交易日历")
        try:
            session = self.sdk.session(self.day, self.ticker, include_oi=False)
        except AccessDenied:
            raise
        except Exception as exc:
            self._gap(self._note(exc, "交易日历"), failed=True)
            session = None
        if session:
            if datetime.now(EASTERN) < datetime.combine(self.day, session.close, EASTERN):
                self._gap("SESSION_NOT_CLOSED")
            else:
                if "OI" in self.datasets:
                    self._context("OI 报告日历")
                    try:
                        session = replace(session, report_date=self.sdk.report_date(self.day))
                    except AccessDenied:
                        raise
                    except Exception as exc:
                        self._gap(self._note(exc, "OI 报告日历"), ("OI",), failed=True)
                self.session = session
                self._context(sorted(self.datasets), "查询分片进度")
                self.previous = {identity(r): r for r in self.storage.progress(
                    self.ticker, self.day, session.report_date or self.day
                ) if r["shard_key"] != "DAY"}
                with self.writer:
                    if self.datasets - {"OI"}:
                        self._context(sorted(self.datasets - {"OI"}), "合约发现")
                        self._discover()
                    if session.report_date is not None:
                        self._context("OI 报告日", session.report_date)
                        self._open_interest()
                        self._settle(flush=True)
                    self._history()
                    self._settle(flush=True)

        api = self.sdk.timings()
        total = api["total"]
        elapsed = monotonic() - started
        gaps = list(dict.fromkeys(g for kind in markers for g in self.gaps[kind]))
        self.summary = dict(
            status=self._status(gaps), last_error=" | ".join(gaps)[:900],
            retry_count=min(self.retries + self.writer.retries + self.sdk.retries - retries, 65535),
            elapsed_ms=int(elapsed * 1000),
        )
        for kind, marker in markers.items():
            marker.update(self.summary)
            marker.update(status=self._status(self.gaps[kind]), row_count=self.totals[kind],
                          last_error=" | ".join(dict.fromkeys(self.gaps[kind]))[:900])
            self._context(marker["dataset"], "写入数据集整日进度")
            self._save_progress(marker, "数据集整日进度")
            if self.run.summary is not None:
                # A failed request leaves a resumable PARTIAL marker, but is a failure in this run.
                status = "FAILED" if kind in self.failed_datasets else marker["status"]
                if status == "COMPLETE" and not self.totals[kind]:
                    status = "NO_DATA"
                self.run.summary.record(self.ticker, self.day, marker["dataset"], status,
                                        rows=self.totals[kind] if status == "COMPLETE" else 0,
                                        reasons=self.gaps[kind])
            method = api.get(HISTORY_METHODS[kind], {})
            stats = self.metrics[kind]
            stats.update(api_calls=method.get("calls", 0), api_peak=method.get("peak", 0),
                         api_ms=round(method.get("seconds", 0) * 1000),
                         write_batches=self.writer.batch_counts[kind],
                         write_ms=round(self.writer.write_seconds[kind] * 1000))
            stats["transform_ms"] = round(stats["transform_ms"])
            LOGGER.info("%s %s %s status=%s rows=%d %s %s", self.ticker, self.day, marker["dataset"],
                        marker["status"], marker["row_count"], dict(stats), marker["last_error"])
        LOGGER.info("采集 %s %s status=%s OI报告日=%s rows=%s shards=%s gaps=%d "
                    "requests=%d retries=%d ms=%d peak_buffer_bytes=%d "
                    "max_workers=%d api_peak=%d api_avg=%.2f api_ms=%d "
                    "capacity_wait_ms=%d progress_write_ms=%d", self.ticker,
                    self.day, self.summary["status"], session.report_date if session else None,
                    dict(self.totals), dict(self.counts), len(gaps),
                    total["calls"], self.summary["retry_count"], self.summary["elapsed_ms"],
                    self.writer.peak_bytes, self.workers, total["peak"],
                    total["seconds"] / elapsed if elapsed else 0, round(total["seconds"] * 1000),
                    round(self.writer.capacity_wait_seconds * 1000), round(self.progress_seconds * 1000))
        return not gaps

    def _remember(self, frame: pl.DataFrame, kind: str) -> None:
        if not frame.height:
            return
        for symbol, expiration, strike, right in frame.select(CONTRACT).unique().iter_rows():
            self.series.add((symbol, expiration))
            self.expected[symbol, expiration, kind].add((strike, right))

    def _discover(self) -> None:
        empty = []
        missing = []
        kinds = [kind for kind, dependents in DEPENDS_ON.items() if self.datasets & dependents]
        for kind in kinds:
            shard = Shard("ACTIVITY", self.symbol, right=kind)
            old = self._old(shard) if "ACTIVITY" in self.requested else None
            if old and old["status"] == "COMPLETE":
                frame = self.storage.contracts(self.ticker, self.day, "ACTIVITY", kind)
                if frame.height == old["row_count"]:
                    if "ACTIVITY" in self.datasets:
                        self._skip(shard)
                    self._remember(frame, kind)
                    continue
            if old and old["status"] == "NO_DATA":
                empty.append(Delivery(shard))
                continue
            missing.append(Delivery(shard))

        def contracts(ticket: Delivery) -> tuple[pl.DataFrame | Exception, int]:
            retries = self.sdk.retries
            try:
                data = self.sdk.contracts(self.symbol, self.day, ticket.shard.right)
            except Exception as exc:
                return exc, self.sdk.retries - retries
            return data, self.sdk.retries - retries

        for ticket, (data, retries) in bounded_parallel_map(missing, contracts, max_workers=self.workers):
            shard = ticket.shard
            if self.workers > 1:
                self.retries += retries
            if isinstance(data, Exception):
                self._failed(shard, data, retries)
                continue
            kind = shard.right
            ticket.retries = retries
            try:
                with _transform_time(ticket.stats):
                    frame = normalize("ACTIVITY", data, ticker=self.ticker, data_date=self.day,
                                      request_type=kind)
                ticket.stats["source_rows"] = frame.height
                if not frame.height:
                    empty.append(ticket)
                    continue
                self._remember(frame, kind)
                if "ACTIVITY" in self.datasets:
                    ticket.add(self.writer, frame)
                    self.pending.append(ticket)
            except Exception as exc:
                self._failed(shard, exc, retries)
        self._settle(flush=True)

        if not empty and self.datasets <= {"ACTIVITY", "OI"}:
            return

        def check(key: tuple[str, date, str]) -> tuple[bool, Exception | None, int]:
            retries = self.sdk.retries
            try:
                found = self.day in self.sdk.available_dates(*key)
            except AccessDenied:
                raise
            except Exception as exc:
                return False, exc, self.sdk.retries - retries
            return found, None, self.sdk.retries - retries

        symbols = {self.symbol} | {s for s, _ in self.series}
        candidates = self.series.copy()
        for symbol in sorted(symbols):
            try:
                candidates.update((symbol, exp) for exp in self.sdk.expirations(symbol, self.day))
            except AccessDenied:
                raise
            except Exception as exc:
                self.failed_lists.update(kinds)
                self._gap(self._note(exc, f"{symbol} option_list_expirations"), self.datasets - {"OI"}, failed=True)
        # A nonempty activity list already establishes this exact side's presence.
        # Probe every other candidate, including expiries missing from both lists.
        unknown = (
            (*pair, kind) for pair in sorted(candidates) for kind in kinds
            if not self.expected.get((*pair, kind))
        )
        for (symbol, expiration, kind), (found, error, retries) in bounded_parallel_map(
            unknown, check, max_workers=self.workers
        ):
            if self.workers > 1:
                self.retries += retries
            if error is not None:
                self.failed_lists.add(kind)
                self._gap(self._note(error, f"{symbol}/{expiration}/{kind} option_list_dates"), DEPENDS_ON[kind], failed=True)
            if found:
                self.series.add((symbol, expiration))
                self.available.add((symbol, expiration, kind))
        for ticket in empty:
            shard = ticket.shard
            if shard.right in self.failed_lists or not candidates or self.day >= datetime.now(EASTERN).date():
                ticket.status, ticket.note = "PARTIAL", "ACTIVITY_UNCONFIRMED"
            elif any(k == shard.right for _, _, k in self.available):
                # An overnight refresh can invalidate a previously empty activity list.
                if ("ACTIVITY" in self.requested and self._old(shard)
                        and self._old(shard)["status"] == "NO_DATA"):
                    try:
                        data = self.sdk.contracts(self.symbol, self.day, shard.right)
                        with _transform_time(ticket.stats):
                            frame = normalize("ACTIVITY", data, ticker=self.ticker, data_date=self.day,
                                              request_type=shard.right)
                        self._remember(frame, shard.right)
                        if "ACTIVITY" in self.datasets:
                            ticket.add(self.writer, frame)
                        else:
                            ticket.count = frame.height
                    except Exception as exc:
                        self._failed(shard, exc)
                        continue
                if not ticket.count:
                    ticket.status, ticket.note = "PARTIAL", "ACTIVITY_EMPTY_WITH_HISTORY"
            elif "ACTIVITY" in self.datasets and self._skip(shard):
                continue
            else:
                ticket.status, ticket.note = "NO_DATA", "NO_ACTIVITY_ON_DATE"
            self.pending.append(ticket)
        self._settle(flush=True)

    def _oi_report(self, symbol: str, expiration: date | str = "*") -> pl.DataFrame:
        report = self.session.report_date

        def request(exp: date | str, right: str, strike: str = "*") -> pl.DataFrame:
            try:
                data = self.sdk.history("OI", symbol, report, exp, right=right, strike=strike)
            except ResponseTooLarge:
                if right == "both":
                    return pl.concat([request(exp, side) for side in ("call", "put")])
                if exp == "*":
                    expirations = set(self.sdk.expirations(symbol, self.day))
                    expirations.update(e for root, e in self.series if root == symbol)
                    if not expirations:
                        raise
                    return pl.concat([request(e, right) for e in sorted(expirations)])
                if strike != "*":
                    raise
                strikes = self.sdk.strikes(symbol, exp)
                if not strikes:
                    raise
                return pl.concat([request(exp, right, str(k)) for k in strikes])
            with _transform_time(self.metrics["OI"]):
                return normalize("OI", data, ticker=self.ticker, data_date=report, position_date=self.day)

        return request(expiration, "both")

    def _oi_coverage(self) -> bool:
        # A wildcard response cannot establish its own completeness on publication day.
        confirmed = not self.failed_lists
        for kind, dependents in DEPENDS_ON.items():
            discovered = self.datasets & dependents
            if discovered:
                if any(self.gaps.get(dataset) for dataset in discovered):
                    confirmed = False
                continue
            # Partial reruns may have discovered only quotes or only trades.
            old = self._old(Shard("ACTIVITY", self.symbol, right=kind))
            if not old or old["status"] not in CONFIRMED:
                confirmed = False
            elif old["status"] == "COMPLETE":
                frame = self.storage.contracts(self.ticker, self.day, "ACTIVITY", kind)
                if frame.height == old["row_count"]:
                    self._remember(frame, kind)
                else:
                    confirmed = False
        return confirmed and bool(self.series)

    def _open_interest(self) -> None:
        report = self.session.report_date
        today = datetime.now(EASTERN).date()
        coverage = self._oi_coverage()
        roots = {self.symbol, self.options.symbol(self.ticker, report)}
        for row in self.previous.values():
            if row["dataset"] != "OI" or row["data_date"] != report:
                continue
            shard = Shard("OI", row["source_symbol"], row["expiration"])
            # Older rules still supply candidates, never proof of completion.
            if shard.symbol in roots or matches(row, self._row(shard)):
                self.series.add((shard.symbol, shard.expiration))
        if report > today:
            if not self.series:
                self._gap("PENDING_OI", ("OI",))
            for pair in sorted(self.series):
                self._commit(Delivery(Shard("OI", *pair), status="PENDING_OI", note="PENDING_OI"))
            return

        # A pending day may gain entirely new series, even after some leaves succeeded.
        try:
            frames = [self._oi_report(root) for root in sorted(roots)]
            report_data = pl.concat(frames).unique()
            self._remember(report_data, "OI")
            received = report_data.partition_by(["symbol", "expiration"], as_dict=True)
        except AccessDenied:
            raise
        except Exception as exc:
            note = self._note(exc, f"报告日 {report} option_history_open_interest")
            self._gap(note, ("OI",), failed=True)
            for pair in sorted(self.series):
                shard = Shard("OI", *pair)
                if not self._skip(shard):
                    self._commit(Delivery(shard, status="FAILED", note=note))
            return

        if not self.series:
            if report == today or self.datasets == {"OI"}:
                self._gap("PENDING_OI", ("OI",))
                return
            lists_confirmed = all(
                (self._old(Shard("ACTIVITY", self.symbol, right=kind)) or {}).get("status") == "NO_DATA"
                for kind in ("quote", "trade")
            )
            if not lists_confirmed or self.failed_lists:
                self._gap("EMPTY_UNIVERSE_UNCONFIRMED", ("OI",))
            return

        has_report = bool(received)
        if report == today and has_report and not coverage:
            self._gap(f"PENDING_OI 报告日 {report} 缺少独立的持仓日合约清单", ("OI",))
        # Register the full discovery set before marking any individual leaf complete.
        for pair in sorted(self.series):
            shard = Shard("OI", *pair)
            if pair not in received and (self._old(shard) or {}).get("status") in CONFIRMED:
                continue
            row = self._row(shard)
            self.retries += self._save_progress({**row, "status": "RUNNING"}, "OI 发现")

        waiting = False
        for pair in sorted(self.series):
            shard = Shard("OI", *pair)
            if pair not in received and self._skip(shard):
                continue
            ticket = Delivery(shard)
            retries = self.sdk.retries
            try:
                frame = received.pop(pair, None)
                if frame is None:
                    frame = self._oi_report(*pair)
                self._verify_scope(frame, ticket, report)
                ticket.retries = self.sdk.retries - retries
                ticket.stats["source_rows"] = frame.height
                if frame.height:
                    if frame.select("symbol", "expiration", "right", "strike", "timestamp").is_duplicated().any():
                        raise ValueError("OI 跨请求同键异值")
                    self._remember(frame, "OI")
                    ticket.add(self.writer, frame)
                elif shard.expiration < report and (has_report or report < today):
                    ticket.status, ticket.note = "NO_DATA", "NO_MESSAGE_AFTER_EXPIRY"
                elif not has_report or report == today:
                    ticket.status, ticket.note = "PENDING_OI", "PENDING_OI"
                    waiting = True
                else:
                    ticket.status, ticket.note = "NO_DATA", "NO_OI_MESSAGE"
                self.pending.append(ticket)
            except Exception as exc:
                self._failed(shard, exc, self.sdk.retries - retries)
            self._settle()
        if not has_report and not waiting and (report == today or any(e >= report for _, e in self.series)):
            self._gap(f"PENDING_OI 报告日 {report} 通配报告为空", ("OI",))

    def _verify_scope(self, frame: pl.DataFrame, ticket: Delivery, day: date) -> None:
        if frame.is_empty():
            return
        shard = ticket.shard
        if (frame["symbol"] != shard.symbol).any():
            ticket.status = "PARTIAL"
            ticket.note = f"UNRESOLVED_CONTRACT: 响应代码与 {shard.symbol} 不一致"
        if (frame["expiration"] != shard.expiration).any():
            raise ValueError("响应超出请求到期日")
        if frame.select((pl.col("timestamp").dt.convert_time_zone(EASTERN.key).dt.date() != day).any()).item():
            raise ValueError(f"响应超出美东业务日期 {day}")
        if shard.right != "both" and (frame["right"].str.to_lowercase() != shard.right).any():
            raise ValueError("响应超出请求方向")
        if shard.strike != "*" and (frame["strike"] != float(shard.strike)).any():
            raise ValueError("响应超出请求行权价")

    def _expected(self, shard: Shard) -> set[tuple[float, str]]:
        kind = "trade" if shard.dataset == "BAR" else "quote"
        return {
            (strike, right) for strike, right in self.expected[shard.symbol, shard.expiration, kind]
            if (shard.right == "both" or right.lower() == shard.right)
            and (shard.strike == "*" or strike == float(shard.strike))
        }

    def _coverage(self, ticket: Delivery, seen: set[tuple[float, str]], *, empty: bool) -> None:
        shard = ticket.shard
        kind = "trade" if shard.dataset == "BAR" else "quote"
        missing = self._expected(shard) - seen
        if missing:
            code = "NO_PRIOR_QUOTE" if shard.dataset == "EVENT" else f"MISSING_{kind.upper()}_CONTRACTS"
            ticket.status, ticket.note = "PARTIAL", f"{code}={len(missing)}"
        elif empty:
            # Empty alone is not proof: cross-check the separate date and activity lists.
            key = (shard.symbol, shard.expiration, kind)
            if (kind in self.failed_lists or self.day >= datetime.now(EASTERN).date()
                    or (key in self.available and not self.expected[key])):
                ticket.status, ticket.note = "PARTIAL", "EMPTY_WITH_HISTORY"
            else:
                ticket.status, ticket.note = "NO_DATA", "NO_MATCHING_ACTIVITY"

    def _fetch(self, shards: list[Shard]) -> list[Delivery]:
        self.writer.wait_for_capacity()
        first = shards[0]
        combined = len(shards) > 1
        started = monotonic()
        frame = self.sdk.history(
            first.dataset, first.symbol, self.day, "*" if combined else first.expiration,
            right=first.right, strike=first.strike, start=OPEN, end=self.session.close,
            interval=self.run.interval,
        )
        tickets = [Delivery(shard, started=started) for shard in shards]
        # Attribute shared request metrics once, including rows removed by normalization.
        stats = tickets[0].stats
        stats["source_rows"] = frame.height
        with _transform_time(stats):
            frame = normalize(first.dataset, frame, ticker=self.ticker, data_date=self.day)
            if combined:
                if (frame["symbol"] != first.symbol).any():
                    raise ValueError(f"全到期日响应代码与 {first.symbol} 不一致")
                parts = frame.partition_by("expiration", as_dict=True)
                if set(parts) - {(s.expiration,) for s in shards}:
                    raise ValueError("全到期日响应包含合约清单以外的到期日")
            else:
                parts = {(first.expiration,): frame}
        empty = frame.clear()
        del frame
        # Validate the entire response before submitting any of its partitions.
        for ticket in tickets:
            self._verify_scope(parts.get((ticket.shard.expiration,), empty), ticket, self.day)
        for ticket in tickets:
            part = parts.pop((ticket.shard.expiration,), empty)
            self._history_coverage(ticket, part)
            if part.height and (not combined or ticket.status in CONFIRMED):
                ticket.add(self.writer, part)
        return tickets

    def _history_coverage(self, ticket: Delivery, frame: pl.DataFrame) -> None:
        seen = set()
        if frame.height:
            ts = pl.col("timestamp")
            regular = frame.filter(ts.is_between(
                datetime.combine(self.day, OPEN, EASTERN).astimezone(timezone.utc),
                datetime.combine(self.day, self.session.close, EASTERN).astimezone(timezone.utc),
            ))
            if regular.height != frame.height:
                LOGGER.warning("%s 时段外记录 %d 行，保留原始值", ticket.shard, frame.height - regular.height)
            seen.update(regular.select("strike", "right").unique().iter_rows())
        self._coverage(ticket, seen, empty=frame.is_empty())

    def _event(self, shard: Shard) -> Delivery:
        ticket = Delivery(shard)
        source, evidence = self.sdk.QUOTE_CLOCK
        expected = self._expected(shard)
        for cut in EVENT_CUTS:
            if cut > self.session.close:
                break
            self.writer.wait_for_capacity()
            points = self.sdk.quote_at_time(
                shard.symbol, self.day, shard.expiration, cut,
                right=shard.right, strike=shard.strike,
            )
            ticket.stats["point_cuts"] += 1
            ticket.stats["source_rows"] += points.height
            with _transform_time(ticket.stats):
                frame = event_snapshot(
                    points, ticker=self.ticker, data_date=self.day, cut=cut,
                    clock_source=source, clock_evidence=evidence,
                )
            self._verify_scope(frame, ticket, self.day)
            missing = len(expected - set(frame.select("strike", "right").iter_rows()))
            ticket.stats["missing_at_cut"] += missing
            LOGGER.info("%s %s option_at_time_quote cut=%s rows=%d NO_PRIOR_QUOTE=%d",
                        self.ticker, shard, cut, frame.height, missing)
            ticket.add(self.writer, frame)
        if not ticket.count and not expected:
            self._coverage(ticket, set(), empty=True)
        issues = []
        if ticket.stats["missing_at_cut"]:
            issues.append(f"NO_PRIOR_QUOTE={ticket.stats['missing_at_cut']}")
        if ticket.count and source == "UNKNOWN":
            issues.append(CLOCK_GAP)
        if issues:
            if ticket.note:
                issues.insert(0, ticket.note)
            ticket.status, ticket.note = "PARTIAL", "; ".join(issues)[:900]
        return ticket

    def _split(self, shard: Shard) -> list[Shard]:
        if shard.right == "both":
            return [replace(shard, right=right) for right in ("call", "put")]
        if shard.strike != "*":
            return []
        try:
            strikes = set(self.sdk.strikes(shard.symbol, shard.expiration))
        except AccessDenied:
            raise
        except Exception as exc:
            self._gap(self._note(exc, f"{self._label(shard)} option_list_strikes"), (shard.dataset,), failed=True)
            return []
        strikes.update(k for k, _ in self._expected(shard))
        return [replace(shard, strike=str(k)) for k in sorted(strikes)]

    def _leaves(self, shards: Iterable[Shard]) -> Generator[Shard, None, None]:
        for shard in shards:
            if self._skip(shard):
                continue
            # Do not inherit split plans from the old tick-based EVENT requests.
            prefix = "session/" if shard.dataset == "EVENT" else ""
            child_keys = ((prefix + "call", prefix + "put") if shard.right == "both"
                          else (shard.key + "/",))
            dataset = progress_dataset(shard.dataset, self.run.interval)
            if shard.strike == "*" and any(
                r["data_date"] == self.day and r["dataset"] == dataset
                and r["source_symbol"] == shard.symbol and r["expiration"] == shard.expiration
                and (shard.dataset != "EVENT" or r["api_method"] == HISTORY_METHODS["EVENT"])
                and r["shard_key"].startswith(child_keys) for r in self.previous.values()
            ):
                children = self._split(shard)
                if children:
                    yield from self._leaves(children)
                    continue
            yield shard

    def _history_jobs(self, batch: list[Shard], combine: bool) -> Generator[list[Shard], None, None]:
        if combine:
            # Keep the original leaf plan for any dataset/root with saved progress.
            previous = {(r["dataset"], r["source_symbol"]) for r in self.previous.values()
                        if r["data_date"] == self.day}
            groups = defaultdict(list)
            singles = []
            for shard in batch:
                key = (progress_dataset(shard.dataset, self.run.interval), shard.symbol)
                if shard.dataset in INTRADAY and key not in previous:
                    groups[key].append(shard)
                else:
                    singles.append(shard)
            yield from groups.values()
            batch = singles
        for shard in self._leaves(batch):
            yield [shard]

    def _history(self) -> None:
        def work(shards: list[Shard]) -> tuple[list[Delivery] | Exception, int]:
            retries = self.sdk.retries
            try:
                result = [self._event(shards[0])] if shards[0].dataset == "EVENT" else self._fetch(shards)
            except Exception as exc:
                result = exc.with_traceback(None)
            return result, self.sdk.retries - retries

        selected = [kind for kind in (*INTRADAY, "EVENT") if kind in self.datasets]
        if not selected:
            return
        self._context(",".join(selected), "历史行情")
        # Start large expiries early. Keep each EVENT shard's cuts in time order.
        pairs = sorted(self.series, key=lambda p: (
            -max(len(self.expected.get((*p, kind), ())) for kind in ("quote", "trade")), p
        ))
        batch = [Shard(kind, *pair) for pair in pairs for kind in selected]
        combine = self.run.interval == "1h"
        # One extra task can transform a response while the next request starts.
        workers = self.workers + int(self.workers > 1)
        while batch:
            split = []
            jobs = self._history_jobs(batch, combine)
            combine = False
            denied = None
            for shards, (result, retries) in bounded_parallel_map(jobs, work, max_workers=workers):
                shard = shards[0]
                if workers > 1:
                    self.retries += retries
                if isinstance(result, AccessDenied):
                    # Stop dispatch, but record successful siblings already in flight.
                    jobs.close()
                    denied = denied or (shard, result)
                    continue
                if isinstance(result, (ResponseTooLarge, CorruptHistoryData)):
                    if denied:
                        continue
                    reason = "响应超限" if isinstance(result, ResponseTooLarge) else str(result)
                    if len(shards) > 1:
                        LOGGER.warning("%s %s %s 全到期日请求失败，按 %d 个到期日重试，%s",
                                       shard.symbol, self.day, shard.dataset, len(shards), reason)
                        split.extend(shards)
                        continue
                    children = self._split(shard)
                    if children:
                        LOGGER.warning("%s %s %s 拆为 %d 个分片重试，%s",
                                       self.ticker, self.day, self._label(shard), len(children), reason)
                        split.extend(children)
                        continue
                if isinstance(result, Exception) and len(shards) > 1:
                    note = self._note(result, f"{shard.symbol} {HISTORY_METHODS[shard.dataset]} expiration=*")
                    for leaf in shards:
                        self._commit(Delivery(leaf, status="FAILED", note=note, retries=retries))
                elif isinstance(result, Exception):
                    self._failed(shard, result, retries)
                else:
                    for ticket in result:
                        if len(shards) > 1 and ticket.status == "PARTIAL":
                            self.metrics[ticket.shard.dataset].update(ticket.stats)
                            LOGGER.warning("%s %s 全到期日响应不完整，单独补采 %s %s",
                                           self.ticker, self.day, ticket.shard, ticket.note)
                            split.append(ticket.shard)
                            continue
                        ticket.retries = retries
                        self.pending.append(ticket)
                self._settle()
            self._settle(flush=True)
            if denied:
                self._failed(*denied)
            batch = split
