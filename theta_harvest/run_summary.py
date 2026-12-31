"""Results of one CLI invocation, grouped by symbol, day and selected dataset."""

from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import date

_STATUS = {
    "FAILED": "失败", "PARTIAL": "部分完成", "PENDING_OI": "等待 OI",
    "COMPLETE": "成功", "NO_DATA": "无数据", "SKIPPED": "已跳过",
}
_EXPLANATIONS = {
    "CLOCK_UNKNOWN": "报价时间戳来源未确认",
    "PENDING_OI": "持仓量报告尚未就绪",
    "SESSION_NOT_CLOSED": "交易时段尚未结束",
    "ACTIVITY_UNCONFIRMED": "无法确认合约清单是否完整",
    "ACTIVITY_EMPTY_WITH_HISTORY": "有历史数据但合约清单为空",
    "EMPTY_UNIVERSE_UNCONFIRMED": "无法确认当日是否没有合约",
    "EMPTY_WITH_HISTORY": "历史接口返回空结果，无法确认无数据",
    "NO_PRIOR_QUOTE": "截点前缺少报价",
    "MISSING_QUOTE_CONTRACTS": "缺少报价合约",
    "MISSING_TRADE_CONTRACTS": "缺少成交合约",
}


def exception_reason(exc: BaseException) -> str:
    reasons = []
    while exc is not None:
        text = f"{type(exc).__name__}: {exc}"
        if text in reasons:
            break
        reasons.append(text)
        exc = exc.__cause__
    return " ← ".join(reasons)


def _date_ranges(days: list[date]) -> str:
    dates = sorted(days)
    start = end = dates[0]
    ranges = []
    for day in dates[1:]:
        if (day - end).days > 1:
            ranges.append(str(start) if start == end else f"{start}~{end}")
            start = day
        end = day
    ranges.append(str(start) if start == end else f"{start}~{end}")
    return ", ".join(ranges)


class RunSummary:
    def __init__(self, datasets: tuple[str, ...] = ("CHAIN",), *, interval: str | None = None) -> None:
        self.datasets = datasets
        self.interval = interval
        self.symbols: tuple[str, ...] = ()
        self.context = ""
        self.error = ""
        self.counts: Counter[str] = Counter()
        self.rows: Counter[tuple[str, str]] = Counter()
        self.days: dict[tuple[str, str, str, str], list[date]] = defaultdict(list)

    def record(
        self, symbol: str, day: date, dataset: str, status: str,
        rows: int = 0, reasons: Iterable[str] = (),
    ) -> None:
        self.counts[status] += 1
        if status == "COMPLETE":
            self.rows[symbol, dataset] += rows
        for reason in dict.fromkeys(reasons) or [""]:
            self.days[status, symbol, dataset, reason].append(day)

    def format(self, storage: str, start: date, end: date, elapsed: float) -> str:
        counts = self.counts
        total = len(self.symbols) * len(self.datasets) * ((end - start).days + 1)
        unconfirmed = total - counts.total()
        incomplete = counts["FAILED"] + counts["PARTIAL"] + counts["PENDING_OI"]
        if self.error:
            outcome = "任务异常"
        elif counts["FAILED"]:
            outcome = "失败" if counts["FAILED"] == total else "部分失败"
        elif incomplete or unconfirmed:
            outcome = "有未完成项"
        elif counts["SKIPPED"] == total:
            outcome = "全部已同步"
        else:
            outcome = "完成"
        mode = "CSV" if storage == "csv" else "ClickHouse 宽表"
        if self.datasets != ("CHAIN",):
            mode = "ClickHouse 分表 · " + ", ".join(self.datasets)
            if self.interval:
                mode += f" | 行情粒度 {self.interval}"
        lines = [
            f"ThetaData 采集汇总 · {outcome}",
            f"{mode} | {start} ~ {end}",
            f"标的 {', '.join(self.symbols) or '未加载'} | 总耗时 {elapsed:.2f} 秒",
            f"共 {total} 项 | 成功 {counts['COMPLETE']} 项（确认 {self.rows.total():,} 行）"
            f" | 无数据 {counts['NO_DATA']} 项 | 已跳过 {counts['SKIPPED']} 项",
            f"失败或未完成 {incomplete} 项（失败 {counts['FAILED']}、部分完成 {counts['PARTIAL']}、"
            f"等待 OI {counts['PENDING_OI']}） | 未确认 {unconfirmed} 项",
        ]
        if self.error:
            lines.append(f"任务异常 | {self.context or '结束任务'} | {self.error}")
        for status, label in _STATUS.items():
            for (state, symbol, dataset, reason), days in self.days.items():
                if state != status:
                    continue
                item = f"{label} | {symbol} {dataset} | {_date_ranges(days)}"
                if status == "COMPLETE":
                    item += f" | {self.rows[symbol, dataset]:,} 行"
                if reason:
                    item += " | " + reason.replace("\n", " ").replace("\r", " ")
                    for code, explanation in _EXPLANATIONS.items():
                        if code in reason:
                            item += f"（{explanation}）"
                lines.append(item)
        return "\n".join(lines)
