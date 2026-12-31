from __future__ import annotations

import argparse
from datetime import date, timedelta
import logging
from pathlib import Path
import sys
from time import monotonic
import tomllib
import traceback

from thetadata import ThetaClient

from .client_session import RefreshingThetaClient
from .completion import remove_completion_marker, validate_completion
from .config import load_config
from .grpc_deadline import DeadlineStubProxy
from .clickhouse_pipeline import ClickHouseThetaOptionHarvester
from .clickhouse_storage import ClickHouseStorage
from .notifier import LarkNotifier
from .pipeline import call_with_retry
from .run_summary import RunSummary, exception_reason
from .streaming_pipeline import ThetaOptionHarvester


LOGGER = logging.getLogger(__name__)


def parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"日期必须使用 YYYY-MM-DD 格式: {value}"
        ) from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="采集 ThetaData 全量美股期权链")
    parser.add_argument("--start-date", required=True, type=parse_date)
    parser.add_argument("--end-date", required=True, type=parse_date)
    parser.add_argument("--config", type=Path, default=Path("config.toml"))
    parser.add_argument(
        "--storage",
        choices=("csv", "clickhouse"),
        help="默认 csv，指定 --dataset 时默认并仅支持 clickhouse",
    )
    parser.add_argument(
        "--dataset",
        action="extend",
        nargs="+",
        metavar="NAME",
        help="选择 ACTIVITY、QUOTE、BAR（或 OHLC）、GREEKS、IV、OI、EVENT，"
             "可用空格或逗号分隔，也可重复传入。单独使用 all 采集全部数据集",
    )
    parser.add_argument(
        "--interval",
        choices=("1m", "1h"),
        help="指定 --dataset 时必传，仅影响 QUOTE、BAR、GREEKS、IV 的行情粒度",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="忽略并移除请求范围内的完成标记，完整重新抓取",
    )
    return parser


def _parse_datasets(values: list[str]) -> frozenset[str]:
    from .raw_progress import DATASETS

    groups = " ".join(values).upper().split(",")
    if any(not group.strip() for group in groups):
        raise ValueError("--dataset 不能包含空名称")
    names = frozenset(
        "BAR" if name == "OHLC" else name for group in groups for name in group.split()
    )
    if "ALL" in names:
        if len(names) != 1:
            raise ValueError("--dataset all 不能与具体数据集混用")
        return frozenset(DATASETS)
    unknown = names.difference(DATASETS)
    if unknown:
        raise ValueError(f"不支持的 --dataset {', '.join(sorted(unknown))}，可用项为 {', '.join(DATASETS)} 或 all")
    return names


def _requested_dates(start_date: date, end_date: date) -> list[date]:
    days = (end_date - start_date).days + 1
    return [start_date + timedelta(days=offset) for offset in range(days)]


def _all_requested_dates_complete(
    output_dir: Path,
    symbols: tuple[str, ...],
    start_date: date,
    end_date: date,
) -> bool:
    completed: list[tuple[str, date, str]] = []
    for symbol in symbols:
        for data_date in _requested_dates(start_date, end_date):
            is_complete, _, marker = validate_completion(
                output_dir, symbol, data_date
            )
            if not is_complete:
                return False
            completed.append((symbol, data_date, marker["status"]))

    for symbol, data_date, status in completed:
        LOGGER.info(
            "跳过已完整抓取日期: symbol=%s date=%s status=%s",
            symbol,
            data_date,
            status,
        )
    LOGGER.info("请求范围内所有 symbol/date 均已完成，不创建 ThetaData client")
    return True


def _remove_requested_markers(
    output_dir: Path,
    symbols: tuple[str, ...],
    start_date: date,
    end_date: date,
) -> None:
    for symbol in symbols:
        for data_date in _requested_dates(start_date, end_date):
            if remove_completion_marker(output_dir, symbol, data_date):
                LOGGER.info(
                    "强制重抓，已移除完成标记: symbol=%s date=%s",
                    symbol,
                    data_date,
                )


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s:%(lineno)d %(message)s",
    )
    logging.getLogger("thetadata").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)

    args = build_parser().parse_args(argv)
    if args.start_date > args.end_date:
        print("错误: --start-date 不能晚于 --end-date", file=sys.stderr)
        return 2
    if bool(args.dataset) != bool(args.interval):
        print("错误: --dataset 和 --interval (1m 或 1h) 必须同时指定", file=sys.stderr)
        return 2
    if args.dataset and args.storage == "csv":
        print("错误: --dataset 不能与 --storage csv 一起使用", file=sys.stderr)
        return 2
    args.storage = args.storage or ("clickhouse" if args.dataset else "csv")
    if args.storage != "csv" and args.force:
        print("错误: --force 仅允许用于 --storage csv", file=sys.stderr)
        return 2
    try:
        datasets = _parse_datasets(args.dataset) if args.dataset else None
    except ValueError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 2

    started = monotonic()
    if datasets:
        from .raw_storage import progress_dataset

        names = tuple(sorted(progress_dataset(d, args.interval) for d in datasets))
        summary = RunSummary(names, interval=args.interval)
    else:
        summary = RunSummary()
    summary.context = "加载配置"
    notifier: LarkNotifier | None = None
    try:
        try:
            with args.config.resolve().open("rb") as config_file:
                raw_config = tomllib.load(config_file)
            raw_lark = raw_config.get("lark")
            if isinstance(raw_lark, dict) and isinstance(raw_lark.get("webhook_url"), str):
                notifier = LarkNotifier(
                    raw_lark["webhook_url"],
                    summary=summary,
                    storage=args.storage,
                    start_date=args.start_date,
                    end_date=args.end_date,
                )
        except Exception:
            pass
        config = load_config(args.config.resolve(), raw_mode=datasets is not None)
        summary.symbols = config.symbols
        notifier = LarkNotifier(
            config.lark.webhook_url,
            summary=summary,
            storage=args.storage,
            start_date=args.start_date,
            end_date=args.end_date,
            secrets=(
                config.api_key,
                config.clickhouse.password if config.clickhouse is not None else "",
            ),
        )

        def record_skipped_range() -> None:
            for symbol in config.symbols:
                for day in _requested_dates(args.start_date, args.end_date):
                    summary.record(symbol, day, "CHAIN", "SKIPPED")

        summary.context = "检查采集进度"
        storage: ClickHouseStorage | None = None
        completed_dates: set[tuple[str, date]] = set()
        if args.storage == "csv":
            if args.force:
                _remove_requested_markers(
                    config.output_dir,
                    config.symbols,
                    args.start_date,
                    args.end_date,
                )
            elif _all_requested_dates_complete(
                config.output_dir,
                config.symbols,
                args.start_date,
                args.end_date,
            ):
                record_skipped_range()
                return 0
        elif datasets is None:
            if config.clickhouse is None:
                raise ValueError("--storage clickhouse 要求 config.toml 提供 [clickhouse]")
            try:
                storage = ClickHouseStorage(config.clickhouse, notifier)
                storage.initialize(Path(__file__).resolve().parent.parent / "clickhouse_schema.sql")
                completed_dates = storage.completed_dates(
                    config.symbols, args.start_date, args.end_date
                )
            except Exception as exc:
                notifier.notify_error(
                    "clickhouse_initialize",
                    f"start={args.start_date} end={args.end_date}",
                    exc,
                )
                raise
            expected = {
                (symbol, data_date)
                for symbol in config.symbols
                for data_date in _requested_dates(args.start_date, args.end_date)
            }
            if expected <= completed_dates:
                LOGGER.info("请求范围内所有 symbol/date 均已同步，不创建 ThetaData client")
                record_skipped_range()
                return 0

        def create_client() -> ThetaClient:
            client = ThetaClient(api_key=config.api_key, dataframe_type="polars")
            client.stub = DeadlineStubProxy(
                client.stub,
                config.grpc_request_deadline_seconds,
            )
            return client

        def authenticated_client() -> RefreshingThetaClient:
            initial_client = call_with_retry(
                create_client,
                operation_name="ThetaClient authentication",
                context="production API",
                on_exhausted=notifier.notify_error,
            )
            return RefreshingThetaClient(initial_client, create_client, on_auth_alert=notifier.notify_reauth)

        if datasets is not None:
            from .raw_pipeline import RawHarvester
            from .raw_progress import RawSettings
            from .raw_sdk import RawSDK
            from .raw_storage import RawStorage

            if config.clickhouse is None:
                raise ValueError("--dataset 要求 config.toml 提供 [clickhouse]")
            summary.context = "初始化数据集采集"
            options = RawSettings.parse(config.dataset)
            raw_storage = RawStorage(config.clickhouse, interval=args.interval)
            raw_client = None

            def create_sdk() -> RawSDK:
                nonlocal raw_client
                raw_client = authenticated_client()
                return RawSDK(raw_client, notifier)

            try:
                return RawHarvester(
                    raw_storage,
                    create_sdk,
                    datasets=datasets,
                    interval=args.interval,
                    options=options,
                    notifier=notifier,
                    workers=config.max_concurrent_requests,
                ).run(config.symbols, args.start_date, args.end_date)
            finally:
                raw_storage.close()
                if raw_client is not None:
                    raw_client.close()

        summary.context = "ThetaData 认证"
        client = authenticated_client()
        summary.context = "期权链采集"
        if args.storage == "csv":
            result = ThetaOptionHarvester(
                client,
                config.output_dir,
                notifier,
                config.max_concurrent_requests,
            ).run(
                config.symbols,
                args.start_date,
                args.end_date,
                force=args.force,
            )
        else:
            assert storage is not None
            result = ClickHouseThetaOptionHarvester(
                client,
                storage,
                completed_dates,
                notifier,
                config.max_concurrent_requests,
            ).run(config.symbols, args.start_date, args.end_date)
        return result.exit_code
    except KeyboardInterrupt:
        summary.error = "用户中断任务"
        raise
    except Exception as exc:
        summary.error = exception_reason(exc)
        if notifier is not None:
            notifier.notify_error(
                "unhandled_exception",
                f"start={args.start_date} end={args.end_date}",
                exc,
            )
        print("程序发生未处理错误:", file=sys.stderr)
        traceback.print_exc()
        return 1
    finally:
        if notifier is not None:
            try:
                notifier.notify_summary(monotonic() - started)
            except Exception as exc:
                LOGGER.warning("Lark 任务汇总失败，采集结果不变，异常类型 %s", type(exc).__name__)
