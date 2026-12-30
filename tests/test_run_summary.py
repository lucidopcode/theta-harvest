from datetime import date
from unittest.mock import Mock

import pytest

from theta_harvest import cli, notifier
from theta_harvest.run_summary import RunSummary


DAY = date(2026, 9, 15)
WEBHOOK = "https://example.invalid/secret-url"


def test_summary_groups_dates_and_counts_failed_day_only_once():
    summary = RunSummary(("QUOTE", "OI"))
    summary.symbols = ("NVDA",)
    for day in (15, 16, 18):
        summary.record("NVDA", DAY.replace(day=day), "QUOTE", "COMPLETE", rows=5)
    summary.record("NVDA", DAY.replace(day=17), "QUOTE", "NO_DATA")
    summary.record("NVDA", DAY, "OI", "PARTIAL", reasons=["a", "b", "a"])
    summary.record("NVDA", DAY.replace(day=16), "OI", "PENDING_OI", reasons=["PENDING_OI"])
    summary.record("NVDA", DAY.replace(day=17), "OI", "SKIPPED")
    text = summary.format("clickhouse", DAY, DAY.replace(day=18), 8.25)
    assert "成功 3 项（确认 15 行）" in text and "无数据 1 项" in text
    assert "2026-09-15~2026-09-16, 2026-09-18" in text
    assert "失败或未完成 2 项" in text and "未确认 1 项" in text
    assert text.count("NVDA OI | 2026-09-15 | a") == 1
    assert "NVDA OI | 2026-09-15 | b" in text
    assert "持仓量报告尚未就绪" in text and "8.25 秒" in text


def test_summary_pages_preserve_errors_and_redact_secrets(monkeypatch):
    summary = RunSummary(("BAR",))
    summary.symbols = ("NVDA",)
    summary.record("NVDA", DAY, "BAR", "FAILED", reasons=[
        f"分片-{i:03d} 超时 key-123 pwd-123 {WEBHOOK}" for i in range(120)
    ])
    sender = notifier.LarkNotifier(
        WEBHOOK, storage="clickhouse", start_date=DAY, end_date=DAY,
        summary=summary, secrets=("key-123", "pwd-123"),
    )
    post = Mock()
    post.return_value.json.return_value = {"code": 0}
    monkeypatch.setattr(notifier.httpx, "post", post)
    sender.notify_summary(0.3)
    pages = [call.kwargs["json"]["content"]["text"] for call in post.call_args_list]
    assert len(pages) > 1
    assert all(len(page) <= notifier.MAX_MESSAGE_LENGTH for page in pages)
    combined = "\n".join(pages)
    assert not any(secret in combined for secret in (*sender.secrets, WEBHOOK))
    assert all(combined.count(f"分片-{i:03d}") == 1 for i in range(120))


@pytest.fixture
def args(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text(
        'api_key = "key-123"\nsymbols = ["NVDA"]\n'
        '[clickhouse]\nhost = "example.invalid"\nport = 9000\nuser = "u"\npassword = "pwd-123"\n'
        'database = "db"\ndata_table = "t"\nprogress_table = "p"\n'
        f'[lark]\nwebhook_url = "{WEBHOOK}"\n',
        encoding="utf-8",
    )
    return ["--start-date", str(DAY), "--end-date", str(DAY), "--config", str(config)]


@pytest.mark.parametrize("storage", ["csv", "clickhouse"])
def test_all_legacy_days_skipped_still_send_one_summary(monkeypatch, args, storage):
    monkeypatch.setattr(cli, "_all_requested_dates_complete", lambda *_: True)
    store = Mock()
    store.completed_dates.return_value = {("NVDA", DAY)}
    monkeypatch.setattr(cli, "ClickHouseStorage", lambda *_: store)
    auth = Mock(side_effect=AssertionError("must not authenticate"))
    monkeypatch.setattr(cli, "ThetaClient", auth)
    send = Mock()
    monkeypatch.setattr(cli.LarkNotifier, "_send", send)
    assert cli.main([*args, "--storage", storage]) == 0
    auth.assert_not_called()
    send.assert_called_once()
    assert "已跳过 1 项" in send.call_args.args[0]
    assert "NVDA" in send.call_args.args[0]


def test_startup_failure_reports_root_cause_once_and_preserves_exit_code(monkeypatch, args):
    monkeypatch.setattr("socket.gethostname", lambda: "test-host.compute.internal")
    monkeypatch.setattr(cli, "_all_requested_dates_complete", lambda *_: False)
    monkeypatch.setattr("theta_harvest.pipeline.time.sleep", lambda _: None)
    monkeypatch.setattr(cli, "ThetaClient", Mock(side_effect=TimeoutError("login timeout key-123 pwd-123")))
    send = Mock()
    monkeypatch.setattr(cli.LarkNotifier, "_send", send)
    assert cli.main(args) == 1
    assert send.call_count == 2
    alert, summary = (call.args[0] for call in send.call_args_list)
    for message in (alert, summary):
        assert "hostname:" not in message and "主机 " not in message
        assert "test-host.compute.internal" not in message
    assert "harvest error" in alert
    assert "采集汇总" in summary and "未确认 1 项" in summary
    assert "ThetaData 认证" in summary and "TimeoutError: login timeout" in summary
    assert "key-123" not in summary and "pwd-123" not in summary


def test_webhook_failure_does_not_change_success_or_log_secrets(monkeypatch, args, caplog):
    monkeypatch.setattr(cli, "_all_requested_dates_complete", lambda *_: True)
    post = Mock(side_effect=RuntimeError(f"offline {WEBHOOK} key-123 pwd-123"))
    monkeypatch.setattr(notifier.httpx, "post", post)
    assert cli.main(args) == 0
    assert post.call_count == 3
    assert "Lark 消息发送失败" in caplog.text
    assert all(secret not in caplog.text for secret in (WEBHOOK, "key-123", "pwd-123"))
