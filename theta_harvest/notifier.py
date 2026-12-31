from __future__ import annotations

from datetime import date
import logging
from threading import Thread
import traceback
from typing import Any

import httpx

from .run_summary import RunSummary


LOGGER = logging.getLogger(__name__)
MAX_MESSAGE_LENGTH = 3_500


class LarkNotifier:
    def __init__(
        self,
        webhook_url: str,
        *,
        storage: str,
        start_date: date,
        end_date: date,
        secrets: tuple[str, ...] = (),
        summary: RunSummary | None = None,
    ) -> None:
        self.webhook_url = webhook_url
        self.storage = storage
        self.start_date = start_date
        self.end_date = end_date
        self.secrets = tuple(value for value in secrets if value)
        self.summary = summary

    def notify_error(
        self,
        operation: str,
        context: str,
        exc: BaseException,
        *,
        traceback_text: str | None = None,
    ) -> None:
        if getattr(exc, "_lark_notified", False):
            return
        try:
            setattr(exc, "_lark_notified", True)
        except Exception:
            pass

        trace = traceback_text or "".join(
            traceback.format_exception(type(exc), exc, exc.__traceback__)
        )
        message = "\n".join(
            (
                "ThetaData harvest error",
                f"storage mode: {self.storage}",
                f"start/end date: {self.start_date} / {self.end_date}",
                f"context: {context or 'none'}",
                f"operation: {operation}",
                f"exception type: {type(exc).__name__}",
                f"error: {exc}",
                "traceback:",
                trace,
            )
        )
        self._send(self._redact(message)[:MAX_MESSAGE_LENGTH])

    def _redact(self, message: str) -> str:
        for secret in (*self.secrets, self.webhook_url):
            if secret:
                message = message.replace(secret, "***")
        return message

    def notify_reauth(self, operation: str, reason: str, elapsed: float) -> None:
        context = self.summary.context if self.summary else ""
        message = (
            f"ThetaData 采集告警 · 连续认证失败超过 1 分钟\n"
            f"{self.storage} | {self.start_date} ~ {self.end_date}\n"
            f"{context} | {operation} | {reason}\n"
            f"本轮已持续 {elapsed:.1f} 秒，任务仍在运行。每 10 秒重新认证，恢复后自动续采。"
        )
        # Webhook retries must not delay the shared session refresh.
        text = self._redact(message)[:MAX_MESSAGE_LENGTH]
        Thread(target=self._send, args=(text,), name="lark-reauth").start()

    def notify_summary(self, elapsed: float) -> None:
        if self.summary is None:
            return
        text = self.summary.format(self.storage, self.start_date, self.end_date, elapsed)
        text = self._redact(text)
        page = 1
        while text:
            prefix = "" if page == 1 else f"ThetaData 采集汇总（续 {page}）\n"
            limit = MAX_MESSAGE_LENGTH - len(prefix)
            cut = len(text)
            if cut > limit:
                cut = text.rfind("\n", 0, limit + 1)
                if cut <= 0:
                    cut = limit
            self._send(prefix + text[:cut])
            text = text[cut:].lstrip("\n")
            page += 1

    def _send(self, message: str) -> None:
        for attempt in range(1, 4):
            try:
                response = httpx.post(
                    self.webhook_url,
                    json={"msg_type": "text", "content": {"text": message}},
                    timeout=5.0,
                )
                response.raise_for_status()
                payload: Any = response.json()
                if isinstance(payload, dict) and payload.get("code", 0) != 0:
                    raise RuntimeError(
                        f"Lark webhook returned code={payload.get('code')}"
                    )
                return
            except Exception as send_error:
                LOGGER.warning(
                    "Lark 消息发送失败，第 %d/3 次: %s: %s",
                    attempt,
                    type(send_error).__name__,
                    self._redact(str(send_error)),
                )
