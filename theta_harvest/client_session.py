from __future__ import annotations

from collections.abc import Callable
import logging
from threading import Lock
from time import monotonic, sleep
from typing import Any

from thetadata.errors import NoDataFoundError


LOGGER = logging.getLogger(__name__)
REAUTH_INTERVAL_SECONDS = 10
REAUTH_ALERT_SECONDS = 60


def is_unauthenticated_session_error(error: BaseException) -> bool:
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        code_method = getattr(current, "code", None)
        if callable(code_method):
            try:
                code = code_method()
                if getattr(code, "name", "") == "UNAUTHENTICATED":
                    return True
                if str(code).endswith("UNAUTHENTICATED"):
                    return True
            except Exception:
                pass

        message = str(current).lower()
        if "invalid session id" in message or "statuscode.unauthenticated" in message:
            return True
        current = current.__cause__ or current.__context__
    return False


class RefreshingThetaClient:
    def __init__(
        self, client: Any, client_factory: Callable[[], Any], *,
        on_auth_alert: Callable[[str, str, float], None] | None = None,
    ) -> None:
        self._client = client
        self._client_factory = client_factory
        self._on_auth_alert = on_auth_alert
        self._failure_since: float | None = None
        self._refresh_lock = Lock()
        self._next_refresh = 0.0

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._client, name)
        if not callable(attribute):
            return attribute

        def request(*args: Any, **kwargs: Any) -> Any:
            return self.call_with_refresh(name, lambda method: method(*args, **kwargs))

        return request

    def call_with_refresh(self, name: str, invoke: Callable[[Callable[..., Any]], Any]) -> Any:
        while True:
            # Gate new requests during recovery, but keep healthy RPCs concurrent.
            with self._refresh_lock:
                client = self._client
            try:
                result = invoke(getattr(client, name))
            except NoDataFoundError:
                self._session_accepted(client)
                raise
            except Exception as exc:
                if not is_unauthenticated_session_error(exc):
                    raise
            else:
                self._session_accepted(client)
                return result
            self._refresh_if_current(client, name)

    def _session_accepted(self, client: Any) -> None:
        with self._refresh_lock:
            if self._client is client:
                self._failure_since = None

    def _record_failure_locked(self, operation: str, reason: str) -> None:
        if self._on_auth_alert is None:
            return
        now = monotonic()
        if self._failure_since is None:
            self._failure_since = now
            return
        elapsed = now - self._failure_since
        if elapsed > REAUTH_ALERT_SECONDS:
            self._failure_since = now
            try:
                self._on_auth_alert(operation, reason, elapsed)
            except Exception as exc:
                LOGGER.warning("无法发起重新认证告警（%s），继续重试", type(exc).__name__)

    def _refresh_if_current(self, failed_client: Any, operation_name: str) -> None:
        with self._refresh_lock:
            if self._client is not failed_client:
                return
            self._record_failure_locked(operation_name, "UNAUTHENTICATED")
            # A newly issued session can also be rejected by the data service.
            delay = self._next_refresh - monotonic()
            LOGGER.warning("ThetaData 会话已失效，%.1f 秒后重新认证，操作 %s", max(delay, 0), operation_name)
            if delay > 0:
                sleep(delay)
            while True:
                try:
                    self._client = self._client_factory()
                except Exception as exc:
                    self._record_failure_locked(operation_name, type(exc).__name__)
                    LOGGER.warning(
                        "ThetaData 重新认证失败（%s），%d 秒后重试，操作 %s",
                        type(exc).__name__, REAUTH_INTERVAL_SECONDS, operation_name,
                    )
                    sleep(REAUTH_INTERVAL_SECONDS)
                else:
                    self._next_refresh = monotonic() + REAUTH_INTERVAL_SECONDS
                    LOGGER.info("ThetaData 已取得新会话，重试 %s", operation_name)
                    return
