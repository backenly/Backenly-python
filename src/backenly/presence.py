"""Synchronous Presence module with 25-second background heartbeat."""

from __future__ import annotations

import atexit
import json
import threading
import urllib.parse
import warnings
from typing import TYPE_CHECKING, Any

from .errors import BackenlyError, error_from_response, normalize_error
from .types import PresenceCallback, PresenceUser, Unsubscribe

if TYPE_CHECKING:
    from .client import BackenlyClient

HEARTBEAT_SECONDS = 25.0


def _refuses_identity(err: Exception) -> bool:
    return isinstance(err, BackenlyError) and err.status in (401, 403)


class PresenceModule:
    """Track online users via REST heartbeats and SSE presence subscriptions."""

    def __init__(self, client: BackenlyClient, *, heartbeat_interval: float = HEARTBEAT_SECONDS) -> None:
        self._client = client
        self._heartbeat_interval = heartbeat_interval
        self._lock = threading.RLock()

        self._user_id: str | None = None
        self._metadata: dict[str, Any] = {}
        self._calls = 0
        self._sending = 0

        self._stop_event = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None
        self._atexit_registered = False

    def join(self, user_id: str, metadata: dict[str, Any] | None = None) -> None:
        """Announce `user_id` as online and start the periodic heartbeat."""
        with self._lock:
            if self._user_id and self._user_id != user_id:
                self.leave()

            self._calls += 1
            call = self._calls
            running = dict(self._metadata) if (self._user_id == user_id and self._heartbeat_thread is not None) else None
            self._user_id = user_id
            self._metadata = dict(metadata or {})

        self._send_for_call(call, running)

        with self._lock:
            if self._user_id != user_id:
                return
            if self._heartbeat_thread is None or not self._heartbeat_thread.is_alive():
                self._stop_event.clear()
                self._heartbeat_thread = threading.Thread(
                    target=self._heartbeat_loop,
                    name="backenly-presence-heartbeat",
                    daemon=True,
                )
                self._heartbeat_thread.start()
            if not self._atexit_registered:
                atexit.register(self._atexit_leave)
                self._atexit_registered = True

    def update(self, metadata: dict[str, Any]) -> None:
        """Merge `metadata` into the active presence state and announce it."""
        with self._lock:
            if not self._user_id:
                return
            self._calls += 1
            call = self._calls
            before = dict(self._metadata)
            self._metadata = {**before, **metadata}
        self._send_for_call(call, before)

    def leave(self) -> None:
        """Mark the active user offline and stop heartbeats."""
        with self._lock:
            user_id = self._user_id
            if not user_id:
                return
            self._calls += 1
            self._end_locked()

        headers: dict[str, str] = {}
        api_key = self._client.get_api_key()
        user_token = self._client.get_user_token()
        if api_key:
            headers["x-api-key"] = api_key
        if user_token:
            headers["X-User-Token"] = user_token

        try:
            self._client._transport.send_raw_url(
                f"{self._client.api_url}/api/v1/{self._client.project_id}/presence"
                f"?userId={urllib.parse.quote(user_id, safe='')}",
                method="DELETE",
                headers=headers,
            )
        except Exception:
            pass

    def list(self) -> list[PresenceUser]:
        """Return currently online users within the server's TTL."""
        resp = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/presence",
            method="GET",
        )
        if isinstance(resp, dict):
            return resp.get("users") or []
        return []

    def subscribe(self, callback: PresenceCallback) -> Unsubscribe:
        """Subscribe to live presence join/leave/update events."""
        return self._client.realtime.on_presence(callback)

    # ── Internal Helpers ─────────────────────────────────────────────────────

    def _atexit_leave(self) -> None:
        try:
            self.leave()
        except Exception:
            pass

    def _end_locked(self) -> None:
        self._stop_event.set()
        self._heartbeat_thread = None
        self._user_id = None
        self._metadata = {}

    def _heartbeat_loop(self) -> None:
        while not self._stop_event.wait(timeout=self._heartbeat_interval):
            self._beat()

    def _send_for_call(self, call: int, before: dict[str, Any] | None) -> None:
        with self._lock:
            sent = dict(self._metadata)
            self._sending += 1
        try:
            self._send()
        except Exception as err:
            with self._lock:
                if call == self._calls:
                    if _refuses_identity(err) or before is None:
                        self._end_locked()
                    elif self._metadata == sent:
                        self._metadata = before
            raise
        finally:
            with self._lock:
                self._sending -= 1

    def _beat(self) -> None:
        with self._lock:
            call = self._calls
        try:
            self._send()
        except Exception as err:
            with self._lock:
                if not _refuses_identity(err) or call != self._calls or self._sending > 0 or not self._user_id:
                    return
                uid = self._user_id
                self._end_locked()
            code_or_status = err.code or err.status if isinstance(err, BackenlyError) else ""
            warnings.warn(
                f"[Backenly Presence] Stopped announcing {uid}, refused with {code_or_status}: {err}",
                RuntimeWarning,
                stacklevel=2,
            )

    def _send(self) -> None:
        with self._lock:
            user_id = self._user_id
            if not user_id:
                return
            metadata = dict(self._metadata)

        try:
            api_key = self._client.ensure_api_key()
        except Exception:
            api_key = self._client.get_api_key()

        user_token = self._client.get_user_token()
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if api_key:
            headers["x-api-key"] = api_key
        if user_token:
            headers["X-User-Token"] = user_token

        try:
            resp = self._client._transport.send_raw_url(
                f"{self._client.api_url}/api/v1/{self._client.project_id}/presence",
                method="POST",
                headers=headers,
                body=json.dumps({"userId": user_id, "metadata": metadata}).encode("utf-8"),
            )
        except BackenlyError:
            raise
        except Exception as exc:
            raise normalize_error(exc) from exc

        if not resp.ok:
            raise error_from_response(resp.status, resp.body, what="Presence")
