"""Synchronous SSE Realtime module for Backenly."""

from __future__ import annotations

import http.client
import threading
import urllib.parse
import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ._utils import (
    SSEEventParser,
    compute_realtime_filter,
    is_fatal_stream_error,
    sse_backoff_seconds,
)
from .types import (
    BroadcastCallback,
    ConnectedEvent,
    PresenceCallback,
    RealtimeCallback,
    StreamErrorEvent,
    StreamStatusCallback,
    Unsubscribe,
)

if TYPE_CHECKING:
    from .client import BackenlyClient


@dataclass
class _DBSubscription:
    table: str
    callback: RealtimeCallback


@dataclass
class _BroadcastSubscription:
    channel: str
    callback: BroadcastCallback


class RealtimeModule:
    """Shared SSE stream manager routing DB changes, presence, and broadcast events."""

    def __init__(self, client: BackenlyClient) -> None:
        self._client = client
        self._lock = threading.RLock()
        self._wakeup = threading.Event()

        self._db_subs: list[_DBSubscription] = []
        self._presence_subs: list[PresenceCallback] = []
        self._broadcast_subs: list[_BroadcastSubscription] = []
        self._status_subs: list[StreamStatusCallback] = []

        self._connected_frame: ConnectedEvent | None = None
        self._current_filter: str | None = None
        self._generation = 0
        self._reconnect_attempt = 0
        self._fatal = False
        self._closed = False

        self._thread: threading.Thread | None = None
        self._active_conn: http.client.HTTPConnection | None = None

    def subscribe(self, table: str, callback: RealtimeCallback) -> Unsubscribe:
        """Subscribe to INSERT / UPDATE / DELETE events on `table` (or '*' for all tables)."""
        entry = _DBSubscription(table=table, callback=callback)
        with self._lock:
            self._closed = False
            self._db_subs.append(entry)
            self._ensure_connection_locked()

        def unsub() -> None:
            with self._lock:
                self._db_subs = [s for s in self._db_subs if s is not entry]
                self._maybe_disconnect_locked()

        return unsub

    def on_presence(self, callback: PresenceCallback) -> Unsubscribe:
        """Subscribe to live presence events (`join` / `leave` / `update`)."""
        with self._lock:
            self._closed = False
            self._presence_subs.append(callback)
            self._ensure_connection_locked()

        def unsub() -> None:
            with self._lock:
                self._presence_subs = [c for c in self._presence_subs if c is not callback]
                self._maybe_disconnect_locked()

        return unsub

    def on_broadcast(self, channel: str, callback: BroadcastCallback) -> Unsubscribe:
        """Subscribe to ephemeral broadcast events on `channel`."""
        entry = _BroadcastSubscription(channel=channel, callback=callback)
        with self._lock:
            self._closed = False
            self._broadcast_subs.append(entry)
            self._ensure_connection_locked()

        def unsub() -> None:
            with self._lock:
                self._broadcast_subs = [s for s in self._broadcast_subs if s is not entry]
                self._maybe_disconnect_locked()

        return unsub

    def on_status(self, callback: StreamStatusCallback) -> Unsubscribe:
        """Listen to stream-level `connected` and `error` frames."""
        with self._lock:
            self._status_subs.append(callback)
            frame = self._connected_frame
        if frame is not None:
            try:
                callback(frame)
            except Exception:
                pass

        def unsub() -> None:
            with self._lock:
                self._status_subs = [c for c in self._status_subs if c is not callback]

        return unsub

    def close(self) -> None:
        """Close the SSE connection and stop the background reader thread."""
        with self._lock:
            self._closed = True
            self._db_subs.clear()
            self._presence_subs.clear()
            self._broadcast_subs.clear()
            self._generation += 1
            self._connected_frame = None
            self._current_filter = None
            self._close_conn_locked()
            self._wakeup.set()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    # ── Internal Connection Management ───────────────────────────────────────

    def _has_subscribers_locked(self) -> bool:
        return bool(self._db_subs or self._presence_subs or self._broadcast_subs)

    def _compute_filter_locked(self) -> str | None:
        return compute_realtime_filter(
            (s.table for s in self._db_subs),
            bool(self._presence_subs),
            bool(self._broadcast_subs),
        )

    def _close_conn_locked(self) -> None:
        conn = self._active_conn
        self._active_conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def _ensure_connection_locked(self) -> None:
        if self._fatal or self._closed or not self._has_subscribers_locked():
            return

        needed_filter = self._compute_filter_locked()
        if self._thread is not None and self._thread.is_alive():
            if needed_filter != self._current_filter:
                self._current_filter = needed_filter
                self._generation += 1
                self._connected_frame = None
                self._close_conn_locked()
                self._wakeup.set()
            return

        self._current_filter = needed_filter
        self._generation += 1
        self._wakeup.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="backenly-realtime",
            daemon=True,
        )
        self._thread.start()

    def _maybe_disconnect_locked(self) -> None:
        if not self._has_subscribers_locked():
            self._generation += 1
            self._connected_frame = None
            self._current_filter = None
            self._close_conn_locked()
            self._wakeup.set()
            return

        needed_filter = self._compute_filter_locked()
        if needed_filter != self._current_filter:
            self._current_filter = needed_filter
            self._generation += 1
            self._connected_frame = None
            self._close_conn_locked()
            self._wakeup.set()

    def _mint_ticket(self) -> str | None:
        api_key = self._client.get_api_key()
        if not api_key:
            return None
        headers: dict[str, str] = {
            "x-api-key": api_key,
            "Content-Type": "application/json",
        }
        user_token = self._client.get_user_token()
        if user_token:
            headers["X-User-Token"] = user_token
        try:
            resp = self._client._transport.send_raw_url(
                f"{self._client.api_url}/api/v1/{self._client.project_id}/realtime/ticket",
                method="POST",
                headers=headers,
            )
            if not resp.ok:
                return None
            body = resp.json()
            if isinstance(body, dict) and isinstance(body.get("ticket"), str) and body["ticket"]:
                return body["ticket"]
        except Exception:
            return None
        return None

    def _build_sse_request(self, table_filter: str | None, ticket: str | None) -> tuple[str, dict[str, str]]:
        params: dict[str, str] = {}
        if table_filter:
            params["table"] = table_filter
        headers: dict[str, str] = {}
        if ticket:
            params["ticket"] = ticket
        else:
            api_key = self._client.get_api_key()
            user_token = self._client.get_user_token()
            if api_key:
                headers["x-api-key"] = api_key
            if user_token:
                headers["X-User-Token"] = user_token

        query = urllib.parse.urlencode(params)
        url = f"{self._client.api_url}/api/v1/{self._client.project_id}/realtime"
        if query:
            url = f"{url}?{query}"
        return url, headers

    def _run_loop(self) -> None:
        while True:
            with self._lock:
                if self._fatal or self._closed or not self._has_subscribers_locked():
                    self._thread = None
                    return
                gen = self._generation
                table_filter = self._current_filter

            try:
                if not self._client.get_api_key():
                    self._client.ensure_api_key()
            except Exception:
                self._wait_backoff()
                continue

            ticket = self._mint_ticket()

            with self._lock:
                if self._fatal or self._closed or not self._has_subscribers_locked():
                    self._thread = None
                    return
                if gen != self._generation:
                    continue

            url, req_headers = self._build_sse_request(table_filter, ticket)
            conn: http.client.HTTPConnection | None = None
            try:
                conn, resp = self._client._transport.open_sse_connection(url, headers=req_headers, timeout=60.0)
                with self._lock:
                    if gen != self._generation or self._closed or self._fatal:
                        try:
                            conn.close()
                        except Exception:
                            pass
                        continue
                    self._active_conn = conn

                if resp.status >= 400:
                    if resp.status in (401, 403):
                        # Non-retryable credential/access refusal if persistent
                        pass
                    self._wait_backoff()
                    continue

                parser = SSEEventParser()
                while True:
                    with self._lock:
                        if gen != self._generation or self._closed or self._fatal or not self._has_subscribers_locked():
                            break
                    try:
                        line = resp.readline()
                    except TimeoutError:
                        continue
                    if not line:
                        break
                    event = parser.feed_line(line)
                    if event is not None:
                        self._dispatch(event)
            except Exception:
                pass
            finally:
                with self._lock:
                    if self._active_conn is conn:
                        self._active_conn = None
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

            with self._lock:
                if self._fatal or self._closed or not self._has_subscribers_locked():
                    self._thread = None
                    return
                if gen != self._generation:
                    # Recycled intentionally for filter change — reconnect immediately
                    continue

            self._wait_backoff()

    def _wait_backoff(self) -> None:
        with self._lock:
            delay = sse_backoff_seconds(self._reconnect_attempt)
            self._reconnect_attempt += 1
            self._wakeup.clear()
        self._wakeup.wait(timeout=delay)

    def _dispatch(self, event: dict[str, Any]) -> None:
        etype = event.get("type")

        with self._lock:
            if etype == "connected":
                self._reconnect_attempt = 0
                self._connected_frame = event  # type: ignore[assignment]
            elif etype == "error":
                self._connected_frame = None

            if etype == "error" and is_fatal_stream_error(event):
                self._fatal = True
                warnings.warn(
                    f"[Backenly Realtime] Stream closed permanently: {event.get('message', '')}",
                    RuntimeWarning,
                    stacklevel=2,
                )
                self._generation += 1
                self._close_conn_locked()
                self._wakeup.set()

            status_cbs = list(self._status_subs)
            presence_cbs = list(self._presence_subs)
            broadcast_subs = list(self._broadcast_subs)
            db_subs = list(self._db_subs)

        if etype in ("connected", "error"):
            for cb in status_cbs:
                try:
                    cb(event)  # type: ignore[arg-type]
                except Exception:
                    pass

        if etype == "presence":
            for cb in presence_cbs:
                try:
                    cb(event)  # type: ignore[arg-type]
                except Exception:
                    pass
            return

        if etype == "broadcast":
            channel = event.get("channel")
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
            for bsub in broadcast_subs:
                if bsub.channel == channel:
                    try:
                        bsub.callback(payload, event)  # type: ignore[arg-type]
                    except Exception:
                        pass
            return

        is_system = etype in ("connected", "error")
        table = event.get("table")
        is_db_change = etype in ("insert", "update", "delete")
        for dsub in db_subs:
            if is_system or (is_db_change and (dsub.table == "*" or dsub.table == table)):
                try:
                    dsub.callback(event)
                except Exception:
                    pass
