"""Asynchronous SSE Realtime module for Backenly."""

from __future__ import annotations

import asyncio
import inspect
import urllib.parse
import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .._utils import (
    SSEEventParser,
    compute_realtime_filter,
    is_fatal_stream_error,
    sse_backoff_seconds,
)
from ..types import (
    BroadcastCallback,
    ConnectedEvent,
    PresenceCallback,
    RealtimeCallback,
    StreamStatusCallback,
    Unsubscribe,
)

if TYPE_CHECKING:
    from .client import AsyncBackenlyClient


@dataclass
class _AsyncDBSub:
    table: str
    callback: RealtimeCallback


@dataclass
class _AsyncBroadcastSub:
    channel: str
    callback: BroadcastCallback


async def _invoke(cb: Any, *args: Any) -> None:
    try:
        res = cb(*args)
        if inspect.isawaitable(res):
            await res
    except Exception:
        pass


class AsyncRealtimeModule:
    """Coroutine-based SSE stream manager for DB changes, presence, and broadcast."""

    def __init__(self, client: AsyncBackenlyClient) -> None:
        self._client = client
        self._db_subs: list[_AsyncDBSub] = []
        self._presence_subs: list[PresenceCallback] = []
        self._broadcast_subs: list[_AsyncBroadcastSub] = []
        self._status_subs: list[StreamStatusCallback] = []

        self._connected_frame: ConnectedEvent | None = None
        self._current_filter: str | None = None
        self._generation = 0
        self._reconnect_attempt = 0
        self._fatal = False
        self._closed = False

        self._task: asyncio.Task[None] | None = None
        self._wakeup = asyncio.Event()
        self._active_response: Any = None

    def subscribe(self, table: str, callback: RealtimeCallback) -> Unsubscribe:
        entry = _AsyncDBSub(table=table, callback=callback)
        self._closed = False
        self._db_subs.append(entry)
        self._ensure_task()

        def unsub() -> None:
            self._db_subs = [s for s in self._db_subs if s is not entry]
            self._maybe_disconnect()

        return unsub

    def on_presence(self, callback: PresenceCallback) -> Unsubscribe:
        self._closed = False
        self._presence_subs.append(callback)
        self._ensure_task()

        def unsub() -> None:
            self._presence_subs = [c for c in self._presence_subs if c is not callback]
            self._maybe_disconnect()

        return unsub

    def on_broadcast(self, channel: str, callback: BroadcastCallback) -> Unsubscribe:
        entry = _AsyncBroadcastSub(channel=channel, callback=callback)
        self._closed = False
        self._broadcast_subs.append(entry)
        self._ensure_task()

        def unsub() -> None:
            self._broadcast_subs = [s for s in self._broadcast_subs if s is not entry]
            self._maybe_disconnect()

        return unsub

    def on_status(self, callback: StreamStatusCallback) -> Unsubscribe:
        self._status_subs.append(callback)
        frame = self._connected_frame
        if frame is not None:
            try:
                asyncio.get_running_loop().create_task(_invoke(callback, frame))
            except RuntimeError:
                pass

        def unsub() -> None:
            self._status_subs = [c for c in self._status_subs if c is not callback]

        return unsub

    async def close(self) -> None:
        self._closed = True
        self._db_subs.clear()
        self._presence_subs.clear()
        self._broadcast_subs.clear()
        self._generation += 1
        self._connected_frame = None
        self._current_filter = None
        self._close_active_response()
        self._wakeup.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def _has_subscribers(self) -> bool:
        return bool(self._db_subs or self._presence_subs or self._broadcast_subs)

    def _compute_filter(self) -> str | None:
        return compute_realtime_filter(
            (s.table for s in self._db_subs),
            bool(self._presence_subs),
            bool(self._broadcast_subs),
        )

    def _close_active_response(self) -> None:
        resp = self._active_response
        self._active_response = None
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass

    def _ensure_task(self) -> None:
        if self._fatal or self._closed or not self._has_subscribers():
            return
        needed = self._compute_filter()
        if self._task is not None and not self._task.done():
            if needed != self._current_filter:
                self._current_filter = needed
                self._generation += 1
                self._connected_frame = None
                self._close_active_response()
                self._wakeup.set()
            return

        self._current_filter = needed
        self._generation += 1
        self._wakeup.clear()
        self._task = asyncio.create_task(self._run_loop(), name="backenly-async-realtime")

    def _maybe_disconnect(self) -> None:
        if not self._has_subscribers():
            self._generation += 1
            self._connected_frame = None
            self._current_filter = None
            self._close_active_response()
            self._wakeup.set()
            return
        needed = self._compute_filter()
        if needed != self._current_filter:
            self._current_filter = needed
            self._generation += 1
            self._connected_frame = None
            self._close_active_response()
            self._wakeup.set()

    async def _mint_ticket(self) -> str | None:
        api_key = self._client.get_api_key()
        if not api_key:
            return None
        headers: dict[str, str] = {"x-api-key": api_key, "Content-Type": "application/json"}
        user_token = self._client.get_user_token()
        if user_token:
            headers["X-User-Token"] = user_token
        try:
            resp = await self._client._transport.send_raw_url(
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

    async def _wait_backoff(self) -> None:
        delay = sse_backoff_seconds(self._reconnect_attempt)
        self._reconnect_attempt += 1
        self._wakeup.clear()
        try:
            await asyncio.wait_for(self._wakeup.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass

    async def _run_loop(self) -> None:
        while not self._fatal and not self._closed and self._has_subscribers():
            gen = self._generation
            table_filter = self._current_filter

            try:
                if not self._client.get_api_key():
                    await self._client.ensure_api_key()
            except Exception:
                await self._wait_backoff()
                continue

            ticket = await self._mint_ticket()
            if self._fatal or self._closed or not self._has_subscribers():
                break
            if gen != self._generation:
                continue

            url, req_headers = self._build_sse_request(table_filter, ticket)
            try:
                async with self._client._transport.open_sse_stream(url, headers=req_headers) as resp:
                    self._active_response = resp
                    if resp.status >= 400:
                        await self._wait_backoff()
                        continue

                    parser = SSEEventParser()
                    while gen == self._generation and not self._closed and not self._fatal and self._has_subscribers():
                        raw_line = await resp.content.readline()
                        if not raw_line:
                            break
                        event = parser.feed_line(raw_line)
                        if event is not None:
                            await self._dispatch(event)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                self._active_response = None

            if self._fatal or self._closed or not self._has_subscribers():
                break
            if gen != self._generation:
                continue
            await self._wait_backoff()

    async def _dispatch(self, event: dict[str, Any]) -> None:
        etype = event.get("type")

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
            self._close_active_response()
            self._wakeup.set()

        if etype in ("connected", "error"):
            for cb in list(self._status_subs):
                await _invoke(cb, event)

        if etype == "presence":
            for cb in list(self._presence_subs):
                await _invoke(cb, event)
            return

        if etype == "broadcast":
            channel = event.get("channel")
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
            for bsub in list(self._broadcast_subs):
                if bsub.channel == channel:
                    await _invoke(bsub.callback, payload, event)
            return

        is_system = etype in ("connected", "error")
        table = event.get("table")
        is_db_change = etype in ("insert", "update", "delete")
        for dsub in list(self._db_subs):
            if is_system or (is_db_change and (dsub.table == "*" or dsub.table == table)):
                await _invoke(dsub.callback, event)
