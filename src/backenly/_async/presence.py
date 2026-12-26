"""Asynchronous Presence module with 25-second background heartbeat task."""

from __future__ import annotations

import asyncio
import json
import urllib.parse
import warnings
from typing import TYPE_CHECKING, Any

from ..errors import BackenlyError, error_from_response, normalize_error
from ..types import PresenceCallback, PresenceUser, Unsubscribe

if TYPE_CHECKING:
    from .client import AsyncBackenlyClient

HEARTBEAT_SECONDS = 25.0


def _refuses_identity(err: Exception) -> bool:
    return isinstance(err, BackenlyError) and err.status in (401, 403)


class AsyncPresenceModule:
    """Asynchronous presence heartbeats and live presence subscriptions."""

    def __init__(self, client: AsyncBackenlyClient, *, heartbeat_interval: float = HEARTBEAT_SECONDS) -> None:
        self._client = client
        self._heartbeat_interval = heartbeat_interval
        self._user_id: str | None = None
        self._metadata: dict[str, Any] = {}
        self._calls = 0
        self._sending = 0
        self._task: asyncio.Task[None] | None = None

    async def join(self, user_id: str, metadata: dict[str, Any] | None = None) -> None:
        if self._user_id and self._user_id != user_id:
            await self.leave()

        self._calls += 1
        call = self._calls
        running = dict(self._metadata) if (self._user_id == user_id and self._task is not None and not self._task.done()) else None
        self._user_id = user_id
        self._metadata = dict(metadata or {})

        await self._send_for_call(call, running)
        if self._user_id != user_id:
            return

        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._heartbeat_loop(), name="backenly-async-presence")

    async def update(self, metadata: dict[str, Any]) -> None:
        if not self._user_id:
            return
        self._calls += 1
        call = self._calls
        before = dict(self._metadata)
        self._metadata = {**before, **metadata}
        await self._send_for_call(call, before)

    async def leave(self) -> None:
        user_id = self._user_id
        if not user_id:
            return
        self._calls += 1
        self._end()

        headers: dict[str, str] = {}
        api_key = self._client.get_api_key()
        user_token = self._client.get_user_token()
        if api_key:
            headers["x-api-key"] = api_key
        if user_token:
            headers["X-User-Token"] = user_token

        try:
            await self._client._transport.send_raw_url(
                f"{self._client.api_url}/api/v1/{self._client.project_id}/presence"
                f"?userId={urllib.parse.quote(user_id, safe='')}",
                method="DELETE",
                headers=headers,
            )
        except Exception:
            pass

    async def list(self) -> list[PresenceUser]:
        resp = await self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/presence",
            method="GET",
        )
        if isinstance(resp, dict):
            return resp.get("users") or []
        return []

    def subscribe(self, callback: PresenceCallback) -> Unsubscribe:
        return self._client.realtime.on_presence(callback)

    def _end(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
        self._task = None
        self._user_id = None
        self._metadata = {}

    async def _heartbeat_loop(self) -> None:
        try:
            while self._user_id:
                await asyncio.sleep(self._heartbeat_interval)
                await self._beat()
        except asyncio.CancelledError:
            return

    async def _send_for_call(self, call: int, before: dict[str, Any] | None) -> None:
        sent = dict(self._metadata)
        self._sending += 1
        try:
            await self._send()
        except Exception as err:
            if call == self._calls:
                if _refuses_identity(err) or before is None:
                    self._end()
                elif self._metadata == sent:
                    self._metadata = before
            raise
        finally:
            self._sending -= 1

    async def _beat(self) -> None:
        call = self._calls
        try:
            await self._send()
        except Exception as err:
            if not _refuses_identity(err) or call != self._calls or self._sending > 0 or not self._user_id:
                return
            uid = self._user_id
            self._end()
            code_or_status = err.code or err.status if isinstance(err, BackenlyError) else ""
            warnings.warn(
                f"[Backenly Presence] Stopped announcing {uid}, refused with {code_or_status}: {err}",
                RuntimeWarning,
                stacklevel=2,
            )

    async def _send(self) -> None:
        user_id = self._user_id
        if not user_id:
            return
        metadata = dict(self._metadata)

        try:
            api_key = await self._client.ensure_api_key()
        except Exception:
            api_key = self._client.get_api_key()

        user_token = self._client.get_user_token()
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if api_key:
            headers["x-api-key"] = api_key
        if user_token:
            headers["X-User-Token"] = user_token

        try:
            resp = await self._client._transport.send_raw_url(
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
