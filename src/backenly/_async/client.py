"""Asynchronous Backenly client."""

from __future__ import annotations

import json
import os
import ssl
import urllib.parse
from typing import Any

from .._utils import parse_json_safe
from ..errors import BackenlyError, normalize_error
from ..types import BroadcastCallback, MemoryTokenStorage, TokenStorage, Unsubscribe
from ._transport import AsyncTransport
from .auth import AsyncAuthModule
from .database import AsyncQueryBuilder, AsyncTableClient
from .presence import AsyncPresenceModule
from .realtime import AsyncRealtimeModule
from .storage import AsyncStorageModule


class AsyncBackenlyClient:
    """Asynchronous Backenly client backed by aiohttp (`pip install 'backenly[async]'`)."""

    def __init__(
        self,
        project_id: str,
        api_key: str | None = None,
        api_url: str | None = None,
        *,
        token_storage: TokenStorage | None = None,
        timeout: float = 30.0,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        if not project_id:
            raise ValueError("project_id is required")

        resolved_url = (
            api_url
            or os.environ.get("BACKENLY_URL")
            or os.environ.get("NEXT_PUBLIC_BACKENLY_URL")
            or "https://backenly.com"
        )
        storage = token_storage if token_storage is not None else MemoryTokenStorage()

        self._transport = AsyncTransport(
            project_id=project_id,
            api_url=resolved_url,
            api_key=api_key,
            token_storage=storage,
            timeout=timeout,
            ssl_context=ssl_context,
        )
        self._table_cache: dict[str, AsyncTableClient] = {}
        self._auth: AsyncAuthModule | None = None
        self._storage: AsyncStorageModule | None = None
        self._realtime: AsyncRealtimeModule | None = None
        self._presence: AsyncPresenceModule | None = None

    def __getattr__(self, name: str) -> AsyncTableClient:
        if name.startswith("_"):
            raise AttributeError(name)
        client = self._table_cache.get(name)
        if client is None:
            client = AsyncTableClient(self, name)
            self._table_cache[name] = client
        return client

    async def __aenter__(self) -> AsyncBackenlyClient:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Stop presence heartbeats, close realtime streams, and close the aiohttp session."""
        if self._presence is not None:
            try:
                await self._presence.leave()
            except Exception:
                pass
        if self._realtime is not None:
            await self._realtime.close()
        await self._transport.close()

    @property
    def auth(self) -> AsyncAuthModule:
        if self._auth is None:
            self._auth = AsyncAuthModule(self)
        return self._auth

    @property
    def storage(self) -> AsyncStorageModule:
        if self._storage is None:
            self._storage = AsyncStorageModule(self)
        return self._storage

    @property
    def realtime(self) -> AsyncRealtimeModule:
        if self._realtime is None:
            self._realtime = AsyncRealtimeModule(self)
        return self._realtime

    @property
    def presence(self) -> AsyncPresenceModule:
        if self._presence is None:
            self._presence = AsyncPresenceModule(self)
        return self._presence

    def table(self, name: str) -> AsyncTableClient:
        client = self._table_cache.get(name)
        if client is None:
            client = AsyncTableClient(self, name)
            self._table_cache[name] = client
        return client

    def from_(self, table: str) -> AsyncQueryBuilder:
        return AsyncQueryBuilder(self, table)

    async def broadcast(self, channel: str, payload: dict[str, Any] | None = None) -> None:
        await self._transport.request_json(
            f"/api/v1/{self.project_id}/broadcast",
            method="POST",
            json_body={"channel": channel, "payload": payload if payload is not None else {}},
        )

    def on_broadcast(self, channel: str, callback: BroadcastCallback) -> Unsubscribe:
        return self.realtime.on_broadcast(channel, callback)

    async def rpc(
        self,
        fn: str,
        args: dict[str, Any] | None = None,
        *,
        get: bool = False,
    ) -> Any:
        params = args or {}
        base = f"/api/v1/{self.project_id}/rpc/{urllib.parse.quote(fn, safe='')}"
        try:
            if get:
                qs_pairs = [
                    (k, v if isinstance(v, str) else json.dumps(v))
                    for k, v in params.items()
                ]
                query = urllib.parse.urlencode(qs_pairs)
                endpoint = f"{base}?{query}" if query else base
                resp = await self._transport.raw_request(endpoint, method="GET")
            else:
                resp = await self._transport.raw_request(
                    base,
                    method="POST",
                    body=json.dumps(params, allow_nan=False).encode("utf-8"),
                )
        except BackenlyError:
            raise
        except Exception as exc:
            raise normalize_error(exc) from exc

        text = resp.body.decode("utf-8", errors="replace") if resp.body else ""
        body: Any = parse_json_safe(text) if text else None
        if body is None and text:
            body = text

        if not resp.ok:
            b = body if isinstance(body, dict) else {}
            err_field = b.get("error")
            message = (
                b.get("message")
                or (err_field if isinstance(err_field, str) else err_field.get("message") if isinstance(err_field, dict) else None)
                or f'rpc("{fn}") failed with status {resp.status}'
            )
            code = b.get("code") or (err_field.get("code") if isinstance(err_field, dict) else None)
            details: dict[str, Any] = {}
            if b.get("details") is not None:
                details["details"] = b["details"]
            if b.get("hint"):
                details["hint"] = b["hint"]
            raise BackenlyError(message, code, resp.status, details or None)

        return body

    @property
    def project_id(self) -> str:
        return self._transport.project_id

    @property
    def api_url(self) -> str:
        return self._transport.api_url

    def get_project_id(self) -> str:
        return self._transport.project_id

    def get_api_url(self) -> str:
        return self._transport.api_url

    def get_api_key(self) -> str | None:
        return self._transport.get_api_key()

    async def ensure_api_key(self) -> str:
        return await self._transport.ensure_api_key()

    def set_user_token(self, token: str | None) -> None:
        self._transport.set_user_token(token)

    def get_user_token(self) -> str | None:
        return self._transport.get_user_token()


def create_async_client(
    project_id: str,
    api_key: str | None = None,
    api_url: str | None = None,
    *,
    token_storage: TokenStorage | None = None,
    timeout: float = 30.0,
    ssl_context: ssl.SSLContext | None = None,
) -> AsyncBackenlyClient:
    """Create an asynchronous Backenly client."""
    return AsyncBackenlyClient(
        project_id=project_id,
        api_key=api_key,
        api_url=api_url,
        token_storage=token_storage,
        timeout=timeout,
        ssl_context=ssl_context,
    )
