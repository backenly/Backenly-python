"""Synchronous Backenly client."""

from __future__ import annotations

import os
import ssl
import urllib.parse
from typing import Any

from ._transport import SyncTransport
from ._utils import parse_json_safe
from .auth import AuthModule
from .database import QueryBuilder, TableClient
from .errors import BackenlyError, normalize_error
from .presence import PresenceModule
from .realtime import RealtimeModule
from .storage import StorageModule
from .types import BroadcastCallback, MemoryTokenStorage, TokenStorage, Unsubscribe


class BackenlyClient:
    """Official synchronous Backenly client.

    Supports both dynamic table access (`backend.posts.list()`) and explicit
    accessors (`backend.table("posts").list()`, `backend.from_("posts").select().execute()`).
    """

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

        self._transport = SyncTransport(
            project_id=project_id,
            api_url=resolved_url,
            api_key=api_key,
            token_storage=storage,
            timeout=timeout,
            ssl_context=ssl_context,
        )
        self._table_cache: dict[str, TableClient] = {}
        self._auth: AuthModule | None = None
        self._storage: StorageModule | None = None
        self._realtime: RealtimeModule | None = None
        self._presence: PresenceModule | None = None

    def __getattr__(self, name: str) -> TableClient:
        if name.startswith("_"):
            raise AttributeError(name)
        client = self._table_cache.get(name)
        if client is None:
            client = TableClient(self, name)
            self._table_cache[name] = client
        return client

    def __enter__(self) -> BackenlyClient:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def close(self) -> None:
        """Stop active presence heartbeats and close any open realtime SSE stream."""
        if self._presence is not None:
            try:
                self._presence.leave()
            except Exception:
                pass
        if self._realtime is not None:
            self._realtime.close()

    # ── Modules ──────────────────────────────────────────────────────────────

    @property
    def auth(self) -> AuthModule:
        if self._auth is None:
            self._auth = AuthModule(self)
        return self._auth

    @property
    def storage(self) -> StorageModule:
        if self._storage is None:
            self._storage = StorageModule(self)
        return self._storage

    @property
    def realtime(self) -> RealtimeModule:
        if self._realtime is None:
            self._realtime = RealtimeModule(self)
        return self._realtime

    @property
    def presence(self) -> PresenceModule:
        if self._presence is None:
            self._presence = PresenceModule(self)
        return self._presence

    # ── Table & Query Entry Points ───────────────────────────────────────────

    def table(self, name: str) -> TableClient:
        """Return a TableClient for `name` (safe for table names that collide with Python/client methods)."""
        client = self._table_cache.get(name)
        if client is None:
            client = TableClient(self, name)
            self._table_cache[name] = client
        return client

    def from_(self, table: str) -> QueryBuilder:
        """Return a QueryBuilder for `table` (named `from_` because `from` is a Python keyword)."""
        return QueryBuilder(self, table)

    # ── Broadcast & RPC ──────────────────────────────────────────────────────

    def broadcast(self, channel: str, payload: dict[str, Any] | None = None) -> None:
        """Send an ephemeral broadcast event to all connected clients."""
        self._transport.request_json(
            f"/api/v1/{self.project_id}/broadcast",
            method="POST",
            json_body={"channel": channel, "payload": payload if payload is not None else {}},
        )

    def on_broadcast(self, channel: str, callback: BroadcastCallback) -> Unsubscribe:
        """Subscribe to broadcast events on `channel`."""
        return self.realtime.on_broadcast(channel, callback)

    def rpc(
        self,
        fn: str,
        args: dict[str, Any] | None = None,
        *,
        get: bool = False,
    ) -> Any:
        """Invoke a project PostgreSQL function by name."""
        import json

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
                resp = self._transport.raw_request(endpoint, method="GET")
            else:
                resp = self._transport.raw_request(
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

    # ── Credential & Config Helpers ──────────────────────────────────────────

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

    def ensure_api_key(self) -> str:
        return self._transport.ensure_api_key()

    def set_user_token(self, token: str | None) -> None:
        self._transport.set_user_token(token)

    def get_user_token(self) -> str | None:
        return self._transport.get_user_token()

    def set_auth_token(self, token: str | None) -> None:
        self.set_user_token(token)

    def get_auth_token(self) -> str | None:
        return self.get_user_token()


def create_client(
    project_id: str,
    api_key: str | None = None,
    api_url: str | None = None,
    *,
    token_storage: TokenStorage | None = None,
    timeout: float = 30.0,
    ssl_context: ssl.SSLContext | None = None,
) -> BackenlyClient:
    """Create a synchronous Backenly client."""
    return BackenlyClient(
        project_id=project_id,
        api_key=api_key,
        api_url=api_url,
        token_storage=token_storage,
        timeout=timeout,
        ssl_context=ssl_context,
    )
