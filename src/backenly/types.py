"""Public types and token storage implementations for the Backenly Python SDK."""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Any, Callable, Literal, Protocol, TypedDict, runtime_checkable


@runtime_checkable
class TokenStorage(Protocol):
    """Pluggable storage interface for persisting the end-user JWT."""

    def get(self) -> str | None:
        """Return the stored token, or None if not set."""
        ...

    def set(self, token: str | None) -> None:
        """Persist a new token, or clear it when token is None."""
        ...


class MemoryTokenStorage:
    """Thread-safe in-memory token storage (default)."""

    def __init__(self, initial_token: str | None = None) -> None:
        self._lock = threading.Lock()
        self._token = initial_token

    def get(self) -> str | None:
        with self._lock:
            return self._token

    def set(self, token: str | None) -> None:
        with self._lock:
            self._token = token


class FileTokenStorage:
    """Thread-safe file-backed token storage for CLI and desktop applications."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        self._lock = threading.Lock()

    def get(self) -> str | None:
        with self._lock:
            try:
                value = self._path.read_text(encoding="utf-8").strip()
                return value or None
            except FileNotFoundError:
                return None

    def set(self, token: str | None) -> None:
        with self._lock:
            if token:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                self._path.write_text(token, encoding="utf-8")
                try:
                    os.chmod(self._path, 0o600)
                except OSError:
                    pass
            else:
                try:
                    self._path.unlink()
                except FileNotFoundError:
                    pass


class User(TypedDict, total=False):
    id: str
    email: str
    name: str | None
    createdAt: str


class AuthResponse(TypedDict, total=False):
    token: str
    user: User


class SignUpResponse(TypedDict, total=False):
    token: str | None
    user: User
    emailVerificationRequired: bool
    message: str


class AdminUser(TypedDict, total=False):
    id: str
    email: str
    name: str | None
    role: str | None
    emailVerified: bool | None
    blocked: bool
    provider: str
    metadata: dict[str, Any]
    createdAt: str | None
    updatedAt: str | None
    lastSignInAt: str | None


class AdminUserList(TypedDict):
    users: list[AdminUser]
    page: int
    perPage: int
    total: int


class EndUserSession(TypedDict, total=False):
    id: str
    createdAt: str
    authTime: str
    amr: list[dict[str, Any]]
    refreshedAt: str | None
    notAfter: str
    userAgent: str | None
    ip: str | None
    current: bool


class TablePage(TypedDict, total=False):
    data: list[dict[str, Any]]
    total: int
    hasMore: bool
    limit: int
    page: int
    nextCursor: str | None


class StorageUploadResponse(TypedDict, total=False):
    url: str
    path: str
    size: int
    id: str
    name: str
    contentType: str


class SignedUrl(TypedDict):
    fileId: str
    path: str
    signedUrl: str
    expiresAt: str | None


class SignedUpload(TypedDict, total=False):
    uploadUrl: str
    fileId: str
    expiresAt: str
    method: Literal["PUT", "POST"]
    maxBytes: int
    name: str
    headers: dict[str, str]
    fields: dict[str, str]


class PresenceUser(TypedDict):
    userId: str
    metadata: dict[str, Any]
    joinedAt: str
    lastSeen: str


class DBChangeEvent(TypedDict, total=False):
    type: Literal["insert", "update", "delete"]
    table: str
    data: dict[str, Any]
    old: dict[str, Any]
    truncated: bool
    oldTruncated: bool
    timestamp: int


class ConnectedEvent(TypedDict, total=False):
    type: Literal["connected"]
    projectId: str
    channel: str
    timestamp: int


class StreamErrorEvent(TypedDict, total=False):
    type: Literal["error"]
    message: str
    code: str
    timestamp: int


class PresenceEvent(TypedDict, total=False):
    type: Literal["presence"]
    event: Literal["join", "leave", "update"]
    userId: str
    metadata: dict[str, Any]
    timestamp: int


class BroadcastEvent(TypedDict):
    type: Literal["broadcast"]
    channel: str
    payload: dict[str, Any]
    timestamp: int


RealtimeEvent = DBChangeEvent | ConnectedEvent | StreamErrorEvent | PresenceEvent | BroadcastEvent
Unsubscribe = Callable[[], None]
RealtimeCallback = Callable[[dict[str, Any]], Any]
PresenceCallback = Callable[[PresenceEvent], Any]
BroadcastCallback = Callable[[dict[str, Any], BroadcastEvent], Any]
StreamStatusCallback = Callable[[ConnectedEvent | StreamErrorEvent], Any]
