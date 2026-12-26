"""Server-side admin users API (requires a service-role API key)."""

from __future__ import annotations

import urllib.parse
from typing import TYPE_CHECKING, Any

from ._utils import unwrap_result
from .errors import path_segment
from .types import AdminUser, AdminUserList, EndUserSession

if TYPE_CHECKING:
    from .client import BackenlyClient


class AdminAuthModule:
    """Create, inspect, update, block, and delete project end-users from a trusted server."""

    def __init__(self, client: BackenlyClient) -> None:
        self._client = client

    def _path(self, rest: str = "") -> str:
        return f"/api/v1/{self._client.project_id}/auth/admin/users{rest}"

    def create_user(
        self,
        email: str,
        *,
        password: str | None = None,
        name: str | None = None,
        role: str | None = None,
        email_verified: bool | None = None,
        blocked: bool | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> AdminUser:
        """Create a project end-user account."""
        payload: dict[str, Any] = {"email": email}
        if password is not None:
            payload["password"] = password
        if name is not None:
            payload["name"] = name
        if role is not None:
            payload["role"] = role
        if email_verified is not None:
            payload["emailVerified"] = email_verified
        if blocked is not None:
            payload["blocked"] = blocked
        if metadata is not None:
            payload["metadata"] = metadata

        resp = self._client._transport.request_json(self._path(), method="POST", json_body=payload)
        return unwrap_result(resp)["user"]

    def list_users(
        self,
        *,
        page: int | None = None,
        per_page: int | None = None,
        email: str | None = None,
    ) -> AdminUserList:
        """List end-user accounts (newest first, max 200 per page)."""
        params: dict[str, str] = {}
        if page is not None:
            params["page"] = str(page)
        if per_page is not None:
            params["perPage"] = str(per_page)
        if email is not None:
            params["email"] = email
        query = urllib.parse.urlencode(params)
        resp = self._client._transport.request_json(
            self._path(f"?{query}" if query else ""),
            method="GET",
        )
        return unwrap_result(resp)

    def get_user(self, user_id: str) -> AdminUser:
        """Fetch a single end-user account by id."""
        resp = self._client._transport.request_json(
            self._path(f"/{path_segment(user_id, 'A user id')}"),
            method="GET",
        )
        return unwrap_result(resp)["user"]

    def update_user(
        self,
        user_id: str,
        *,
        email: str | None = None,
        password: str | None = None,
        name: str | None = None,
        role: str | None = None,
        email_verified: bool | None = None,
        blocked: bool | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> AdminUser:
        """Update an end-user account."""
        payload: dict[str, Any] = {}
        if email is not None:
            payload["email"] = email
        if password is not None:
            payload["password"] = password
        if name is not None:
            payload["name"] = name
        if role is not None:
            payload["role"] = role
        if email_verified is not None:
            payload["emailVerified"] = email_verified
        if blocked is not None:
            payload["blocked"] = blocked
        if metadata is not None:
            payload["metadata"] = metadata

        resp = self._client._transport.request_json(
            self._path(f"/{path_segment(user_id, 'A user id')}"),
            method="PATCH",
            json_body=payload,
        )
        return unwrap_result(resp)["user"]

    def delete_user(self, user_id: str) -> dict[str, Any]:
        """Delete an end-user account and end its sessions."""
        resp = self._client._transport.request_json(
            self._path(f"/{path_segment(user_id, 'A user id')}"),
            method="DELETE",
        )
        return unwrap_result(resp)

    def list_sessions(self, user_id: str) -> list[EndUserSession]:
        """Return active sessions for `user_id`."""
        resp = self._client._transport.request_json(
            self._path(f"/{path_segment(user_id, 'A user id')}/sessions"),
            method="GET",
        )
        return unwrap_result(resp)["sessions"]

    def revoke_sessions(self, user_id: str) -> int:
        """Revoke all active sessions for `user_id`, returning the count ended."""
        resp = self._client._transport.request_json(
            self._path(f"/{path_segment(user_id, 'A user id')}/sessions"),
            method="DELETE",
        )
        return unwrap_result(resp)["revoked"]
