"""Asynchronous authentication module."""

from __future__ import annotations

import urllib.parse
from typing import TYPE_CHECKING, Any, Literal

from .._utils import decode_jwt_claims, unwrap_result
from ..errors import BackenlyError, path_segment
from ..types import AuthResponse, EndUserSession, SignUpResponse, User
from .auth_admin import AsyncAdminAuthModule

if TYPE_CHECKING:
    from .client import AsyncBackenlyClient


class AsyncAuthModule:
    """Asynchronous end-user authentication module."""

    def __init__(self, client: AsyncBackenlyClient) -> None:
        self._client = client

    @property
    def admin(self) -> AsyncAdminAuthModule:
        return AsyncAdminAuthModule(self._client)

    @property
    def _base_url(self) -> str:
        return f"/api/v1/{self._client.project_id}/auth"

    def _key_headers(self) -> dict[str, str]:
        key = self._client.get_api_key()
        return {"x-api-key": key} if key else {}

    def _store_token_if_present(self, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(data.get("token"), str) and data["token"]:
            self._client.set_user_token(data["token"])
        return data

    async def sign_up(
        self,
        email: str,
        password: str,
        *,
        name: str | None = None,
    ) -> SignUpResponse:
        body: dict[str, Any] = dict(email=email, password=password)
        if name is not None:
            body["name"] = name
        response = await self._client._transport.request_json(
            f"{self._base_url}/signup",
            method="POST",
            json_body=body,
            headers=self._key_headers(),
            skip_auth=True,
        )
        return self._store_token_if_present(unwrap_result(response))

    async def sign_in(self, email: str, password: str) -> AuthResponse:
        response = await self._client._transport.request_json(
            f"{self._base_url}/signin",
            method="POST",
            json_body=dict(email=email, password=password),
            headers=self._key_headers(),
            skip_auth=True,
        )
        return self._store_token_if_present(unwrap_result(response))

    async def refresh_token(self, token: str | None = None) -> dict[str, Any]:
        current = token if token is not None else self._client.get_user_token()
        response = await self._client._transport.request_json(
            f"{self._base_url}/refresh-token",
            method="POST",
            json_body={"token": current} if current else {},
        )
        return self._store_token_if_present(unwrap_result(response))

    async def logout(
        self,
        *,
        token: str | None = None,
        scope: Literal["local", "others", "global"] | None = None,
    ) -> None:
        keeps_this = scope == "others"
        ends_others = scope in ("others", "global")
        current = token if token is not None else self._client.get_user_token()
        body: dict[str, Any] = {}
        if current:
            body["token"] = current
        if scope is not None:
            body["scope"] = scope
        try:
            await self._client._transport.request_json(
                f"{self._base_url}/logout",
                method="POST",
                json_body=body,
            )
        except BackenlyError:
            if ends_others:
                raise
        finally:
            if not keeps_this:
                self._client.set_user_token(None)

    async def list_sessions(self) -> list[EndUserSession]:
        response = await self._client._transport.request_json(
            f"{self._base_url}/sessions",
            method="GET",
        )
        data = unwrap_result(response)
        if isinstance(data, dict):
            return data.get("sessions") or []
        return []

    async def revoke_session(self, session_id: str) -> None:
        await self._client._transport.request_json(
            f"{self._base_url}/sessions/{path_segment(session_id, 'A session id')}",
            method="DELETE",
        )
        claims = decode_jwt_claims(self._client.get_user_token())
        if claims and claims.get("session_id") == session_id:
            self._client.set_user_token(None)

    async def forgot_password(self, email: str) -> dict[str, Any]:
        response = await self._client._transport.request_json(
            f"{self._base_url}/forgot-password",
            method="POST",
            json_body={"email": email},
        )
        return unwrap_result(response)

    async def reset_password(self, token: str, password: str) -> AuthResponse:
        response = await self._client._transport.request_json(
            f"{self._base_url}/reset-password",
            method="POST",
            json_body=dict(token=token, password=password),
        )
        return self._store_token_if_present(unwrap_result(response))

    async def verify_email(self, token: str) -> dict[str, Any]:
        response = await self._client._transport.request_json(
            f"{self._base_url}/verify-email",
            method="POST",
            json_body={"token": token},
        )
        return unwrap_result(response)

    async def resend_verification(self, email: str) -> dict[str, Any]:
        response = await self._client._transport.request_json(
            f"{self._base_url}/resend-verification",
            method="POST",
            json_body={"email": email},
        )
        return unwrap_result(response)

    async def sign_in_with_magic_link(self, email: str, *, redirect_to: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"email": email}
        if redirect_to is not None:
            body["redirectTo"] = redirect_to
        response = await self._client._transport.request_json(
            f"{self._base_url}/magic-link",
            method="POST",
            json_body=body,
        )
        return unwrap_result(response)

    async def verify_magic_link(self, token: str) -> AuthResponse:
        response = await self._client._transport.request_json(
            f"{self._base_url}/magic-link/verify",
            method="POST",
            json_body={"token": token},
        )
        return self._store_token_if_present(unwrap_result(response))

    async def request_email_code(self, email: str, *, create_user: bool | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"email": email}
        if create_user is not None:
            body["createUser"] = create_user
        response = await self._client._transport.request_json(
            f"{self._base_url}/otp",
            method="POST",
            json_body=body,
        )
        return unwrap_result(response)

    async def verify_email_code(self, email: str, code: str) -> AuthResponse:
        response = await self._client._transport.request_json(
            f"{self._base_url}/otp/verify",
            method="POST",
            json_body={"email": email, "code": code},
        )
        return self._store_token_if_present(unwrap_result(response))

    def oauth_authorize_url(
        self,
        provider: Literal["google", "github", "discord", "facebook"],
        redirect_to: str,
    ) -> str:
        encoded = urllib.parse.quote(redirect_to, safe="")
        return f"{self._client.api_url}/api/v1/{self._client.project_id}/auth/{provider}?redirect_to={encoded}"

    def get_user(self) -> User | None:
        claims = decode_jwt_claims(self._client.get_user_token())
        if not claims or not claims.get("userId"):
            return None
        user: User = {
            "id": claims["userId"],
            "email": claims.get("email", ""),
        }
        if "name" in claims:
            user["name"] = claims["name"]
        return user
