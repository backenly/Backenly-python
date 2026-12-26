"""End-user authentication module for Backenly."""

from __future__ import annotations

import urllib.parse
from typing import TYPE_CHECKING, Any, Literal

from ._utils import decode_jwt_claims, unwrap_result
from .auth_admin import AdminAuthModule
from .errors import BackenlyError, path_segment
from .types import AuthResponse, EndUserSession, SignUpResponse, User

if TYPE_CHECKING:
    from .client import BackenlyClient


class AuthModule:
    """End-user authentication (sign-up, sign-in, OTP, magic links, sessions)."""

    def __init__(self, client: BackenlyClient) -> None:
        self._client = client

    @property
    def admin(self) -> AdminAuthModule:
        """Admin users API (requires a service-role API key)."""
        return AdminAuthModule(self._client)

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

    def sign_up(
        self,
        email: str,
        password: str,
        *,
        name: str | None = None,
    ) -> SignUpResponse:
        """Register a new end-user account."""
        body: dict[str, Any] = dict(email=email, password=password)
        if name is not None:
            body["name"] = name

        response = self._client._transport.request_json(
            f"{self._base_url}/signup",
            method="POST",
            json_body=body,
            headers=self._key_headers(),
            skip_auth=True,
        )
        data = unwrap_result(response)
        return self._store_token_if_present(data)

    def sign_in(self, email: str, password: str) -> AuthResponse:
        """Sign in an existing end-user and store the returned JWT."""
        response = self._client._transport.request_json(
            f"{self._base_url}/signin",
            method="POST",
            json_body=dict(email=email, password=password),
            headers=self._key_headers(),
            skip_auth=True,
        )
        data = unwrap_result(response)
        return self._store_token_if_present(data)

    def refresh_token(self, token: str | None = None) -> dict[str, Any]:
        """Silently renew an expiring or recently expired end-user JWT."""
        current = token if token is not None else self._client.get_user_token()
        response = self._client._transport.request_json(
            f"{self._base_url}/refresh-token",
            method="POST",
            json_body={"token": current} if current else {},
        )
        data = unwrap_result(response)
        return self._store_token_if_present(data)

    def logout(
        self,
        *,
        token: str | None = None,
        scope: Literal["local", "others", "global"] | None = None,
    ) -> None:
        """Revoke the session server-side and clear local state as appropriate."""
        keeps_this = scope == "others"
        ends_others = scope in ("others", "global")
        current = token if token is not None else self._client.get_user_token()
        body: dict[str, Any] = {}
        if current:
            body["token"] = current
        if scope is not None:
            body["scope"] = scope

        try:
            self._client._transport.request_json(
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

    def list_sessions(self) -> list[EndUserSession]:
        """List active sessions for the currently signed-in user."""
        response = self._client._transport.request_json(
            f"{self._base_url}/sessions",
            method="GET",
        )
        data = unwrap_result(response)
        if isinstance(data, dict):
            return data.get("sessions") or []
        return []

    def revoke_session(self, session_id: str) -> None:
        """Revoke one of the signed-in user's sessions by id."""
        self._client._transport.request_json(
            f"{self._base_url}/sessions/{path_segment(session_id, 'A session id')}",
            method="DELETE",
        )
        claims = decode_jwt_claims(self._client.get_user_token())
        if claims and claims.get("session_id") == session_id:
            self._client.set_user_token(None)

    def forgot_password(self, email: str) -> dict[str, Any]:
        """Trigger a password-reset email."""
        response = self._client._transport.request_json(
            f"{self._base_url}/forgot-password",
            method="POST",
            json_body={"email": email},
        )
        return unwrap_result(response)

    def reset_password(self, token: str, password: str) -> AuthResponse:
        """Complete a password reset with the emailed token and new password."""
        response = self._client._transport.request_json(
            f"{self._base_url}/reset-password",
            method="POST",
            json_body=dict(token=token, password=password),
        )
        data = unwrap_result(response)
        return self._store_token_if_present(data)

    def verify_email(self, token: str) -> dict[str, Any]:
        """Verify an email address using a verification token."""
        response = self._client._transport.request_json(
            f"{self._base_url}/verify-email",
            method="POST",
            json_body={"token": token},
        )
        return unwrap_result(response)

    def resend_verification(self, email: str) -> dict[str, Any]:
        """Resend the verification email."""
        response = self._client._transport.request_json(
            f"{self._base_url}/resend-verification",
            method="POST",
            json_body={"email": email},
        )
        return unwrap_result(response)

    def sign_in_with_magic_link(self, email: str, *, redirect_to: str | None = None) -> dict[str, Any]:
        """Email a single-use passwordless sign-in link."""
        body: dict[str, Any] = {"email": email}
        if redirect_to is not None:
            body["redirectTo"] = redirect_to
        response = self._client._transport.request_json(
            f"{self._base_url}/magic-link",
            method="POST",
            json_body=body,
        )
        return unwrap_result(response)

    def verify_magic_link(self, token: str) -> AuthResponse:
        """Exchange a magic-link token for an active session."""
        response = self._client._transport.request_json(
            f"{self._base_url}/magic-link/verify",
            method="POST",
            json_body={"token": token},
        )
        data = unwrap_result(response)
        return self._store_token_if_present(data)

    def request_email_code(self, email: str, *, create_user: bool | None = None) -> dict[str, Any]:
        """Send a six-digit sign-in code via email."""
        body: dict[str, Any] = {"email": email}
        if create_user is not None:
            body["createUser"] = create_user
        response = self._client._transport.request_json(
            f"{self._base_url}/otp",
            method="POST",
            json_body=body,
        )
        return unwrap_result(response)

    def verify_email_code(self, email: str, code: str) -> AuthResponse:
        """Verify an emailed six-digit code and store the resulting session."""
        response = self._client._transport.request_json(
            f"{self._base_url}/otp/verify",
            method="POST",
            json_body={"email": email, "code": code},
        )
        data = unwrap_result(response)
        return self._store_token_if_present(data)

    def oauth_authorize_url(
        self,
        provider: Literal["google", "github", "discord", "facebook"],
        redirect_to: str,
    ) -> str:
        """Build the OAuth authorization redirect URL for web apps."""
        encoded = urllib.parse.quote(redirect_to, safe="")
        return f"{self._client.api_url}/api/v1/{self._client.project_id}/auth/{provider}?redirect_to={encoded}"

    def get_user(self) -> User | None:
        """Decode the current end-user from the stored JWT without a network round-trip."""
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
