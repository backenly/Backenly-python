"""Synchronous standard-library HTTP transport for the Backenly Python SDK."""

from __future__ import annotations

import http.client
import json
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

from ._utils import names_own_user_token, parse_json_safe, refusal_code_from_body
from .errors import BackenlyError, error_from_response, normalize_error
from .types import TokenStorage


@dataclass(frozen=True, slots=True)
class RawResponse:
    status: int
    headers: dict[str, str]
    body: bytes

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    def json(self) -> Any:
        return parse_json_safe(self.body)


class SyncTransport:
    """Thread-safe HTTP transport built solely on Python's standard library."""

    def __init__(
        self,
        *,
        project_id: str,
        api_url: str,
        api_key: str | None,
        token_storage: TokenStorage,
        timeout: float = 30.0,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self.project_id = project_id
        self.api_url = api_url.rstrip("/")
        self._api_key = api_key
        self._token_storage = token_storage
        self.timeout = timeout
        self.ssl_context = ssl_context

        self._bootstrap_lock = threading.Lock()
        self._refresh_lock = threading.Lock()

    def get_api_key(self) -> str | None:
        return self._api_key

    def get_user_token(self) -> str | None:
        return self._token_storage.get()

    def set_user_token(self, token: str | None) -> None:
        self._token_storage.set(token)

    def ensure_api_key(self) -> str:
        """Return the project API key, fetching the public anon key once via /bootstrap if unset."""
        if self._api_key:
            return self._api_key
        with self._bootstrap_lock:
            if self._api_key:
                return self._api_key
            key = self._fetch_anon_key()
            self._api_key = key
            return key

    def _fetch_anon_key(self) -> str:
        url = f"{self.api_url}/api/v1/{self.project_id}/bootstrap"
        try:
            resp = self.send_raw_url(
                url,
                method="GET",
                headers={"Accept": "application/json"},
            )
        except BackenlyError:
            raise
        except Exception:
            raise BackenlyError(
                f"Could not reach {self.api_url} to auto-fetch the project's anon key. "
                "Check your network, or pass api_key to create_client() explicitly.",
                "BOOTSTRAP_UNREACHABLE",
            )

        body = resp.json()
        if not resp.ok:
            err = body.get("error") if isinstance(body, dict) and isinstance(body.get("error"), dict) else {}
            raise BackenlyError(
                err.get("message") or f"Bootstrap handshake failed with HTTP {resp.status}",
                err.get("code") or "BOOTSTRAP_FAILED",
                resp.status,
            )

        anon_key = None
        if isinstance(body, dict):
            data = body.get("data")
            anon_key = data.get("anonKey") if isinstance(data, dict) else body.get("anonKey")

        if not isinstance(anon_key, str) or not anon_key:
            raise BackenlyError(
                "Bootstrap handshake returned no anon key. Generate one from the "
                "Connect Frontend page, or pass api_key to create_client() explicitly.",
                "BOOTSTRAP_FAILED",
            )
        return anon_key

    def send_raw_url(
        self,
        url: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        timeout: float | None = None,
    ) -> RawResponse:
        """Execute a raw HTTP request to an absolute URL using urllib."""
        req = urllib.request.Request(
            url,
            data=body,
            headers=headers or {},
            method=method.upper(),
        )
        effective_timeout = self.timeout if timeout is None else timeout
        try:
            with urllib.request.urlopen(req, timeout=effective_timeout, context=self.ssl_context) as resp:
                return RawResponse(
                    status=resp.status,
                    headers={k.lower(): v for k, v in resp.headers.items()},
                    body=resp.read(),
                )
        except urllib.error.HTTPError as exc:
            try:
                err_body = exc.read()
            finally:
                exc.close()
            return RawResponse(
                status=exc.code,
                headers={k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])},
                body=err_body,
            )
        except urllib.error.URLError as exc:
            raise BackenlyError(f"Network error: {exc.reason}", "NETWORK_ERROR") from exc

    def _send(
        self,
        endpoint: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        skip_auth: bool = False,
        default_content_type: str | None = "application/json",
    ) -> RawResponse:
        req_headers: dict[str, str] = {}
        if default_content_type:
            req_headers["Content-Type"] = default_content_type

        if not skip_auth:
            if self._api_key:
                req_headers["x-api-key"] = self._api_key
            user_token = self.get_user_token()
            if user_token:
                req_headers["X-User-Token"] = user_token

        if headers:
            req_headers.update(headers)

        return self.send_raw_url(
            f"{self.api_url}{endpoint}",
            method=method,
            headers=req_headers,
            body=body,
        )

    def _refresh_user_token(self, expired_token: str) -> bool:
        with self._refresh_lock:
            current = self.get_user_token()
            if current != expired_token:
                return current is not None

            headers: dict[str, str] = {"Content-Type": "application/json"}
            if self._api_key:
                headers["x-api-key"] = self._api_key

            try:
                resp = self.send_raw_url(
                    f"{self.api_url}/api/v1/{self.project_id}/auth/refresh-token",
                    method="POST",
                    headers=headers,
                    body=json.dumps({"token": expired_token}).encode("utf-8"),
                )
            except Exception:
                return False

            if not resp.ok:
                return False

            parsed = resp.json()
            if not isinstance(parsed, dict):
                return False
            data = parsed.get("data") if isinstance(parsed.get("data"), dict) else parsed
            next_token = data.get("token") if isinstance(data, dict) else None
            if not isinstance(next_token, str) or not next_token:
                return False

            if self.get_user_token() == expired_token:
                self.set_user_token(next_token)
            return True

    def raw_request(
        self,
        endpoint: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        skip_auth: bool = False,
        default_content_type: str | None = "application/json",
    ) -> RawResponse:
        """Send an authenticated request, refreshing an expired end-user JWT once on 401."""
        if not self._api_key and not skip_auth:
            self.ensure_api_key()

        sent_token = None if skip_auth else self.get_user_token()
        first = self._send(
            endpoint,
            method=method,
            headers=headers,
            body=body,
            skip_auth=skip_auth,
            default_content_type=default_content_type,
        )

        if first.status != 401 or not sent_token or names_own_user_token(headers):
            return first

        code = refusal_code_from_body(first.json())
        if code not in ("USER_TOKEN_EXPIRED", "INVALID_USER_TOKEN"):
            return first

        if code == "USER_TOKEN_EXPIRED" and self._refresh_user_token(sent_token):
            return self._send(
                endpoint,
                method=method,
                headers=headers,
                body=body,
                skip_auth=skip_auth,
                default_content_type=default_content_type,
            )

        if self.get_user_token() == sent_token:
            self.set_user_token(None)
        return self._send(
            endpoint,
            method=method,
            headers=headers,
            body=body,
            skip_auth=skip_auth,
            default_content_type=default_content_type,
        )

    def request_json(
        self,
        endpoint: str,
        *,
        method: str = "GET",
        json_body: Any = None,
        headers: dict[str, str] | None = None,
        skip_auth: bool = False,
        what: str = "Request",
    ) -> Any:
        """Execute a JSON API request and raise BackenlyError on non-2xx responses."""
        try:
            body_bytes = (
                json.dumps(json_body, allow_nan=False).encode("utf-8")
                if json_body is not None
                else None
            )
            resp = self.raw_request(
                endpoint,
                method=method,
                headers=headers,
                body=body_bytes,
                skip_auth=skip_auth,
            )
            if not resp.ok:
                raise error_from_response(resp.status, resp.body, what=what)
            if not resp.body:
                return None
            return resp.json()
        except BackenlyError:
            raise
        except Exception as exc:
            raise normalize_error(exc) from exc

    def open_sse_connection(
        self,
        full_url: str,
        headers: dict[str, str] | None = None,
        timeout: float = 60.0,
    ) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
        """Open a streaming HTTP/HTTPS connection for SSE reading."""
        parsed = urllib.parse.urlparse(full_url)
        is_https = parsed.scheme == "https"
        host = parsed.hostname
        if not host:
            raise BackenlyError(f"Invalid SSE URL: {full_url}", "VALIDATION_ERROR")
        port = parsed.port or (443 if is_https else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        conn: http.client.HTTPConnection
        if is_https:
            conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=self.ssl_context)
        else:
            conn = http.client.HTTPConnection(host, port, timeout=timeout)

        req_headers = {
            "Accept": "text/event-stream",
            "Cache-Control": "no-cache",
        }
        if headers:
            req_headers.update(headers)

        conn.request("GET", path, headers=req_headers)
        resp = conn.getresponse()
        return conn, resp
