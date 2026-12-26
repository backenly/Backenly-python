"""Structured errors and path-segment validation for the Backenly SDK."""

from __future__ import annotations

import json
import re
from typing import Any


class BackenlyError(Exception):
    """Exception raised for all Backenly API and SDK validation failures."""

    def __init__(
        self,
        message: str,
        code: str | None = None,
        status: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status
        self.details = details
        self.hint: str | None = details.get("hint") if isinstance(details, dict) else None
        self.fix_url: str | None = details.get("fixUrl") if isinstance(details, dict) else None

    def __str__(self) -> str:
        parts = [self.message]
        if self.code:
            parts.insert(0, f"[{self.code}]")
        if self.status is not None:
            parts.append(f"(HTTP {self.status})")
        if self.hint:
            parts.append(f"— {self.hint}")
        return " ".join(parts)


_DOT_SEGMENT_RE = re.compile(r"^\.{1,2}$")


def path_segment(value: Any, what: str) -> str:
    """Validate and percent-encode an identifier for use as a single URL path segment."""
    from urllib.parse import quote

    if not isinstance(value, str) or value == "" or _DOT_SEGMENT_RE.match(value):
        raise BackenlyError(f"{what} must be the id Backenly returned.", "INVALID_ID", 400)
    return quote(value, safe="")


def normalize_error(error: Any) -> BackenlyError:
    """Coerce any error payload or exception into a BackenlyError."""
    if isinstance(error, BackenlyError):
        return error

    if isinstance(error, dict):
        err_val = error.get("error")
        status = error.get("status")
        if isinstance(err_val, dict):
            return BackenlyError(
                str(err_val.get("message") or "Request failed"),
                err_val.get("code"),
                status,
                err_val.get("details"),
            )
        if isinstance(err_val, str):
            return BackenlyError(err_val, error.get("code"), status)
        if isinstance(error.get("message"), str) and error["message"]:
            return BackenlyError(error["message"], error.get("code"), status)

    if isinstance(error, Exception):
        return BackenlyError(str(error) or error.__class__.__name__)

    return BackenlyError("An unexpected error occurred")


def error_from_response(
    status: int,
    raw_body: bytes | str | None,
    what: str = "Request",
) -> BackenlyError:
    """Build a BackenlyError from an HTTP status and raw response body."""
    parsed: Any = None
    if raw_body:
        text = raw_body.decode("utf-8", errors="replace") if isinstance(raw_body, (bytes, bytearray)) else raw_body
        try:
            parsed = json.loads(text)
        except Exception:
            parsed = None

    if isinstance(parsed, dict):
        if parsed.get("error"):
            return normalize_error({**parsed, "status": status})
        msg = parsed.get("message")
        code = parsed.get("code")
        return normalize_error(
            {
                "error": msg if isinstance(msg, str) and msg else f"{what} failed with status {status}",
                "code": code if isinstance(code, str) else None,
                "status": status,
            }
        )

    return BackenlyError(f"{what} failed with status {status}", status=status)
