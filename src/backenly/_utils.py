"""Shared protocol helpers reused across sync and async Backenly modules."""

from __future__ import annotations

import base64
import json
import math
import mimetypes
import os
import random
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, Iterable

from .errors import BackenlyError

IncludeInput = str | list[str] | dict[str, Any]

LIST_ALL_PAGE = 1000
LIST_ALL_MAX = 10_000

FATAL_STREAM_CODES = frozenset(
    {
        "PLAN_LIMIT_EXCEEDED",
        "INVALID_PROJECT",
        "PROJECT_PAUSED",
        "PROJECT_DELETED",
        "PROJECT_LOCKED",
        "REALTIME_NOT_AVAILABLE",
    }
)
_FATAL_MSG_RE = re.compile(r"reached its limit|api key|unauthor", re.IGNORECASE)

_OPERATOR_METHODS: dict[str, str] = {
    "in": "in_()",
    "gt": "gt()",
    "gte": "gte()",
    "lt": "lt()",
    "lte": "lte()",
    "not": "neq() or is_not_null()",
    "contains": "like() or ilike()",
}


@dataclass(frozen=True, slots=True)
class QueryFilter:
    column: str
    operator: str
    value: Any


def normalize_include(include: IncludeInput | None) -> dict[str, Any] | None:
    """Normalize string, list, or nested dict `include` specs."""
    if not include:
        return None
    if isinstance(include, str):
        return {include: True}
    if isinstance(include, (list, tuple)):
        spec = {name: True for name in include if isinstance(name, str) and name}
        return spec or None
    if isinstance(include, dict):
        return include or None
    return None


def refuse_unknown_options(method: str, options: dict[str, Any] | None, known: tuple[str, ...]) -> None:
    """Reject unknown keyword options so typos fail loudly instead of silently dropping filters."""
    if not options:
        return
    unknown = [k for k, v in options.items() if k not in known and v is not None]
    if not unknown:
        return
    named = ", ".join(f'"{k[:40]}"' for k in unknown[:5])
    takes = known[0] if len(known) == 1 else f"{', '.join(known[:-1])} and {known[-1]}"
    hint = "; filter rows with where." if "where" in known else "."
    raise BackenlyError(
        f"{method} does not take {named}, so nothing was read. It takes {takes}{hint}",
        "VALIDATION_ERROR",
    )


def _ensure_json_sendable(column: str, value: Any) -> None:
    """Reject NaN/Infinity and non-JSON-serializable filter values."""
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        raise BackenlyError(
            f'The filter on "{column}" has a value JSON cannot send as it is ({value}).',
            "VALIDATION_ERROR",
        )
    if isinstance(value, (list, tuple)):
        for item in value:
            _ensure_json_sendable(column, item)
        return
    if isinstance(value, dict):
        for v in value.values():
            _ensure_json_sendable(column, v)
        return
    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError):
        raise BackenlyError(
            f'The filter on "{column}" has a value JSON cannot send as it is ({value!r}).',
            "VALIDATION_ERROR",
        )


def build_where_clause(filters: list[QueryFilter]) -> dict[str, Any] | None:
    """Compile QueryBuilder filters into Backenly's `where` dict with conflict checks."""
    if not filters:
        return None

    where: dict[str, Any] = {}
    compared_whole: set[str] = set()

    def conflict(column: str, what: str, hint: str) -> BackenlyError:
        return BackenlyError(
            f'Two filters on "{column}" cannot be sent together: {what}. {hint}',
            "VALIDATION_ERROR",
        )

    def compare(column: str, value: Any) -> None:
        _ensure_json_sendable(column, value)
        if column in where:
            raise conflict(column, "eq() or is_null() with another filter", "For several values, use in_().")
        compared_whole.add(column)
        where[column] = value

    def apply_op(column: str, key: str, operand: Any, extra: dict[str, Any] | None = None) -> None:
        _ensure_json_sendable(column, operand)
        if column in compared_whole:
            raise conflict(column, "eq() or is_null() with another filter", "For several values, use in_().")
        operators = where.get(column)
        if not isinstance(operators, dict):
            operators = {}
        if key in operators:
            raise conflict(column, f"{_OPERATOR_METHODS.get(key, key)} twice", "Keep one of them.")
        merged = {**operators, key: operand}
        if extra:
            merged.update(extra)
        where[column] = merged

    for flt in filters:
        op = flt.operator
        col = flt.column
        val = flt.value
        if op == "eq":
            compare(col, val)
        elif op == "isNull":
            compare(col, None)
        elif op == "in":
            apply_op(col, "in", list(val) if isinstance(val, tuple) else val)
        elif op == "gt":
            apply_op(col, "gt", val)
        elif op == "gte":
            apply_op(col, "gte", val)
        elif op == "lt":
            apply_op(col, "lt", val)
        elif op == "lte":
            apply_op(col, "lte", val)
        elif op == "neq":
            apply_op(col, "not", val)
        elif op == "isNotNull":
            apply_op(col, "not", None)
        elif op == "like":
            apply_op(col, "contains", val)
        elif op == "ilike":
            apply_op(col, "contains", val, {"mode": "insensitive"})

    return where


def unwrap_result(response: Any) -> Any:
    """Return the route's inner result from `{ data: <result> }`."""
    if isinstance(response, dict) and "data" in response:
        return response["data"]
    return response


def unwrap_rows(response: Any) -> list[dict[str, Any]]:
    """Extract row list from `{ data: { data: rows } }` or `{ data: rows }`."""
    result = unwrap_result(response)
    if isinstance(result, dict) and "data" in result:
        rows = result["data"]
    else:
        rows = result
    return rows if isinstance(rows, list) else []


def unwrap_row_or_rows(response: Any) -> Any:
    """Extract single row or rows from insert/update result."""
    result = unwrap_result(response)
    if isinstance(result, dict) and "data" in result:
        return result["data"]
    return result


def decode_jwt_claims(token: str | None) -> dict[str, Any] | None:
    """Decode JWT payload claims without verifying signature (server verifies)."""
    if not token:
        return None
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        payload_b64 = parts[1]
        padding = "=" * (-len(payload_b64) % 4)
        decoded = base64.urlsafe_b64decode(payload_b64 + padding)
        parsed = json.loads(decoded.decode("utf-8"))
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def build_absolute_url(api_url: str, url: Any) -> Any:
    """Resolve root-relative URLs returned by self-hosted storage against api_url."""
    if isinstance(url, str) and url.startswith("/") and not url.startswith("//"):
        return f"{api_url}{url}"
    return url


def names_own_user_token(headers: dict[str, str] | None) -> bool:
    """Return True if caller explicitly supplied Authorization or X-User-Token."""
    if not headers:
        return False
    return any(k.lower() in ("x-user-token", "authorization") for k in headers)


def refusal_code_from_body(body: Any) -> str | None:
    """Extract machine error code from a parsed response dict."""
    if not isinstance(body, dict):
        return None
    code = body.get("code")
    if not isinstance(code, str) and isinstance(body.get("error"), dict):
        code = body["error"].get("code")
    return code if isinstance(code, str) else None


def parse_json_safe(raw: bytes | str | None) -> Any:
    """Parse JSON safely, returning None on empty or invalid payloads."""
    if not raw:
        return None
    try:
        text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else raw
        return json.loads(text)
    except Exception:
        return None


def read_file_input(
    file: bytes | bytearray | memoryview | str | os.PathLike[str] | IO[bytes],
    path: str | None = None,
    content_type: str | None = None,
) -> tuple[bytes, str, str]:
    """Normalize bytes, filesystem path, or binary stream into (data, filename, content_type)."""
    inferred_name: str | None = None
    if isinstance(file, (bytes, bytearray, memoryview)):
        data = bytes(file)
    elif isinstance(file, (str, os.PathLike)):
        p = Path(file)
        data = p.read_bytes()
        inferred_name = p.name
    elif hasattr(file, "read"):
        raw = file.read()
        data = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
        name_attr = getattr(file, "name", None)
        if isinstance(name_attr, (str, os.PathLike)):
            inferred_name = Path(name_attr).name
    else:
        raise BackenlyError(
            "file must be bytes, a file path, or a binary file-like object.",
            "VALIDATION_ERROR",
            400,
        )

    target_path = path or inferred_name or "file"
    guessed_type = content_type or mimetypes.guess_type(target_path)[0] or "application/octet-stream"
    return data, target_path, guessed_type


def encode_multipart_formdata(
    fields: dict[str, str],
    file_field: str,
    filename: str,
    content: bytes,
    content_type: str,
) -> tuple[bytes, str]:
    """Encode multipart/form-data body without external dependencies."""
    boundary = f"----BackenlyBoundary{uuid.uuid4().hex}"
    chunks: list[bytes] = []

    for name, value in fields.items():
        chunks.append(f"--{boundary}\r\n".encode("ascii"))
        chunks.append(f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode("utf-8"))
        chunks.append(f"{value}\r\n".encode("utf-8"))

    safe_name = os.path.basename(filename).replace('"', "_") or "file"
    chunks.append(f"--{boundary}\r\n".encode("ascii"))
    chunks.append(
        (
            f'Content-Disposition: form-data; name="{file_field}"; filename="{safe_name}"\r\n'
            f"Content-Type: {content_type}\r\n\r\n"
        ).encode("utf-8")
    )
    chunks.append(content)
    chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode("ascii"))

    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


def is_fatal_stream_error(event: dict[str, Any]) -> bool:
    """Return True when the SSE server error is non-transient and retries must stop."""
    code = event.get("code")
    if isinstance(code, str) and code in FATAL_STREAM_CODES:
        return True
    msg = event.get("message") or ""
    return bool(_FATAL_MSG_RE.search(msg))


def sse_backoff_seconds(attempt: int) -> float:
    """Jittered exponential backoff from 1s capped at 30s."""
    base = min(30.0, 1.0 * (2**attempt))
    return base * (0.75 + random.random() * 0.5)


def compute_realtime_filter(
    db_tables: Iterable[str],
    has_presence_subs: bool,
    has_broadcast_subs: bool,
) -> str | None:
    """Use `?table=X` only when listening to a single non-wildcard DB table."""
    if has_presence_subs or has_broadcast_subs:
        return None
    tables = list(dict.fromkeys(db_tables))
    if len(tables) == 1 and tables[0] != "*":
        return tables[0]
    return None


class SSEEventParser:
    """Incremental line-by-line Server-Sent Events parser shared by sync and async clients."""

    def __init__(self) -> None:
        self._data_lines: list[str] = []

    def feed_line(self, raw_line: bytes | str) -> dict[str, Any] | None:
        """Feed one line (with or without trailing newline); returns parsed JSON event on blank line."""
        line = raw_line.decode("utf-8", errors="replace") if isinstance(raw_line, (bytes, bytearray)) else raw_line
        line = line.rstrip("\r\n")

        if line == "":
            if not self._data_lines:
                return None
            payload = "\n".join(self._data_lines)
            self._data_lines.clear()
            parsed = parse_json_safe(payload)
            return parsed if isinstance(parsed, dict) else None

        if line.startswith(":"):
            return None

        if line.startswith("data:"):
            value = line[5:]
            if value.startswith(" "):
                value = value[1:]
            self._data_lines.append(value)

        return None

