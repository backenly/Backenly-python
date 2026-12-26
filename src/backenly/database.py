"""Database TableClient and fluent QueryBuilder for Backenly."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ._utils import (
    LIST_ALL_MAX,
    LIST_ALL_PAGE,
    IncludeInput,
    QueryFilter,
    build_where_clause,
    normalize_include,
    refuse_unknown_options,
    unwrap_result,
    unwrap_row_or_rows,
    unwrap_rows,
)
from .errors import BackenlyError
from .types import RealtimeCallback, TablePage, Unsubscribe

if TYPE_CHECKING:
    from .client import BackenlyClient

_LIST_OPTIONS = ("where", "limit", "offset", "order_by", "order", "include")
_GET_OPTIONS = ("include",)


class TableClient:
    """Simple table-level CRUD, pagination, and realtime subscription interface."""

    def __init__(self, client: BackenlyClient, table_name: str) -> None:
        self._client = client
        self._table = table_name

    def list(
        self,
        *,
        where: dict[str, Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        order_by: str | None = None,
        order: str | None = None,
        include: IncludeInput | None = None,
        **extra: Any,
    ) -> list[dict[str, Any]]:
        """Return one page of records (up to `limit`, default 100, max 1000)."""
        if extra:
            refuse_unknown_options("list()", extra, _LIST_OPTIONS)

        payload: dict[str, Any] = {"table": self._table}
        if where is not None:
            payload["where"] = where
        if order_by:
            payload["orderBy"] = {order_by: order or "asc"}
        if limit is not None:
            payload["limit"] = limit
        if offset is not None:
            payload["offset"] = offset
        inc = normalize_include(include)
        if inc is not None:
            payload["include"] = inc

        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/query",
            method="POST",
            json_body=payload,
        )
        return unwrap_rows(response)

    def create(self, data: dict[str, Any] | list[dict[str, Any]]) -> Any:
        """Insert one record (or a batch of records) and return the inserted row(s)."""
        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/insert",
            method="POST",
            json_body={"table": self._table, "data": data},
        )
        return unwrap_row_or_rows(response)

    def get(
        self,
        record_id: str,
        *,
        include: IncludeInput | None = None,
        **extra: Any,
    ) -> dict[str, Any] | None:
        """Fetch a single record by `id`, or None if not found."""
        if extra:
            refuse_unknown_options("get()", extra, _GET_OPTIONS)

        payload: dict[str, Any] = {
            "table": self._table,
            "where": {"id": record_id},
            "limit": 1,
        }
        inc = normalize_include(include)
        if inc is not None:
            payload["include"] = inc

        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/query",
            method="POST",
            json_body=payload,
        )
        rows = unwrap_rows(response)
        return rows[0] if rows else None

    def update(self, record_id: str, data: dict[str, Any]) -> Any:
        """Update a single record by `id` and return the updated row."""
        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/update",
            method="POST",
            json_body={"table": self._table, "data": data, "where": {"id": record_id}},
        )
        return unwrap_row_or_rows(response)

    def delete(self, record_id: str) -> dict[str, Any]:
        """Delete a single record by `id`."""
        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/delete",
            method="POST",
            json_body={"table": self._table, "where": {"id": record_id}},
        )
        return unwrap_result(response)

    def count(self, where: dict[str, Any] | None = None) -> int:
        """Count matching records."""
        payload: dict[str, Any] = {"table": self._table, "limit": 1}
        if where is not None:
            payload["where"] = where

        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/query",
            method="POST",
            json_body=payload,
        )
        if isinstance(response, dict):
            if isinstance(response.get("count"), int):
                return response["count"]
            data = response.get("data")
            if isinstance(data, dict) and isinstance(data.get("count"), int):
                return data["count"]
            if isinstance(data, list) and data and isinstance(data[0], dict) and "count" in data[0]:
                return int(data[0]["count"])
        return 0

    def page(
        self,
        *,
        where: dict[str, Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        order_by: str | None = None,
        order: str | None = None,
        include: IncludeInput | None = None,
        page: int | None = None,
        cursor: str | None = None,
        cursor_column: str | None = None,
    ) -> TablePage:
        """Return one page of records with `total`, `hasMore`, and `nextCursor` metadata."""
        payload: dict[str, Any] = {"table": self._table}
        if where is not None:
            payload["where"] = where
        if order_by:
            payload["orderBy"] = {order_by: order or "asc"}
        if limit is not None:
            payload["limit"] = limit
        if offset is not None:
            payload["offset"] = offset
        if page is not None:
            payload["page"] = page
        if cursor is not None:
            payload["cursor"] = cursor
        if cursor_column is not None:
            payload["cursorColumn"] = cursor_column
        inc = normalize_include(include)
        if inc is not None:
            payload["include"] = inc

        response = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/database/query",
            method="POST",
            json_body=payload,
        )
        data = unwrap_rows(response)
        meta = response.get("meta") if isinstance(response, dict) and isinstance(response.get("meta"), dict) else {}

        result: TablePage = {
            "data": data,
            "total": meta["total"] if isinstance(meta.get("total"), int) else len(data),
            "hasMore": meta.get("hasMore") is True,
            "limit": meta["limit"] if isinstance(meta.get("limit"), int) else len(data),
            "nextCursor": meta["nextCursor"] if isinstance(meta.get("nextCursor"), str) else None,
        }
        if isinstance(meta.get("page"), int):
            result["page"] = meta["page"]
        return result

    def list_all(
        self,
        *,
        where: dict[str, Any] | None = None,
        include: IncludeInput | None = None,
        cursor_column: str = "id",
        max: int = LIST_ALL_MAX,
    ) -> list[dict[str, Any]]:
        """Read every matching record page-by-page using cursor pagination."""
        rows: list[dict[str, Any]] = []
        current_cursor: str | None = None

        while True:
            page_result = self.page(
                where=where,
                include=include,
                order_by=cursor_column,
                limit=LIST_ALL_PAGE,
                cursor=current_cursor,
                cursor_column=cursor_column,
            )
            if page_result["total"] > max or len(rows) + len(page_result["data"]) > max:
                seen = builtins_max(page_result["total"], len(rows) + len(page_result["data"]))
                raise BackenlyError(
                    f'{seen} records of "{self._table}" match, more than list_all() '
                    f"returns at once ({max}). Filter with where, pass a larger max, or read page by page with page().",
                    "RESULT_TOO_LARGE",
                )
            rows.extend(page_result["data"])
            if not page_result["hasMore"]:
                return rows
            next_cursor = page_result["nextCursor"]
            if not next_cursor:
                raise BackenlyError(
                    f'list_all() read {len(rows)} records of "{self._table}" and could not go on: '
                    f'the server did not say where the next page starts. "{cursor_column}" must be a '
                    "column whose values are unique and never empty, such as id.",
                    "PAGING_UNAVAILABLE",
                )
            current_cursor = next_cursor

    def query(self) -> QueryBuilder:
        """Return a fluent QueryBuilder for complex queries and ranged mutations."""
        return QueryBuilder(self._client, self._table)

    def subscribe(self, callback: RealtimeCallback) -> Unsubscribe:
        """Subscribe to live insert/update/delete events on this table."""
        return self._client.realtime.subscribe(self._table, callback)


builtins_max = max


class QueryBuilder:
    """Fluent chainable query builder for `/database/*` endpoints."""

    def __init__(self, client: BackenlyClient, table: str) -> None:
        self._client = client
        self._table = table
        self._select_columns: list[str] | None = None
        self._filters: list[QueryFilter] = []
        self._include_spec: dict[str, Any] | None = None
        self._limit_count: int | None = None
        self._offset_count: int = 0
        self._order_by_column: str | None = None
        self._order_direction: str = "asc"
        self._operation: str = "select"
        self._insert_data: Any = None
        self._update_data: Any = None

    def select(self, columns: str = "*") -> QueryBuilder:
        if columns == "*":
            self._select_columns = None
        else:
            cols = [c.strip() for c in columns.split(",") if c.strip()]
            self._select_columns = cols or None
        self._operation = "select"
        return self

    def insert(self, data: dict[str, Any] | list[dict[str, Any]]) -> QueryBuilder:
        self._operation = "insert"
        self._insert_data = data
        return self

    def update(self, data: dict[str, Any]) -> QueryBuilder:
        self._operation = "update"
        self._update_data = data
        return self

    def delete(self) -> QueryBuilder:
        self._operation = "delete"
        return self

    def eq(self, column: str, value: Any) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "eq", value))
        return self

    def neq(self, column: str, value: Any) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "neq", value))
        return self

    def gt(self, column: str, value: Any) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "gt", value))
        return self

    def gte(self, column: str, value: Any) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "gte", value))
        return self

    def lt(self, column: str, value: Any) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "lt", value))
        return self

    def lte(self, column: str, value: Any) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "lte", value))
        return self

    def like(self, column: str, pattern: str) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "like", pattern))
        return self

    def ilike(self, column: str, pattern: str) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "ilike", pattern))
        return self

    def in_(self, column: str, values: list[Any] | tuple[Any, ...]) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "in", list(values)))
        return self

    def is_null(self, column: str) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "isNull", None))
        return self

    def is_not_null(self, column: str) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "isNotNull", None))
        return self

    def search(self, column: str, term: str) -> QueryBuilder:
        self._filters.append(QueryFilter(column, "ilike", f"%{term}%"))
        return self

    def include(self, *relations: IncludeInput) -> QueryBuilder:
        for rel in relations:
            spec = normalize_include(rel)
            if spec:
                self._include_spec = {**(self._include_spec or {}), **spec}
        return self

    def limit(self, count: int) -> QueryBuilder:
        self._limit_count = count
        return self

    def offset(self, count: int) -> QueryBuilder:
        self._offset_count = count
        return self

    def order(self, column: str, *, ascending: bool = True) -> QueryBuilder:
        self._order_by_column = column
        self._order_direction = "asc" if ascending else "desc"
        return self

    def _build_payload(self) -> tuple[str, dict[str, Any]]:
        project_id = self._client.project_id
        if self._operation == "select":
            payload: dict[str, Any] = {"table": self._table, "offset": self._offset_count}
            if self._select_columns is not None:
                payload["select"] = self._select_columns
            where = build_where_clause(self._filters)
            if where is not None:
                payload["where"] = where
            if self._order_by_column:
                payload["orderBy"] = {self._order_by_column: self._order_direction}
            if self._limit_count is not None:
                payload["limit"] = self._limit_count
            if self._include_spec is not None:
                payload["include"] = self._include_spec
            return f"/api/v1/{project_id}/database/query", payload

        if self._operation == "insert":
            return f"/api/v1/{project_id}/database/insert", {
                "table": self._table,
                "data": self._insert_data,
            }

        if self._operation == "update":
            payload = {"table": self._table, "data": self._update_data}
            where = build_where_clause(self._filters)
            if where is not None:
                payload["where"] = where
            return f"/api/v1/{project_id}/database/update", payload

        if self._operation == "delete":
            payload = {"table": self._table}
            where = build_where_clause(self._filters)
            if where is not None:
                payload["where"] = where
            return f"/api/v1/{project_id}/database/delete", payload

        raise BackenlyError(f"Invalid query operation: {self._operation}", "VALIDATION_ERROR")

    def execute(self) -> dict[str, Any]:
        """Execute the query and return the route's inner result (`{ data, count }`, etc.)."""
        endpoint, payload = self._build_payload()
        response = self._client._transport.request_json(endpoint, method="POST", json_body=payload)
        return unwrap_result(response)
