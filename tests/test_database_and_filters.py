"""Tests for TableClient, QueryBuilder, filter validation, and pagination."""

from __future__ import annotations

import json
import math
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from backenly import BackenlyError, create_client
from backenly._utils import QueryFilter, build_where_clause


class _DBState:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.pages: list[dict[str, Any]] = []


def _start_db_server(state: _DBState) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: Any) -> None:
            pass

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode())
            state.calls.append((self.path, body))

            if self.path == "/api/v1/p1/database/query":
                if state.pages and body.get("cursor") is not None or (state.pages and body.get("cursorColumn") == "id"):
                    cursor = body.get("cursor")
                    idx = 0 if cursor is None else int(cursor.split("_")[1])
                    resp = state.pages[idx]
                else:
                    resp = {"data": {"data": [{"id": "n1", "title": "Hello"}], "count": 1}}
            elif self.path == "/api/v1/p1/database/insert":
                resp = {"data": {"data": {"id": "n2", **body["data"]}}}
            elif self.path == "/api/v1/p1/database/update":
                resp = {"data": {"data": {"id": "n2", **body["data"]}, "updated": 1}}
            elif self.path == "/api/v1/p1/database/delete":
                resp = {"data": {"success": True, "deleted": 1}}
            else:
                resp = {"error": "not found"}

            raw = json.dumps(resp).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_port}"


class TestDatabaseAndFilters(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _DBState()
        self.srv, self.url = _start_db_server(self.state)
        self.client = create_client("p1", api_key="k1", api_url=self.url)

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()

    def test_table_client_crud_and_unknown_option_rejection(self) -> None:
        rows = self.client.posts.list(where={"published": True}, order_by="createdAt", order="desc", include=["author"])
        self.assertEqual(rows, [{"id": "n1", "title": "Hello"}])
        _, payload = self.state.calls[-1]
        self.assertEqual(payload["orderBy"], {"createdAt": "desc"})
        self.assertEqual(payload["include"], {"author": True})

        with self.assertRaises(BackenlyError) as ctx:
            self.client.posts.list(filter={"published": True})
        self.assertEqual(ctx.exception.code, "VALIDATION_ERROR")

        created = self.client.posts.create({"title": "New"})
        self.assertEqual(created["id"], "n2")

        fetched = self.client.posts.get("n1", include="comments")
        self.assertEqual(fetched["id"], "n1")

        updated = self.client.posts.update("n2", {"title": "Edited"})
        self.assertEqual(updated["title"], "Edited")

        deleted = self.client.posts.delete("n2")
        self.assertTrue(deleted["success"])
        self.assertEqual(self.client.posts.count(), 1)

    def test_page_and_list_all_cursor_paging(self) -> None:
        self.state.pages = [
            {
                "data": {"data": [{"id": "1"}, {"id": "2"}], "count": 3},
                "meta": {"total": 3, "hasMore": True, "limit": 2, "page": 1, "nextCursor": "c_1"},
            },
            {
                "data": {"data": [{"id": "3"}], "count": 3},
                "meta": {"total": 3, "hasMore": False, "limit": 2, "page": 2, "nextCursor": None},
            },
        ]
        all_rows = self.client.table("posts").list_all()
        self.assertEqual([r["id"] for r in all_rows], ["1", "2", "3"])

        with self.assertRaises(BackenlyError) as ctx:
            self.client.table("posts").list_all(max=2)
        self.assertEqual(ctx.exception.code, "RESULT_TOO_LARGE")

    def test_query_builder_and_where_validation(self) -> None:
        res = (
            self.client.from_("posts")
            .select("id, title")
            .gte("age", 18)
            .lt("age", 65)
            .ilike("name", "ada")
            .in_("role", ("admin", "staff"))
            .is_not_null("verifiedAt")
            .order("createdAt", ascending=False)
            .limit(10)
            .execute()
        )
        self.assertEqual(res["data"], [{"id": "n1", "title": "Hello"}])
        _, payload = self.state.calls[-1]
        self.assertEqual(
            payload["where"],
            {
                "age": {"gte": 18, "lt": 65},
                "name": {"contains": "ada", "mode": "insensitive"},
                "role": {"in": ["admin", "staff"]},
                "verifiedAt": {"not": None},
            },
        )
        self.assertEqual(payload["select"], ["id", "title"])
        self.assertEqual(payload["orderBy"], {"createdAt": "desc"})

        # Conflicting filters and NaN are rejected before sending
        with self.assertRaises(BackenlyError):
            build_where_clause([QueryFilter("x", "eq", 1), QueryFilter("x", "gt", 0)])
        with self.assertRaises(BackenlyError):
            build_where_clause([QueryFilter("x", "gt", 1), QueryFilter("x", "gt", 2)])
        with self.assertRaises(BackenlyError):
            build_where_clause([QueryFilter("x", "eq", math.nan)])


if __name__ == "__main__":
    unittest.main()
