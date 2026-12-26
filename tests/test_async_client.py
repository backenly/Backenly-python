"""Tests for optional AsyncBackenlyClient (aiohttp)."""

from __future__ import annotations

import asyncio
import json
import unittest
from typing import Any

from aiohttp import web

from backenly import BackenlyError, create_async_client


class TestAsyncClient(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.requests: list[tuple[str, str, dict[str, str]]] = []
        self.refresh_count = 0

        async def handle_bootstrap(_req: web.Request) -> web.Response:
            return web.json_response({"data": {"anonKey": "async_anon"}})

        async def handle_signin(_req: web.Request) -> web.Response:
            return web.json_response({"data": {"token": "tok_a", "user": {"id": "u1", "email": "a@b.c"}}})

        async def handle_refresh(_req: web.Request) -> web.Response:
            self.refresh_count += 1
            return web.json_response({"data": {"token": "tok_fresh", "user": {"id": "u1", "email": "a@b.c"}}})

        async def handle_query(req: web.Request) -> web.Response:
            self.requests.append(("POST", req.path, {k.lower(): v for k, v in req.headers.items()}))
            if req.headers.get("X-User-Token") == "expired":
                return web.json_response({"error": {"code": "USER_TOKEN_EXPIRED", "message": "expired"}}, status=401)
            return web.json_response({"data": {"data": [{"id": "r1", "title": "Async"}], "count": 1}})

        async def handle_insert(req: web.Request) -> web.Response:
            body = await req.json()
            return web.json_response({"data": {"data": {"id": "r2", **body["data"]}}})

        async def handle_upload(req: web.Request) -> web.Response:
            await req.read()
            return web.json_response({"data": {"id": "f_async", "path": "a.txt", "size": 5, "url": "/dl/f_async"}})

        async def handle_ticket(_req: web.Request) -> web.Response:
            return web.json_response({"ticket": "async_tkt"})

        async def handle_sse(req: web.Request) -> web.StreamResponse:
            resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
            await resp.prepare(req)
            await resp.write(b'data: {"type":"connected","projectId":"p1","channel":"c1"}\n\n')
            await resp.write(b'data: {"type":"insert","table":"posts","data":{"id":"r3"}}\n\n')
            await asyncio.sleep(0.05)
            return resp

        app = web.Application()
        app.router.add_get("/api/v1/p1/bootstrap", handle_bootstrap)
        app.router.add_post("/api/v1/p1/auth/signin", handle_signin)
        app.router.add_post("/api/v1/p1/auth/refresh-token", handle_refresh)
        app.router.add_post("/api/v1/p1/database/query", handle_query)
        app.router.add_post("/api/v1/p1/database/insert", handle_insert)
        app.router.add_post("/api/v1/p1/storage/upload", handle_upload)
        app.router.add_post("/api/v1/p1/realtime/ticket", handle_ticket)
        app.router.add_get("/api/v1/p1/realtime", handle_sse)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        self.url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self) -> None:
        await self.runner.cleanup()

    async def test_async_crud_refresh_upload_and_realtime(self) -> None:
        async with create_async_client("p1", api_url=self.url) as client:
            client.set_user_token("expired")
            rows = await client.posts.list()
            self.assertEqual(rows, [{"id": "r1", "title": "Async"}])
            self.assertEqual(self.refresh_count, 1)
            self.assertEqual(client.get_user_token(), "tok_fresh")

            created = await client.posts.create({"title": "New Async"})
            self.assertEqual(created["id"], "r2")

            uploaded = await client.storage.upload(b"hello", "a.txt")
            self.assertEqual(uploaded["url"], f"{self.url}/dl/f_async")

            seen: list[dict[str, Any]] = []
            got_insert = asyncio.Event()

            async def on_evt(evt: dict[str, Any]) -> None:
                seen.append(evt)
                if evt.get("type") == "insert":
                    got_insert.set()

            unsub = client.posts.subscribe(on_evt)
            await asyncio.wait_for(got_insert.wait(), timeout=3.0)
            unsub()
            self.assertEqual(seen[-1]["data"]["id"], "r3")

    async def test_async_unknown_option_raises(self) -> None:
        async with create_async_client("p1", api_key="k1", api_url=self.url) as client:
            with self.assertRaises(BackenlyError):
                await client.posts.list(filter={"a": 1})


if __name__ == "__main__":
    unittest.main()
