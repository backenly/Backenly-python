"""Tests for Realtime SSE streaming, ticket minting, fatal errors, and Presence."""

from __future__ import annotations

import json
import threading
import time
import unittest
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from backenly import BackenlyError, create_client
from backenly.presence import PresenceModule


class _RealtimeState:
    def __init__(self) -> None:
        self.sse_paths: list[str] = []
        self.tickets_minted = 0
        self.presence_posts: list[dict[str, Any]] = []
        self.presence_deletes: list[str] = []
        self.send_fatal_on_connect = False
        self.refuse_presence_with_403 = False


def _start_realtime_server(state: _RealtimeState) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: Any) -> None:
            pass

        def _send_json(self, status: int, body: Any) -> None:
            raw = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path.startswith("/api/v1/p1/realtime"):
                state.sse_paths.append(self.path)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "close")
                self.end_headers()

                if state.send_fatal_on_connect:
                    frame = {"type": "error", "code": "PLAN_LIMIT_EXCEEDED", "message": "Plan limit reached"}
                    self.wfile.write(f"data: {json.dumps(frame)}\n\n".encode())
                    self.wfile.flush()
                    return

                frames = [
                    {"type": "connected", "projectId": "p1", "channel": "ch1"},
                    {"type": "insert", "table": "messages", "data": {"id": "m1", "text": "hi"}},
                    {"type": "broadcast", "channel": "typing", "payload": {"userId": "u1"}},
                    {"type": "presence", "event": "join", "userId": "u1", "metadata": {"name": "Ada"}},
                ]
                for frame in frames:
                    self.wfile.write(f"data: {json.dumps(frame)}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(0.02)

                # Keep stream open briefly so client can close cleanly
                for _ in range(20):
                    try:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        time.sleep(0.05)
                    except OSError:
                        break
                return

            if self.path == "/api/v1/p1/presence":
                self._send_json(200, {"users": [{"userId": "u1", "metadata": {"name": "Ada"}}]})
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            body = json.loads(raw.decode()) if raw else {}

            if self.path == "/api/v1/p1/realtime/ticket":
                state.tickets_minted += 1
                self._send_json(200, {"ticket": f"tkt_{state.tickets_minted}"})
                return
            if self.path == "/api/v1/p1/presence":
                if state.refuse_presence_with_403:
                    self._send_json(403, {"error": {"code": "PRESENCE_IDENTITY_MISMATCH", "message": "not you"}})
                    return
                state.presence_posts.append(body)
                self._send_json(200, {"ok": True})
                return
            self._send_json(404, {"error": "unknown"})

        def do_DELETE(self) -> None:
            if self.path.startswith("/api/v1/p1/presence"):
                state.presence_deletes.append(self.path)
                self._send_json(200, {"ok": True})
                return
            self._send_json(404, {"error": "unknown"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_port}"


class TestRealtimeAndPresence(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _RealtimeState()
        self.srv, self.url = _start_realtime_server(self.state)

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()

    def test_sse_dispatch_ticket_and_filter_upgrade(self) -> None:
        client = create_client("p1", api_key="k1", api_url=self.url)
        db_events: list[dict[str, Any]] = []
        bc_events: list[dict[str, Any]] = []
        pres_events: list[dict[str, Any]] = []
        got_insert = threading.Event()
        got_broadcast = threading.Event()

        def on_db(evt: dict[str, Any]) -> None:
            db_events.append(evt)
            if evt.get("type") == "insert":
                got_insert.set()

        def on_bc(payload: dict[str, Any], _evt: dict[str, Any]) -> None:
            bc_events.append(payload)
            got_broadcast.set()

        unsub_db = client.messages.subscribe(on_db)
        self.assertTrue(got_insert.wait(timeout=3.0))
        self.assertTrue(any("table=messages" in p and "ticket=tkt_" in p for p in self.state.sse_paths))

        # Adding broadcast upgrades stream to unfiltered
        unsub_bc = client.on_broadcast("typing", on_bc)
        unsub_pres = client.presence.subscribe(lambda e: pres_events.append(e))
        self.assertTrue(got_broadcast.wait(timeout=3.0))
        self.assertTrue(any("table=messages" not in p for p in self.state.sse_paths[1:]))

        unsub_db()
        unsub_bc()
        unsub_pres()
        client.close()

    def test_fatal_stream_error_stops_reconnecting(self) -> None:
        self.state.send_fatal_on_connect = True
        client = create_client("p1", api_key="k1", api_url=self.url)
        status_events: list[dict[str, Any]] = []
        done = threading.Event()

        def on_status(evt: dict[str, Any]) -> None:
            status_events.append(evt)
            if evt.get("type") == "error":
                done.set()

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            client.realtime.on_status(on_status)
            unsub = client.messages.subscribe(lambda _e: None)
            self.assertTrue(done.wait(timeout=3.0))
            time.sleep(0.2)
            unsub()
            client.close()

        self.assertEqual(len(self.state.sse_paths), 1)
        self.assertEqual(status_events[0]["code"], "PLAN_LIMIT_EXCEEDED")

    def test_presence_join_heartbeat_refusal_and_leave(self) -> None:
        client = create_client("p1", api_key="k1", api_url=self.url)
        presence = PresenceModule(client, heartbeat_interval=0.05)
        presence.join("u1", {"name": "Ada"})
        time.sleep(0.14)
        self.assertGreaterEqual(len(self.state.presence_posts), 2)

        presence.update({"status": "coding"})
        self.assertEqual(self.state.presence_posts[-1]["metadata"]["status"], "coding")

        online = presence.list()
        self.assertEqual(online[0]["userId"], "u1")

        # 403 on heartbeat stops announcing
        self.state.refuse_presence_with_403 = True
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            time.sleep(0.15)
        self.assertIsNone(presence._user_id)

        # Direct refusal on join raises and clears state
        with self.assertRaises(BackenlyError) as ctx:
            presence.join("u2")
        self.assertEqual(ctx.exception.status, 403)

        self.state.refuse_presence_with_403 = False
        presence.join("u1")
        presence.leave()
        self.assertTrue(any("userId=u1" in p for p in self.state.presence_deletes))
        client.close()


if __name__ == "__main__":
    unittest.main()
