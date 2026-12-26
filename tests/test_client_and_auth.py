"""Tests for BackenlyClient bootstrap, token refresh, auth, admin auth, and RPC."""

from __future__ import annotations

import base64
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from backenly import BackenlyError, FileTokenStorage, create_client
from backenly.errors import path_segment


def _make_jwt(claims: dict[str, Any]) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').decode().rstrip("=")
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"{header}.{payload}.sig"


class _State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requests: list[tuple[str, str, dict[str, str], Any]] = []
        self.bootstrap_calls = 0
        self.refresh_calls = 0
        self.expired_once = True


def _start_server(state: _State) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: Any) -> None:
            pass

        def _read_json(self) -> Any:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            return json.loads(raw.decode()) if raw else None

        def _send_json(self, status: int, body: Any) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _record(self, method: str, body: Any) -> dict[str, str]:
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            with state.lock:
                state.requests.append((method, self.path, hdrs, body))
            return hdrs

        def do_GET(self) -> None:
            hdrs = self._record("GET", None)
            if self.path == "/api/v1/proj_1/bootstrap":
                with state.lock:
                    state.bootstrap_calls += 1
                self._send_json(200, {"data": {"anonKey": "anon_boot_key"}})
                return
            if self.path == "/api/v1/proj_1/auth/sessions":
                self._send_json(200, {"data": {"sessions": [{"id": "sess_1", "current": True}]}})
                return
            if self.path.startswith("/api/v1/proj_1/auth/admin/users?"):
                self._send_json(200, {"data": {"users": [{"id": "u1"}], "page": 1, "perPage": 10, "total": 1}})
                return
            if self.path == "/api/v1/proj_1/auth/admin/users/u1":
                self._send_json(200, {"data": {"user": {"id": "u1", "email": "a@b.c"}}})
                return
            if self.path == "/api/v1/proj_1/auth/admin/users/u1/sessions":
                self._send_json(200, {"data": {"sessions": [{"id": "s1"}]}})
                return
            if self.path.startswith("/api/v1/proj_1/rpc/open_slots?"):
                self._send_json(200, [{"id": "slot_1"}])
                return
            self._send_json(404, {"error": {"code": "NOT_FOUND", "message": "not found", "headers": hdrs}})

        def do_POST(self) -> None:
            body = self._read_json()
            hdrs = self._record("POST", body)
            if self.path == "/api/v1/proj_1/auth/signup":
                tok = _make_jwt({"userId": "u1", "email": body["email"], "name": body.get("name"), "session_id": "sess_1"})
                self._send_json(200, {"data": {"token": tok, "user": {"id": "u1", "email": body["email"]}}})
                return
            if self.path == "/api/v1/proj_1/auth/signin":
                tok = _make_jwt({"userId": "u1", "email": body["email"], "session_id": "sess_1"})
                self._send_json(200, {"data": {"token": tok, "user": {"id": "u1", "email": body["email"]}}})
                return
            if self.path == "/api/v1/proj_1/auth/refresh-token":
                with state.lock:
                    state.refresh_calls += 1
                new_tok = _make_jwt({"userId": "u1", "email": "a@b.c", "session_id": "sess_2"})
                self._send_json(200, {"data": {"token": new_tok, "user": {"id": "u1", "email": "a@b.c"}}})
                return
            if self.path == "/api/v1/proj_1/auth/logout":
                if body.get("scope") in ("others", "global"):
                    self._send_json(500, {"error": {"code": "LOGOUT_FAILED", "message": "boom"}})
                else:
                    self._send_json(500, {"error": {"code": "LOGOUT_FAILED", "message": "ignored for local"}})
                return
            if self.path == "/api/v1/proj_1/auth/otp":
                self._send_json(200, {"data": {"message": "sent"}})
                return
            if self.path == "/api/v1/proj_1/auth/otp/verify":
                tok = _make_jwt({"userId": "u1", "email": body["email"]})
                self._send_json(200, {"data": {"token": tok, "user": {"id": "u1", "email": body["email"]}}})
                return
            if self.path == "/api/v1/proj_1/database/query":
                if hdrs.get("x-user-token") == "expired_tok":
                    self._send_json(401, {"error": {"code": "USER_TOKEN_EXPIRED", "message": "expired"}})
                    return
                if hdrs.get("x-user-token") == "invalid_tok":
                    self._send_json(401, {"error": {"code": "INVALID_USER_TOKEN", "message": "bad token"}})
                    return
                self._send_json(200, {"data": {"data": [{"id": "1"}], "count": 1}})
                return
            if self.path == "/api/v1/proj_1/auth/admin/users":
                self._send_json(200, {"data": {"user": {"id": "u_new", "email": body["email"]}}})
                return
            if self.path == "/api/v1/proj_1/rpc/reserve_slot":
                self._send_json(200, {"reserved": True, "slot": body["p_slot_id"]})
                return
            if self.path == "/api/v1/proj_1/rpc/fail_fn":
                self._send_json(400, {"message": "slot taken", "code": "P0001", "hint": "pick another"})
                return
            if self.path == "/api/v1/proj_1/broadcast":
                self._send_json(200, {"ok": True})
                return
            self._send_json(404, {"error": "unknown"})

        def do_PATCH(self) -> None:
            body = self._read_json()
            self._record("PATCH", body)
            if self.path == "/api/v1/proj_1/auth/admin/users/u1":
                self._send_json(200, {"data": {"user": {"id": "u1", "blocked": body.get("blocked")}}})
                return
            self._send_json(404, {"error": "unknown"})

        def do_DELETE(self) -> None:
            self._record("DELETE", None)
            if self.path == "/api/v1/proj_1/auth/sessions/sess_1":
                self._send_json(200, {"data": {"revoked": True}})
                return
            if self.path == "/api/v1/proj_1/auth/admin/users/u1/sessions":
                self._send_json(200, {"data": {"revoked": 3}})
                return
            if self.path == "/api/v1/proj_1/auth/admin/users/u1":
                self._send_json(200, {"data": {"id": "u1", "deleted": True}})
                return
            self._send_json(404, {"error": "unknown"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_port}"


class TestClientAndAuth(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _State()
        self.srv, self.url = _start_server(self.state)

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()

    def test_bootstrap_and_two_header_scheme(self) -> None:
        client = create_client("proj_1", api_url=self.url)
        # Concurrent calls without api_key trigger only one bootstrap
        results: list[Any] = []
        threads = [threading.Thread(target=lambda: results.append(client.posts.list())) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(results), 4)
        self.assertEqual(self.state.bootstrap_calls, 1)

        client.auth.sign_in("ada@example.com", "secret123")
        user = client.auth.get_user()
        self.assertIsNotNone(user)
        self.assertEqual(user["id"], "u1")

        client.posts.list()
        _, path, hdrs, _ = self.state.requests[-1]
        self.assertEqual(path, "/api/v1/proj_1/database/query")
        self.assertEqual(hdrs.get("x-api-key"), "anon_boot_key")
        self.assertIn("x-user-token", hdrs)
        self.assertNotIn("authorization", hdrs)

    def test_token_refresh_on_401_and_invalid_token_clear(self) -> None:
        client = create_client("proj_1", api_key="key_1", api_url=self.url)
        client.set_user_token("expired_tok")

        rows = client.posts.list()
        self.assertEqual(rows, [{"id": "1"}])
        self.assertEqual(self.state.refresh_calls, 1)
        self.assertNotEqual(client.get_user_token(), "expired_tok")

        # Invalid token is cleared and retried signed out
        client.set_user_token("invalid_tok")
        rows = client.posts.list()
        self.assertEqual(rows, [{"id": "1"}])
        self.assertIsNone(client.get_user_token())

    def test_auth_flows_sessions_and_file_storage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = FileTokenStorage(Path(tmp) / "token.txt")
            client = create_client("proj_1", api_key="key_1", api_url=self.url, token_storage=store)

            res = client.auth.sign_up("ada@example.com", "secret123", name="Ada")
            self.assertIn("token", res)
            self.assertEqual(store.get(), res["token"])

            # Revoking current session clears stored token
            sessions = client.auth.list_sessions()
            self.assertEqual(sessions[0]["id"], "sess_1")
            client.auth.revoke_session("sess_1")
            self.assertIsNone(store.get())

            # OTP verify sets token
            client.auth.request_email_code("ada@example.com", create_user=False)
            otp_res = client.auth.verify_email_code("ada@example.com", "123456")
            self.assertEqual(store.get(), otp_res["token"])

            # Local logout swallows error and clears token; global logout raises and clears token
            client.auth.logout()
            self.assertIsNone(store.get())

            client.set_user_token("tok_2")
            with self.assertRaises(BackenlyError) as ctx:
                client.auth.logout(scope="global")
            self.assertEqual(ctx.exception.code, "LOGOUT_FAILED")
            self.assertIsNone(store.get())

            # OAuth URL helper
            oauth_url = client.auth.oauth_authorize_url("github", "https://app.test/cb")
            self.assertIn("/api/v1/proj_1/auth/github?redirect_to=https%3A%2F%2Fapp.test%2Fcb", oauth_url)

    def test_admin_auth_and_rpc(self) -> None:
        admin = create_client("proj_1", api_key="sk_live_1", api_url=self.url)
        created = admin.auth.admin.create_user("staff@example.com", role="staff", email_verified=True)
        self.assertEqual(created["id"], "u_new")
        listed = admin.auth.admin.list_users(page=1, per_page=10)
        self.assertEqual(listed["total"], 1)
        fetched = admin.auth.admin.get_user("u1")
        self.assertEqual(fetched["email"], "a@b.c")
        updated = admin.auth.admin.update_user("u1", blocked=True)
        self.assertTrue(updated["blocked"])
        self.assertEqual(admin.auth.admin.revoke_sessions("u1"), 3)
        self.assertTrue(admin.auth.admin.delete_user("u1")["deleted"])

        # RPC POST, GET, and PostgreSQL error propagation
        self.assertEqual(admin.rpc("reserve_slot", {"p_slot_id": "s1"}), {"reserved": True, "slot": "s1"})
        self.assertEqual(admin.rpc("open_slots", {"day": "2026-12-07"}, get=True), [{"id": "slot_1"}])
        with self.assertRaises(BackenlyError) as ctx:
            admin.rpc("fail_fn", {})
        self.assertEqual(ctx.exception.code, "P0001")
        self.assertEqual(ctx.exception.hint, "pick another")

    def test_path_segment_guards(self) -> None:
        self.assertEqual(path_segment("a/b", "id"), "a%2Fb")
        for bad in ("", ".", "..", 123):
            with self.assertRaises(BackenlyError):
                path_segment(bad, "id")


if __name__ == "__main__":
    unittest.main()
