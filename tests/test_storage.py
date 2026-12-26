"""Tests for StorageModule multipart upload, signed URLs, and direct upload confirmation."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from backenly import BackenlyError, create_client


class _StorageState:
    def __init__(self) -> None:
        self.last_upload_body: bytes = b""
        self.last_upload_headers: dict[str, str] = {}
        self.last_upload_path: str = ""
        self.put_received: bytes = b""
        self.confirmed_file_id: str | None = None


def _start_storage_server(state: _StorageState) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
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
            if self.path.startswith("/api/v1/p1/storage/files/f_1"):
                self._send_json(
                    200,
                    {"data": {"id": "f_1", "name": "notes/hi.txt", "url": "/signed/f_1", "expiresAt": "2026-12-27T00:00:00Z"}},
                )
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            hdrs = {k.lower(): v for k, v in self.headers.items()}

            if self.path.startswith("/api/v1/p1/storage/upload"):
                state.last_upload_body = raw
                state.last_upload_headers = hdrs
                state.last_upload_path = self.path
                self._send_json(
                    200,
                    {
                        "data": {
                            "id": "f_1",
                            "path": "default/notes/hi.txt",
                            "name": "notes/hi.txt",
                            "size": 5,
                            "url": "/api/storage/files/f_1/download",
                            "contentType": "text/plain",
                        }
                    },
                )
                return

            body = json.loads(raw.decode())
            if self.path == "/api/v1/p1/storage/sign":
                self._send_json(
                    200,
                    {"data": [{"fileId": "f_1", "path": "notes/hi.txt", "signedUrl": "/signed/f_1", "expiresAt": None}]},
                )
                return
            if self.path == "/api/v1/p1/storage/signed-upload":
                self._send_json(
                    200,
                    {
                        "data": {
                            "uploadUrl": f"http://127.0.0.1:{self.server.server_port}/s3-put",
                            "fileId": "f_put",
                            "expiresAt": "2026-12-27T00:00:00Z",
                            "method": "PUT",
                            "maxBytes": 1000,
                            "name": body["filename"],
                            "headers": {"x-amz-acl": "private"},
                        }
                    },
                )
                return
            if self.path == "/api/v1/p1/storage/confirm-upload":
                state.confirmed_file_id = body["fileId"]
                self._send_json(200, {"data": {"id": body["fileId"], "path": "big.bin", "size": 4, "url": "/dl/big.bin"}})
                return
            self._send_json(404, {"error": "unknown"})

        def do_PUT(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            state.put_received = self.rfile.read(length)
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_DELETE(self) -> None:
            if self.path == "/api/v1/p1/storage/files/f_1":
                self._send_json(200, {"data": {"deleted": True}})
                return
            self._send_json(404, {"error": "unknown"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_port}"


class TestStorage(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _StorageState()
        self.srv, self.url = _start_storage_server(self.state)
        self.client = create_client("p1", api_key="k1", api_url=self.url)

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()

    def test_upload_bytes_and_file_path_plus_signed_urls(self) -> None:
        res = self.client.storage.upload(
            b"hello",
            "notes/hi.txt",
            bucket="docs",
            is_public=True,
            exact=True,
            checksum_sha256="abc=",
            format="webp",
            width=400,
        )
        self.assertEqual(res["id"], "f_1")
        self.assertEqual(res["url"], f"{self.url}/api/storage/files/f_1/download")
        self.assertIn("width=400", self.state.last_upload_path)
        self.assertIn("format=webp", self.state.last_upload_path)
        self.assertEqual(self.state.last_upload_headers.get("x-amz-checksum-sha256"), "abc=")
        self.assertIn(b'name="exact"\r\n\r\ntrue', self.state.last_upload_body)
        self.assertIn(b"hello", self.state.last_upload_body)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "sample.txt"
            p.write_bytes(b"from-disk")
            self.client.storage.upload(p)
            self.assertIn(b"from-disk", self.state.last_upload_body)

        signed = self.client.storage.create_signed_url("f_1", 60)
        self.assertEqual(signed["signedUrl"], f"{self.url}/signed/f_1")

        batch = self.client.storage.create_signed_urls(bucket="docs", paths=["notes/hi.txt"], expires_in=60)
        self.assertEqual(batch[0]["signedUrl"], f"{self.url}/signed/f_1")

        self.assertEqual(self.client.storage.get_url("f_1"), f"{self.url}/api/storage/files/f_1/download")
        self.assertTrue(self.client.storage.delete("f_1")["success"])

    def test_presigned_put_upload_and_confirm(self) -> None:
        signed = self.client.storage.create_signed_upload_url(
            filename="big.bin",
            content_type="application/octet-stream",
            content_length=4,
            exact=True,
        )
        stored = self.client.storage.upload_to_signed_url(signed, b"\x01\x02\x03\x04", content_type="application/octet-stream")
        self.assertEqual(self.state.put_received, b"\x01\x02\x03\x04")
        self.assertEqual(self.state.confirmed_file_id, "f_put")
        self.assertEqual(stored["url"], f"{self.url}/dl/big.bin")

        with self.assertRaises(BackenlyError):
            self.client.storage.create_signed_urls(bucket="docs")


if __name__ == "__main__":
    unittest.main()
