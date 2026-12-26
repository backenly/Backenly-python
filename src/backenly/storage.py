"""File storage module for Backenly."""

from __future__ import annotations

import os
import urllib.parse
from typing import IO, TYPE_CHECKING, Any, Literal

from ._utils import (
    build_absolute_url,
    encode_multipart_formdata,
    read_file_input,
    unwrap_result,
)
from .errors import BackenlyError, error_from_response, path_segment
from .types import SignedUpload, SignedUrl, StorageUploadResponse

if TYPE_CHECKING:
    from .client import BackenlyClient


class StorageModule:
    """Upload, download, sign, and delete files in Backenly storage buckets."""

    def __init__(self, client: BackenlyClient) -> None:
        self._client = client

    def _absolute(self, url: Any) -> Any:
        return build_absolute_url(self._client.api_url, url)

    def upload(
        self,
        file: bytes | bytearray | memoryview | str | os.PathLike[str] | IO[bytes],
        path: str | None = None,
        *,
        bucket: str = "default",
        is_public: bool | None = None,
        width: int | None = None,
        height: int | None = None,
        format: Literal["webp", "jpeg", "png"] | None = None,
        quality: int | None = None,
        exact: bool = False,
        checksum_sha256: str | None = None,
        content_type: str | None = None,
    ) -> StorageUploadResponse:
        """Upload bytes, a file path, or a binary stream to a storage bucket."""
        content, target_path, guessed_type = read_file_input(file, path, content_type)
        fields: dict[str, str] = {
            "bucket": bucket or "default",
            "path": target_path,
        }
        if is_public is not None:
            fields["isPublic"] = "true" if is_public else "false"
        if exact:
            fields["exact"] = "true"

        body, multipart_header = encode_multipart_formdata(
            fields,
            file_field="file",
            filename=target_path,
            content=content,
            content_type=guessed_type,
        )

        headers: dict[str, str] = {"Content-Type": multipart_header}
        if checksum_sha256:
            headers["x-amz-checksum-sha256"] = checksum_sha256

        qs: dict[str, str] = {}
        if width is not None:
            qs["width"] = str(width)
        if height is not None:
            qs["height"] = str(height)
        if format is not None:
            qs["format"] = format
        if quality is not None:
            qs["quality"] = str(quality)
        query = f"?{urllib.parse.urlencode(qs)}" if qs else ""

        resp = self._client._transport.raw_request(
            f"/api/v1/{self._client.project_id}/storage/upload{query}",
            method="POST",
            headers=headers,
            body=body,
            default_content_type=None,
        )
        if not resp.ok:
            raise error_from_response(resp.status, resp.body, what="Upload")

        data = unwrap_result(resp.json()) or {}
        result: StorageUploadResponse = {
            "url": self._absolute(data.get("url")),
            "path": data.get("path", ""),
            "size": data.get("size", len(content)),
            "id": data.get("id", ""),
        }
        if "name" in data:
            result["name"] = data["name"]
        if "contentType" in data:
            result["contentType"] = data["contentType"]
        return result

    def delete(self, file_id: str) -> dict[str, bool]:
        """Delete a stored file by its id."""
        resp = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/storage/files/{path_segment(file_id, 'A file id')}",
            method="DELETE",
        )
        data = unwrap_result(resp)
        deleted = data.get("deleted") if isinstance(data, dict) else True
        return {"success": bool(True if deleted is None else deleted)}

    def get_url(self, file_id: str) -> str:
        """Return the serving URL for `file_id`."""
        return f"{self._client.api_url}/api/storage/files/{urllib.parse.quote(file_id, safe='')}/download"

    def create_signed_url(self, file_id: str, expires_in: int | None = None) -> SignedUrl:
        """Create a time-limited signed download URL for `file_id`."""
        query = f"?expiresIn={urllib.parse.quote(str(expires_in), safe='')}" if expires_in is not None else ""
        resp = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/storage/files/{path_segment(file_id, 'A file id')}{query}",
            method="GET",
        )
        data = unwrap_result(resp)
        return {
            "fileId": data["id"],
            "path": data.get("name") or data.get("path", ""),
            "signedUrl": self._absolute(data["url"]),
            "expiresAt": data.get("expiresAt"),
        }

    def create_signed_urls(
        self,
        *,
        file_ids: list[str] | None = None,
        bucket: str | None = None,
        paths: list[str] | None = None,
        expires_in: int | None = None,
    ) -> list[SignedUrl | dict[str, Any]]:
        """Batch-sign up to 100 files by `file_ids` or `{bucket, paths}` (service-role key)."""
        payload: dict[str, Any] = {}
        if file_ids is not None:
            payload["fileIds"] = file_ids
        else:
            if bucket is None or paths is None:
                raise BackenlyError(
                    "Pass either file_ids=[...] or both bucket=... and paths=[...].",
                    "VALIDATION_ERROR",
                    400,
                )
            payload["bucket"] = bucket
            payload["paths"] = paths

        if expires_in is not None:
            payload["expiresIn"] = expires_in

        resp = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/storage/sign",
            method="POST",
            json_body=payload,
        )
        entries = unwrap_result(resp) or []
        return [
            {**entry, "signedUrl": self._absolute(entry["signedUrl"])}
            if isinstance(entry, dict) and "signedUrl" in entry
            else entry
            for entry in entries
        ]

    def create_signed_upload_url(
        self,
        *,
        filename: str,
        content_type: str,
        content_length: int,
        bucket: str = "default",
        path: str | None = None,
        is_public: bool | None = None,
        exact: bool | None = None,
        checksum_sha256: str | None = None,
    ) -> SignedUpload:
        """Create a presigned upload link for uploading large files directly to storage."""
        payload: dict[str, Any] = {
            "bucket": bucket or "default",
            "filename": filename,
            "contentType": content_type,
            "contentLength": content_length,
        }
        if path is not None:
            payload["path"] = path
        if is_public is not None:
            payload["isPublic"] = is_public
        if exact is not None:
            payload["exact"] = exact
        if checksum_sha256 is not None:
            payload["checksumSha256"] = checksum_sha256

        resp = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/storage/signed-upload",
            method="POST",
            json_body=payload,
        )
        return unwrap_result(resp)

    def upload_to_signed_url(
        self,
        signed: SignedUpload,
        file: bytes | bytearray | memoryview | str | os.PathLike[str] | IO[bytes],
        *,
        content_type: str | None = None,
    ) -> StorageUploadResponse:
        """Upload a file to a signed URL returned by `create_signed_upload_url()` and confirm it."""
        if signed.get("method") == "POST":
            fields = signed.get("fields") or {}
            is_public_raw = fields.get("isPublic")
            return self.upload(
                file,
                path=fields.get("path") or signed.get("name"),
                bucket=fields.get("bucket", "default"),
                exact=fields.get("exact") == "true",
                is_public=(is_public_raw == "true") if is_public_raw is not None else None,
                checksum_sha256=fields.get("checksumSha256"),
                content_type=content_type,
            )

        content, _, guessed_type = read_file_input(file, signed.get("name"), content_type)
        put_headers = dict(signed.get("headers") or {})
        put_resp = self._client._transport.send_raw_url(
            signed["uploadUrl"],
            method="PUT",
            headers=put_headers,
            body=content,
        )
        if not put_resp.ok:
            raise BackenlyError(
                f"Upload to the signed link failed with status {put_resp.status}",
                "UPLOAD_FAILED",
                put_resp.status,
            )

        confirm_resp = self._client._transport.request_json(
            f"/api/v1/{self._client.project_id}/storage/confirm-upload",
            method="POST",
            json_body={"fileId": signed["fileId"]},
        )
        data = unwrap_result(confirm_resp) or {}
        result: StorageUploadResponse = {
            "url": self._absolute(data.get("url")),
            "path": data.get("path", ""),
            "size": data.get("size", len(content)),
            "id": data.get("id", signed["fileId"]),
        }
        if "name" in data:
            result["name"] = data["name"]
        if content_type or guessed_type:
            result["contentType"] = content_type or guessed_type
        return result
