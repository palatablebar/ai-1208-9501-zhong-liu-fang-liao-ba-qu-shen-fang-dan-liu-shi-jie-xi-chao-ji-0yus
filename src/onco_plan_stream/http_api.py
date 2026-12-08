from __future__ import annotations

import base64
import json
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from onco_plan_stream.beam_chunk_intake.contracts import (
    BackpressureOverflowError,
    GlobalBudgetExceededError,
    SessionFrozenError,
)
from onco_plan_stream.coordinator import OncoPlanReviewCoordinator
from onco_plan_stream.review_ledger_wal.contracts import (
    OptimisticLockError,
    ProtocolNotFoundError,
    SessionNotFoundError,
)

ROUTE_MANIFEST: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "description": "Service and WAL health probe"},
    {"method": "GET", "path": "/routes", "description": "List available API routes"},
    {"method": "GET", "path": "/api/v1/protocols", "description": "List dosimetry protocols and active version"},
    {"method": "POST", "path": "/api/v1/protocols", "description": "Publish, activate, or rollback a protocol version"},
    {"method": "POST", "path": "/api/v1/sessions", "description": "Open a patient radiotherapy review session"},
    {"method": "GET", "path": "/api/v1/sessions/{session_id}", "description": "Inspect session watermarks, commits, and quarantine"},
    {"method": "POST", "path": "/api/v1/sessions/{session_id}/chunks", "description": "Ingest a streaming chunk into a review session"},
    {"method": "POST", "path": "/api/v1/sessions/{session_id}/cancel", "description": "Cancel a session and freeze open half-frames"},
    {"method": "GET", "path": "/api/v1/quarantine", "description": "Query quarantined malformed or overdose frames"},
)


class _OncoHttpServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        coordinator: OncoPlanReviewCoordinator,
    ) -> None:
        self.coordinator = coordinator
        super().__init__(server_address, OncoRequestHandler)


class OncoRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    @property
    def coordinator(self) -> OncoPlanReviewCoordinator:
        return self.server.coordinator  # type: ignore[attr-defined]

    def _send_json(self, status: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        if length > 2_097_152:
            raise ValueError("request body exceeds 2 MiB limit")
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("request JSON body must be an object")
        return data

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = urllib.parse.parse_qs(parsed.query)
        try:
            if path == "/healthz":
                self._send_json(HTTPStatus.OK, self.coordinator.health())
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"ok": True, "routes": list(ROUTE_MANIFEST)})
                return
            if path == "/api/v1/protocols":
                self._send_json(HTTPStatus.OK, self.coordinator.list_protocols())
                return
            if path == "/api/v1/quarantine":
                sid = query.get("session_id", [None])[0]
                limit = int(query.get("limit", ["100"])[0])
                self._send_json(HTTPStatus.OK, self.coordinator.list_quarantine(session_id=sid, limit=limit))
                return
            if path.startswith("/api/v1/sessions/"):
                session_id = urllib.parse.unquote(path[len("/api/v1/sessions/") :])
                if session_id and "/" not in session_id:
                    self._send_json(HTTPStatus.OK, self.coordinator.get_session_overview(session_id))
                    return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"route not found: {path}"})
        except SessionNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            payload = self._read_json_body()
            if path == "/api/v1/protocols":
                result = self.coordinator.publish_or_switch_protocol(payload)
                self._send_json(HTTPStatus.OK, result)
                return
            if path == "/api/v1/sessions":
                patient_mrn = str(payload.get("patient_mrn", "")).strip()
                plan_uid = str(payload.get("plan_uid", "")).strip()
                if not patient_mrn or not plan_uid:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": "patient_mrn and plan_uid are required"},
                    )
                    return
                max_buf = payload.get("max_buffer_bytes")
                result = self.coordinator.open_session(
                    patient_mrn=patient_mrn,
                    plan_uid=plan_uid,
                    protocol_version=payload.get("protocol_version"),
                    session_id=payload.get("session_id"),
                    max_buffer_bytes=int(max_buf) if max_buf is not None else None,
                )
                self._send_json(HTTPStatus.CREATED, result)
                return
            if path.startswith("/api/v1/sessions/") and path.endswith("/chunks"):
                middle = path[len("/api/v1/sessions/") : -len("/chunks")]
                session_id = urllib.parse.unquote(middle)
                if "chunk_b64" in payload and payload["chunk_b64"] is not None:
                    raw_chunk = base64.b64decode(str(payload["chunk_b64"]))
                else:
                    raw_chunk = str(payload.get("chunk_text", "")).encode("utf-8")
                expected_rev = payload.get("expected_lock_rev")
                result = self.coordinator.feed_chunk(
                    session_id=session_id,
                    chunk=raw_chunk,
                    eof=bool(payload.get("eof", False)),
                    idempotency_prefix=str(payload.get("idempotency_prefix", "")),
                    expected_lock_rev=int(expected_rev) if expected_rev is not None else None,
                )
                self._send_json(HTTPStatus.OK, result)
                return
            if path.startswith("/api/v1/sessions/") and path.endswith("/cancel"):
                middle = path[len("/api/v1/sessions/") : -len("/cancel")]
                session_id = urllib.parse.unquote(middle)
                reason = str(payload.get("reason", "api_cancel"))
                result = self.coordinator.cancel_session(session_id, reason=reason)
                self._send_json(HTTPStatus.OK, result)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"route not found: {path}"})
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
        except (ProtocolNotFoundError, SessionNotFoundError) as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
        except (OptimisticLockError, SessionFrozenError) as exc:
            self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": str(exc)})
        except (BackpressureOverflowError, GlobalBudgetExceededError) as exc:
            self._send_json(HTTPStatus.TOO_MANY_REQUESTS, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})


def create_http_server(
    host: str,
    port: int,
    coordinator: OncoPlanReviewCoordinator,
) -> _OncoHttpServer:
    return _OncoHttpServer((host, port), coordinator)
