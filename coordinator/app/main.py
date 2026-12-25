from fastapi import FastAPI, HTTPException, Request, UploadFile, File, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from urllib.parse import quote, urlparse
import hmac
import httpx
import math
import os
import re
import threading
import time
import uuid
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from fastapi import Depends
from app.database import get_db, SessionLocal
from app.models import FileMetadata, StorageNode, FileReplica, FileChunk, ChunkReplica
import asyncio
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import hashlib
import json
import logging

SERVICE_NAME = "coordinator"
REQUEST_ID_HEADER = "X-Request-ID"
REQUEST_ID_PATTERN = re.compile(r"[a-zA-Z0-9._-]{1,64}")
_CONTROL_CHAR_PATTERN = re.compile(r"[\x00-\x1f\x7f]")
_DSN_CRED_PATTERN = re.compile(r"(postgres(?:ql)?://)[^:@\s]+:[^@\s]+@", re.IGNORECASE)
_SENSITIVE_KEY_NAMES = frozenset({
    "x-internal-token",
    "authorization",
    "cookie",
    "set-cookie",
    "internal_api_token",
    "database_url",
    "password",
    "secret",
    "token",
})
_current_request_id: ContextVar[str | None] = ContextVar("dfs_coord_request_id", default=None)
_configured_secret_for_redaction: str | None = None


def _sanitize_request_id(raw: str | None) -> str:
    if raw is None:
        return uuid.uuid4().hex
    cleaned = raw.strip()
    if REQUEST_ID_PATTERN.fullmatch(cleaned):
        return cleaned
    return uuid.uuid4().hex


def _redact_text(text: str) -> str:
    cleaned = _CONTROL_CHAR_PATTERN.sub(" ", text)
    if _configured_secret_for_redaction:
        cleaned = cleaned.replace(_configured_secret_for_redaction, "[REDACTED]")
    cleaned = _DSN_CRED_PATTERN.sub(r"\1[REDACTED]@", cleaned)
    return cleaned


def _redact_value(key: str, value):
    if key.lower() in _SENSITIVE_KEY_NAMES:
        return "[REDACTED]"
    if isinstance(value, str):
        return _redact_text(value)
    if isinstance(value, dict):
        return {k: _redact_value(str(k), v) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_value(key, item) for item in value]
    return value


@contextmanager
def request_id_scope(request_id: str | None = None):
    rid = _sanitize_request_id(request_id)
    token = _current_request_id.set(rid)
    try:
        yield rid
    finally:
        _current_request_id.reset(token)


class JsonLogFormatter(logging.Formatter):
    """Render structured JSON log lines with secret and control-char redaction."""

    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            "severity": record.levelname,
            "service": getattr(record, "service", self.service_name),
            "event": getattr(record, "event", "log"),
            "message": _redact_text(record.getMessage()),
        }
        request_id = getattr(record, "request_id", None) or _current_request_id.get()
        if request_id:
            payload["request_id"] = _redact_text(str(request_id))
        for field in (
            "file_id",
            "chunk_id",
            "node_id",
            "duration_ms",
            "outcome",
            "error_category",
            "status_code",
            "method",
            "path",
            "size",
        ):
            value = getattr(record, field, None)
            if value is not None:
                payload[field] = _redact_value(field, value)
        extra_fields = getattr(record, "fields", None)
        if isinstance(extra_fields, dict):
            for k, v in extra_fields.items():
                if v is not None:
                    payload[str(k)] = _redact_value(str(k), v)
        if record.exc_info:
            payload["error_type"] = record.exc_info[0].__name__ if record.exc_info[0] else "Exception"
            payload["exception"] = _redact_text(self.formatException(record.exc_info))
        return json.dumps(payload, separators=(",", ":"), ensure_ascii=True)


class _RequestIdFilter(logging.Filter):
    """Capture the active request_id on the LogRecord at emit time."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not getattr(record, "request_id", None):
            rid = _current_request_id.get()
            if rid:
                record.request_id = rid
        return True


def _configure_logger(name: str) -> logging.Logger:
    log = logging.getLogger(name)
    raw_level = os.getenv("LOG_LEVEL", "INFO").strip().upper()
    log.setLevel(getattr(logging, raw_level, logging.INFO))
    log.filters = [f for f in log.filters if not getattr(f, "_dfs_request_id_filter", False)]
    rid_filter = _RequestIdFilter()
    rid_filter._dfs_request_id_filter = True  # type: ignore[attr-defined]
    log.addFilter(rid_filter)
    if not any(getattr(h, "_dfs_json_handler", False) for h in log.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter(SERVICE_NAME))
        handler._dfs_json_handler = True  # type: ignore[attr-defined]
        log.addHandler(handler)
    return log


logger = _configure_logger(__name__)


class CoordinatorMetrics:
    """Thread-safe in-memory counters and timing totals (no external deps)."""

    def __init__(self):
        self._lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        with self._lock:
            self.upload_success = 0
            self.upload_failure = 0
            self.upload_duration_ms_total = 0.0
            self.download_success = 0
            self.download_failure = 0
            self.download_duration_ms_total = 0.0
            self.repair_cycles = 0
            self.repair_failures = 0
            self.repair_duration_ms_total = 0.0
            self.storage_requests_total = 0
            self.storage_requests_failed = 0
            self.storage_request_duration_ms_total = 0.0

    def record_upload(self, success: bool, duration_ms: float) -> None:
        with self._lock:
            if success:
                self.upload_success += 1
            else:
                self.upload_failure += 1
            self.upload_duration_ms_total += duration_ms

    def record_download(self, success: bool, duration_ms: float) -> None:
        with self._lock:
            if success:
                self.download_success += 1
            else:
                self.download_failure += 1
            self.download_duration_ms_total += duration_ms

    def record_repair_cycle(self, failures: int, duration_ms: float) -> None:
        with self._lock:
            self.repair_cycles += 1
            self.repair_failures += failures
            self.repair_duration_ms_total += duration_ms

    def record_storage_request(self, success: bool, duration_ms: float) -> None:
        with self._lock:
            self.storage_requests_total += 1
            if not success:
                self.storage_requests_failed += 1
            self.storage_request_duration_ms_total += duration_ms

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "uploads": {
                    "success": self.upload_success,
                    "failure": self.upload_failure,
                    "total_duration_ms": round(self.upload_duration_ms_total, 2),
                },
                "downloads": {
                    "success": self.download_success,
                    "failure": self.download_failure,
                    "total_duration_ms": round(self.download_duration_ms_total, 2),
                },
                "repair": {
                    "cycles": self.repair_cycles,
                    "failures": self.repair_failures,
                    "total_duration_ms": round(self.repair_duration_ms_total, 2),
                },
                "storage_requests": {
                    "total": self.storage_requests_total,
                    "failures": self.storage_requests_failed,
                    "total_duration_ms": round(self.storage_request_duration_ms_total, 2),
                },
            }


metrics = CoordinatorMetrics()


class RequestContextMiddleware:
    """Validate/generate X-Request-ID and attach it to logs and responses."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        header_key = REQUEST_ID_HEADER.lower().encode("ascii")
        raw_rid = None
        for name, value in scope.get("headers", ()):
            if name == header_key:
                try:
                    raw_rid = value.decode("ascii")
                except UnicodeDecodeError:
                    raw_rid = None
                break

        request_id = _sanitize_request_id(raw_rid)
        scope.setdefault("state", {})["request_id"] = request_id

        async def send_with_request_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [
                    (k, v)
                    for k, v in message.get("headers", ())
                    if k.lower() != header_key
                ]
                headers.append((header_key, request_id.encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        with request_id_scope(request_id):
            await self.app(scope, receive, send_with_request_id)

NODE_ID_PATTERN = re.compile(r"[a-zA-Z0-9_-]{1,64}")
ALLOWED_NODE_STATUSES = frozenset({"active", "inactive"})
INTERNAL_AUTH_HEADER = "X-Internal-Token"

# Fixed 64-bit PostgreSQL session-level advisory lock IDs so multiple
# coordinator instances never run the same background job simultaneously.
REPAIR_ADVISORY_LOCK_ID = 73910001
ORPHAN_GC_ADVISORY_LOCK_ID = 73910002

# Process-local round-robin state for upload placement and repair cursor.
_placement_lock = threading.Lock()
_placement_cursor = 0
_repair_cursor_lock = threading.Lock()
_repair_cursor_id: str | None = None


class StorageNodeCreate(BaseModel):
    id: str
    url: str
    status: str = "active"


def _validate_node_id(node_id: str) -> str:
    cleaned = node_id.strip()
    if not NODE_ID_PATTERN.fullmatch(cleaned):
        raise HTTPException(
            status_code=400,
            detail="Invalid node ID (must be 1-64 characters: letters, digits, '_' or '-')",
        )
    return cleaned


def _normalize_node_url(raw_url: str) -> str:
    cleaned = raw_url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HTTPException(
            status_code=400,
            detail="Invalid node URL (must be a valid http or https URL)",
        )
    if parsed.username or parsed.password:
        raise HTTPException(
            status_code=400,
            detail="Node URL must not contain embedded credentials",
        )
    if parsed.query or parsed.fragment:
        raise HTTPException(
            status_code=400,
            detail="Node URL must not contain query parameters or fragments",
        )
    if parsed.path not in ("", "/"):
        raise HTTPException(
            status_code=400,
            detail="Node URL must be a base URL without a path",
        )
    return f"{parsed.scheme}://{parsed.netloc}".rstrip("/")


def _validate_node_status(status: str) -> str:
    normalized = status.strip().lower()
    if normalized not in ALLOWED_NODE_STATUSES:
        raise HTTPException(
            status_code=400,
            detail="Invalid node status (must be 'active' or 'inactive')",
        )
    return normalized


def select_placement_nodes(
    active_nodes: list,
    replication_factor: int,
) -> list[tuple[str, str]]:
    """Select distinct active storage nodes using deterministic round-robin."""
    global _placement_cursor

    # Deduplicate by node ID and enforce active-only status defensively.
    unique_active: dict[str, str] = {}
    for node in active_nodes:
        if getattr(node, "status", "active") != "active":
            continue
        if node.id not in unique_active:
            unique_active[node.id] = node.url

    ordered = sorted(unique_active.items(), key=lambda item: item[0])
    if len(ordered) < replication_factor:
        return []

    with _placement_lock:
        start = _placement_cursor % len(ordered)
        _placement_cursor = (start + 1) % len(ordered)

    return [ordered[(start + offset) % len(ordered)] for offset in range(replication_factor)]


def _get_repair_cursor() -> str | None:
    with _repair_cursor_lock:
        return _repair_cursor_id


def _set_repair_cursor(next_cursor: str | None) -> None:
    global _repair_cursor_id
    with _repair_cursor_lock:
        _repair_cursor_id = next_cursor


@contextmanager
def advisory_lock_guard(lock_id: int, job_name: str):
    """Acquire a PostgreSQL session-level advisory lock for a background job.

    Session-level locks are released automatically by PostgreSQL if the
    coordinator process crashes or disconnects, and explicitly in finally on
    normal exit, exceptions, or task cancellation.
    """
    db = None
    conn = None
    acquired = False
    try:
        db = SessionLocal()
        bind = db.get_bind()
        dialect_name = getattr(getattr(bind, "dialect", None), "name", None)
        if dialect_name != "postgresql":
            logger.debug(
                "Skipping PostgreSQL advisory lock for %s (dialect=%s)",
                job_name,
                dialect_name,
            )
            yield True
            return

        conn = bind.connect()
        acquired = bool(
            conn.execute(
                text("SELECT pg_try_advisory_lock(:lock_id)"),
                {"lock_id": lock_id},
            ).scalar()
        )
        if not acquired:
            logger.info(
                "Skipping %s cycle: advisory lock %s is held by another coordinator",
                job_name,
                lock_id,
            )
        yield acquired
    finally:
        if conn is not None:
            if acquired:
                try:
                    conn.execute(
                        text("SELECT pg_advisory_unlock(:lock_id)"),
                        {"lock_id": lock_id},
                    )
                except Exception:
                    logger.warning(
                        "Failed to explicitly release advisory lock %s for %s; "
                        "PostgreSQL will release it when the connection closes",
                        lock_id,
                        job_name,
                        exc_info=True,
                    )
            try:
                conn.close()
            except Exception:
                logger.warning(
                    "Failed to close advisory lock connection for %s",
                    job_name,
                    exc_info=True,
                )
        if db is not None:
            try:
                db.close()
            except Exception:
                logger.warning(
                    "Failed to close advisory lock session for %s",
                    job_name,
                    exc_info=True,
                )

DEFAULT_MAX_FILE_SIZE = 500 * 1024 * 1024  # 500 MiB
UPLOAD_MULTIPART_OVERHEAD_BYTES = 1024 * 1024  # 1 MiB allowance for multipart framing
DEFAULT_ORPHAN_GC_ENABLED = False
DEFAULT_ORPHAN_GC_DRY_RUN = True
DEFAULT_ORPHAN_GC_GRACE_SECONDS = 3600  # 1 hour
DEFAULT_ORPHAN_GC_INTERVAL_SECONDS = 3600  # 1 hour

# Tracks file_ids currently being uploaded within this coordinator process so
# orphan GC never touches chunks belonging to an in-flight upload.
_active_uploads: set[str] = set()


def _parse_positive_int_env(name: str, default: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a positive integer") from exc
    if value <= 0:
        raise RuntimeError(f"{name} must be a positive integer")
    return value


def _parse_non_negative_int_env(name: str, default: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a non-negative integer") from exc
    if value < 0:
        raise RuntimeError(f"{name} must be a non-negative integer")
    return value


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in ("1", "true", "yes", "on"):
        return True
    if normalized in ("0", "false", "no", "off"):
        return False
    raise RuntimeError(f"{name} must be a boolean (true/false)")


def _parse_internal_auth_config() -> tuple[bool, str | None]:
    required = _parse_bool_env("INTERNAL_AUTH_REQUIRED", False)
    raw_token = os.getenv("INTERNAL_API_TOKEN")
    if raw_token is not None:
        token = raw_token.strip()
        if not token:
            raise RuntimeError("INTERNAL_API_TOKEN must not be empty or whitespace")
        return True, token
    if required:
        raise RuntimeError(
            "INTERNAL_API_TOKEN must be set when INTERNAL_AUTH_REQUIRED=true"
        )
    return False, None


def _build_internal_headers() -> dict[str, str]:
    headers: dict[str, str] = {}
    token = getattr(app.state, "internal_api_token", None)
    if token:
        headers[INTERNAL_AUTH_HEADER] = token
    request_id = _current_request_id.get() or uuid.uuid4().hex
    headers[REQUEST_ID_HEADER] = request_id
    return headers


def _internal_async_client(timeout: float) -> httpx.AsyncClient:
    headers = _build_internal_headers()
    return httpx.AsyncClient(timeout=timeout, headers=headers)


class _UploadTooLarge(Exception):
    pass


class UploadRequestSizeLimitMiddleware:
    """Reject oversized POST /files requests before multipart parsing spills to disk."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or scope["method"] != "POST"
            or scope["path"].rstrip("/") != "/files"
        ):
            await self.app(scope, receive, send)
            return

        max_file_size = scope["app"].state.max_file_size
        max_request_bytes = max_file_size + UPLOAD_MULTIPART_OVERHEAD_BYTES

        content_length_values = [
            value
            for name, value in scope.get("headers", ())
            if name == b"content-length"
        ]
        content_length = None
        if content_length_values:
            parsed_values = []
            for raw_value in content_length_values:
                try:
                    parsed = int(raw_value.decode("ascii"))
                except (UnicodeDecodeError, ValueError):
                    response = JSONResponse(
                        status_code=400,
                        content={"detail": "Invalid Content-Length header"},
                    )
                    await response(scope, receive, send)
                    return
                if parsed < 0:
                    response = JSONResponse(
                        status_code=400,
                        content={"detail": "Invalid Content-Length header"},
                    )
                    await response(scope, receive, send)
                    return
                parsed_values.append(parsed)

            if len(set(parsed_values)) > 1:
                response = JSONResponse(
                    status_code=400,
                    content={"detail": "Conflicting Content-Length headers"},
                )
                await response(scope, receive, send)
                return
            content_length = parsed_values[0]

        if content_length is not None and content_length > max_request_bytes:
            response = JSONResponse(
                status_code=413,
                content={"detail": f"File exceeds maximum allowed size of {max_file_size} bytes"},
            )
            await response(scope, receive, send)
            return

        received_bytes = 0
        exceeded = False
        response_started = False

        async def limited_receive() -> Message:
            nonlocal received_bytes, exceeded
            message = await receive()
            if message["type"] == "http.request":
                received_bytes += len(message.get("body", b""))
                if received_bytes > max_request_bytes:
                    exceeded = True
                    raise _UploadTooLarge()
            return message

        async def tracking_send(message: Message) -> None:
            nonlocal response_started
            if exceeded:
                return
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, tracking_send)
        except _UploadTooLarge:
            pass

        if exceeded and not response_started:
            response = JSONResponse(
                status_code=413,
                content={"detail": f"File exceeds maximum allowed size of {max_file_size} bytes"},
            )
            await response(scope, receive, send)


def _chunk_belongs_to_active_upload(chunk_key: str, active_file_ids: set[str]) -> bool:
    """Return True if chunk_key matches an active upload ({file_id}_{index})."""
    if not active_file_ids or "_" not in chunk_key:
        return False
    file_id_part, index_part = chunk_key.rsplit("_", 1)
    return index_part.isdigit() and file_id_part in active_file_ids


def _is_replica_referenced_in_db(node_id: str, chunk_key: str) -> bool:
    """Fresh DB confirmation check right before deleting a candidate orphan."""
    db = SessionLocal()
    try:
        exists = db.query(ChunkReplica).filter(
            ChunkReplica.node_id == node_id,
            ChunkReplica.chunk_key == chunk_key,
        ).first()
        return exists is not None
    finally:
        db.close()


async def run_orphan_chunk_gc_once(
    *,
    grace_period_seconds: int = DEFAULT_ORPHAN_GC_GRACE_SECONDS,
    dry_run: bool = DEFAULT_ORPHAN_GC_DRY_RUN,
    time_fn=time.time,
    active_uploads: set[str] | None = None,
) -> dict:
    """Scan nodes for unreferenced chunks past the grace period and delete safely.

    Aborts without deleting on any DB failure, skips nodes with ambiguous
    (NULL chunk_key) metadata or HTTP errors, protects active in-flight uploads,
    and re-queries PostgreSQL immediately before each deletion.
    """
    summary = {
        "aborted": False,
        "dry_run": dry_run,
        "scanned_nodes": 0,
        "skipped_nodes": 0,
        "kept_referenced": 0,
        "skipped_active_upload": 0,
        "skipped_grace_period": 0,
        "skipped_reverified_referenced": 0,
        "dry_run_candidates": 0,
        "deleted": 0,
        "failed_deletes": 0,
    }

    in_flight = _active_uploads if active_uploads is None else active_uploads

    # Snapshot #1: load nodes and all replica keys in one short read transaction.
    db = None
    try:
        db = SessionLocal()
        nodes = [(n.id, n.url) for n in db.query(StorageNode).all()]
        replica_rows = [(r.node_id, r.chunk_key) for r in db.query(ChunkReplica).all()]
    except Exception:
        if db is not None:
            db.rollback()
        logger.exception("Orphan GC aborted: failed to snapshot database metadata")
        summary["aborted"] = True
        return summary
    finally:
        if db is not None:
            db.close()

    referenced_by_node: dict[str, set[str]] = {}
    nodes_with_null_keys: set[str] = set()
    for node_id, chunk_key in replica_rows:
        if chunk_key is None:
            nodes_with_null_keys.add(node_id)
            continue
        referenced_by_node.setdefault(node_id, set()).add(chunk_key)

    now = time_fn()

    async with _internal_async_client(timeout=15.0) as client:
        for node_id, node_url in nodes:
            if node_id in nodes_with_null_keys:
                logger.warning(
                    "Orphan GC skipping node %s: found ChunkReplica rows with NULL chunk_key",
                    node_id,
                )
                summary["skipped_nodes"] += 1
                continue

            base_url = node_url.rstrip("/")
            try:
                list_resp = await client.get(f"{base_url}/chunks")
                if list_resp.status_code != 200:
                    logger.warning(
                        "Orphan GC skipping node %s: GET /chunks returned status %s",
                        node_id,
                        list_resp.status_code,
                    )
                    summary["skipped_nodes"] += 1
                    continue
                payload = list_resp.json()
                entries = payload.get("chunks") if isinstance(payload, dict) else None
                if not isinstance(entries, list):
                    logger.warning(
                        "Orphan GC skipping node %s: invalid GET /chunks response format",
                        node_id,
                    )
                    summary["skipped_nodes"] += 1
                    continue
            except (httpx.HTTPError, ValueError):
                logger.warning(
                    "Orphan GC skipping node %s: failed to list chunks",
                    node_id,
                    exc_info=True,
                )
                summary["skipped_nodes"] += 1
                continue

            summary["scanned_nodes"] += 1
            known_keys = referenced_by_node.get(node_id, set())
            active_snapshot = set(in_flight)
            candidates = []

            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                chunk_id = entry.get("chunk_id")
                mtime = entry.get("mtime")
                if (
                    not isinstance(chunk_id, str)
                    or not chunk_id
                    or not isinstance(mtime, (int, float))
                    or not math.isfinite(mtime)
                ):
                    logger.warning(
                        "Orphan GC ignoring malformed chunk entry on node %s: %r",
                        node_id,
                        entry,
                    )
                    continue

                if chunk_id in known_keys:
                    summary["kept_referenced"] += 1
                    continue

                if _chunk_belongs_to_active_upload(chunk_id, active_snapshot):
                    logger.info(
                        "Orphan GC skipping chunk %s on node %s: belongs to active upload",
                        chunk_id,
                        node_id,
                    )
                    summary["skipped_active_upload"] += 1
                    continue

                age_seconds = now - mtime
                if age_seconds < grace_period_seconds:
                    logger.info(
                        "Orphan GC skipping chunk %s on node %s: within grace period (age=%.1fs < %ss)",
                        chunk_id,
                        node_id,
                        age_seconds,
                        grace_period_seconds,
                    )
                    summary["skipped_grace_period"] += 1
                    continue

                candidates.append((chunk_id, age_seconds))

            # Snapshot #2: re-verify every candidate against live DB and active
            # uploads right before deleting. Abort node on any DB error.
            for chunk_id, age_seconds in candidates:
                try:
                    is_referenced = _is_replica_referenced_in_db(node_id, chunk_id)
                except Exception:
                    logger.exception(
                        "Orphan GC aborting deletions on node %s: re-verification DB query failed for chunk %s",
                        node_id,
                        chunk_id,
                    )
                    summary["skipped_nodes"] += 1
                    break

                if is_referenced:
                    logger.info(
                        "Orphan GC skipping chunk %s on node %s: referenced on re-verification",
                        chunk_id,
                        node_id,
                    )
                    summary["skipped_reverified_referenced"] += 1
                    continue

                if _chunk_belongs_to_active_upload(chunk_id, set(in_flight)):
                    logger.info(
                        "Orphan GC skipping chunk %s on node %s: upload became active before deletion",
                        chunk_id,
                        node_id,
                    )
                    summary["skipped_active_upload"] += 1
                    continue

                if dry_run:
                    logger.info(
                        "Orphan GC dry-run: would delete orphan chunk %s on node %s (age=%.1fs)",
                        chunk_id,
                        node_id,
                        age_seconds,
                    )
                    summary["dry_run_candidates"] += 1
                    continue

                try:
                    del_resp = await client.delete(f"{base_url}/chunks/{chunk_id}")
                    if del_resp.status_code == 200:
                        logger.info(
                            "Orphan GC deleted orphan chunk %s on node %s (age=%.1fs)",
                            chunk_id,
                            node_id,
                            age_seconds,
                        )
                        summary["deleted"] += 1
                    else:
                        logger.warning(
                            "Orphan GC failed to delete chunk %s on node %s: status %s",
                            chunk_id,
                            node_id,
                            del_resp.status_code,
                        )
                        summary["failed_deletes"] += 1
                except httpx.HTTPError:
                    logger.exception(
                        "Orphan GC failed to delete chunk %s on node %s",
                        chunk_id,
                        node_id,
                    )
                    summary["failed_deletes"] += 1

    return summary


async def orphan_gc_loop(
    *,
    interval_seconds: int,
    grace_period_seconds: int,
    dry_run: bool,
):
    while True:
        await asyncio.sleep(interval_seconds)
        try:
            with advisory_lock_guard(ORPHAN_GC_ADVISORY_LOCK_ID, "orphan_gc") as acquired:
                if not acquired:
                    continue
                summary = await run_orphan_chunk_gc_once(
                    grace_period_seconds=grace_period_seconds,
                    dry_run=dry_run,
                )
                logger.info("Orphan GC cycle completed: %s", summary)
        except Exception:
            logger.exception("Orphan GC loop error")


class StorageNodeUploadError(Exception):
    """Raised when a storage node fails to store a required chunk replica."""


async def _cleanup_stored_chunks(stored_chunks):
    if not stored_chunks:
        return

    try:
        async with _internal_async_client(timeout=30.0) as client:
            for node_url, chunk_key in stored_chunks:
                try:
                    response = await client.delete(
                        f"{node_url.rstrip('/')}/chunks/{chunk_key}"
                    )
                    response.raise_for_status()

                except Exception:
                    logger.exception(
                        "Failed to clean up chunk %s on node %s",
                        chunk_key,
                        node_url
                    )

    except Exception:
        logger.exception("Failed to initialize cleanup HTTP client")

CHUNK_SIZE = 1024 * 1024

READINESS_TIMEOUT_SECONDS = 2.0


def _check_coordinator_config() -> bool:
    """Validate runtime configuration values without exposing secrets."""
    try:
        if int(getattr(app.state, "max_file_size", 0)) <= 0:
            return False
        if int(REPLICATION_FACTOR) < 1:
            return False
        if int(REPAIR_INTERVAL) <= 0:
            return False
        if int(getattr(app.state, "orphan_gc_grace_seconds", -1)) < 0:
            return False
        if int(getattr(app.state, "orphan_gc_interval_seconds", 0)) <= 0:
            return False
    except (TypeError, ValueError):
        return False

    auth_required = bool(getattr(app.state, "internal_auth_required", False))
    auth_token = getattr(app.state, "internal_api_token", None)
    if auth_token is not None and (not isinstance(auth_token, str) or not auth_token.strip()):
        return False
    if auth_required and auth_token is None:
        return False

    return True


def _ping_database() -> bool:
    db = None
    try:
        db = SessionLocal()
        result = db.execute(text("SELECT 1")).scalar()
        return result == 1
    except Exception:
        if db is not None:
            try:
                db.rollback()
            except Exception:
                pass
        return False
    finally:
        if db is not None:
            try:
                db.close()
            except Exception:
                pass


async def _probe_node_readiness(client: httpx.AsyncClient, node_url: str) -> tuple[str, str]:
    """Probe storage-node /health/ready and distinguish ready/unready/unavailable."""
    url = f"{node_url.rstrip('/')}/health/ready"
    req_start = time.perf_counter()
    try:
        response = await client.get(url)
        duration_ms = (time.perf_counter() - req_start) * 1000
        if response.status_code == 200:
            metrics.record_storage_request(True, duration_ms)
            return "active", "ready"
        metrics.record_storage_request(False, duration_ms)
        return "inactive", "unready"
    except Exception:
        duration_ms = (time.perf_counter() - req_start) * 1000
        metrics.record_storage_request(False, duration_ms)
        return "inactive", "unavailable"


async def health_check_loop():
    while True:
        with request_id_scope():
            db = None
            try:
                db = SessionLocal()

                nodes = db.query(StorageNode).all()

                async with _internal_async_client(timeout=2.0) as client:
                    for node in nodes:
                        previous_status = node.status
                        req_start = time.perf_counter()
                        new_status, probe_state = await _probe_node_readiness(client, node.url)

                        node.status = new_status
                        if previous_status != new_status:
                            logger.log(
                                logging.INFO if new_status == "active" else logging.WARNING,
                                "Node health status changed from %s to %s (%s)",
                                previous_status,
                                new_status,
                                probe_state,
                                extra={
                                    "event": "node_health_changed",
                                    "node_id": node.id,
                                    "outcome": probe_state,
                                    "duration_ms": round((time.perf_counter() - req_start) * 1000, 2),
                                    "fields": {
                                        "previous_status": previous_status,
                                        "new_status": new_status,
                                        "probe_state": probe_state,
                                    },
                                },
                            )

                db.commit()

            except Exception:
                if db is not None:
                    db.rollback()
                logger.exception(
                    "Health check error",
                    extra={"event": "health_check_failed", "outcome": "failure", "error_category": "db_error"},
                )

            finally:
                if db is not None:
                    db.close()

        await asyncio.sleep(10)

REPLICATION_FACTOR = _parse_positive_int_env("REPLICATION_FACTOR", 2)
REPAIR_INTERVAL = _parse_positive_int_env("REPAIR_INTERVAL", 15)
REPAIR_MAX_CHUNKS_PER_CYCLE = _parse_positive_int_env("REPAIR_MAX_CHUNKS_PER_CYCLE", 500)


def _file_advisory_lock_id(file_id: str) -> int:
    """Derive a stable signed 63-bit PostgreSQL advisory lock key for a file."""
    digest = hashlib.sha256(f"file:{file_id}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=False) & 0x7FFFFFFFFFFFFFFF


def _load_repair_snapshot(max_chunks: int, after_chunk_id: str | None = None) -> dict:
    """Load a bounded round-robin repair batch in short queries and close DB."""
    db = None
    try:
        db = SessionLocal()
        all_nodes = db.query(StorageNode).all()
        active_nodes = [
            (node.id, node.url)
            for node in all_nodes
            if node.status == "active"
        ]
        node_urls = {node.id: node.url for node in all_nodes}

        # Exclude chunks belonging to files currently marked for deletion.
        deleting_files = db.query(FileMetadata).filter(
            FileMetadata.status == "deleting"
        ).all()
        deleting_file_ids = {
            f.id for f in deleting_files if getattr(f, "status", "active") == "deleting"
        }

        query = db.query(FileChunk)
        if after_chunk_id is not None:
            query = query.filter(FileChunk.id > after_chunk_id)
        chunks = query.order_by(FileChunk.id).limit(max_chunks).all()

        # If we reached past the last chunk ID, wrap immediately to the start.
        if not chunks and after_chunk_id is not None:
            chunks = db.query(FileChunk).order_by(FileChunk.id).limit(max_chunks).all()

        next_cursor = chunks[-1].id if len(chunks) == max_chunks else None
        chunks = [c for c in chunks if c.file_id not in deleting_file_ids]
        chunk_ids = [chunk.id for chunk in chunks]

        replicas_by_chunk: dict[str, list[tuple[str, str | None]]] = {cid: [] for cid in chunk_ids}
        if chunk_ids:
            replicas = db.query(ChunkReplica).filter(
                ChunkReplica.chunk_id.in_(chunk_ids)
            ).all()
            for replica in replicas:
                replicas_by_chunk.setdefault(replica.chunk_id, []).append(
                    (replica.node_id, replica.chunk_key)
                )

        chunk_plans = [
            {
                "id": chunk.id,
                "file_id": chunk.file_id,
                "chunk_number": chunk.chunk_number,
                "size": chunk.size,
                "checksum": chunk.checksum,
                "replicas": replicas_by_chunk.get(chunk.id, []),
            }
            for chunk in chunks
        ]

        return {
            "active_nodes": active_nodes,
            "node_urls": node_urls,
            "chunks": chunk_plans,
            "next_cursor": next_cursor,
        }
    except Exception:
        if db is not None:
            db.rollback()
        raise
    finally:
        if db is not None:
            db.close()


def _is_file_active(db: Session, file_id: str) -> bool:
    parent = db.query(FileMetadata).filter(FileMetadata.id == file_id).first()
    if parent is None:
        return True
    return getattr(parent, "status", "active") == "active"


def _persist_backfilled_checksum(chunk_id: str, checksum: str) -> bool:
    """Persist a newly computed checksum in its own short DB transaction."""
    db = None
    try:
        db = SessionLocal()
        chunk = db.query(FileChunk).filter(FileChunk.id == chunk_id).first()
        if chunk is None:
            return False
        file_id = getattr(chunk, "file_id", None)
        if file_id and not _is_file_active(db, file_id):
            logger.info(
                "Skipping checksum backfill for chunk %s: parent file %s is deleting",
                chunk_id,
                file_id,
                extra={"event": "repair_skipped_deleting", "file_id": file_id, "chunk_id": chunk_id},
            )
            return False
        if chunk.checksum is None:
            chunk.checksum = checksum
            db.commit()
        return True
    except Exception:
        if db is not None:
            db.rollback()
        logger.exception("Failed to persist backfilled checksum for chunk %s", chunk_id)
        return False
    finally:
        if db is not None:
            db.close()


def _record_repaired_replica(chunk_id: str, node_id: str, chunk_key: str) -> bool:
    """Upsert a verified ChunkReplica row without creating duplicates."""
    db = None
    try:
        db = SessionLocal()
        parent_chunk = db.query(FileChunk).filter(FileChunk.id == chunk_id).first()
        if parent_chunk is not None:
            parent_file_id = getattr(parent_chunk, "file_id", None)
            if parent_file_id and not _is_file_active(db, parent_file_id):
                logger.info(
                    "Skipping repaired replica record for chunk %s on node %s: file %s is deleting",
                    chunk_id,
                    node_id,
                    parent_file_id,
                    extra={
                        "event": "repair_skipped_deleting",
                        "file_id": parent_file_id,
                        "chunk_id": chunk_id,
                        "node_id": node_id,
                    },
                )
                return False

        existing = db.query(ChunkReplica).filter(
            ChunkReplica.chunk_id == chunk_id,
            ChunkReplica.node_id == node_id,
        ).first()

        if existing is not None:
            existing.chunk_key = chunk_key
            db.commit()
            return False

        db.add(ChunkReplica(
            chunk_id=chunk_id,
            node_id=node_id,
            chunk_key=chunk_key,
        ))
        db.commit()
        return True
    except IntegrityError:
        if db is not None:
            db.rollback()
        # Concurrent insert already created the (chunk_id, node_id) row.
        logger.info(
            "Replica record already exists for chunk %s on node %s (concurrent write)",
            chunk_id,
            node_id,
        )
        return False
    except Exception:
        if db is not None:
            db.rollback()
        logger.exception(
            "Failed to record repaired replica for chunk %s on node %s",
            chunk_id,
            node_id,
        )
        raise
    finally:
        if db is not None:
            db.close()


def _verify_upload_response(
    response,
    *,
    expected_chunk_key: str,
    expected_size: int,
    expected_checksum: str,
) -> tuple[bool, str]:
    """Verify destination POST /chunks JSON response matches chunk integrity."""
    if response.status_code != 200:
        return False, f"unexpected status {response.status_code}"

    try:
        body = response.json()
    except ValueError:
        return False, "invalid JSON response"

    if not isinstance(body, dict):
        return False, "response body is not a JSON object"

    if body.get("chunk_id") != expected_chunk_key:
        return False, "returned chunk_id mismatch"

    if body.get("size") != expected_size:
        return False, "returned size mismatch"

    returned_sha = body.get("sha256")
    if not isinstance(returned_sha, str) or len(returned_sha) != 64:
        return False, "missing or malformed returned sha256"

    if not hmac.compare_digest(returned_sha.lower(), expected_checksum.lower()):
        return False, "returned sha256 mismatch"

    return True, "ok"


async def run_repair_cycle_once(
    *,
    replication_factor: int | None = None,
    max_chunks: int | None = None,
) -> dict:
    """Run one metadata-first, integrity-verified replica repair cycle."""
    rf = REPLICATION_FACTOR if replication_factor is None else replication_factor
    limit = REPAIR_MAX_CHUNKS_PER_CYCLE if max_chunks is None else max_chunks

    summary = {
        "chunks_checked": 0,
        "chunks_repaired": 0,
        "replicas_created": 0,
        "failures": 0,
        "skipped": 0,
    }

    current_cursor = _get_repair_cursor()
    try:
        snapshot = _load_repair_snapshot(limit, after_chunk_id=current_cursor)
    except Exception:
        logger.exception("Replica repair cycle aborted: failed to load metadata snapshot")
        summary["failures"] += 1
        return summary

    active_nodes: list[tuple[str, str]] = snapshot["active_nodes"]
    chunks: list[dict] = snapshot["chunks"]
    next_cursor: str | None = snapshot.get("next_cursor")

    if len(active_nodes) < rf or not chunks:
        summary["skipped"] += len(chunks) if chunks else 0
        return summary

    active_node_urls = {node_id: node_url for node_id, node_url in active_nodes}
    node_inventories: dict[str, dict[str, int]] = {}
    unreachable_nodes: set[str] = set()
    attempted_pairs: set[tuple[str, str]] = set()

    async with _internal_async_client(timeout=30.0) as client:
        # Fetch lightweight chunk metadata once per active node so healthy
        # chunks are never downloaded during routine repair cycles.
        for node_id, node_url in active_nodes:
            base_url = node_url.rstrip("/")
            try:
                list_resp = await client.get(f"{base_url}/chunks")
                if list_resp.status_code != 200:
                    logger.warning(
                        "Repair skipping node %s: GET /chunks returned status %s",
                        node_id,
                        list_resp.status_code,
                    )
                    unreachable_nodes.add(node_id)
                    continue
                payload = list_resp.json()
                entries = payload.get("chunks") if isinstance(payload, dict) else None
                if not isinstance(entries, list):
                    logger.warning(
                        "Repair skipping node %s: malformed GET /chunks payload",
                        node_id,
                    )
                    unreachable_nodes.add(node_id)
                    continue

                inventory: dict[str, int] = {}
                for entry in entries:
                    if (
                        isinstance(entry, dict)
                        and isinstance(entry.get("chunk_id"), str)
                        and isinstance(entry.get("size"), int)
                    ):
                        inventory[entry["chunk_id"]] = entry["size"]
                node_inventories[node_id] = inventory
            except (httpx.HTTPError, ValueError):
                logger.warning(
                    "Repair skipping node %s: failed to fetch chunk metadata",
                    node_id,
                    exc_info=True,
                )
                unreachable_nodes.add(node_id)

        available_active_nodes = [
            (node_id, node_url)
            for node_id, node_url in active_nodes
            if node_id not in unreachable_nodes
        ]

        if len(available_active_nodes) < rf:
            summary["skipped"] += len(chunks)
            logger.info(
                "Repair cycle paused: only %s/%s reachable active nodes",
                len(available_active_nodes),
                rf,
            )
            return summary

        for chunk in chunks:
            summary["chunks_checked"] += 1
            chunk_id = chunk["id"]
            file_id = chunk["file_id"]
            chunk_number = chunk["chunk_number"]
            expected_size = chunk["size"]
            expected_checksum = chunk["checksum"]
            canonical_chunk_key = f"{file_id}_{chunk_number}"

            # Partition active replica metadata by node inventory status.
            listed_valid_replicas: list[tuple[str, str]] = []
            listed_valid_nodes: set[str] = set()

            for rep_node_id, rep_chunk_key in chunk["replicas"]:
                if (
                    rep_node_id not in active_node_urls
                    or rep_node_id in unreachable_nodes
                    or not rep_chunk_key
                ):
                    continue
                inventory = node_inventories.get(rep_node_id, {})
                if inventory.get(rep_chunk_key) == expected_size:
                    if rep_node_id not in listed_valid_nodes:
                        listed_valid_nodes.add(rep_node_id)
                        listed_valid_replicas.append((rep_node_id, rep_chunk_key))

            # Metadata-first fast path: skip downloading when enough active
            # nodes already hold the expected chunk size and checksum exists.
            if expected_checksum is not None and len(listed_valid_nodes) >= rf:
                continue

            # Slow path: chunk is missing replicas (or needs checksum backfill).
            # Select and verify a healthy active source replica.
            source_content: bytes | None = None
            verified_source_nodes: set[str] = set()
            checksum_updated = False

            for src_node_id, src_chunk_key in listed_valid_replicas:
                src_url = active_node_urls[src_node_id].rstrip("/")
                try:
                    get_resp = await client.get(f"{src_url}/chunks/{src_chunk_key}")
                except httpx.HTTPError:
                    logger.warning(
                        "Repair source fetch failed for chunk %s (file %s #%s) on node %s",
                        chunk_id,
                        file_id,
                        chunk_number,
                        src_node_id,
                        exc_info=True,
                    )
                    continue

                if get_resp.status_code != 200:
                    logger.warning(
                        "Repair source returned status %s for chunk %s on node %s",
                        get_resp.status_code,
                        chunk_id,
                        src_node_id,
                    )
                    continue

                content = get_resp.content
                if len(content) != expected_size:
                    logger.warning(
                        "Repair source size mismatch for chunk %s on node %s (got=%s expected=%s)",
                        chunk_id,
                        src_node_id,
                        len(content),
                        expected_size,
                    )
                    continue

                actual_sha = hashlib.sha256(content).hexdigest()
                if expected_checksum is not None and not hmac.compare_digest(
                    actual_sha, expected_checksum.lower()
                ):
                    logger.warning(
                        "Repair source checksum mismatch for chunk %s on node %s; skipping corrupt copy",
                        chunk_id,
                        src_node_id,
                    )
                    continue

                if expected_checksum is None:
                    expected_checksum = actual_sha
                    checksum_updated = True

                verified_source_nodes.add(src_node_id)
                if source_content is None:
                    source_content = content

            if source_content is None or expected_checksum is None:
                logger.error(
                    "Repair could not find any valid active source for chunk %s (file %s #%s)",
                    chunk_id,
                    file_id,
                    chunk_number,
                )
                summary["failures"] += 1
                continue

            if checksum_updated:
                if not _persist_backfilled_checksum(chunk_id, expected_checksum):
                    summary["failures"] += 1
                    continue

            healthy_nodes = set(verified_source_nodes)
            missing = rf - len(healthy_nodes)
            if missing <= 0:
                continue

            # Repair onto active reachable nodes that do not already hold a
            # verified copy of this chunk.
            candidates = [
                (node_id, node_url)
                for node_id, node_url in available_active_nodes
                if node_id not in healthy_nodes and node_id not in unreachable_nodes
            ]

            repaired_this_chunk = 0
            for dest_node_id, dest_url in candidates:
                if repaired_this_chunk >= missing:
                    break

                pair_key = (chunk_id, dest_node_id)
                if pair_key in attempted_pairs:
                    continue
                attempted_pairs.add(pair_key)

                try:
                    post_resp = await client.post(
                        f"{dest_url.rstrip('/')}/chunks",
                        data={
                            "chunk_id": canonical_chunk_key,
                            "expected_checksum": expected_checksum,
                        },
                        files={
                            "file": (
                                canonical_chunk_key,
                                source_content,
                                "application/octet-stream",
                            )
                        },
                    )
                except httpx.HTTPError:
                    logger.warning(
                        "Repair upload failed for chunk %s (file %s #%s) to node %s",
                        chunk_id,
                        file_id,
                        chunk_number,
                        dest_node_id,
                        exc_info=True,
                    )
                    unreachable_nodes.add(dest_node_id)
                    summary["failures"] += 1
                    continue

                verified, reason = _verify_upload_response(
                    post_resp,
                    expected_chunk_key=canonical_chunk_key,
                    expected_size=expected_size,
                    expected_checksum=expected_checksum,
                )
                if not verified:
                    logger.error(
                        "Repair destination verification failed for chunk %s on node %s: %s",
                        chunk_id,
                        dest_node_id,
                        reason,
                    )
                    summary["failures"] += 1
                    continue

                try:
                    created = _record_repaired_replica(chunk_id, dest_node_id, canonical_chunk_key)
                except Exception:
                    summary["failures"] += 1
                    continue

                repaired_this_chunk += 1
                if created:
                    summary["replicas_created"] += 1
                healthy_nodes.add(dest_node_id)

            if repaired_this_chunk > 0:
                summary["chunks_repaired"] += 1

    # Advance the round-robin cursor only after completing this batch.
    _set_repair_cursor(next_cursor)

    return summary


async def repair_replica_loop():
    while True:
        with request_id_scope():
            started = time.perf_counter()
            try:
                with advisory_lock_guard(REPAIR_ADVISORY_LOCK_ID, "replica_repair") as acquired:
                    if acquired:
                        logger.info(
                            "Replica repair cycle started",
                            extra={"event": "repair_cycle_started", "outcome": "started"},
                        )
                        summary = await run_repair_cycle_once()
                        duration_ms = round((time.perf_counter() - started) * 1000, 2)
                        metrics.record_repair_cycle(summary.get("failures", 0), duration_ms)
                        logger.info(
                            "Replica repair cycle completed",
                            extra={
                                "event": "repair_cycle_completed",
                                "duration_ms": duration_ms,
                                "outcome": "success" if summary.get("failures", 0) == 0 else "partial_failure",
                                "fields": summary,
                            },
                        )
            except Exception:
                duration_ms = round((time.perf_counter() - started) * 1000, 2)
                metrics.record_repair_cycle(1, duration_ms)
                logger.exception(
                    "Replica repair error",
                    extra={
                        "event": "repair_cycle_failed",
                        "duration_ms": duration_ms,
                        "outcome": "failure",
                        "error_category": "internal_error",
                    },
                )

        await asyncio.sleep(REPAIR_INTERVAL)


@asynccontextmanager
async def lifespan(app):
    health_task = asyncio.create_task(health_check_loop())
    repair_task = asyncio.create_task(repair_replica_loop())
    tasks = [health_task, repair_task]

    if app.state.orphan_gc_enabled:
        gc_task = asyncio.create_task(
            orphan_gc_loop(
                interval_seconds=app.state.orphan_gc_interval_seconds,
                grace_period_seconds=app.state.orphan_gc_grace_seconds,
                dry_run=app.state.orphan_gc_dry_run,
            )
        )
        tasks.append(gc_task)

    try:
        yield
    finally:
        for task in tasks:
            task.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)

app = FastAPI(
    title="Distributed Storage Coordinator",
    lifespan=lifespan
)
app.state.max_file_size = _parse_positive_int_env("MAX_FILE_SIZE", DEFAULT_MAX_FILE_SIZE)
app.state.orphan_gc_enabled = _parse_bool_env("ORPHAN_GC_ENABLED", DEFAULT_ORPHAN_GC_ENABLED)
app.state.orphan_gc_dry_run = _parse_bool_env("ORPHAN_GC_DRY_RUN", DEFAULT_ORPHAN_GC_DRY_RUN)
app.state.orphan_gc_grace_seconds = _parse_non_negative_int_env(
    "ORPHAN_GC_GRACE_SECONDS", DEFAULT_ORPHAN_GC_GRACE_SECONDS
)
app.state.orphan_gc_interval_seconds = _parse_positive_int_env(
    "ORPHAN_GC_INTERVAL_SECONDS", DEFAULT_ORPHAN_GC_INTERVAL_SECONDS
)
DEFAULT_CORS_ORIGINS = (
    "http://localhost:3000",
    "http://127.0.0.1:3000",
)


def _parse_cors_origins() -> list[str]:
    raw = os.getenv("CORS_ORIGINS")
    if raw is None or not raw.strip():
        return list(DEFAULT_CORS_ORIGINS)

    origins: list[str] = []
    seen: set[str] = set()
    for item in raw.split(","):
        cleaned = item.strip().rstrip("/")
        if not cleaned:
            continue
        if cleaned == "*":
            raise ValueError("CORS_ORIGINS must not contain wildcard '*'")
        parsed = urlparse(cleaned)
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("CORS origins must not contain credentials")
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"Invalid CORS origin: {cleaned}")
        if parsed.path or parsed.params or parsed.query or parsed.fragment:
            raise ValueError(
                f"CORS origin must not contain a path, query, or fragment: {cleaned}"
            )
        normalized = f"{parsed.scheme}://{parsed.netloc.lower()}"
        if normalized not in seen:
            seen.add(normalized)
            origins.append(normalized)

    return origins or list(DEFAULT_CORS_ORIGINS)


def _format_iso_timestamp(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat().replace("+00:00", "Z")


_auth_required, _auth_token = _parse_internal_auth_config()
_configured_secret_for_redaction = _auth_token
app.state.internal_auth_required = _auth_required
app.state.internal_api_token = _auth_token
_cors_origins = _parse_cors_origins()
app.state.cors_origins = _cors_origins
app.add_middleware(UploadRequestSizeLimitMiddleware)
# Placed outside UploadRequestSizeLimitMiddleware so early 413/400 rejections
# still carry CORS headers, and inside RequestContextMiddleware so preflight
# and CORS responses still receive X-Request-ID.
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=False,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-Request-ID"],
    expose_headers=["Content-Disposition", "X-Request-ID"],
)
# Registered last so it runs outermost and attaches X-Request-ID even on
# early 413/400 middleware rejections and CORS preflight responses.
app.add_middleware(RequestContextMiddleware)

@app.get("/")
def root():
    return {"message": "Coordinator is running"}


@app.get("/health/live")
def health_live():
    return {"service": SERVICE_NAME, "status": "alive"}


@app.get("/health/ready")
async def health_ready():
    checks = {
        "database": "ok",
        "config": "ok" if _check_coordinator_config() else "invalid",
    }

    try:
        db_ok = await asyncio.wait_for(
            run_in_threadpool(_ping_database),
            timeout=READINESS_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        db_ok = False

    if not db_ok:
        checks["database"] = "unavailable"

    if checks["database"] != "ok" or checks["config"] != "ok":
        error_category = "config_invalid" if checks["config"] != "ok" else "db_unavailable"
        logger.warning(
            "Coordinator readiness check failed",
            extra={
                "event": "readiness_check_failed",
                "outcome": "not_ready",
                "error_category": error_category,
                "status_code": 503,
                "fields": {"checks": checks},
            },
        )
        return JSONResponse(
            status_code=503,
            content={
                "service": SERVICE_NAME,
                "status": "not_ready",
                "checks": checks,
            },
        )

    return {
        "service": SERVICE_NAME,
        "status": "ready",
        "checks": checks,
    }


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.get("/metrics")
def get_metrics(db: Session = Depends(get_db)):
    node_counts: dict = {"active": 0, "inactive": 0, "total": 0}
    try:
        nodes = db.query(StorageNode).all()
        for node in nodes:
            node_counts["total"] += 1
            if node.status == "active":
                node_counts["active"] += 1
            else:
                node_counts["inactive"] += 1
    except Exception:
        logger.warning(
            "Failed querying node statuses for metrics",
            extra={"event": "metrics_node_query_failed", "error_category": "db_error"},
        )
        node_counts = {"active": 0, "inactive": 0, "total": 0, "status": "unavailable"}

    snap = metrics.snapshot()
    snap["uploads"]["active"] = len(_active_uploads)
    return {
        "service": SERVICE_NAME,
        "nodes": node_counts,
        **snap,
    }


async def _read_next_chunk(upload_file: UploadFile, chunk_size: int) -> bytes:
    """Read up to chunk_size bytes incrementally without buffering the whole file."""
    buffer = bytearray()
    while len(buffer) < chunk_size:
        part = await upload_file.read(chunk_size - len(buffer))
        if not part:
            break
        buffer.extend(part)
    return bytes(buffer)


async def _fetch_verified_chunk(client: httpx.AsyncClient, chunk_plan: dict) -> bytes | None:
    """Stream one chunk from replica candidates and verify size + SHA-256."""
    expected_size = chunk_plan["size"]
    expected_checksum = chunk_plan["checksum"]

    for node_url, chunk_key in chunk_plan["replicas"]:
        url = f"{node_url.rstrip('/')}/chunks/{chunk_key}"
        try:
            async with client.stream("GET", url) as response:
                if response.status_code != 200:
                    continue

                buf = bytearray()
                hasher = hashlib.sha256()
                oversized = False

                async for part in response.aiter_bytes():
                    if len(buf) + len(part) > expected_size:
                        oversized = True
                        break
                    buf.extend(part)
                    hasher.update(part)

                if oversized or len(buf) != expected_size:
                    continue

                if expected_checksum is not None:
                    actual_checksum = hasher.hexdigest()
                    if not hmac.compare_digest(actual_checksum, expected_checksum.lower()):
                        continue

                return bytes(buf)
        except httpx.HTTPError:
            continue

    return None


@app.post("/files")
async def upload_file(file: UploadFile = File(...), db: Session = Depends(get_db)):
    upload_started = time.perf_counter()
    file_id = str(uuid.uuid4())
    stored_chunks = []
    pending_chunks = []
    chunk_records = []
    total_size = 0
    max_file_size = app.state.max_file_size

    _active_uploads.add(file_id)
    logger.info(
        "Upload started",
        extra={"event": "upload_started", "file_id": file_id, "outcome": "started"},
    )

    try:
        # Short read transaction: snapshot target nodes and release DB connection
        # before any streaming upload or network I/O begins.
        nodes = db.query(StorageNode).filter(
            StorageNode.status == "active"
        ).all()

        target_nodes = select_placement_nodes(nodes, REPLICATION_FACTOR)
        if len(target_nodes) < REPLICATION_FACTOR:
            raise HTTPException(
                status_code=503,
                detail=f"At least {REPLICATION_FACTOR} active storage nodes are required",
            )

        primary_node_id = target_nodes[0][0]
        db.close()

        async with _internal_async_client(timeout=60.0) as client:
            index = 0
            while True:
                chunk_data = await _read_next_chunk(file, CHUNK_SIZE)
                if not chunk_data:
                    break

                chunk_size = len(chunk_data)
                if total_size + chunk_size > max_file_size:
                    raise HTTPException(
                        status_code=413,
                        detail=f"File exceeds maximum allowed size of {max_file_size} bytes",
                    )

                chunk_checksum = hashlib.sha256(chunk_data).hexdigest()
                chunk_key = f"{file_id}_{index}"
                chunk_id = str(uuid.uuid4())
                replica_rows = []
                successful_replicas = 0

                for node_id, node_url in target_nodes:
                    req_started = time.perf_counter()
                    try:
                        response = await client.post(
                            f"{node_url.rstrip('/')}/chunks",
                            data={
                                "chunk_id": chunk_key,
                                "expected_checksum": chunk_checksum,
                            },
                            files={
                                "file": (
                                    chunk_key,
                                    chunk_data,
                                    "application/octet-stream"
                                )
                            }
                        )
                    except httpx.HTTPError:
                        metrics.record_storage_request(
                            False,
                            (time.perf_counter() - req_started) * 1000,
                        )
                        raise

                    req_ms = (time.perf_counter() - req_started) * 1000
                    metrics.record_storage_request(response.status_code == 200, req_ms)

                    if response.status_code != 200:
                        logger.error(
                            "Chunk %s upload failed on node %s with status %s: %s",
                            index,
                            node_id,
                            response.status_code,
                            response.text,
                            extra={
                                "event": "storage_request_failed",
                                "file_id": file_id,
                                "chunk_id": chunk_key,
                                "node_id": node_id,
                                "status_code": response.status_code,
                                "duration_ms": round(req_ms, 2),
                                "outcome": "failure",
                                "error_category": "storage_node_error",
                            },
                        )
                        raise StorageNodeUploadError(
                            f"Chunk {index} failed on node {node_id} "
                            f"with status {response.status_code}"
                        )

                    stored_chunks.append((node_url, chunk_key))
                    replica_rows.append((node_id, chunk_key))
                    successful_replicas += 1

                if successful_replicas < REPLICATION_FACTOR:
                    raise StorageNodeUploadError(
                        f"Chunk {index} did not reach replication factor {REPLICATION_FACTOR}"
                    )

                pending_chunks.append({
                    "id": chunk_id,
                    "chunk_number": index,
                    "size": chunk_size,
                    "checksum": chunk_checksum,
                    "replicas": replica_rows,
                })
                chunk_records.append({
                    "chunk_index": index,
                    "chunk_size": chunk_size,
                    "replicas": successful_replicas,
                })
                total_size += chunk_size
                index += 1

        # Short final write transaction: commit metadata only after all chunks
        # and required replicas are safely stored.
        db.add(FileMetadata(
            id=file_id,
            filename=file.filename or "uploaded_file",
            size=total_size,
            node_id=primary_node_id,
        ))
        db.flush()

        for entry in pending_chunks:
            chunk = FileChunk(
                id=entry["id"],
                file_id=file_id,
                chunk_number=entry["chunk_number"],
                size=entry["size"],
                checksum=entry["checksum"],
            )
            db.add(chunk)
            db.flush()

            seen_nodes: set[str] = set()
            for node_id, chunk_key in entry["replicas"]:
                if node_id in seen_nodes:
                    continue
                seen_nodes.add(node_id)
                db.add(ChunkReplica(
                    chunk_id=chunk.id,
                    node_id=node_id,
                    chunk_key=chunk_key,
                ))

        try:
            db.commit()
        except IntegrityError:
            logger.exception("Metadata integrity conflict during upload for file_id=%s", file_id)
            raise HTTPException(
                status_code=409,
                detail="Upload conflicted with existing metadata",
            )

        duration_ms = round((time.perf_counter() - upload_started) * 1000, 2)
        metrics.record_upload(True, duration_ms)
        logger.info(
            "Upload completed",
            extra={
                "event": "upload_completed",
                "file_id": file_id,
                "size": total_size,
                "duration_ms": duration_ms,
                "outcome": "success",
                "fields": {"total_chunks": len(chunk_records)},
            },
        )
        return {
            "file_id": file_id,
            "filename": file.filename,
            "size": total_size,
            "chunk_size": CHUNK_SIZE,
            "total_chunks": len(chunk_records),
            "replication_factor": REPLICATION_FACTOR,
            "chunks": chunk_records,
        }

    except asyncio.CancelledError:
        duration_ms = round((time.perf_counter() - upload_started) * 1000, 2)
        metrics.record_upload(False, duration_ms)
        db.rollback()
        logger.warning(
            "Upload cancelled for file_id=%s; cleaning up %s stored chunks",
            file_id,
            len(stored_chunks),
            extra={
                "event": "upload_failed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "outcome": "cancelled",
                "error_category": "cancelled",
            },
        )
        if stored_chunks:
            try:
                await asyncio.shield(_cleanup_stored_chunks(stored_chunks))
            except Exception:
                logger.exception(
                    "Cleanup interrupted during upload cancellation for file_id=%s",
                    file_id,
                )
        raise

    except HTTPException as exc:
        duration_ms = round((time.perf_counter() - upload_started) * 1000, 2)
        metrics.record_upload(False, duration_ms)
        db.rollback()
        await _cleanup_stored_chunks(stored_chunks)
        logger.info(
            "Upload rejected",
            extra={
                "event": "upload_failed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "status_code": exc.status_code,
                "outcome": "failure",
                "error_category": "http_error",
            },
        )
        raise

    except (StorageNodeUploadError, httpx.HTTPError):
        duration_ms = round((time.perf_counter() - upload_started) * 1000, 2)
        metrics.record_upload(False, duration_ms)
        db.rollback()
        logger.exception(
            "Storage node error during upload for file_id=%s",
            file_id,
            extra={
                "event": "upload_failed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "status_code": 502,
                "outcome": "failure",
                "error_category": "storage_node_error",
            },
        )
        await _cleanup_stored_chunks(stored_chunks)
        raise HTTPException(
            status_code=502,
            detail="Upload failed due to a storage node error"
        )

    except Exception:
        duration_ms = round((time.perf_counter() - upload_started) * 1000, 2)
        metrics.record_upload(False, duration_ms)
        db.rollback()
        logger.exception(
            "Unexpected error during upload for file_id=%s",
            file_id,
            extra={
                "event": "upload_failed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "status_code": 500,
                "outcome": "failure",
                "error_category": "internal_error",
            },
        )
        await _cleanup_stored_chunks(stored_chunks)
        raise HTTPException(
            status_code=500,
            detail="Upload failed due to an internal server error"
        )
    finally:
        _active_uploads.discard(file_id)



@app.get("/files/{file_id}")
async def download_file(file_id: str, db: Session = Depends(get_db)):
    download_started = time.perf_counter()
    logger.info(
        "Download started",
        extra={"event": "download_started", "file_id": file_id, "outcome": "started"},
    )
    # Short read transaction: build plain-data download plan and release the DB
    # session before streaming any bytes to the client.
    metadata = db.query(FileMetadata).filter(
        FileMetadata.id == file_id
    ).first()

    if metadata is None or getattr(metadata, "status", "active") != "active":
        duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
        metrics.record_download(False, duration_ms)
        logger.info(
            "Download file not found",
            extra={
                "event": "download_failed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "status_code": 404,
                "outcome": "failure",
                "error_category": "not_found",
            },
        )
        raise HTTPException(status_code=404, detail="File not found")

    expected_total_size = metadata.size
    safe_filename = quote(metadata.filename or "downloaded_file")

    chunks = db.query(FileChunk).filter(
        FileChunk.file_id == file_id
    ).order_by(FileChunk.chunk_number).all()

    nodes = db.query(StorageNode).all()
    node_urls = {node.id: node.url for node in nodes}

    chunk_plans = []
    planned_size = 0
    for chunk in chunks:
        replicas = db.query(ChunkReplica).filter(
            ChunkReplica.chunk_id == chunk.id
        ).all()

        replica_targets = [
            (node_urls[replica.node_id], replica.chunk_key)
            for replica in replicas
            if replica.node_id in node_urls and replica.chunk_key
        ]
        chunk_plans.append({
            "chunk_number": chunk.chunk_number,
            "size": chunk.size,
            "checksum": chunk.checksum,
            "replicas": replica_targets,
        })
        planned_size += chunk.size

    db.close()

    if planned_size != expected_total_size:
        duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
        metrics.record_download(False, duration_ms)
        logger.error(
            "Download metadata size mismatch",
            extra={
                "event": "download_failed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "status_code": 500,
                "outcome": "failure",
                "error_category": "size_mismatch",
            },
        )
        raise HTTPException(
            status_code=500,
            detail="Reconstructed file size does not match metadata"
        )

    headers = {
        "Content-Disposition": f"attachment; filename*=UTF-8''{safe_filename}",
        "Content-Length": str(expected_total_size),
    }

    if not chunk_plans:
        duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
        metrics.record_download(True, duration_ms)
        logger.info(
            "Download completed (empty file)",
            extra={
                "event": "download_completed",
                "file_id": file_id,
                "size": 0,
                "duration_ms": duration_ms,
                "outcome": "success",
            },
        )

        async def empty_stream():
            if False:
                yield b""

        return StreamingResponse(
            empty_stream(),
            media_type="application/octet-stream",
            headers=headers,
        )

    # Fetch and verify only the first chunk before sending 200 OK headers so
    # an unavailable/corrupt first chunk still returns a proper HTTP 503.
    first_chunk_plan = chunk_plans[0]
    first_client = _internal_async_client(timeout=60.0)
    try:
        first_chunk_bytes = await _fetch_verified_chunk(first_client, first_chunk_plan)
    except BaseException:
        await first_client.aclose()
        duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
        metrics.record_download(False, duration_ms)
        raise

    if first_chunk_bytes is None:
        await first_client.aclose()
        duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
        metrics.record_download(False, duration_ms)
        logger.error(
            "First chunk unavailable for download",
            extra={
                "event": "download_failed",
                "file_id": file_id,
                "chunk_id": f"{file_id}_{first_chunk_plan['chunk_number']}",
                "duration_ms": duration_ms,
                "status_code": 503,
                "outcome": "failure",
                "error_category": "chunk_unavailable",
            },
        )
        raise HTTPException(
            status_code=503,
            detail=f"Chunk {first_chunk_plan['chunk_number']} is unavailable"
        )

    first_slot = [first_chunk_bytes]
    download_completed = False

    async def chunk_stream():
        nonlocal download_completed
        bytes_sent = 0
        try:
            first_bytes = first_slot.pop()
            bytes_sent += len(first_bytes)
            yield first_bytes
            del first_bytes

            for plan in chunk_plans[1:]:
                chunk_bytes = await _fetch_verified_chunk(first_client, plan)
                if chunk_bytes is None:
                    duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
                    metrics.record_download(False, duration_ms)
                    logger.error(
                        "Chunk %s unavailable mid-stream for file_id=%s",
                        plan["chunk_number"],
                        file_id,
                        extra={
                            "event": "download_failed",
                            "file_id": file_id,
                            "chunk_id": f"{file_id}_{plan['chunk_number']}",
                            "duration_ms": duration_ms,
                            "status_code": 503,
                            "outcome": "failure",
                            "error_category": "chunk_unavailable",
                        },
                    )
                    raise HTTPException(
                        status_code=503,
                        detail=f"Chunk {plan['chunk_number']} is unavailable"
                    )
                bytes_sent += len(chunk_bytes)
                yield chunk_bytes

            if bytes_sent != expected_total_size:
                duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
                metrics.record_download(False, duration_ms)
                logger.error(
                    "Streamed byte count mismatch for file_id=%s: sent=%s expected=%s",
                    file_id,
                    bytes_sent,
                    expected_total_size,
                    extra={
                        "event": "download_failed",
                        "file_id": file_id,
                        "duration_ms": duration_ms,
                        "status_code": 500,
                        "outcome": "failure",
                        "error_category": "size_mismatch",
                    },
                )
                raise HTTPException(
                    status_code=500,
                    detail="Reconstructed file size does not match metadata"
                )

            download_completed = True
            duration_ms = round((time.perf_counter() - download_started) * 1000, 2)
            metrics.record_download(True, duration_ms)
            logger.info(
                "Download completed",
                extra={
                    "event": "download_completed",
                    "file_id": file_id,
                    "size": bytes_sent,
                    "duration_ms": duration_ms,
                    "outcome": "success",
                },
            )
        finally:
            await first_client.aclose()

    return StreamingResponse(
        chunk_stream(),
        media_type="application/octet-stream",
        headers=headers,
    )

def _prepare_file_deletion(file_id: str) -> tuple[bool, list[dict]]:
    """Mark a file as deleting and return a verified replica cleanup plan.

    Uses a short DB transaction closed before any network requests run.
    Returns (found, replica_targets).
    """
    db = None
    try:
        db = SessionLocal()
        metadata = db.query(FileMetadata).filter(FileMetadata.id == file_id).first()
        if metadata is None:
            return False, []

        if getattr(metadata, "status", "active") != "deleting":
            metadata.status = "deleting"
            db.commit()

        chunks = db.query(FileChunk).filter(FileChunk.file_id == file_id).all()
        chunk_ids = [chunk.id for chunk in chunks]
        if not chunk_ids:
            return True, []

        nodes = db.query(StorageNode).all()
        node_urls = {node.id: node.url for node in nodes}

        replicas = db.query(ChunkReplica).filter(
            ChunkReplica.chunk_id.in_(chunk_ids)
        ).all()

        # Verify no replica chunk_key is shared with a different file's chunk.
        candidate_keys = {r.chunk_key for r in replicas if r.chunk_key}
        shared_keys: set[str] = set()
        if candidate_keys:
            other_refs = db.query(ChunkReplica).filter(
                ChunkReplica.chunk_key.in_(list(candidate_keys)),
                ~ChunkReplica.chunk_id.in_(chunk_ids),
            ).all()
            shared_keys = {
                r.chunk_key
                for r in other_refs
                if getattr(r, "chunk_id", None) not in chunk_ids and r.chunk_key
            }

        targets = []
        for replica in replicas:
            if getattr(replica, "chunk_id", None) not in chunk_ids:
                continue
            chunk_key = replica.chunk_key
            if not chunk_key or chunk_key in shared_keys:
                logger.warning(
                    "Skipping unsafe chunk deletion for file %s (key=%s shared_or_missing)",
                    file_id,
                    chunk_key,
                    extra={
                        "event": "delete_skipped_unsafe_key",
                        "file_id": file_id,
                        "chunk_id": chunk_key,
                        "node_id": replica.node_id,
                    },
                )
                continue
            targets.append({
                "replica_id": getattr(replica, "id", None),
                "chunk_id": replica.chunk_id,
                "node_id": replica.node_id,
                "node_url": node_urls.get(replica.node_id),
                "chunk_key": chunk_key,
            })

        return True, targets
    except Exception:
        if db is not None:
            db.rollback()
        raise
    finally:
        if db is not None:
            db.close()


def _remove_replica_row(replica_id) -> None:
    if replica_id is None:
        return
    db = None
    try:
        db = SessionLocal()
        row = db.query(ChunkReplica).filter(ChunkReplica.id == replica_id).first()
        if row is not None:
            db.delete(row)
            db.commit()
    except Exception:
        if db is not None:
            db.rollback()
        logger.warning(
            "Failed removing deleted replica row %s; safe to retry",
            replica_id,
            exc_info=True,
        )
    finally:
        if db is not None:
            db.close()


def _finalize_file_deletion(file_id: str) -> None:
    db = None
    try:
        db = SessionLocal()
        metadata = db.query(FileMetadata).filter(FileMetadata.id == file_id).first()
        if metadata is not None:
            db.delete(metadata)
            db.commit()
    except Exception:
        if db is not None:
            db.rollback()
        raise
    finally:
        if db is not None:
            db.close()


@app.delete("/files/{file_id}")
async def delete_file(file_id: str):
    started = time.perf_counter()
    lock_id = _file_advisory_lock_id(file_id)

    with advisory_lock_guard(lock_id, f"delete_file:{file_id}") as acquired:
        if not acquired:
            raise HTTPException(
                status_code=409,
                detail="File deletion is already in progress; retry shortly",
            )

        found, targets = _prepare_file_deletion(file_id)
        if not found:
            raise HTTPException(status_code=404, detail="File not found")

        deleted_count = 0
        failed_count = 0

        if targets:
            async with _internal_async_client(timeout=15.0) as client:
                for target in targets:
                    node_id = target["node_id"]
                    node_url = target["node_url"]
                    chunk_key = target["chunk_key"]
                    replica_id = target["replica_id"]

                    if not node_url:
                        failed_count += 1
                        logger.warning(
                            "Delete failed: storage node %s URL unavailable for chunk %s",
                            node_id,
                            chunk_key,
                            extra={
                                "event": "delete_replica_failed",
                                "file_id": file_id,
                                "chunk_id": chunk_key,
                                "node_id": node_id,
                                "outcome": "failure",
                                "error_category": "node_missing",
                            },
                        )
                        continue

                    url = f"{node_url.rstrip('/')}/chunks/{chunk_key}"
                    try:
                        resp = await client.delete(url)
                        if resp.status_code in (200, 404):
                            _remove_replica_row(replica_id)
                            deleted_count += 1
                        else:
                            failed_count += 1
                            logger.warning(
                                "Delete failed for chunk %s on node %s with status %s",
                                chunk_key,
                                node_id,
                                resp.status_code,
                                extra={
                                    "event": "delete_replica_failed",
                                    "file_id": file_id,
                                    "chunk_id": chunk_key,
                                    "node_id": node_id,
                                    "status_code": resp.status_code,
                                    "outcome": "failure",
                                    "error_category": "storage_node_error",
                                },
                            )
                    except httpx.HTTPError:
                        failed_count += 1
                        logger.warning(
                            "Delete request failed for chunk %s on node %s",
                            chunk_key,
                            node_id,
                            extra={
                                "event": "delete_replica_failed",
                                "file_id": file_id,
                                "chunk_id": chunk_key,
                                "node_id": node_id,
                                "outcome": "failure",
                                "error_category": "network_error",
                            },
                            exc_info=True,
                        )

        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        if failed_count > 0:
            logger.warning(
                "File deletion incomplete; retry DELETE to remove remaining replicas",
                extra={
                    "event": "file_delete_incomplete",
                    "file_id": file_id,
                    "duration_ms": duration_ms,
                    "outcome": "partial_failure",
                    "error_category": "storage_node_error",
                    "fields": {
                        "replicas_deleted": deleted_count,
                        "replicas_failed": failed_count,
                    },
                },
            )
            raise HTTPException(
                status_code=502,
                detail="File deletion incomplete because one or more storage replicas could not be removed; retry DELETE",
            )

        _finalize_file_deletion(file_id)
        logger.info(
            "File deletion completed",
            extra={
                "event": "file_delete_completed",
                "file_id": file_id,
                "duration_ms": duration_ms,
                "outcome": "success",
                "fields": {"replicas_deleted": deleted_count},
            },
        )
        return {
            "file_id": file_id,
            "status": "deleted",
            "replicas_deleted": deleted_count,
        }


@app.get("/files")
def list_files(db: Session = Depends(get_db)):
    files = db.query(FileMetadata).filter(FileMetadata.status == "active").all()

    return [
        {
            "file_id": file.id,
            "filename": file.filename,
            "size": file.size,
            "node_id": file.node_id,
            "uploaded_at": _format_iso_timestamp(getattr(file, "uploaded_at", None)),
        }
        for file in files
        if getattr(file, "status", "active") == "active"
    ]

@app.get("/nodes")
def list_nodes(db: Session = Depends(get_db)):
    nodes = db.query(StorageNode).order_by(StorageNode.id).all()
    return [
        {
            "node_id": node.id,
            "url": node.url,
            "status": node.status,
        }
        for node in nodes
    ]


@app.post("/nodes", status_code=201)
def register_node(payload: StorageNodeCreate, db: Session = Depends(get_db)):
    node_id = _validate_node_id(payload.id)
    normalized_url = _normalize_node_url(payload.url)
    status = _validate_node_status(payload.status)

    existing_nodes = db.query(StorageNode).all()
    for existing in existing_nodes:
        if existing.id == node_id:
            raise HTTPException(
                status_code=409,
                detail="A storage node with this ID is already registered",
            )
        if existing.url.rstrip("/") == normalized_url:
            raise HTTPException(
                status_code=409,
                detail="A storage node with this URL is already registered",
            )

    node = StorageNode(id=node_id, url=normalized_url, status=status)
    db.add(node)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="A storage node with this ID or URL is already registered",
        )

    return {
        "node_id": node_id,
        "url": normalized_url,
        "status": status,
    }


@app.delete("/nodes/{node_id}")
def deregister_node(node_id: str, db: Session = Depends(get_db)):
    cleaned_id = _validate_node_id(node_id)
    node = db.query(StorageNode).filter(StorageNode.id == cleaned_id).first()
    if node is None:
        raise HTTPException(status_code=404, detail="Storage node not found")

    in_use = db.query(ChunkReplica).filter(ChunkReplica.node_id == cleaned_id).first()
    if in_use is not None:
        raise HTTPException(
            status_code=409,
            detail="Cannot deregister storage node while replicas are stored on it",
        )

    try:
        db.delete(node)
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="Cannot deregister storage node while replicas are stored on it",
        )

    return {
        "node_id": cleaned_id,
        "status": "deregistered",
    }


@app.get("/nodes/health")
async def check_nodes_health(
    db: Session = Depends(get_db)
):
    nodes = db.query(StorageNode).all()

    results = []

    async with _internal_async_client(timeout=2.0) as client:
        for node in nodes:
            new_status, probe_state = await _probe_node_readiness(client, node.url)
            node.status = new_status
            results.append({
                "node": node.id,
                "status": new_status,
                "state": probe_state,
            })

    db.commit()

    return results